# mpext

Python の `multiprocessing` で使える、プロセス間の読み書きロックと共有変数を提供します。

## インストール

リポジトリのルートで次のコマンドを実行します。

```sh
python -m pip install .
```

開発時には `python -m pip install -e .` で編集可能な形式でインストールできます。ソースからのインストール時に CPython のネイティブ拡張をビルドするため、C++20 対応のコンパイラと Python の開発用ヘッダーが必要です。Windows x64、CPython 3.14、MSVC でビルドと `spawn` による動作を確認しています。POSIX 向けのビルドは GCC または Clang と、同じ共有メモリをプロセスごとに異なるアドレスへマップしても機能するロックフリーの 32 ビットアトミック操作を前提としています。POSIX での動作は未検証です。

## 読み書きロック

どちらのロックでも、複数の読み手は同時に読み取り区間に入れます。書き手は単独で書き込み区間に入り、その間は他のプロセスによる読み書きを待たせます。ロックと保護対象のデータを親プロセスで作り、同じ `multiprocessing` コンテキストを使って、ワーカーの起動時に両方を渡します。

| クラス | 想定する用途 | 競合時の動作 |
|---|---|---|
| `ReadMostlyRWLock` | 読み取りが多く、更新が少ない | 書き手が登録されると、新しい読み手は待機する |
| `WriteMostlyRWLock` | 更新が多く、読み取りが少ない | 書き手の待機中も、新しい読み手は読み取り中のグループに加われる |

```python
import multiprocessing as mp

import mpext


def increment(lock, counter):
    with lock.write_lock():
        counter.value += 1


if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    lock = mpext.ReadMostlyRWLock(ctx=ctx)
    counter = ctx.RawValue("q", 0)
    worker = ctx.Process(target=increment, args=(lock, counter))
    worker.start()
    worker.join()
    with lock.read_lock():
        print(counter.value)  # 1
```

両クラスのロックは再入できません。同じロックを入れ子で取得したり、読み取りロックを保持したまま書き込みロックを取得したりすると、デッドロックすることがあります。

### ReadMostlyRWLock

読み取り区間に入っている読み手の数を、複数のスロットに分けて記録します。`ReadMostlyRWLock(ctx=ctx, slots=16)` の既定値は 16 スロットです。各プロセスは初回の読み取り時にアトミックな操作で順番にスロットの割り当てを受けます。各スロットのカウンタは 64 バイト間隔で配置されます。同じプロセスの複数スレッドや、スロット数を超えて参加したプロセスも、同じカウンタを共有できます。

読み手は書き手の有無を調べ、自分のカウンタを増やしてからもう一度確認します。その間に書き手が登録されていれば、増やした分を戻して待機します。書き手は自身を登録してから管理用の排他ロックを取り、各スロットを調べます。読み手が残っているスロットでは、プロセス間で共有する条件変数を使って待機します。そのスロットの最後の読み手が抜けると書き手に通知します。書き手の入場順は FIFO を保証しません。書き手が途切れずに到着すると、読み手は待ち続けることがあります。

ネイティブ拡張は共有メモリに対して C++20 の逐次一貫性を持つアトミック操作を使います。既定ではロックごとにスロット管理用の共有メモリ 1,088 バイトと、2 個の条件変数を使います。スロットを増やすと読み手同士が同じカウンタを更新する頻度は下がりますが、書き手が調べるスロットは増えます。読み手の状態を分散して管理する方式については、Dice と Kogan の論文も参照できます。[BRAVO（USENIX ATC 2019）](https://www.usenix.org/system/files/atc19-dice.pdf)

### WriteMostlyRWLock

各書き手は `with lock.write_lock():` で `multiprocessing` の排他ロックを 1 本だけ取得します。読み手のグループでは、最初の読み手が同じロックを取得し、最後の読み手が解放します。読み手の人数は別のロックで保護します。読み手が重なり続けて人数がゼロにならないと、書き手が待ち続けることがあります。

## 共有変数

| クラス | 格納する型 | 初期値の既定値 |
|---|---|---|
| `IntValue` | 符号付き 64 ビット整数 | `0` |
| `FloatValue` | 倍精度浮動小数点数 | `0.0` |
| `BoolValue` | 真偽値 | `False` |

共有変数はそれぞれ専用のロックを持ちます。既定は `ReadMostlyRWLock` です。作成時に `lock_type=mpext.WriteMostlyRWLock` を指定すると、更新が多い用途向けのロックに切り替えられます。`lock_type=` にはロックのクラスを渡します。共有変数も親プロセスで作成し、ワーカーと同じコンテキストを `ctx` に指定します。

```python
import multiprocessing as mp

import mpext

ctx = mp.get_context("spawn")
counter = mpext.IntValue(0, ctx=ctx, lock_type=mpext.WriteMostlyRWLock)
counter.value = 10
current = counter.value                     # 10
new_count = counter.update(lambda n: n + 1)  # 11
```

`.value` の読み取りは読み取りロック、代入は書き込みロックを取得します。`counter.value += 1` では、読み取りロックを解放してから代入用のロックを取るため、間に別の書き込みが入る可能性があります。数値の加算には `counter += 1`、関数で値を更新する場合には `counter.update(function)` を使うと、読み取りから書き戻しまでを 1 回の書き込みロックで保護できます。`update` は格納した値を返します。関数の実行中もロックを保持するため、その関数内から同じ共有変数を再度操作するとデッドロックすることがあります。

### 四則演算

`IntValue` と `FloatValue` は、互いに、または Python の `int`・`float` と、左右どちらの順でも `+`、`-`、`*`、`/` を使えます。通常の演算は Python の数値を返します。`+=`、`-=`、`*=`、`/=` は左辺の共有変数を直接更新します。右辺が別の共有変数なら、その読み取りロックも保持します。`a += a` のように両辺が同じ共有変数なら、書き込みロックを 1 回だけ取得します。

```python
count = mpext.IntValue(6, ctx=ctx)
step = mpext.FloatValue(0.5, ctx=ctx)
ratio = count / 4      # 1.5（Python の float）
step *= count          # step.value は 3.0
count += step          # count.value は 9
```

`IntValue` の複合代入では、結果が整数で、かつ符号付き 64 ビットの範囲に収まる必要があります。小数部分があれば `ValueError`、範囲外なら `OverflowError` が発生します。演算に失敗した場合は元の値を保持します。

## テスト

インストール後、リポジトリのルートで実行します。

```sh
python -m unittest discover -s tests -v
```

## ベンチマーク

### 数値の更新

```sh
python benchmarks/value_arithmetic.py -n 50001 -k 4 --repeats 5
```

各行で Python のローカル変数、mpext の共有変数、既定の再帰ロックを持つ `multiprocessing.Value` を比較します。共有変数の測定では、全ワーカーが同じ変数を更新し、合計回数を均等に分担します。余りはワーカーに 1 回ずつ配ります。試行ごとに 2 つの共有方式の実行順を入れ替え、`multiprocessing.Value` では読み取り・演算・書き戻し全体を `with value.get_lock():` で保護します。

表示値は経過時間の中央値（ミリ秒）です。共有変数では、起動時のバリアを通過した最初のワーカーがループに入ってから、最後のワーカーが終えるまでを測り、毎試行で最終値を検査します。加減算の右辺は 1、乗除算の右辺は値の絶対値が増えないように −1 とします。`/` でローカル整数を割ると結果は `float` になります。`IntValue` は整数のまま保持します。整数用の `multiprocessing.Value("q")` では、`/=` の結果が浮動小数点数になるため、`divmod` で割り切れることを確認して整数の商を格納します。

### 右辺も共有変数にする場合

```sh
python benchmarks/shared_operand_arithmetic.py -n 50001 -k 4 --repeats 5
```

全ワーカーが同じ 2 変数を使い、両方のロックを保持して右辺を読み、左辺を更新します。mpext では左辺に書き込みロック、右辺に読み取りロックを取り、`multiprocessing.Value` では両変数の既定の再帰ロックを取ります。mpext のロック取得順を決めるキーに基づいて左辺と右辺を割り当て、各行では両方式の取得順をそろえます。試行ごとに両方の値を検査します。

### ロック内部の計測

```sh
python benchmarks/profile_rwlock.py -k 4
```

既定の `ReadMostlyRWLock` を使う書き込み経路を比較します。`-k 1` を指定すると競合のない条件で測れます。最初の表は、計測用の処理を挿入せずに 50,001 回の操作を実行した経過時間の中央値です。続く追加試行では、ロック内部の呼び出しごとに時間を測ります。1 更新あたりの時間（マイクロ秒）は、待ち時間を含む全ワーカーの経過時間の合計を総更新回数で割った値です。ワーカーの待ち時間は互いに重なり、計測処理自体にも時間がかかります。

書き込みだけの負荷では、各書き手がアトミックな書き手数を増やし、管理用の排他ロックを取得してスロットを走査します。終了時は書き手数を減らしてからロックを解放します。ネイティブ処理の各行は、書き手の登録・スロット走査・登録解除を個別に計測します。走査で読み手を検出した後に条件変数で待機する時間は、走査の行には含まれません。
