import multiprocessing as mp
import threading
import time
import unittest
from contextlib import ExitStack

import mpext


def hold(lock, write, started, entered, release, resume=None):
    if write:
        # Registration precedes every writer's monitor acquisition.
        acquire = lock._changed.acquire

        def signal_then_acquire():
            started.set()
            if resume is not None and not resume.wait(10):
                raise TimeoutError("parent did not resume writer")
            return acquire()

        lock._changed.acquire = signal_then_acquire
    else:
        started.set()
    with (lock.write_lock() if write else lock.read_lock()):
        entered.set()
        if not release.wait(15):
            raise TimeoutError("parent did not release worker")


def check_after_exception(lock, done):
    for get_lock in (lock.read_lock, lock.write_lock):
        try:
            with get_lock():
                raise ValueError("leave the protected section")
        except ValueError:
            pass
    with lock.write_lock():
        pass
    with lock.read_lock():
        done.set()


def stop_process(process):
    if process.is_alive():
        process.terminate()
    process.join(5)


def interrupt_registered_writer(lock, registered, interrupt):
    def interrupted_acquire():
        registered.set()
        if not interrupt.wait(10):
            raise TimeoutError("parent did not interrupt writer")
        raise KeyboardInterrupt

    lock._changed.acquire = interrupted_acquire
    try:
        with lock.write_lock():
            raise AssertionError("interrupted writer entered the lock")
    except KeyboardInterrupt:
        pass


def wait_for_sleeping_readers(lock, count):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        with lock._changed:
            if lock._waiting_readers.value == count:
                return
        time.sleep(0.005)
    raise AssertionError(f"{count} readers did not register")


class ReadMostlyRWLockTests(unittest.TestCase):
    def test_slot_collision_between_threads(self):
        lock = mpext.ReadMostlyRWLock(slots=1)
        reading, finish, registered, writing = (threading.Event() for _ in range(4))

        def second_reader():
            with lock.read_lock():
                reading.set()
                finish.wait(10)

        def writer():
            acquire = lock._changed.acquire

            def announce():
                registered.set()
                return acquire()

            lock._changed.acquire = announce
            with lock.write_lock():
                writing.set()

        reader_thread = threading.Thread(target=second_reader, daemon=True)
        writer_thread = threading.Thread(target=writer, daemon=True)
        try:
            with lock.read_lock():
                reader_thread.start()
                self.assertTrue(reading.wait(5))
                writer_thread.start()
                self.assertTrue(registered.wait(5))
            self.assertFalse(writing.wait(0.1))
        finally:
            finish.set()
        self.assertTrue(writing.wait(5))
        reader_thread.join(5)
        writer_thread.join(5)

    def test_interrupted_slot_drain_restores_gate(self):
        lock = mpext.ReadMostlyRWLock(slots=1)
        registered, finish = threading.Event(), threading.Event()

        def reader():
            with lock.read_lock():
                registered.set()
                finish.wait(10)

        def interrupted_wait():
            raise KeyboardInterrupt

        thread = threading.Thread(target=reader, daemon=True)
        thread.start()
        try:
            self.assertTrue(registered.wait(5))
            lock._drained.wait = interrupted_wait
            with self.assertRaises(KeyboardInterrupt), lock.write_lock():
                self.fail("writer entered early")
            with lock.read_lock():
                pass
        finally:
            finish.set()
            thread.join(5)
        with lock.write_lock():
            pass

    def test_interrupted_writer_wakes_sleeping_reader(self):
        ctx = mp.get_context("spawn")
        lock = mpext.ReadMostlyRWLock(ctx=ctx)
        registered, interrupt = ctx.Event(), ctx.Event()
        writer = ctx.Process(
            target=interrupt_registered_writer, args=(lock, registered, interrupt)
        )
        writer.start()
        self.addCleanup(stop_process, writer)
        self.assertTrue(registered.wait(5))
        started, entered, release = (ctx.Event() for _ in range(3))
        reader = ctx.Process(target=hold, args=(lock, False, started, entered, release))
        reader.start()
        self.addCleanup(stop_process, reader)
        wait_for_sleeping_readers(lock, 1)
        interrupt.set()
        self.assertTrue(entered.wait(5))
        release.set()
        for process in (writer, reader):
            process.join(5)
            self.assertEqual(process.exitcode, 0)

    def test_writer_releases_all_waiting_readers(self):
        ctx = mp.get_context("spawn")
        lock = mpext.ReadMostlyRWLock(ctx=ctx)
        release = ctx.Event()
        readers = []
        writer_started, writer_entered, release_writer, resume = (ctx.Event() for _ in range(4))
        with lock.read_lock():
            writer = ctx.Process(
                target=hold, args=(lock, True, writer_started, writer_entered, release_writer, resume)
            )
            writer.start()
            self.addCleanup(stop_process, writer)
            self.assertTrue(writer_started.wait(5))
            for _ in range(3):
                started, entered = ctx.Event(), ctx.Event()
                process = ctx.Process(target=hold, args=(lock, False, started, entered, release))
                process.start()
                self.addCleanup(stop_process, process)
                readers.append((process, entered))
                self.assertTrue(started.wait(5))
            wait_for_sleeping_readers(lock, len(readers))
            resume.set()
        self.assertTrue(writer_entered.wait(5))
        self.assertFalse(any(entered.is_set() for _, entered in readers))
        release_writer.set()
        try:
            for _, entered in readers:
                self.assertTrue(entered.wait(5))
        finally:
            release.set()
        for process, _ in readers:
            process.join(5)
            self.assertEqual(process.exitcode, 0)
        writer.join(5)
        self.assertEqual(writer.exitcode, 0)

    def test_writer_preference(self):
        for method in ("spawn", "fork"):
            if method not in mp.get_all_start_methods():
                continue
            with self.subTest(method=method), ExitStack() as cleanup:
                ctx = mp.get_context(method)
                # Force different processes to share the same counted slot.
                lock = mpext.ReadMostlyRWLock(ctx=ctx, slots=1)
                processes = []

                def start(write):
                    started, entered, release = (ctx.Event() for _ in range(3))
                    p = ctx.Process(target=hold, args=(lock, write, started, entered, release))
                    p.start()
                    cleanup.callback(stop_process, p)
                    processes.append(p)
                    self.assertTrue(started.wait(5))
                    return entered, release

                first, release_first = start(False)
                second, release_second = start(False)
                self.assertTrue(first.wait(5))
                self.assertTrue(second.wait(5))
                writer, release_writer = start(True)

                late, release_late = start(False)
                self.assertFalse(late.wait(0.1))
                release_first.set()
                processes[0].join(5)
                self.assertEqual(processes[0].exitcode, 0)
                self.assertFalse(writer.is_set())
                release_second.set()
                self.assertTrue(writer.wait(5))
                other_writer, release_other = start(True)
                self.assertFalse(other_writer.wait(0.1))
                self.assertFalse(late.is_set())
                release_writer.set()
                self.assertTrue(other_writer.wait(5))
                self.assertFalse(late.is_set())
                release_other.set()
                self.assertTrue(late.wait(5))
                release_late.set()
                for p in processes:
                    p.join(5)
                    self.assertEqual(p.exitcode, 0)

    def test_exception_releases_lock(self):
        ctx = mp.get_context("spawn")
        done = ctx.Event()
        lock = mpext.ReadMostlyRWLock(ctx=ctx)
        p = ctx.Process(target=check_after_exception, args=(lock, done))
        p.start()
        self.addCleanup(stop_process, p)
        self.assertTrue(done.wait(5))
        p.join(5)
        self.assertEqual(p.exitcode, 0)
