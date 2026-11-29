import sys

from setuptools import Extension, setup


setup(ext_modules=[Extension(
    "mpext._slot_atomic",
    ["src/mpext/_slot_atomic.cpp"],
    language="c++",
    extra_compile_args=["/std:c++20"] if sys.platform == "win32" else ["-std=c++20"],
)])
