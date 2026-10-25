#!/usr/bin/env python3
"""Lifecycle gates around the unchanged synthetic protocol fixture, never a model."""
import os
import pathlib
import runpy
import sys
import time

root = pathlib.Path.cwd()
protocol = pathlib.Path(__file__).with_name("execution_protocol.py")
if sys.argv[1:] == ["--version"]:
    root.joinpath("version.pid").write_text(str(os.getpid()))
    runpy.run_path(str(protocol), run_name="__main__")
    raise AssertionError("the version fixture exits")

assert pathlib.Path(os.environ["CODEX_HOME"]).resolve() == root.joinpath("codex-home").resolve()
root.joinpath("execution.pid").write_text(str(os.getpid()))
while root.joinpath("hold-initialize").exists() and not root.joinpath("release-initialize").exists():
    time.sleep(0.005)

try:
    if root.joinpath("reject-initialize").exists():
        sys.stdout.write("malformed protocol frame\n")
        sys.stdout.flush()
        sys.stdin.buffer.read()
    else:
        runpy.run_path(str(protocol), run_name="__main__")
finally:
    root.joinpath("execution-exiting").touch()
    while root.joinpath("hold-exit").exists() and not root.joinpath("release-exit").exists():
        time.sleep(0.005)
