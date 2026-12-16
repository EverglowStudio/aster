#!/usr/bin/env python3
"""Run already-built official bindings against the synthetic conversation fixture's Unix endpoint."""
import argparse
import json
import os
from pathlib import Path
import selectors
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description="运行已生成的 Swift 会话合同，不构建或安装")
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--consumer", type=Path, required=True)
    parser.add_argument("--xctest", help="Run one class from an already-built native XCTest bundle")
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    evidence = args.evidence.resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    finish = None
    with (evidence / "fixture.stderr").open("w") as errors:
        fixture = subprocess.Popen([str(args.fixture.resolve())], stdout=subprocess.PIPE,
                                   stderr=errors, text=True)
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(fixture.stdout, selectors.EVENT_READ)
                if not selector.select(timeout=15):
                    raise RuntimeError("合成 Unix 服务未及时启动")
            ready = json.loads(fixture.stdout.readline())
            finish = Path(ready["finish"])
            handshake = evidence / "fixture.json"
            handshake.write_text(json.dumps(ready, indent=2) + "\n")
            env = dict(os.environ)
            if args.xctest:
                env["ASTER_S14_FIXTURE"] = str(handshake)
                command = ["xcrun", "xctest", "-XCTest", "AsterTests." + args.xctest, str(args.consumer.resolve())]
            else:
                command = [str(args.consumer.resolve()), str(handshake)]
            with (evidence / "swift.log").open("w") as output:
                result = subprocess.run(command, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=60)
            finish.touch()
            remaining, _ = fixture.communicate(timeout=15)
            (evidence / "fixture.close.json").write_text(remaining)
            summary = {"consumer_exit": result.returncode, "fixture_exit": fixture.returncode,
                       "real_store": True, "real_connect": True, "real_execution_owner": True,
                       "codex": "synthetic protocol fixture, not model execution"}
            (evidence / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
            if result.returncode or fixture.returncode:
                raise RuntimeError("Swift 消费或 Rust 资源关闭失败；查看 evidence")
        finally:
            if fixture.poll() is None:
                if finish is not None:
                    finish.touch()
                try:
                    fixture.communicate(timeout=15)
                except subprocess.TimeoutExpired:
                    # Only the synthetic process started by this runner is terminated.
                    fixture.terminate()
                    fixture.communicate(timeout=10)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
