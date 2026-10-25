#!/usr/bin/env python3
"""Adapt an already-built Catalyst XCTest bundle to the existing conversation fixture runner."""
import json
import os
from pathlib import Path
import plistlib
import signal
import subprocess
import sys


def main():
    handshake = Path(sys.argv[1]).resolve()
    fixture = json.loads(handshake.read_text())
    original = Path(os.environ["ASTER_S14_XCTESTRUN"]).resolve()
    with original.open("rb") as source:
        document = plistlib.load(source)

    def relocate(value):
        if isinstance(value, str):
            return value.replace("__TESTROOT__", str(original.parent))
        if isinstance(value, list):
            return [relocate(item) for item in value]
        if isinstance(value, dict):
            return {key: relocate(item) for key, item in value.items()}
        return value

    document = relocate(document)
    if document["__xctestrun_metadata__"]["FormatVersion"] != 1:
        raise RuntimeError("Expected Xcode xctestrun format 1")
    # The generated format stores test targets directly in the root dictionary.
    targets = [target for name, target in document.items()
               if name != "__xctestrun_metadata__" and target["BlueprintName"] == "AsterTests"]
    if len(targets) != 1:
        raise RuntimeError("Expected one AsterTests target in the prepared xctestrun")
    target = targets[0]
    target.setdefault("EnvironmentVariables", {})["ASTER_S14_FIXTURE"] = str(handshake)
    target["CommandLineArguments"] = ["-aster-profile", "s14-contract", "-aster-workspace", fixture["workspace"],
                                      "-aster-socket", fixture["socket"]]
    target["OnlyTestIdentifiers"] = ["ConversationFFIContracts"]
    configured = handshake.parent / "s14.xctestrun"
    with configured.open("wb") as output:
        plistlib.dump(document, output)
    result_path = handshake.parent / "s14.xcresult"
    child = subprocess.Popen(["xcodebuild", "test-without-building", "-xctestrun", str(configured),
        "-destination", "platform=macOS,variant=Mac Catalyst", "-parallel-testing-enabled", "NO",
        "-jobs", "2", "-resultBundlePath", str(result_path)], start_new_session=True)
    try:
        result = child.wait(timeout=50)
    finally:
        if child.poll() is None:
            os.killpg(child.pid, signal.SIGTERM)
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=2)
    if result:
        return result
    report = subprocess.run(["xcrun", "xcresulttool", "get", "test-results", "summary", "--path", str(result_path)],
                            capture_output=True, text=True, check=True, timeout=5)
    summary = json.loads(report.stdout)
    (handshake.parent / "s14-tests.json").write_text(json.dumps(summary, indent=2) + "\n")
    if (summary.get("totalTestCount") != 2 or summary.get("passedTests") != 2
            or summary.get("failedTests") != 0 or summary.get("skippedTests") != 0
            or summary.get("expectedFailures") != 0):
        raise RuntimeError("Expected exactly two passing, non-skipped real FFI contracts")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
