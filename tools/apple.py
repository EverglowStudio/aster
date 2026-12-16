#!/usr/bin/env python3
"""Build Aster Apple artifacts using the generator resolved from its Cargo platform source."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import plistlib
import re
import subprocess
import sys
import tempfile
import time

from apple_sources import ROOT, build_generator, owned_target, digest, hashes, output, sources

APP = ROOT / "apps/apple"
OUT = ROOT / ".artifacts/apple"
PACKAGE = OUT / "bindings/artifacts/apple"
REPORT = OUT / "bindings.json"
RENDERER = ROOT / "packages/renderer"
RENDERER_REPORT = OUT / "renderer.json"
TARGETS = ("aarch64-apple-ios-sim", "aarch64-apple-ios-macabi")
PLATFORMS = {"simulator": "IOSSIMULATOR", "maccatalyst": "MACCATALYST", "device": "IOS"}


def write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")


def rust_inputs(facts: dict) -> dict:
    # The product checkout is audit context, not a Rust input: it also contains
    # Swift, documentation and generated Tuist files. Exact Rust files are
    # already covered by aster_inputs. Preserve all dependency source guards.
    return {key: value for key, value in facts.items() if key != "aster"}


def changes(before: dict, after: dict, prefix: str = "") -> list[str]:
    changed = []
    for key in sorted(before.keys() | after.keys()):
        path = f"{prefix}/{key}" if prefix else key
        if key not in before or key not in after:
            changed.append(path)
        elif isinstance(before[key], dict) and isinstance(after[key], dict):
            changed.extend(changes(before[key], after[key], path))
        elif before[key] != after[key]:
            changed.append(path)
    return changed


def require_unchanged(before: dict, after: dict, evidence: Path) -> None:
    changed = changes(before, after)
    write(evidence / "inputs-after.json", after)
    write(evidence / "input-changes.json", {"changed": changed})
    if changed:
        raise RuntimeError("执行期间输入变化；不能记录本次通过：" + ", ".join(changed))


def orchestration_inputs() -> dict:
    return {name: digest(ROOT / "tools" / name) for name in ("apple.py", "apple_sources.py")}


def apple_inputs(facts: dict, artifacts: dict) -> dict:
    return {"rust": rust_inputs(facts), "package": artifacts["sha256"],
            "consumer": hashes(APP / "Sources"),
            "tests": hashes(APP / "Tests"),
            "manifests": {name: digest(APP / name) for name in ("Project.swift", "Tuist.swift")},
            "orchestration": orchestration_inputs(), "renderer": renderer_inputs(),
            "renderer_artifact": hashes(RENDERER / "dist")}


def renderer_inputs() -> dict:
    return {"sources": hashes(RENDERER / "src"), "host": hashes(RENDERER / "host"),
            "vite": digest(RENDERER / "vite.config.ts"),
            "package": digest(RENDERER / "package.json"),
            "workspace": digest(ROOT / "package.json"), "lock": digest(ROOT / "bun.lock")}


def renderer(args, evidence: Path, env: dict) -> None:
    RENDERER_REPORT.unlink(missing_ok=True)
    before = renderer_inputs()
    write(evidence / "inputs-before.json", before)
    version = run(["bun", "--version"], evidence, "bun-version", env=env).strip()
    expected = json.loads((ROOT / "package.json").read_text())["packageManager"].removeprefix("bun@")
    if version != expected:
        raise RuntimeError("Bun 版本与项目固定版本不符")
    run(["bun", "run", "renderer:build"], evidence, "renderer-build", env=env)
    artifacts = hashes(RENDERER / "dist")
    if set(artifacts) != {"index.html", "renderer.js", "renderer.css"}:
        raise RuntimeError("renderer 必须仅包含本地 host 的三个制品，不打包 fixture")
    require_unchanged(before, renderer_inputs(), evidence)
    write(RENDERER_REPORT, {"inputs": before, "sha256": artifacts, "build": "passed", "runtime": "not run"})


def stage_link(path: Path, target: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        path.unlink()
    elif path.exists():
        raise RuntimeError(f"不覆盖已有目录：{path}")
    path.symlink_to(target, target_is_directory=True)


def run(argv: list, evidence: Path, name: str, *, env: dict, cwd: Path = ROOT) -> str:
    command = list(map(str, argv))
    print(f"执行 {name}；日志：{evidence / (name + '.log')}", file=sys.stderr, flush=True)
    with (evidence / (name + ".log")).open("w") as log:
        result = subprocess.run(command, cwd=cwd, env=env, text=True, stdout=log, stderr=subprocess.STDOUT)
    write(evidence / (name + ".json"), {"argv": command, "cwd": str(cwd), "exit_code": result.returncode})
    if result.returncode:
        raise RuntimeError(f"{name} 失败：{evidence / (name + '.log')}")
    return (evidence / (name + ".log")).read_text()


def check_binary(binary: Path, variant: str) -> None:
    if not binary.is_file():
        raise RuntimeError(f"缺少原生制品：{binary}")
    actual = output(["xcrun", "vtool", "-show-build", str(binary)])
    if not re.search(r"\bplatform\s+" + PLATFORMS[variant] + r"\b", actual):
        raise RuntimeError(f"制品平台错误（需要 {variant}）：{binary}\n{actual}")


def check_package(package: Path) -> dict:
    manifest = json.loads(output(["swift", "package", "--package-path", str(package),
                                  "--scratch-path", str(OUT / "swiftpm"), "dump-package"]))
    if not any(product["name"] == "AsterFfiApple" and "library" in product["type"]
               for product in manifest["products"]):
        raise RuntimeError("需要 aster-ffi 真实生成的 AsterFfiApple Swift package")
    if not {"ios", "maccatalyst"}.issubset(platform["platformName"] for platform in manifest["platforms"]):
        raise RuntimeError("生成的 Swift package 缺少 iOS 或 macCatalyst 平台声明")
    frameworks = list(package.glob("*.xcframework"))
    if len(frameworks) != 1:
        raise RuntimeError("Swift package 必须包含唯一 XCFramework")
    with (frameworks[0] / "Info.plist").open("rb") as stream:
        libraries = plistlib.load(stream)["AvailableLibraries"]
    found = set()
    for library in libraries:
        variant = library.get("SupportedPlatformVariant", "device")
        if library["SupportedPlatform"] != "ios" or variant not in PLATFORMS:
            raise RuntimeError("Apple 包包含非 iOS/Catalyst slice")
        if "arm64" not in library["SupportedArchitectures"]:
            raise RuntimeError(f"{variant} slice 缺少 arm64")
        framework = frameworks[0] / library["LibraryIdentifier"] / library["LibraryPath"]
        check_binary(framework / framework.stem, variant)
        found.add(variant)
    if not {"simulator", "maccatalyst"}.issubset(found):
        raise RuntimeError("需要真实 simulator 与 macabi 两种 slice")
    return {"libraries": libraries, "sha256": hashes(package)}


def bindings(args, evidence: Path, env: dict) -> None:
    # An interrupted rebuild must not leave an old successful receipt usable.
    REPORT.unlink(missing_ok=True)
    before = sources(args.offline)
    write(evidence / "sources.json", before)
    inputs = {"rust": rust_inputs(before), "orchestration": orchestration_inputs()}
    write(evidence / "inputs-before.json", inputs)
    target = str(owned_target(before["cargo_target_directory"]))
    env.update(CARGO_TARGET_DIR=target, WEFT_CARGO_CONSUMER_ROOT=str(ROOT), WEFT_CARGO_CONSUMER_TARGET=target)
    targets = [*TARGETS, *(["aarch64-apple-ios"] if args.device_slice else [])]
    installed = output(["rustup", "target", "list", "--installed"]).splitlines()
    missing = set(targets) - set(installed)
    if missing:
        raise RuntimeError("未安装 Rust target；请由主 agent 协调：" + ", ".join(sorted(missing)))
    generator = build_generator(before, env)
    generator_sha256 = digest(generator)
    write(evidence / "generator.json", {"manifest": before["generator_manifest"], "executable": str(generator),
                                        "sha256": generator_sha256})
    command = [generator, "artifacts", "build", "--release",
               "--manifest-path", ROOT / "crates/aster-ffi/Cargo.toml", "--target", "apple",
               "--managed-layout", "--package-dir", OUT / "bindings", "--no-format"]
    for target in targets:
        command += ["--apple-target", target]
    run(command, evidence, "bindings", env=env)
    artifacts = check_package(PACKAGE)
    after = sources(args.offline)
    write(evidence / "sources-after.json", after)
    if digest(generator) != generator_sha256:
        raise RuntimeError("执行期间生成器已变化；需重新生成 bindings")
    require_unchanged(inputs, {"rust": rust_inputs(after), "orchestration": orchestration_inputs()}, evidence)
    write(REPORT, {"package": str(PACKAGE), "sources": before, "artifacts": artifacts,
                   "orchestration": inputs["orchestration"],
                   "evidence": str(evidence), "build": "passed", "runtime": "not run"})
    print(PACKAGE)


def native_contracts(args, evidence: Path, env: dict) -> None:
    """Exercise the app's models and WebKit coordinator without creating or installing a UIKit app."""
    bindings = args.bindings.resolve(strict=True)
    fixture = args.fixture.resolve(strict=True)
    smoke = ROOT / "crates/aster-ffi/tests/swift"
    report = json.loads(RENDERER_REPORT.read_text()) if RENDERER_REPORT.is_file() else {}
    if report.get("sha256") != hashes(RENDERER / "dist") or report.get("inputs") != renderer_inputs():
        raise RuntimeError("Build the current local renderer before running the WebKit contract.")

    def inputs() -> dict:
        return {**apple_inputs(sources(args.offline), {"sha256": hashes(bindings)}), "fixture": digest(fixture)}

    before = inputs()
    write(evidence / "inputs-before.json", before)
    suites = {"ConversationFFIContracts": 2, "ConversationOwnerFFIContracts": 3,
              "ConversationDurableFFIContracts": 4, "DocumentWorkspaceContracts": 3, "RendererTransferTests": 3,
              "ConversationPresentationTests": 4, "ConversationDurablePresentationTests": 1}
    with tempfile.TemporaryDirectory(prefix="aster-native-") as directory:
        package = Path(directory)
        home = package / "home"
        home.mkdir(mode=0o700)
        env = {key: env[key] for key in ("PATH", "TMPDIR", "LANG", "DEVELOPER_DIR", "CARGO_BUILD_JOBS") if key in env}
        env.update(HOME=str(home), CFFIXED_USER_HOME=str(home), ASTER_S11_BINDINGS=str(bindings),
                   ASTER_RENDERER_PAGE=str(RENDERER / "dist/index.html"),
                   ASTER_DISCOVERY=before["rust"]["peer_discovery"]["root"])
        sources_dir = package / "Sources/Aster"
        tests_dir = package / "Tests/AsterTests"
        sources_dir.mkdir(parents=True)
        tests_dir.mkdir(parents=True)
        (package / "Sources/ConversationSmoke").symlink_to(smoke / "Sources/ConversationSmoke")
        for name in ("ConversationModel", "ConversationCommands", "ConversationDrain", "ConversationDisplay",
                     "ConversationDurableDisplay", "DocumentModel", "LocalConfiguration", "RendererTransfer",
                     "RendererCoordinator", "UUIDv7"):
            (sources_dir / f"{name}.swift").symlink_to(APP / f"Sources/{name}.swift")
        for name in suites:
            (tests_dir / f"{name}.swift").symlink_to(APP / f"Tests/{name}.swift")
        (package / "Package.swift").write_text((smoke / "Package.swift").read_text() + """
let ffi = Target.Dependency.product(name: "AsterFfiApple", package: "AsterFfiApple")
package.dependencies.append(.package(path: ProcessInfo.processInfo.environment["ASTER_DISCOVERY"]!))
package.targets.append(.target(name: "Aster", dependencies: [ffi, "WeftPeerDiscovery"]))
package.targets.append(.testTarget(name: "AsterTests", dependencies: ["Aster", ffi]))
""")
        run(["swift", "build", "--package-path", package, "--configuration", "release", "--build-tests",
             "-Xswiftc", "-enable-testing", "--jobs", env["CARGO_BUILD_JOBS"]], evidence, "swift-build", env=env)
        products = package / ".build/release"
        bundle, = products.glob("*.xctest")
        runner = [sys.executable, smoke / "run.py", "--fixture", fixture]
        run([*runner, "--consumer", products / "ConversationSmoke", "--evidence", evidence / "smoke"],
            evidence, "smoke", env=env)
        facts = json.loads((evidence / "smoke/swift.log").read_text())
        if not all(facts.get(name) is True for name in ("typedConversation", "typedBody", "duplicateReceipt", "closed",
                                                       "typedClosed", "terminalSnapshot", "isolatedCancellation")):
            raise RuntimeError("Missing generated Swift smoke result")
        for suite, count in suites.items():
            case = evidence / suite
            owner = suite == "ConversationOwnerFFIContracts"
            run([*runner, "--consumer", bundle, "--xctest", suite, "--evidence", case],
                evidence, suite, env={**env, "ASTER_CONVERSATION_OWNER_CONTRACTS": "1" if owner else "0"})
            log = (case / "swift.log").read_text()
            if len(re.findall(r"Test Case '.+?' passed", log)) != count or " skipped " in log:
                raise RuntimeError(f"Unexpected XCTest outcome for {suite}")
    for suite in ("smoke", *suites):
        closed = json.loads((evidence / suite / "fixture.close.json").read_text())
        restarts = 2 if suite == "ConversationOwnerFFIContracts" else 0
        if closed != {"expected_execution_failures": restarts, "failure": False, "reaped": True}:
            raise RuntimeError(f"Unexpected fixture shutdown for {suite}")
    require_unchanged(before, inputs(), evidence)
    write(evidence / "result.json", {"native_macos": suites, "smoke": "passed", "fixture": before["fixture"]})
    print(evidence)


def build(args, evidence: Path, env: dict) -> None:
    if not REPORT.is_file():
        raise RuntimeError("请先用 bindings 子命令生成并核验正式来源制品")
    receipt = json.loads(REPORT.read_text())
    before = sources(args.offline)
    artifacts = check_package(PACKAGE)
    write(evidence / "sources.json", before)
    stale = changes({"rust": rust_inputs(receipt["sources"]), "artifacts": receipt["artifacts"],
                     "orchestration": receipt["orchestration"]},
                    {"rust": rust_inputs(before), "artifacts": artifacts,
                     "orchestration": orchestration_inputs()})
    if stale:
        write(evidence / "stale-bindings.json", {"changed": stale})
        raise RuntimeError("Rust 来源或生成包已变化；需重新生成 bindings：" + ", ".join(stale))
    if not RENDERER_REPORT.is_file():
        raise RuntimeError("请先用 renderer 子命令构建并登记本地展示资源")
    renderer_receipt = json.loads(RENDERER_REPORT.read_text())
    if (renderer_receipt["inputs"] != renderer_inputs()
            or renderer_receipt["sha256"] != hashes(RENDERER / "dist")):
        raise RuntimeError("renderer 来源或制品变化；请重新运行 renderer 子命令")
    inputs = apple_inputs(before, artifacts)
    write(evidence / "inputs-before.json", inputs)
    stage_link(APP / ".build/RustPackage", PACKAGE)
    stage_link(APP / ".build/WeftPeerDiscovery", Path(before["peer_discovery"]["root"]))
    stage_link(APP / ".build/Renderer", RENDERER / "dist")
    run(["tuist", "version"], evidence, "tuist-version", env=env)
    run(["xcodebuild", "-version"], evidence, "xcode-version", env=env)
    run(["tuist", "generate", "--path", APP, "--no-open"], evidence, "tuist-generate", env=env, cwd=APP)
    catalyst = args.platform == "catalyst"
    variant = "maccatalyst" if catalyst else "simulator"
    destination = "generic/platform=macOS,variant=Mac Catalyst" if catalyst else "generic/platform=iOS Simulator"
    derived = APP / f".build/DerivedData-{args.platform}"
    # Let the Catalyst destination specialize SwiftPM's SDKROOT/SDK_VARIANT=auto.
    # A global -sdk macosx override made the app link Release/*.o while SwiftPM
    # emitted Release-maccatalyst/*.o. Keep the validated simulator invocation.
    sdk_args = [] if catalyst else ["-sdk", "iphonesimulator"]
    run(["xcodebuild", "-workspace", APP / "Aster.xcworkspace", "-scheme", "Aster",
         "-configuration", "Release", *sdk_args,
         "-destination", destination, "-derivedDataPath", derived, "-jobs", "2",
         "ARCHS=arm64", "ONLY_ACTIVE_ARCH=YES", "CODE_SIGNING_ALLOWED=NO",
         "CODE_SIGNING_REQUIRED=NO", "build"], evidence, "xcodebuild", env=env, cwd=APP)
    suffix = "maccatalyst" if catalyst else "iphonesimulator"
    product = derived / f"Build/Products/Release-{suffix}/Aster.app"
    binary = product / ("Contents/MacOS/Aster" if catalyst else "Aster")
    check_binary(binary, variant)
    frameworks = product / ("Contents/Frameworks" if catalyst else "Frameworks")
    check_binary(frameworks / "aster_ffiFFI.framework/aster_ffiFFI", variant)
    resources = product / ("Contents/Resources/Renderer" if catalyst else "Renderer")
    if hashes(resources) != renderer_receipt["sha256"]:
        raise RuntimeError("App 内 renderer 与正式 host 制品不一致")
    linked = run(["xcrun", "otool", "-L", binary], evidence, "linked-libraries", env=env)
    if "aster_ffiFFI.framework/" not in linked:
        raise RuntimeError("App 未链接实际生成的 Aster framework")
    after = sources(args.offline)
    write(evidence / "sources-after.json", after)
    require_unchanged(inputs, apple_inputs(after, {"sha256": hashes(PACKAGE)}), evidence)
    write(evidence / "result.json", {"build": "passed", "runtime": "not run", "app": str(product),
        "sources": before, "artifacts": artifacts, "consumer_sha256": inputs["consumer"],
        "app_sha256": hashes(product), "platform": args.platform})
    print(product)


def main() -> None:
    parser = argparse.ArgumentParser(description="Aster Apple 正式来源生成与构建（不安装、不启动 App）")
    parser.add_argument("--offline", action="store_true", help="仅使用已缓存依赖")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("sources", help="核验并输出实际 Cargo/UniFFI/生成器来源")
    sub.add_parser("renderer", help="用既有 Bun/Vite 构建本地展示资源；不安装依赖")
    binding = sub.add_parser("bindings", help="生成 simulator 和 macabi Swift package")
    binding.add_argument("--device-slice", action="store_true", help="同时生成 iOS 真机 slice")
    native = sub.add_parser("native-contracts", help="用 macOS 真实绑定和合成守护进程运行应用契约")
    native.add_argument("--bindings", required=True, type=Path)
    native.add_argument("--fixture", required=True, type=Path)
    app = sub.add_parser("build", help="Tuist 生成工程并编译所选平台；运行必须另行验证")
    app.add_argument("--platform", choices=("simulator", "catalyst"), required=True)
    args = parser.parse_args()
    if args.command == "sources":
        print(json.dumps(sources(args.offline), indent=2, ensure_ascii=False))
        return
    evidence = OUT / "evidence" / f"{time.time_ns()}-{args.command}"
    evidence.mkdir(parents=True)
    env = {**os.environ, "CARGO_BUILD_JOBS": os.environ.get("CARGO_BUILD_JOBS", "2"), "CARGO_INCREMENTAL": "0",
           "IPHONEOS_DEPLOYMENT_TARGET": "16.0", "IPHONESIMULATOR_DEPLOYMENT_TARGET": "16.0"}
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    try:
        if args.command == "bindings":
            bindings(args, evidence, env)
        elif args.command == "native-contracts":
            native_contracts(args, evidence, env)
        elif args.command == "renderer":
            renderer(args, evidence, env)
        else:
            build(args, evidence, env)
    except Exception as error:
        if args.command == "native-contracts" and (evidence / "smoke").is_dir():
            write(evidence / "failure.json", {"error": str(error), "build": "passed", "runtime": "failed"})
        else:
            write(evidence / "failure.json", {"error": str(error), "build": "failed", "runtime": "not run"})
        raise


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, KeyError) as error:
        print(f"失败：{error}", file=sys.stderr)
        raise SystemExit(1)
