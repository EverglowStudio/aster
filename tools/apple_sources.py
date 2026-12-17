"""Resolve Aster's actual Cargo platform and the generator shipped with that source."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import subprocess
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def output(argv: list[str], cwd: Path = ROOT, *, env=None) -> str:
    result = subprocess.run(argv, cwd=cwd, env=env, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(f"{' '.join(argv)}\n{result.stderr.strip()}")
    return result.stdout.strip()


def metadata(manifest: Path, offline: bool, *, platform: str | None = None) -> dict:
    argv = ["cargo", "metadata", "--format-version", "1", "--locked", "--manifest-path", str(manifest)]
    if platform:
        argv.extend(["--filter-platform", platform])
    if offline:
        argv.append("--offline")
    return json.loads(output(argv))


def owned_target(value: str | Path) -> Path:
    path = Path(value).resolve()
    if path == ROOT or not path.is_relative_to(ROOT) or any(
        (parent / ".git").exists() for parent in (path, *path.parents) if ROOT in parent.parents
    ):
        raise RuntimeError(f"Cargo output is outside this checkout: {path}")
    for parent in (path, *path.parents):
        if parent == ROOT:
            break
        manifest = parent / "Cargo.toml"
        if manifest.is_file():
            workspace = output(["cargo", "locate-project", "--workspace", "--manifest-path", str(manifest),
                                "--message-format", "plain"], cwd=parent)
            if Path(workspace).resolve().parent != ROOT:
                raise RuntimeError(f"Cargo output belongs to another workspace: {path} ({workspace})")
            break
    return path


def binary_artifact(manifest: Path, name: str, environment: dict, *args: str) -> Path:
    command = ["cargo", "build", "--locked", "--manifest-path", str(manifest),
               "--bin", name, "--message-format=json-render-diagnostics", *args]
    messages = output(command, cwd=manifest.parent, env=environment)
    binaries = [Path(m["executable"]) for line in messages.splitlines()
                if (m := json.loads(line))["reason"] == "compiler-artifact"
                and m["executable"] and m["target"]["name"] == name
                and Path(m["manifest_path"]).resolve() == manifest]
    if len(binaries) != 1 or not binaries[0].is_file():
        raise RuntimeError(f"Cargo did not report the expected executable: {name}")
    return binaries[0]


def build_generator(origin: dict, environment: dict, *, ohos: bool = False) -> Path:
    env = dict(environment)
    target = owned_target(env["CARGO_TARGET_DIR"])
    for key in ("CARGO_TARGET_DIR", "CARGO_BUILD_TARGET_DIR", "CARGO_BUILD_BUILD_DIR"):
        env.pop(key, None)
    manifest = Path(origin["generator_manifest"])
    args = []
    if origin["platform_source"]:
        # Keep builds from immutable Cargo Git sources in the consumer checkout.
        directory = owned_target(target / "binding-cache/generator" / origin["platform"]["revision"])
        args = ["--target-dir", str(directory)]
        env["CARGO_BUILD_BUILD_DIR"] = str(directory)
    if ohos:
        args.extend(["--features", "ohos"])
    return binary_artifact(manifest, "weft-bindgen", env, *args)


def unique(data: dict, name: str) -> dict:
    matches = [package for package in data["packages"] if package["name"] == name]
    if len(matches) != 1:
        raise RuntimeError(f"{name} 必须有且仅有一份依赖，实际为 {len(matches)}")
    return matches[0]


def check_uniffi(data: dict, fork: Path, source: str | None, *extra: str) -> None:
    names = {"uniffi", "uniffi_core", "uniffi_macros", "uniffi_pipeline", *extra}
    names.update(p["name"] for p in data["packages"] if p["name"].startswith("uniffi_"))
    for name in sorted(names):
        package = unique(data, name)
        if (Path(package["manifest_path"]).resolve() != fork / name / "Cargo.toml"
                or package["source"] != source):
            raise RuntimeError(f"{name} 未使用实际 Weft 的 UniFFI 源码")


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def hashes(root: Path) -> dict[str, str]:
    return {str(path.relative_to(root)): digest(path)
            for path in sorted(root.rglob("*")) if path.is_file()}


def checkout(root: Path) -> dict:
    diff = output(["git", "diff", "--binary", "HEAD", "--"], root)
    untracked = output(["git", "ls-files", "--others", "--exclude-standard", "-z"], root)
    return {"root": str(root), "revision": output(["git", "rev-parse", "HEAD"], root),
            "status": output(["git", "status", "--porcelain"], root),
            "diff_sha256": hashlib.sha256(diff.encode()).hexdigest(),
            "untracked_sha256": {name: digest(root / name) for name in untracked.split("\0")
                                  if name and (root / name).is_file()}}


def runtime_sources(data: dict, platform: Path) -> dict[str, str]:
    deps = tomllib.loads((platform / "Cargo.toml").read_text())["workspace"]["dependencies"]
    linked = unique(data, "weft-core")["source"] is None
    if linked:
        manifest = (ROOT / "Cargo.toml").read_text()
        _, begin, block = manifest.partition("# BEGIN Managed by tools/workspace.py dev-link; do not commit.")
        block, end, _ = block.partition("# END Managed by tools/workspace.py dev-link; do not commit.")
        if not begin or not end or platform != ROOT.parent / "weft":
            raise RuntimeError("Local Weft sources require the workspace dev-link command")
        patches = tomllib.loads(block).get("patch", {})
    selected = {}
    for name in ("rust-runtime", "rust-state"):
        url = f"https://github.com/EverglowStudio/{name}.git"
        pin = deps[name]
        rev = pin.get("rev", "")
        package = unique(data, name)
        if pin.get("git") != url or not re.fullmatch("[0-9a-f]{40}", rev):
            raise RuntimeError(f"Weft must pin a public Git revision for {name}")
        if linked:
            entry = patches.get(url, {}).get(name)
            if (entry != {"path": f"../weft/{name}"} or package["source"] is not None
                    or Path(package["manifest_path"]).resolve() != platform / name / "Cargo.toml"):
                raise RuntimeError(f"{name} must use the local Weft submodule during dev-link")
        elif package["source"] != f"git+{url}?rev={rev}#{rev}":
            raise RuntimeError(f"{name} must match the public Git revision pinned by Weft")
        selected[name] = package["id"]
    return selected


def sources(offline: bool = False) -> dict:
    return {"aster": checkout(ROOT), **rust_sources(offline)}


def rust_sources(offline: bool = False) -> dict:
    data = metadata(ROOT / "Cargo.toml", offline)
    for key in ("target_directory", "build_directory"):
        owned_target(data[key])
    platform = unique(data, "weft-core")
    root = Path(platform["manifest_path"]).resolve().parents[2]
    source = platform["source"]
    for name in ("weft-core", "weft-storage", "weft-ui"):
        package = unique(data, name)
        if (Path(package["manifest_path"]).resolve() != root / "crates" / name / "Cargo.toml"
                or package["source"] != source):
            raise RuntimeError("Weft crates 必须使用同一实际源码")
    runtime = runtime_sources(data, root)
    platform_git = checkout(root)
    if source is None:
        # A dirty gitlink does not distinguish successive edits inside a submodule.
        platform_git["libraries"] = {name: checkout(root / name) for name in runtime}
    else:
        match = re.fullmatch(r"git\+https://github.com/EverglowStudio/weft\.git\?rev=([0-9a-f]{40})#\1", source)
        if not match or platform_git["revision"] != match[1]:
            raise RuntimeError("Weft Git 来源必须固定完整实际 revision")

    fork = (root / "uniffi-rs").resolve()
    fork_git = checkout(fork)
    gitlink = output(["git", "ls-tree", "HEAD", "--", "uniffi-rs"], root).split()
    if len(gitlink) != 4 or gitlink[:2] != ["160000", "commit"]:
        raise RuntimeError("实际 Weft 来源缺少 UniFFI gitlink")
    if fork_git["revision"] != gitlink[2]:
        raise RuntimeError("实际 Weft 的 UniFFI checkout 与 gitlink 不符")
    check_uniffi(data, fork, source)

    manifest = root / "tools/weft-bindgen/Cargo.toml"
    generator = metadata(manifest, offline)
    tool = unique(generator, "weft-bindgen")
    if (Path(tool["manifest_path"]).resolve() != manifest or tool["source"] is not None
            or generator["workspace_members"] != [tool["id"]]):
        raise RuntimeError("生成器必须来自实际 Weft 的独立工具 workspace")
    check_uniffi(generator, fork, None, "uniffi_bindgen", "uniffi_bindgen_javascript",
                 "uniffi_js_facade", "uniffi_runtime_javascript")
    inputs = {
        name: digest(ROOT / name)
        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml")
        if (ROOT / name).is_file()
    }
    # Include every actual local dependency of the FFI, including the typed
    # product client. Unrelated daemon/runtime members do not invalidate Swift.
    ffi = unique(data, "aster-ffi")
    nodes = {node["id"]: node for node in data["resolve"]["nodes"]}
    packages = {package["id"]: package for package in data["packages"]}
    pending, visited = [ffi["id"]], set()
    while pending:
        package_id = pending.pop()
        if package_id in visited:
            continue
        visited.add(package_id)
        package = packages[package_id]
        manifest_path = Path(package["manifest_path"]).resolve()
        if package["source"] is None and manifest_path.is_relative_to(ROOT):
            directory = manifest_path.parent
            for name, value in hashes(directory).items():
                if not name.startswith("target/"):
                    inputs[str(directory.relative_to(ROOT) / name)] = value
        pending.extend(dep["pkg"] for dep in nodes[package_id]["deps"]
                       if any(kind["kind"] != "dev" for kind in dep["dep_kinds"]))
    discovery = root / "apple/WeftPeerDiscovery"
    if not (discovery / "Package.swift").is_file():
        raise RuntimeError("固定 Weft 来源缺少 Apple Bonjour package；请先集成正式 pin")
    return {"platform": platform_git, "platform_source": source,
            "uniffi": fork_git, "uniffi_gitlink": gitlink[2], "runtime": runtime,
            "napi_source": unique(generator, "napi-uniffi-engine")["source"],
            "generator_manifest": str(manifest), "generator_lock": digest(manifest.with_name("Cargo.lock")),
            "cargo_target_directory": data["target_directory"], "aster_inputs": inputs,
            "peer_discovery": {"root": str(discovery), "sha256": {
                "Package.swift": digest(discovery / "Package.swift"),
                **{f"Sources/{name}": value for name, value in hashes(discovery / "Sources").items()}}}}
