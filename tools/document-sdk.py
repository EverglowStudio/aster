#!/usr/bin/env python3
"""Build and run the Aster document SDK in Chromium, Electron or an ARM64 mobile simulator."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
from apple_sources import (ROOT, build_generator, check_uniffi, digest, metadata,  # noqa: E402
                           output, owned_target, runtime_sources, rust_sources, unique)

MANIFEST = ROOT / "crates/aster-ffi/Cargo.toml"
MOBILE_EXAMPLES = {"ios": "Session.swift", "android": "Session.kt", "harmony": "Session.ets"}


def document_library(env: dict[str, str]) -> Path:
    # UniFFI extracts metadata from a native cdylib, even for a browser target.
    # Publish just the portable document API, leaving the app's default bindings intact.
    messages = output(["cargo", "build", "--locked", "--manifest-path", str(MANIFEST),
                       "--no-default-features", "--features", "local-documents",
                       "--message-format=json-render-diagnostics"], env=env)
    libraries = [Path(file) for line in messages.splitlines()
                 if (message := json.loads(line))["reason"] == "compiler-artifact"
                 and Path(message["manifest_path"]).resolve() == MANIFEST
                 for file in message["filenames"] if Path(file).suffix in {".so", ".dll", ".dylib"}]
    if len(libraries) != 1 or not libraries[0].is_file():
        raise RuntimeError("Cargo did not produce an Aster document cdylib")
    return libraries[0]


def check_host(package: Path, backend: str, origin: dict, offline: bool) -> None:
    manifest = package / "native/hosts" / backend / "Cargo.toml"
    triples = {"wasm": "wasm32-unknown-unknown", "ohos": "aarch64-unknown-linux-ohos"}
    platform = triples.get(backend) or output(["rustc", "--print", "host-tuple"])
    host = metadata(manifest, offline, platform=platform)
    if Path(unique(host, "aster-ffi")["manifest_path"]).resolve() != MANIFEST:
        raise RuntimeError("The generated host does not use this Aster checkout")
    check_uniffi(host, Path(origin["uniffi"]["root"]), origin["platform_source"])
    if runtime_sources(host, Path(origin["platform"]["root"])) != origin["runtime"]:
        raise RuntimeError("The generated host changed the Rust runtime or state source")


def build_package(host: str, generator: Path, origin: dict, env: dict[str, str], offline: bool) -> Path:
    flavor = "wasm" if host == "web" else host
    backend = {"web": "wasm", "electron": "napi", "harmony": "ohos"}[host]
    target = Path(env["CARGO_TARGET_DIR"])
    directory = target / f"document-{flavor}"
    cache = target / "binding-cache" / f"documents-{flavor}"
    package = directory / "sdk"
    command = [generator, "artifacts", "build", "--manifest-path", MANIFEST,
               "--cargo-feature", "local-documents", "--library-path", document_library(env),
               "--target", flavor, "--managed-layout", "--package-dir", package,
               "--crate", "aster_ffi", "--no-format", f"--{backend}-target-dir", cache]
    if host == "harmony":
        command.extend(["--ohos-arch", "aarch", "--ohos-package-name", "aster-documents",
                        "--ohos-package-version", "0.1.0", "--ohos-compatible-sdk-type", "HarmonyOS",
                        "--ohos-compatible-sdk-version", "6.0.0(20)"])
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    check_host(package, backend, origin, offline)
    return directory


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=["web", "electron", *MOBILE_EXAMPLES])
    parser.add_argument("--device", help="Booted iOS simulator UDID, Android serial or HarmonyOS loopback address")
    parser.add_argument("--offline", action="store_true", help="Use cached Cargo dependencies")
    args = parser.parse_args()
    if bool(args.device) != (args.host in MOBILE_EXAMPLES):
        parser.error("--device is required for iOS, Android and HarmonyOS only")
    if args.host == "electron" and not os.environ.get("ASTER_ELECTRON"):
        parser.error("Set ASTER_ELECTRON to the Electron executable")
    origin = rust_sources(args.offline)
    target = owned_target(origin["cargo_target_directory"])
    env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL="0",
               CARGO_PROFILE_DEV_DEBUG="0", WEFT_CARGO_CONSUMER_ROOT=str(ROOT),
               WEFT_CARGO_CONSUMER_TARGET=str(target))
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    if args.host == "web":
        env.setdefault("CC_wasm32_unknown_unknown", "clang")
        env.setdefault("AR_wasm32_unknown_unknown", "llvm-ar")
    generator = build_generator(origin, env, ohos=args.host == "harmony")
    generator_hash = digest(generator)
    mobile = Path(origin["uniffi"]["root"]) / "tools/mobile"
    if args.host in {"ios", "android"}:
        command = [sys.executable, "-B", str(mobile / "build.py"), args.host,
                   "--generator", str(generator), "--manifest-path", str(MANIFEST),
                   "--features", "local-documents", "--no-default-features"]
    else:
        directory = build_package(args.host, generator, origin, env, args.offline)
        if args.host == "harmony":
            archive = directory / "sdk/artifacts/harmony/aster-documents.har"
            command = [sys.executable, "-B", str(mobile / "run.py"), args.host, "--library", str(archive)]
        else:
            command = ["node", "examples/documents/run.mjs", args.host, str(directory)]
    if args.device:
        command.extend(["--device", args.device, "--example", f"examples/documents/{MOBILE_EXAMPLES[args.host]}"])
    result = json.loads(output(command, env=env))
    if args.device:
        result["host"] = result.pop("platform")
        result["device"] = args.device
    if origin != rust_sources(args.offline) or digest(generator) != generator_hash:
        raise RuntimeError("Binding inputs changed while running the document example")
    print(json.dumps({**result, "platform": origin["platform"]["revision"],
                      "uniffi": origin["uniffi_gitlink"], "generator_sha256": generator_hash}))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"error: {error}")
