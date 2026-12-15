#!/usr/bin/env python3
"""Build and run the independent Aster document SDK in Chromium or Electron."""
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


def check_host(package: Path, web: bool, origin: dict, offline: bool) -> None:
    manifest = package / "native/hosts" / ("wasm" if web else "napi") / "Cargo.toml"
    platform = "wasm32-unknown-unknown" if web else output(["rustc", "--print", "host-tuple"])
    host = metadata(manifest, offline, platform=platform)
    if Path(unique(host, "aster-ffi")["manifest_path"]).resolve() != MANIFEST:
        raise RuntimeError("The generated host does not use this Aster checkout")
    check_uniffi(host, Path(origin["uniffi"]["root"]), origin["platform_source"])
    if runtime_sources(host, Path(origin["platform"]["root"])) != origin["runtime"]:
        raise RuntimeError("The generated host changed the Rust runtime or state source")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", choices=["web", "electron"])
    parser.add_argument("--offline", action="store_true", help="Use cached Cargo dependencies")
    args = parser.parse_args()
    web = args.host == "web"
    if not web and not os.environ.get("ASTER_ELECTRON"):
        parser.error("Set ASTER_ELECTRON to the Electron executable")
    origin = rust_sources(args.offline)
    target = owned_target(origin["cargo_target_directory"])
    env = dict(os.environ, CARGO_TARGET_DIR=str(target), CARGO_INCREMENTAL="0",
               CARGO_PROFILE_DEV_DEBUG="0", WEFT_CARGO_CONSUMER_ROOT=str(ROOT),
               WEFT_CARGO_CONSUMER_TARGET=str(target))
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"
    if web:
        env.setdefault("CC_wasm32_unknown_unknown", "clang")
        env.setdefault("AR_wasm32_unknown_unknown", "llvm-ar")
    flavor = "wasm" if web else "electron"
    directory = target / f"document-{flavor}"
    cache = target / "binding-cache" / f"documents-{flavor}"
    generator = build_generator(origin, env)
    generator_hash = digest(generator)
    library = document_library(env)
    subprocess.run([generator, "artifacts", "build", "--manifest-path", MANIFEST,
                    "--cargo-feature", "local-documents", "--library-path", library,
                    "--target", flavor, "--managed-layout", "--package-dir", directory / "sdk",
                    "--crate", "aster_ffi", "--no-format",
                    "--wasm-target-dir" if web else "--napi-target-dir", cache],
                   cwd=ROOT, env=env, check=True)
    check_host(directory / "sdk", web, origin, args.offline)
    result = output(["node", "examples/documents/run.mjs", args.host, str(directory)], env=env)
    if origin != rust_sources(args.offline) or digest(generator) != generator_hash:
        raise RuntimeError("Binding inputs changed while running the document example")
    print(json.dumps({**json.loads(result), "platform": origin["platform"]["revision"],
                      "uniffi": origin["uniffi_gitlink"], "generator_sha256": generator_hash}))


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"error: {error}")
