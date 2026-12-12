#!/usr/bin/env python3
"""Build aster-ffi Node N-API bindings from the resolved Weft source and run the Aster Node smoke."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
from apple_sources import (ROOT, build_generator, check_uniffi, digest,  # noqa: E402
                           metadata, output, owned_target, rust_sources, unique)


def run(argv: list[str], *, env: dict[str, str], timeout: int | None = None) -> str:
    result = subprocess.run(argv, cwd=ROOT, env=env, text=True, capture_output=True, timeout=timeout)
    if result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(argv)}")
    return result.stdout


def check_host(package_dir: Path, origin: dict, offline: bool) -> dict:
    manifest = package_dir / "native/hosts/napi/Cargo.toml"
    host = metadata(manifest, offline, platform=output(["rustc", "--print", "host-tuple"]))
    if Path(unique(host, "aster-ffi")["manifest_path"]).resolve() != ROOT / "crates/aster-ffi/Cargo.toml":
        raise RuntimeError("generated host does not use this Aster checkout")
    check_uniffi(host, Path(origin["uniffi"]["root"]), origin["platform_source"])
    for name in ("napi", "napi-derive", "napi-build", "napi-uniffi-engine"):
        if unique(host, name)["source"] != origin["napi_source"]:
            raise RuntimeError(f"{name} source differs from the generator's N-API engine")
    return {"manifest_sha256": digest(manifest), "lock_sha256": digest(manifest.with_name("Cargo.lock")),
            "napi_source": origin["napi_source"], "uniffi_revision": origin["uniffi"]["revision"]}


def inputs(offline: bool) -> dict:
    # The checkout may contain the caller's untracked Cargo output directory.
    return {**rust_sources(offline), "scripts": {
        name: digest(ROOT / "tools" / name)
        for name in ("apple_sources.py", "node-smoke.py", "node-smoke.mjs")
    }}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-dir", type=Path, default=None, help="Cargo target directory")
    parser.add_argument("--offline", action="store_true", help="Use offline Cargo metadata and builds")
    args = parser.parse_args()

    if args.target_dir:
        os.environ["CARGO_TARGET_DIR"] = str(owned_target(args.target_dir))
    origin = inputs(args.offline)
    target = owned_target(origin["cargo_target_directory"])
    package_dir = target / "bindings/aster-node"
    napi_cache = target / "binding-cache/aster-node"
    jobs = (os.environ.get("CARGO_BUILD_JOBS") or "").strip() or str(os.cpu_count() or 4)
    env = {
        **os.environ,
        "CARGO_TARGET_DIR": str(target),
        "WEFT_CARGO_CONSUMER_ROOT": str(ROOT),
        "WEFT_CARGO_CONSUMER_TARGET": str(target),
        "CARGO_BUILD_JOBS": jobs,
        "CARGO_INCREMENTAL": "0",
    }
    if args.offline:
        env["CARGO_NET_OFFLINE"] = "true"

    generator = build_generator(origin, env)
    generator_sha256 = digest(generator)
    run(
        [
            str(generator),
            "artifacts",
            "build",
            "--manifest-path",
            str(ROOT / "crates/aster-ffi/Cargo.toml"),
            "--target",
            "node",
            "--managed-layout",
            "--package-dir",
            str(package_dir),
            "--no-format",
            "--crate",
            "aster_ffi",
            "--napi-target-dir",
            str(napi_cache),
        ],
        env=env,
    )

    entry = package_dir / "src/ffi/node/index.js"
    receipt = check_host(package_dir, origin, args.offline)
    stdout = run(["node", str(ROOT / "tools/node-smoke.mjs"), str(entry)], env=env, timeout=60)
    if origin != inputs(args.offline) or digest(generator) != generator_sha256:
        raise RuntimeError("binding inputs changed during the Node smoke")
    payload = json.loads(stdout.strip())
    payload["host"] = receipt
    payload["binding_entry"] = str(entry)
    payload["generator"] = str(generator)
    payload["generator_sha256"] = generator_sha256
    payload["platform_revision"] = origin["platform"]["revision"]
    print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, json.JSONDecodeError, subprocess.TimeoutExpired) as error:
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1)
