#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

format() {
    cargo fmt --all -- --check
}

lint() {
    cargo clippy --workspace --all-targets --locked -- \
        -D clippy::await_holding_lock -D clippy::await_holding_refcell_ref -D clippy::dbg_macro
}

native() {
    cargo test --workspace --locked --no-fail-fast
}

wasm() {
    cargo check --workspace --locked --target wasm32-unknown-unknown
}

case "${1:-all}" in
    fmt) format ;;
    clippy) lint ;;
    native) native ;;
    wasm) wasm ;;
    all|check) format; lint; native; wasm ;;
    *) echo 'Usage: tools/ci.sh [all|check|fmt|clippy|native|wasm]' >&2; exit 2 ;;
esac
