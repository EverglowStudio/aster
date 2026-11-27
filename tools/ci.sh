#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
export CARGO_INCREMENTAL=0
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

if [[ "${1:-}" == check && $# -gt 1 ]]; then
    [[ "$2" == --packages && $# -gt 2 ]] || { echo 'Usage: tools/ci.sh check --packages <name>...' >&2; exit 2; }
    shift 2
    packages=(--manifest-path "${WEFT_CHECK_MANIFEST:-Cargo.toml}")
    for package in "$@"; do packages+=(-p "$package"); done
    cargo fmt "${packages[@]}" -- --check
    if [[ -n "${WEFT_CHECK_FEATURES:-}" ]]; then packages+=(--features "$WEFT_CHECK_FEATURES"); fi
    if [[ -n "${WEFT_CHECK_CONFIG:-}" ]]; then
        cargo() { command cargo "$1" --config "$WEFT_CHECK_CONFIG" "${@:2}"; }
    fi
    cargo clippy "${packages[@]}" --all-targets --locked -- -D clippy::dbg_macro -D clippy::await_holding_lock -D clippy::await_holding_refcell_ref
    cargo test "${packages[@]}" --locked --no-fail-fast
    cargo check "${packages[@]}" --locked --target wasm32-unknown-unknown
    exit 0
fi

case "${1:-all}" in
    fmt) format ;;
    clippy) lint ;;
    native) native ;;
    wasm) wasm ;;
    all|check) format; lint; native; wasm ;;
    *) echo 'Usage: tools/ci.sh [all|check|fmt|clippy|native|wasm]' >&2; exit 2 ;;
esac
