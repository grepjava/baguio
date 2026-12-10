#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
GOOSE="${GOOSE:-goose}"

TESTS=(
    test_deque_and_steal
    test_join_and_cancel
    test_timers
    test_sync
    test_coro_scheduler
    test_stress
    test_slab_recycle
    test_lifecycle
    test_coro_wakers
    test_blocking_pool
    test_timer_wheel
    test_sync_extended
    test_select
    test_tcp_echo
    test_udp
    test_fs
    test_process
    test_signal
    test_diagnostics
    test_soak
)

BUILT_BINS=()
cleanup() {
    for bin in "${BUILT_BINS[@]}"; do
        rm -f "$bin"
    done
}
trap cleanup EXIT

echo "==> Using Goose compiler: ${GOOSE}"
PASSED=0
TOTAL=${#TESTS[@]}

for t in "${TESTS[@]}"; do
    src="${SCRIPT_DIR}/${t}.goose"
    bin="${SCRIPT_DIR}/${t}"
    echo "--- Building ${t} ---"
    "${GOOSE}" build "${src}" -o "${bin}"
    BUILT_BINS+=("${bin}")
    echo "--- Running ${t} ---"
    timeout 30 "${bin}"
    PASSED=$((PASSED + 1))
done

echo "==> All ${PASSED}/${TOTAL} baguio tests passed!"
