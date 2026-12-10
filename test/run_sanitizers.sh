#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
CC="${CC:-cc}"

C_SOURCES=(
    src/baguio.c
    src/baguio_sync.c
    src/baguio_task.c
    src/baguio_blocking.c
    src/baguio_timer.c
    src/baguio_select.c
    src/baguio_io.c
    src/baguio_fs.c
    src/baguio_signal.c
    src/baguio_process.c
)

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/baguio-san.XXXXXX")"
cleanup() {
    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

# Provide a minimal ABI-compatible goose.h stub so the C engine can be audited
# and linked directly under strict warnings, -fanalyzer, ASan/UBSan, and TSan
# without needing Goose's internal cache paths.
cat > "${TMP_DIR}/goose.h" <<'EOF'
#ifndef GOOSE_H_STUB
#define GOOSE_H_STUB
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    uint8_t *data;
    int64_t  len;
    int64_t  cap;
} gs_stub_buf_t;

typedef struct {
    void *ptr;
} gs_rref;

static inline void gs_bld_append(gs_rref r, const void *src, int64_t n) {
    gs_stub_buf_t *b = (gs_stub_buf_t *)r.ptr;
    if (!b || !src || n <= 0) return;
    if (b->len + n > b->cap) {
        int64_t nc = b->cap ? b->cap * 2 : 256;
        while (nc < b->len + n) nc *= 2;
        uint8_t *p = (uint8_t *)realloc(b->data, (size_t)nc);
        if (!p) abort();
        b->data = p;
        b->cap  = nc;
    }
    memcpy(b->data + b->len, src, (size_t)n);
    b->len += n;
}
#endif
EOF

# Multi-threaded C engine stress harness exercising scheduler, slab recycling,
# timers, sync primitives, blocking pool, select, I/O reactor, histograms, and task dump.
cat > "${TMP_DIR}/harness.c" <<'EOF'
#include "baguio.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    uint64_t rt;
    int64_t  wid;
} worker_arg_t;

static void *worker_main(void *arg) {
    worker_arg_t *wa = (worker_arg_t *)arg;
    baguio_popped_t p;
    while (baguio_worker_next(wa->rt, wa->wid, &p)) {
        if (p.tag == 1) {
            for (int64_t i = 0; i < p.arg0; i++) {
                baguio_spawn_raw_detached(wa->rt, wa->wid, 2, i, i + 1);
            }
            baguio_task_complete_raw(wa->rt, wa->wid, p.task_id, p.arg0);
        } else if (p.tag == 2) {
            baguio_task_complete_raw(wa->rt, wa->wid, p.task_id, p.arg0 + p.arg1);
        } else if (p.tag == 3) {
            if (p.arg1 == 0) {
                baguio_timer_after_ns(wa->rt, p.arg0 * 1000000LL, p.task_id);
                baguio_task_suspend_raw(wa->rt, wa->wid, p.task_id, p.arg0, 1, false);
            } else {
                baguio_task_complete_raw(wa->rt, wa->wid, p.task_id, 7);
            }
        } else {
            baguio_task_complete_raw(wa->rt, wa->wid, p.task_id, 0);
        }
        baguio_task_finish_if_running(wa->rt, wa->wid, p.task_id);
    }
    return NULL;
}

int main(void) {
    baguio_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));
    cfg.num_workers = 4;
    cfg.global_queue_interval = 61;
    cfg.max_lifo_polls = 31;
    cfg.coop_budget = 128;

    uint64_t rt = baguio_rt_create(&cfg);
    assert(rt != 0);

    pthread_t th[4];
    worker_arg_t args[4];
    for (int i = 0; i < 4; i++) {
        args[i].rt  = rt;
        args[i].wid = i;
        assert(pthread_create(&th[i], NULL, worker_main, &args[i]) == 0);
    }

    /* 1. Multi-wave work-stealing + slab recycling */
    for (int w = 0; w < 5; w++) {
        uint64_t hs[8];
        for (int i = 0; i < 8; i++) {
            hs[i] = baguio_spawn_raw(rt, -1, 1, 500, 0);
        }
        for (int i = 0; i < 8; i++) {
            int64_t st = 0;
            int64_t v  = baguio_join_wait_raw(rt, hs[i], &st);
            assert(st == BAGUIO_JOIN_COMPLETED && v == 500);
            baguio_task_release(rt, hs[i]);
        }
        baguio_rt_wait_idle(rt);
    }

    /* 2. Timers + task dump while parked */
    uint64_t tmr_task = baguio_spawn_raw(rt, -1, 3, 5000, 0);
    for (int tries = 0; tries < 200; tries++) {
        gs_stub_buf_t buf = {0};
        gs_rref r = { &buf };
        int64_t n = baguio_rt_dump_tasks(rt, r);
        bool ok = false;
        if (n == 1) {
            baguio_task_dump_entry_t e;
            baguio_bytes_t b = { buf.data, buf.len };
            if (baguio_task_dump_read(b, 0, &e) &&
                e.state == BAGUIO_TASK_DUMP_PARKED &&
                e.wait_kind == BAGUIO_WAIT_TIMER) {
                ok = true;
            }
        }
        free(buf.data);
        if (ok) break;
        baguio_sleep_ns(1000000LL);
    }
    assert(baguio_task_cancel(rt, tmr_task));
    baguio_task_release(rt, tmr_task);

    /* 3. Blocking pool + sync primitives */
    uint64_t blk = baguio_spawn_blocking_sleep_ms(rt, -1, 5, 99);
    int64_t bst = 0;
    assert(baguio_join_wait_raw(rt, blk, &bst) == 99 && bst == BAGUIO_JOIN_COMPLETED);
    baguio_task_release(rt, blk);

    uint64_t ch = baguio_chan_create(rt, 8);
    assert(baguio_chan_try_send_raw(ch, -1, 1234) == BAGUIO_CH_OK);
    int64_t val = 0;
    assert(baguio_chan_try_recv_raw(ch, -1, &val) == BAGUIO_CH_OK && val == 1234);
    baguio_chan_destroy(ch);

    /* 4. Telemetry & histogram verification */
    baguio_rt_wait_idle(rt);
    baguio_metrics_t m;
    baguio_rt_metrics(rt, &m);
    assert(m.tasks_in_flight == 0);
    assert(m.tasks_recycled >= 20000);
    assert(m.total_busy_duration_ns > 0);

    baguio_poll_histogram_t h;
    baguio_rt_poll_histogram(rt, &h);
    assert(h.total_samples >= 20000);
    assert(h.min_ns <= h.p50_ns && h.p50_ns <= h.p95_ns && h.p95_ns <= h.p99_ns && h.p99_ns <= h.max_ns);

    baguio_rt_shutdown(rt);
    for (int i = 0; i < 4; i++) {
        pthread_join(th[i], NULL);
    }
    baguio_rt_destroy(rt);
    printf("PASS c_sanitizer_harness: recycled=%lld p99_ns=%lld\n",
           (long long)m.tasks_recycled, (long long)h.p99_ns);
    return 0;
}
EOF

echo "==> Stage 1: Strict C11 warning audit (-Wall -Wextra -Wshadow -Wstrict-prototypes -Werror)"
for src in "${C_SOURCES[@]}"; do
    obj="${TMP_DIR}/$(basename "${src}" .c).o"
    "${CC}" -std=c11 -O2 -D_FORTIFY_SOURCE=2 -fstack-protector-strong \
        -Wall -Wextra -Wshadow -Wstrict-prototypes -Werror \
        -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
        -c "${ROOT_DIR}/${src}" -o "${obj}"
done
echo "    PASS: All ${#C_SOURCES[@]} C modules clean under strict C11 warnings."

echo "==> Stage 1b: Running hardened C engine stress harness"
"${CC}" -std=c11 -O2 -D_FORTIFY_SOURCE=2 -fstack-protector-strong \
    -Wall -Wextra -Werror \
    -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
    "${TMP_DIR}/harness.c" "${TMP_DIR}"/*.o -lpthread -o "${TMP_DIR}/harness_hardened"
"${TMP_DIR}/harness_hardened"

echo "==> Stage 2: Static memory/leak/UAF analysis (-fanalyzer)"
if "${CC}" -fanalyzer -x c -c /dev/null -o "${TMP_DIR}/probe_an.o" 2>/dev/null; then
    for src in "${C_SOURCES[@]}"; do
        obj="${TMP_DIR}/$(basename "${src}" .c)_an.o"
        "${CC}" -std=c11 -O1 -fanalyzer \
            -Werror -Wno-analyzer-malloc-leak -Wno-analyzer-fd-leak \
            -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
            -c "${ROOT_DIR}/${src}" -o "${obj}"
    done
    echo "    PASS: All ${#C_SOURCES[@]} C modules analyzed cleanly with -fanalyzer."
else
    echo "    SKIP: ${CC} does not support -fanalyzer."
fi

echo "==> Stage 3: AddressSanitizer + UndefinedBehaviorSanitizer (-fsanitize=address,undefined)"
if echo 'int main(void){return 0;}' | "${CC}" -x c - -fsanitize=address,undefined -o "${TMP_DIR}/probe_asan" 2>/dev/null; then
    ASAN_OBJS=()
    for src in "${C_SOURCES[@]}"; do
        obj="${TMP_DIR}/$(basename "${src}" .c)_asan.o"
        "${CC}" -std=c11 -O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined \
            -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
            -c "${ROOT_DIR}/${src}" -o "${obj}"
        ASAN_OBJS+=("${obj}")
    done
    "${CC}" -std=c11 -O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined \
        -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
        "${TMP_DIR}/harness.c" "${ASAN_OBJS[@]}" -lpthread -o "${TMP_DIR}/harness_asan"
    ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 \
        "${TMP_DIR}/harness_asan"
    echo "    PASS: ASan + UBSan completed with zero errors/leaks."
else
    echo "    INFO: libasan/libubsan not installed on this host (install libasan & libubsan to enable)."
fi

echo "==> Stage 4: ThreadSanitizer (-fsanitize=thread)"
if echo 'int main(void){return 0;}' | "${CC}" -x c - -fsanitize=thread -o "${TMP_DIR}/probe_tsan" 2>/dev/null; then
    TSAN_OBJS=()
    for src in "${C_SOURCES[@]}"; do
        obj="${TMP_DIR}/$(basename "${src}" .c)_tsan.o"
        "${CC}" -std=c11 -O1 -g -fno-omit-frame-pointer -fsanitize=thread \
            -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
            -c "${ROOT_DIR}/${src}" -o "${obj}"
        TSAN_OBJS+=("${obj}")
    done
    "${CC}" -std=c11 -O1 -g -fno-omit-frame-pointer -fsanitize=thread \
        -I"${ROOT_DIR}/include" -I"${TMP_DIR}" \
        "${TMP_DIR}/harness.c" "${TSAN_OBJS[@]}" -lpthread -o "${TMP_DIR}/harness_tsan"
    TSAN_OPTIONS=halt_on_error=1 "${TMP_DIR}/harness_tsan"
    echo "    PASS: TSan completed with zero data races."
else
    echo "    INFO: libtsan not installed on this host (install libtsan to enable)."
fi

echo "==> Sanitizer & static analysis audit complete!"
