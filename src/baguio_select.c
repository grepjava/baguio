/* baguio_select.c — Multi-branch Select combinator (`bg_select_set`) supporting
 * heterogeneous wait sources (bounded Channel recv/send, unbounded Mpsc recv,
 * Oneshot, Notify, Watch, Broadcast, Mutex, RwLock read/write, CancellationToken,
 * JoinHandle, and Timing Wheel deadlines) with atomic single-winner claiming,
 * fair randomized vs biased polling, and automatic losing-waker cleanup.
 */

#include "baguio_internal.h"

struct bg_select_set {
    _Atomic int32_t  refs;
    _Atomic bool     claimed;
    _Atomic int32_t  deliver_gate; /* 2-party rendezvous between registerer & winner */
    _Atomic int64_t  winning_branch;
    _Atomic int64_t  winning_reason;
    _Atomic uint64_t timer_id;

    uint8_t          target_kind;  /* BG_WAKER_TASK or BG_WAKER_CORO */
    uint64_t         rt_handle;
    uint64_t         task_id;
    uint64_t         coro_coord;
    int64_t          coro_worker;
    int64_t          coro_slot;
};

static _Atomic uint64_t g_select_rng_seed = 0x243F6A8885A308D3ULL;

static inline uint64_t select_next_rand(void) {
    uint64_t z = atomic_fetch_add_explicit(&g_select_rng_seed, 0x9E3779B97F4A7C15ULL, memory_order_relaxed);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

static inline int64_t bg_select_pack_wake(int64_t branch, int64_t reason) {
    return BAGUIO_WAKE_SELECT_FLAG | ((branch & 0xFFFFLL) << 8) | (reason & 0xFFLL);
}

static void bg_select_cancel_timer(struct bg_select_set *sel) {
    uint64_t tid = atomic_exchange_explicit(&sel->timer_id, 0, memory_order_acq_rel);
    if (tid != 0 && sel->rt_handle != 0) {
        baguio_timer_cancel(sel->rt_handle, tid);
    }
}

void bg_select_ref(struct bg_select_set *sel) {
    if (!sel) return;
    atomic_fetch_add_explicit(&sel->refs, 1, memory_order_relaxed);
}

void bg_select_unref(struct bg_select_set *sel) {
    if (!sel) return;
    if (atomic_fetch_sub_explicit(&sel->refs, 1, memory_order_acq_rel) == 1) {
        free(sel);
    }
}

bool bg_select_is_claimed(struct bg_select_set *sel) {
    if (!sel) return true;
    return atomic_load_explicit(&sel->claimed, memory_order_acquire);
}

bool bg_select_try_claim(struct bg_select_set *sel, int64_t branch, int64_t reason) {
    if (!sel) return false;
    bool expected = false;
    if (atomic_compare_exchange_strong_explicit(
            &sel->claimed, &expected, true,
            memory_order_acq_rel, memory_order_acquire)) {
        atomic_store_explicit(&sel->winning_branch, branch, memory_order_release);
        atomic_store_explicit(&sel->winning_reason, reason, memory_order_release);
        return true;
    }
    return false;
}

void bg_select_deliver_and_unref(struct bg_select_set *sel, int64_t from_worker) {
    if (!sel) return;
    bg_select_cancel_timer(sel);

    /* Rendezvous with registering thread:
     *   - If we see 0 (we arrived before registering thread finished), leave
     *     delivery to registering thread so it returns synchronously without parking.
     *   - If we see 1 (registering thread already returned PARKED), wake now. */
    if (atomic_fetch_add_explicit(&sel->deliver_gate, 1, memory_order_acq_rel) == 1) {
        int64_t branch = atomic_load_explicit(&sel->winning_branch, memory_order_acquire);
        int64_t reason = atomic_load_explicit(&sel->winning_reason, memory_order_acquire);
        int64_t packed = bg_select_pack_wake(branch, reason);

        if (sel->target_kind == BG_WAKER_TASK) {
            if (sel->rt_handle != 0 && sel->task_id != 0) {
                baguio_task_wake(sel->rt_handle, from_worker, sel->task_id, packed);
            }
        } else if (sel->target_kind == BG_WAKER_CORO) {
            if (sel->coro_coord != 0) {
                baguio_coro_wake_slot(sel->coro_coord, sel->coro_worker, sel->coro_slot, packed);
            }
        }
    }

    bg_select_unref(sel);
}

void bg_select_notify_and_unref(struct bg_select_set *sel, int64_t branch,
                                int64_t from_worker, int64_t reason) {
    if (!sel) return;
    if (bg_select_try_claim(sel, branch, reason)) {
        bg_select_deliver_and_unref(sel, from_worker);
    } else {
        bg_select_unref(sel);
    }
}

static int64_t select_watch_impl(const baguio_select_spec_t *spec,
                                 uint8_t target_kind,
                                 uint64_t task_id,
                                 uint64_t c_handle,
                                 int64_t worker_id,
                                 int64_t slot_id,
                                 int64_t *reason_out,
                                 uint64_t *sel_handle_out) {
    if (sel_handle_out) *sel_handle_out = 0;
    if (!spec || spec->len <= 0) {
        if (reason_out) *reason_out = BAGUIO_WAKE_CANCELLED;
        return -1;
    }

    int64_t n = spec->len;
    if (n > BAGUIO_SELECT_MAX_BRANCHES) n = BAGUIO_SELECT_MAX_BRANCHES;

    struct bg_select_set *sel = (struct bg_select_set *)calloc(1, sizeof(struct bg_select_set));
    if (!sel) abort();
    atomic_init(&sel->refs, 1); /* caller's initial ref */
    atomic_init(&sel->claimed, false);
    atomic_init(&sel->deliver_gate, 0);
    atomic_init(&sel->winning_branch, -1);
    atomic_init(&sel->winning_reason, BAGUIO_WAKE_READY);
    atomic_init(&sel->timer_id, 0);

    sel->target_kind = target_kind;
    sel->rt_handle   = spec->rt_handle;
    sel->task_id     = task_id;
    sel->coro_coord  = c_handle;
    sel->coro_worker = worker_id;
    sel->coro_slot   = slot_id;

    int64_t order[BAGUIO_SELECT_MAX_BRANCHES];
    for (int64_t i = 0; i < n; i++) order[i] = i;

    if (!spec->biased && n > 1) {
        /* Fair Fisher-Yates permutation so all branches have uniform priority. */
        uint64_t r = select_next_rand();
        for (int64_t i = n - 1; i > 0; i--) {
            r = r * 6364136223846793005ULL + 1442695040888963407ULL;
            int64_t j = (int64_t)((r >> 33) % (uint64_t)(i + 1));
            int64_t tmp = order[i];
            order[i] = order[j];
            order[j] = tmp;
        }
    }

    int64_t cur_now = (spec->rt_handle != 0) ? baguio_rt_now_ns(spec->rt_handle) : baguio_clock_ns();
    int64_t pending_timer_branch = -1;
    int64_t pending_timer_dl = 0;
    bool won_locally = false;

    for (int64_t pos = 0; pos < n; pos++) {
        int64_t idx = order[pos];
        const baguio_select_branch_t *b = &spec->branches[idx];
        int64_t rc = 0;

        switch (b->kind) {
            case BAGUIO_SEL_CHAN_RECV:
                rc = bg_chan_register_recv_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_CHAN_SEND:
                rc = bg_chan_register_send_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_UNBOUNDED_RECV:
                rc = bg_unbounded_register_recv_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_ONESHOT:
                rc = bg_oneshot_register_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_NOTIFY:
                rc = bg_notify_register_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_WATCH:
                rc = bg_watch_register_select(b->handle, b->extra, sel, idx);
                break;
            case BAGUIO_SEL_BROADCAST:
                rc = bg_broadcast_register_select(b->handle, b->extra, sel, idx);
                break;
            case BAGUIO_SEL_MUTEX:
                rc = bg_mutex_register_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_RW_READ:
                rc = bg_rwlock_register_read_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_RW_WRITE:
                rc = bg_rwlock_register_write_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_CANCEL:
                rc = bg_cancel_token_register_select(b->handle, sel, idx);
                break;
            case BAGUIO_SEL_JOIN:
                rc = bg_join_register_select(b->handle, b->extra, sel, idx);
                break;
            case BAGUIO_SEL_IO_READABLE:
                rc = bg_io_register_readable_select(b->handle, b->extra, sel, idx);
                break;
            case BAGUIO_SEL_IO_WRITABLE:
                rc = bg_io_register_writable_select(b->handle, b->extra, sel, idx);
                break;
            case BAGUIO_SEL_TIMEOUT_AT: {
                int64_t dl = (int64_t)b->extra;
                if (dl <= cur_now) {
                    rc = bg_select_try_claim(sel, idx, BAGUIO_WAKE_TIMEOUT) ? 1 : -1;
                } else {
                    if (pending_timer_branch < 0 || dl < pending_timer_dl) {
                        pending_timer_branch = idx;
                        pending_timer_dl     = dl;
                    }
                    rc = 0;
                }
                break;
            }
            default:
                rc = 0;
                break;
        }

        if (rc == 1) {
            won_locally = true;
            break;
        }
        if (rc < 0) {
            /* Another branch already claimed concurrently; stop registering. */
            break;
        }
    }

    if (won_locally) {
        /* We atomically claimed `sel` ourselves — no external thread can deliver. */
        int64_t wb = atomic_load_explicit(&sel->winning_branch, memory_order_acquire);
        int64_t wr = atomic_load_explicit(&sel->winning_reason, memory_order_acquire);
        bg_select_cancel_timer(sel);
        bg_select_unref(sel);
        if (reason_out) *reason_out = wr;
        return wb;
    }

    /* Arm deferred timing-wheel timer only if not already claimed and rt_handle != 0. */
    if (pending_timer_branch >= 0 && spec->rt_handle != 0 &&
        !atomic_load_explicit(&sel->claimed, memory_order_acquire)) {
        uint64_t tid = bg_timer_at_ns_select(spec->rt_handle, pending_timer_dl, sel, pending_timer_branch);
        atomic_store_explicit(&sel->timer_id, tid, memory_order_release);
        if (atomic_load_explicit(&sel->claimed, memory_order_acquire)) {
            bg_select_cancel_timer(sel);
        }
    }

    /* Handshake with any concurrent external winner via deliver_gate. */
    if (atomic_fetch_add_explicit(&sel->deliver_gate, 1, memory_order_acq_rel) == 1) {
        /* External winner already ran deliver_and_unref and saw gate==0; return synchronously. */
        int64_t wb = atomic_load_explicit(&sel->winning_branch, memory_order_acquire);
        int64_t wr = atomic_load_explicit(&sel->winning_reason, memory_order_acquire);
        bg_select_cancel_timer(sel);
        bg_select_unref(sel);
        if (reason_out) *reason_out = wr;
        return wb;
    }

    /* Parked! External winner (or local coro timer) will deliver when triggered. */
    if (sel_handle_out) {
        bg_select_ref(sel);
        *sel_handle_out = (uint64_t)(uintptr_t)sel;
    }
    bg_select_unref(sel);
    return -1;
}

int64_t baguio_select_watch_task(const baguio_select_spec_t *spec, uint64_t task_id, int64_t *reason_out) {
    int64_t res = select_watch_impl(spec, BG_WAKER_TASK, task_id, 0, -1, -1, reason_out, NULL);
    if (res < 0 && spec) {
        bg_task_set_wait(spec->rt_handle, task_id, BAGUIO_WAIT_SELECT, (uint64_t)spec->len);
    }
    return res;
}

int64_t baguio_select_watch_coro(const baguio_select_spec_t *spec, uint64_t c_handle,
                                 int64_t worker_id, int64_t slot_id,
                                 int64_t *reason_out, uint64_t *sel_handle_out) {
    return select_watch_impl(spec, BG_WAKER_CORO, 0, c_handle, worker_id, slot_id, reason_out, sel_handle_out);
}

bool baguio_select_cancel_handle(uint64_t sel_handle, int64_t branch_idx, int64_t reason) {
    struct bg_select_set *sel = (struct bg_select_set *)(uintptr_t)sel_handle;
    if (!sel) return false;
    if (bg_select_try_claim(sel, branch_idx, reason)) {
        bg_select_cancel_timer(sel);
        return true;
    }
    return false;
}

void baguio_select_release_handle(uint64_t sel_handle) {
    struct bg_select_set *sel = (struct bg_select_set *)(uintptr_t)sel_handle;
    if (!sel) return;
    bg_select_unref(sel);
}
