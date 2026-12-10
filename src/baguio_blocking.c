/* baguio_blocking.c — Dedicated dynamic blocking thread pool & block_in_place
 * support for baguio (Phase 2).
 *
 * Mirrors Tokio's blocking pool semantics:
 *   - FIFO queue of blocking jobs decoupled from async work-stealing workers.
 *   - On-demand OS thread scaling up to `max_blocking_threads` (default 512).
 *   - Idle blocking threads tear down automatically after `blocking_keep_alive_ms`
 *     (default 10,000 ms).
 *   - Supports two lanes sharing one pool budget & observability counters:
 *       Lane A: Native C blocking OS threads (`baguio_spawn_blocking_native`,
 *               `baguio_spawn_blocking_sleep_ms`, used by async fs / C FFI).
 *       Lane B: Goose `thread_fn` blocking workers (`baguio_blocking_enqueue_*`,
 *               `baguio_blocking_next_goose`) for arbitrary Goose blocking jobs.
 *   - All blocking jobs allocate standard slab `JoinHandle`s and participate in
 *     `tasks_in_flight`, `watch_join`, `Wait.Join`, `shutdown`, and `shutdown_timeout`.
 */

#include "baguio_internal.h"

#ifdef _WIN32
#include <process.h>
#endif

/* ==========================================================================
 * OS-Level Blocking Sleep (never touches async worker timers)
 * ========================================================================== */

void baguio_sleep_ns(int64_t ns) {
    if (ns <= 0) return;
#ifdef _WIN32
    DWORD ms = (DWORD)((ns + 999999LL) / 1000000LL);
    if (ms == 0) ms = 1;
    Sleep(ms);
#else
    struct timespec req;
    req.tv_sec  = (time_t)(ns / 1000000000LL);
    req.tv_nsec = (long)(ns % 1000000000LL);
    struct timespec rem;
    while (nanosleep(&req, &rem) == -1 && errno == EINTR) {
        req = rem;
    }
#endif
}

/* ==========================================================================
 * Blocking Pool Data Structures
 * ========================================================================== */

typedef struct {
    uint64_t             task_id;
    baguio_blocking_fn_t fn;
    void                *user_ctx;
} bg_native_job_t;

typedef struct {
    bool    in_use;
    bool    started;
    bool    tid_ready;
    bool    exited;
    int64_t tid;
} bg_goose_slot_t;

struct bg_blocking_pool {
    bg_runtime_t *rt;
    uint64_t      rt_handle;
    int64_t       max_threads;
    int64_t       keep_alive_ns;

    bg_mutex_t    mu;
    bg_cond_t     native_cv;
    bg_cond_t     goose_cv;
    bg_cond_t     all_exited_cv;
    bg_cond_t     goose_exit_cv;

    bool          shutdown_graceful;
    bool          shutdown_now;
    bool          destroying;

    /* Lane A: Native C blocking FIFO ring + OS threads */
    bg_native_job_t *native_queue;
    size_t           native_cap;
    size_t           native_head;
    size_t           native_count;
    int64_t          native_alive;
    int64_t          native_idle;
    int64_t          native_starting;

    /* Lane B: Goose thread_fn blocking FIFO ring + slot table + exited tid reaping */
    uint64_t        *goose_queue;
    size_t           goose_cap;
    size_t           goose_head;
    size_t           goose_count;
    int64_t          goose_alive;
    int64_t          goose_idle;
    int64_t          goose_starting;
    int64_t          goose_unregistered;

    bg_goose_slot_t *goose_slots;
    size_t           goose_slots_len;
    size_t           goose_slots_cap;

    int64_t         *exited_tids;
    size_t           exited_tids_len;
    size_t           exited_tids_cap;
};

typedef struct bg_blocking_pool bg_blocking_pool_t;

/* ==========================================================================
 * Ring Buffer & Slot Helpers (caller holds bp->mu)
 * ========================================================================== */

static void bp_native_push_locked(bg_blocking_pool_t *bp, bg_native_job_t job) {
    if (bp->native_count == bp->native_cap) {
        size_t new_cap = bp->native_cap ? bp->native_cap * 2u : 64u;
        bg_native_job_t *q = (bg_native_job_t *)malloc(new_cap * sizeof(bg_native_job_t));
        if (!q) abort();
        size_t mask = bp->native_cap ? (bp->native_cap - 1u) : 0u;
        for (size_t i = 0; i < bp->native_count; i++) {
            q[i] = bp->native_queue[(bp->native_head + i) & mask];
        }
        free(bp->native_queue);
        bp->native_queue = q;
        bp->native_cap   = new_cap;
        bp->native_head  = 0;
    }
    size_t mask = bp->native_cap - 1u;
    bp->native_queue[(bp->native_head + bp->native_count) & mask] = job;
    bp->native_count++;
}

static bool bp_native_pop_locked(bg_blocking_pool_t *bp, bg_native_job_t *out) {
    if (bp->native_count == 0) return false;
    size_t mask = bp->native_cap - 1u;
    *out = bp->native_queue[bp->native_head & mask];
    bp->native_head = (bp->native_head + 1u) & mask;
    bp->native_count--;
    return true;
}

static void bp_goose_push_locked(bg_blocking_pool_t *bp, uint64_t task_id) {
    if (bp->goose_count == bp->goose_cap) {
        size_t new_cap = bp->goose_cap ? bp->goose_cap * 2u : 64u;
        uint64_t *q = (uint64_t *)malloc(new_cap * sizeof(uint64_t));
        if (!q) abort();
        size_t mask = bp->goose_cap ? (bp->goose_cap - 1u) : 0u;
        for (size_t i = 0; i < bp->goose_count; i++) {
            q[i] = bp->goose_queue[(bp->goose_head + i) & mask];
        }
        free(bp->goose_queue);
        bp->goose_queue = q;
        bp->goose_cap   = new_cap;
        bp->goose_head  = 0;
    }
    size_t mask = bp->goose_cap - 1u;
    bp->goose_queue[(bp->goose_head + bp->goose_count) & mask] = task_id;
    bp->goose_count++;
}

static bool bp_goose_pop_locked(bg_blocking_pool_t *bp, uint64_t *out) {
    if (bp->goose_count == 0) return false;
    size_t mask = bp->goose_cap - 1u;
    *out = bp->goose_queue[bp->goose_head & mask];
    bp->goose_head = (bp->goose_head + 1u) & mask;
    bp->goose_count--;
    return true;
}

static int64_t bp_alloc_goose_slot_locked(bg_blocking_pool_t *bp) {
    for (size_t i = 0; i < bp->goose_slots_len; i++) {
        if (!bp->goose_slots[i].in_use) {
            bg_goose_slot_t *s = &bp->goose_slots[i];
            s->in_use    = true;
            s->started   = false;
            s->tid_ready = false;
            s->exited    = false;
            s->tid       = 0;
            return (int64_t)i;
        }
    }
    if (bp->goose_slots_len == bp->goose_slots_cap) {
        size_t new_cap = bp->goose_slots_cap ? bp->goose_slots_cap * 2u : 32u;
        bg_goose_slot_t *arr = (bg_goose_slot_t *)realloc(bp->goose_slots, new_cap * sizeof(bg_goose_slot_t));
        if (!arr) abort();
        bp->goose_slots     = arr;
        bp->goose_slots_cap = new_cap;
    }
    size_t idx = bp->goose_slots_len++;
    bg_goose_slot_t *s = &bp->goose_slots[idx];
    s->in_use    = true;
    s->started   = false;
    s->tid_ready = false;
    s->exited    = false;
    s->tid       = 0;
    return (int64_t)idx;
}

static void bp_push_exited_tid_locked(bg_blocking_pool_t *bp, int64_t tid) {
    if (bp->exited_tids_len == bp->exited_tids_cap) {
        size_t new_cap = bp->exited_tids_cap ? bp->exited_tids_cap * 2u : 32u;
        int64_t *arr = (int64_t *)realloc(bp->exited_tids, new_cap * sizeof(int64_t));
        if (!arr) abort();
        bp->exited_tids     = arr;
        bp->exited_tids_cap = new_cap;
    }
    bp->exited_tids[bp->exited_tids_len++] = tid;
}

static inline bool bp_should_exit_idle_locked(const bg_blocking_pool_t *bp) {
    if (bp->shutdown_now || bp->destroying) return true;
    if (bp->shutdown_graceful && bg_rt_tasks_in_flight(bp->rt) <= 0) return true;
    return false;
}

/* ==========================================================================
 * Pool Lifecycle & Observability
 * ========================================================================== */

bg_blocking_pool_t *bg_blocking_pool_create(bg_runtime_t *rt, int64_t max_threads,
                                            int64_t keep_alive_ms) {
    bg_blocking_pool_t *bp = (bg_blocking_pool_t *)calloc(1, sizeof(bg_blocking_pool_t));
    if (!bp) abort();

    bp->rt            = rt;
    bp->rt_handle     = (uint64_t)(uintptr_t)rt;
    bp->max_threads   = (max_threads > 0) ? max_threads : 512;
    bp->keep_alive_ns = ((keep_alive_ms > 0) ? keep_alive_ms : 10000) * 1000000LL;

    bg_mutex_init(&bp->mu);
    bg_cond_init(&bp->native_cv);
    bg_cond_init(&bp->goose_cv);
    bg_cond_init(&bp->all_exited_cv);
    bg_cond_init(&bp->goose_exit_cv);
    return bp;
}

void bg_blocking_pool_wake_all(bg_blocking_pool_t *bp) {
    if (!bp) return;
    bg_mutex_lock(&bp->mu);
    bg_cond_broadcast(&bp->native_cv);
    bg_cond_broadcast(&bp->goose_cv);
    bg_cond_broadcast(&bp->goose_exit_cv);
    bg_mutex_unlock(&bp->mu);
}

void bg_blocking_pool_shutdown(bg_blocking_pool_t *bp, bool immediate) {
    if (!bp) return;

    uint64_t *to_cancel = NULL;
    size_t cancel_len = 0;

    bg_mutex_lock(&bp->mu);
    bp->shutdown_graceful = true;
    if (immediate) {
        bp->shutdown_now = true;
        size_t total_queued = bp->native_count + bp->goose_count;
        if (total_queued > 0) {
            to_cancel = (uint64_t *)malloc(total_queued * sizeof(uint64_t));
            if (!to_cancel) abort();
            bg_native_job_t nj;
            while (bp_native_pop_locked(bp, &nj)) {
                to_cancel[cancel_len++] = nj.task_id;
            }
            uint64_t gid = 0;
            while (bp_goose_pop_locked(bp, &gid)) {
                to_cancel[cancel_len++] = gid;
            }
        }
    }
    bg_cond_broadcast(&bp->native_cv);
    bg_cond_broadcast(&bp->goose_cv);
    bg_cond_broadcast(&bp->goose_exit_cv);
    bg_mutex_unlock(&bp->mu);

    if (to_cancel) {
        for (size_t i = 0; i < cancel_len; i++) {
            if (to_cancel[i] != 0) {
                baguio_task_cancel(bp->rt_handle, to_cancel[i]);
            }
        }
        free(to_cancel);
    }
}

void bg_blocking_pool_destroy(bg_blocking_pool_t *bp) {
    if (!bp) return;

    bg_blocking_pool_shutdown(bp, true);

    bg_mutex_lock(&bp->mu);
    bp->destroying = true;
    bg_cond_broadcast(&bp->native_cv);
    bg_cond_broadcast(&bp->goose_cv);
    while (bp->native_alive > 0 || bp->goose_alive > 0) {
        bg_cond_wait(&bp->all_exited_cv, &bp->mu);
    }
    bg_mutex_unlock(&bp->mu);

    free(bp->native_queue);
    free(bp->goose_queue);
    free(bp->goose_slots);
    free(bp->exited_tids);

    bg_cond_destroy(&bp->goose_exit_cv);
    bg_cond_destroy(&bp->all_exited_cv);
    bg_cond_destroy(&bp->goose_cv);
    bg_cond_destroy(&bp->native_cv);
    bg_mutex_destroy(&bp->mu);
    free(bp);
}

void bg_blocking_pool_metrics(bg_blocking_pool_t *bp,
                              int64_t *threads_alive_out,
                              int64_t *threads_idle_out,
                              int64_t *queue_depth_out) {
    if (!bp) {
        if (threads_alive_out) *threads_alive_out = 0;
        if (threads_idle_out)  *threads_idle_out  = 0;
        if (queue_depth_out)   *queue_depth_out   = 0;
        return;
    }
    bg_mutex_lock(&bp->mu);
    int64_t alive = bp->native_alive + bp->goose_alive;
    int64_t idle  = bp->native_idle + bp->goose_idle;
    int64_t qlen  = (int64_t)(bp->native_count + bp->goose_count);
    bg_mutex_unlock(&bp->mu);

    if (threads_alive_out) *threads_alive_out = alive;
    if (threads_idle_out)  *threads_idle_out  = idle;
    if (queue_depth_out)   *queue_depth_out   = qlen;
}

/* ==========================================================================
 * Lane A: Native C Blocking OS Thread Pool
 * ========================================================================== */

static void native_worker_run(bg_blocking_pool_t *bp) {
    bg_mutex_lock(&bp->mu);
    bp->native_starting--;

    for (;;) {
        bg_native_job_t job;
        bool has_job = bp_native_pop_locked(bp, &job);

        if (!has_job) {
            if (bp_should_exit_idle_locked(bp)) {
                break;
            }
            bp->native_idle++;
            int64_t deadline = baguio_clock_ns() + bp->keep_alive_ns;
            while (bp->native_count == 0 && !bp_should_exit_idle_locked(bp)) {
                if (baguio_clock_ns() >= deadline) {
                    break;
                }
                bg_cond_timedwait_ns(&bp->native_cv, &bp->mu, deadline);
            }
            bp->native_idle--;

            has_job = bp_native_pop_locked(bp, &job);
            if (!has_job) {
                /* Either keep_alive expired or shutdown triggered. */
                if (bp_should_exit_idle_locked(bp) || baguio_clock_ns() >= deadline) {
                    break;
                }
                continue;
            }
        }

        bg_mutex_unlock(&bp->mu);

        if (bg_rt_begin_blocking_task(bp->rt, job.task_id, NULL)) {
            if (job.fn) {
                job.fn(bp->rt_handle, job.task_id, job.user_ctx);
            }
            bg_rt_finish_blocking_if_running(bp->rt_handle, job.task_id);
        }

        bg_mutex_lock(&bp->mu);
    }

    bp->native_alive--;
    if (bp->native_alive == 0 && bp->goose_alive == 0) {
        bg_cond_broadcast(&bp->all_exited_cv);
    }
    bg_mutex_unlock(&bp->mu);
}

#ifdef _WIN32
static unsigned __stdcall native_worker_entry(void *arg) {
    native_worker_run((bg_blocking_pool_t *)arg);
    return 0;
}

static bool bp_spawn_native_os_thread(bg_blocking_pool_t *bp) {
    uintptr_t h = _beginthreadex(NULL, 0, native_worker_entry, bp, 0, NULL);
    if (h == 0) return false;
    CloseHandle((HANDLE)h);
    return true;
}
#else
static void *native_worker_entry(void *arg) {
    native_worker_run((bg_blocking_pool_t *)arg);
    return NULL;
}

static bool bp_spawn_native_os_thread(bg_blocking_pool_t *bp) {
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0) return false;
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_t th;
    int rc = pthread_create(&th, &attr, native_worker_entry, bp);
    pthread_attr_destroy(&attr);
    return rc == 0;
}
#endif

static uint64_t bp_enqueue_native_impl(uint64_t rt_handle, int64_t from_worker,
                                       uint64_t tag, int64_t arg0, int64_t arg1,
                                       baguio_blocking_fn_t fn, void *user_ctx) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    bg_blocking_pool_t *bp = bg_rt_get_blocking_pool(rt);
    if (!bp) return 0;

    bg_mutex_lock(&bp->mu);
    if (bp->shutdown_now || bp->destroying) {
        bg_mutex_unlock(&bp->mu);
        return 0;
    }
    bg_mutex_unlock(&bp->mu);

    uint64_t tid = bg_rt_alloc_blocking_task(rt, from_worker, tag, arg0, arg1, NULL, 0, false);
    if (tid == 0) return 0;

    bool should_spawn = false;
    bool rejected = false;
    bg_mutex_lock(&bp->mu);
    if (bp->shutdown_now || bp->destroying) {
        rejected = true;
    } else {
        bg_native_job_t job;
        job.task_id  = tid;
        job.fn       = fn;
        job.user_ctx = user_ctx;
        bp_native_push_locked(bp, job);

        int64_t total_alive = bp->native_alive + bp->goose_alive;
        int64_t avail_native = bp->native_idle + bp->native_starting;
        if ((int64_t)bp->native_count > avail_native &&
            (total_alive < bp->max_threads || (bp->native_alive == 0 && bp->max_threads > 0))) {
            bp->native_alive++;
            bp->native_starting++;
            should_spawn = true;
        } else {
            bg_cond_signal(&bp->native_cv);
        }
    }
    bg_mutex_unlock(&bp->mu);

    if (rejected) {
        baguio_task_cancel(rt_handle, tid);
        return tid;
    }

    if (should_spawn) {
        if (!bp_spawn_native_os_thread(bp)) {
            bg_mutex_lock(&bp->mu);
            bp->native_alive--;
            bp->native_starting--;
            if (bp->native_alive == 0 && bp->goose_alive == 0) {
                bg_cond_broadcast(&bp->all_exited_cv);
            }
            bg_cond_signal(&bp->native_cv);
            bg_mutex_unlock(&bp->mu);
        }
    }

    return tid;
}

uint64_t baguio_spawn_blocking_native(uint64_t rt_handle, int64_t from_worker,
                                      baguio_blocking_fn_t fn, void *user_ctx) {
    return bp_enqueue_native_impl(rt_handle, from_worker, 0, 0, 0, fn, user_ctx);
}

static void bg_sleep_ms_native_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    (void)user_ctx;
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    int64_t delay_ms   = t->arg0;
    int64_t result_val = t->arg1;
    if (delay_ms > 0) {
        baguio_sleep_ns(delay_ms * 1000000LL);
    }
    baguio_task_complete_raw(rt_handle, -1, task_id, result_val);
}

uint64_t baguio_spawn_blocking_sleep_ms(uint64_t rt_handle, int64_t from_worker,
                                        int64_t delay_ms, int64_t result_val) {
    return bp_enqueue_native_impl(rt_handle, from_worker, 0, delay_ms, result_val,
                                  bg_sleep_ms_native_fn, NULL);
}

/* ==========================================================================
 * Lane B: Goose `thread_fn` Blocking Pool Coordinator
 * ========================================================================== */

static uint64_t bp_enqueue_goose_impl(uint64_t rt_handle, int64_t from_worker,
                                      uint64_t tag, int64_t arg0, int64_t arg1,
                                      const uint8_t *bytes_data, int64_t bytes_len,
                                      int64_t *spawn_slot_out) {
    if (spawn_slot_out) *spawn_slot_out = -1;

    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    bg_blocking_pool_t *bp = bg_rt_get_blocking_pool(rt);
    if (!bp) return 0;

    bg_mutex_lock(&bp->mu);
    if (bp->shutdown_now || bp->destroying) {
        bg_mutex_unlock(&bp->mu);
        return 0;
    }
    bg_mutex_unlock(&bp->mu);

    uint64_t tid = bg_rt_alloc_blocking_task(rt, from_worker, tag, arg0, arg1,
                                             bytes_data, bytes_len, false);
    if (tid == 0) return 0;

    int64_t spawn_slot = -1;
    bool rejected = false;

    bg_mutex_lock(&bp->mu);
    if (bp->shutdown_now || bp->destroying) {
        rejected = true;
    } else {
        bp_goose_push_locked(bp, tid);

        int64_t total_alive = bp->native_alive + bp->goose_alive;
        int64_t avail_goose = bp->goose_idle + bp->goose_starting;
        if (spawn_slot_out &&
            (int64_t)bp->goose_count > avail_goose &&
            (total_alive < bp->max_threads || (bp->goose_alive == 0 && bp->max_threads > 0))) {
            spawn_slot = bp_alloc_goose_slot_locked(bp);
            bp->goose_alive++;
            bp->goose_starting++;
            bp->goose_unregistered++;
        } else {
            bg_cond_signal(&bp->goose_cv);
        }
    }
    bg_mutex_unlock(&bp->mu);

    if (rejected) {
        baguio_task_cancel(rt_handle, tid);
        return tid;
    }

    if (spawn_slot_out) *spawn_slot_out = spawn_slot;
    return tid;
}

uint64_t baguio_blocking_enqueue_raw(uint64_t rt_handle, int64_t from_worker,
                                     uint64_t tag, int64_t arg0, int64_t arg1,
                                     int64_t *spawn_slot_out) {
    return bp_enqueue_goose_impl(rt_handle, from_worker, tag, arg0, arg1,
                                 NULL, 0, spawn_slot_out);
}

uint64_t baguio_blocking_enqueue_bytes(uint64_t rt_handle, int64_t from_worker,
                                       uint64_t tag, baguio_bytes_t payload,
                                       int64_t *spawn_slot_out) {
    return bp_enqueue_goose_impl(rt_handle, from_worker, tag, 0, 0,
                                 payload.data, payload.len, spawn_slot_out);
}

void baguio_blocking_register_goose_tid(uint64_t rt_handle, int64_t slot_id, int64_t tid) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    bg_blocking_pool_t *bp = bg_rt_get_blocking_pool(rt);
    if (!bp || slot_id < 0) return;

    bg_mutex_lock(&bp->mu);
    if (bp->goose_unregistered > 0) {
        bp->goose_unregistered--;
    }
    if ((size_t)slot_id < bp->goose_slots_len) {
        bg_goose_slot_t *s = &bp->goose_slots[slot_id];
        s->tid       = tid;
        s->tid_ready = true;
        if (s->exited) {
            bp_push_exited_tid_locked(bp, tid);
            s->in_use = false;
        }
    }
    bg_cond_broadcast(&bp->goose_exit_cv);
    bg_mutex_unlock(&bp->mu);
}

bool baguio_blocking_next_goose(uint64_t rt_handle, int64_t slot_id, baguio_popped_t *out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || !out) return false;
    bg_blocking_pool_t *bp = bg_rt_get_blocking_pool(rt);
    if (!bp) return false;

    bg_mutex_lock(&bp->mu);
    if (slot_id >= 0 && (size_t)slot_id < bp->goose_slots_len) {
        bg_goose_slot_t *s = &bp->goose_slots[slot_id];
        if (!s->started) {
            s->started = true;
            bp->goose_starting--;
        }
    }

    for (;;) {
        uint64_t task_id = 0;
        bool has_job = bp_goose_pop_locked(bp, &task_id);

        if (!has_job) {
            if (bp_should_exit_idle_locked(bp)) {
                break;
            }
            bp->goose_idle++;
            int64_t deadline = baguio_clock_ns() + bp->keep_alive_ns;
            while (bp->goose_count == 0 && !bp_should_exit_idle_locked(bp)) {
                if (baguio_clock_ns() >= deadline) {
                    break;
                }
                bg_cond_timedwait_ns(&bp->goose_cv, &bp->mu, deadline);
            }
            bp->goose_idle--;

            has_job = bp_goose_pop_locked(bp, &task_id);
            if (!has_job) {
                if (bp_should_exit_idle_locked(bp) || baguio_clock_ns() >= deadline) {
                    break;
                }
                continue;
            }
        }

        bg_mutex_unlock(&bp->mu);

        if (bg_rt_begin_blocking_task(bp->rt, task_id, out)) {
            return true;
        }

        /* Task was cancelled before starting; fetch next job. */
        bg_mutex_lock(&bp->mu);
    }

    if (slot_id >= 0 && (size_t)slot_id < bp->goose_slots_len) {
        bg_goose_slot_t *s = &bp->goose_slots[slot_id];
        s->exited = true;
        if (s->tid_ready) {
            bp_push_exited_tid_locked(bp, s->tid);
            s->in_use = false;
        }
    }
    bp->goose_alive--;
    bg_cond_broadcast(&bp->goose_exit_cv);
    if (bp->native_alive == 0 && bp->goose_alive == 0) {
        bg_cond_broadcast(&bp->all_exited_cv);
    }
    bg_mutex_unlock(&bp->mu);

    out->task_id = 0;
    return false;
}

void baguio_blocking_finish_if_running(uint64_t rt_handle, uint64_t task_id) {
    bg_rt_finish_blocking_if_running(rt_handle, task_id);
}

bool baguio_blocking_pop_exited_tid(uint64_t rt_handle, int64_t *tid_out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return false;
    bg_blocking_pool_t *bp = bg_rt_get_blocking_pool(rt);
    if (!bp) return false;

    bool got = false;
    int64_t tid = 0;
    bg_mutex_lock(&bp->mu);
    if (bp->exited_tids_len > 0) {
        tid = bp->exited_tids[--bp->exited_tids_len];
        got = true;
    }
    bg_mutex_unlock(&bp->mu);

    if (tid_out) *tid_out = tid;
    return got;
}

bool baguio_blocking_wait_goose_exit(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return false;
    bg_blocking_pool_t *bp = bg_rt_get_blocking_pool(rt);
    if (!bp) return false;

    bg_mutex_lock(&bp->mu);
    while (bp->exited_tids_len == 0 && (bp->goose_alive > 0 || bp->goose_unregistered > 0)) {
        bg_cond_wait(&bp->goose_exit_cv, &bp->mu);
    }
    bool more = (bp->exited_tids_len > 0) || (bp->goose_alive > 0) || (bp->goose_unregistered > 0);
    bg_mutex_unlock(&bp->mu);
    return more;
}
