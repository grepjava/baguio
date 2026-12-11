/* baguio_internal.h — Shared internal C11 structures and helpers across
 * baguio's C runtime modules (scheduler, sync, structured task lifecycle,
 * dedicated blocking thread pool, O(1) hierarchical timing wheel, and select).
 */

#ifndef BAGUIO_INTERNAL_H
#define BAGUIO_INTERNAL_H

#ifndef _POSIX_C_SOURCE
#define _POSIX_C_SOURCE 200809L
#endif

#include "baguio.h"

#include <stdatomic.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <time.h>
#include <errno.h>

/* ==========================================================================
 * Platform primitives (mutex, monotonic condvar, yield, clock)
 * ========================================================================== */

#ifdef _WIN32
#include "baguio_os_win.h"
#else
#include <pthread.h>
#include <sched.h>
#include <unistd.h>
typedef pthread_mutex_t bg_mutex_t;
typedef pthread_cond_t  bg_cond_t;

static inline void bg_mutex_init(bg_mutex_t *m) { pthread_mutex_init(m, NULL); }
static inline void bg_mutex_destroy(bg_mutex_t *m) { pthread_mutex_destroy(m); }
static inline void bg_mutex_lock(bg_mutex_t *m) { pthread_mutex_lock(m); }
static inline void bg_mutex_unlock(bg_mutex_t *m) { pthread_mutex_unlock(m); }

static inline void bg_cond_init(bg_cond_t *c) {
#if defined(__linux__)
    pthread_condattr_t attr;
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(c, &attr);
    pthread_condattr_destroy(&attr);
#else
    pthread_cond_init(c, NULL);
#endif
}
static inline void bg_cond_destroy(bg_cond_t *c) { pthread_cond_destroy(c); }
static inline void bg_cond_signal(bg_cond_t *c) { pthread_cond_signal(c); }
static inline void bg_cond_broadcast(bg_cond_t *c) { pthread_cond_broadcast(c); }
static inline void bg_cond_wait(bg_cond_t *c, bg_mutex_t *m) { pthread_cond_wait(c, m); }

static inline void bg_cond_timedwait_ns(bg_cond_t *c, bg_mutex_t *m, int64_t deadline_ns) {
    int64_t now = baguio_clock_ns();
    if (deadline_ns <= now) return;
#if defined(__linux__)
    struct timespec ts;
    ts.tv_sec  = (time_t)(deadline_ns / 1000000000LL);
    ts.tv_nsec = (long)(deadline_ns % 1000000000LL);
    pthread_cond_timedwait(c, m, &ts);
#else
    struct timespec rt_now;
    clock_gettime(CLOCK_REALTIME, &rt_now);
    int64_t diff = deadline_ns - now;
    int64_t total_ns = (int64_t)rt_now.tv_sec * 1000000000LL + (int64_t)rt_now.tv_nsec + diff;
    struct timespec ts;
    ts.tv_sec  = (time_t)(total_ns / 1000000000LL);
    ts.tv_nsec = (long)(total_ns % 1000000000LL);
    pthread_cond_timedwait(c, m, &ts);
#endif
}
static inline void bg_cpu_yield(void) { sched_yield(); }
#endif

/* ==========================================================================
 * Small-buffer byte storage (128-byte SBO)
 * ========================================================================== */

#define BG_SBO_CAP 128
#define BG_BUF_RETAIN_MAX 4096

typedef struct {
    uint8_t *heap;
    int64_t  len;
    int64_t  cap;
    uint8_t  inline_buf[BG_SBO_CAP];
} bg_buf_t;

static inline void bg_buf_init(bg_buf_t *b) {
    b->heap = NULL;
    b->len  = 0;
    b->cap  = BG_SBO_CAP;
}

static inline void bg_buf_free(bg_buf_t *b) {
    if (b->heap) {
        free(b->heap);
        b->heap = NULL;
    }
    b->len = 0;
    b->cap = BG_SBO_CAP;
}

/* Reset buffer length for slab recycling while retaining small heap buffers. */
static inline void bg_buf_reset_retain(bg_buf_t *b) {
    if (b->heap && b->cap > BG_BUF_RETAIN_MAX) {
        free(b->heap);
        b->heap = NULL;
        b->cap  = BG_SBO_CAP;
    }
    b->len = 0;
}

static inline const uint8_t *bg_buf_ptr(const bg_buf_t *b) {
    return b->heap ? b->heap : b->inline_buf;
}

static inline void bg_buf_set(bg_buf_t *b, const uint8_t *data, int64_t len) {
    if (len <= 0 || !data) {
        b->len = 0;
        return;
    }
    if (len <= BG_SBO_CAP && !b->heap) {
        memcpy(b->inline_buf, data, (size_t)len);
        b->len = len;
        return;
    }
    if (len > b->cap) {
        int64_t new_cap = b->cap > 0 ? b->cap : BG_SBO_CAP;
        while (new_cap < len) new_cap *= 2;
        uint8_t *p = (uint8_t *)realloc(b->heap, (size_t)new_cap);
        if (!p) abort();
        b->heap = p;
        b->cap  = new_cap;
    }
    uint8_t *dst = b->heap ? b->heap : b->inline_buf;
    memcpy(dst, data, (size_t)len);
    b->len = len;
}

/* ==========================================================================
 * Multi-Branch Select Engine Hooks (implemented in src/baguio_select.c)
 * ========================================================================== */

struct bg_select_set;

void bg_select_ref(struct bg_select_set *sel);
void bg_select_unref(struct bg_select_set *sel);
bool bg_select_is_claimed(struct bg_select_set *sel);
bool bg_select_try_claim(struct bg_select_set *sel, int64_t branch, int64_t reason);
void bg_select_deliver_and_unref(struct bg_select_set *sel, int64_t from_worker);
void bg_select_notify_and_unref(struct bg_select_set *sel, int64_t branch,
                                int64_t from_worker, int64_t reason);

/* ==========================================================================
 * Unified Waker List (supports Runtime task_id, CoroRuntime slots, and Select)
 * ========================================================================== */

#define BG_WAKER_TASK   0
#define BG_WAKER_CORO   1
#define BG_WAKER_SELECT 2

typedef struct bg_waker_node {
    uint8_t               kind;
    uint64_t              task_id;
    uint64_t              coro_coord;
    int64_t               coro_worker;
    int64_t               coro_slot;
    struct bg_select_set *select_set;
    int64_t               select_branch;
    int64_t               extra; /* e.g., permits for semaphore, 0=read/1=write for rwlock */
    struct bg_waker_node *next;
} bg_waker_node_t;

typedef struct {
    bg_waker_node_t *head;
    bg_waker_node_t *tail;
    size_t           len;
    size_t           sweep_threshold;
} bg_waker_list_t;

static inline void bg_waker_list_init(bg_waker_list_t *l) {
    l->head = l->tail = NULL;
    l->len = 0u;
    l->sweep_threshold = 64u;
}

static inline void bg_waker_list_push_node(bg_waker_list_t *l, bg_waker_node_t *n) {
    n->next = NULL;
    if (l->tail) l->tail->next = n;
    else l->head = n;
    l->tail = n;
    l->len++;
}

/* Reap already-claimed BG_WAKER_SELECT nodes in O(N) amortized O(1) per push.
 * Prevents unbounded memory retention on long-lived primitives (e.g.,
 * CancellationToken, Watch, Notify) that are repeatedly polled via Select. */
static inline void bg_waker_list_prune_claimed(bg_waker_list_t *l) {
    bg_waker_node_t *prev = NULL;
    bg_waker_node_t *cur  = l->head;
    size_t live = 0u;
    while (cur) {
        bg_waker_node_t *next = cur->next;
        if (cur->kind == BG_WAKER_SELECT && cur->select_set &&
            bg_select_is_claimed(cur->select_set)) {
            if (prev) prev->next = next;
            else      l->head    = next;
            bg_select_unref(cur->select_set);
            free(cur);
        } else {
            prev = cur;
            live++;
        }
        cur = next;
    }
    l->tail = prev;
    l->len  = live;
    size_t next_thresh = live * 2u;
    if (next_thresh < 64u) next_thresh = 64u;
    l->sweep_threshold = next_thresh;
}

static inline void bg_waker_list_push_task(bg_waker_list_t *l, uint64_t task_id, int64_t extra) {
    bg_waker_node_t *n = (bg_waker_node_t *)malloc(sizeof(bg_waker_node_t));
    if (!n) abort();
    n->kind          = BG_WAKER_TASK;
    n->task_id       = task_id;
    n->coro_coord    = 0;
    n->coro_worker   = -1;
    n->coro_slot     = -1;
    n->select_set    = NULL;
    n->select_branch = -1;
    n->extra         = extra;
    n->next          = NULL;
    bg_waker_list_push_node(l, n);
}

static inline void bg_waker_list_push_coro(bg_waker_list_t *l, uint64_t coro_coord,
                                           int64_t coro_worker, int64_t coro_slot, int64_t extra) {
    bg_waker_node_t *n = (bg_waker_node_t *)malloc(sizeof(bg_waker_node_t));
    if (!n) abort();
    n->kind          = BG_WAKER_CORO;
    n->task_id       = 0;
    n->coro_coord    = coro_coord;
    n->coro_worker   = coro_worker;
    n->coro_slot     = coro_slot;
    n->select_set    = NULL;
    n->select_branch = -1;
    n->extra         = extra;
    n->next          = NULL;
    bg_waker_list_push_node(l, n);
}

/* Takes ownership of one reference to `sel` (caller calls bg_select_ref first). */
static inline void bg_waker_list_push_select(bg_waker_list_t *l, struct bg_select_set *sel,
                                             int64_t branch, int64_t extra) {
    size_t thresh = l->sweep_threshold ? l->sweep_threshold : 64u;
    if (l->len >= thresh) {
        bg_waker_list_prune_claimed(l);
    }
    bg_waker_node_t *n = (bg_waker_node_t *)malloc(sizeof(bg_waker_node_t));
    if (!n) abort();
    n->kind          = BG_WAKER_SELECT;
    n->task_id       = 0;
    n->coro_coord    = 0;
    n->coro_worker   = -1;
    n->coro_slot     = -1;
    n->select_set    = sel;
    n->select_branch = branch;
    n->extra         = extra;
    n->next          = NULL;
    bg_waker_list_push_node(l, n);
}

static inline bg_waker_node_t *bg_waker_list_pop_raw(bg_waker_list_t *l) {
    bg_waker_node_t *n = l->head;
    if (!n) return NULL;
    l->head = n->next;
    if (!l->head) l->tail = NULL;
    if (l->len > 0u) l->len--;
    n->next = NULL;
    return n;
}

static inline bool bg_waker_list_pop_copy(bg_waker_list_t *l, bg_waker_node_t *out) {
    bg_waker_node_t *n = bg_waker_list_pop_raw(l);
    if (!n) return false;
    if (out) *out = *n;
    free(n);
    return true;
}

/* Pop the next LIVE waker from `l`, atomically claiming BG_WAKER_SELECT nodes
 * via lock-free CAS so already-won select waiters are skipped cleanly without
 * causing lost wakeups or broken lock handoffs.
 * Call bg_wake_node_claimed() after releasing the lock! */
static inline bool bg_waker_list_pop_claimed(bg_waker_list_t *l, bg_waker_node_t *out, int64_t reason) {
    bg_waker_node_t *n;
    while ((n = bg_waker_list_pop_raw(l)) != NULL) {
        if (n->kind == BG_WAKER_SELECT) {
            if (!bg_select_try_claim(n->select_set, n->select_branch, reason)) {
                bg_select_unref(n->select_set);
                free(n);
                continue;
            }
        }
        if (out) *out = *n;
        free(n);
        return true;
    }
    return false;
}

static inline void bg_waker_list_clear(bg_waker_list_t *l) {
    bg_waker_node_t *n = l->head;
    while (n) {
        bg_waker_node_t *next = n->next;
        if (n->kind == BG_WAKER_SELECT && n->select_set) {
            bg_select_unref(n->select_set);
        }
        free(n);
        n = next;
    }
    l->head = l->tail = NULL;
    l->len = 0u;
    l->sweep_threshold = 64u;
}

/* Wake a node whose BG_WAKER_SELECT has NOT been pre-claimed yet (broadcast wake lists). */
static inline void bg_wake_node(uint64_t rt_handle, int64_t from_worker,
                                const bg_waker_node_t *w, int64_t reason) {
    if (w->kind == BG_WAKER_TASK) {
        if (rt_handle && w->task_id != 0) {
            baguio_task_wake(rt_handle, from_worker, w->task_id, reason);
        }
    } else if (w->kind == BG_WAKER_CORO) {
        if (w->coro_coord != 0) {
            baguio_coro_wake_slot(w->coro_coord, w->coro_worker, w->coro_slot, reason);
        }
    } else if (w->kind == BG_WAKER_SELECT) {
        if (w->select_set) {
            bg_select_notify_and_unref(w->select_set, w->select_branch, from_worker, reason);
        }
    }
}

/* Wake a node returned by bg_waker_list_pop_claimed() (BG_WAKER_SELECT already claimed). */
static inline void bg_wake_node_claimed(uint64_t rt_handle, int64_t from_worker,
                                        const bg_waker_node_t *w, int64_t reason) {
    if (w->kind == BG_WAKER_SELECT) {
        if (w->select_set) {
            bg_select_deliver_and_unref(w->select_set, from_worker);
        }
    } else {
        bg_wake_node(rt_handle, from_worker, w, reason);
    }
}

static inline void bg_wake_list(uint64_t rt_handle, int64_t from_worker,
                                bg_waker_list_t *l, int64_t reason) {
    bg_waker_node_t w;
    while (bg_waker_list_pop_copy(l, &w)) {
        bg_wake_node(rt_handle, from_worker, &w, reason);
    }
}

static inline void bg_wake_list_claimed(uint64_t rt_handle, int64_t from_worker,
                                        bg_waker_list_t *l, int64_t reason) {
    bg_waker_node_t w;
    while (bg_waker_list_pop_copy(l, &w)) {
        bg_wake_node_claimed(rt_handle, from_worker, &w, reason);
    }
}

/* ==========================================================================
 * Task Slab & Atomic State Machine (shared with baguio_task.c & blocking)
 * ========================================================================== */

#define TASK_STATE_RUNNING    (1u << 0)
#define TASK_STATE_NOTIFIED   (1u << 1)
#define TASK_STATE_COMPLETE   (1u << 2)
#define TASK_STATE_CANCELLED  (1u << 3)
#define TASK_STATE_HOOKS_DONE (1u << 4)

#define TASK_REF_SCHEDULER   (1u << 0)
#define TASK_REF_JOIN_HANDLE (1u << 1)

#define TASK_CHUNK_BITS 10
#define TASK_CHUNK_SIZE (1u << TASK_CHUNK_BITS)
#define TASK_CHUNK_MASK (TASK_CHUNK_SIZE - 1u)
#define TASK_MAX_CHUNKS 4096

static inline uint64_t pack_gen_refs(uint32_t gen, uint32_t refs) {
    return ((uint64_t)gen << 32) | (uint64_t)refs;
}
static inline uint32_t gr_gen(uint64_t gr)  { return (uint32_t)(gr >> 32); }
static inline uint32_t gr_refs(uint64_t gr) { return (uint32_t)(gr & 0xFFFFFFFFu); }

static inline uint64_t pack_task_id(uint32_t gen, uint32_t slot_idx) {
    return ((uint64_t)gen << 32) | (uint64_t)slot_idx;
}
static inline uint32_t tid_gen(uint64_t id)  { return (uint32_t)(id >> 32); }
static inline uint32_t tid_slot(uint64_t id) { return (uint32_t)(id & 0xFFFFFFFFu); }

struct bg_join_set;
struct bg_tracker;
struct bg_blocking_pool;
struct bg_timer_wheel;
struct bg_io_driver;
typedef struct bg_runtime bg_runtime_t;

typedef struct bg_task {
    _Atomic uint64_t    gen_refs;    /* upper 32: generation (>=1), lower 32: TASK_REF_* */
    _Atomic uint32_t    state;
    _Atomic int64_t     wake_reason;
    uint32_t            slot_idx;
    uint64_t            task_id;
    uint64_t            tag;
    int64_t             arg0;
    int64_t             arg1;
    int64_t             raw_result;
    bg_buf_t            payload;
    bg_buf_t            result;
    /* Live diagnostics & task dump metadata (atomic for lock-free inspection) */
    _Atomic int64_t     spawned_ns;
    _Atomic int64_t     last_poll_ns;
    _Atomic int64_t     poll_count;
    _Atomic int64_t     wait_kind;
    _Atomic uint64_t    wait_resource;
    /* Join / JoinSet / TaskTracker coordination (protected by join_mu) */
    bg_mutex_t          join_mu;
    bg_cond_t           join_cv;
    bg_waker_list_t     join_wakers;
    struct bg_join_set *join_set;
    struct bg_tracker  *tracker;
    bool                join_inited;
} bg_task_t;

/* Internal cross-TU functions (implemented in src/baguio.c) */
bg_runtime_t            *bg_rt_from_handle(uint64_t rt_handle);
bg_task_t               *bg_rt_get_task(bg_runtime_t *rt, uint64_t task_id);
struct bg_blocking_pool *bg_rt_get_blocking_pool(bg_runtime_t *rt);
struct bg_timer_wheel   *bg_rt_get_timer_wheel(bg_runtime_t *rt);
int64_t                  bg_rt_tasks_in_flight(bg_runtime_t *rt);
void                     bg_rt_unpark_one(bg_runtime_t *rt, bool force);
void                     bg_rt_record_timers_fired(bg_runtime_t *rt, int64_t count);
void                     bg_task_set_wait(uint64_t rt_handle, uint64_t task_id,
                                          int64_t wait_kind, uint64_t wait_resource);
uint64_t                 bg_rt_alloc_blocking_task(bg_runtime_t *rt, int64_t from_worker,
                                                   uint64_t tag, int64_t arg0, int64_t arg1,
                                                   const uint8_t *bytes_data, int64_t bytes_len,
                                                   bool detached);
bool                     bg_rt_begin_blocking_task(bg_runtime_t *rt, uint64_t task_id,
                                                   baguio_popped_t *out);
void                     bg_rt_finish_blocking_if_running(uint64_t rt_handle, uint64_t task_id);
void                     bg_rt_complete_task_both(uint64_t rt_handle, int64_t worker_id,
                                                  uint64_t task_id, int64_t raw_val,
                                                  const uint8_t *bytes_data, int64_t bytes_len);

/* Lifecycle callbacks invoked by scheduler when a task completes/cancels */
void bg_join_set_notify_done(struct bg_join_set *js, uint64_t task_id, int64_t from_worker);
void bg_tracker_notify_done(struct bg_tracker *tr, int64_t from_worker);

/* Dedicated blocking thread pool lifecycle (implemented in src/baguio_blocking.c) */
struct bg_blocking_pool *bg_blocking_pool_create(bg_runtime_t *rt, int64_t max_threads,
                                                 int64_t keep_alive_ms);
void bg_blocking_pool_shutdown(struct bg_blocking_pool *bp, bool immediate);
void bg_blocking_pool_wake_all(struct bg_blocking_pool *bp);
void bg_blocking_pool_destroy(struct bg_blocking_pool *bp);
void bg_blocking_pool_metrics(struct bg_blocking_pool *bp,
                              int64_t *threads_alive_out,
                              int64_t *threads_idle_out,
                              int64_t *queue_depth_out);

/* O(1) 6-level hierarchical hashed timing wheel (implemented in src/baguio_timer.c) */
struct bg_timer_wheel *bg_timer_wheel_create(bg_runtime_t *rt, bool start_paused);
void                   bg_timer_wheel_destroy(struct bg_timer_wheel *tw);
int64_t                bg_timer_wheel_now_ns(struct bg_timer_wheel *tw);
bool                   bg_timer_wheel_is_paused(struct bg_timer_wheel *tw);
bool                   bg_timer_wheel_auto_advance(struct bg_timer_wheel *tw);
int64_t                bg_timer_wheel_next_deadline_ns(struct bg_timer_wheel *tw);
int64_t                bg_timer_wheel_active_count(struct bg_timer_wheel *tw);
bool                   bg_timer_wheel_try_auto_advance(struct bg_timer_wheel *tw, int64_t target_ns);
uint64_t               bg_timer_at_ns_select(uint64_t rt_handle, int64_t deadline_ns,
                                             struct bg_select_set *sel, int64_t branch);

/* Internal Select registration hooks (return BAGUIO_CORO_WAIT_PARKED if parked,
 * or READY / CLOSED / CANCELLED if immediately satisfied). */
int64_t bg_chan_register_recv_select(uint64_t ch_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_chan_register_send_select(uint64_t ch_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_unbounded_register_recv_select(uint64_t ch_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_oneshot_register_select(uint64_t os_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_notify_register_select(uint64_t n_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_watch_register_select(uint64_t w_handle, uint64_t seen_version, struct bg_select_set *sel, int64_t branch);
int64_t bg_broadcast_register_select(uint64_t bc_handle, uint64_t next_seq, struct bg_select_set *sel, int64_t branch);
int64_t bg_mutex_register_select(uint64_t m_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_rwlock_register_read_select(uint64_t rw_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_rwlock_register_write_select(uint64_t rw_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_cancel_token_register_select(uint64_t tok_handle, struct bg_select_set *sel, int64_t branch);
int64_t bg_join_register_select(uint64_t rt_handle, uint64_t target_task_id, struct bg_select_set *sel, int64_t branch);


/* Edge-triggered I/O reactor (implemented in src/baguio_io.c) */
struct bg_io_driver *bg_io_driver_create(uint64_t wake_rt_handle);
void                 bg_io_driver_destroy(struct bg_io_driver *drv);
bool                 bg_io_driver_try_acquire_lease(struct bg_io_driver *drv);
void                 bg_io_driver_release_lease(struct bg_io_driver *drv);
void                 bg_io_driver_wake(struct bg_io_driver *drv);
int64_t              bg_io_driver_turn(struct bg_io_driver *drv, int64_t timeout_ms, int64_t from_worker);
int64_t              bg_io_driver_active_count(struct bg_io_driver *drv);

#define BG_IO_INTEREST_READ  (1u << 0)
#define BG_IO_INTEREST_WRITE (1u << 1)
#define BG_IO_INTEREST_BOTH  (BG_IO_INTEREST_READ | BG_IO_INTEREST_WRITE)

uint64_t bg_io_register_raw_fd(struct bg_io_driver *drv, int fd,
                               uint32_t interest, uint32_t init_readiness);
int64_t  bg_io_raw_read(uint64_t drv_handle, uint64_t io_id, uint8_t *dst, size_t want);

int64_t bg_io_register_readable_select(uint64_t drv_handle, uint64_t io_id, struct bg_select_set *sel, int64_t branch);
int64_t bg_io_register_writable_select(uint64_t drv_handle, uint64_t io_id, struct bg_select_set *sel, int64_t branch);

/* Async OS signal internal hook for forked child reset (implemented in src/baguio_signal.c) */
void bg_signal_reset_in_child(void);

#endif /* BAGUIO_INTERNAL_H */
