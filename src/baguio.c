/* baguio.c — Tokio-inspired lock-free multi-threaded work-stealing scheduler
 * engine for the Goose programming language.
 */

#include "baguio_internal.h"
#include <limits.h>
#include <inttypes.h>

#if defined(__APPLE__)
#include <mach/mach.h>
#elif defined(_WIN32)
#include <psapi.h>
#endif

/* ==========================================================================
 * Clock & Diagnostics
 * ========================================================================== */

#ifdef _WIN32
int64_t baguio_clock_ns(void) {
    static LARGE_INTEGER freq = {0};
    if (freq.QuadPart == 0) QueryPerformanceFrequency(&freq);
    LARGE_INTEGER now;
    QueryPerformanceCounter(&now);
    return (int64_t)((now.QuadPart * 1000000000LL) / freq.QuadPart);
}
#else
int64_t baguio_clock_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + (int64_t)ts.tv_nsec;
}
#endif

int64_t baguio_process_rss_bytes(void) {
#if defined(__linux__)
    FILE *f = fopen("/proc/self/statm", "r");
    if (!f) return 0;
    long size_pages = 0, rss_pages = 0;
    int ok = fscanf(f, "%ld %ld", &size_pages, &rss_pages);
    fclose(f);
    if (ok != 2 || rss_pages < 0) return 0;
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) page_size = 4096;
    return (int64_t)rss_pages * (int64_t)page_size;
#elif defined(__APPLE__)
    struct mach_task_basic_info info;
    mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO, (task_info_t)&info, &count) != KERN_SUCCESS) {
        return 0;
    }
    return (int64_t)info.resident_size;
#elif defined(_WIN32)
    PROCESS_MEMORY_COUNTERS pmc;
    if (GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc))) {
        return (int64_t)pmc.WorkingSetSize;
    }
    return 0;
#else
    return 0;
#endif
}

/* ==========================================================================
 * Tokio-style 256-slot Lock-Free Work-Stealing Local Queue
 * ========================================================================== */

#define LOCAL_QUEUE_CAP  256u
#define LOCAL_QUEUE_MASK (LOCAL_QUEUE_CAP - 1u)

static inline uint64_t pack_head(uint32_t steal, uint32_t real) {
    return ((uint64_t)steal << 32) | (uint64_t)real;
}
static inline uint32_t head_steal(uint64_t h) { return (uint32_t)(h >> 32); }
static inline uint32_t head_real(uint64_t h)  { return (uint32_t)(h & 0xFFFFFFFFu); }

typedef struct {
    _Atomic uint64_t head;
    _Atomic uint32_t tail;
    _Atomic uint64_t buffer[LOCAL_QUEUE_CAP];
} bg_local_queue_t;

static void local_queue_init(bg_local_queue_t *q) {
    atomic_init(&q->head, 0);
    atomic_init(&q->tail, 0);
    for (uint32_t i = 0; i < LOCAL_QUEUE_CAP; i++) {
        atomic_init(&q->buffer[i], 0);
    }
}

static inline uint32_t local_queue_len(const bg_local_queue_t *q) {
    uint64_t h = atomic_load_explicit(&q->head, memory_order_acquire);
    uint32_t t = atomic_load_explicit(&q->tail, memory_order_acquire);
    return t - head_real(h);
}

static inline bool local_queue_is_empty(const bg_local_queue_t *q) {
    return local_queue_len(q) == 0;
}

static uint64_t local_queue_pop(bg_local_queue_t *q) {
    uint64_t h = atomic_load_explicit(&q->head, memory_order_acquire);
    for (;;) {
        uint32_t steal = head_steal(h);
        uint32_t real  = head_real(h);
        uint32_t tail  = atomic_load_explicit(&q->tail, memory_order_relaxed);
        if (real == tail) {
            return 0;
        }
        uint64_t task = atomic_load_explicit(&q->buffer[real & LOCAL_QUEUE_MASK], memory_order_relaxed);
        uint32_t next_real = real + 1u;
        uint64_t next_h = (steal == real) ? pack_head(next_real, next_real) : pack_head(steal, next_real);
        if (atomic_compare_exchange_weak_explicit(&q->head, &h, next_h,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            return task;
        }
    }
}

/* Lock-free Tokio batch steal: steals half of `src` into `dst`, returning 1
 * task directly to the thief and pushing (count - 1) tasks into `dst`. */
static uint64_t local_queue_steal_into(bg_local_queue_t *src, bg_local_queue_t *dst, uint32_t *stolen_count_out) {
    uint64_t dst_h = atomic_load_explicit(&dst->head, memory_order_acquire);
    uint32_t dst_t = atomic_load_explicit(&dst->tail, memory_order_relaxed);
    uint32_t dst_free = LOCAL_QUEUE_CAP - (dst_t - head_steal(dst_h));

    uint64_t h = atomic_load_explicit(&src->head, memory_order_acquire);
    uint32_t steal, real, count;

    for (;;) {
        steal = head_steal(h);
        real  = head_real(h);
        if (steal != real) {
            return 0;
        }
        uint32_t tail = atomic_load_explicit(&src->tail, memory_order_acquire);
        uint32_t n = tail - real;
        if (n == 0) {
            return 0;
        }
        count = n - (n / 2u);
        if (count > dst_free + 1u) {
            count = dst_free + 1u;
        }
        if (count == 0) {
            return 0;
        }
        uint64_t next_h = pack_head(steal, real + count);
        if (atomic_compare_exchange_weak_explicit(&src->head, &h, next_h,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    uint32_t to_dst = count - 1u;
    for (uint32_t i = 0; i < to_dst; i++) {
        uint64_t tid = atomic_load_explicit(&src->buffer[(steal + i) & LOCAL_QUEUE_MASK], memory_order_relaxed);
        atomic_store_explicit(&dst->buffer[(dst_t + i) & LOCAL_QUEUE_MASK], tid, memory_order_relaxed);
    }
    uint64_t ret = atomic_load_explicit(&src->buffer[(steal + to_dst) & LOCAL_QUEUE_MASK], memory_order_relaxed);

    if (to_dst > 0) {
        atomic_store_explicit(&dst->tail, dst_t + to_dst, memory_order_release);
    }

    uint64_t cur = atomic_load_explicit(&src->head, memory_order_relaxed);
    for (;;) {
        uint32_t cur_real = head_real(cur);
        uint64_t done_h = pack_head(cur_real, cur_real);
        if (atomic_compare_exchange_weak_explicit(&src->head, &cur, done_h,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    if (stolen_count_out) *stolen_count_out = count;
    return ret;
}

/* ==========================================================================
 * Worker & Runtime Structures
 * ========================================================================== */

#define BG_WORKER_FREE_CAP 256u
#define BG_WORKER_FREE_BATCH 64u

typedef struct {
    int64_t          id;
    bg_local_queue_t local;
    uint64_t         lifo_slot;
    int64_t          lifo_polls;
    int64_t          tick;
    uint64_t         rng;
    bool             searching;
    bool             current_task_settled;

    /* Per-worker lock-free task slab freelist (touched only by owning worker). */
    uint32_t         free_slots[BG_WORKER_FREE_CAP];
    uint32_t         free_top;

    /* Parking state (protected by rt->park_mu). */
    bg_cond_t        park_cv;
    bool             parked;
    bool             notified;

    /* Per-worker stats & poll-duration histogram (lock-free hot path) */
    int64_t          poll_start_ns;
    _Atomic int64_t  polls;
    _Atomic int64_t  steals;
    _Atomic int64_t  tasks_stolen;
    _Atomic int64_t  parks;
    _Atomic int64_t  busy_duration_ns;
    _Atomic int64_t  poll_min_ns;
    _Atomic int64_t  poll_max_ns;
    _Atomic int64_t  hist_buckets[BAGUIO_HIST_BUCKETS];
    _Atomic int64_t  hist_samples;
    _Atomic int64_t  hist_total_ns;
    _Atomic int64_t  hist_min_ns;
    _Atomic int64_t  hist_max_ns;
} bg_worker_t;

struct bg_runtime {
    int64_t          num_workers;
    int64_t          global_queue_interval;
    int64_t          max_lifo_polls;
    int64_t          coop_budget;
    bool             current_thread;

    bg_worker_t     *workers;

    /* Non-intrusive global injection ring buffer (decoupled from slab recycling). */
    bg_mutex_t       inject_mu;
    uint64_t        *inject_ring;
    size_t           inject_cap;
    size_t           inject_head;
    size_t           inject_count;
    _Atomic int64_t  inject_len;

    /* Idle / Searching / Parking coordinator */
    _Atomic uint64_t idle_state; /* upper 32: num_unparked, lower 32: num_searching */
    bg_mutex_t       park_mu;
    int64_t         *parked_stack;
    int64_t          parked_top;
    _Atomic int64_t  parked_count;

    /* Shutdown & idle wait */
    _Atomic bool     shutdown_graceful;
    _Atomic bool     shutdown_now;
    bg_mutex_t       idle_wait_mu;
    bg_cond_t        idle_wait_cv;

    /* Generation-tagged segmented task slab + global freelist */
    bg_mutex_t        slab_mu;
    _Atomic(bg_task_t *) chunks[TASK_MAX_CHUNKS];
    int64_t           num_chunks;
    uint32_t          next_slot_idx;
    uint32_t         *global_free;
    size_t            global_free_len;
    size_t            global_free_cap;
    _Atomic int64_t   slab_slots_allocated;
    _Atomic int64_t   tasks_recycled;

    /* Integrated O(1) 6-level hierarchical timing wheel */
    struct bg_timer_wheel *timers;

    /* Dedicated blocking thread pool */
    struct bg_blocking_pool *blocking;

    /* Lazily-initialized edge-triggered I/O reactor (driver-lease worker parking) */
    _Atomic(struct bg_io_driver *) io_driver;
    int64_t                        io_driver_worker; /* worker_id holding lease, or -1 (under park_mu) */

    /* Metrics */
    _Atomic int64_t  tasks_spawned;
    _Atomic int64_t  tasks_completed;
    _Atomic int64_t  tasks_cancelled;
    _Atomic int64_t  tasks_in_flight;
    _Atomic int64_t  local_pushes;
    _Atomic int64_t  lifo_polls;
    _Atomic int64_t  global_injections;
    _Atomic int64_t  overflow_batches;
    _Atomic int64_t  steal_attempts;
    _Atomic int64_t  steal_successes;
    _Atomic int64_t  tasks_stolen;
    _Atomic int64_t  park_count;
    _Atomic int64_t  unpark_count;
    _Atomic int64_t  timers_fired;
};

static inline uint64_t xorshift64(uint64_t *state) {
    uint64_t x = *state;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    *state = x;
    return x * 2685821657736338717ULL;
}

bg_runtime_t *bg_rt_from_handle(uint64_t h) {
    return (bg_runtime_t *)(uintptr_t)h;
}

struct bg_blocking_pool *bg_rt_get_blocking_pool(bg_runtime_t *rt) {
    return rt ? rt->blocking : NULL;
}

struct bg_timer_wheel *bg_rt_get_timer_wheel(bg_runtime_t *rt) {
    return rt ? rt->timers : NULL;
}

int64_t bg_rt_tasks_in_flight(bg_runtime_t *rt) {
    return rt ? atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) : 0;
}

void bg_rt_record_timers_fired(bg_runtime_t *rt, int64_t count) {
    if (rt && count > 0) {
        atomic_fetch_add_explicit(&rt->timers_fired, count, memory_order_relaxed);
    }
}

void bg_task_set_wait(uint64_t rt_handle, uint64_t task_id, int64_t wait_kind, uint64_t wait_resource) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    atomic_store_explicit(&t->wait_resource, wait_resource, memory_order_relaxed);
    atomic_store_explicit(&t->wait_kind, wait_kind, memory_order_release);
}

/* ==========================================================================
 * Generation-Tagged Task Slab Helpers (ABA-safe Recycling)
 * ========================================================================== */

static inline bg_task_t *rt_slot_ptr(bg_runtime_t *rt, uint32_t slot_idx) {
    uint32_t chunk = slot_idx >> TASK_CHUNK_BITS;
    uint32_t slot  = slot_idx & TASK_CHUNK_MASK;
    if (chunk >= TASK_MAX_CHUNKS) return NULL;
    bg_task_t *arr = atomic_load_explicit(&rt->chunks[chunk], memory_order_acquire);
    if (!arr) return NULL;
    return &arr[slot];
}

bg_task_t *bg_rt_get_task(bg_runtime_t *rt, uint64_t task_id) {
    if (!rt || task_id == 0) return NULL;
    uint32_t gen = tid_gen(task_id);
    if (gen == 0) return NULL;
    uint32_t slot_idx = tid_slot(task_id);
    bg_task_t *t = rt_slot_ptr(rt, slot_idx);
    if (!t) return NULL;
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != gen || gr_refs(gr) == 0) return NULL;
    return t;
}

static void rt_global_free_push_locked(bg_runtime_t *rt, uint32_t slot_idx) {
    if (rt->global_free_len == rt->global_free_cap) {
        size_t new_cap = rt->global_free_cap ? rt->global_free_cap * 2u : 256u;
        uint32_t *p = (uint32_t *)realloc(rt->global_free, new_cap * sizeof(uint32_t));
        if (!p) abort();
        rt->global_free = p;
        rt->global_free_cap = new_cap;
    }
    rt->global_free[rt->global_free_len++] = slot_idx;
}

static void rt_recycle_task(bg_runtime_t *rt, bg_task_t *t, uint32_t expected_gen, int64_t from_worker) {
    uint32_t next_gen = expected_gen + 1u;
    if (next_gen == 0) next_gen = 1u;

    /* Lock join_mu so any concurrent stale joiner sees the generation bump
     * cleanly before buffers/state are reset. */
    bg_mutex_lock(&t->join_mu);
    atomic_store_explicit(&t->gen_refs, pack_gen_refs(next_gen, 0u), memory_order_release);
    bg_waker_list_clear(&t->join_wakers);
    t->join_set = NULL;
    t->tracker  = NULL;
    bg_buf_reset_retain(&t->payload);
    bg_buf_reset_retain(&t->result);
    atomic_store_explicit(&t->wait_kind, BAGUIO_WAIT_NONE, memory_order_relaxed);
    atomic_store_explicit(&t->wait_resource, 0u, memory_order_relaxed);
    atomic_store_explicit(&t->poll_count, 0, memory_order_relaxed);
    atomic_store_explicit(&t->last_poll_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&t->spawned_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&t->state, 0u, memory_order_release);
    bg_cond_broadcast(&t->join_cv);
    bg_mutex_unlock(&t->join_mu);

    atomic_fetch_add_explicit(&rt->tasks_recycled, 1, memory_order_relaxed);
    uint32_t slot_idx = t->slot_idx;

    /* Return slot to per-worker lock-free freelist if possible. */
    if (from_worker >= 0 && from_worker < rt->num_workers) {
        bg_worker_t *w = &rt->workers[from_worker];
        if (w->free_top < BG_WORKER_FREE_CAP) {
            w->free_slots[w->free_top++] = slot_idx;
            return;
        }
        /* Local freelist full: batch-spill half to global freelist. */
        uint32_t spill = BG_WORKER_FREE_CAP / 2u;
        bg_mutex_lock(&rt->slab_mu);
        for (uint32_t i = 0; i < spill; i++) {
            rt_global_free_push_locked(rt, w->free_slots[--w->free_top]);
        }
        rt_global_free_push_locked(rt, slot_idx);
        bg_mutex_unlock(&rt->slab_mu);
        return;
    }

    bg_mutex_lock(&rt->slab_mu);
    rt_global_free_push_locked(rt, slot_idx);
    bg_mutex_unlock(&rt->slab_mu);
}

static void rt_task_drop_ref(bg_runtime_t *rt, bg_task_t *t, uint32_t expected_gen,
                             uint32_t ref_bit, int64_t from_worker) {
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    for (;;) {
        if (gr_gen(gr) != expected_gen) return;
        uint32_t refs = gr_refs(gr);
        if (!(refs & ref_bit)) return;
        uint32_t next_refs = refs & ~ref_bit;
        uint64_t next_gr = pack_gen_refs(expected_gen, next_refs);
        if (atomic_compare_exchange_weak_explicit(&t->gen_refs, &gr, next_gr,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            if (next_refs == 0) {
                rt_recycle_task(rt, t, expected_gen, from_worker);
            }
            return;
        }
    }
}

static bg_task_t *rt_alloc_task(bg_runtime_t *rt, int64_t from_worker, bool detached) {
    bg_task_t *t = NULL;
    bool reused = false;

    /* 1. Fast path: pop from worker's lock-free local freelist. */
    if (from_worker >= 0 && from_worker < rt->num_workers) {
        bg_worker_t *w = &rt->workers[from_worker];
        if (w->free_top > 0) {
            uint32_t slot_idx = w->free_slots[--w->free_top];
            t = rt_slot_ptr(rt, slot_idx);
            reused = true;
        }
    }

    /* 2. Slow path: pop from global freelist (batching for workers) or bump-allocate. */
    if (!t) {
        bg_mutex_lock(&rt->slab_mu);
        if (rt->global_free_len > 0) {
            uint32_t slot_idx = rt->global_free[--rt->global_free_len];
            t = rt_slot_ptr(rt, slot_idx);
            reused = true;
            if (from_worker >= 0 && from_worker < rt->num_workers) {
                bg_worker_t *w = &rt->workers[from_worker];
                uint32_t want = BG_WORKER_FREE_BATCH;
                while (want > 0 && rt->global_free_len > 0 && w->free_top < BG_WORKER_FREE_CAP) {
                    w->free_slots[w->free_top++] = rt->global_free[--rt->global_free_len];
                    want--;
                }
            }
        } else {
            uint32_t idx = rt->next_slot_idx;
            uint32_t chunk = idx >> TASK_CHUNK_BITS;
            uint32_t slot  = idx & TASK_CHUNK_MASK;
            if (chunk >= TASK_MAX_CHUNKS) {
                bg_mutex_unlock(&rt->slab_mu);
                abort();
            }
            bg_task_t *arr = atomic_load_explicit(&rt->chunks[chunk], memory_order_relaxed);
            if (!arr) {
                arr = (bg_task_t *)calloc(TASK_CHUNK_SIZE, sizeof(bg_task_t));
                if (!arr) abort();
                atomic_store_explicit(&rt->chunks[chunk], arr, memory_order_release);
                if ((int64_t)(chunk + 1u) > rt->num_chunks) {
                    rt->num_chunks = (int64_t)(chunk + 1u);
                }
            }
            rt->next_slot_idx = idx + 1u;
            atomic_fetch_add_explicit(&rt->slab_slots_allocated, 1, memory_order_relaxed);
            t = &arr[slot];
            t->slot_idx = idx;
            reused = false;
        }
        bg_mutex_unlock(&rt->slab_mu);
    }

    if (!t) abort();

    uint32_t gen;
    if (!reused) {
        gen = 1u;
        bg_buf_init(&t->payload);
        bg_buf_init(&t->result);
        bg_mutex_init(&t->join_mu);
        bg_cond_init(&t->join_cv);
        bg_waker_list_init(&t->join_wakers);
        t->join_inited = true;
    } else {
        gen = gr_gen(atomic_load_explicit(&t->gen_refs, memory_order_relaxed));
        if (gen == 0) gen = 1u;
        t->payload.len = 0;
        t->result.len  = 0;
    }

    uint32_t init_refs = detached ? TASK_REF_SCHEDULER : (TASK_REF_SCHEDULER | TASK_REF_JOIN_HANDLE);
    t->task_id    = pack_task_id(gen, t->slot_idx);
    t->tag        = 0;
    t->arg0       = 0;
    t->arg1       = 0;
    t->raw_result = 0;
    t->join_set   = NULL;
    t->tracker    = NULL;
    atomic_store_explicit(&t->spawned_ns, baguio_clock_ns(), memory_order_relaxed);
    atomic_store_explicit(&t->last_poll_ns, 0, memory_order_relaxed);
    atomic_store_explicit(&t->poll_count, 0, memory_order_relaxed);
    atomic_store_explicit(&t->wait_kind, BAGUIO_WAIT_NONE, memory_order_relaxed);
    atomic_store_explicit(&t->wait_resource, 0u, memory_order_relaxed);
    atomic_store_explicit(&t->state, TASK_STATE_NOTIFIED, memory_order_relaxed);
    atomic_store_explicit(&t->wake_reason, BAGUIO_WAKE_READY, memory_order_relaxed);
    atomic_store_explicit(&t->gen_refs, pack_gen_refs(gen, init_refs), memory_order_release);
    return t;
}

/* ==========================================================================
 * Idle / Searching / Unparking Helpers (Tokio-style)
 * ========================================================================== */

static inline uint64_t pack_idle(uint32_t unparked, uint32_t searching) {
    return ((uint64_t)unparked << 32) | (uint64_t)searching;
}
static inline uint32_t idle_unparked(uint64_t s)  { return (uint32_t)(s >> 32); }
static inline uint32_t idle_searching(uint64_t s) { return (uint32_t)(s & 0xFFFFFFFFu); }

static void rt_unpark_one(bg_runtime_t *rt, bool force) {
    if (atomic_load_explicit(&rt->parked_count, memory_order_seq_cst) == 0) {
        return;
    }
    if (!force) {
        uint64_t st = atomic_load_explicit(&rt->idle_state, memory_order_acquire);
        if (idle_searching(st) > 0) {
            return;
        }
    }

    bg_mutex_lock(&rt->park_mu);
    if (rt->parked_top > 0) {
        int64_t wid = rt->parked_stack[--rt->parked_top];
        atomic_fetch_sub_explicit(&rt->parked_count, 1, memory_order_seq_cst);
        bg_worker_t *w = &rt->workers[wid];
        w->parked   = false;
        w->notified = true;
        atomic_fetch_add_explicit(&rt->unpark_count, 1, memory_order_relaxed);
        if (wid == rt->io_driver_worker) {
            struct bg_io_driver *drv = atomic_load_explicit(&rt->io_driver, memory_order_acquire);
            if (drv) bg_io_driver_wake(drv);
        } else {
            bg_cond_signal(&w->park_cv);
        }
    }
    bg_mutex_unlock(&rt->park_mu);
}

static void rt_unpark_all(bg_runtime_t *rt) {
    bg_mutex_lock(&rt->park_mu);
    while (rt->parked_top > 0) {
        int64_t wid = rt->parked_stack[--rt->parked_top];
        atomic_fetch_sub_explicit(&rt->parked_count, 1, memory_order_seq_cst);
        bg_worker_t *w = &rt->workers[wid];
        w->parked   = false;
        w->notified = true;
        atomic_fetch_add_explicit(&rt->unpark_count, 1, memory_order_relaxed);
        bg_cond_signal(&w->park_cv);
    }
    for (int64_t i = 0; i < rt->num_workers; i++) {
        rt->workers[i].notified = true;
        bg_cond_signal(&rt->workers[i].park_cv);
    }
    if (rt->io_driver_worker >= 0) {
        struct bg_io_driver *drv = atomic_load_explicit(&rt->io_driver, memory_order_acquire);
        if (drv) bg_io_driver_wake(drv);
    }
    bg_mutex_unlock(&rt->park_mu);
}

static bool rt_try_transition_to_searching(bg_runtime_t *rt, bg_worker_t *w) {
    if (w->searching) return true;
    uint32_t max_search = (uint32_t)(rt->num_workers / 2);
    if (max_search == 0) max_search = 1;

    uint64_t st = atomic_load_explicit(&rt->idle_state, memory_order_acquire);
    for (;;) {
        uint32_t s = idle_searching(st);
        if (s >= max_search) {
            return false;
        }
        uint64_t next = pack_idle(idle_unparked(st), s + 1u);
        if (atomic_compare_exchange_weak_explicit(&rt->idle_state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            w->searching = true;
            return true;
        }
    }
}

static void rt_transition_from_searching(bg_runtime_t *rt, bg_worker_t *w, bool cascade) {
    if (!w->searching) return;
    w->searching = false;
    uint64_t prev = atomic_fetch_sub_explicit(&rt->idle_state, 1ULL, memory_order_acq_rel);
    if (cascade && idle_searching(prev) == 1u) {
        rt_unpark_one(rt, true);
    }
}

/* ==========================================================================
 * Global Injection Ring Buffer & Local Push (with Overflow Batching)
 * ========================================================================== */

static void rt_inject_ensure_locked(bg_runtime_t *rt, size_t extra) {
    if (rt->inject_count + extra <= rt->inject_cap) return;
    size_t new_cap = rt->inject_cap ? rt->inject_cap * 2u : 1024u;
    while (new_cap < rt->inject_count + extra) new_cap *= 2u;
    uint64_t *new_ring = (uint64_t *)malloc(new_cap * sizeof(uint64_t));
    if (!new_ring) abort();
    size_t mask = rt->inject_cap - 1u;
    for (size_t i = 0; i < rt->inject_count; i++) {
        new_ring[i] = rt->inject_ring[(rt->inject_head + i) & mask];
    }
    free(rt->inject_ring);
    rt->inject_ring = new_ring;
    rt->inject_cap  = new_cap;
    rt->inject_head = 0;
}

static void rt_inject_push(bg_runtime_t *rt, uint64_t task_id) {
    if (task_id == 0) return;

    bg_mutex_lock(&rt->inject_mu);
    rt_inject_ensure_locked(rt, 1u);
    size_t mask = rt->inject_cap - 1u;
    rt->inject_ring[(rt->inject_head + rt->inject_count) & mask] = task_id;
    rt->inject_count++;
    atomic_fetch_add_explicit(&rt->inject_len, 1, memory_order_seq_cst);
    bg_mutex_unlock(&rt->inject_mu);

    atomic_fetch_add_explicit(&rt->global_injections, 1, memory_order_relaxed);
    rt_unpark_one(rt, false);
}

static void rt_inject_push_batch(bg_runtime_t *rt, const uint64_t *ids, uint32_t count) {
    if (count == 0) return;

    bg_mutex_lock(&rt->inject_mu);
    rt_inject_ensure_locked(rt, count);
    size_t mask = rt->inject_cap - 1u;
    for (uint32_t i = 0; i < count; i++) {
        rt->inject_ring[(rt->inject_head + rt->inject_count) & mask] = ids[i];
        rt->inject_count++;
    }
    atomic_fetch_add_explicit(&rt->inject_len, (int64_t)count, memory_order_seq_cst);
    bg_mutex_unlock(&rt->inject_mu);

    atomic_fetch_add_explicit(&rt->global_injections, (int64_t)count, memory_order_relaxed);
    rt_unpark_one(rt, true);
}

static uint64_t rt_inject_pop(bg_runtime_t *rt) {
    if (atomic_load_explicit(&rt->inject_len, memory_order_acquire) == 0) {
        return 0;
    }
    bg_mutex_lock(&rt->inject_mu);
    uint64_t id = 0;
    if (rt->inject_count > 0) {
        size_t mask = rt->inject_cap - 1u;
        id = rt->inject_ring[rt->inject_head & mask];
        rt->inject_head = (rt->inject_head + 1u) & mask;
        rt->inject_count--;
        atomic_fetch_sub_explicit(&rt->inject_len, 1, memory_order_seq_cst);
    }
    bg_mutex_unlock(&rt->inject_mu);
    return id;
}

static uint64_t rt_inject_pop_batch(bg_runtime_t *rt, bg_worker_t *w) {
    int64_t avail = atomic_load_explicit(&rt->inject_len, memory_order_acquire);
    if (avail <= 0) return 0;

    bg_local_queue_t *q = &w->local;
    uint64_t h = atomic_load_explicit(&q->head, memory_order_acquire);
    uint32_t t = atomic_load_explicit(&q->tail, memory_order_relaxed);
    uint32_t free_slots = LOCAL_QUEUE_CAP - (t - head_steal(h));
    uint32_t max_batch = (uint32_t)(avail / rt->num_workers + 1);
    if (max_batch > LOCAL_QUEUE_CAP / 2u) max_batch = LOCAL_QUEUE_CAP / 2u;
    if (max_batch > free_slots + 1u) max_batch = free_slots + 1u;
    if (max_batch == 0) max_batch = 1;

    bg_mutex_lock(&rt->inject_mu);
    if (rt->inject_count == 0) {
        bg_mutex_unlock(&rt->inject_mu);
        return 0;
    }
    size_t mask = rt->inject_cap - 1u;
    uint64_t first = rt->inject_ring[rt->inject_head & mask];
    rt->inject_head = (rt->inject_head + 1u) & mask;
    rt->inject_count--;
    int64_t popped = 1;

    uint32_t pushed = 0;
    while (pushed + 1u < max_batch && rt->inject_count > 0) {
        uint64_t id = rt->inject_ring[rt->inject_head & mask];
        rt->inject_head = (rt->inject_head + 1u) & mask;
        rt->inject_count--;
        atomic_store_explicit(&q->buffer[(t + pushed) & LOCAL_QUEUE_MASK], id, memory_order_relaxed);
        pushed++;
        popped++;
    }
    atomic_fetch_sub_explicit(&rt->inject_len, popped, memory_order_seq_cst);
    bg_mutex_unlock(&rt->inject_mu);

    if (pushed > 0) {
        atomic_store_explicit(&q->tail, t + pushed, memory_order_release);
    }
    return first;
}

static void rt_local_push_back(bg_runtime_t *rt, bg_worker_t *w, uint64_t task_id) {
    bg_local_queue_t *q = &w->local;

    for (;;) {
        uint64_t h = atomic_load_explicit(&q->head, memory_order_acquire);
        uint32_t steal = head_steal(h);
        uint32_t real  = head_real(h);
        uint32_t tail  = atomic_load_explicit(&q->tail, memory_order_relaxed);

        if ((uint32_t)(tail - steal) < LOCAL_QUEUE_CAP) {
            atomic_store_explicit(&q->buffer[tail & LOCAL_QUEUE_MASK], task_id, memory_order_relaxed);
            atomic_store_explicit(&q->tail, tail + 1u, memory_order_release);
            atomic_fetch_add_explicit(&rt->local_pushes, 1, memory_order_relaxed);
            if (rt->num_workers > 1) {
                rt_unpark_one(rt, false);
            }
            return;
        }

        if (steal != real) {
            rt_inject_push(rt, task_id);
            return;
        }

        const uint32_t half = LOCAL_QUEUE_CAP / 2u;
        uint64_t overflow[LOCAL_QUEUE_CAP / 2u + 1u];
        for (uint32_t i = 0; i < half; i++) {
            overflow[i] = atomic_load_explicit(&q->buffer[(real + i) & LOCAL_QUEUE_MASK], memory_order_relaxed);
        }
        uint64_t next_h = pack_head(real + half, real + half);
        if (atomic_compare_exchange_strong_explicit(&q->head, &h, next_h,
                                                    memory_order_acq_rel, memory_order_acquire)) {
            overflow[half] = task_id;
            atomic_fetch_add_explicit(&rt->overflow_batches, 1, memory_order_relaxed);
            rt_inject_push_batch(rt, overflow, half + 1u);
            return;
        }
    }
}

static void rt_schedule_task(bg_runtime_t *rt, int64_t from_worker, uint64_t task_id, bool use_lifo) {
    if (from_worker >= 0 && from_worker < rt->num_workers) {
        bg_worker_t *w = &rt->workers[from_worker];
        if (use_lifo) {
            uint64_t prev = w->lifo_slot;
            w->lifo_slot = task_id;
            if (prev != 0) {
                rt_local_push_back(rt, w, prev);
            } else if (rt->num_workers > 1) {
                rt_unpark_one(rt, false);
            }
        } else {
            rt_local_push_back(rt, w, task_id);
        }
    } else {
        rt_inject_push(rt, task_id);
    }
}

/* Cross-TU unpark helper used by src/baguio_timer.c. */
void bg_rt_unpark_one(bg_runtime_t *rt, bool force) {
    if (rt) rt_unpark_one(rt, force);
}

/* ==========================================================================
 * Runtime Lifecycle
 * ========================================================================== */

static uint64_t rt_create_impl(const baguio_config_t *cfg, bool current_thread) {
    bg_runtime_t *rt = (bg_runtime_t *)calloc(1, sizeof(bg_runtime_t));
    if (!rt) abort();

    int64_t nw = current_thread ? 1 : ((cfg && cfg->num_workers > 0) ? cfg->num_workers : 4);
    if (nw > 256) nw = 256;
    rt->num_workers = nw;
    rt->global_queue_interval = (cfg && cfg->global_queue_interval > 0) ? cfg->global_queue_interval : 61;
    rt->max_lifo_polls        = (cfg && cfg->max_lifo_polls > 0) ? cfg->max_lifo_polls : 31;
    rt->coop_budget           = (cfg && cfg->coop_budget > 0) ? cfg->coop_budget : 128;
    rt->current_thread        = current_thread;

    rt->workers = (bg_worker_t *)calloc((size_t)nw, sizeof(bg_worker_t));
    if (!rt->workers) abort();

    uint64_t base_seed = (uint64_t)baguio_clock_ns() ^ 0x9E3779B97F4A7C15ULL;
    for (int64_t i = 0; i < nw; i++) {
        bg_worker_t *w = &rt->workers[i];
        w->id = i;
        local_queue_init(&w->local);
        w->lifo_slot  = 0;
        w->lifo_polls = 0;
        w->tick       = 0;
        w->rng        = base_seed ^ ((uint64_t)(i + 1) * 0xBF58476D1CE4E5B9ULL);
        if (w->rng == 0) w->rng = (uint64_t)(i + 1);
        w->searching  = false;
        w->free_top   = 0;
        bg_cond_init(&w->park_cv);
        w->parked   = false;
        w->notified = false;
        w->poll_start_ns = 0;
        atomic_init(&w->polls, 0);
        atomic_init(&w->steals, 0);
        atomic_init(&w->tasks_stolen, 0);
        atomic_init(&w->parks, 0);
        atomic_init(&w->busy_duration_ns, 0);
        atomic_init(&w->poll_min_ns, INT64_MAX);
        atomic_init(&w->poll_max_ns, 0);
        for (int b = 0; b < BAGUIO_HIST_BUCKETS; b++) {
            atomic_init(&w->hist_buckets[b], 0);
        }
        atomic_init(&w->hist_samples, 0);
        atomic_init(&w->hist_total_ns, 0);
        atomic_init(&w->hist_min_ns, INT64_MAX);
        atomic_init(&w->hist_max_ns, 0);
    }

    bg_mutex_init(&rt->inject_mu);
    rt->inject_cap   = 1024u;
    rt->inject_ring  = (uint64_t *)malloc(rt->inject_cap * sizeof(uint64_t));
    if (!rt->inject_ring) abort();
    rt->inject_head  = 0;
    rt->inject_count = 0;
    atomic_init(&rt->inject_len, 0);

    atomic_init(&rt->idle_state, pack_idle((uint32_t)nw, 0));
    bg_mutex_init(&rt->park_mu);
    rt->parked_stack = (int64_t *)calloc((size_t)nw, sizeof(int64_t));
    if (!rt->parked_stack) abort();
    rt->parked_top = 0;
    atomic_init(&rt->parked_count, 0);

    atomic_init(&rt->shutdown_graceful, false);
    atomic_init(&rt->shutdown_now, false);
    bg_mutex_init(&rt->idle_wait_mu);
    bg_cond_init(&rt->idle_wait_cv);

    bg_mutex_init(&rt->slab_mu);
    for (uint32_t c = 0; c < TASK_MAX_CHUNKS; c++) {
        atomic_init(&rt->chunks[c], NULL);
    }
    rt->num_chunks      = 0;
    rt->next_slot_idx   = 0;
    rt->global_free     = NULL;
    rt->global_free_len = 0;
    rt->global_free_cap = 0;
    atomic_init(&rt->slab_slots_allocated, 0);
    atomic_init(&rt->tasks_recycled, 0);

    rt->timers = bg_timer_wheel_create(rt, (cfg && cfg->start_paused != 0));

    int64_t max_blk = (cfg && cfg->max_blocking_threads > 0) ? cfg->max_blocking_threads : 512;
    int64_t ka_ms   = (cfg && cfg->blocking_keep_alive_ms > 0) ? cfg->blocking_keep_alive_ms : 10000;
    rt->blocking    = bg_blocking_pool_create(rt, max_blk, ka_ms);

    atomic_init(&rt->io_driver, NULL);
    rt->io_driver_worker = -1;

    atomic_init(&rt->tasks_spawned, 0);
    atomic_init(&rt->tasks_completed, 0);
    atomic_init(&rt->tasks_cancelled, 0);
    atomic_init(&rt->tasks_in_flight, 0);
    atomic_init(&rt->local_pushes, 0);
    atomic_init(&rt->lifo_polls, 0);
    atomic_init(&rt->global_injections, 0);
    atomic_init(&rt->overflow_batches, 0);
    atomic_init(&rt->steal_attempts, 0);
    atomic_init(&rt->steal_successes, 0);
    atomic_init(&rt->tasks_stolen, 0);
    atomic_init(&rt->park_count, 0);
    atomic_init(&rt->unpark_count, 0);
    atomic_init(&rt->timers_fired, 0);

    return (uint64_t)(uintptr_t)rt;
}

uint64_t baguio_rt_create(const baguio_config_t *cfg) {
    return rt_create_impl(cfg, false);
}

uint64_t baguio_rt_create_current_thread(const baguio_config_t *cfg) {
    return rt_create_impl(cfg, true);
}

uint64_t baguio_rt_io_driver(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    struct bg_io_driver *drv = atomic_load_explicit(&rt->io_driver, memory_order_acquire);
    if (drv) return (uint64_t)(uintptr_t)drv;

    bool created = false;
    bg_mutex_lock(&rt->park_mu);
    drv = atomic_load_explicit(&rt->io_driver, memory_order_relaxed);
    if (!drv) {
        drv = bg_io_driver_create(rt_handle);
        atomic_store_explicit(&rt->io_driver, drv, memory_order_release);
        created = true;
    }
    bg_mutex_unlock(&rt->park_mu);

    if (created) {
        /* Wake one parked worker (if any) so it acquires the I/O driver lease. */
        rt_unpark_one(rt, true);
    }
    return (uint64_t)(uintptr_t)drv;
}

void baguio_rt_destroy(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;

    struct bg_io_driver *drv = atomic_exchange_explicit(&rt->io_driver, NULL, memory_order_acq_rel);
    if (drv) {
        bg_io_driver_destroy(drv);
    }

    if (rt->blocking) {
        bg_blocking_pool_destroy(rt->blocking);
        rt->blocking = NULL;
    }

    if (rt->timers) {
        bg_timer_wheel_destroy(rt->timers);
        rt->timers = NULL;
    }

    for (int64_t c = 0; c < rt->num_chunks; c++) {
        bg_task_t *arr = atomic_load_explicit(&rt->chunks[c], memory_order_relaxed);
        if (!arr) continue;
        for (uint32_t i = 0; i < TASK_CHUNK_SIZE; i++) {
            if (arr[i].join_inited) {
                bg_buf_free(&arr[i].payload);
                bg_buf_free(&arr[i].result);
                bg_waker_list_clear(&arr[i].join_wakers);
                bg_cond_destroy(&arr[i].join_cv);
                bg_mutex_destroy(&arr[i].join_mu);
            }
        }
        free(arr);
    }

    free(rt->global_free);
    free(rt->inject_ring);

    for (int64_t i = 0; i < rt->num_workers; i++) {
        bg_cond_destroy(&rt->workers[i].park_cv);
    }
    free(rt->workers);
    free(rt->parked_stack);

    bg_mutex_destroy(&rt->slab_mu);
    bg_cond_destroy(&rt->idle_wait_cv);
    bg_mutex_destroy(&rt->idle_wait_mu);
    bg_mutex_destroy(&rt->park_mu);
    bg_mutex_destroy(&rt->inject_mu);
    free(rt);
}

void baguio_rt_shutdown(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    atomic_store_explicit(&rt->shutdown_graceful, true, memory_order_seq_cst);
    rt_unpark_all(rt);
    if (rt->blocking) {
        bg_blocking_pool_shutdown(rt->blocking, false);
    }
}

void baguio_rt_shutdown_now(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    atomic_store_explicit(&rt->shutdown_now, true, memory_order_seq_cst);
    atomic_store_explicit(&rt->shutdown_graceful, true, memory_order_seq_cst);
    rt_unpark_all(rt);
    if (rt->blocking) {
        bg_blocking_pool_shutdown(rt->blocking, true);
    }
    bg_mutex_lock(&rt->idle_wait_mu);
    bg_cond_broadcast(&rt->idle_wait_cv);
    bg_mutex_unlock(&rt->idle_wait_mu);
}

bool baguio_rt_shutdown_timeout(uint64_t rt_handle, int64_t timeout_ns) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return true;

    baguio_rt_shutdown(rt_handle);
    int64_t deadline = baguio_clock_ns() + (timeout_ns > 0 ? timeout_ns : 0);

    bg_mutex_lock(&rt->idle_wait_mu);
    while (atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) > 0 &&
           !atomic_load_explicit(&rt->shutdown_now, memory_order_acquire)) {
        if (baguio_clock_ns() >= deadline) {
            break;
        }
        bg_cond_timedwait_ns(&rt->idle_wait_cv, &rt->idle_wait_mu, deadline);
    }
    bool drained = (atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) == 0);
    bg_mutex_unlock(&rt->idle_wait_mu);

    if (!drained) {
        baguio_rt_shutdown_now(rt_handle);
        return false;
    }
    return true;
}

void baguio_rt_wait_idle(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    bg_mutex_lock(&rt->idle_wait_mu);
    while (atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) > 0 &&
           !atomic_load_explicit(&rt->shutdown_now, memory_order_acquire)) {
        bg_cond_wait(&rt->idle_wait_cv, &rt->idle_wait_mu);
    }
    bg_mutex_unlock(&rt->idle_wait_mu);
}

bool baguio_rt_is_shutdown(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return true;
    if (atomic_load_explicit(&rt->shutdown_now, memory_order_acquire)) return true;
    if (atomic_load_explicit(&rt->shutdown_graceful, memory_order_acquire) &&
        atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) == 0) {
        return true;
    }
    return false;
}

int64_t baguio_rt_num_workers(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    return rt ? rt->num_workers : 0;
}

void baguio_rt_metrics(uint64_t rt_handle, baguio_metrics_t *out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || !out) return;
    out->num_workers          = rt->num_workers;
    out->tasks_spawned        = atomic_load_explicit(&rt->tasks_spawned, memory_order_relaxed);
    out->tasks_completed      = atomic_load_explicit(&rt->tasks_completed, memory_order_relaxed);
    out->tasks_cancelled      = atomic_load_explicit(&rt->tasks_cancelled, memory_order_relaxed);
    out->tasks_in_flight      = atomic_load_explicit(&rt->tasks_in_flight, memory_order_relaxed);
    out->local_pushes         = atomic_load_explicit(&rt->local_pushes, memory_order_relaxed);
    out->lifo_polls           = atomic_load_explicit(&rt->lifo_polls, memory_order_relaxed);
    out->global_injections    = atomic_load_explicit(&rt->global_injections, memory_order_relaxed);
    out->overflow_batches     = atomic_load_explicit(&rt->overflow_batches, memory_order_relaxed);
    out->steal_attempts       = atomic_load_explicit(&rt->steal_attempts, memory_order_relaxed);
    out->steal_successes      = atomic_load_explicit(&rt->steal_successes, memory_order_relaxed);
    out->tasks_stolen         = atomic_load_explicit(&rt->tasks_stolen, memory_order_relaxed);
    out->park_count           = atomic_load_explicit(&rt->park_count, memory_order_relaxed);
    out->unpark_count         = atomic_load_explicit(&rt->unpark_count, memory_order_relaxed);
    out->timers_fired         = atomic_load_explicit(&rt->timers_fired, memory_order_relaxed);
    out->tasks_recycled       = atomic_load_explicit(&rt->tasks_recycled, memory_order_relaxed);
    out->slab_slots_allocated = atomic_load_explicit(&rt->slab_slots_allocated, memory_order_relaxed);
    bg_blocking_pool_metrics(rt->blocking,
                             &out->blocking_threads_alive,
                             &out->blocking_threads_idle,
                             &out->blocking_queue_depth);
    struct bg_io_driver *drv = atomic_load_explicit(&rt->io_driver, memory_order_acquire);
    out->io_registrations   = drv ? bg_io_driver_active_count(drv) : 0;
    out->global_queue_depth = atomic_load_explicit(&rt->inject_len, memory_order_relaxed);
    out->active_timers      = rt->timers ? bg_timer_wheel_active_count(rt->timers) : 0;
    int64_t total_busy = 0;
    for (int64_t i = 0; i < rt->num_workers; i++) {
        total_busy += atomic_load_explicit(&rt->workers[i].busy_duration_ns, memory_order_relaxed);
    }
    out->total_busy_duration_ns = total_busy;
}

void baguio_rt_worker_metrics(uint64_t rt_handle, int64_t worker_id, baguio_worker_metrics_t *out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || !out || worker_id < 0 || worker_id >= rt->num_workers) return;
    bg_worker_t *w = &rt->workers[worker_id];
    int64_t polls  = atomic_load_explicit(&w->polls, memory_order_relaxed);
    int64_t pmin   = atomic_load_explicit(&w->poll_min_ns, memory_order_relaxed);
    out->worker_id        = worker_id;
    out->polls            = polls;
    out->steals           = atomic_load_explicit(&w->steals, memory_order_relaxed);
    out->tasks_stolen     = atomic_load_explicit(&w->tasks_stolen, memory_order_relaxed);
    out->local_depth      = (int64_t)local_queue_len(&w->local);
    out->parks            = atomic_load_explicit(&w->parks, memory_order_relaxed);
    out->busy_duration_ns = atomic_load_explicit(&w->busy_duration_ns, memory_order_relaxed);
    out->poll_min_ns      = (polls > 0 && pmin != INT64_MAX) ? pmin : 0;
    out->poll_max_ns      = atomic_load_explicit(&w->poll_max_ns, memory_order_relaxed);
}

static const int64_t BG_HIST_UPPER_NS[BAGUIO_HIST_BUCKETS - 1] = {
    10000LL,      /* b0:  <= 10 us */
    25000LL,      /* b1:  <= 25 us */
    50000LL,      /* b2:  <= 50 us */
    100000LL,     /* b3:  <= 100 us */
    250000LL,     /* b4:  <= 250 us */
    500000LL,     /* b5:  <= 500 us */
    1000000LL,    /* b6:  <= 1 ms */
    2500000LL,    /* b7:  <= 2.5 ms */
    5000000LL,    /* b8:  <= 5 ms */
    10000000LL,   /* b9:  <= 10 ms */
    50000000LL    /* b10: <= 50 ms; b11: > 50 ms */
};

static inline int bg_hist_bucket_index(int64_t dur_ns) {
    for (int i = 0; i < BAGUIO_HIST_BUCKETS - 1; i++) {
        if (dur_ns <= BG_HIST_UPPER_NS[i]) return i;
    }
    return BAGUIO_HIST_BUCKETS - 1;
}

static inline void bg_atomic_min( _Atomic int64_t *slot, int64_t v) {
    int64_t cur = atomic_load_explicit(slot, memory_order_relaxed);
    while (v < cur && !atomic_compare_exchange_weak_explicit(slot, &cur, v,
                                                             memory_order_relaxed, memory_order_relaxed)) {}
}

static inline void bg_atomic_max( _Atomic int64_t *slot, int64_t v) {
    int64_t cur = atomic_load_explicit(slot, memory_order_relaxed);
    while (v > cur && !atomic_compare_exchange_weak_explicit(slot, &cur, v,
                                                             memory_order_relaxed, memory_order_relaxed)) {}
}

static inline void rt_worker_record_poll_end(bg_runtime_t *rt, int64_t worker_id) {
    if (!rt || worker_id < 0 || worker_id >= rt->num_workers) return;
    bg_worker_t *w = &rt->workers[worker_id];
    if (w->current_task_settled) return;
    w->current_task_settled = true;
    int64_t start = w->poll_start_ns;
    w->poll_start_ns = 0;
    if (start <= 0) return;

    int64_t dur = baguio_clock_ns() - start;
    if (dur < 0) dur = 0;
    atomic_fetch_add_explicit(&w->busy_duration_ns, dur, memory_order_relaxed);
    bg_atomic_min(&w->poll_min_ns, dur);
    bg_atomic_max(&w->poll_max_ns, dur);

    int idx = bg_hist_bucket_index(dur);
    atomic_fetch_add_explicit(&w->hist_buckets[idx], 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&w->hist_samples, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&w->hist_total_ns, dur, memory_order_relaxed);
    bg_atomic_min(&w->hist_min_ns, dur);
    bg_atomic_max(&w->hist_max_ns, dur);
}

static int64_t bg_hist_quantile_ns(const int64_t buckets[BAGUIO_HIST_BUCKETS],
                                   int64_t total, int64_t min_ns, int64_t max_ns,
                                   int64_t num, int64_t den) {
    if (total <= 0) return 0;
    int64_t target = (total * num + den - 1) / den;
    if (target < 1) target = 1;
    int64_t cum = 0;
    for (int i = 0; i < BAGUIO_HIST_BUCKETS; i++) {
        int64_t cnt = buckets[i];
        if (cnt <= 0) continue;
        if (cum + cnt >= target) {
            int64_t lo = (i == 0) ? 0 : BG_HIST_UPPER_NS[i - 1];
            int64_t hi = (i < BAGUIO_HIST_BUCKETS - 1) ? BG_HIST_UPPER_NS[i] : (max_ns > lo ? max_ns : lo);
            int64_t est = lo + ((hi - lo) * (target - cum)) / cnt;
            if (est < min_ns) est = min_ns;
            if (est > max_ns) est = max_ns;
            return est;
        }
        cum += cnt;
    }
    return max_ns;
}

void baguio_rt_poll_histogram(uint64_t rt_handle, baguio_poll_histogram_t *out) {
    if (!out) return;
    memset(out, 0, sizeof(*out));
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;

    int64_t buckets[BAGUIO_HIST_BUCKETS];
    memset(buckets, 0, sizeof(buckets));
    int64_t total_samples = 0;
    int64_t total_ns      = 0;
    int64_t min_ns        = INT64_MAX;
    int64_t max_ns        = 0;

    for (int64_t i = 0; i < rt->num_workers; i++) {
        bg_worker_t *w = &rt->workers[i];
        int64_t ws = atomic_load_explicit(&w->hist_samples, memory_order_relaxed);
        total_samples += ws;
        total_ns      += atomic_load_explicit(&w->hist_total_ns, memory_order_relaxed);
        if (ws > 0) {
            int64_t wmin = atomic_load_explicit(&w->hist_min_ns, memory_order_relaxed);
            int64_t wmax = atomic_load_explicit(&w->hist_max_ns, memory_order_relaxed);
            if (wmin < min_ns) min_ns = wmin;
            if (wmax > max_ns) max_ns = wmax;
        }
        for (int b = 0; b < BAGUIO_HIST_BUCKETS; b++) {
            buckets[b] += atomic_load_explicit(&w->hist_buckets[b], memory_order_relaxed);
        }
    }

    if (total_samples == 0 || min_ns == INT64_MAX) min_ns = 0;
    out->total_samples = total_samples;
    out->total_ns      = total_ns;
    out->mean_ns       = (total_samples > 0) ? (total_ns / total_samples) : 0;
    out->min_ns        = min_ns;
    out->max_ns        = max_ns;
    out->p50_ns        = bg_hist_quantile_ns(buckets, total_samples, min_ns, max_ns, 50, 100);
    out->p95_ns        = bg_hist_quantile_ns(buckets, total_samples, min_ns, max_ns, 95, 100);
    out->p99_ns        = bg_hist_quantile_ns(buckets, total_samples, min_ns, max_ns, 99, 100);
    out->b0  = buckets[0];
    out->b1  = buckets[1];
    out->b2  = buckets[2];
    out->b3  = buckets[3];
    out->b4  = buckets[4];
    out->b5  = buckets[5];
    out->b6  = buckets[6];
    out->b7  = buckets[7];
    out->b8  = buckets[8];
    out->b9  = buckets[9];
    out->b10 = buckets[10];
    out->b11 = buckets[11];
}

void baguio_rt_reset_poll_histogram(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    for (int64_t i = 0; i < rt->num_workers; i++) {
        bg_worker_t *w = &rt->workers[i];
        for (int b = 0; b < BAGUIO_HIST_BUCKETS; b++) {
            atomic_store_explicit(&w->hist_buckets[b], 0, memory_order_relaxed);
        }
        atomic_store_explicit(&w->hist_samples, 0, memory_order_relaxed);
        atomic_store_explicit(&w->hist_total_ns, 0, memory_order_relaxed);
        atomic_store_explicit(&w->hist_min_ns, INT64_MAX, memory_order_relaxed);
        atomic_store_explicit(&w->hist_max_ns, 0, memory_order_relaxed);
    }
}

static const char *bg_wait_kind_str(int64_t k) {
    switch (k) {
        case BAGUIO_WAIT_NONE:           return "none";
        case BAGUIO_WAIT_TIMER:          return "timer";
        case BAGUIO_WAIT_CHAN_RECV:      return "chan_recv";
        case BAGUIO_WAIT_CHAN_SEND:      return "chan_send";
        case BAGUIO_WAIT_UNBOUNDED_RECV: return "unbounded_recv";
        case BAGUIO_WAIT_ONESHOT:        return "oneshot";
        case BAGUIO_WAIT_NOTIFY:         return "notify";
        case BAGUIO_WAIT_SEMAPHORE:      return "semaphore";
        case BAGUIO_WAIT_BARRIER:        return "barrier";
        case BAGUIO_WAIT_MUTEX:          return "mutex";
        case BAGUIO_WAIT_RWLOCK_READ:    return "rwlock_read";
        case BAGUIO_WAIT_RWLOCK_WRITE:   return "rwlock_write";
        case BAGUIO_WAIT_WATCH:          return "watch";
        case BAGUIO_WAIT_BROADCAST:      return "broadcast";
        case BAGUIO_WAIT_CANCEL_TOKEN:   return "cancel_token";
        case BAGUIO_WAIT_JOIN:           return "join";
        case BAGUIO_WAIT_JOIN_SET:       return "join_set";
        case BAGUIO_WAIT_TRACKER:        return "tracker";
        case BAGUIO_WAIT_IO_READABLE:    return "io_readable";
        case BAGUIO_WAIT_IO_WRITABLE:    return "io_writable";
        case BAGUIO_WAIT_SELECT:         return "select";
        default:                         return "unknown";
    }
}

static const char *bg_task_dump_state_str(int64_t st) {
    switch (st) {
        case BAGUIO_TASK_DUMP_RUNNING:  return "RUNNING";
        case BAGUIO_TASK_DUMP_NOTIFIED: return "NOTIFIED";
        default:                        return "PARKED";
    }
}

int64_t baguio_rt_dump_tasks(uint64_t rt_handle, gs_rref out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;

    int64_t now = baguio_clock_ns();
    bg_mutex_lock(&rt->slab_mu);
    uint32_t max_slots = rt->next_slot_idx;
    bg_mutex_unlock(&rt->slab_mu);

    int64_t count = 0;
    for (uint32_t idx = 0; idx < max_slots; idx++) {
        bg_task_t *t = rt_slot_ptr(rt, idx);
        if (!t) continue;
        uint64_t gr1 = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (!(gr_refs(gr1) & TASK_REF_SCHEDULER)) continue;
        uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) continue;

        baguio_task_dump_entry_t e;
        memset(&e, 0, sizeof(e));
        e.task_id       = pack_task_id(gr_gen(gr1), idx);
        e.tag           = t->tag;
        e.poll_count    = atomic_load_explicit(&t->poll_count, memory_order_relaxed);
        int64_t sp      = atomic_load_explicit(&t->spawned_ns, memory_order_relaxed);
        int64_t lp      = atomic_load_explicit(&t->last_poll_ns, memory_order_relaxed);
        e.age_ns        = (sp > 0 && now >= sp) ? (now - sp) : 0;
        e.since_poll_ns = (lp > 0 && now >= lp) ? (now - lp) : -1;
        e.wait_kind     = atomic_load_explicit(&t->wait_kind, memory_order_acquire);
        e.wait_resource = atomic_load_explicit(&t->wait_resource, memory_order_relaxed);
        if (st & TASK_STATE_RUNNING)       e.state = BAGUIO_TASK_DUMP_RUNNING;
        else if (st & TASK_STATE_NOTIFIED) e.state = BAGUIO_TASK_DUMP_NOTIFIED;
        else                               e.state = BAGUIO_TASK_DUMP_PARKED;

        /* Re-verify generation to avoid torn snapshot during concurrent recycle. */
        uint64_t gr2 = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr2) != gr_gen(gr1) || !(gr_refs(gr2) & TASK_REF_SCHEDULER)) continue;

        gs_bld_append(out, (const uint8_t *)&e, (int64_t)sizeof(e));
        count++;
    }
    return count;
}

bool baguio_task_dump_read(baguio_bytes_t buf, int64_t index, baguio_task_dump_entry_t *out) {
    if (!out) return false;
    memset(out, 0, sizeof(*out));
    if (!buf.data || index < 0) return false;
    int64_t stride = (int64_t)sizeof(baguio_task_dump_entry_t);
    int64_t offset = index * stride;
    if (offset + stride > buf.len) return false;
    memcpy(out, buf.data + offset, (size_t)stride);
    return true;
}

int64_t baguio_rt_dump_tasks_text(uint64_t rt_handle, gs_rref out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;

    int64_t now = baguio_clock_ns();
    bg_mutex_lock(&rt->slab_mu);
    uint32_t max_slots = rt->next_slot_idx;
    bg_mutex_unlock(&rt->slab_mu);

    char line[256];
    int64_t count = 0;
    for (uint32_t idx = 0; idx < max_slots; idx++) {
        bg_task_t *t = rt_slot_ptr(rt, idx);
        if (!t) continue;
        uint64_t gr1 = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (!(gr_refs(gr1) & TASK_REF_SCHEDULER)) continue;
        uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) continue;

        uint64_t tid    = pack_task_id(gr_gen(gr1), idx);
        uint64_t tag    = t->tag;
        int64_t  polls  = atomic_load_explicit(&t->poll_count, memory_order_relaxed);
        int64_t  sp     = atomic_load_explicit(&t->spawned_ns, memory_order_relaxed);
        int64_t  lp     = atomic_load_explicit(&t->last_poll_ns, memory_order_relaxed);
        int64_t  age_us = (sp > 0 && now >= sp) ? ((now - sp) / 1000LL) : 0;
        int64_t  lp_us  = (lp > 0 && now >= lp) ? ((now - lp) / 1000LL) : -1;
        int64_t  wk     = atomic_load_explicit(&t->wait_kind, memory_order_acquire);
        uint64_t wr     = atomic_load_explicit(&t->wait_resource, memory_order_relaxed);
        int64_t  dst    = (st & TASK_STATE_RUNNING) ? BAGUIO_TASK_DUMP_RUNNING
                        : ((st & TASK_STATE_NOTIFIED) ? BAGUIO_TASK_DUMP_NOTIFIED : BAGUIO_TASK_DUMP_PARKED);

        uint64_t gr2 = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr2) != gr_gen(gr1) || !(gr_refs(gr2) & TASK_REF_SCHEDULER)) continue;

        int n = snprintf(line, sizeof(line),
                         "task=0x%" PRIx64 " tag=%" PRIu64 " state=%s polls=%" PRId64
                         " age=%" PRId64 "us since_poll=%" PRId64 "us wait=%s(0x%" PRIx64 ")\n",
                         tid, tag, bg_task_dump_state_str(dst), polls,
                         age_us, lp_us, bg_wait_kind_str(wk), wr);
        if (n > 0) {
            int64_t len = (n < (int)sizeof(line)) ? (int64_t)n : (int64_t)(sizeof(line) - 1);
            gs_bld_append(out, (const uint8_t *)line, len);
        }
        count++;
    }
    return count;
}

/* ==========================================================================
 * Spawning, Polling, Stealing & Parking Loop
 * ========================================================================== */

static uint64_t rt_spawn_bytes_impl(uint64_t rt_handle, int64_t from_worker,
                                    uint64_t tag, baguio_bytes_t payload, bool detached) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;

    bg_task_t *t = rt_alloc_task(rt, from_worker, detached);
    t->tag = tag;
    bg_buf_set(&t->payload, payload.data, payload.len);
    uint64_t tid = t->task_id;

    atomic_fetch_add_explicit(&rt->tasks_spawned, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&rt->tasks_in_flight, 1, memory_order_seq_cst);

    rt_schedule_task(rt, from_worker, tid, true);
    return tid;
}

static uint64_t rt_spawn_raw_impl(uint64_t rt_handle, int64_t from_worker,
                                  uint64_t tag, int64_t arg0, int64_t arg1, bool detached) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;

    bg_task_t *t = rt_alloc_task(rt, from_worker, detached);
    t->tag  = tag;
    t->arg0 = arg0;
    t->arg1 = arg1;
    uint64_t tid = t->task_id;

    atomic_fetch_add_explicit(&rt->tasks_spawned, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&rt->tasks_in_flight, 1, memory_order_seq_cst);

    rt_schedule_task(rt, from_worker, tid, true);
    return tid;
}

uint64_t baguio_spawn_bytes(uint64_t rt_handle, int64_t from_worker, uint64_t tag, baguio_bytes_t payload) {
    return rt_spawn_bytes_impl(rt_handle, from_worker, tag, payload, false);
}

uint64_t baguio_spawn_raw(uint64_t rt_handle, int64_t from_worker, uint64_t tag, int64_t arg0, int64_t arg1) {
    return rt_spawn_raw_impl(rt_handle, from_worker, tag, arg0, arg1, false);
}

uint64_t baguio_spawn_bytes_detached(uint64_t rt_handle, int64_t from_worker, uint64_t tag, baguio_bytes_t payload) {
    return rt_spawn_bytes_impl(rt_handle, from_worker, tag, payload, true);
}

uint64_t baguio_spawn_raw_detached(uint64_t rt_handle, int64_t from_worker, uint64_t tag, int64_t arg0, int64_t arg1) {
    return rt_spawn_raw_impl(rt_handle, from_worker, tag, arg0, arg1, true);
}

static bool rt_any_local_work(bg_runtime_t *rt) {
    for (int64_t i = 0; i < rt->num_workers; i++) {
        if (!local_queue_is_empty(&rt->workers[i].local)) {
            return true;
        }
    }
    return false;
}

static uint64_t rt_steal_work(bg_runtime_t *rt, bg_worker_t *w) {
    if (rt->num_workers <= 1) return 0;

    int64_t start = (int64_t)(xorshift64(&w->rng) % (uint64_t)rt->num_workers);
    for (int64_t i = 0; i < rt->num_workers; i++) {
        int64_t victim_id = (start + i) % rt->num_workers;
        if (victim_id == w->id) continue;

        atomic_fetch_add_explicit(&rt->steal_attempts, 1, memory_order_relaxed);
        uint32_t stolen_n = 0;
        uint64_t task_id = local_queue_steal_into(&rt->workers[victim_id].local, &w->local, &stolen_n);
        if (task_id != 0) {
            atomic_fetch_add_explicit(&rt->steal_successes, 1, memory_order_relaxed);
            atomic_fetch_add_explicit(&rt->tasks_stolen, (int64_t)stolen_n, memory_order_relaxed);
            atomic_fetch_add_explicit(&w->steals, 1, memory_order_relaxed);
            atomic_fetch_add_explicit(&w->tasks_stolen, (int64_t)stolen_n, memory_order_relaxed);
            return task_id;
        }
    }
    return 0;
}

/* Try transitioning a popped task from NOTIFIED -> RUNNING. Returns false if
 * the task was already completed, cancelled, or recycled. */
static bool rt_begin_poll(bg_runtime_t *rt, bg_worker_t *w, uint64_t task_id, baguio_popped_t *out) {
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(task_id);

    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || !(gr_refs(gr) & TASK_REF_SCHEDULER)) {
            return false;
        }
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
            return false;
        }
        uint32_t next = (st & ~TASK_STATE_NOTIFIED) | TASK_STATE_RUNNING;
        if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    int64_t poll_now = baguio_clock_ns();
    w->poll_start_ns        = poll_now;
    w->current_task_settled = false;
    atomic_store_explicit(&t->last_poll_ns, poll_now, memory_order_relaxed);
    atomic_fetch_add_explicit(&t->poll_count, 1, memory_order_relaxed);
    atomic_store_explicit(&t->wait_kind, BAGUIO_WAIT_NONE, memory_order_relaxed);
    atomic_store_explicit(&t->wait_resource, 0u, memory_order_relaxed);
    atomic_fetch_add_explicit(&w->polls, 1, memory_order_relaxed);
    out->task_id     = t->task_id;
    out->tag         = t->tag;
    out->arg0        = t->arg0;
    out->arg1        = t->arg1;
    out->budget      = rt->coop_budget;
    out->wake_reason = atomic_exchange_explicit(&t->wake_reason, BAGUIO_WAKE_READY, memory_order_acq_rel);
    return true;
}

static inline bool rt_watch_done(bg_runtime_t *rt, uint64_t watch_task_id, bool stop_when_idle) {
    if (watch_task_id != 0) {
        return baguio_join_status((uint64_t)(uintptr_t)rt, watch_task_id) != BAGUIO_JOIN_PENDING;
    }
    if (stop_when_idle) {
        return atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) == 0;
    }
    return false;
}

static bool rt_worker_next_impl(uint64_t rt_handle, int64_t worker_id,
                                uint64_t watch_task_id, bool stop_when_idle, baguio_popped_t *out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || !out || worker_id < 0 || worker_id >= rt->num_workers) return false;

    bg_worker_t *w = &rt->workers[worker_id];

    for (;;) {
        if (atomic_load_explicit(&rt->shutdown_now, memory_order_acquire) ||
            rt_watch_done(rt, watch_task_id, stop_when_idle)) {
            out->task_id = 0;
            return false;
        }

        w->tick++;
        uint64_t task_id = 0;

        /* 1. Periodically poll global injection queue + timers + I/O for fairness (Tokio: every 61 ticks). */
        if ((w->tick % rt->global_queue_interval) == 0) {
            baguio_timer_fire_due(rt_handle, worker_id);
            struct bg_io_driver *drv = atomic_load_explicit(&rt->io_driver, memory_order_acquire);
            if (drv && bg_io_driver_try_acquire_lease(drv)) {
                bg_io_driver_turn(drv, 0, worker_id);
                bg_io_driver_release_lease(drv);
            }
            task_id = rt_inject_pop(rt);
        }

        /* 2. Check per-worker LIFO slot (with starvation cap). */
        if (task_id == 0 && w->lifo_slot != 0) {
            if (w->lifo_polls < rt->max_lifo_polls) {
                task_id = w->lifo_slot;
                w->lifo_slot = 0;
                w->lifo_polls++;
                atomic_fetch_add_explicit(&rt->lifo_polls, 1, memory_order_relaxed);
            } else {
                uint64_t demoted = w->lifo_slot;
                w->lifo_slot  = 0;
                w->lifo_polls = 0;
                rt_local_push_back(rt, w, demoted);
            }
        } else if (task_id != 0) {
            w->lifo_polls = 0;
        }

        /* 3. Pop from local work-stealing ring buffer. */
        if (task_id == 0) {
            w->lifo_polls = 0;
            task_id = local_queue_pop(&w->local);
        }

        /* 4. If local is empty, fire due timers, then steal / pop global batch. */
        if (task_id == 0) {
            if (baguio_timer_fire_due(rt_handle, worker_id) > 0) {
                continue;
            }
            if (rt->num_workers <= 1) {
                /* Single-worker / current-thread zero-steal fast path. */
                task_id = rt_inject_pop_batch(rt, w);
            } else if (rt_try_transition_to_searching(rt, w)) {
                for (int pass = 0; pass < 2 && task_id == 0; pass++) {
                    task_id = rt_steal_work(rt, w);
                    if (task_id == 0) {
                        task_id = rt_inject_pop_batch(rt, w);
                    }
                    if (task_id == 0 && pass == 0) {
                        bg_cpu_yield();
                    }
                }
            } else {
                task_id = rt_inject_pop_batch(rt, w);
            }
        }

        /* 5. Found a task! Leave searching (cascading unpark if last searcher) and poll. */
        if (task_id != 0) {
            rt_transition_from_searching(rt, w, true);
            if (rt_begin_poll(rt, w, task_id, out)) {
                return true;
            }
            continue;
        }

        /* 6. Check graceful shutdown or watch completion before parking. */
        if (rt_watch_done(rt, watch_task_id, stop_when_idle)) {
            rt_transition_from_searching(rt, w, false);
            out->task_id = 0;
            return false;
        }
        if (atomic_load_explicit(&rt->shutdown_graceful, memory_order_acquire) &&
            atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) == 0) {
            rt_transition_from_searching(rt, w, false);
            rt_unpark_all(rt);
            out->task_id = 0;
            return false;
        }

        /* 7. Prepare to park. Leave searching without cascade, then verify if last searcher. */
        bool was_last_searcher = false;
        if (w->searching) {
            w->searching = false;
            uint64_t prev = atomic_fetch_sub_explicit(&rt->idle_state, 1ULL, memory_order_acq_rel);
            was_last_searcher = (idle_searching(prev) == 1u);
        }

        if (was_last_searcher) {
            if (atomic_load_explicit(&rt->inject_len, memory_order_seq_cst) > 0 ||
                rt_any_local_work(rt) ||
                baguio_timer_fire_due(rt_handle, worker_id) > 0) {
                continue;
            }
        }

        /* 8. Park under park_mu with Dekker re-check + monotonic timer deadline. */
        bg_mutex_lock(&rt->park_mu);
        if (w->notified) {
            w->notified = false;
            bg_mutex_unlock(&rt->park_mu);
            continue;
        }
        if (atomic_load_explicit(&rt->shutdown_now, memory_order_acquire) ||
            rt_watch_done(rt, watch_task_id, stop_when_idle) ||
            (atomic_load_explicit(&rt->shutdown_graceful, memory_order_acquire) &&
             atomic_load_explicit(&rt->tasks_in_flight, memory_order_acquire) == 0)) {
            bg_mutex_unlock(&rt->park_mu);
            out->task_id = 0;
            return false;
        }

        w->parked = true;
        rt->parked_stack[rt->parked_top++] = worker_id;
        atomic_fetch_add_explicit(&rt->parked_count, 1, memory_order_seq_cst);
        atomic_fetch_sub_explicit(&rt->idle_state, 1ULL << 32, memory_order_acq_rel);

        int64_t cur_now = bg_timer_wheel_now_ns(rt->timers);
        int64_t next_dl = bg_timer_wheel_next_deadline_ns(rt->timers);
        bool has_work = (w->lifo_slot != 0) ||
                        (atomic_load_explicit(&rt->inject_len, memory_order_seq_cst) > 0) ||
                        rt_any_local_work(rt) ||
                        (next_dl > 0 && next_dl <= cur_now) ||
                        rt_watch_done(rt, watch_task_id, stop_when_idle);

        if (!has_work) {
            bool is_paused = bg_timer_wheel_is_paused(rt->timers);
            struct bg_io_driver *drv = atomic_load_explicit(&rt->io_driver, memory_order_acquire);
            if (is_paused &&
                bg_timer_wheel_auto_advance(rt->timers) &&
                next_dl > cur_now &&
                rt->parked_top == rt->num_workers) {
                /* Deterministic Tokio-style auto-advance: all workers are parked
                 * with no runnable work, so jump mock clock directly to next_dl. */
                bg_timer_wheel_try_auto_advance(rt->timers, next_dl);
            } else if (!is_paused && drv && rt->io_driver_worker < 0 &&
                       bg_io_driver_try_acquire_lease(drv)) {
                /* Lock-step Tokio driver-lease parking: this idle worker drives
                 * epoll_wait / kevent directly with zero extra I/O thread overhead. */
                rt->io_driver_worker = worker_id;
                atomic_fetch_add_explicit(&rt->park_count, 1, memory_order_relaxed);
                atomic_fetch_add_explicit(&w->parks, 1, memory_order_relaxed);
                int64_t timeout_ms = -1;
                if (next_dl > 0) {
                    int64_t wait_ns = next_dl - cur_now;
                    if (wait_ns <= 0) {
                        timeout_ms = 0;
                    } else {
                        timeout_ms = (wait_ns + 999999LL) / 1000000LL;
                        if (timeout_ms < 1) timeout_ms = 1;
                    }
                }
                bg_mutex_unlock(&rt->park_mu);
                int64_t io_events = bg_io_driver_turn(drv, timeout_ms, worker_id);
                bg_mutex_lock(&rt->park_mu);
                rt->io_driver_worker = -1;
                bg_io_driver_release_lease(drv);
                /* If we woke work and another worker is still parked on condvar,
                 * hand off the I/O driver lease to one parked worker immediately. */
                if ((io_events > 0 || w->notified) && rt->parked_top > 1) {
                    for (int64_t k = rt->parked_top - 1; k >= 0; k--) {
                        int64_t other = rt->parked_stack[k];
                        if (other != worker_id) {
                            rt->parked_stack[k] = rt->parked_stack[--rt->parked_top];
                            atomic_fetch_sub_explicit(&rt->parked_count, 1, memory_order_seq_cst);
                            rt->workers[other].parked   = false;
                            rt->workers[other].notified = true;
                            atomic_fetch_add_explicit(&rt->unpark_count, 1, memory_order_relaxed);
                            bg_cond_signal(&rt->workers[other].park_cv);
                            break;
                        }
                    }
                }
            } else {
                atomic_fetch_add_explicit(&rt->park_count, 1, memory_order_relaxed);
                atomic_fetch_add_explicit(&w->parks, 1, memory_order_relaxed);
                if (!is_paused && next_dl > 0) {
                    int64_t wait_ns = next_dl - cur_now;
                    if (wait_ns > 0) {
                        bg_cond_timedwait_ns(&w->park_cv, &rt->park_mu, baguio_clock_ns() + wait_ns);
                    }
                } else {
                    bg_cond_wait(&w->park_cv, &rt->park_mu);
                }
            }
        }

        if (w->parked) {
            w->parked = false;
            for (int64_t i = rt->parked_top - 1; i >= 0; i--) {
                if (rt->parked_stack[i] == worker_id) {
                    rt->parked_stack[i] = rt->parked_stack[--rt->parked_top];
                    atomic_fetch_sub_explicit(&rt->parked_count, 1, memory_order_seq_cst);
                    break;
                }
            }
        }
        w->notified = false;
        atomic_fetch_add_explicit(&rt->idle_state, 1ULL << 32, memory_order_acq_rel);
        bg_mutex_unlock(&rt->park_mu);
    }
}

bool baguio_worker_next(uint64_t rt_handle, int64_t worker_id, baguio_popped_t *out) {
    return rt_worker_next_impl(rt_handle, worker_id, 0, false, out);
}

bool baguio_worker_next_until(uint64_t rt_handle, int64_t worker_id,
                              uint64_t watch_task_id, baguio_popped_t *out) {
    return rt_worker_next_impl(rt_handle, worker_id, watch_task_id, (watch_task_id == 0), out);
}

bool baguio_task_read_payload(uint64_t rt_handle, uint64_t task_id, gs_rref out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    if (t->payload.len > 0) {
        gs_bld_append(out, bg_buf_ptr(&t->payload), t->payload.len);
    }
    return true;
}

static void rt_notify_task_finished(bg_runtime_t *rt, int64_t worker_id, bg_task_t *t,
                                    uint32_t expected_gen, bool cancelled, bool drop_sched_ref) {
    if (cancelled) {
        atomic_fetch_add_explicit(&rt->tasks_cancelled, 1, memory_order_relaxed);
    } else {
        atomic_fetch_add_explicit(&rt->tasks_completed, 1, memory_order_relaxed);
    }

    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);
    struct bg_join_set *js = NULL;
    struct bg_tracker  *tr = NULL;
    uint64_t tid = 0;

    bg_mutex_lock(&t->join_mu);
    tid         = t->task_id;
    js          = t->join_set;
    tr          = t->tracker;
    t->join_set = NULL;
    t->tracker  = NULL;
    bg_mutex_unlock(&t->join_mu);

    /* Notify JoinSet and TaskTracker BEFORE publishing TASK_STATE_HOOKS_DONE and
     * waking JoinHandle waiters so join_raw()/join() strictly happens-after
     * tracker_len() / JoinSet updates. */
    if (js) {
        bg_join_set_notify_done(js, tid, worker_id);
    }
    if (tr) {
        bg_tracker_notify_done(tr, worker_id);
    }

    bg_mutex_lock(&t->join_mu);
    to_wake = t->join_wakers;
    bg_waker_list_init(&t->join_wakers);
    atomic_fetch_or_explicit(&t->state, TASK_STATE_HOOKS_DONE, memory_order_release);
    bg_cond_broadcast(&t->join_cv);
    bg_mutex_unlock(&t->join_mu);

    int64_t reason = cancelled ? BAGUIO_WAKE_CANCELLED : BAGUIO_WAKE_READY;
    bg_wake_list((uint64_t)(uintptr_t)rt, worker_id, &to_wake, reason);

    if (drop_sched_ref) {
        rt_task_drop_ref(rt, t, expected_gen, TASK_REF_SCHEDULER, worker_id);
    }

    int64_t rem = atomic_fetch_sub_explicit(&rt->tasks_in_flight, 1, memory_order_seq_cst) - 1;
    if (rt->current_thread) {
        rt_unpark_one(rt, true);
    }
    if (rem <= 0) {
        bg_mutex_lock(&rt->idle_wait_mu);
        bg_cond_broadcast(&rt->idle_wait_cv);
        bg_mutex_unlock(&rt->idle_wait_mu);
        if (atomic_load_explicit(&rt->shutdown_graceful, memory_order_acquire)) {
            rt_unpark_all(rt);
            if (rt->blocking) {
                bg_blocking_pool_wake_all(rt->blocking);
            }
        }
    }
}

static void rt_complete_task(uint64_t rt_handle, int64_t worker_id, uint64_t task_id,
                             bool is_bytes, int64_t raw_val, const uint8_t *bytes_data, int64_t bytes_len) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    rt_worker_record_poll_end(rt, worker_id);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    uint32_t expected_gen = tid_gen(task_id);

    /* Store result under join_mu if not yet terminal. */
    bg_mutex_lock(&t->join_mu);
    if (gr_gen(atomic_load_explicit(&t->gen_refs, memory_order_acquire)) == expected_gen) {
        uint32_t cur_st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (!(cur_st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED))) {
            t->raw_result = raw_val;
            if (is_bytes) {
                bg_buf_set(&t->result, bytes_data, bytes_len);
            }
        }
    }
    bg_mutex_unlock(&t->join_mu);

    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    bool was_running = false;
    bool won_complete = false;
    for (;;) {
        if (gr_gen(atomic_load_explicit(&t->gen_refs, memory_order_acquire)) != expected_gen) {
            return;
        }
        was_running = (st & TASK_STATE_RUNNING) != 0;
        uint32_t next = st & ~TASK_STATE_RUNNING;
        if (!(st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED))) {
            next |= TASK_STATE_COMPLETE;
            won_complete = true;
        } else {
            won_complete = false;
        }
        if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    if (won_complete) {
        rt_notify_task_finished(rt, worker_id, t, expected_gen, false, true);
    } else if (was_running) {
        /* Task was cancelled concurrently while RUNNING: cancel deferred
         * TASK_REF_SCHEDULER drop to us. */
        rt_task_drop_ref(rt, t, expected_gen, TASK_REF_SCHEDULER, worker_id);
    }
}

void baguio_task_complete_bytes(uint64_t rt_handle, int64_t worker_id, uint64_t task_id, baguio_bytes_t result) {
    rt_complete_task(rt_handle, worker_id, task_id, true, 0, result.data, result.len);
}

void baguio_task_complete_raw(uint64_t rt_handle, int64_t worker_id, uint64_t task_id, int64_t result) {
    rt_complete_task(rt_handle, worker_id, task_id, false, result, NULL, 0);
}

void bg_rt_complete_task_both(uint64_t rt_handle, int64_t worker_id, uint64_t task_id,
                              int64_t raw_val, const uint8_t *bytes_data, int64_t bytes_len) {
    rt_complete_task(rt_handle, worker_id, task_id, (bytes_data != NULL && bytes_len > 0),
                     raw_val, bytes_data, bytes_len);
}

void baguio_task_finish_if_running(uint64_t rt_handle, int64_t worker_id, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || worker_id < 0 || worker_id >= rt->num_workers) return;
    if (!rt->workers[worker_id].current_task_settled) {
        baguio_task_complete_raw(rt_handle, worker_id, task_id, 0);
    }
}

static void rt_suspend_common(bg_runtime_t *rt, int64_t worker_id, bg_task_t *t,
                              uint32_t expected_gen, bool reschedule_now) {
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    for (;;) {
        if (gr_gen(atomic_load_explicit(&t->gen_refs, memory_order_acquire)) != expected_gen) {
            return;
        }
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
            bool was_running = (st & TASK_STATE_RUNNING) != 0;
            uint32_t next = st & ~TASK_STATE_RUNNING;
            if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                      memory_order_acq_rel, memory_order_acquire)) {
                if (was_running) {
                    rt_task_drop_ref(rt, t, expected_gen, TASK_REF_SCHEDULER, worker_id);
                }
                return;
            }
            continue;
        }
        uint32_t next = st & ~TASK_STATE_RUNNING;
        if (reschedule_now) {
            next |= TASK_STATE_NOTIFIED;
        }
        if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            if (reschedule_now) {
                rt_schedule_task(rt, worker_id, t->task_id, false);
            } else if (st & TASK_STATE_NOTIFIED) {
                rt_schedule_task(rt, worker_id, t->task_id, true);
            }
            return;
        }
    }
}

void baguio_task_suspend_bytes(uint64_t rt_handle, int64_t worker_id, uint64_t task_id,
                               baguio_bytes_t state, bool reschedule_now) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    rt_worker_record_poll_end(rt, worker_id);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    bg_buf_set(&t->payload, state.data, state.len);
    rt_suspend_common(rt, worker_id, t, tid_gen(task_id), reschedule_now);
}

void baguio_task_suspend_raw(uint64_t rt_handle, int64_t worker_id, uint64_t task_id,
                             int64_t arg0, int64_t arg1, bool reschedule_now) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    rt_worker_record_poll_end(rt, worker_id);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    t->arg0 = arg0;
    t->arg1 = arg1;
    rt_suspend_common(rt, worker_id, t, tid_gen(task_id), reschedule_now);
}

bool baguio_task_wake(uint64_t rt_handle, int64_t from_worker, uint64_t task_id, int64_t reason) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(task_id);

    atomic_store_explicit(&t->wake_reason, reason, memory_order_release);

    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || !(gr_refs(gr) & TASK_REF_SCHEDULER)) {
            return false;
        }
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
            return false;
        }
        if (st & TASK_STATE_NOTIFIED) {
            return true;
        }
        uint32_t next = st | TASK_STATE_NOTIFIED;
        if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            if (!(st & TASK_STATE_RUNNING)) {
                rt_schedule_task(rt, from_worker, task_id, true);
            }
            return true;
        }
    }
}

bool baguio_task_cancel(uint64_t rt_handle, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(task_id);

    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    bool was_running = false;
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
            return false;
        }
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
            return false;
        }
        was_running = (st & TASK_STATE_RUNNING) != 0;
        uint32_t next = st | TASK_STATE_CANCELLED;
        if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    /* If task is currently RUNNING, leave TASK_REF_SCHEDULER for the owning worker
     * to drop when it exits the poll turn; otherwise drop it immediately. */
    rt_notify_task_finished(rt, -1, t, expected_gen, true, !was_running);
    return true;
}

/* ==========================================================================
 * JoinHandle Operations
 * ========================================================================== */

int64_t baguio_join_status(uint64_t rt_handle, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return BAGUIO_JOIN_CANCELLED;
    uint32_t expected_gen = tid_gen(task_id);
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) return BAGUIO_JOIN_CANCELLED;
    if (st & TASK_STATE_COMPLETE)  return BAGUIO_JOIN_COMPLETED;
    if (st & TASK_STATE_CANCELLED) return BAGUIO_JOIN_CANCELLED;
    return BAGUIO_JOIN_PENDING;
}

int64_t baguio_join_wait_raw(uint64_t rt_handle, uint64_t task_id, int64_t *status_out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) {
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
        return 0;
    }
    uint32_t expected_gen = tid_gen(task_id);
    bg_mutex_lock(&t->join_mu);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
            bg_mutex_unlock(&t->join_mu);
            if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
            return 0;
        }
        uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (st & TASK_STATE_HOOKS_DONE) {
            if (st & TASK_STATE_COMPLETE) {
                int64_t v = t->raw_result;
                bg_mutex_unlock(&t->join_mu);
                if (status_out) *status_out = BAGUIO_JOIN_COMPLETED;
                return v;
            }
            bg_mutex_unlock(&t->join_mu);
            if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
            return 0;
        }
        bg_cond_wait(&t->join_cv, &t->join_mu);
    }
}

int64_t baguio_join_wait_bytes(uint64_t rt_handle, uint64_t task_id, gs_rref out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return BAGUIO_JOIN_CANCELLED;
    uint32_t expected_gen = tid_gen(task_id);

    bg_mutex_lock(&t->join_mu);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
            bg_mutex_unlock(&t->join_mu);
            return BAGUIO_JOIN_CANCELLED;
        }
        uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (st & TASK_STATE_HOOKS_DONE) {
            if (st & TASK_STATE_COMPLETE) {
                if (t->result.len > 0) {
                    gs_bld_append(out, bg_buf_ptr(&t->result), t->result.len);
                }
                bg_mutex_unlock(&t->join_mu);
                return BAGUIO_JOIN_COMPLETED;
            }
            bg_mutex_unlock(&t->join_mu);
            return BAGUIO_JOIN_CANCELLED;
        }
        bg_cond_wait(&t->join_cv, &t->join_mu);
    }
}

bool baguio_join_try_bytes(uint64_t rt_handle, uint64_t task_id, gs_rref out, int64_t *status_out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) {
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
        return true;
    }
    uint32_t expected_gen = tid_gen(task_id);
    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
        bg_mutex_unlock(&t->join_mu);
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
        return true;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (!(st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED))) {
        bg_mutex_unlock(&t->join_mu);
        if (status_out) *status_out = BAGUIO_JOIN_PENDING;
        return false;
    }
    if (st & TASK_STATE_COMPLETE) {
        if (t->result.len > 0) {
            gs_bld_append(out, bg_buf_ptr(&t->result), t->result.len);
        }
        if (status_out) *status_out = BAGUIO_JOIN_COMPLETED;
    } else {
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
    }
    bg_mutex_unlock(&t->join_mu);
    return true;
}

bool baguio_join_try_raw(uint64_t rt_handle, uint64_t task_id, int64_t *val_out, int64_t *status_out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) {
        if (val_out) *val_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
        return true;
    }
    uint32_t expected_gen = tid_gen(task_id);
    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
        bg_mutex_unlock(&t->join_mu);
        if (val_out) *val_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
        return true;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (!(st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED))) {
        bg_mutex_unlock(&t->join_mu);
        if (val_out) *val_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_PENDING;
        return false;
    }
    if (st & TASK_STATE_COMPLETE) {
        if (val_out) *val_out = t->raw_result;
        if (status_out) *status_out = BAGUIO_JOIN_COMPLETED;
    } else {
        if (val_out) *val_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_CANCELLED;
    }
    bg_mutex_unlock(&t->join_mu);
    return true;
}

bool baguio_join_register_waker(uint64_t rt_handle, uint64_t target_task_id, uint64_t waiter_task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, target_task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(target_task_id);

    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
        bg_mutex_unlock(&t->join_mu);
        return false;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (st & TASK_STATE_HOOKS_DONE) {
        bg_mutex_unlock(&t->join_mu);
        return false;
    }
    bg_waker_list_push_task(&t->join_wakers, waiter_task_id, 0);
    bg_task_set_wait(rt_handle, waiter_task_id, BAGUIO_WAIT_JOIN, target_task_id);
    bg_mutex_unlock(&t->join_mu);
    return true;
}

int64_t baguio_join_register_coro_waker(uint64_t rt_handle, uint64_t target_task_id,
                                        uint64_t c_handle, int64_t worker_id, int64_t slot_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, target_task_id);
    if (!t) return BAGUIO_CORO_WAIT_CANCELLED;
    uint32_t expected_gen = tid_gen(target_task_id);

    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
        bg_mutex_unlock(&t->join_mu);
        return BAGUIO_CORO_WAIT_CANCELLED;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (st & TASK_STATE_HOOKS_DONE) {
        bg_mutex_unlock(&t->join_mu);
        return (st & TASK_STATE_COMPLETE) ? BAGUIO_CORO_WAIT_READY : BAGUIO_CORO_WAIT_CANCELLED;
    }
    bg_waker_list_push_coro(&t->join_wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&t->join_mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t bg_join_register_select(uint64_t rt_handle, uint64_t target_task_id,
                                struct bg_select_set *sel, int64_t branch) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, target_task_id);
    if (!t) {
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CANCELLED) ? 1 : -1;
    }
    uint32_t expected_gen = tid_gen(target_task_id);

    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
        bg_mutex_unlock(&t->join_mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CANCELLED) ? 1 : -1;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (st & TASK_STATE_HOOKS_DONE) {
        int64_t r = (st & TASK_STATE_COMPLETE) ? BAGUIO_WAKE_READY : BAGUIO_WAKE_CANCELLED;
        bg_mutex_unlock(&t->join_mu);
        return bg_select_try_claim(sel, branch, r) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&t->join_wakers, sel, branch, 0);
    bg_mutex_unlock(&t->join_mu);
    return 0;
}

void baguio_task_release(uint64_t rt_handle, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    rt_task_drop_ref(rt, t, tid_gen(task_id), TASK_REF_JOIN_HANDLE, -1);
}

/* ==========================================================================
 * Blocking Pool Slab Hooks & block_in_place Worker Offload
 * ========================================================================== */

uint64_t bg_rt_alloc_blocking_task(bg_runtime_t *rt, int64_t from_worker,
                                   uint64_t tag, int64_t arg0, int64_t arg1,
                                   const uint8_t *bytes_data, int64_t bytes_len,
                                   bool detached) {
    if (!rt) return 0;
    bg_task_t *t = rt_alloc_task(rt, from_worker, detached);
    t->tag  = tag;
    t->arg0 = arg0;
    t->arg1 = arg1;
    if (bytes_data && bytes_len > 0) {
        bg_buf_set(&t->payload, bytes_data, bytes_len);
    }
    uint64_t tid = t->task_id;
    atomic_fetch_add_explicit(&rt->tasks_spawned, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&rt->tasks_in_flight, 1, memory_order_seq_cst);
    return tid;
}

bool bg_rt_begin_blocking_task(bg_runtime_t *rt, uint64_t task_id, baguio_popped_t *out) {
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(task_id);

    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || !(gr_refs(gr) & TASK_REF_SCHEDULER)) {
            return false;
        }
        if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
            return false;
        }
        uint32_t next = (st & ~TASK_STATE_NOTIFIED) | TASK_STATE_RUNNING;
        if (atomic_compare_exchange_weak_explicit(&t->state, &st, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    if (out) {
        out->task_id     = t->task_id;
        out->tag         = t->tag;
        out->arg0        = t->arg0;
        out->arg1        = t->arg1;
        out->budget      = rt->coop_budget;
        out->wake_reason = atomic_exchange_explicit(&t->wake_reason, BAGUIO_WAKE_READY, memory_order_acq_rel);
    }
    return true;
}

void bg_rt_finish_blocking_if_running(uint64_t rt_handle, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return;
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if ((st & TASK_STATE_RUNNING) && !(st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED))) {
        baguio_task_complete_raw(rt_handle, -1, task_id, 0);
    }
}

int64_t baguio_block_in_place_enter(uint64_t rt_handle, int64_t worker_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || worker_id < 0 || worker_id >= rt->num_workers) return 0;

    bg_worker_t *w = &rt->workers[worker_id];
    rt_transition_from_searching(rt, w, true);

    uint64_t drained[LOCAL_QUEUE_CAP + 1u];
    uint32_t count = 0;

    if (w->lifo_slot != 0) {
        drained[count++] = w->lifo_slot;
        w->lifo_slot  = 0;
        w->lifo_polls = 0;
    }

    for (;;) {
        uint64_t tid = local_queue_pop(&w->local);
        if (tid == 0) break;
        drained[count++] = tid;
        if (count >= LOCAL_QUEUE_CAP + 1u) break;
    }

    if (count > 0) {
        rt_inject_push_batch(rt, drained, count);
        int64_t extra = (int64_t)count - 1;
        if (extra > rt->num_workers - 1) extra = rt->num_workers - 1;
        for (int64_t i = 0; i < extra; i++) {
            rt_unpark_one(rt, true);
        }
    } else if (atomic_load_explicit(&rt->inject_len, memory_order_acquire) > 0) {
        rt_unpark_one(rt, true);
    }

    return (int64_t)count;
}

void baguio_block_in_place_exit(uint64_t rt_handle, int64_t worker_id) {
    (void)rt_handle;
    (void)worker_id;
}
