/* baguio_timer.c — O(1) 6-level hierarchical hashed timing wheel & deterministic
 * mock clock (Tokio `tokio::time` architecture).
 *
 * Design:
 *   - 6 levels x 64 slots = 384 slots total:
 *       Level 0: 1 ms / slot          (span: 64 ms)
 *       Level 1: 64 ms / slot         (span: 4.096 s)
 *       Level 2: 4,096 ms / slot      (span: 262.144 s ~ 4.37 min)
 *       Level 3: 262,144 ms / slot    (span: 16,777 s ~ 4.66 hours)
 *       Level 4: 16,777,216 ms / slot (span: ~12.43 days)
 *       Level 5: 1,073,741,824 ms     (span: ~2.18 years)
 *   - Per-level uint64_t occupancy bitmask with hardware ctz/clz for O(1)
 *     level selection and earliest-slot lookup.
 *   - Intrusive doubly-linked slot lists backed by a segmented timer node slab
 *     (4096 nodes/chunk) with generation-checked timer_id ((gen << 32) | idx)
 *     and O(1) intrusive freelist (zero malloc on hot paths).
 *   - Exact nanosecond deadlines preserved at Level 0 (sub-ms precision).
 *   - Deterministic paused/mock clock (`start_paused`, `pause`, `resume`,
 *     `advance_ns`, and automatic idle advance) with monotonic resume offset.
 */

#include "baguio_internal.h"
#include <limits.h>

#define BG_TW_LEVELS          6u
#define BG_TW_SLOTS           64u
#define BG_TW_BITS            6u
#define BG_TW_MAX_MS          ((1ULL << 36) - 1ULL)

#define BG_TIMER_CHUNK_BITS   12u
#define BG_TIMER_CHUNK_SIZE   (1u << BG_TIMER_CHUNK_BITS) /* 4096 */
#define BG_TIMER_CHUNK_MASK   (BG_TIMER_CHUNK_SIZE - 1u)
#define BG_TIMER_MAX_CHUNKS   1024u                       /* up to 4,194,304 timers */
#define BG_TIMER_NIL          0xFFFFFFFFu

#define BG_TIMER_FREE         0u
#define BG_TIMER_WHEEL        1u
#define BG_TIMER_IMMEDIATE    2u

#define BG_NS_PER_MS          1000000LL

static inline int bg_clz64(uint64_t x) {
#if defined(_MSC_VER)
    unsigned long idx = 0;
    _BitScanReverse64(&idx, x);
    return 63 - (int)idx;
#else
    return __builtin_clzll(x);
#endif
}

static inline int bg_ctz64(uint64_t x) {
#if defined(_MSC_VER)
    unsigned long idx = 0;
    _BitScanForward64(&idx, x);
    return (int)idx;
#else
    return __builtin_ctzll(x);
#endif
}

static inline uint64_t bg_rotr64(uint64_t x, uint32_t r) {
    r &= 63u;
    if (r == 0u) return x;
    return (x >> r) | (x << (64u - r));
}

typedef struct {
    int64_t               deadline_ns;
    uint64_t              when_ms;
    uint64_t              task_id;
    struct bg_select_set *select_set;
    int64_t               select_branch;
    uint32_t              gen;
    uint32_t              prev;
    uint32_t              next;
    uint8_t               state;
    uint8_t               level;
    uint8_t               slot;
} bg_timer_node_t;

typedef struct {
    uint32_t head;
    uint32_t tail;
    uint32_t count;
} bg_timer_slot_t;

typedef struct {
    uint64_t        occupied;
    bg_timer_slot_t slots[BG_TW_SLOTS];
} bg_timer_level_t;

struct bg_timer_wheel {
    bg_runtime_t     *rt;
    bg_mutex_t        mu;

    /* Clock state */
    int64_t           base_ns;
    int64_t           offset_ns;     /* preserves monotonicity after resume() */
    int64_t           mock_now_ns;
    _Atomic bool      paused;
    _Atomic bool      auto_advance;

    /* Wheel cursor (ms since base_ns) */
    uint64_t          elapsed_ms;
    int64_t           active_count;
    int64_t           earliest_hint_ns;

    /* 6-level hierarchical wheel */
    bg_timer_level_t  levels[BG_TW_LEVELS];

    /* Already-due timers (deadline_ns <= now_ns at insertion time) */
    bg_timer_slot_t   immediate;

    /* Segmented timer node slab + O(1) intrusive freelist */
    bg_timer_node_t  *chunks[BG_TIMER_MAX_CHUNKS];
    uint32_t          num_chunks;
    uint32_t          next_idx;
    uint32_t          free_head;
};

static inline bg_timer_node_t *tw_node(struct bg_timer_wheel *tw, uint32_t idx) {
    return &tw->chunks[idx >> BG_TIMER_CHUNK_BITS][idx & BG_TIMER_CHUNK_MASK];
}

static inline uint64_t tw_pack_id(uint32_t gen, uint32_t idx) {
    return ((uint64_t)gen << 32) | (uint64_t)idx;
}

static inline uint32_t tw_id_gen(uint64_t id) {
    return (uint32_t)(id >> 32);
}

static inline uint32_t tw_id_idx(uint64_t id) {
    return (uint32_t)(id & 0xFFFFFFFFu);
}

static inline int64_t tw_now_ns_locked(struct bg_timer_wheel *tw) {
    if (atomic_load_explicit(&tw->paused, memory_order_relaxed)) {
        return tw->mock_now_ns;
    }
    return baguio_clock_ns() + tw->offset_ns;
}

static inline uint64_t tw_ns_to_ms(struct bg_timer_wheel *tw, int64_t ns) {
    if (ns <= tw->base_ns) return 0ULL;
    return (uint64_t)((ns - tw->base_ns) / BG_NS_PER_MS);
}

static inline uint8_t tw_level_for(uint64_t elapsed_ms, uint64_t when_ms) {
    uint64_t masked = elapsed_ms ^ when_ms;
    if (masked == 0ULL) return 0u;
    int msb = 63 - bg_clz64(masked);
    uint8_t lvl = (uint8_t)(msb / (int)BG_TW_BITS);
    if (lvl >= BG_TW_LEVELS) lvl = (uint8_t)(BG_TW_LEVELS - 1u);
    return lvl;
}

static inline void tw_slot_push_back(struct bg_timer_wheel *tw, bg_timer_slot_t *s, uint32_t idx) {
    bg_timer_node_t *n = tw_node(tw, idx);
    n->prev = s->tail;
    n->next = BG_TIMER_NIL;
    if (s->tail != BG_TIMER_NIL) {
        tw_node(tw, s->tail)->next = idx;
    } else {
        s->head = idx;
    }
    s->tail = idx;
    s->count++;
}

static inline void tw_slot_unlink(struct bg_timer_wheel *tw, bg_timer_slot_t *s, uint32_t idx) {
    bg_timer_node_t *n = tw_node(tw, idx);
    if (n->prev != BG_TIMER_NIL) {
        tw_node(tw, n->prev)->next = n->next;
    } else {
        s->head = n->next;
    }
    if (n->next != BG_TIMER_NIL) {
        tw_node(tw, n->next)->prev = n->prev;
    } else {
        s->tail = n->prev;
    }
    n->prev = BG_TIMER_NIL;
    n->next = BG_TIMER_NIL;
    if (s->count > 0) s->count--;
}

static uint32_t tw_alloc_node_locked(struct bg_timer_wheel *tw) {
    if (tw->free_head != BG_TIMER_NIL) {
        uint32_t idx = tw->free_head;
        bg_timer_node_t *n = tw_node(tw, idx);
        tw->free_head = n->next;
        n->prev = BG_TIMER_NIL;
        n->next = BG_TIMER_NIL;
        return idx;
    }

    uint32_t cap = tw->num_chunks * BG_TIMER_CHUNK_SIZE;
    if (tw->next_idx >= cap) {
        if (tw->num_chunks >= BG_TIMER_MAX_CHUNKS) abort();
        bg_timer_node_t *chunk = (bg_timer_node_t *)calloc(BG_TIMER_CHUNK_SIZE, sizeof(bg_timer_node_t));
        if (!chunk) abort();
        for (uint32_t i = 0; i < BG_TIMER_CHUNK_SIZE; i++) {
            chunk[i].gen   = 1u;
            chunk[i].prev  = BG_TIMER_NIL;
            chunk[i].next  = BG_TIMER_NIL;
            chunk[i].state = BG_TIMER_FREE;
        }
        tw->chunks[tw->num_chunks++] = chunk;
    }

    uint32_t idx = tw->next_idx++;
    bg_timer_node_t *n = tw_node(tw, idx);
    n->prev = BG_TIMER_NIL;
    n->next = BG_TIMER_NIL;
    return idx;
}

static inline void tw_free_node_locked(struct bg_timer_wheel *tw, uint32_t idx) {
    bg_timer_node_t *n = tw_node(tw, idx);
    n->gen++;
    if (n->gen == 0u) n->gen = 1u;
    n->state = BG_TIMER_FREE;
    n->task_id = 0;
    n->select_set = NULL;
    n->select_branch = -1;
    n->prev = BG_TIMER_NIL;
    n->next = tw->free_head;
    tw->free_head = idx;
}

static inline void tw_link_into_wheel_locked(struct bg_timer_wheel *tw, uint32_t idx) {
    bg_timer_node_t *n = tw_node(tw, idx);
    uint64_t when_ms = n->when_ms;
    if (when_ms < tw->elapsed_ms) {
        when_ms = tw->elapsed_ms;
        n->when_ms = when_ms;
    } else if (when_ms - tw->elapsed_ms > BG_TW_MAX_MS) {
        when_ms = tw->elapsed_ms + BG_TW_MAX_MS;
        n->when_ms = when_ms;
    }

    uint8_t lvl  = tw_level_for(tw->elapsed_ms, when_ms);
    uint8_t slot = (uint8_t)((when_ms >> (lvl * BG_TW_BITS)) & (BG_TW_SLOTS - 1u));

    n->state = BG_TIMER_WHEEL;
    n->level = lvl;
    n->slot  = slot;

    bg_timer_level_t *lv = &tw->levels[lvl];
    tw_slot_push_back(tw, &lv->slots[slot], idx);
    lv->occupied |= (1ULL << slot);
}

/* Locate earliest occupied slot across all 6 levels in O(1) via ctz64. */
static bool tw_find_earliest_slot_locked(struct bg_timer_wheel *tw,
                                         uint8_t *lvl_out,
                                         uint8_t *slot_out,
                                         uint64_t *slot_start_ms_out) {
    for (uint8_t l = 0; l < BG_TW_LEVELS; l++) {
        uint64_t occ = tw->levels[l].occupied;
        if (occ == 0ULL) continue;

        uint32_t shift    = (uint32_t)l * BG_TW_BITS;
        uint32_t cur_slot = (uint32_t)((tw->elapsed_ms >> shift) & (BG_TW_SLOTS - 1u));
        uint64_t rot      = bg_rotr64(occ, cur_slot);
        uint32_t offset   = (uint32_t)bg_ctz64(rot);
        uint32_t slot     = (cur_slot + offset) & (BG_TW_SLOTS - 1u);

        uint64_t mask       = (shift == 0u) ? 0ULL : ((1ULL << shift) - 1ULL);
        uint64_t slot_start = (tw->elapsed_ms & ~mask) + ((uint64_t)offset << shift);

        *lvl_out           = l;
        *slot_out          = (uint8_t)slot;
        *slot_start_ms_out = slot_start;
        return true;
    }
    return false;
}

/* ==========================================================================
 * Internal Wheel Lifecycle & Scheduler Hooks
 * ========================================================================== */

struct bg_timer_wheel *bg_timer_wheel_create(bg_runtime_t *rt, bool start_paused) {
    struct bg_timer_wheel *tw = (struct bg_timer_wheel *)calloc(1, sizeof(struct bg_timer_wheel));
    if (!tw) abort();

    tw->rt = rt;
    bg_mutex_init(&tw->mu);

    int64_t start_ns = baguio_clock_ns();
    tw->base_ns          = start_ns;
    tw->offset_ns        = 0;
    tw->mock_now_ns      = start_ns;
    atomic_init(&tw->paused, start_paused);
    atomic_init(&tw->auto_advance, true);

    tw->elapsed_ms       = 0ULL;
    tw->active_count     = 0;
    tw->earliest_hint_ns = 0;

    for (uint32_t l = 0; l < BG_TW_LEVELS; l++) {
        tw->levels[l].occupied = 0ULL;
        for (uint32_t s = 0; s < BG_TW_SLOTS; s++) {
            tw->levels[l].slots[s].head  = BG_TIMER_NIL;
            tw->levels[l].slots[s].tail  = BG_TIMER_NIL;
            tw->levels[l].slots[s].count = 0u;
        }
    }

    tw->immediate.head  = BG_TIMER_NIL;
    tw->immediate.tail  = BG_TIMER_NIL;
    tw->immediate.count = 0u;

    tw->num_chunks = 0u;
    tw->next_idx   = 0u;
    tw->free_head  = BG_TIMER_NIL;

    return tw;
}

void bg_timer_wheel_destroy(struct bg_timer_wheel *tw) {
    if (!tw) return;
    bg_mutex_lock(&tw->mu);
    for (uint32_t c = 0; c < tw->num_chunks; c++) {
        bg_timer_node_t *chunk = tw->chunks[c];
        if (chunk) {
            for (uint32_t i = 0; i < BG_TIMER_CHUNK_SIZE; i++) {
                if (chunk[i].state != BG_TIMER_FREE && chunk[i].select_set) {
                    bg_select_unref(chunk[i].select_set);
                    chunk[i].select_set = NULL;
                }
            }
            free(chunk);
            tw->chunks[c] = NULL;
        }
    }
    tw->num_chunks = 0u;
    bg_mutex_unlock(&tw->mu);
    bg_mutex_destroy(&tw->mu);
    free(tw);
}

int64_t bg_timer_wheel_now_ns(struct bg_timer_wheel *tw) {
    if (!tw) return baguio_clock_ns();
    bg_mutex_lock(&tw->mu);
    int64_t now = tw_now_ns_locked(tw);
    bg_mutex_unlock(&tw->mu);
    return now;
}

bool bg_timer_wheel_is_paused(struct bg_timer_wheel *tw) {
    if (!tw) return false;
    return atomic_load_explicit(&tw->paused, memory_order_acquire);
}

bool bg_timer_wheel_auto_advance(struct bg_timer_wheel *tw) {
    if (!tw) return false;
    return atomic_load_explicit(&tw->auto_advance, memory_order_acquire);
}

int64_t bg_timer_wheel_next_deadline_ns(struct bg_timer_wheel *tw) {
    if (!tw) return 0;

    bg_mutex_lock(&tw->mu);
    if (tw->active_count <= 0) {
        tw->earliest_hint_ns = 0;
        bg_mutex_unlock(&tw->mu);
        return 0;
    }

    int64_t cur_now = tw_now_ns_locked(tw);
    if (tw->immediate.head != BG_TIMER_NIL) {
        int64_t res = (cur_now > 0) ? cur_now : 1;
        tw->earliest_hint_ns = res;
        bg_mutex_unlock(&tw->mu);
        return res;
    }

    uint8_t lvl = 0;
    uint8_t slot = 0;
    uint64_t slot_start = 0;
    if (!tw_find_earliest_slot_locked(tw, &lvl, &slot, &slot_start)) {
        tw->earliest_hint_ns = 0;
        bg_mutex_unlock(&tw->mu);
        return 0;
    }

    int64_t res = 0;
    uint64_t now_ms = tw_ns_to_ms(tw, cur_now);

    if (lvl == 0) {
        bg_timer_slot_t *s = &tw->levels[0].slots[slot];
        if (slot_start > now_ms && s->count > 64u) {
            /* Tight 1 ms lower bound avoids scanning huge future same-ms buckets. */
            res = tw->base_ns + (int64_t)slot_start * BG_NS_PER_MS;
        } else {
            int64_t min_dl = INT64_MAX;
            uint32_t idx = s->head;
            while (idx != BG_TIMER_NIL) {
                bg_timer_node_t *n = tw_node(tw, idx);
                if (n->deadline_ns < min_dl) {
                    min_dl = n->deadline_ns;
                    if (min_dl <= cur_now) break;
                }
                idx = n->next;
            }
            res = (min_dl == INT64_MAX) ? 0 : min_dl;
        }
    } else {
        /* Upper level slot boundary: cascading never overshoots any timer inside. */
        res = tw->base_ns + (int64_t)slot_start * BG_NS_PER_MS;
    }

    if (res <= 0 && tw->active_count > 0) res = 1;
    tw->earliest_hint_ns = res;
    bg_mutex_unlock(&tw->mu);
    return res;
}

bool bg_timer_wheel_try_auto_advance(struct bg_timer_wheel *tw, int64_t target_ns) {
    if (!tw || target_ns <= 0) return false;
    bool advanced = false;
    bg_mutex_lock(&tw->mu);
    if (atomic_load_explicit(&tw->paused, memory_order_acquire) &&
        atomic_load_explicit(&tw->auto_advance, memory_order_acquire) &&
        target_ns > tw->mock_now_ns) {
        tw->mock_now_ns = target_ns;
        advanced = true;
    }
    bg_mutex_unlock(&tw->mu);
    return advanced;
}

/* ==========================================================================
 * Public C API: Mock Clock & O(1) Timing Wheel Operations
 * ========================================================================== */

int64_t baguio_rt_now_ns(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return baguio_clock_ns();
    return bg_timer_wheel_now_ns(bg_rt_get_timer_wheel(rt));
}

void baguio_time_pause(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return;

    bg_mutex_lock(&tw->mu);
    if (!atomic_load_explicit(&tw->paused, memory_order_relaxed)) {
        tw->mock_now_ns = baguio_clock_ns() + tw->offset_ns;
        atomic_store_explicit(&tw->paused, true, memory_order_release);
    }
    atomic_store_explicit(&tw->auto_advance, true, memory_order_release);
    bg_mutex_unlock(&tw->mu);
}

void baguio_time_resume(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return;

    bool woke = false;
    bg_mutex_lock(&tw->mu);
    if (atomic_load_explicit(&tw->paused, memory_order_relaxed)) {
        tw->offset_ns = tw->mock_now_ns - baguio_clock_ns();
        atomic_store_explicit(&tw->paused, false, memory_order_release);
        woke = true;
    }
    bg_mutex_unlock(&tw->mu);

    if (woke) {
        bg_rt_unpark_one(rt, true);
    }
}

void baguio_time_set_auto_advance(uint64_t rt_handle, bool enabled) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return;

    bg_mutex_lock(&tw->mu);
    atomic_store_explicit(&tw->auto_advance, enabled, memory_order_release);
    bg_mutex_unlock(&tw->mu);

    if (enabled) {
        bg_rt_unpark_one(rt, true);
    }
}

bool baguio_time_is_paused(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return false;
    return bg_timer_wheel_is_paused(bg_rt_get_timer_wheel(rt));
}

int64_t baguio_time_advance_ns(uint64_t rt_handle, int64_t delta_ns) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return baguio_clock_ns();
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return baguio_clock_ns();

    int64_t new_now = 0;
    bool did_advance = false;
    bg_mutex_lock(&tw->mu);
    if (atomic_load_explicit(&tw->paused, memory_order_relaxed)) {
        if (delta_ns > 0) {
            tw->mock_now_ns += delta_ns;
            did_advance = true;
        }
        new_now = tw->mock_now_ns;
    } else {
        new_now = baguio_clock_ns() + tw->offset_ns;
    }
    bg_mutex_unlock(&tw->mu);

    if (did_advance) {
        baguio_timer_fire_due(rt_handle, -1);
        bg_rt_unpark_one(rt, true);
    }
    return new_now;
}

static uint64_t tw_insert_impl(bg_runtime_t *rt, struct bg_timer_wheel *tw,
                               int64_t deadline_ns, bool relative, int64_t delay_ns,
                               uint64_t task_id, struct bg_select_set *sel, int64_t branch) {
    bool earlier = false;
    uint64_t timer_id = 0;

    bg_mutex_lock(&tw->mu);
    int64_t cur_now = tw_now_ns_locked(tw);
    if (tw->active_count == 0) {
        uint64_t now_ms = tw_ns_to_ms(tw, cur_now);
        if (now_ms > tw->elapsed_ms) {
            tw->elapsed_ms = now_ms;
        }
    }
    if (relative) {
        if (delay_ns < 0) delay_ns = 0;
        deadline_ns = cur_now + delay_ns;
    }

    uint32_t idx = tw_alloc_node_locked(tw);
    bg_timer_node_t *n = tw_node(tw, idx);
    n->deadline_ns   = deadline_ns;
    n->task_id       = task_id;
    n->select_set    = sel;
    n->select_branch = branch;
    timer_id         = tw_pack_id(n->gen, idx);

    if (deadline_ns <= cur_now) {
        n->when_ms = tw->elapsed_ms;
        n->state   = BG_TIMER_IMMEDIATE;
        n->level   = 0u;
        n->slot    = 0u;
        tw_slot_push_back(tw, &tw->immediate, idx);
        earlier = true;
        tw->earliest_hint_ns = (cur_now > 0) ? cur_now : 1;
    } else {
        n->when_ms = tw_ns_to_ms(tw, deadline_ns);
        tw_link_into_wheel_locked(tw, idx);
        if (tw->active_count == 0 || tw->earliest_hint_ns == 0 || deadline_ns < tw->earliest_hint_ns) {
            earlier = true;
            tw->earliest_hint_ns = deadline_ns;
        }
    }

    tw->active_count++;
    bg_mutex_unlock(&tw->mu);

    if (task_id != 0) {
        bg_task_set_wait((uint64_t)(uintptr_t)rt, task_id, BAGUIO_WAIT_TIMER, (uint64_t)deadline_ns);
    }
    if (earlier) {
        bg_rt_unpark_one(rt, true);
    }
    return timer_id;
}

uint64_t baguio_timer_at_ns(uint64_t rt_handle, int64_t deadline_ns, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return 0;
    return tw_insert_impl(rt, tw, deadline_ns, false, 0, task_id, NULL, -1);
}

uint64_t baguio_timer_after_ns(uint64_t rt_handle, int64_t delay_ns, uint64_t task_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return 0;
    return tw_insert_impl(rt, tw, 0, true, delay_ns, task_id, NULL, -1);
}

uint64_t bg_timer_at_ns_select(uint64_t rt_handle, int64_t deadline_ns,
                               struct bg_select_set *sel, int64_t branch) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || !sel) return 0;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return 0;
    bg_select_ref(sel);
    return tw_insert_impl(rt, tw, deadline_ns, false, 0, 0, sel, branch);
}

bool baguio_timer_cancel(uint64_t rt_handle, uint64_t timer_id) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt || timer_id == 0) return false;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return false;

    uint32_t gen = tw_id_gen(timer_id);
    uint32_t idx = tw_id_idx(timer_id);
    if (gen == 0u) return false;

    bool found = false;
    struct bg_select_set *sel_to_unref = NULL;
    bg_mutex_lock(&tw->mu);
    if (idx < tw->next_idx) {
        bg_timer_node_t *n = tw_node(tw, idx);
        if (n->gen == gen && n->state != BG_TIMER_FREE) {
            sel_to_unref = n->select_set;
            n->select_set = NULL;
            if (n->state == BG_TIMER_IMMEDIATE) {
                tw_slot_unlink(tw, &tw->immediate, idx);
            } else {
                bg_timer_level_t *lv = &tw->levels[n->level];
                bg_timer_slot_t  *s  = &lv->slots[n->slot];
                tw_slot_unlink(tw, s, idx);
                if (s->head == BG_TIMER_NIL) {
                    lv->occupied &= ~(1ULL << n->slot);
                }
            }
            if (tw->active_count > 0) tw->active_count--;
            if (tw->active_count == 0) tw->earliest_hint_ns = 0;
            tw_free_node_locked(tw, idx);
            found = true;
        }
    }
    bg_mutex_unlock(&tw->mu);
    if (sel_to_unref) {
        bg_select_unref(sel_to_unref);
    }
    return found;
}

int64_t baguio_timer_fire_due(uint64_t rt_handle, int64_t from_worker) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    struct bg_timer_wheel *tw = bg_rt_get_timer_wheel(rt);
    if (!tw) return 0;

    typedef struct {
        uint64_t              task_id;
        struct bg_select_set *sel;
        int64_t               branch;
    } due_item_t;
    due_item_t due[64];
    int64_t total_fired = 0;

    for (;;) {
        int64_t batch = 0;
        bg_mutex_lock(&tw->mu);

        int64_t cur_now = tw_now_ns_locked(tw);
        uint64_t now_ms = tw_ns_to_ms(tw, cur_now);

        /* 1. Drain immediate timers first. */
        while (batch < 64 && tw->immediate.head != BG_TIMER_NIL) {
            uint32_t idx = tw->immediate.head;
            bg_timer_node_t *n = tw_node(tw, idx);
            tw_slot_unlink(tw, &tw->immediate, idx);
            due[batch].task_id = n->task_id;
            due[batch].sel     = n->select_set;
            due[batch].branch  = n->select_branch;
            n->select_set      = NULL;
            batch++;
            if (tw->active_count > 0) tw->active_count--;
            tw_free_node_locked(tw, idx);
        }

        /* 2. Advance wheel cursor, cascading upper levels and firing due Level-0 timers. */
        while (batch < 64) {
            uint8_t lvl = 0;
            uint8_t slot = 0;
            uint64_t slot_start = 0;
            if (!tw_find_earliest_slot_locked(tw, &lvl, &slot, &slot_start)) {
                if (now_ms > tw->elapsed_ms) {
                    tw->elapsed_ms = now_ms;
                }
                tw->earliest_hint_ns = 0;
                break;
            }

            if (slot_start > now_ms) {
                /* Jump elapsed_ms directly to now_ms: preserves level invariant for all entries. */
                if (now_ms > tw->elapsed_ms) {
                    tw->elapsed_ms = now_ms;
                }
                break;
            }

            if (slot_start > tw->elapsed_ms) {
                tw->elapsed_ms = slot_start;
            }

            bg_timer_level_t *lv = &tw->levels[lvl];
            bg_timer_slot_t  *s  = &lv->slots[slot];

            if (lvl > 0u) {
                /* Cascade entire slot down to lower levels (O(1) amortized per timer). */
                uint32_t list_head = s->head;
                s->head  = BG_TIMER_NIL;
                s->tail  = BG_TIMER_NIL;
                s->count = 0u;
                lv->occupied &= ~(1ULL << slot);

                while (list_head != BG_TIMER_NIL) {
                    bg_timer_node_t *n = tw_node(tw, list_head);
                    uint32_t next_idx = n->next;
                    n->prev = BG_TIMER_NIL;
                    n->next = BG_TIMER_NIL;
                    tw_link_into_wheel_locked(tw, list_head);
                    list_head = next_idx;
                }
                continue;
            }

            /* Level 0 firing: */
            if (slot_start < now_ms) {
                /* Every timer in this past-ms slot is strictly <= cur_now. */
                while (batch < 64 && s->head != BG_TIMER_NIL) {
                    uint32_t idx = s->head;
                    bg_timer_node_t *n = tw_node(tw, idx);
                    tw_slot_unlink(tw, s, idx);
                    due[batch].task_id = n->task_id;
                    due[batch].sel     = n->select_set;
                    due[batch].branch  = n->select_branch;
                    n->select_set      = NULL;
                    batch++;
                    if (tw->active_count > 0) tw->active_count--;
                    tw_free_node_locked(tw, idx);
                }
                if (s->head == BG_TIMER_NIL) {
                    lv->occupied &= ~(1ULL << slot);
                }
            } else {
                /* slot_start == now_ms: check exact nanosecond deadline for sub-ms accuracy. */
                uint32_t idx = s->head;
                int64_t fired_here = 0;
                while (batch < 64 && idx != BG_TIMER_NIL) {
                    bg_timer_node_t *n = tw_node(tw, idx);
                    uint32_t next_idx = n->next;
                    if (n->deadline_ns <= cur_now) {
                        tw_slot_unlink(tw, s, idx);
                        due[batch].task_id = n->task_id;
                        due[batch].sel     = n->select_set;
                        due[batch].branch  = n->select_branch;
                        n->select_set      = NULL;
                        batch++;
                        if (tw->active_count > 0) tw->active_count--;
                        tw_free_node_locked(tw, idx);
                        fired_here++;
                    }
                    idx = next_idx;
                }
                if (s->head == BG_TIMER_NIL) {
                    lv->occupied &= ~(1ULL << slot);
                }
                if (fired_here == 0) {
                    /* All remaining timers in current ms slot are sub-ms in the future. */
                    break;
                }
            }
        }

        if (tw->active_count == 0) {
            tw->earliest_hint_ns = 0;
        }
        bg_mutex_unlock(&tw->mu);

        if (batch == 0) break;

        for (int64_t i = 0; i < batch; i++) {
            if (due[i].sel) {
                bg_select_notify_and_unref(due[i].sel, due[i].branch, from_worker, BAGUIO_WAKE_TIMEOUT);
            } else if (due[i].task_id != 0) {
                baguio_task_wake(rt_handle, from_worker, due[i].task_id, BAGUIO_WAKE_TIMEOUT);
            }
        }
        bg_rt_record_timers_fired(rt, batch);
        total_fired += batch;
    }

    return total_fired;
}

int64_t bg_timer_wheel_active_count(struct bg_timer_wheel *tw) {
    if (!tw) return 0;
    bg_mutex_lock(&tw->mu);
    int64_t c = tw->active_count;
    bg_mutex_unlock(&tw->mu);
    return c;
}

int64_t baguio_timer_active_count(uint64_t rt_handle) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    if (!rt) return 0;
    return bg_timer_wheel_active_count(bg_rt_get_timer_wheel(rt));
}
