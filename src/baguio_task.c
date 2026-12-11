/* baguio_task.c — Structured task lifecycle primitives:
 *   - CancellationToken (hierarchical parent/child tree, deadlock-free shared family lock)
 *   - JoinSet (dynamic out-of-order task completion set with auto slab release)
 *   - TaskTracker (graceful close + wait for all tracked tasks)
 */

#include "baguio_internal.h"

/* ==========================================================================
 * 1. CancellationToken (Hierarchical Parent/Child Tree)
 * ========================================================================== */

typedef struct {
    bg_mutex_t      mu;
    _Atomic int64_t refcount;
} bg_cancel_family_t;

typedef struct bg_cancel_token {
    uint64_t                rt_handle;
    bg_cancel_family_t     *family;
    bg_cond_t               cv;
    _Atomic bool            cancelled;
    struct bg_cancel_token *parent;
    struct bg_cancel_token *first_child;
    struct bg_cancel_token *next_sibling;
    struct bg_cancel_token *prev_sibling;
    bg_waker_list_t         wakers;
} bg_cancel_token_t;

static void cancel_family_unref(bg_cancel_family_t *fam) {
    if (!fam) return;
    if (atomic_fetch_sub_explicit(&fam->refcount, 1, memory_order_acq_rel) == 1) {
        bg_mutex_destroy(&fam->mu);
        free(fam);
    }
}

uint64_t baguio_cancel_token_create(uint64_t rt_handle) {
    bg_cancel_family_t *fam = (bg_cancel_family_t *)calloc(1, sizeof(bg_cancel_family_t));
    if (!fam) abort();
    bg_mutex_init(&fam->mu);
    atomic_init(&fam->refcount, 1);

    bg_cancel_token_t *tok = (bg_cancel_token_t *)calloc(1, sizeof(bg_cancel_token_t));
    if (!tok) abort();
    tok->rt_handle = rt_handle;
    tok->family    = fam;
    bg_cond_init(&tok->cv);
    atomic_init(&tok->cancelled, false);
    bg_waker_list_init(&tok->wakers);
    return (uint64_t)(uintptr_t)tok;
}

uint64_t baguio_cancel_token_child(uint64_t tok_handle) {
    bg_cancel_token_t *parent = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!parent) return 0;

    bg_cancel_family_t *fam = parent->family;
    atomic_fetch_add_explicit(&fam->refcount, 1, memory_order_relaxed);

    bg_cancel_token_t *child = (bg_cancel_token_t *)calloc(1, sizeof(bg_cancel_token_t));
    if (!child) abort();
    child->rt_handle = parent->rt_handle;
    child->family    = fam;
    bg_cond_init(&child->cv);
    bg_waker_list_init(&child->wakers);

    bg_mutex_lock(&fam->mu);
    bool parent_cancelled = atomic_load_explicit(&parent->cancelled, memory_order_acquire);
    atomic_init(&child->cancelled, parent_cancelled);
    if (!parent_cancelled) {
        child->parent       = parent;
        child->next_sibling = parent->first_child;
        child->prev_sibling = NULL;
        if (parent->first_child) {
            parent->first_child->prev_sibling = child;
        }
        parent->first_child = child;
    }
    bg_mutex_unlock(&fam->mu);

    return (uint64_t)(uintptr_t)child;
}

void baguio_cancel_token_destroy(uint64_t tok_handle) {
    bg_cancel_token_t *tok = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!tok) return;

    bg_cancel_family_t *fam = tok->family;
    bg_mutex_lock(&fam->mu);
    /* Unlink from parent's child list. */
    if (tok->parent) {
        if (tok->prev_sibling) {
            tok->prev_sibling->next_sibling = tok->next_sibling;
        } else {
            tok->parent->first_child = tok->next_sibling;
        }
        if (tok->next_sibling) {
            tok->next_sibling->prev_sibling = tok->prev_sibling;
        }
        tok->parent       = NULL;
        tok->prev_sibling = NULL;
        tok->next_sibling = NULL;
    }
    /* Detach all direct children so they remain valid standalone roots. */
    bg_cancel_token_t *ch = tok->first_child;
    while (ch) {
        bg_cancel_token_t *next = ch->next_sibling;
        ch->parent       = NULL;
        ch->prev_sibling = NULL;
        ch->next_sibling = NULL;
        ch = next;
    }
    tok->first_child = NULL;
    bg_waker_list_clear(&tok->wakers);
    bg_mutex_unlock(&fam->mu);

    bg_cond_destroy(&tok->cv);
    free(tok);
    cancel_family_unref(fam);
}

void baguio_cancel_token_cancel(uint64_t tok_handle, int64_t from_worker) {
    bg_cancel_token_t *root = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!root) return;
    if (atomic_load_explicit(&root->cancelled, memory_order_acquire)) return;

    bg_cancel_family_t *fam = root->family;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);
    uint64_t rt_handle = root->rt_handle;

    /* Iterative DFS stack to cascade cancellation to all descendants without recursion limits. */
    bg_cancel_token_t *stack_buf[64];
    bg_cancel_token_t **stack = stack_buf;
    size_t stack_cap = 64u;
    size_t stack_len = 0u;

    bg_mutex_lock(&fam->mu);
    if (!atomic_load_explicit(&root->cancelled, memory_order_acquire)) {
        stack[stack_len++] = root;
    }
    while (stack_len > 0) {
        bg_cancel_token_t *cur = stack[--stack_len];
        if (atomic_load_explicit(&cur->cancelled, memory_order_relaxed)) {
            continue;
        }
        atomic_store_explicit(&cur->cancelled, true, memory_order_release);
        /* Splice cur->wakers onto to_wake. */
        if (cur->wakers.head) {
            if (to_wake.tail) {
                to_wake.tail->next = cur->wakers.head;
            } else {
                to_wake.head = cur->wakers.head;
            }
            to_wake.tail = cur->wakers.tail;
            to_wake.len += cur->wakers.len;
            bg_waker_list_init(&cur->wakers);
        }
        bg_cond_broadcast(&cur->cv);

        for (bg_cancel_token_t *ch = cur->first_child; ch != NULL; ch = ch->next_sibling) {
            if (!atomic_load_explicit(&ch->cancelled, memory_order_relaxed)) {
                if (stack_len == stack_cap) {
                    size_t new_cap = stack_cap * 2u;
                    bg_cancel_token_t **ns = (bg_cancel_token_t **)malloc(new_cap * sizeof(bg_cancel_token_t *));
                    if (!ns) abort();
                    memcpy(ns, stack, stack_len * sizeof(bg_cancel_token_t *));
                    if (stack != stack_buf) free(stack);
                    stack = ns;
                    stack_cap = new_cap;
                }
                stack[stack_len++] = ch;
            }
        }
    }
    bg_mutex_unlock(&fam->mu);

    if (stack != stack_buf) free(stack);
    bg_wake_list(rt_handle, from_worker, &to_wake, BAGUIO_WAKE_CANCELLED);
}

bool baguio_cancel_token_is_cancelled(uint64_t tok_handle) {
    bg_cancel_token_t *tok = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!tok) return true;
    return atomic_load_explicit(&tok->cancelled, memory_order_acquire);
}

void baguio_cancel_token_wait_blocking(uint64_t tok_handle) {
    bg_cancel_token_t *tok = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!tok) return;
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) return;

    bg_cancel_family_t *fam = tok->family;
    bg_mutex_lock(&fam->mu);
    while (!atomic_load_explicit(&tok->cancelled, memory_order_acquire)) {
        bg_cond_wait(&tok->cv, &fam->mu);
    }
    bg_mutex_unlock(&fam->mu);
}

bool baguio_cancel_token_register_waker(uint64_t tok_handle, uint64_t task_id) {
    bg_cancel_token_t *tok = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!tok) return false;
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) return false;

    bg_cancel_family_t *fam = tok->family;
    bg_mutex_lock(&fam->mu);
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) {
        bg_mutex_unlock(&fam->mu);
        return false;
    }
    bg_waker_list_push_task(&tok->wakers, task_id, 0);
    bg_task_set_wait(tok->rt_handle, task_id, BAGUIO_WAIT_CANCEL_TOKEN, tok_handle);
    bg_mutex_unlock(&fam->mu);
    return true;
}

int64_t baguio_cancel_token_register_coro_waker(uint64_t tok_handle, uint64_t c_handle,
                                                int64_t worker_id, int64_t slot_id) {
    bg_cancel_token_t *tok = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!tok) return BAGUIO_CORO_WAIT_CANCELLED;
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) {
        return BAGUIO_CORO_WAIT_CANCELLED;
    }

    bg_cancel_family_t *fam = tok->family;
    bg_mutex_lock(&fam->mu);
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) {
        bg_mutex_unlock(&fam->mu);
        return BAGUIO_CORO_WAIT_CANCELLED;
    }
    bg_waker_list_push_coro(&tok->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&fam->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t bg_cancel_token_register_select(uint64_t tok_handle, struct bg_select_set *sel, int64_t branch) {
    bg_cancel_token_t *tok = (bg_cancel_token_t *)(uintptr_t)tok_handle;
    if (!tok) {
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CANCELLED) ? 1 : -1;
    }
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) {
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CANCELLED) ? 1 : -1;
    }
    bg_cancel_family_t *fam = tok->family;
    bg_mutex_lock(&fam->mu);
    if (atomic_load_explicit(&tok->cancelled, memory_order_acquire)) {
        bg_mutex_unlock(&fam->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CANCELLED) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&tok->wakers, sel, branch, 0);
    bg_mutex_unlock(&fam->mu);
    return 0;
}

/* ==========================================================================
 * 2. JoinSet (Dynamic Out-of-Order Task Completion Set)
 * ========================================================================== */

struct bg_join_set {
    uint64_t        rt_handle;
    _Atomic int64_t refcount;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    uint64_t       *active_ids;
    size_t          active_len;
    size_t          active_cap;
    uint64_t       *ready_ring;
    size_t          ready_cap;
    size_t          ready_head;
    size_t          ready_len;
    bg_waker_list_t wakers;
    bool            destroyed;
};

static void join_set_unref_n(struct bg_join_set *js, int64_t n) {
    if (!js || n <= 0) return;
    if (atomic_fetch_sub_explicit(&js->refcount, n, memory_order_acq_rel) == n) {
        free(js->active_ids);
        free(js->ready_ring);
        bg_waker_list_clear(&js->wakers);
        bg_cond_destroy(&js->cv);
        bg_mutex_destroy(&js->mu);
        free(js);
    }
}

static void join_set_unref(struct bg_join_set *js) {
    join_set_unref_n(js, 1);
}

static void join_set_active_add_locked(struct bg_join_set *js, uint64_t task_id) {
    if (js->active_len == js->active_cap) {
        size_t new_cap = js->active_cap ? js->active_cap * 2u : 32u;
        uint64_t *p = (uint64_t *)realloc(js->active_ids, new_cap * sizeof(uint64_t));
        if (!p) abort();
        js->active_ids = p;
        js->active_cap = new_cap;
    }
    js->active_ids[js->active_len++] = task_id;
}

static void join_set_active_remove_locked(struct bg_join_set *js, uint64_t task_id) {
    for (size_t i = 0; i < js->active_len; i++) {
        if (js->active_ids[i] == task_id) {
            js->active_ids[i] = js->active_ids[--js->active_len];
            return;
        }
    }
}

static void join_set_ready_push_locked(struct bg_join_set *js, uint64_t task_id) {
    if (js->ready_len == js->ready_cap) {
        size_t new_cap = js->ready_cap ? js->ready_cap * 2u : 32u;
        uint64_t *nr = (uint64_t *)malloc(new_cap * sizeof(uint64_t));
        if (!nr) abort();
        if (js->ready_cap > 0) {
            size_t mask = js->ready_cap - 1u;
            for (size_t i = 0; i < js->ready_len; i++) {
                nr[i] = js->ready_ring[(js->ready_head + i) & mask];
            }
        }
        free(js->ready_ring);
        js->ready_ring = nr;
        js->ready_cap  = new_cap;
        js->ready_head = 0;
    }
    size_t mask = js->ready_cap - 1u;
    js->ready_ring[(js->ready_head + js->ready_len) & mask] = task_id;
    js->ready_len++;
}

static uint64_t join_set_ready_pop_locked(struct bg_join_set *js) {
    if (js->ready_len == 0) return 0;
    size_t mask = js->ready_cap - 1u;
    uint64_t tid = js->ready_ring[js->ready_head & mask];
    js->ready_head = (js->ready_head + 1u) & mask;
    js->ready_len--;
    join_set_active_remove_locked(js, tid);
    return tid;
}

uint64_t baguio_join_set_create(uint64_t rt_handle) {
    struct bg_join_set *js = (struct bg_join_set *)calloc(1, sizeof(struct bg_join_set));
    if (!js) abort();
    js->rt_handle = rt_handle;
    atomic_init(&js->refcount, 1);
    bg_mutex_init(&js->mu);
    bg_cond_init(&js->cv);
    bg_waker_list_init(&js->wakers);
    return (uint64_t)(uintptr_t)js;
}

void bg_join_set_notify_done(struct bg_join_set *js, uint64_t task_id, int64_t from_worker) {
    if (!js) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);
    uint64_t rt_handle = js->rt_handle;

    bg_mutex_lock(&js->mu);
    if (!js->destroyed) {
        join_set_ready_push_locked(js, task_id);
        to_wake = js->wakers;
        bg_waker_list_init(&js->wakers);
        bg_cond_broadcast(&js->cv);
    }
    bg_mutex_unlock(&js->mu);

    bg_wake_list(rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    join_set_unref(js);
}

bool baguio_join_set_attach(uint64_t js_handle, uint64_t task_id) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js || task_id == 0) return false;
    bg_runtime_t *rt = bg_rt_from_handle(js->rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(task_id);

    /* Register in active_ids and hold a ref BEFORE publishing to t->join_set
     * so we never hold js->mu and t->join_mu simultaneously. */
    bg_mutex_lock(&js->mu);
    if (js->destroyed) {
        bg_mutex_unlock(&js->mu);
        return false;
    }
    join_set_active_add_locked(js, task_id);
    atomic_fetch_add_explicit(&js->refcount, 1, memory_order_relaxed);
    bg_mutex_unlock(&js->mu);

    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0 || t->join_set != NULL) {
        bg_mutex_unlock(&t->join_mu);
        bg_mutex_lock(&js->mu);
        join_set_active_remove_locked(js, task_id);
        bg_mutex_unlock(&js->mu);
        join_set_unref(js);
        return false;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
        bg_mutex_unlock(&t->join_mu);
        bg_join_set_notify_done(js, task_id, -1);
        return true;
    }
    t->join_set = js;
    bg_mutex_unlock(&t->join_mu);
    return true;
}

int64_t baguio_join_set_len(uint64_t js_handle) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return 0;
    bg_mutex_lock(&js->mu);
    int64_t n = (int64_t)js->active_len;
    bg_mutex_unlock(&js->mu);
    return n;
}

void baguio_join_set_abort_all(uint64_t js_handle) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return;

    uint64_t stack_ids[64];
    uint64_t *ids = stack_ids;
    size_t count = 0;

    bg_mutex_lock(&js->mu);
    count = js->active_len;
    if (count > 64u) {
        ids = (uint64_t *)malloc(count * sizeof(uint64_t));
        if (!ids) abort();
    }
    if (count > 0) {
        memcpy(ids, js->active_ids, count * sizeof(uint64_t));
    }
    bg_mutex_unlock(&js->mu);

    for (size_t i = 0; i < count; i++) {
        baguio_task_cancel(js->rt_handle, ids[i]);
    }
    if (ids != stack_ids) free(ids);
}

static void join_set_detach_all_impl(struct bg_join_set *js, bool mark_destroyed) {
    bg_runtime_t *rt = bg_rt_from_handle(js->rt_handle);
    uint64_t *ids = NULL;
    size_t count = 0;

    bg_mutex_lock(&js->mu);
    if (mark_destroyed) js->destroyed = true;
    ids             = js->active_ids;
    count           = js->active_len;
    js->active_ids  = NULL;
    js->active_len  = 0;
    js->active_cap  = 0;
    js->ready_head  = 0;
    js->ready_len   = 0;
    if (mark_destroyed) {
        bg_waker_list_clear(&js->wakers);
        bg_cond_broadcast(&js->cv);
    }
    bg_mutex_unlock(&js->mu);

    uint64_t rt_h = js->rt_handle;
    int64_t detached_refs = 0;
    for (size_t i = 0; i < count; i++) {
        uint64_t tid = ids[i];
        bg_task_t *t = bg_rt_get_task(rt, tid);
        if (t) {
            bg_mutex_lock(&t->join_mu);
            if (gr_gen(atomic_load_explicit(&t->gen_refs, memory_order_acquire)) == tid_gen(tid) &&
                t->join_set == js) {
                t->join_set = NULL;
                detached_refs++;
            }
            bg_mutex_unlock(&t->join_mu);
        }
        baguio_task_release(rt_h, tid);
    }
    free(ids);
    if (detached_refs > 0) {
        join_set_unref_n(js, detached_refs);
    }
}

void baguio_join_set_detach_all(uint64_t js_handle) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return;
    join_set_detach_all_impl(js, false);
}

void baguio_join_set_destroy(uint64_t js_handle) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return;
    join_set_detach_all_impl(js, true);
    join_set_unref(js);
}

int64_t baguio_join_set_try_next_raw(uint64_t js_handle, uint64_t *task_id_out,
                                     int64_t *val_out, int64_t *status_out) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return -1;

    bg_mutex_lock(&js->mu);
    if (js->ready_len == 0) {
        int64_t res = (js->active_len == 0) ? -1 : 0;
        bg_mutex_unlock(&js->mu);
        if (task_id_out) *task_id_out = 0;
        if (val_out) *val_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_PENDING;
        return res;
    }
    uint64_t tid = join_set_ready_pop_locked(js);
    bg_mutex_unlock(&js->mu);

    int64_t val = 0, st = BAGUIO_JOIN_CANCELLED;
    baguio_join_try_raw(js->rt_handle, tid, &val, &st);
    baguio_task_release(js->rt_handle, tid);
    if (task_id_out) *task_id_out = tid;
    if (val_out) *val_out = val;
    if (status_out) *status_out = st;
    return 1;
}

bool baguio_join_set_wait_next_raw(uint64_t js_handle, uint64_t *task_id_out,
                                   int64_t *val_out, int64_t *status_out) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return false;

    bg_mutex_lock(&js->mu);
    while (js->ready_len == 0 && js->active_len > 0 && !js->destroyed) {
        bg_cond_wait(&js->cv, &js->mu);
    }
    if (js->ready_len == 0) {
        bg_mutex_unlock(&js->mu);
        if (task_id_out) *task_id_out = 0;
        if (val_out) *val_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_PENDING;
        return false;
    }
    uint64_t tid = join_set_ready_pop_locked(js);
    bg_mutex_unlock(&js->mu);

    int64_t val = 0, st = BAGUIO_JOIN_CANCELLED;
    baguio_join_try_raw(js->rt_handle, tid, &val, &st);
    baguio_task_release(js->rt_handle, tid);
    if (task_id_out) *task_id_out = tid;
    if (val_out) *val_out = val;
    if (status_out) *status_out = st;
    return true;
}

int64_t baguio_join_set_try_next_bytes(uint64_t js_handle, uint64_t *task_id_out,
                                       gs_rref out, int64_t *status_out) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return -1;

    bg_mutex_lock(&js->mu);
    if (js->ready_len == 0) {
        int64_t res = (js->active_len == 0) ? -1 : 0;
        bg_mutex_unlock(&js->mu);
        if (task_id_out) *task_id_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_PENDING;
        return res;
    }
    uint64_t tid = join_set_ready_pop_locked(js);
    bg_mutex_unlock(&js->mu);

    int64_t st = BAGUIO_JOIN_CANCELLED;
    baguio_join_try_bytes(js->rt_handle, tid, out, &st);
    baguio_task_release(js->rt_handle, tid);
    if (task_id_out) *task_id_out = tid;
    if (status_out) *status_out = st;
    return 1;
}

bool baguio_join_set_wait_next_bytes(uint64_t js_handle, uint64_t *task_id_out,
                                     gs_rref out, int64_t *status_out) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return false;

    bg_mutex_lock(&js->mu);
    while (js->ready_len == 0 && js->active_len > 0 && !js->destroyed) {
        bg_cond_wait(&js->cv, &js->mu);
    }
    if (js->ready_len == 0) {
        bg_mutex_unlock(&js->mu);
        if (task_id_out) *task_id_out = 0;
        if (status_out) *status_out = BAGUIO_JOIN_PENDING;
        return false;
    }
    uint64_t tid = join_set_ready_pop_locked(js);
    bg_mutex_unlock(&js->mu);

    int64_t st = BAGUIO_JOIN_CANCELLED;
    baguio_join_try_bytes(js->rt_handle, tid, out, &st);
    baguio_task_release(js->rt_handle, tid);
    if (task_id_out) *task_id_out = tid;
    if (status_out) *status_out = st;
    return true;
}

bool baguio_join_set_register_waker(uint64_t js_handle, uint64_t waiter_task_id) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return false;

    bg_mutex_lock(&js->mu);
    if (js->ready_len > 0 || js->active_len == 0 || js->destroyed) {
        bg_mutex_unlock(&js->mu);
        return false;
    }
    bg_waker_list_push_task(&js->wakers, waiter_task_id, 0);
    bg_task_set_wait(js->rt_handle, waiter_task_id, BAGUIO_WAIT_JOIN_SET, js_handle);
    bg_mutex_unlock(&js->mu);
    return true;
}

int64_t baguio_join_set_register_coro_waker(uint64_t js_handle, uint64_t c_handle,
                                            int64_t worker_id, int64_t slot_id) {
    struct bg_join_set *js = (struct bg_join_set *)(uintptr_t)js_handle;
    if (!js) return BAGUIO_CORO_WAIT_CLOSED;

    bg_mutex_lock(&js->mu);
    if (js->ready_len > 0) {
        bg_mutex_unlock(&js->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    if (js->active_len == 0 || js->destroyed) {
        bg_mutex_unlock(&js->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    bg_waker_list_push_coro(&js->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&js->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

/* ==========================================================================
 * 3. TaskTracker (Wait for all tracked tasks to complete after close)
 * ========================================================================== */

struct bg_tracker {
    uint64_t        rt_handle;
    _Atomic int64_t refcount;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    int64_t         count;
    bool            closed;
    bg_waker_list_t wakers;
};

static void tracker_unref(struct bg_tracker *tr) {
    if (!tr) return;
    if (atomic_fetch_sub_explicit(&tr->refcount, 1, memory_order_acq_rel) == 1) {
        bg_waker_list_clear(&tr->wakers);
        bg_cond_destroy(&tr->cv);
        bg_mutex_destroy(&tr->mu);
        free(tr);
    }
}

uint64_t baguio_tracker_create(uint64_t rt_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)calloc(1, sizeof(struct bg_tracker));
    if (!tr) abort();
    tr->rt_handle = rt_handle;
    atomic_init(&tr->refcount, 1);
    bg_mutex_init(&tr->mu);
    bg_cond_init(&tr->cv);
    bg_waker_list_init(&tr->wakers);
    return (uint64_t)(uintptr_t)tr;
}

void baguio_tracker_destroy(uint64_t tr_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return;
    tracker_unref(tr);
}

void baguio_tracker_enter(uint64_t tr_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return;
    bg_mutex_lock(&tr->mu);
    tr->count++;
    bg_mutex_unlock(&tr->mu);
}

static void tracker_exit_impl(struct bg_tracker *tr, int64_t from_worker, bool unref_after) {
    if (!tr) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);
    uint64_t rt_handle = tr->rt_handle;

    bg_mutex_lock(&tr->mu);
    if (tr->count > 0) tr->count--;
    if (tr->closed && tr->count == 0) {
        to_wake = tr->wakers;
        bg_waker_list_init(&tr->wakers);
        bg_cond_broadcast(&tr->cv);
    }
    bg_mutex_unlock(&tr->mu);

    bg_wake_list(rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    if (unref_after) {
        tracker_unref(tr);
    }
}

void baguio_tracker_exit(uint64_t tr_handle, int64_t from_worker) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    tracker_exit_impl(tr, from_worker, false);
}

void bg_tracker_notify_done(struct bg_tracker *tr, int64_t from_worker) {
    tracker_exit_impl(tr, from_worker, true);
}

bool baguio_tracker_track_task(uint64_t tr_handle, uint64_t task_id) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr || task_id == 0) return false;
    bg_runtime_t *rt = bg_rt_from_handle(tr->rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) return false;
    uint32_t expected_gen = tid_gen(task_id);

    bg_mutex_lock(&tr->mu);
    tr->count++;
    atomic_fetch_add_explicit(&tr->refcount, 1, memory_order_relaxed);
    bg_mutex_unlock(&tr->mu);

    bg_mutex_lock(&t->join_mu);
    uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
    if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0 || t->tracker != NULL) {
        bg_mutex_unlock(&t->join_mu);
        bg_tracker_notify_done(tr, -1);
        return false;
    }
    uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
    if (st & (TASK_STATE_COMPLETE | TASK_STATE_CANCELLED)) {
        bg_mutex_unlock(&t->join_mu);
        bg_tracker_notify_done(tr, -1);
        return true;
    }
    t->tracker = tr;
    bg_mutex_unlock(&t->join_mu);
    return true;
}

bool baguio_tracker_close(uint64_t tr_handle, int64_t from_worker) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return false;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);
    uint64_t rt_handle = tr->rt_handle;

    bg_mutex_lock(&tr->mu);
    bool was_open = !tr->closed;
    tr->closed = true;
    if (tr->count == 0) {
        to_wake = tr->wakers;
        bg_waker_list_init(&tr->wakers);
        bg_cond_broadcast(&tr->cv);
    }
    bg_mutex_unlock(&tr->mu);

    bg_wake_list(rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return was_open;
}

bool baguio_tracker_reopen(uint64_t tr_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return false;
    bg_mutex_lock(&tr->mu);
    bool was_closed = tr->closed;
    tr->closed = false;
    bg_mutex_unlock(&tr->mu);
    return was_closed;
}

bool baguio_tracker_is_closed(uint64_t tr_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return true;
    bg_mutex_lock(&tr->mu);
    bool c = tr->closed;
    bg_mutex_unlock(&tr->mu);
    return c;
}

int64_t baguio_tracker_len(uint64_t tr_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return 0;
    bg_mutex_lock(&tr->mu);
    int64_t n = tr->count;
    bg_mutex_unlock(&tr->mu);
    return n;
}

void baguio_tracker_wait_blocking(uint64_t tr_handle) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return;
    bg_mutex_lock(&tr->mu);
    while (!(tr->closed && tr->count == 0)) {
        bg_cond_wait(&tr->cv, &tr->mu);
    }
    bg_mutex_unlock(&tr->mu);
}

bool baguio_tracker_register_waker(uint64_t tr_handle, uint64_t waiter_task_id) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return false;
    bg_mutex_lock(&tr->mu);
    if (tr->closed && tr->count == 0) {
        bg_mutex_unlock(&tr->mu);
        return false;
    }
    bg_waker_list_push_task(&tr->wakers, waiter_task_id, 0);
    bg_task_set_wait(tr->rt_handle, waiter_task_id, BAGUIO_WAIT_TRACKER, tr_handle);
    bg_mutex_unlock(&tr->mu);
    return true;
}

int64_t baguio_tracker_register_coro_waker(uint64_t tr_handle, uint64_t c_handle,
                                           int64_t worker_id, int64_t slot_id) {
    struct bg_tracker *tr = (struct bg_tracker *)(uintptr_t)tr_handle;
    if (!tr) return BAGUIO_CORO_WAIT_READY;
    bg_mutex_lock(&tr->mu);
    if (tr->closed && tr->count == 0) {
        bg_mutex_unlock(&tr->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_waker_list_push_coro(&tr->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&tr->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}
