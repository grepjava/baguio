/* baguio_sync.c — Task-aware and coroutine-aware synchronization primitives
 * (Oneshot, bounded Channel, Notify, Semaphore, Barrier) and the event-driven
 * Coroutine Work-Stealing Coordinator.
 */

#include "baguio_internal.h"

/* ==========================================================================
 * Sync Primitive 1: Oneshot
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    bool            has_value;
    bool            consumed;
    bool            closed;
    int64_t         raw_val;
    bg_buf_t        bytes_val;
    bg_waker_list_t wakers;
} bg_oneshot_t;

uint64_t baguio_oneshot_create(uint64_t rt_handle) {
    bg_oneshot_t *o = (bg_oneshot_t *)calloc(1, sizeof(bg_oneshot_t));
    if (!o) abort();
    o->rt_handle = rt_handle;
    bg_mutex_init(&o->mu);
    bg_cond_init(&o->cv);
    bg_buf_init(&o->bytes_val);
    bg_waker_list_init(&o->wakers);
    return (uint64_t)(uintptr_t)o;
}

void baguio_oneshot_destroy(uint64_t os_handle) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return;
    bg_buf_free(&o->bytes_val);
    bg_waker_list_clear(&o->wakers);
    bg_cond_destroy(&o->cv);
    bg_mutex_destroy(&o->mu);
    free(o);
}

bool baguio_oneshot_send_raw(uint64_t os_handle, int64_t from_worker, int64_t val) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return false;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&o->mu);
    if (o->has_value || o->closed) {
        bg_mutex_unlock(&o->mu);
        return false;
    }
    o->raw_val   = val;
    o->has_value = true;
    to_wake      = o->wakers;
    bg_waker_list_init(&o->wakers);
    bg_cond_broadcast(&o->cv);
    bg_mutex_unlock(&o->mu);

    bg_wake_list(o->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return true;
}

bool baguio_oneshot_send_bytes(uint64_t os_handle, int64_t from_worker, baguio_bytes_t data) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return false;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&o->mu);
    if (o->has_value || o->closed) {
        bg_mutex_unlock(&o->mu);
        return false;
    }
    bg_buf_set(&o->bytes_val, data.data, data.len);
    o->has_value = true;
    to_wake      = o->wakers;
    bg_waker_list_init(&o->wakers);
    bg_cond_broadcast(&o->cv);
    bg_mutex_unlock(&o->mu);

    bg_wake_list(o->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return true;
}

void baguio_oneshot_close(uint64_t os_handle, int64_t from_worker) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&o->mu);
    o->closed = true;
    to_wake   = o->wakers;
    bg_waker_list_init(&o->wakers);
    bg_cond_broadcast(&o->cv);
    bg_mutex_unlock(&o->mu);

    bg_wake_list(o->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_CLOSED);
}

int64_t baguio_oneshot_try_recv_raw(uint64_t os_handle, int64_t *val_out) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&o->mu);
    if (o->has_value && !o->consumed) {
        o->consumed = true;
        if (val_out) *val_out = o->raw_val;
        bg_mutex_unlock(&o->mu);
        return BAGUIO_CH_OK;
    }
    int64_t status = (o->closed || o->consumed) ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
    bg_mutex_unlock(&o->mu);
    return status;
}

int64_t baguio_oneshot_try_recv_bytes(uint64_t os_handle, gs_rref out) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&o->mu);
    if (o->has_value && !o->consumed) {
        o->consumed = true;
        if (o->bytes_val.len > 0) {
            gs_bld_append(out, bg_buf_ptr(&o->bytes_val), o->bytes_val.len);
        }
        bg_mutex_unlock(&o->mu);
        return BAGUIO_CH_OK;
    }
    int64_t status = (o->closed || o->consumed) ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
    bg_mutex_unlock(&o->mu);
    return status;
}

int64_t baguio_oneshot_recv_blocking_raw(uint64_t os_handle, int64_t *val_out) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&o->mu);
    while (!o->has_value && !o->closed) {
        bg_cond_wait(&o->cv, &o->mu);
    }
    if (o->has_value && !o->consumed) {
        o->consumed = true;
        if (val_out) *val_out = o->raw_val;
        bg_mutex_unlock(&o->mu);
        return BAGUIO_CH_OK;
    }
    bg_mutex_unlock(&o->mu);
    return BAGUIO_CH_CLOSED;
}

int64_t baguio_oneshot_recv_blocking_bytes(uint64_t os_handle, gs_rref out) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&o->mu);
    while (!o->has_value && !o->closed) {
        bg_cond_wait(&o->cv, &o->mu);
    }
    if (o->has_value && !o->consumed) {
        o->consumed = true;
        if (o->bytes_val.len > 0) {
            gs_bld_append(out, bg_buf_ptr(&o->bytes_val), o->bytes_val.len);
        }
        bg_mutex_unlock(&o->mu);
        return BAGUIO_CH_OK;
    }
    bg_mutex_unlock(&o->mu);
    return BAGUIO_CH_CLOSED;
}

bool baguio_oneshot_register_waker(uint64_t os_handle, uint64_t task_id) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return false;
    bg_mutex_lock(&o->mu);
    if (o->has_value || o->closed) {
        bg_mutex_unlock(&o->mu);
        return false;
    }
    bg_waker_list_push_task(&o->wakers, task_id, 0);
    bg_mutex_unlock(&o->mu);
    return true;
}

int64_t baguio_oneshot_register_coro_waker(uint64_t os_handle, uint64_t c_handle,
                                           int64_t worker_id, int64_t slot_id) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&o->mu);
    if (o->has_value && !o->consumed) {
        bg_mutex_unlock(&o->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    if (o->closed || o->consumed) {
        bg_mutex_unlock(&o->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    bg_waker_list_push_coro(&o->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&o->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

/* ==========================================================================
 * Sync Primitive 2: Bounded Channel (MPMC / MPSC with backpressure)
 * ========================================================================== */

typedef struct {
    int64_t  raw_val;
    bg_buf_t bytes_val;
} bg_chan_slot_t;

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       not_empty_cv;
    bg_cond_t       not_full_cv;
    bg_chan_slot_t *ring;
    int64_t         cap;
    int64_t         head;
    int64_t         tail;
    int64_t         len;
    bool            closed;
    bg_waker_list_t recv_wakers;
    bg_waker_list_t send_wakers;
} bg_chan_t;

uint64_t baguio_chan_create(uint64_t rt_handle, int64_t capacity) {
    if (capacity <= 0) capacity = 1;
    bg_chan_t *ch = (bg_chan_t *)calloc(1, sizeof(bg_chan_t));
    if (!ch) abort();
    ch->rt_handle = rt_handle;
    bg_mutex_init(&ch->mu);
    bg_cond_init(&ch->not_empty_cv);
    bg_cond_init(&ch->not_full_cv);
    ch->cap  = capacity;
    ch->ring = (bg_chan_slot_t *)calloc((size_t)capacity, sizeof(bg_chan_slot_t));
    if (!ch->ring) abort();
    for (int64_t i = 0; i < capacity; i++) {
        bg_buf_init(&ch->ring[i].bytes_val);
    }
    bg_waker_list_init(&ch->recv_wakers);
    bg_waker_list_init(&ch->send_wakers);
    return (uint64_t)(uintptr_t)ch;
}

void baguio_chan_destroy(uint64_t ch_handle) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return;
    for (int64_t i = 0; i < ch->cap; i++) {
        bg_buf_free(&ch->ring[i].bytes_val);
    }
    free(ch->ring);
    bg_waker_list_clear(&ch->recv_wakers);
    bg_waker_list_clear(&ch->send_wakers);
    bg_cond_destroy(&ch->not_empty_cv);
    bg_cond_destroy(&ch->not_full_cv);
    bg_mutex_destroy(&ch->mu);
    free(ch);
}

void baguio_chan_close(uint64_t ch_handle, int64_t from_worker) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return;
    bg_waker_list_t r_wakers, s_wakers;
    bg_mutex_lock(&ch->mu);
    ch->closed = true;
    r_wakers = ch->recv_wakers;
    s_wakers = ch->send_wakers;
    bg_waker_list_init(&ch->recv_wakers);
    bg_waker_list_init(&ch->send_wakers);
    bg_cond_broadcast(&ch->not_empty_cv);
    bg_cond_broadcast(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    bg_wake_list(ch->rt_handle, from_worker, &r_wakers, BAGUIO_WAKE_CLOSED);
    bg_wake_list(ch->rt_handle, from_worker, &s_wakers, BAGUIO_WAKE_CLOSED);
}

bool baguio_chan_is_closed(uint64_t ch_handle) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return true;
    bg_mutex_lock(&ch->mu);
    bool c = ch->closed;
    bg_mutex_unlock(&ch->mu);
    return c;
}

int64_t baguio_chan_len(uint64_t ch_handle) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return 0;
    bg_mutex_lock(&ch->mu);
    int64_t l = ch->len;
    bg_mutex_unlock(&ch->mu);
    return l;
}

int64_t baguio_chan_capacity(uint64_t ch_handle) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    return ch ? ch->cap : 0;
}

int64_t baguio_chan_try_send_raw(uint64_t ch_handle, int64_t from_worker, int64_t val) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    if (ch->len == ch->cap) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_FULL;
    }
    ch->ring[ch->tail].raw_val = val;
    ch->tail = (ch->tail + 1) % ch->cap;
    ch->len++;
    has_wake = bg_waker_list_pop_copy(&ch->recv_wakers, &wake);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_try_recv_raw(uint64_t ch_handle, int64_t from_worker, int64_t *val_out) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    if (ch->len == 0) {
        int64_t st = ch->closed ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
        bg_mutex_unlock(&ch->mu);
        return st;
    }
    if (val_out) *val_out = ch->ring[ch->head].raw_val;
    ch->head = (ch->head + 1) % ch->cap;
    ch->len--;
    has_wake = bg_waker_list_pop_copy(&ch->send_wakers, &wake);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_send_blocking_raw(uint64_t ch_handle, int64_t from_worker, int64_t val) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    while (ch->len == ch->cap && !ch->closed) {
        bg_cond_wait(&ch->not_full_cv, &ch->mu);
    }
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    ch->ring[ch->tail].raw_val = val;
    ch->tail = (ch->tail + 1) % ch->cap;
    ch->len++;
    has_wake = bg_waker_list_pop_copy(&ch->recv_wakers, &wake);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_recv_blocking_raw(uint64_t ch_handle, int64_t from_worker, int64_t *val_out) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    while (ch->len == 0 && !ch->closed) {
        bg_cond_wait(&ch->not_empty_cv, &ch->mu);
    }
    if (ch->len == 0) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    if (val_out) *val_out = ch->ring[ch->head].raw_val;
    ch->head = (ch->head + 1) % ch->cap;
    ch->len--;
    has_wake = bg_waker_list_pop_copy(&ch->send_wakers, &wake);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_try_send_bytes(uint64_t ch_handle, int64_t from_worker, baguio_bytes_t data) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    if (ch->len == ch->cap) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_FULL;
    }
    bg_buf_set(&ch->ring[ch->tail].bytes_val, data.data, data.len);
    ch->tail = (ch->tail + 1) % ch->cap;
    ch->len++;
    has_wake = bg_waker_list_pop_copy(&ch->recv_wakers, &wake);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_try_recv_bytes(uint64_t ch_handle, int64_t from_worker, gs_rref out) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    if (ch->len == 0) {
        int64_t st = ch->closed ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
        bg_mutex_unlock(&ch->mu);
        return st;
    }
    bg_buf_t *slot = &ch->ring[ch->head].bytes_val;
    if (slot->len > 0) {
        gs_bld_append(out, bg_buf_ptr(slot), slot->len);
    }
    slot->len = 0;
    ch->head = (ch->head + 1) % ch->cap;
    ch->len--;
    has_wake = bg_waker_list_pop_copy(&ch->send_wakers, &wake);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_send_blocking_bytes(uint64_t ch_handle, int64_t from_worker, baguio_bytes_t data) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    while (ch->len == ch->cap && !ch->closed) {
        bg_cond_wait(&ch->not_full_cv, &ch->mu);
    }
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_buf_set(&ch->ring[ch->tail].bytes_val, data.data, data.len);
    ch->tail = (ch->tail + 1) % ch->cap;
    ch->len++;
    has_wake = bg_waker_list_pop_copy(&ch->recv_wakers, &wake);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_chan_recv_blocking_bytes(uint64_t ch_handle, int64_t from_worker, gs_rref out) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    while (ch->len == 0 && !ch->closed) {
        bg_cond_wait(&ch->not_empty_cv, &ch->mu);
    }
    if (ch->len == 0) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_buf_t *slot = &ch->ring[ch->head].bytes_val;
    if (slot->len > 0) {
        gs_bld_append(out, bg_buf_ptr(slot), slot->len);
    }
    slot->len = 0;
    ch->head = (ch->head + 1) % ch->cap;
    ch->len--;
    has_wake = bg_waker_list_pop_copy(&ch->send_wakers, &wake);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

bool baguio_chan_register_recv_waker(uint64_t ch_handle, uint64_t task_id) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return false;
    bg_mutex_lock(&ch->mu);
    if (ch->len > 0 || ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return false;
    }
    bg_waker_list_push_task(&ch->recv_wakers, task_id, 0);
    bg_mutex_unlock(&ch->mu);
    return true;
}

bool baguio_chan_register_send_waker(uint64_t ch_handle, uint64_t task_id) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return false;
    bg_mutex_lock(&ch->mu);
    if (ch->len < ch->cap || ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return false;
    }
    bg_waker_list_push_task(&ch->send_wakers, task_id, 0);
    bg_mutex_unlock(&ch->mu);
    return true;
}

int64_t baguio_chan_register_recv_coro_waker(uint64_t ch_handle, uint64_t c_handle,
                                             int64_t worker_id, int64_t slot_id) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&ch->mu);
    if (ch->len > 0) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    bg_waker_list_push_coro(&ch->recv_wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&ch->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t baguio_chan_register_send_coro_waker(uint64_t ch_handle, uint64_t c_handle,
                                             int64_t worker_id, int64_t slot_id) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&ch->mu);
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    if (ch->len < ch->cap) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_waker_list_push_coro(&ch->send_wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&ch->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

/* ==========================================================================
 * Sync Primitive 3: Notify (Tokio-style permit + waiter queue)
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    bool            notified;
    uint64_t        epoch;
    bg_waker_list_t wakers;
} bg_notify_t;

uint64_t baguio_notify_create(uint64_t rt_handle) {
    bg_notify_t *n = (bg_notify_t *)calloc(1, sizeof(bg_notify_t));
    if (!n) abort();
    n->rt_handle = rt_handle;
    bg_mutex_init(&n->mu);
    bg_cond_init(&n->cv);
    bg_waker_list_init(&n->wakers);
    return (uint64_t)(uintptr_t)n;
}

void baguio_notify_destroy(uint64_t n_handle) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return;
    bg_waker_list_clear(&n->wakers);
    bg_cond_destroy(&n->cv);
    bg_mutex_destroy(&n->mu);
    free(n);
}

void baguio_notify_one(uint64_t n_handle, int64_t from_worker) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return;
    bg_waker_node_t wake;

    bg_mutex_lock(&n->mu);
    if (bg_waker_list_pop_copy(&n->wakers, &wake)) {
        bg_mutex_unlock(&n->mu);
        bg_wake_node(n->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
        return;
    }
    n->notified = true;
    bg_cond_signal(&n->cv);
    bg_mutex_unlock(&n->mu);
}

void baguio_notify_waiters(uint64_t n_handle, int64_t from_worker) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return;
    bg_waker_list_t to_wake;

    bg_mutex_lock(&n->mu);
    n->epoch++;
    to_wake = n->wakers;
    bg_waker_list_init(&n->wakers);
    bg_cond_broadcast(&n->cv);
    bg_mutex_unlock(&n->mu);

    bg_wake_list(n->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
}

bool baguio_notify_try_consume(uint64_t n_handle) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return false;
    bg_mutex_lock(&n->mu);
    bool had = n->notified;
    if (had) n->notified = false;
    bg_mutex_unlock(&n->mu);
    return had;
}

bool baguio_notify_has_permit(uint64_t n_handle) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return false;
    bg_mutex_lock(&n->mu);
    bool had = n->notified;
    bg_mutex_unlock(&n->mu);
    return had;
}

bool baguio_notify_register_waker(uint64_t n_handle, uint64_t task_id) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return false;
    bg_mutex_lock(&n->mu);
    if (n->notified) {
        n->notified = false;
        bg_mutex_unlock(&n->mu);
        return false;
    }
    bg_waker_list_push_task(&n->wakers, task_id, 0);
    bg_mutex_unlock(&n->mu);
    return true;
}

int64_t baguio_notify_register_coro_waker(uint64_t n_handle, uint64_t c_handle,
                                          int64_t worker_id, int64_t slot_id) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return BAGUIO_CORO_WAIT_READY;
    bg_mutex_lock(&n->mu);
    if (n->notified) {
        n->notified = false;
        bg_mutex_unlock(&n->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_waker_list_push_coro(&n->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&n->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

void baguio_notify_wait_blocking(uint64_t n_handle) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return;
    bg_mutex_lock(&n->mu);
    uint64_t start_epoch = n->epoch;
    while (!n->notified && n->epoch == start_epoch) {
        bg_cond_wait(&n->cv, &n->mu);
    }
    if (n->notified) n->notified = false;
    bg_mutex_unlock(&n->mu);
}

/* ==========================================================================
 * Sync Primitive 4: Semaphore
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    int64_t         permits;
    bool            closed;
    bg_waker_list_t wakers;
} bg_sem_t;

uint64_t baguio_sem_create(uint64_t rt_handle, int64_t initial_permits) {
    if (initial_permits < 0) initial_permits = 0;
    bg_sem_t *s = (bg_sem_t *)calloc(1, sizeof(bg_sem_t));
    if (!s) abort();
    s->rt_handle = rt_handle;
    s->permits   = initial_permits;
    bg_mutex_init(&s->mu);
    bg_cond_init(&s->cv);
    bg_waker_list_init(&s->wakers);
    return (uint64_t)(uintptr_t)s;
}

void baguio_sem_destroy(uint64_t s_handle) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s) return;
    bg_waker_list_clear(&s->wakers);
    bg_cond_destroy(&s->cv);
    bg_mutex_destroy(&s->mu);
    free(s);
}

void baguio_sem_close(uint64_t s_handle, int64_t from_worker) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s) return;
    bg_waker_list_t to_wake;
    bg_mutex_lock(&s->mu);
    s->closed = true;
    to_wake = s->wakers;
    bg_waker_list_init(&s->wakers);
    bg_cond_broadcast(&s->cv);
    bg_mutex_unlock(&s->mu);

    bg_wake_list(s->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_CLOSED);
}

int64_t baguio_sem_available(uint64_t s_handle) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s) return 0;
    bg_mutex_lock(&s->mu);
    int64_t p = s->permits;
    bg_mutex_unlock(&s->mu);
    return p;
}

bool baguio_sem_try_acquire(uint64_t s_handle, int64_t permits) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s || permits < 0) return false;
    bg_mutex_lock(&s->mu);
    if (s->closed || s->permits < permits) {
        bg_mutex_unlock(&s->mu);
        return false;
    }
    s->permits -= permits;
    bg_mutex_unlock(&s->mu);
    return true;
}

bool baguio_sem_acquire_blocking(uint64_t s_handle, int64_t permits) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s || permits < 0) return false;
    bg_mutex_lock(&s->mu);
    while (!s->closed && s->permits < permits) {
        bg_cond_wait(&s->cv, &s->mu);
    }
    if (s->closed) {
        bg_mutex_unlock(&s->mu);
        return false;
    }
    s->permits -= permits;
    bg_mutex_unlock(&s->mu);
    return true;
}

bool baguio_sem_register_waker(uint64_t s_handle, uint64_t task_id, int64_t permits) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s) return false;
    bg_mutex_lock(&s->mu);
    if (s->closed || s->permits >= permits) {
        bg_mutex_unlock(&s->mu);
        return false;
    }
    bg_waker_list_push_task(&s->wakers, task_id, permits);
    bg_mutex_unlock(&s->mu);
    return true;
}

int64_t baguio_sem_register_coro_waker(uint64_t s_handle, uint64_t c_handle,
                                       int64_t worker_id, int64_t slot_id, int64_t permits) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&s->mu);
    if (s->closed) {
        bg_mutex_unlock(&s->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    if (s->permits >= permits) {
        bg_mutex_unlock(&s->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_waker_list_push_coro(&s->wakers, c_handle, worker_id, slot_id, permits);
    bg_mutex_unlock(&s->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

void baguio_sem_release(uint64_t s_handle, int64_t from_worker, int64_t permits) {
    bg_sem_t *s = (bg_sem_t *)(uintptr_t)s_handle;
    if (!s || permits <= 0) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&s->mu);
    s->permits += permits;
    int64_t rem = s->permits;
    while (s->wakers.head && s->wakers.head->extra <= rem) {
        bg_waker_node_t *n = bg_waker_list_pop_raw(&s->wakers);
        rem -= n->extra;
        bg_waker_list_push_node(&to_wake, n);
    }
    bg_cond_broadcast(&s->cv);
    bg_mutex_unlock(&s->mu);

    bg_wake_list(s->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
}

/* ==========================================================================
 * Sync Primitive 5: Barrier
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    int64_t         parties;
    int64_t         arrived;
    uint64_t        generation;
    bg_waker_list_t wakers;
} bg_barrier_t;

uint64_t baguio_barrier_create(uint64_t rt_handle, int64_t parties) {
    if (parties <= 0) parties = 1;
    bg_barrier_t *b = (bg_barrier_t *)calloc(1, sizeof(bg_barrier_t));
    if (!b) abort();
    b->rt_handle = rt_handle;
    b->parties   = parties;
    bg_mutex_init(&b->mu);
    bg_cond_init(&b->cv);
    bg_waker_list_init(&b->wakers);
    return (uint64_t)(uintptr_t)b;
}

void baguio_barrier_destroy(uint64_t b_handle) {
    bg_barrier_t *b = (bg_barrier_t *)(uintptr_t)b_handle;
    if (!b) return;
    bg_waker_list_clear(&b->wakers);
    bg_cond_destroy(&b->cv);
    bg_mutex_destroy(&b->mu);
    free(b);
}

bool baguio_barrier_wait_blocking(uint64_t b_handle) {
    bg_barrier_t *b = (bg_barrier_t *)(uintptr_t)b_handle;
    if (!b) return false;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&b->mu);
    uint64_t gen = b->generation;
    b->arrived++;
    if (b->arrived >= b->parties) {
        b->arrived = 0;
        b->generation++;
        to_wake = b->wakers;
        bg_waker_list_init(&b->wakers);
        bg_cond_broadcast(&b->cv);
        bg_mutex_unlock(&b->mu);

        bg_wake_list(b->rt_handle, -1, &to_wake, BAGUIO_WAKE_READY);
        return true;
    }
    while (b->generation == gen) {
        bg_cond_wait(&b->cv, &b->mu);
    }
    bg_mutex_unlock(&b->mu);
    return false;
}

int64_t baguio_barrier_arrive_async(uint64_t b_handle, int64_t from_worker, uint64_t task_id) {
    bg_barrier_t *b = (bg_barrier_t *)(uintptr_t)b_handle;
    if (!b) return 1;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&b->mu);
    b->arrived++;
    if (b->arrived >= b->parties) {
        b->arrived = 0;
        b->generation++;
        to_wake = b->wakers;
        bg_waker_list_init(&b->wakers);
        bg_cond_broadcast(&b->cv);
        bg_mutex_unlock(&b->mu);

        bg_wake_list(b->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
        return 2;
    }
    bg_waker_list_push_task(&b->wakers, task_id, 0);
    bg_mutex_unlock(&b->mu);
    return 0;
}

/* ==========================================================================
 * Event-Driven Coroutine Work-Stealing Coordinator (used by baguio.coro)
 *
 * Each worker has its own condvar + woken-slot ring so sync primitives wake
 * the exact owning coroutine worker directly with 0% idle polling.
 * ========================================================================== */

typedef struct {
    int64_t slot;
    int64_t reason;
} bg_coro_woken_t;

typedef struct {
    bg_cond_t        cv;
    bool             parked;
    bg_coro_woken_t *woken_ring;
    size_t           woken_cap;
    size_t           woken_head;
    size_t           woken_len;
    _Atomic int64_t  woken_count;
} bg_coro_worker_t;

typedef struct {
    int64_t           num_workers;
    bg_mutex_t        mu;
    bg_cond_t         idle_cv;
    bg_coro_worker_t *workers;
    _Atomic int64_t   in_flight;
    _Atomic int64_t   parked_workers;
    _Atomic int64_t   handoff_pending;
    _Atomic int64_t   total_steals;
    _Atomic int64_t   total_polls;
    _Atomic int64_t   total_parks;
    _Atomic int64_t   total_wakes;
    _Atomic bool      shutdown;
} bg_coro_coord_t;

uint64_t baguio_coro_coord_create(int64_t num_workers) {
    if (num_workers <= 0) num_workers = 1;
    bg_coro_coord_t *c = (bg_coro_coord_t *)calloc(1, sizeof(bg_coro_coord_t));
    if (!c) abort();
    c->num_workers = num_workers;
    bg_mutex_init(&c->mu);
    bg_cond_init(&c->idle_cv);
    c->workers = (bg_coro_worker_t *)calloc((size_t)num_workers, sizeof(bg_coro_worker_t));
    if (!c->workers) abort();
    for (int64_t i = 0; i < num_workers; i++) {
        bg_coro_worker_t *w = &c->workers[i];
        bg_cond_init(&w->cv);
        w->parked     = false;
        w->woken_cap  = 64u;
        w->woken_ring = (bg_coro_woken_t *)malloc(w->woken_cap * sizeof(bg_coro_woken_t));
        if (!w->woken_ring) abort();
        w->woken_head = 0;
        w->woken_len  = 0;
        atomic_init(&w->woken_count, 0);
    }
    atomic_init(&c->in_flight, 0);
    atomic_init(&c->parked_workers, 0);
    atomic_init(&c->handoff_pending, 0);
    atomic_init(&c->total_steals, 0);
    atomic_init(&c->total_polls, 0);
    atomic_init(&c->total_parks, 0);
    atomic_init(&c->total_wakes, 0);
    atomic_init(&c->shutdown, false);
    return (uint64_t)(uintptr_t)c;
}

void baguio_coro_coord_destroy(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return;
    for (int64_t i = 0; i < c->num_workers; i++) {
        bg_cond_destroy(&c->workers[i].cv);
        free(c->workers[i].woken_ring);
    }
    free(c->workers);
    bg_cond_destroy(&c->idle_cv);
    bg_mutex_destroy(&c->mu);
    free(c);
}

void baguio_coro_task_added(uint64_t c_handle, int64_t count) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || count <= 0) return;
    atomic_fetch_add_explicit(&c->in_flight, count, memory_order_seq_cst);
}

void baguio_coro_task_done(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return;
    int64_t rem = atomic_fetch_sub_explicit(&c->in_flight, 1, memory_order_seq_cst) - 1;
    if (rem <= 0) {
        bg_mutex_lock(&c->mu);
        bg_cond_broadcast(&c->idle_cv);
        if (atomic_load_explicit(&c->shutdown, memory_order_acquire)) {
            for (int64_t i = 0; i < c->num_workers; i++) {
                bg_cond_signal(&c->workers[i].cv);
            }
        }
        bg_mutex_unlock(&c->mu);
    }
}

void baguio_coro_record_steal(uint64_t c_handle, int64_t worker_id, int64_t count) {
    (void)worker_id;
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || count <= 0) return;
    atomic_fetch_add_explicit(&c->total_steals, count, memory_order_relaxed);
}

void baguio_coro_record_poll(uint64_t c_handle, int64_t worker_id) {
    (void)worker_id;
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return;
    atomic_fetch_add_explicit(&c->total_polls, 1, memory_order_relaxed);
}

bool baguio_coro_should_offload(uint64_t c_handle, int64_t worker_id, int64_t local_ready) {
    (void)worker_id;
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || c->num_workers <= 1 || local_ready < 2) return false;
    if (local_ready >= 256) return true;
    return atomic_load_explicit(&c->parked_workers, memory_order_relaxed) > 0 &&
           atomic_load_explicit(&c->handoff_pending, memory_order_relaxed) < c->num_workers;
}

void baguio_coro_notify_handoff(uint64_t c_handle, int64_t count) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || count <= 0) return;
    int64_t new_pending = atomic_fetch_add_explicit(&c->handoff_pending, count, memory_order_seq_cst) + count;
    if (new_pending <= 0) return;
    bg_mutex_lock(&c->mu);
    int64_t woken = 0;
    for (int64_t i = 0; i < c->num_workers && woken < count; i++) {
        if (c->workers[i].parked) {
            bg_cond_signal(&c->workers[i].cv);
            woken++;
        }
    }
    bg_mutex_unlock(&c->mu);
}

void baguio_coro_handoff_taken(uint64_t c_handle, int64_t count) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || count <= 0) return;
    /* Keep exact signed balance so steals racing ahead of notify_handoff cancel out cleanly. */
    atomic_fetch_sub_explicit(&c->handoff_pending, count, memory_order_seq_cst);
}

void baguio_coro_wake_slot(uint64_t c_handle, int64_t worker_id, int64_t slot_id, int64_t reason) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || worker_id < 0 || worker_id >= c->num_workers) return;

    bg_mutex_lock(&c->mu);
    bg_coro_worker_t *w = &c->workers[worker_id];
    if (w->woken_len == w->woken_cap) {
        size_t new_cap = w->woken_cap * 2u;
        bg_coro_woken_t *nr = (bg_coro_woken_t *)malloc(new_cap * sizeof(bg_coro_woken_t));
        if (!nr) abort();
        size_t mask = w->woken_cap - 1u;
        for (size_t i = 0; i < w->woken_len; i++) {
            nr[i] = w->woken_ring[(w->woken_head + i) & mask];
        }
        free(w->woken_ring);
        w->woken_ring = nr;
        w->woken_cap  = new_cap;
        w->woken_head = 0;
    }
    size_t mask = w->woken_cap - 1u;
    size_t tail = (w->woken_head + w->woken_len) & mask;
    w->woken_ring[tail].slot   = slot_id;
    w->woken_ring[tail].reason = reason;
    w->woken_len++;
    atomic_fetch_add_explicit(&w->woken_count, 1, memory_order_release);
    atomic_fetch_add_explicit(&c->total_wakes, 1, memory_order_relaxed);
    bg_cond_signal(&w->cv);
    bg_mutex_unlock(&c->mu);
}

bool baguio_coro_pop_woken(uint64_t c_handle, int64_t worker_id, int64_t *slot_out, int64_t *reason_out) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || worker_id < 0 || worker_id >= c->num_workers) return false;
    bg_coro_worker_t *w = &c->workers[worker_id];
    if (atomic_load_explicit(&w->woken_count, memory_order_acquire) == 0) {
        return false;
    }

    bg_mutex_lock(&c->mu);
    if (w->woken_len == 0) {
        bg_mutex_unlock(&c->mu);
        return false;
    }
    bg_coro_woken_t item = w->woken_ring[w->woken_head];
    w->woken_head = (w->woken_head + 1u) & (w->woken_cap - 1u);
    w->woken_len--;
    atomic_fetch_sub_explicit(&w->woken_count, 1, memory_order_release);
    bg_mutex_unlock(&c->mu);

    if (slot_out) *slot_out = item.slot;
    if (reason_out) *reason_out = item.reason;
    return true;
}

bool baguio_coro_park_until(uint64_t c_handle, int64_t worker_id, int64_t next_deadline_ns) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c || worker_id < 0 || worker_id >= c->num_workers) return false;
    bg_coro_worker_t *w = &c->workers[worker_id];

    bg_mutex_lock(&c->mu);
    if (atomic_load_explicit(&c->shutdown, memory_order_acquire) &&
        atomic_load_explicit(&c->in_flight, memory_order_acquire) <= 0) {
        bg_mutex_unlock(&c->mu);
        return false;
    }
    if (atomic_load_explicit(&c->handoff_pending, memory_order_seq_cst) > 0 || w->woken_len > 0) {
        bg_mutex_unlock(&c->mu);
        return true;
    }
    if (next_deadline_ns > 0 && next_deadline_ns <= baguio_clock_ns()) {
        bg_mutex_unlock(&c->mu);
        return true;
    }

    w->parked = true;
    atomic_fetch_add_explicit(&c->parked_workers, 1, memory_order_seq_cst);
    atomic_fetch_add_explicit(&c->total_parks, 1, memory_order_relaxed);
    if (next_deadline_ns > 0) {
        bg_cond_timedwait_ns(&w->cv, &c->mu, next_deadline_ns);
    } else {
        /* True event-driven sleep: 0% CPU until sync waker, handoff, or shutdown fires. */
        bg_cond_wait(&w->cv, &c->mu);
    }
    w->parked = false;
    atomic_fetch_sub_explicit(&c->parked_workers, 1, memory_order_seq_cst);

    bool alive = !(atomic_load_explicit(&c->shutdown, memory_order_acquire) &&
                   atomic_load_explicit(&c->in_flight, memory_order_acquire) <= 0);
    bg_mutex_unlock(&c->mu);
    return alive;
}

void baguio_coro_shutdown(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return;
    atomic_store_explicit(&c->shutdown, true, memory_order_seq_cst);
    bg_mutex_lock(&c->mu);
    for (int64_t i = 0; i < c->num_workers; i++) {
        bg_cond_signal(&c->workers[i].cv);
    }
    bg_cond_broadcast(&c->idle_cv);
    bg_mutex_unlock(&c->mu);
}

void baguio_coro_wait_idle(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return;
    bg_mutex_lock(&c->mu);
    while (atomic_load_explicit(&c->in_flight, memory_order_acquire) > 0) {
        bg_cond_wait(&c->idle_cv, &c->mu);
    }
    bg_mutex_unlock(&c->mu);
}

bool baguio_coro_is_shutdown(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return true;
    return atomic_load_explicit(&c->shutdown, memory_order_acquire) &&
           atomic_load_explicit(&c->in_flight, memory_order_acquire) <= 0;
}

int64_t baguio_coro_in_flight(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    return c ? atomic_load_explicit(&c->in_flight, memory_order_acquire) : 0;
}

int64_t baguio_coro_total_steals(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    return c ? atomic_load_explicit(&c->total_steals, memory_order_relaxed) : 0;
}

int64_t baguio_coro_total_polls(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    return c ? atomic_load_explicit(&c->total_polls, memory_order_relaxed) : 0;
}

int64_t baguio_coro_total_parks(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    return c ? atomic_load_explicit(&c->total_parks, memory_order_relaxed) : 0;
}

int64_t baguio_coro_total_wakes(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    return c ? atomic_load_explicit(&c->total_wakes, memory_order_relaxed) : 0;
}
