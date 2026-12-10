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
    bg_task_set_wait(o->rt_handle, task_id, BAGUIO_WAIT_ONESHOT, os_handle);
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

int64_t bg_oneshot_register_select(uint64_t os_handle, struct bg_select_set *sel, int64_t branch) {
    bg_oneshot_t *o = (bg_oneshot_t *)(uintptr_t)os_handle;
    if (!o) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&o->mu);
    if (o->has_value && !o->consumed) {
        bg_mutex_unlock(&o->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    if (o->closed || o->consumed) {
        bg_mutex_unlock(&o->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&o->wakers, sel, branch, 0);
    bg_mutex_unlock(&o->mu);
    return 0;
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
    has_wake = bg_waker_list_pop_claimed(&ch->recv_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->send_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->recv_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->send_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->recv_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->send_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->recv_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    has_wake = bg_waker_list_pop_claimed(&ch->send_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_full_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    bg_task_set_wait(ch->rt_handle, task_id, BAGUIO_WAIT_UNBOUNDED_RECV, ch_handle);
    bg_task_set_wait(ch->rt_handle, task_id, BAGUIO_WAIT_CHAN_RECV, ch_handle);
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
    bg_task_set_wait(ch->rt_handle, task_id, BAGUIO_WAIT_CHAN_SEND, ch_handle);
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

int64_t bg_chan_register_recv_select(uint64_t ch_handle, struct bg_select_set *sel, int64_t branch) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&ch->mu);
    if (ch->len > 0) {
        bg_mutex_unlock(&ch->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&ch->recv_wakers, sel, branch, 0);
    bg_mutex_unlock(&ch->mu);
    return 0;
}

int64_t bg_chan_register_send_select(uint64_t ch_handle, struct bg_select_set *sel, int64_t branch) {
    bg_chan_t *ch = (bg_chan_t *)(uintptr_t)ch_handle;
    if (!ch) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&ch->mu);
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    if (ch->len < ch->cap) {
        bg_mutex_unlock(&ch->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&ch->send_wakers, sel, branch, 0);
    bg_mutex_unlock(&ch->mu);
    return 0;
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
    if (bg_waker_list_pop_claimed(&n->wakers, &wake, BAGUIO_WAKE_READY)) {
        bg_mutex_unlock(&n->mu);
        bg_wake_node_claimed(n->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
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
    bg_task_set_wait(n->rt_handle, task_id, BAGUIO_WAIT_NOTIFY, n_handle);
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

int64_t bg_notify_register_select(uint64_t n_handle, struct bg_select_set *sel, int64_t branch) {
    bg_notify_t *n = (bg_notify_t *)(uintptr_t)n_handle;
    if (!n) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    bg_mutex_lock(&n->mu);
    if (n->notified) {
        if (bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY)) {
            n->notified = false;
            bg_mutex_unlock(&n->mu);
            return 1;
        }
        bg_mutex_unlock(&n->mu);
        return -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&n->wakers, sel, branch, 0);
    bg_mutex_unlock(&n->mu);
    return 0;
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
    bg_task_set_wait(s->rt_handle, task_id, BAGUIO_WAIT_SEMAPHORE, s_handle);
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
    bg_task_set_wait(b->rt_handle, task_id, BAGUIO_WAIT_BARRIER, b_handle);
    bg_mutex_unlock(&b->mu);
    return 0;
}

/* ==========================================================================
 * Unified Fair FIFO Lock Waiter Queue (shared by Async Mutex & Async RwLock)
 * ========================================================================== */

#define BG_LOCK_WAIT_BLOCKING 3u

typedef struct bg_lock_waiter {
    uint8_t                kind;       /* BG_WAKER_TASK / CORO / SELECT / BG_LOCK_WAIT_BLOCKING */
    bool                   is_writer;  /* RwLock: false=read, true=write */
    uint64_t               task_id;
    uint64_t               coro_coord;
    int64_t                coro_worker;
    int64_t                coro_slot;
    struct bg_select_set  *select_set;
    int64_t                select_branch;
    bg_cond_t             *block_cv;
    bool                   granted;
    struct bg_lock_waiter *next;
} bg_lock_waiter_t;

typedef struct {
    bg_lock_waiter_t *head;
    bg_lock_waiter_t *tail;
} bg_lock_queue_t;

static inline void bg_lock_q_init(bg_lock_queue_t *q) {
    q->head = q->tail = NULL;
}

static inline void bg_lock_q_push(bg_lock_queue_t *q, bg_lock_waiter_t *w) {
    w->next = NULL;
    if (q->tail) q->tail->next = w;
    else q->head = w;
    q->tail = w;
}

static inline bg_lock_waiter_t *bg_lock_q_pop(bg_lock_queue_t *q) {
    bg_lock_waiter_t *w = q->head;
    if (!w) return NULL;
    q->head = w->next;
    if (!q->head) q->tail = NULL;
    w->next = NULL;
    return w;
}

static inline void bg_lock_q_prune_dead_head(bg_lock_queue_t *q) {
    while (q->head && q->head->kind == BG_WAKER_SELECT &&
           bg_select_is_claimed(q->head->select_set)) {
        bg_lock_waiter_t *dead = bg_lock_q_pop(q);
        bg_select_unref(dead->select_set);
        free(dead);
    }
}

static inline void bg_lock_q_clear(bg_lock_queue_t *q) {
    bg_lock_waiter_t *w = q->head;
    while (w) {
        bg_lock_waiter_t *next = w->next;
        if (w->kind == BG_WAKER_SELECT && w->select_set) {
            bg_select_unref(w->select_set);
        }
        if (w->kind != BG_LOCK_WAIT_BLOCKING) {
            free(w);
        }
        w = next;
    }
    q->head = q->tail = NULL;
}

static inline void bg_lock_waiter_to_wake_list(bg_waker_list_t *dst, bg_lock_waiter_t *w) {
    bg_waker_node_t *n = (bg_waker_node_t *)malloc(sizeof(bg_waker_node_t));
    if (!n) abort();
    n->kind          = w->kind;
    n->task_id       = w->task_id;
    n->coro_coord    = w->coro_coord;
    n->coro_worker   = w->coro_worker;
    n->coro_slot     = w->coro_slot;
    n->select_set    = w->select_set;
    n->select_branch = w->select_branch;
    n->extra         = 0;
    n->next          = NULL;
    bg_waker_list_push_node(dst, n);
}

/* ==========================================================================
 * Sync Primitive 6: Async Mutex (Fair FIFO Queue with Ownership Handoff)
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bool            locked;
    bg_lock_queue_t waiters;
} bg_async_mutex_t;

uint64_t baguio_mutex_create(uint64_t rt_handle) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)calloc(1, sizeof(bg_async_mutex_t));
    if (!m) abort();
    m->rt_handle = rt_handle;
    bg_mutex_init(&m->mu);
    bg_lock_q_init(&m->waiters);
    return (uint64_t)(uintptr_t)m;
}

void baguio_mutex_destroy(uint64_t m_handle) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return;
    bg_lock_q_clear(&m->waiters);
    bg_mutex_destroy(&m->mu);
    free(m);
}

bool baguio_mutex_try_lock(uint64_t m_handle) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return false;
    bg_mutex_lock(&m->mu);
    if (!m->locked) {
        m->locked = true;
        bg_mutex_unlock(&m->mu);
        return true;
    }
    bg_mutex_unlock(&m->mu);
    return false;
}

void baguio_mutex_lock_blocking(uint64_t m_handle) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return;

    bg_mutex_lock(&m->mu);
    if (!m->locked) {
        m->locked = true;
        bg_mutex_unlock(&m->mu);
        return;
    }

    bg_cond_t local_cv;
    bg_cond_init(&local_cv);
    bg_lock_waiter_t w;
    memset(&w, 0, sizeof(w));
    w.kind     = BG_LOCK_WAIT_BLOCKING;
    w.block_cv = &local_cv;
    w.granted  = false;
    bg_lock_q_push(&m->waiters, &w);
    while (!w.granted) {
        bg_cond_wait(&local_cv, &m->mu);
    }
    bg_mutex_unlock(&m->mu);
    bg_cond_destroy(&local_cv);
}

void baguio_mutex_unlock(uint64_t m_handle, int64_t from_worker) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return;

    bg_waker_node_t wake;
    bool has_async_wake = false;

    bg_mutex_lock(&m->mu);
    bg_lock_waiter_t *w;
    bool handed_off = false;
    while ((w = bg_lock_q_pop(&m->waiters)) != NULL) {
        if (w->kind == BG_LOCK_WAIT_BLOCKING) {
            w->granted = true;
            bg_cond_signal(w->block_cv);
            handed_off = true;
            break;
        }
        if (w->kind == BG_WAKER_SELECT) {
            if (!bg_select_try_claim(w->select_set, w->select_branch, BAGUIO_WAKE_READY)) {
                bg_select_unref(w->select_set);
                free(w);
                continue;
            }
        }
        wake.kind          = w->kind;
        wake.task_id       = w->task_id;
        wake.coro_coord    = w->coro_coord;
        wake.coro_worker   = w->coro_worker;
        wake.coro_slot     = w->coro_slot;
        wake.select_set    = w->select_set;
        wake.select_branch = w->select_branch;
        wake.extra         = 0;
        wake.next          = NULL;
        free(w);
        has_async_wake = true;
        handed_off     = true;
        break;
    }
    if (!handed_off) {
        m->locked = false;
    }
    bg_mutex_unlock(&m->mu);

    if (has_async_wake) {
        bg_wake_node_claimed(m->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
}

/* Returns true if parked waiting; returns false if lock was immediately acquired! */
bool baguio_mutex_register_waker(uint64_t m_handle, uint64_t task_id) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return false;
    bg_mutex_lock(&m->mu);
    if (!m->locked) {
        m->locked = true;
        bg_mutex_unlock(&m->mu);
        return false;
    }
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind    = BG_WAKER_TASK;
    w->task_id = task_id;
    bg_lock_q_push(&m->waiters, w);
    bg_task_set_wait(m->rt_handle, task_id, BAGUIO_WAIT_MUTEX, m_handle);
    bg_mutex_unlock(&m->mu);
    return true;
}

int64_t baguio_mutex_register_coro_waker(uint64_t m_handle, uint64_t c_handle,
                                         int64_t worker_id, int64_t slot_id) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&m->mu);
    if (!m->locked) {
        m->locked = true;
        bg_mutex_unlock(&m->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind        = BG_WAKER_CORO;
    w->coro_coord  = c_handle;
    w->coro_worker = worker_id;
    w->coro_slot   = slot_id;
    bg_lock_q_push(&m->waiters, w);
    bg_mutex_unlock(&m->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t bg_mutex_register_select(uint64_t m_handle, struct bg_select_set *sel, int64_t branch) {
    bg_async_mutex_t *m = (bg_async_mutex_t *)(uintptr_t)m_handle;
    if (!m) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&m->mu);
    if (!m->locked) {
        if (bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY)) {
            m->locked = true;
            bg_mutex_unlock(&m->mu);
            return 1;
        }
        bg_mutex_unlock(&m->mu);
        return -1;
    }
    bg_select_ref(sel);
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind          = BG_WAKER_SELECT;
    w->select_set    = sel;
    w->select_branch = branch;
    bg_lock_q_push(&m->waiters, w);
    bg_mutex_unlock(&m->mu);
    return 0;
}

/* ==========================================================================
 * Sync Primitive 7: Async RwLock (Fair FIFO Preventing Writer Starvation)
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    int64_t         readers;
    bool            writer;
    bg_lock_queue_t waiters;
} bg_async_rwlock_t;

static void rw_grant_next_locked(bg_async_rwlock_t *rw, bg_waker_list_t *to_wake) {
    for (;;) {
        bg_lock_q_prune_dead_head(&rw->waiters);
        bg_lock_waiter_t *head = rw->waiters.head;
        if (!head) break;

        if (head->is_writer) {
            if (rw->readers > 0 || rw->writer) break;
            bg_lock_waiter_t *w = bg_lock_q_pop(&rw->waiters);
            if (w->kind == BG_WAKER_SELECT) {
                if (!bg_select_try_claim(w->select_set, w->select_branch, BAGUIO_WAKE_READY)) {
                    bg_select_unref(w->select_set);
                    free(w);
                    continue;
                }
            }
            rw->writer = true;
            if (w->kind == BG_LOCK_WAIT_BLOCKING) {
                w->granted = true;
                bg_cond_signal(w->block_cv);
            } else {
                bg_lock_waiter_to_wake_list(to_wake, w);
                free(w);
            }
            break;
        } else {
            if (rw->writer) break;
            bg_lock_waiter_t *w = bg_lock_q_pop(&rw->waiters);
            if (w->kind == BG_WAKER_SELECT) {
                if (!bg_select_try_claim(w->select_set, w->select_branch, BAGUIO_WAKE_READY)) {
                    bg_select_unref(w->select_set);
                    free(w);
                    continue;
                }
            }
            rw->readers++;
            if (w->kind == BG_LOCK_WAIT_BLOCKING) {
                w->granted = true;
                bg_cond_signal(w->block_cv);
            } else {
                bg_lock_waiter_to_wake_list(to_wake, w);
                free(w);
            }
            /* Keep waking consecutive leading readers until queue empty or writer reached. */
        }
    }
}

uint64_t baguio_rwlock_create(uint64_t rt_handle) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)calloc(1, sizeof(bg_async_rwlock_t));
    if (!rw) abort();
    rw->rt_handle = rt_handle;
    bg_mutex_init(&rw->mu);
    bg_lock_q_init(&rw->waiters);
    return (uint64_t)(uintptr_t)rw;
}

void baguio_rwlock_destroy(uint64_t rw_handle) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return;
    bg_lock_q_clear(&rw->waiters);
    bg_mutex_destroy(&rw->mu);
    free(rw);
}

bool baguio_rwlock_try_read(uint64_t rw_handle) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return false;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->waiters.head == NULL) {
        rw->readers++;
        bg_mutex_unlock(&rw->mu);
        return true;
    }
    bg_mutex_unlock(&rw->mu);
    return false;
}

bool baguio_rwlock_try_write(uint64_t rw_handle) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return false;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->readers == 0 && rw->waiters.head == NULL) {
        rw->writer = true;
        bg_mutex_unlock(&rw->mu);
        return true;
    }
    bg_mutex_unlock(&rw->mu);
    return false;
}

void baguio_rwlock_read_blocking(uint64_t rw_handle) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->waiters.head == NULL) {
        rw->readers++;
        bg_mutex_unlock(&rw->mu);
        return;
    }
    bg_cond_t local_cv;
    bg_cond_init(&local_cv);
    bg_lock_waiter_t w;
    memset(&w, 0, sizeof(w));
    w.kind      = BG_LOCK_WAIT_BLOCKING;
    w.is_writer = false;
    w.block_cv  = &local_cv;
    w.granted   = false;
    bg_lock_q_push(&rw->waiters, &w);
    while (!w.granted) {
        bg_cond_wait(&local_cv, &rw->mu);
    }
    bg_mutex_unlock(&rw->mu);
    bg_cond_destroy(&local_cv);
}

void baguio_rwlock_write_blocking(uint64_t rw_handle) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->readers == 0 && rw->waiters.head == NULL) {
        rw->writer = true;
        bg_mutex_unlock(&rw->mu);
        return;
    }
    bg_cond_t local_cv;
    bg_cond_init(&local_cv);
    bg_lock_waiter_t w;
    memset(&w, 0, sizeof(w));
    w.kind      = BG_LOCK_WAIT_BLOCKING;
    w.is_writer = true;
    w.block_cv  = &local_cv;
    w.granted   = false;
    bg_lock_q_push(&rw->waiters, &w);
    while (!w.granted) {
        bg_cond_wait(&local_cv, &rw->mu);
    }
    bg_mutex_unlock(&rw->mu);
    bg_cond_destroy(&local_cv);
}

void baguio_rwlock_read_unlock(uint64_t rw_handle, int64_t from_worker) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&rw->mu);
    if (rw->readers > 0) rw->readers--;
    if (rw->readers == 0) {
        rw_grant_next_locked(rw, &to_wake);
    }
    bg_mutex_unlock(&rw->mu);

    bg_wake_list_claimed(rw->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
}

void baguio_rwlock_write_unlock(uint64_t rw_handle, int64_t from_worker) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&rw->mu);
    rw->writer = false;
    rw_grant_next_locked(rw, &to_wake);
    bg_mutex_unlock(&rw->mu);

    bg_wake_list_claimed(rw->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
}

bool baguio_rwlock_register_read_waker(uint64_t rw_handle, uint64_t task_id) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return false;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->waiters.head == NULL) {
        rw->readers++;
        bg_mutex_unlock(&rw->mu);
        return false;
    }
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind      = BG_WAKER_TASK;
    w->is_writer = false;
    w->task_id   = task_id;
    bg_lock_q_push(&rw->waiters, w);
    bg_task_set_wait(rw->rt_handle, task_id, BAGUIO_WAIT_RWLOCK_READ, rw_handle);
    bg_mutex_unlock(&rw->mu);
    return true;
}

bool baguio_rwlock_register_write_waker(uint64_t rw_handle, uint64_t task_id) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return false;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->readers == 0 && rw->waiters.head == NULL) {
        rw->writer = true;
        bg_mutex_unlock(&rw->mu);
        return false;
    }
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind      = BG_WAKER_TASK;
    w->is_writer = true;
    w->task_id   = task_id;
    bg_lock_q_push(&rw->waiters, w);
    bg_task_set_wait(rw->rt_handle, task_id, BAGUIO_WAIT_RWLOCK_WRITE, rw_handle);
    bg_mutex_unlock(&rw->mu);
    return true;
}

int64_t baguio_rwlock_register_read_coro_waker(uint64_t rw_handle, uint64_t c_handle,
                                               int64_t worker_id, int64_t slot_id) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->waiters.head == NULL) {
        rw->readers++;
        bg_mutex_unlock(&rw->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind        = BG_WAKER_CORO;
    w->is_writer   = false;
    w->coro_coord  = c_handle;
    w->coro_worker = worker_id;
    w->coro_slot   = slot_id;
    bg_lock_q_push(&rw->waiters, w);
    bg_mutex_unlock(&rw->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t baguio_rwlock_register_write_coro_waker(uint64_t rw_handle, uint64_t c_handle,
                                                int64_t worker_id, int64_t slot_id) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->readers == 0 && rw->waiters.head == NULL) {
        rw->writer = true;
        bg_mutex_unlock(&rw->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind        = BG_WAKER_CORO;
    w->is_writer   = true;
    w->coro_coord  = c_handle;
    w->coro_worker = worker_id;
    w->coro_slot   = slot_id;
    bg_lock_q_push(&rw->waiters, w);
    bg_mutex_unlock(&rw->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t bg_rwlock_register_read_select(uint64_t rw_handle, struct bg_select_set *sel, int64_t branch) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->waiters.head == NULL) {
        if (bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY)) {
            rw->readers++;
            bg_mutex_unlock(&rw->mu);
            return 1;
        }
        bg_mutex_unlock(&rw->mu);
        return -1;
    }
    bg_select_ref(sel);
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind          = BG_WAKER_SELECT;
    w->is_writer     = false;
    w->select_set    = sel;
    w->select_branch = branch;
    bg_lock_q_push(&rw->waiters, w);
    bg_mutex_unlock(&rw->mu);
    return 0;
}

int64_t bg_rwlock_register_write_select(uint64_t rw_handle, struct bg_select_set *sel, int64_t branch) {
    bg_async_rwlock_t *rw = (bg_async_rwlock_t *)(uintptr_t)rw_handle;
    if (!rw) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&rw->mu);
    bg_lock_q_prune_dead_head(&rw->waiters);
    if (!rw->writer && rw->readers == 0 && rw->waiters.head == NULL) {
        if (bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY)) {
            rw->writer = true;
            bg_mutex_unlock(&rw->mu);
            return 1;
        }
        bg_mutex_unlock(&rw->mu);
        return -1;
    }
    bg_select_ref(sel);
    bg_lock_waiter_t *w = (bg_lock_waiter_t *)calloc(1, sizeof(bg_lock_waiter_t));
    if (!w) abort();
    w->kind          = BG_WAKER_SELECT;
    w->is_writer     = true;
    w->select_set    = sel;
    w->select_branch = branch;
    bg_lock_q_push(&rw->waiters, w);
    bg_mutex_unlock(&rw->mu);
    return 0;
}

/* ==========================================================================
 * Sync Primitive 8: Watch Channel (Single-Value Monotonic Version Broadcast)
 * ========================================================================== */

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    uint64_t        version;
    bool            closed;
    int64_t         raw_val;
    bg_buf_t        bytes_val;
    bg_waker_list_t wakers;
} bg_watch_t;

static bg_watch_t *watch_alloc(uint64_t rt_handle) {
    bg_watch_t *w = (bg_watch_t *)calloc(1, sizeof(bg_watch_t));
    if (!w) abort();
    w->rt_handle = rt_handle;
    w->version   = 1u;
    bg_mutex_init(&w->mu);
    bg_cond_init(&w->cv);
    bg_buf_init(&w->bytes_val);
    bg_waker_list_init(&w->wakers);
    return w;
}

uint64_t baguio_watch_create_raw(uint64_t rt_handle, int64_t init_val) {
    bg_watch_t *w = watch_alloc(rt_handle);
    w->raw_val = init_val;
    return (uint64_t)(uintptr_t)w;
}

uint64_t baguio_watch_create_bytes(uint64_t rt_handle, baguio_bytes_t init_data) {
    bg_watch_t *w = watch_alloc(rt_handle);
    bg_buf_set(&w->bytes_val, init_data.data, init_data.len);
    return (uint64_t)(uintptr_t)w;
}

void baguio_watch_destroy(uint64_t w_handle) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return;
    bg_buf_free(&w->bytes_val);
    bg_waker_list_clear(&w->wakers);
    bg_cond_destroy(&w->cv);
    bg_mutex_destroy(&w->mu);
    free(w);
}

bool baguio_watch_send_raw(uint64_t w_handle, int64_t from_worker, int64_t val) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return false;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&w->mu);
    if (w->closed) {
        bg_mutex_unlock(&w->mu);
        return false;
    }
    w->raw_val = val;
    w->version++;
    to_wake = w->wakers;
    bg_waker_list_init(&w->wakers);
    bg_cond_broadcast(&w->cv);
    bg_mutex_unlock(&w->mu);

    bg_wake_list(w->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return true;
}

bool baguio_watch_send_bytes(uint64_t w_handle, int64_t from_worker, baguio_bytes_t data) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return false;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&w->mu);
    if (w->closed) {
        bg_mutex_unlock(&w->mu);
        return false;
    }
    bg_buf_set(&w->bytes_val, data.data, data.len);
    w->version++;
    to_wake = w->wakers;
    bg_waker_list_init(&w->wakers);
    bg_cond_broadcast(&w->cv);
    bg_mutex_unlock(&w->mu);

    bg_wake_list(w->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return true;
}

void baguio_watch_close(uint64_t w_handle, int64_t from_worker) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&w->mu);
    w->closed = true;
    to_wake = w->wakers;
    bg_waker_list_init(&w->wakers);
    bg_cond_broadcast(&w->cv);
    bg_mutex_unlock(&w->mu);

    bg_wake_list(w->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_CLOSED);
}

bool baguio_watch_is_closed(uint64_t w_handle) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return true;
    bg_mutex_lock(&w->mu);
    bool c = w->closed;
    bg_mutex_unlock(&w->mu);
    return c;
}

uint64_t baguio_watch_version(uint64_t w_handle) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return 0;
    bg_mutex_lock(&w->mu);
    uint64_t v = w->version;
    bg_mutex_unlock(&w->mu);
    return v;
}

bool baguio_watch_borrow_raw(uint64_t w_handle, int64_t *val_out, uint64_t *ver_out) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return false;
    bg_mutex_lock(&w->mu);
    if (val_out) *val_out = w->raw_val;
    if (ver_out) *ver_out = w->version;
    bg_mutex_unlock(&w->mu);
    return true;
}

bool baguio_watch_borrow_bytes(uint64_t w_handle, gs_rref out, uint64_t *ver_out) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return false;
    bg_mutex_lock(&w->mu);
    if (w->bytes_val.len > 0) {
        gs_bld_append(out, bg_buf_ptr(&w->bytes_val), w->bytes_val.len);
    }
    if (ver_out) *ver_out = w->version;
    bg_mutex_unlock(&w->mu);
    return true;
}

bool baguio_watch_changed_blocking(uint64_t w_handle, uint64_t seen_version, uint64_t *new_ver_out) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return false;
    bg_mutex_lock(&w->mu);
    while (w->version == seen_version && !w->closed) {
        bg_cond_wait(&w->cv, &w->mu);
    }
    bool changed = (w->version != seen_version);
    if (new_ver_out) *new_ver_out = w->version;
    bg_mutex_unlock(&w->mu);
    return changed;
}

bool baguio_watch_register_waker(uint64_t w_handle, uint64_t seen_version, uint64_t task_id) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return false;
    bg_mutex_lock(&w->mu);
    if (w->version != seen_version || w->closed) {
        bg_mutex_unlock(&w->mu);
        return false;
    }
    bg_waker_list_push_task(&w->wakers, task_id, 0);
    bg_task_set_wait(w->rt_handle, task_id, BAGUIO_WAIT_WATCH, w_handle);
    bg_mutex_unlock(&w->mu);
    return true;
}

int64_t baguio_watch_register_coro_waker(uint64_t w_handle, uint64_t seen_version,
                                         uint64_t c_handle, int64_t worker_id, int64_t slot_id) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&w->mu);
    if (w->version != seen_version) {
        bg_mutex_unlock(&w->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    if (w->closed) {
        bg_mutex_unlock(&w->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    bg_waker_list_push_coro(&w->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&w->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t bg_watch_register_select(uint64_t w_handle, uint64_t seen_version,
                                 struct bg_select_set *sel, int64_t branch) {
    bg_watch_t *w = (bg_watch_t *)(uintptr_t)w_handle;
    if (!w) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&w->mu);
    if (w->version != seen_version) {
        bg_mutex_unlock(&w->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    if (w->closed) {
        bg_mutex_unlock(&w->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&w->wakers, sel, branch, 0);
    bg_mutex_unlock(&w->mu);
    return 0;
}

/* ==========================================================================
 * Sync Primitive 9: Broadcast Channel (Fixed Ring + Per-Receiver Cursor)
 * ========================================================================== */

typedef struct {
    int64_t  raw_val;
    bg_buf_t bytes_val;
    uint64_t seq;
} bg_bc_slot_t;

typedef struct {
    uint64_t        rt_handle;
    bg_mutex_t      mu;
    bg_cond_t       cv;
    bg_bc_slot_t   *ring;
    uint64_t        cap;
    uint64_t        tail_seq;
    bool            closed;
    bg_waker_list_t wakers;
} bg_broadcast_t;

uint64_t baguio_broadcast_create(uint64_t rt_handle, int64_t capacity) {
    if (capacity <= 0) capacity = 16;
    bg_broadcast_t *bc = (bg_broadcast_t *)calloc(1, sizeof(bg_broadcast_t));
    if (!bc) abort();
    bc->rt_handle = rt_handle;
    bc->cap       = (uint64_t)capacity;
    bc->ring      = (bg_bc_slot_t *)calloc((size_t)capacity, sizeof(bg_bc_slot_t));
    if (!bc->ring) abort();
    for (int64_t i = 0; i < capacity; i++) {
        bg_buf_init(&bc->ring[i].bytes_val);
    }
    bg_mutex_init(&bc->mu);
    bg_cond_init(&bc->cv);
    bg_waker_list_init(&bc->wakers);
    return (uint64_t)(uintptr_t)bc;
}

void baguio_broadcast_destroy(uint64_t bc_handle) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return;
    for (uint64_t i = 0; i < bc->cap; i++) {
        bg_buf_free(&bc->ring[i].bytes_val);
    }
    free(bc->ring);
    bg_waker_list_clear(&bc->wakers);
    bg_cond_destroy(&bc->cv);
    bg_mutex_destroy(&bc->mu);
    free(bc);
}

void baguio_broadcast_close(uint64_t bc_handle, int64_t from_worker) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&bc->mu);
    bc->closed = true;
    to_wake = bc->wakers;
    bg_waker_list_init(&bc->wakers);
    bg_cond_broadcast(&bc->cv);
    bg_mutex_unlock(&bc->mu);

    bg_wake_list(bc->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_CLOSED);
}

bool baguio_broadcast_is_closed(uint64_t bc_handle) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return true;
    bg_mutex_lock(&bc->mu);
    bool c = bc->closed;
    bg_mutex_unlock(&bc->mu);
    return c;
}

uint64_t baguio_broadcast_subscribe(uint64_t bc_handle) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return 0;
    bg_mutex_lock(&bc->mu);
    uint64_t seq = bc->tail_seq;
    bg_mutex_unlock(&bc->mu);
    return seq;
}

int64_t baguio_broadcast_send_raw(uint64_t bc_handle, int64_t from_worker, int64_t val) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CH_CLOSED;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&bc->mu);
    if (bc->closed) {
        bg_mutex_unlock(&bc->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_bc_slot_t *slot = &bc->ring[bc->tail_seq % bc->cap];
    slot->raw_val = val;
    slot->seq     = bc->tail_seq;
    bc->tail_seq++;
    to_wake = bc->wakers;
    bg_waker_list_init(&bc->wakers);
    bg_cond_broadcast(&bc->cv);
    bg_mutex_unlock(&bc->mu);

    bg_wake_list(bc->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return BAGUIO_CH_OK;
}

int64_t baguio_broadcast_send_bytes(uint64_t bc_handle, int64_t from_worker, baguio_bytes_t data) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CH_CLOSED;
    bg_waker_list_t to_wake;
    bg_waker_list_init(&to_wake);

    bg_mutex_lock(&bc->mu);
    if (bc->closed) {
        bg_mutex_unlock(&bc->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_bc_slot_t *slot = &bc->ring[bc->tail_seq % bc->cap];
    bg_buf_set(&slot->bytes_val, data.data, data.len);
    slot->seq = bc->tail_seq;
    bc->tail_seq++;
    to_wake = bc->wakers;
    bg_waker_list_init(&bc->wakers);
    bg_cond_broadcast(&bc->cv);
    bg_mutex_unlock(&bc->mu);

    bg_wake_list(bc->rt_handle, from_worker, &to_wake, BAGUIO_WAKE_READY);
    return BAGUIO_CH_OK;
}

static int64_t bc_try_recv_locked(bg_broadcast_t *bc, uint64_t *next_seq_inout,
                                  int64_t *val_out, gs_rref bytes_out, bool want_bytes,
                                  int64_t *lagged_out) {
    uint64_t seq = next_seq_inout ? *next_seq_inout : 0;
    uint64_t oldest = (bc->tail_seq > bc->cap) ? (bc->tail_seq - bc->cap) : 0;

    if (seq < oldest) {
        if (lagged_out) *lagged_out = (int64_t)(oldest - seq);
        if (next_seq_inout) *next_seq_inout = oldest;
        return BAGUIO_CH_LAGGED;
    }
    if (seq < bc->tail_seq) {
        bg_bc_slot_t *slot = &bc->ring[seq % bc->cap];
        if (want_bytes) {
            if (slot->bytes_val.len > 0) {
                gs_bld_append(bytes_out, bg_buf_ptr(&slot->bytes_val), slot->bytes_val.len);
            }
        } else if (val_out) {
            *val_out = slot->raw_val;
        }
        if (next_seq_inout) *next_seq_inout = seq + 1;
        if (lagged_out) *lagged_out = 0;
        return BAGUIO_CH_OK;
    }
    if (lagged_out) *lagged_out = 0;
    return bc->closed ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
}

int64_t baguio_broadcast_try_recv_raw(uint64_t bc_handle, uint64_t *next_seq_inout,
                                      int64_t *val_out, int64_t *lagged_out) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&bc->mu);
    int64_t rc = bc_try_recv_locked(bc, next_seq_inout, val_out, (gs_rref){0}, false, lagged_out);
    bg_mutex_unlock(&bc->mu);
    return rc;
}

int64_t baguio_broadcast_try_recv_bytes(uint64_t bc_handle, uint64_t *next_seq_inout,
                                        gs_rref out, int64_t *lagged_out) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&bc->mu);
    int64_t rc = bc_try_recv_locked(bc, next_seq_inout, NULL, out, true, lagged_out);
    bg_mutex_unlock(&bc->mu);
    return rc;
}

int64_t baguio_broadcast_recv_blocking_raw(uint64_t bc_handle, uint64_t *next_seq_inout,
                                           int64_t *val_out, int64_t *lagged_out) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&bc->mu);
    uint64_t seq = next_seq_inout ? *next_seq_inout : 0;
    while (seq >= bc->tail_seq && !bc->closed) {
        bg_cond_wait(&bc->cv, &bc->mu);
    }
    int64_t rc = bc_try_recv_locked(bc, next_seq_inout, val_out, (gs_rref){0}, false, lagged_out);
    bg_mutex_unlock(&bc->mu);
    return rc;
}

int64_t baguio_broadcast_recv_blocking_bytes(uint64_t bc_handle, uint64_t *next_seq_inout,
                                             gs_rref out, int64_t *lagged_out) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&bc->mu);
    uint64_t seq = next_seq_inout ? *next_seq_inout : 0;
    while (seq >= bc->tail_seq && !bc->closed) {
        bg_cond_wait(&bc->cv, &bc->mu);
    }
    int64_t rc = bc_try_recv_locked(bc, next_seq_inout, NULL, out, true, lagged_out);
    bg_mutex_unlock(&bc->mu);
    return rc;
}

bool baguio_broadcast_register_waker(uint64_t bc_handle, uint64_t next_seq, uint64_t task_id) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return false;
    bg_mutex_lock(&bc->mu);
    if (next_seq < bc->tail_seq || bc->closed) {
        bg_mutex_unlock(&bc->mu);
        return false;
    }
    bg_waker_list_push_task(&bc->wakers, task_id, 0);
    bg_task_set_wait(bc->rt_handle, task_id, BAGUIO_WAIT_BROADCAST, bc_handle);
    bg_mutex_unlock(&bc->mu);
    return true;
}

int64_t baguio_broadcast_register_coro_waker(uint64_t bc_handle, uint64_t next_seq,
                                             uint64_t c_handle, int64_t worker_id, int64_t slot_id) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return BAGUIO_CORO_WAIT_CLOSED;
    bg_mutex_lock(&bc->mu);
    if (next_seq < bc->tail_seq) {
        bg_mutex_unlock(&bc->mu);
        return BAGUIO_CORO_WAIT_READY;
    }
    if (bc->closed) {
        bg_mutex_unlock(&bc->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    bg_waker_list_push_coro(&bc->wakers, c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&bc->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t bg_broadcast_register_select(uint64_t bc_handle, uint64_t next_seq,
                                     struct bg_select_set *sel, int64_t branch) {
    bg_broadcast_t *bc = (bg_broadcast_t *)(uintptr_t)bc_handle;
    if (!bc) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&bc->mu);
    if (next_seq < bc->tail_seq) {
        bg_mutex_unlock(&bc->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    if (bc->closed) {
        bg_mutex_unlock(&bc->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&bc->wakers, sel, branch, 0);
    bg_mutex_unlock(&bc->mu);
    return 0;
}

/* ==========================================================================
 * Sync Primitive 10: Unbounded MPSC Channel (32-item Segmented Chunk Queue)
 * ========================================================================== */

#define BG_MPSC_CHUNK_SIZE 32

typedef struct bg_mpsc_chunk {
    bg_chan_slot_t        items[BG_MPSC_CHUNK_SIZE];
    int                   head;
    int                   tail;
    struct bg_mpsc_chunk *next;
} bg_mpsc_chunk_t;

typedef struct {
    uint64_t         rt_handle;
    bg_mutex_t       mu;
    bg_cond_t        not_empty_cv;
    bg_mpsc_chunk_t *head;
    bg_mpsc_chunk_t *tail;
    bg_mpsc_chunk_t *spare; /* 1-chunk cache avoids malloc churn in steady state */
    int64_t          len;
    bool             closed;
    bg_waker_list_t  recv_wakers;
} bg_unbounded_t;

static bg_mpsc_chunk_t *mpsc_alloc_chunk_locked(bg_unbounded_t *ch) {
    bg_mpsc_chunk_t *c = ch->spare;
    if (c) {
        ch->spare = NULL;
        c->head = 0;
        c->tail = 0;
        c->next = NULL;
        return c;
    }
    c = (bg_mpsc_chunk_t *)calloc(1, sizeof(bg_mpsc_chunk_t));
    if (!c) abort();
    for (int i = 0; i < BG_MPSC_CHUNK_SIZE; i++) {
        bg_buf_init(&c->items[i].bytes_val);
    }
    return c;
}

static void mpsc_free_chunk_locked(bg_unbounded_t *ch, bg_mpsc_chunk_t *c) {
    if (!ch->spare) {
        for (int i = 0; i < BG_MPSC_CHUNK_SIZE; i++) {
            bg_buf_reset_retain(&c->items[i].bytes_val);
        }
        c->head = 0;
        c->tail = 0;
        c->next = NULL;
        ch->spare = c;
        return;
    }
    for (int i = 0; i < BG_MPSC_CHUNK_SIZE; i++) {
        bg_buf_free(&c->items[i].bytes_val);
    }
    free(c);
}

uint64_t baguio_unbounded_create(uint64_t rt_handle) {
    bg_unbounded_t *ch = (bg_unbounded_t *)calloc(1, sizeof(bg_unbounded_t));
    if (!ch) abort();
    ch->rt_handle = rt_handle;
    bg_mutex_init(&ch->mu);
    bg_cond_init(&ch->not_empty_cv);
    bg_waker_list_init(&ch->recv_wakers);
    return (uint64_t)(uintptr_t)ch;
}

void baguio_unbounded_destroy(uint64_t ch_handle) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return;
    bg_mpsc_chunk_t *c = ch->head;
    while (c) {
        bg_mpsc_chunk_t *next = c->next;
        for (int i = 0; i < BG_MPSC_CHUNK_SIZE; i++) {
            bg_buf_free(&c->items[i].bytes_val);
        }
        free(c);
        c = next;
    }
    if (ch->spare) {
        for (int i = 0; i < BG_MPSC_CHUNK_SIZE; i++) {
            bg_buf_free(&ch->spare->items[i].bytes_val);
        }
        free(ch->spare);
    }
    bg_waker_list_clear(&ch->recv_wakers);
    bg_cond_destroy(&ch->not_empty_cv);
    bg_mutex_destroy(&ch->mu);
    free(ch);
}

void baguio_unbounded_close(uint64_t ch_handle, int64_t from_worker) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return;
    bg_waker_list_t r_wakers;
    bg_mutex_lock(&ch->mu);
    ch->closed = true;
    r_wakers = ch->recv_wakers;
    bg_waker_list_init(&ch->recv_wakers);
    bg_cond_broadcast(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    bg_wake_list(ch->rt_handle, from_worker, &r_wakers, BAGUIO_WAKE_CLOSED);
}

bool baguio_unbounded_is_closed(uint64_t ch_handle) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return true;
    bg_mutex_lock(&ch->mu);
    bool c = ch->closed;
    bg_mutex_unlock(&ch->mu);
    return c;
}

int64_t baguio_unbounded_len(uint64_t ch_handle) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return 0;
    bg_mutex_lock(&ch->mu);
    int64_t l = ch->len;
    bg_mutex_unlock(&ch->mu);
    return l;
}

static bg_chan_slot_t *mpsc_push_slot_locked(bg_unbounded_t *ch) {
    if (!ch->tail || ch->tail->tail >= BG_MPSC_CHUNK_SIZE) {
        bg_mpsc_chunk_t *nc = mpsc_alloc_chunk_locked(ch);
        if (ch->tail) ch->tail->next = nc;
        else ch->head = nc;
        ch->tail = nc;
    }
    bg_chan_slot_t *slot = &ch->tail->items[ch->tail->tail++];
    ch->len++;
    return slot;
}

static void mpsc_pop_advance_locked(bg_unbounded_t *ch) {
    ch->head->head++;
    ch->len--;
    if (ch->head->head >= ch->head->tail) {
        bg_mpsc_chunk_t *old = ch->head;
        ch->head = old->next;
        if (!ch->head) ch->tail = NULL;
        mpsc_free_chunk_locked(ch, old);
    }
}

int64_t baguio_unbounded_send_raw(uint64_t ch_handle, int64_t from_worker, int64_t val) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_chan_slot_t *slot = mpsc_push_slot_locked(ch);
    slot->raw_val = val;
    has_wake = bg_waker_list_pop_claimed(&ch->recv_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_unbounded_send_bytes(uint64_t ch_handle, int64_t from_worker, baguio_bytes_t data) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_waker_node_t wake;
    bool has_wake = false;

    bg_mutex_lock(&ch->mu);
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_chan_slot_t *slot = mpsc_push_slot_locked(ch);
    bg_buf_set(&slot->bytes_val, data.data, data.len);
    has_wake = bg_waker_list_pop_claimed(&ch->recv_wakers, &wake, BAGUIO_WAKE_READY);
    bg_cond_signal(&ch->not_empty_cv);
    bg_mutex_unlock(&ch->mu);

    if (has_wake) {
        bg_wake_node_claimed(ch->rt_handle, from_worker, &wake, BAGUIO_WAKE_READY);
    }
    return BAGUIO_CH_OK;
}

int64_t baguio_unbounded_try_recv_raw(uint64_t ch_handle, int64_t *val_out) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&ch->mu);
    if (ch->len == 0) {
        int64_t st = ch->closed ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
        bg_mutex_unlock(&ch->mu);
        return st;
    }
    if (val_out) *val_out = ch->head->items[ch->head->head].raw_val;
    mpsc_pop_advance_locked(ch);
    bg_mutex_unlock(&ch->mu);
    return BAGUIO_CH_OK;
}

int64_t baguio_unbounded_try_recv_bytes(uint64_t ch_handle, gs_rref out) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&ch->mu);
    if (ch->len == 0) {
        int64_t st = ch->closed ? BAGUIO_CH_CLOSED : BAGUIO_CH_EMPTY;
        bg_mutex_unlock(&ch->mu);
        return st;
    }
    bg_buf_t *slot = &ch->head->items[ch->head->head].bytes_val;
    if (slot->len > 0) {
        gs_bld_append(out, bg_buf_ptr(slot), slot->len);
    }
    slot->len = 0;
    mpsc_pop_advance_locked(ch);
    bg_mutex_unlock(&ch->mu);
    return BAGUIO_CH_OK;
}

int64_t baguio_unbounded_recv_blocking_raw(uint64_t ch_handle, int64_t *val_out) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&ch->mu);
    while (ch->len == 0 && !ch->closed) {
        bg_cond_wait(&ch->not_empty_cv, &ch->mu);
    }
    if (ch->len == 0) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    if (val_out) *val_out = ch->head->items[ch->head->head].raw_val;
    mpsc_pop_advance_locked(ch);
    bg_mutex_unlock(&ch->mu);
    return BAGUIO_CH_OK;
}

int64_t baguio_unbounded_recv_blocking_bytes(uint64_t ch_handle, gs_rref out) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return BAGUIO_CH_CLOSED;
    bg_mutex_lock(&ch->mu);
    while (ch->len == 0 && !ch->closed) {
        bg_cond_wait(&ch->not_empty_cv, &ch->mu);
    }
    if (ch->len == 0) {
        bg_mutex_unlock(&ch->mu);
        return BAGUIO_CH_CLOSED;
    }
    bg_buf_t *slot = &ch->head->items[ch->head->head].bytes_val;
    if (slot->len > 0) {
        gs_bld_append(out, bg_buf_ptr(slot), slot->len);
    }
    slot->len = 0;
    mpsc_pop_advance_locked(ch);
    bg_mutex_unlock(&ch->mu);
    return BAGUIO_CH_OK;
}

bool baguio_unbounded_register_recv_waker(uint64_t ch_handle, uint64_t task_id) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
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

int64_t baguio_unbounded_register_recv_coro_waker(uint64_t ch_handle, uint64_t c_handle,
                                                  int64_t worker_id, int64_t slot_id) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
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

int64_t bg_unbounded_register_recv_select(uint64_t ch_handle, struct bg_select_set *sel, int64_t branch) {
    bg_unbounded_t *ch = (bg_unbounded_t *)(uintptr_t)ch_handle;
    if (!ch) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    bg_mutex_lock(&ch->mu);
    if (ch->len > 0) {
        bg_mutex_unlock(&ch->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    if (ch->closed) {
        bg_mutex_unlock(&ch->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(&ch->recv_wakers, sel, branch, 0);
    bg_mutex_unlock(&ch->mu);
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
    int64_t                        num_workers;
    bg_mutex_t                     mu;
    bg_cond_t                      idle_cv;
    bg_coro_worker_t              *workers;
    _Atomic(struct bg_io_driver *) io_driver;
    int64_t                        io_driver_worker; /* protected by mu, -1 if none */
    _Atomic int64_t                in_flight;
    _Atomic int64_t                parked_workers;
    _Atomic int64_t                handoff_pending;
    _Atomic int64_t                total_steals;
    _Atomic int64_t                total_polls;
    _Atomic int64_t                total_parks;
    _Atomic int64_t                total_wakes;
    _Atomic bool                   shutdown;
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
    atomic_init(&c->io_driver, NULL);
    c->io_driver_worker = -1;
    return (uint64_t)(uintptr_t)c;
}

uint64_t baguio_coro_io_driver(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return 0;
    struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
    if (drv) return (uint64_t)(uintptr_t)drv;

    bg_mutex_lock(&c->mu);
    drv = atomic_load_explicit(&c->io_driver, memory_order_relaxed);
    if (!drv) {
        drv = bg_io_driver_create(0);
        atomic_store_explicit(&c->io_driver, drv, memory_order_release);
        for (int64_t i = 0; i < c->num_workers; i++) {
            if (c->workers[i].parked) {
                bg_cond_signal(&c->workers[i].cv);
                break;
            }
        }
    }
    bg_mutex_unlock(&c->mu);
    return (uint64_t)(uintptr_t)drv;
}

int64_t baguio_coro_io_poll(uint64_t c_handle, int64_t worker_id) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return 0;
    struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
    if (!drv || !bg_io_driver_try_acquire_lease(drv)) return 0;
    int64_t n = bg_io_driver_turn(drv, 0, worker_id);
    bg_io_driver_release_lease(drv);
    return n;
}

void baguio_coro_coord_destroy(uint64_t c_handle) {
    bg_coro_coord_t *c = (bg_coro_coord_t *)(uintptr_t)c_handle;
    if (!c) return;
    struct bg_io_driver *drv = atomic_exchange_explicit(&c->io_driver, NULL, memory_order_acq_rel);
    if (drv) {
        bg_io_driver_destroy(drv);
    }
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
            if (c->io_driver_worker >= 0) {
                struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
                if (drv) bg_io_driver_wake(drv);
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
            if (i == c->io_driver_worker) {
                struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
                if (drv) bg_io_driver_wake(drv);
            } else {
                bg_cond_signal(&c->workers[i].cv);
            }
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
    if (worker_id == c->io_driver_worker) {
        struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
        if (drv) bg_io_driver_wake(drv);
    } else {
        bg_cond_signal(&w->cv);
    }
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

    struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
    if (drv && c->io_driver_worker < 0 && bg_io_driver_try_acquire_lease(drv)) {
        c->io_driver_worker = worker_id;
        int64_t timeout_ms = -1;
        if (next_deadline_ns > 0) {
            int64_t diff = next_deadline_ns - baguio_clock_ns();
            if (diff <= 0) {
                timeout_ms = 0;
            } else {
                timeout_ms = (diff + 999999LL) / 1000000LL;
                if (timeout_ms < 1) timeout_ms = 1;
            }
        }
        bg_mutex_unlock(&c->mu);
        int64_t io_events = bg_io_driver_turn(drv, timeout_ms, worker_id);
        bg_mutex_lock(&c->mu);
        c->io_driver_worker = -1;
        bg_io_driver_release_lease(drv);
        if (io_events > 0 || w->woken_len > 0 ||
            atomic_load_explicit(&c->handoff_pending, memory_order_acquire) > 0) {
            for (int64_t i = 0; i < c->num_workers; i++) {
                if (i != worker_id && c->workers[i].parked) {
                    bg_cond_signal(&c->workers[i].cv);
                    break;
                }
            }
        }
    } else if (next_deadline_ns > 0) {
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
    if (c->io_driver_worker >= 0) {
        struct bg_io_driver *drv = atomic_load_explicit(&c->io_driver, memory_order_acquire);
        if (drv) bg_io_driver_wake(drv);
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
