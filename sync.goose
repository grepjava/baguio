// baguio/sync.goose — Task-aware synchronization primitives mirroring tokio::sync:
// Oneshot, bounded Channel (MPMC/MPSC), Notify, Semaphore, and Barrier.
namespace baguio;

import std;
import .runtime;

// ============================================================================
// Flat Handle Types (safe to copy across threads & into task structs)
// ============================================================================

struct Oneshot   { handle: u64 = 0 }
struct Channel   { handle: u64 = 0 }
struct Notify    { handle: u64 = 0 }
struct Semaphore { handle: u64 = 0 }
struct Barrier   { handle: u64 = 0 }

// ============================================================================
// Native FFI Bindings
// ============================================================================

// Oneshot
extern fn baguio_oneshot_create(rt_handle: u64) -> u64;
extern fn baguio_oneshot_destroy(os_handle: u64);
extern fn baguio_oneshot_send_raw(os_handle: u64, from_worker: i64, val: i64) -> bool;
extern fn baguio_oneshot_send_bytes(os_handle: u64, from_worker: i64, data: const u8[:]) -> bool;
extern fn baguio_oneshot_close(os_handle: u64, from_worker: i64);
extern fn baguio_oneshot_try_recv_raw(os_handle: u64, val_out: i64&) -> i64;
extern fn baguio_oneshot_try_recv_bytes(os_handle: u64, out: u8[>..]&) -> i64;
extern fn baguio_oneshot_recv_blocking_raw(os_handle: u64, val_out: i64&) -> i64;
extern fn baguio_oneshot_recv_blocking_bytes(os_handle: u64, out: u8[>..]&) -> i64;
extern fn baguio_oneshot_register_waker(os_handle: u64, task_id: u64) -> bool;

// Channel
extern fn baguio_chan_create(rt_handle: u64, capacity: i64) -> u64;
extern fn baguio_chan_destroy(ch_handle: u64);
extern fn baguio_chan_close(ch_handle: u64, from_worker: i64);
extern fn baguio_chan_is_closed(ch_handle: u64) -> bool;
extern fn baguio_chan_len(ch_handle: u64) -> i64;
extern fn baguio_chan_capacity(ch_handle: u64) -> i64;
extern fn baguio_chan_try_send_raw(ch_handle: u64, from_worker: i64, val: i64) -> i64;
extern fn baguio_chan_try_recv_raw(ch_handle: u64, from_worker: i64, val_out: i64&) -> i64;
extern fn baguio_chan_send_blocking_raw(ch_handle: u64, from_worker: i64, val: i64) -> i64;
extern fn baguio_chan_recv_blocking_raw(ch_handle: u64, from_worker: i64, val_out: i64&) -> i64;
extern fn baguio_chan_try_send_bytes(ch_handle: u64, from_worker: i64, data: const u8[:]) -> i64;
extern fn baguio_chan_try_recv_bytes(ch_handle: u64, from_worker: i64, out: u8[>..]&) -> i64;
extern fn baguio_chan_send_blocking_bytes(ch_handle: u64, from_worker: i64, data: const u8[:]) -> i64;
extern fn baguio_chan_recv_blocking_bytes(ch_handle: u64, from_worker: i64, out: u8[>..]&) -> i64;
extern fn baguio_chan_register_recv_waker(ch_handle: u64, task_id: u64) -> bool;
extern fn baguio_chan_register_send_waker(ch_handle: u64, task_id: u64) -> bool;

// Notify
extern fn baguio_notify_create(rt_handle: u64) -> u64;
extern fn baguio_notify_destroy(n_handle: u64);
extern fn baguio_notify_one(n_handle: u64, from_worker: i64);
extern fn baguio_notify_waiters(n_handle: u64, from_worker: i64);
extern fn baguio_notify_try_consume(n_handle: u64) -> bool;
extern fn baguio_notify_has_permit(n_handle: u64) -> bool;
extern fn baguio_notify_register_waker(n_handle: u64, task_id: u64) -> bool;
extern fn baguio_notify_wait_blocking(n_handle: u64);

// Semaphore
extern fn baguio_sem_create(rt_handle: u64, initial_permits: i64) -> u64;
extern fn baguio_sem_destroy(s_handle: u64);
extern fn baguio_sem_close(s_handle: u64, from_worker: i64);
extern fn baguio_sem_available(s_handle: u64) -> i64;
extern fn baguio_sem_try_acquire(s_handle: u64, permits: i64) -> bool;
extern fn baguio_sem_acquire_blocking(s_handle: u64, permits: i64) -> bool;
extern fn baguio_sem_register_waker(s_handle: u64, task_id: u64, permits: i64) -> bool;
extern fn baguio_sem_release(s_handle: u64, from_worker: i64, permits: i64);

// Barrier
extern fn baguio_barrier_create(rt_handle: u64, parties: i64) -> u64;
extern fn baguio_barrier_destroy(b_handle: u64);
extern fn baguio_barrier_wait_blocking(b_handle: u64) -> bool;
extern fn baguio_barrier_arrive_async(b_handle: u64, from_worker: i64, task_id: u64) -> i64;

// ============================================================================
// Oneshot
// ============================================================================

fn oneshot_new(rt: Runtime) -> Oneshot { Oneshot { handle: baguio_oneshot_create(rt.handle) } }
fn oneshot_new() -> Oneshot { Oneshot { handle: baguio_oneshot_create(0) } }
fn destroy(o: Oneshot) { baguio_oneshot_destroy(o.handle); }
fn close(o: Oneshot) { baguio_oneshot_close(o.handle, -1); }
fn close(o: Oneshot, ctx: WorkerContext) { baguio_oneshot_close(o.handle, ctx.worker_id); }

fn send_raw(o: Oneshot, val: i64) -> bool { baguio_oneshot_send_raw(o.handle, -1, val) }
fn send_raw(o: Oneshot, ctx: WorkerContext, val: i64) -> bool { baguio_oneshot_send_raw(o.handle, ctx.worker_id, val) }

fn send<T>(o: Oneshot, val: T) -> bool {
    let b = encode_value(val);
    return baguio_oneshot_send_bytes(o.handle, -1, b[..]);
}

fn send<T>(o: Oneshot, ctx: WorkerContext, val: T) -> bool {
    let b = encode_value(val);
    return baguio_oneshot_send_bytes(o.handle, ctx.worker_id, b[..]);
}

fn try_recv_raw(o: Oneshot) -> i64, i64 {
    var v: i64 = 0;
    let st = baguio_oneshot_try_recv_raw(o.handle, v);
    return v, st;
}

fn recv_blocking_raw(o: Oneshot) -> i64, bool {
    var v: i64 = 0;
    let st = baguio_oneshot_recv_blocking_raw(o.handle, v);
    return v, st == CH_OK;
}

fn try_recv<T>(o: Oneshot) -> T, i64 {
    var buf: u8[>..] = [];
    let st = baguio_oneshot_try_recv_bytes(o.handle, buf);
    if st != CH_OK { return default<T>(), st; }
    let v, ok = decode_value<T>(buf[..]);
    if !ok { return default<T>(), CH_CLOSED; }
    return v, CH_OK;
}

fn recv_blocking<T>(o: Oneshot) -> T, bool {
    var buf: u8[>..] = [];
    let st = baguio_oneshot_recv_blocking_bytes(o.handle, buf);
    if st != CH_OK { return default<T>(), false; }
    return decode_value<T>(buf[..]);
}

fn watch(o: Oneshot, ctx: WorkerContext) -> bool {
    return baguio_oneshot_register_waker(o.handle, ctx.task_id);
}

// ============================================================================
// Bounded Channel (MPMC / MPSC)
// ============================================================================

fn channel_new(rt: Runtime, capacity: i64) -> Channel {
    Channel { handle: baguio_chan_create(rt.handle, capacity) }
}
fn channel_new(capacity: i64) -> Channel {
    Channel { handle: baguio_chan_create(0, capacity) }
}
fn destroy(ch: Channel) { baguio_chan_destroy(ch.handle); }
fn close(ch: Channel) { baguio_chan_close(ch.handle, -1); }
fn close(ch: Channel, ctx: WorkerContext) { baguio_chan_close(ch.handle, ctx.worker_id); }
fn is_closed(ch: Channel) -> bool { baguio_chan_is_closed(ch.handle) }
fn chan_len(ch: Channel) -> i64 { baguio_chan_len(ch.handle) }
fn chan_cap(ch: Channel) -> i64 { baguio_chan_capacity(ch.handle) }

fn try_send_raw(ch: Channel, val: i64) -> i64 { baguio_chan_try_send_raw(ch.handle, -1, val) }
fn try_send_raw(ch: Channel, ctx: WorkerContext, val: i64) -> i64 { baguio_chan_try_send_raw(ch.handle, ctx.worker_id, val) }

fn send_blocking_raw(ch: Channel, val: i64) -> bool {
    return baguio_chan_send_blocking_raw(ch.handle, -1, val) == CH_OK;
}

fn try_recv_raw(ch: Channel) -> i64, i64 {
    var v: i64 = 0;
    let st = baguio_chan_try_recv_raw(ch.handle, -1, v);
    return v, st;
}

fn try_recv_raw(ch: Channel, ctx: WorkerContext) -> i64, i64 {
    var v: i64 = 0;
    let st = baguio_chan_try_recv_raw(ch.handle, ctx.worker_id, v);
    return v, st;
}

fn recv_blocking_raw(ch: Channel) -> i64, bool {
    var v: i64 = 0;
    let st = baguio_chan_recv_blocking_raw(ch.handle, -1, v);
    return v, st == CH_OK;
}

fn try_send<T>(ch: Channel, val: T) -> i64 {
    let b = encode_value(val);
    return baguio_chan_try_send_bytes(ch.handle, -1, b[..]);
}

fn try_send<T>(ch: Channel, ctx: WorkerContext, val: T) -> i64 {
    let b = encode_value(val);
    return baguio_chan_try_send_bytes(ch.handle, ctx.worker_id, b[..]);
}

fn send_blocking<T>(ch: Channel, val: T) -> bool {
    let b = encode_value(val);
    return baguio_chan_send_blocking_bytes(ch.handle, -1, b[..]) == CH_OK;
}

fn try_recv<T>(ch: Channel) -> T, i64 {
    var buf: u8[>..] = [];
    let st = baguio_chan_try_recv_bytes(ch.handle, -1, buf);
    if st != CH_OK { return default<T>(), st; }
    let v, ok = decode_value<T>(buf[..]);
    if !ok { return default<T>(), CH_CLOSED; }
    return v, CH_OK;
}

fn try_recv<T>(ch: Channel, ctx: WorkerContext) -> T, i64 {
    var buf: u8[>..] = [];
    let st = baguio_chan_try_recv_bytes(ch.handle, ctx.worker_id, buf);
    if st != CH_OK { return default<T>(), st; }
    let v, ok = decode_value<T>(buf[..]);
    if !ok { return default<T>(), CH_CLOSED; }
    return v, CH_OK;
}

fn recv_blocking<T>(ch: Channel) -> T, bool {
    var buf: u8[>..] = [];
    let st = baguio_chan_recv_blocking_bytes(ch.handle, -1, buf);
    if st != CH_OK { return default<T>(), false; }
    return decode_value<T>(buf[..]);
}

fn watch_recv(ch: Channel, ctx: WorkerContext) -> bool {
    return baguio_chan_register_recv_waker(ch.handle, ctx.task_id);
}

fn watch_send(ch: Channel, ctx: WorkerContext) -> bool {
    return baguio_chan_register_send_waker(ch.handle, ctx.task_id);
}

// ============================================================================
// Notify
// ============================================================================

fn notify_new(rt: Runtime) -> Notify { Notify { handle: baguio_notify_create(rt.handle) } }
fn notify_new() -> Notify { Notify { handle: baguio_notify_create(0) } }
fn destroy(n: Notify) { baguio_notify_destroy(n.handle); }
fn notify_one(n: Notify) { baguio_notify_one(n.handle, -1); }
fn notify_one(n: Notify, ctx: WorkerContext) { baguio_notify_one(n.handle, ctx.worker_id); }
fn notify_waiters(n: Notify) { baguio_notify_waiters(n.handle, -1); }
fn notify_waiters(n: Notify, ctx: WorkerContext) { baguio_notify_waiters(n.handle, ctx.worker_id); }
fn try_consume(n: Notify) -> bool { baguio_notify_try_consume(n.handle) }
fn has_permit(n: Notify) -> bool { baguio_notify_has_permit(n.handle) }
fn watch(n: Notify, ctx: WorkerContext) -> bool { baguio_notify_register_waker(n.handle, ctx.task_id) }
fn wait_blocking(n: Notify) { baguio_notify_wait_blocking(n.handle); }

// ============================================================================
// Semaphore
// ============================================================================

fn semaphore_new(rt: Runtime, permits: i64) -> Semaphore {
    Semaphore { handle: baguio_sem_create(rt.handle, permits) }
}
fn semaphore_new(permits: i64) -> Semaphore {
    Semaphore { handle: baguio_sem_create(0, permits) }
}
fn destroy(s: Semaphore) { baguio_sem_destroy(s.handle); }
fn close(s: Semaphore) { baguio_sem_close(s.handle, -1); }
fn close(s: Semaphore, ctx: WorkerContext) { baguio_sem_close(s.handle, ctx.worker_id); }
fn available_permits(s: Semaphore) -> i64 { baguio_sem_available(s.handle) }
fn try_acquire(s: Semaphore, permits: i64) -> bool { baguio_sem_try_acquire(s.handle, permits) }
fn acquire_blocking(s: Semaphore, permits: i64) -> bool { baguio_sem_acquire_blocking(s.handle, permits) }
fn watch_acquire(s: Semaphore, ctx: WorkerContext, permits: i64) -> bool {
    return baguio_sem_register_waker(s.handle, ctx.task_id, permits);
}
fn release(s: Semaphore, permits: i64) { baguio_sem_release(s.handle, -1, permits); }
fn release(s: Semaphore, ctx: WorkerContext, permits: i64) { baguio_sem_release(s.handle, ctx.worker_id, permits); }

// ============================================================================
// Barrier
// ============================================================================

fn barrier_new(rt: Runtime, parties: i64) -> Barrier {
    Barrier { handle: baguio_barrier_create(rt.handle, parties) }
}
fn barrier_new(parties: i64) -> Barrier {
    Barrier { handle: baguio_barrier_create(0, parties) }
}
fn destroy(b: Barrier) { baguio_barrier_destroy(b.handle); }
fn wait_blocking(b: Barrier) -> bool { baguio_barrier_wait_blocking(b.handle) }

// Async barrier arrival: returns 0 = waiting (park task), 1 = passed, 2 = passed as leader.
fn arrive_async(b: Barrier, ctx: WorkerContext) -> i64 {
    return baguio_barrier_arrive_async(b.handle, ctx.worker_id, ctx.task_id);
}
