// baguio/sync.goose — Task-aware & coroutine-aware synchronization primitives
// mirroring tokio::sync: Oneshot, bounded Channel (MPMC/MPSC), Notify,
// Semaphore, Barrier, Async Mutex, Async RwLock, Watch, Broadcast, and
// unbounded MPSC Channel.
namespace baguio;

import std;
import .runtime;

// ============================================================================
// Flat Handle Types (safe to copy across threads & into task structs)
// ============================================================================

struct Oneshot          { handle: u64 = 0 }
struct Channel          { handle: u64 = 0 }
struct Notify           { handle: u64 = 0 }
struct Semaphore        { handle: u64 = 0 }
struct Barrier          { handle: u64 = 0 }
struct Mutex            { handle: u64 = 0 }
struct RwLock           { handle: u64 = 0 }
struct Watch            { handle: u64 = 0 }
struct WatchReceiver    { handle: u64 = 0, seen_version: u64 = 0 }
struct Broadcast        { handle: u64 = 0 }
struct BroadcastReceiver { handle: u64 = 0, next_seq: u64 = 0 }
struct UnboundedChannel { handle: u64 = 0 }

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

// Async Mutex
extern fn baguio_mutex_create(rt_handle: u64) -> u64;
extern fn baguio_mutex_destroy(m_handle: u64);
extern fn baguio_mutex_try_lock(m_handle: u64) -> bool;
extern fn baguio_mutex_lock_blocking(m_handle: u64);
extern fn baguio_mutex_unlock(m_handle: u64, from_worker: i64);
extern fn baguio_mutex_register_waker(m_handle: u64, task_id: u64) -> bool;
extern fn baguio_mutex_register_coro_waker(m_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// Async RwLock
extern fn baguio_rwlock_create(rt_handle: u64) -> u64;
extern fn baguio_rwlock_destroy(rw_handle: u64);
extern fn baguio_rwlock_try_read(rw_handle: u64) -> bool;
extern fn baguio_rwlock_try_write(rw_handle: u64) -> bool;
extern fn baguio_rwlock_read_blocking(rw_handle: u64);
extern fn baguio_rwlock_write_blocking(rw_handle: u64);
extern fn baguio_rwlock_read_unlock(rw_handle: u64, from_worker: i64);
extern fn baguio_rwlock_write_unlock(rw_handle: u64, from_worker: i64);
extern fn baguio_rwlock_register_read_waker(rw_handle: u64, task_id: u64) -> bool;
extern fn baguio_rwlock_register_write_waker(rw_handle: u64, task_id: u64) -> bool;
extern fn baguio_rwlock_register_read_coro_waker(rw_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_rwlock_register_write_coro_waker(rw_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// Watch channel
extern fn baguio_watch_create_raw(rt_handle: u64, init_val: i64) -> u64;
extern fn baguio_watch_create_bytes(rt_handle: u64, init_data: const u8[:]) -> u64;
extern fn baguio_watch_destroy(w_handle: u64);
extern fn baguio_watch_send_raw(w_handle: u64, from_worker: i64, val: i64) -> bool;
extern fn baguio_watch_send_bytes(w_handle: u64, from_worker: i64, data: const u8[:]) -> bool;
extern fn baguio_watch_close(w_handle: u64, from_worker: i64);
extern fn baguio_watch_is_closed(w_handle: u64) -> bool;
extern fn baguio_watch_version(w_handle: u64) -> u64;
extern fn baguio_watch_borrow_raw(w_handle: u64, val_out: i64&, ver_out: u64&) -> bool;
extern fn baguio_watch_borrow_bytes(w_handle: u64, out: u8[>..]&, ver_out: u64&) -> bool;
extern fn baguio_watch_changed_blocking(w_handle: u64, seen_version: u64, new_ver_out: u64&) -> bool;
extern fn baguio_watch_register_waker(w_handle: u64, seen_version: u64, task_id: u64) -> bool;
extern fn baguio_watch_register_coro_waker(w_handle: u64, seen_version: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// Broadcast channel
extern fn baguio_broadcast_create(rt_handle: u64, capacity: i64) -> u64;
extern fn baguio_broadcast_destroy(bc_handle: u64);
extern fn baguio_broadcast_close(bc_handle: u64, from_worker: i64);
extern fn baguio_broadcast_is_closed(bc_handle: u64) -> bool;
extern fn baguio_broadcast_subscribe(bc_handle: u64) -> u64;
extern fn baguio_broadcast_send_raw(bc_handle: u64, from_worker: i64, val: i64) -> i64;
extern fn baguio_broadcast_send_bytes(bc_handle: u64, from_worker: i64, data: const u8[:]) -> i64;
extern fn baguio_broadcast_try_recv_raw(bc_handle: u64, next_seq_inout: u64&, val_out: i64&, lagged_out: i64&) -> i64;
extern fn baguio_broadcast_try_recv_bytes(bc_handle: u64, next_seq_inout: u64&, out: u8[>..]&, lagged_out: i64&) -> i64;
extern fn baguio_broadcast_recv_blocking_raw(bc_handle: u64, next_seq_inout: u64&, val_out: i64&, lagged_out: i64&) -> i64;
extern fn baguio_broadcast_recv_blocking_bytes(bc_handle: u64, next_seq_inout: u64&, out: u8[>..]&, lagged_out: i64&) -> i64;
extern fn baguio_broadcast_register_waker(bc_handle: u64, next_seq: u64, task_id: u64) -> bool;
extern fn baguio_broadcast_register_coro_waker(bc_handle: u64, next_seq: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// Unbounded MPSC channel
extern fn baguio_unbounded_create(rt_handle: u64) -> u64;
extern fn baguio_unbounded_destroy(ch_handle: u64);
extern fn baguio_unbounded_close(ch_handle: u64, from_worker: i64);
extern fn baguio_unbounded_is_closed(ch_handle: u64) -> bool;
extern fn baguio_unbounded_len(ch_handle: u64) -> i64;
extern fn baguio_unbounded_send_raw(ch_handle: u64, from_worker: i64, val: i64) -> i64;
extern fn baguio_unbounded_send_bytes(ch_handle: u64, from_worker: i64, data: const u8[:]) -> i64;
extern fn baguio_unbounded_try_recv_raw(ch_handle: u64, val_out: i64&) -> i64;
extern fn baguio_unbounded_try_recv_bytes(ch_handle: u64, out: u8[>..]&) -> i64;
extern fn baguio_unbounded_recv_blocking_raw(ch_handle: u64, val_out: i64&) -> i64;
extern fn baguio_unbounded_recv_blocking_bytes(ch_handle: u64, out: u8[>..]&) -> i64;
extern fn baguio_unbounded_register_recv_waker(ch_handle: u64, task_id: u64) -> bool;
extern fn baguio_unbounded_register_recv_coro_waker(ch_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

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

// ============================================================================
// Async Mutex (Fair FIFO with Ownership Handoff)
// ============================================================================

fn mutex_new(rt: Runtime) -> Mutex { Mutex { handle: baguio_mutex_create(rt.handle) } }
fn mutex_new() -> Mutex { Mutex { handle: baguio_mutex_create(0) } }
fn destroy(m: Mutex) { baguio_mutex_destroy(m.handle); }
fn try_lock(m: Mutex) -> bool { baguio_mutex_try_lock(m.handle) }
fn lock_blocking(m: Mutex) { baguio_mutex_lock_blocking(m.handle); }
fn unlock(m: Mutex) { baguio_mutex_unlock(m.handle, -1); }
fn unlock(m: Mutex, ctx: WorkerContext) { baguio_mutex_unlock(m.handle, ctx.worker_id); }

// Returns true if task must park (and will own the lock upon wake);
// returns false if lock was IMMEDIATELY acquired (no need to park!).
fn watch_lock(m: Mutex, ctx: WorkerContext) -> bool {
    return baguio_mutex_register_waker(m.handle, ctx.task_id);
}

// ============================================================================
// Async RwLock (Fair FIFO Preventing Writer Starvation)
// ============================================================================

fn rwlock_new(rt: Runtime) -> RwLock { RwLock { handle: baguio_rwlock_create(rt.handle) } }
fn rwlock_new() -> RwLock { RwLock { handle: baguio_rwlock_create(0) } }
fn destroy(rw: RwLock) { baguio_rwlock_destroy(rw.handle); }
fn try_read(rw: RwLock) -> bool { baguio_rwlock_try_read(rw.handle) }
fn try_write(rw: RwLock) -> bool { baguio_rwlock_try_write(rw.handle) }
fn read_blocking(rw: RwLock) { baguio_rwlock_read_blocking(rw.handle); }
fn write_blocking(rw: RwLock) { baguio_rwlock_write_blocking(rw.handle); }
fn read_unlock(rw: RwLock) { baguio_rwlock_read_unlock(rw.handle, -1); }
fn read_unlock(rw: RwLock, ctx: WorkerContext) { baguio_rwlock_read_unlock(rw.handle, ctx.worker_id); }
fn write_unlock(rw: RwLock) { baguio_rwlock_write_unlock(rw.handle, -1); }
fn write_unlock(rw: RwLock, ctx: WorkerContext) { baguio_rwlock_write_unlock(rw.handle, ctx.worker_id); }

// Returns true if parked (will own read/write lock upon wake);
// returns false if immediately acquired!
fn watch_read(rw: RwLock, ctx: WorkerContext) -> bool {
    return baguio_rwlock_register_read_waker(rw.handle, ctx.task_id);
}
fn watch_write(rw: RwLock, ctx: WorkerContext) -> bool {
    return baguio_rwlock_register_write_waker(rw.handle, ctx.task_id);
}

// ============================================================================
// Watch Channel (Single-Value Monotonic Version Broadcast)
// ============================================================================

fn watch_new_raw(rt: Runtime, init_val: i64) -> Watch {
    Watch { handle: baguio_watch_create_raw(rt.handle, init_val) }
}
fn watch_new_raw(init_val: i64) -> Watch {
    Watch { handle: baguio_watch_create_raw(0, init_val) }
}
fn watch_new<T>(rt: Runtime, init_val: T) -> Watch {
    let b = encode_value(init_val);
    return Watch { handle: baguio_watch_create_bytes(rt.handle, b[..]) };
}
fn watch_new<T>(init_val: T) -> Watch {
    let b = encode_value(init_val);
    return Watch { handle: baguio_watch_create_bytes(0, b[..]) };
}
fn destroy(w: Watch) { baguio_watch_destroy(w.handle); }
fn close(w: Watch) { baguio_watch_close(w.handle, -1); }
fn close(w: Watch, ctx: WorkerContext) { baguio_watch_close(w.handle, ctx.worker_id); }
fn is_closed(w: Watch) -> bool { baguio_watch_is_closed(w.handle) }
fn watch_version(w: Watch) -> u64 { baguio_watch_version(w.handle) }

fn subscribe(w: Watch) -> WatchReceiver {
    return WatchReceiver { handle: w.handle, seen_version: baguio_watch_version(w.handle) };
}

fn send_raw(w: Watch, val: i64) -> bool { baguio_watch_send_raw(w.handle, -1, val) }
fn send_raw(w: Watch, ctx: WorkerContext, val: i64) -> bool { baguio_watch_send_raw(w.handle, ctx.worker_id, val) }
fn send<T>(w: Watch, val: T) -> bool {
    let b = encode_value(val);
    return baguio_watch_send_bytes(w.handle, -1, b[..]);
}
fn send<T>(w: Watch, ctx: WorkerContext, val: T) -> bool {
    let b = encode_value(val);
    return baguio_watch_send_bytes(w.handle, ctx.worker_id, b[..]);
}

fn borrow_raw(w: Watch) -> i64 {
    var v: i64 = 0;
    var ver: u64 = 0;
    baguio_watch_borrow_raw(w.handle, v, ver);
    return v;
}

fn borrow_raw(rx: WatchReceiver&) -> i64 {
    var v: i64 = 0;
    var ver: u64 = 0;
    baguio_watch_borrow_raw(rx.handle, v, ver);
    rx.seen_version = ver;
    return v;
}

fn borrow<T>(rx: WatchReceiver&) -> T, bool {
    var buf: u8[>..] = [];
    var ver: u64 = 0;
    if !baguio_watch_borrow_bytes(rx.handle, buf, ver) {
        return default<T>(), false;
    }
    rx.seen_version = ver;
    return decode_value<T>(buf[..]);
}

fn has_changed(rx: WatchReceiver) -> bool {
    return baguio_watch_version(rx.handle) != rx.seen_version;
}

fn changed_blocking(rx: WatchReceiver&) -> bool {
    var new_ver: u64 = rx.seen_version;
    let ok = baguio_watch_changed_blocking(rx.handle, rx.seen_version, new_ver);
    rx.seen_version = new_ver;
    return ok;
}

fn watch_changed(rx: WatchReceiver, ctx: WorkerContext) -> bool {
    return baguio_watch_register_waker(rx.handle, rx.seen_version, ctx.task_id);
}

// ============================================================================
// Broadcast Channel (Fixed Ring + Per-Receiver Cursor + Lag Recovery)
// ============================================================================

fn broadcast_new(rt: Runtime, capacity: i64) -> Broadcast {
    Broadcast { handle: baguio_broadcast_create(rt.handle, capacity) }
}
fn broadcast_new(capacity: i64) -> Broadcast {
    Broadcast { handle: baguio_broadcast_create(0, capacity) }
}
fn destroy(bc: Broadcast) { baguio_broadcast_destroy(bc.handle); }
fn close(bc: Broadcast) { baguio_broadcast_close(bc.handle, -1); }
fn close(bc: Broadcast, ctx: WorkerContext) { baguio_broadcast_close(bc.handle, ctx.worker_id); }
fn is_closed(bc: Broadcast) -> bool { baguio_broadcast_is_closed(bc.handle) }

fn subscribe(bc: Broadcast) -> BroadcastReceiver {
    return BroadcastReceiver { handle: bc.handle, next_seq: baguio_broadcast_subscribe(bc.handle) };
}

fn send_raw(bc: Broadcast, val: i64) -> i64 { baguio_broadcast_send_raw(bc.handle, -1, val) }
fn send_raw(bc: Broadcast, ctx: WorkerContext, val: i64) -> i64 { baguio_broadcast_send_raw(bc.handle, ctx.worker_id, val) }
fn send<T>(bc: Broadcast, val: T) -> i64 {
    let b = encode_value(val);
    return baguio_broadcast_send_bytes(bc.handle, -1, b[..]);
}
fn send<T>(bc: Broadcast, ctx: WorkerContext, val: T) -> i64 {
    let b = encode_value(val);
    return baguio_broadcast_send_bytes(bc.handle, ctx.worker_id, b[..]);
}

// Returns (value_or_skipped, status) where status is CH_OK, CH_EMPTY, CH_CLOSED, or CH_LAGGED.
// When status == CH_LAGGED, the first return value is the number of skipped messages and
// rx.next_seq has been resynchronized to the oldest available message.
fn try_recv_raw(rx: BroadcastReceiver&) -> i64, i64 {
    var v: i64 = 0;
    var lagged: i64 = 0;
    let st = baguio_broadcast_try_recv_raw(rx.handle, rx.next_seq, v, lagged);
    if st == CH_LAGGED { return lagged, CH_LAGGED; }
    return v, st;
}

fn recv_blocking_raw(rx: BroadcastReceiver&) -> i64, i64 {
    var v: i64 = 0;
    var lagged: i64 = 0;
    let st = baguio_broadcast_recv_blocking_raw(rx.handle, rx.next_seq, v, lagged);
    if st == CH_LAGGED { return lagged, CH_LAGGED; }
    return v, st;
}

fn try_recv<T>(rx: BroadcastReceiver&) -> T, i64, i64 {
    var buf: u8[>..] = [];
    var lagged: i64 = 0;
    let st = baguio_broadcast_try_recv_bytes(rx.handle, rx.next_seq, buf, lagged);
    if st != CH_OK { return default<T>(), st, lagged; }
    let v, ok = decode_value<T>(buf[..]);
    if !ok { return default<T>(), CH_CLOSED, 0; }
    return v, CH_OK, 0;
}

fn recv_blocking<T>(rx: BroadcastReceiver&) -> T, i64, i64 {
    var buf: u8[>..] = [];
    var lagged: i64 = 0;
    let st = baguio_broadcast_recv_blocking_bytes(rx.handle, rx.next_seq, buf, lagged);
    if st != CH_OK { return default<T>(), st, lagged; }
    let v, ok = decode_value<T>(buf[..]);
    if !ok { return default<T>(), CH_CLOSED, 0; }
    return v, CH_OK, 0;
}

fn watch_recv(rx: BroadcastReceiver, ctx: WorkerContext) -> bool {
    return baguio_broadcast_register_waker(rx.handle, rx.next_seq, ctx.task_id);
}

// ============================================================================
// Unbounded MPSC Channel (32-item Segmented Chunk Queue)
// ============================================================================

fn unbounded_channel_new(rt: Runtime) -> UnboundedChannel {
    UnboundedChannel { handle: baguio_unbounded_create(rt.handle) }
}
fn unbounded_channel_new() -> UnboundedChannel {
    UnboundedChannel { handle: baguio_unbounded_create(0) }
}
fn destroy(ch: UnboundedChannel) { baguio_unbounded_destroy(ch.handle); }
fn close(ch: UnboundedChannel) { baguio_unbounded_close(ch.handle, -1); }
fn close(ch: UnboundedChannel, ctx: WorkerContext) { baguio_unbounded_close(ch.handle, ctx.worker_id); }
fn is_closed(ch: UnboundedChannel) -> bool { baguio_unbounded_is_closed(ch.handle) }
fn chan_len(ch: UnboundedChannel) -> i64 { baguio_unbounded_len(ch.handle) }

fn send_raw(ch: UnboundedChannel, val: i64) -> i64 { baguio_unbounded_send_raw(ch.handle, -1, val) }
fn send_raw(ch: UnboundedChannel, ctx: WorkerContext, val: i64) -> i64 { baguio_unbounded_send_raw(ch.handle, ctx.worker_id, val) }
fn send<T>(ch: UnboundedChannel, val: T) -> i64 {
    let b = encode_value(val);
    return baguio_unbounded_send_bytes(ch.handle, -1, b[..]);
}
fn send<T>(ch: UnboundedChannel, ctx: WorkerContext, val: T) -> i64 {
    let b = encode_value(val);
    return baguio_unbounded_send_bytes(ch.handle, ctx.worker_id, b[..]);
}

fn try_recv_raw(ch: UnboundedChannel) -> i64, i64 {
    var v: i64 = 0;
    let st = baguio_unbounded_try_recv_raw(ch.handle, v);
    return v, st;
}

fn recv_blocking_raw(ch: UnboundedChannel) -> i64, bool {
    var v: i64 = 0;
    let st = baguio_unbounded_recv_blocking_raw(ch.handle, v);
    return v, st == CH_OK;
}

fn try_recv<T>(ch: UnboundedChannel) -> T, i64 {
    var buf: u8[>..] = [];
    let st = baguio_unbounded_try_recv_bytes(ch.handle, buf);
    if st != CH_OK { return default<T>(), st; }
    let v, ok = decode_value<T>(buf[..]);
    if !ok { return default<T>(), CH_CLOSED; }
    return v, CH_OK;
}

fn recv_blocking<T>(ch: UnboundedChannel) -> T, bool {
    var buf: u8[>..] = [];
    let st = baguio_unbounded_recv_blocking_bytes(ch.handle, buf);
    if st != CH_OK { return default<T>(), false; }
    return decode_value<T>(buf[..]);
}

fn watch_recv(ch: UnboundedChannel, ctx: WorkerContext) -> bool {
    return baguio_unbounded_register_recv_waker(ch.handle, ctx.task_id);
}
