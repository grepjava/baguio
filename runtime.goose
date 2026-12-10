// baguio/runtime.goose — Core work-stealing runtime, WorkerContext, JoinHandle,
// Metrics, current-thread executor, and worker execution loops.
namespace baguio;

import std;

// ============================================================================
// Constants & Status Codes
// ============================================================================

const WAKE_READY: i64     = 0;
const WAKE_TIMEOUT: i64   = 1;
const WAKE_CLOSED: i64    = 2;
const WAKE_CANCELLED: i64   = 3;
const WAKE_SELECT_FLAG: i64 = 1073741824; // 1 << 30

const JOIN_PENDING: i64   = 0;
const JOIN_COMPLETED: i64 = 1;
const JOIN_CANCELLED: i64 = 2;

const CH_OK: i64          = 0;
const CH_EMPTY: i64       = 1;
const CH_FULL: i64        = 2;
const CH_CLOSED: i64      = 3;
const CH_LAGGED: i64      = 4;

const CORO_WAIT_PARKED: i64    = 0;
const CORO_WAIT_READY: i64     = 1;
const CORO_WAIT_CLOSED: i64    = 2;
const CORO_WAIT_CANCELLED: i64 = 3;

// ============================================================================
// Core Types (8-byte packed fields match include/baguio.h)
// ============================================================================

struct Config {
    num_workers: i64            = 0,     // <= 0 selects hardware_threads()
    global_queue_interval: i64  = 61,    // Tokio default: check global queue every 61 ticks
    max_lifo_polls: i64         = 31,    // Tokio default: cap consecutive LIFO polls at 31
    coop_budget: i64            = 128,   // Tokio default: cooperative budget per poll
    max_blocking_threads: i64   = 512,   // Tokio default: max blocking pool OS threads
    blocking_keep_alive_ms: i64 = 10000, // Tokio default: idle blocking thread keep-alive (ms)
    start_paused: i64           = 0,     // non-zero starts runtime with paused mock clock
}

struct PoppedTask {
    task_id: u64     = 0,
    tag: u64         = 0,
    arg0: i64        = 0,
    arg1: i64        = 0,
    budget: i64      = 128,
    wake_reason: i64 = 0,
}

struct Metrics {
    num_workers: i64            = 0,
    tasks_spawned: i64          = 0,
    tasks_completed: i64        = 0,
    tasks_cancelled: i64        = 0,
    tasks_in_flight: i64        = 0,
    local_pushes: i64           = 0,
    lifo_polls: i64             = 0,
    global_injections: i64      = 0,
    overflow_batches: i64       = 0,
    steal_attempts: i64         = 0,
    steal_successes: i64        = 0,
    tasks_stolen: i64           = 0,
    park_count: i64             = 0,
    unpark_count: i64           = 0,
    timers_fired: i64           = 0,
    tasks_recycled: i64         = 0,
    slab_slots_allocated: i64   = 0,
    blocking_threads_alive: i64 = 0,
    blocking_threads_idle: i64  = 0,
    blocking_queue_depth: i64   = 0,
    io_registrations: i64       = 0,
    global_queue_depth: i64     = 0,
    active_timers: i64          = 0,
    total_busy_duration_ns: i64 = 0,
}

struct WorkerMetrics {
    worker_id: i64        = 0,
    polls: i64            = 0,
    steals: i64           = 0,
    tasks_stolen: i64     = 0,
    local_depth: i64      = 0,
    parks: i64            = 0,
    busy_duration_ns: i64 = 0,
    poll_min_ns: i64      = 0,
    poll_max_ns: i64      = 0,
}

// Flat copyable handle to a baguio runtime instance (safe to pass to thread_spawn).
struct Runtime {
    handle: u64 = 0,
}

// Flat copyable handle to a spawned task.
struct JoinHandle {
    rt: u64      = 0,
    task_id: u64 = 0,
}

// Execution context passed into a task handler on a worker thread.
struct WorkerContext {
    rt: u64          = 0,
    worker_id: i64   = -1,
    task_id: u64     = 0,
    tag: u64         = 0,
    arg0: i64        = 0,
    arg1: i64        = 0,
    budget: i64      = 128,
    wake_reason: i64 = 0,
    settled: bool    = false,
}

// ============================================================================
// Native FFI Bindings (src/baguio.c & src/baguio_blocking.c)
// ============================================================================

extern fn baguio_rt_create(cfg: const Config&) -> u64;
extern fn baguio_rt_create_current_thread(cfg: const Config&) -> u64;
extern fn baguio_rt_destroy(rt_handle: u64);
extern fn baguio_rt_shutdown(rt_handle: u64);
extern fn baguio_rt_shutdown_now(rt_handle: u64);
extern fn baguio_rt_shutdown_timeout(rt_handle: u64, timeout_ns: i64) -> bool;
extern fn baguio_rt_wait_idle(rt_handle: u64);
extern fn baguio_rt_is_shutdown(rt_handle: u64) -> bool;
extern fn baguio_rt_num_workers(rt_handle: u64) -> i64;
extern fn baguio_rt_metrics(rt_handle: u64, out: Metrics&);
extern fn baguio_rt_worker_metrics(rt_handle: u64, worker_id: i64, out: WorkerMetrics&);
extern fn baguio_process_rss_bytes() -> i64;

extern fn baguio_spawn_bytes(rt_handle: u64, from_worker: i64, tag: u64, payload: const u8[:]) -> u64;
extern fn baguio_spawn_raw(rt_handle: u64, from_worker: i64, tag: u64, arg0: i64, arg1: i64) -> u64;
extern fn baguio_spawn_bytes_detached(rt_handle: u64, from_worker: i64, tag: u64, payload: const u8[:]) -> u64;
extern fn baguio_spawn_raw_detached(rt_handle: u64, from_worker: i64, tag: u64, arg0: i64, arg1: i64) -> u64;
extern fn baguio_worker_next(rt_handle: u64, worker_id: i64, out: PoppedTask&) -> bool;
extern fn baguio_worker_next_until(rt_handle: u64, worker_id: i64, watch_task_id: u64, out: PoppedTask&) -> bool;
extern fn baguio_task_read_payload(rt_handle: u64, task_id: u64, out: u8[>..]&) -> bool;

extern fn baguio_task_complete_bytes(rt_handle: u64, worker_id: i64, task_id: u64, result: const u8[:]);
extern fn baguio_task_complete_raw(rt_handle: u64, worker_id: i64, task_id: u64, result: i64);
extern fn baguio_task_suspend_bytes(rt_handle: u64, worker_id: i64, task_id: u64, state: const u8[:], reschedule_now: bool);
extern fn baguio_task_suspend_raw(rt_handle: u64, worker_id: i64, task_id: u64, arg0: i64, arg1: i64, reschedule_now: bool);
extern fn baguio_task_finish_if_running(rt_handle: u64, worker_id: i64, task_id: u64);

extern fn baguio_task_wake(rt_handle: u64, from_worker: i64, task_id: u64, reason: i64) -> bool;
extern fn baguio_task_cancel(rt_handle: u64, task_id: u64) -> bool;

extern fn baguio_join_status(rt_handle: u64, task_id: u64) -> i64;
extern fn baguio_join_wait_raw(rt_handle: u64, task_id: u64, status_out: i64&) -> i64;
extern fn baguio_join_wait_bytes(rt_handle: u64, task_id: u64, out: u8[>..]&) -> i64;
extern fn baguio_join_try_bytes(rt_handle: u64, task_id: u64, out: u8[>..]&, status_out: i64&) -> bool;
extern fn baguio_join_try_raw(rt_handle: u64, task_id: u64, val_out: i64&, status_out: i64&) -> bool;
extern fn baguio_join_register_waker(rt_handle: u64, target_task_id: u64, waiter_task_id: u64) -> bool;
extern fn baguio_join_register_coro_waker(rt_handle: u64, target_task_id: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_task_release(rt_handle: u64, task_id: u64);

extern fn baguio_blocking_pop_exited_tid(rt_handle: u64, tid_out: i64&) -> bool;
extern fn baguio_blocking_wait_goose_exit(rt_handle: u64) -> bool;

// ============================================================================
// Internal Generic Serialization Helpers
// ============================================================================

fn encode_value<T>(val: T) -> u8[>..] {
    var arr: T[>..] = [val];
    return to_bytes(arr);
}

fn decode_value<T>(buf: const u8[:]) -> T, bool {
    let arr, ok = from_bytes<T[>..]>(buf);
    if !ok || arr.len == 0 {
        return default<T>(), false;
    }
    return arr[0], true;
}

// ============================================================================
// Runtime Construction & Lifecycle
// ============================================================================

fn default_config() -> Config {
    let hw = max(1, hardware_threads());
    return Config {
        num_workers: hw,
        global_queue_interval: 61,
        max_lifo_polls: 31,
        coop_budget: 128,
        max_blocking_threads: 512,
        blocking_keep_alive_ms: 10000,
        start_paused: 0,
    };
}

fn runtime_new(cfg: Config) -> Runtime {
    var c = cfg;
    if c.num_workers <= 0 {
        c.num_workers = max(1, hardware_threads());
    }
    return Runtime { handle: baguio_rt_create(c) };
}

fn runtime_new(workers: i64) -> Runtime {
    var c = default_config();
    if workers > 0 { c.num_workers = workers; }
    return Runtime { handle: baguio_rt_create(c) };
}

fn runtime_new() -> Runtime {
    let c = default_config();
    return Runtime { handle: baguio_rt_create(c) };
}

// Single-threaded zero-steal current-thread runtime (drive via block_on / run_until_idle).
fn runtime_current_thread(cfg: Config) -> Runtime {
    var c = cfg;
    c.num_workers = 1;
    return Runtime { handle: baguio_rt_create_current_thread(c) };
}

fn runtime_current_thread() -> Runtime {
    var c = default_config();
    c.num_workers = 1;
    return Runtime { handle: baguio_rt_create_current_thread(c) };
}

fn num_workers(rt: Runtime) -> i64 { baguio_rt_num_workers(rt.handle) }
fn shutdown(rt: Runtime) { baguio_rt_shutdown(rt.handle); }
fn shutdown_now(rt: Runtime) { baguio_rt_shutdown_now(rt.handle); }
fn shutdown_timeout(rt: Runtime, timeout_ns: i64) -> bool { baguio_rt_shutdown_timeout(rt.handle, timeout_ns) }
fn shutdown_timeout_ms(rt: Runtime, timeout_ms: i64) -> bool { baguio_rt_shutdown_timeout(rt.handle, timeout_ms * 1000000) }
fn wait_idle(rt: Runtime) { baguio_rt_wait_idle(rt.handle); }
fn is_shutdown(rt: Runtime) -> bool { baguio_rt_is_shutdown(rt.handle) }
fn destroy(rt: Runtime) { baguio_rt_destroy(rt.handle); }
fn process_rss_bytes() -> i64 { baguio_process_rss_bytes() }

fn metrics(rt: Runtime) -> Metrics {
    var m = Metrics { .. };
    baguio_rt_metrics(rt.handle, m);
    return m;
}

fn worker_metrics(rt: Runtime, worker_id: i64) -> WorkerMetrics {
    var m = WorkerMetrics { .. };
    baguio_rt_worker_metrics(rt.handle, worker_id, m);
    return m;
}

// Spawn all N worker OS threads for a user-defined `thread_fn W(rt: Runtime, worker_id: i64)`.
fn start_workers<W>(rt: Runtime) -> i64[>..] {
    let n = num_workers(rt);
    var tids: i64[>..] = [];
    for i in n {
        tids.push(thread_spawn(W, rt, i));
    }
    return tids;
}

// Wait for all worker threads to exit.
fn join_workers(tids: const i64[:]) {
    for id in tids {
        thread_wait(id);
    }
}

// Non-blocking reap of any Goose blocking-pool OS threads that already exited.
fn reap_blocking_workers(rt: Runtime) {
    var tid: i64 = 0;
    while baguio_blocking_pop_exited_tid(rt.handle, tid) {
        thread_wait(tid);
    }
}

// Wait for all dynamically spawned Goose blocking-pool OS threads to exit and join them.
fn join_blocking_workers(rt: Runtime) {
    loop {
        reap_blocking_workers(rt);
        if !baguio_blocking_wait_goose_exit(rt.handle) {
            reap_blocking_workers(rt);
            break;
        }
    }
}

// Graceful shutdown + join all async & blocking workers + destroy runtime resources.
fn close(rt: Runtime, tids: const i64[:]) {
    shutdown(rt);
    join_workers(tids);
    join_blocking_workers(rt);
    destroy(rt);
}

// Graceful shutdown with timeout escalation + join all workers + destroy runtime.
// Returns true if all in-flight tasks (async + blocking) drained cleanly before timeout.
fn close_timeout(rt: Runtime, tids: const i64[:], timeout_ns: i64) -> bool {
    let drained = shutdown_timeout(rt, timeout_ns);
    join_workers(tids);
    join_blocking_workers(rt);
    destroy(rt);
    return drained;
}

// ============================================================================
// Spawning Tasks (External / Main Thread)
// ============================================================================

fn spawn_raw(rt: Runtime, tag: u64, arg0: i64, arg1: i64) -> JoinHandle {
    let id = baguio_spawn_raw(rt.handle, -1, tag, arg0, arg1);
    return JoinHandle { rt: rt.handle, task_id: id };
}

fn spawn_raw(rt: Runtime, arg0: i64, arg1: i64) -> JoinHandle {
    return spawn_raw(rt, 0, arg0, arg1);
}

fn spawn<T>(rt: Runtime, task: T) -> JoinHandle {
    let bytes = encode_value(task);
    let id = baguio_spawn_bytes(rt.handle, -1, 0, bytes[..]);
    return JoinHandle { rt: rt.handle, task_id: id };
}

fn spawn_tagged<T>(rt: Runtime, tag: u64, task: T) -> JoinHandle {
    let bytes = encode_value(task);
    let id = baguio_spawn_bytes(rt.handle, -1, tag, bytes[..]);
    return JoinHandle { rt: rt.handle, task_id: id };
}

// Fire-and-forget detached spawns (no REF_JOIN_HANDLE; recycle immediately on completion).
fn spawn_detached_raw(rt: Runtime, tag: u64, arg0: i64, arg1: i64) -> u64 {
    return baguio_spawn_raw_detached(rt.handle, -1, tag, arg0, arg1);
}

fn spawn_detached_raw(rt: Runtime, arg0: i64, arg1: i64) -> u64 {
    return baguio_spawn_raw_detached(rt.handle, -1, 0, arg0, arg1);
}

fn spawn_detached<T>(rt: Runtime, task: T) -> u64 {
    let bytes = encode_value(task);
    return baguio_spawn_bytes_detached(rt.handle, -1, 0, bytes[..]);
}

fn spawn_detached_tagged<T>(rt: Runtime, tag: u64, task: T) -> u64 {
    let bytes = encode_value(task);
    return baguio_spawn_bytes_detached(rt.handle, -1, tag, bytes[..]);
}

// ============================================================================
// WorkerContext Operations (Fast Local LIFO / Local Deque Spawning & Polling)
// ============================================================================

fn runtime(ctx: WorkerContext) -> Runtime { Runtime { handle: ctx.rt } }

fn spawn_raw(ctx: WorkerContext, tag: u64, arg0: i64, arg1: i64) -> JoinHandle {
    let id = baguio_spawn_raw(ctx.rt, ctx.worker_id, tag, arg0, arg1);
    return JoinHandle { rt: ctx.rt, task_id: id };
}

fn spawn_raw(ctx: WorkerContext, arg0: i64, arg1: i64) -> JoinHandle {
    return spawn_raw(ctx, 0, arg0, arg1);
}

fn spawn<T>(ctx: WorkerContext, task: T) -> JoinHandle {
    let bytes = encode_value(task);
    let id = baguio_spawn_bytes(ctx.rt, ctx.worker_id, 0, bytes[..]);
    return JoinHandle { rt: ctx.rt, task_id: id };
}

fn spawn_tagged<T>(ctx: WorkerContext, tag: u64, task: T) -> JoinHandle {
    let bytes = encode_value(task);
    let id = baguio_spawn_bytes(ctx.rt, ctx.worker_id, tag, bytes[..]);
    return JoinHandle { rt: ctx.rt, task_id: id };
}

fn spawn_detached_raw(ctx: WorkerContext, tag: u64, arg0: i64, arg1: i64) -> u64 {
    return baguio_spawn_raw_detached(ctx.rt, ctx.worker_id, tag, arg0, arg1);
}

fn spawn_detached_raw(ctx: WorkerContext, arg0: i64, arg1: i64) -> u64 {
    return baguio_spawn_raw_detached(ctx.rt, ctx.worker_id, 0, arg0, arg1);
}

fn spawn_detached<T>(ctx: WorkerContext, task: T) -> u64 {
    let bytes = encode_value(task);
    return baguio_spawn_bytes_detached(ctx.rt, ctx.worker_id, 0, bytes[..]);
}

fn spawn_detached_tagged<T>(ctx: WorkerContext, tag: u64, task: T) -> u64 {
    let bytes = encode_value(task);
    return baguio_spawn_bytes_detached(ctx.rt, ctx.worker_id, tag, bytes[..]);
}

fn consume_budget(ctx: WorkerContext&) -> bool {
    if ctx.budget <= 0 { return false; }
    ctx.budget -= 1;
    return ctx.budget > 0;
}

fn complete_raw(ctx: WorkerContext, value: i64) {
    baguio_task_complete_raw(ctx.rt, ctx.worker_id, ctx.task_id, value);
}

fn complete<R>(ctx: WorkerContext, value: R) {
    let bytes = encode_value(value);
    baguio_task_complete_bytes(ctx.rt, ctx.worker_id, ctx.task_id, bytes[..]);
}

fn park_raw(ctx: WorkerContext, arg0: i64, arg1: i64) {
    baguio_task_suspend_raw(ctx.rt, ctx.worker_id, ctx.task_id, arg0, arg1, false);
}

fn yield_raw(ctx: WorkerContext, arg0: i64, arg1: i64) {
    baguio_task_suspend_raw(ctx.rt, ctx.worker_id, ctx.task_id, arg0, arg1, true);
}

fn park<T>(ctx: WorkerContext, state: T) {
    let bytes = encode_value(state);
    baguio_task_suspend_bytes(ctx.rt, ctx.worker_id, ctx.task_id, bytes[..], false);
}

fn yield_task<T>(ctx: WorkerContext, state: T) {
    let bytes = encode_value(state);
    baguio_task_suspend_bytes(ctx.rt, ctx.worker_id, ctx.task_id, bytes[..], true);
}

fn wake(rt: Runtime, task_id: u64, reason: i64) -> bool {
    return baguio_task_wake(rt.handle, -1, task_id, reason);
}

fn wake(ctx: WorkerContext, task_id: u64, reason: i64) -> bool {
    return baguio_task_wake(ctx.rt, ctx.worker_id, task_id, reason);
}

fn wake(ctx: WorkerContext, task_id: u64) -> bool {
    return baguio_task_wake(ctx.rt, ctx.worker_id, task_id, WAKE_READY);
}

fn watch_join(ctx: WorkerContext, target: JoinHandle) -> bool {
    return baguio_join_register_waker(ctx.rt, target.task_id, ctx.task_id);
}

// ============================================================================
// JoinHandle Operations
// ============================================================================

fn join_status(h: JoinHandle) -> i64 { baguio_join_status(h.rt, h.task_id) }
fn is_finished(h: JoinHandle) -> bool { baguio_join_status(h.rt, h.task_id) != JOIN_PENDING }
fn cancel(h: JoinHandle) -> bool { baguio_task_cancel(h.rt, h.task_id) }
fn release(h: JoinHandle) { baguio_task_release(h.rt, h.task_id); }

fn join_raw(h: JoinHandle) -> i64, bool {
    var status: i64 = 0;
    let v = baguio_join_wait_raw(h.rt, h.task_id, status);
    return v, status == JOIN_COMPLETED;
}

// Join and immediately release the handle so its slab slot can be recycled.
fn join_take_raw(h: JoinHandle) -> i64, bool {
    var status: i64 = 0;
    let v = baguio_join_wait_raw(h.rt, h.task_id, status);
    baguio_task_release(h.rt, h.task_id);
    return v, status == JOIN_COMPLETED;
}

fn try_join_raw(h: JoinHandle) -> i64, i64 {
    var v: i64 = 0;
    var status: i64 = 0;
    baguio_join_try_raw(h.rt, h.task_id, v, status);
    return v, status;
}

fn join<R>(h: JoinHandle) -> R, bool {
    var buf: u8[>..] = [];
    let status = baguio_join_wait_bytes(h.rt, h.task_id, buf);
    if status != JOIN_COMPLETED {
        return default<R>(), false;
    }
    return decode_value<R>(buf[..]);
}

// Join typed result and immediately release the handle so its slab slot can be recycled.
fn join_take<R>(h: JoinHandle) -> R, bool {
    var buf: u8[>..] = [];
    let status = baguio_join_wait_bytes(h.rt, h.task_id, buf);
    baguio_task_release(h.rt, h.task_id);
    if status != JOIN_COMPLETED {
        return default<R>(), false;
    }
    return decode_value<R>(buf[..]);
}

fn try_join<R>(h: JoinHandle) -> R, i64 {
    var buf: u8[>..] = [];
    var status: i64 = 0;
    let done = baguio_join_try_bytes(h.rt, h.task_id, buf, status);
    if !done || status != JOIN_COMPLETED {
        return default<R>(), status;
    }
    let val, ok = decode_value<R>(buf[..]);
    if !ok { return default<R>(), JOIN_CANCELLED; }
    return val, JOIN_COMPLETED;
}

// ============================================================================
// Worker Loops & Current-Thread Executors (block_on / run_until_idle)
// ============================================================================

fn run_raw_worker<F>(rt: Runtime, worker_id: i64) {
    var popped = PoppedTask { .. };
    while baguio_worker_next(rt.handle, worker_id, popped) {
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: worker_id,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx);
        baguio_task_finish_if_running(rt.handle, worker_id, popped.task_id);
    }
}

fn run_worker<T, F>(rt: Runtime, worker_id: i64) {
    var popped = PoppedTask { .. };
    var buf: u8[>..] = [];
    while baguio_worker_next(rt.handle, worker_id, popped) {
        buf.clear();
        let read_ok = baguio_task_read_payload(rt.handle, popped.task_id, buf);
        if !read_ok {
            baguio_task_complete_raw(rt.handle, worker_id, popped.task_id, 0);
            continue;
        }
        let task, dec_ok = decode_value<T>(buf[..]);
        if !dec_ok {
            baguio_task_complete_raw(rt.handle, worker_id, popped.task_id, 0);
            continue;
        }
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: worker_id,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx, task);
        baguio_task_finish_if_running(rt.handle, worker_id, popped.task_id);
    }
}

// Drive a current-thread runtime until a raw root task completes, returning its result.
fn block_on_raw<F>(rt: Runtime, tag: u64, arg0: i64, arg1: i64) -> i64, bool {
    let root_id = baguio_spawn_raw(rt.handle, 0, tag, arg0, arg1);
    let h = JoinHandle { rt: rt.handle, task_id: root_id };
    var popped = PoppedTask { .. };
    while baguio_worker_next_until(rt.handle, 0, root_id, popped) {
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: 0,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx);
        baguio_task_finish_if_running(rt.handle, 0, popped.task_id);
    }
    return join_take_raw(h);
}

fn block_on_raw<F>(rt: Runtime, arg0: i64, arg1: i64) -> i64, bool {
    return block_on_raw(rt, 0, arg0, arg1, F);
}

// Drive a current-thread runtime until a typed root task completes, returning R.
fn block_on<T, R, F>(rt: Runtime, root_task: T) -> R, bool {
    let bytes = encode_value(root_task);
    let root_id = baguio_spawn_bytes(rt.handle, 0, 0, bytes[..]);
    let h = JoinHandle { rt: rt.handle, task_id: root_id };
    var popped = PoppedTask { .. };
    var buf: u8[>..] = [];
    while baguio_worker_next_until(rt.handle, 0, root_id, popped) {
        buf.clear();
        let read_ok = baguio_task_read_payload(rt.handle, popped.task_id, buf);
        if !read_ok {
            baguio_task_complete_raw(rt.handle, 0, popped.task_id, 0);
            continue;
        }
        let task, dec_ok = decode_value<T>(buf[..]);
        if !dec_ok {
            baguio_task_complete_raw(rt.handle, 0, popped.task_id, 0);
            continue;
        }
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: 0,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx, task);
        baguio_task_finish_if_running(rt.handle, 0, popped.task_id);
    }
    return join_take<R>(h);
}

// Drive a current-thread runtime until all currently spawned tasks reach idle.
fn run_raw_until_idle<F>(rt: Runtime) {
    var popped = PoppedTask { .. };
    while baguio_worker_next_until(rt.handle, 0, 0, popped) {
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: 0,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx);
        baguio_task_finish_if_running(rt.handle, 0, popped.task_id);
    }
}

fn run_until_idle<T, F>(rt: Runtime) {
    var popped = PoppedTask { .. };
    var buf: u8[>..] = [];
    while baguio_worker_next_until(rt.handle, 0, 0, popped) {
        buf.clear();
        let read_ok = baguio_task_read_payload(rt.handle, popped.task_id, buf);
        if !read_ok {
            baguio_task_complete_raw(rt.handle, 0, popped.task_id, 0);
            continue;
        }
        let task, dec_ok = decode_value<T>(buf[..]);
        if !dec_ok {
            baguio_task_complete_raw(rt.handle, 0, popped.task_id, 0);
            continue;
        }
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: 0,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx, task);
        baguio_task_finish_if_running(rt.handle, 0, popped.task_id);
    }
}
