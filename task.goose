// baguio/task.goose — Structured task lifecycle primitives:
// CancellationToken, JoinSet, and TaskTracker (matching tokio::task::JoinSet
// and tokio_util::sync::CancellationToken / tokio_util::task::TaskTracker).
namespace baguio;

import std;
import .runtime;

// ============================================================================
// Flat Handle & Result Types
// ============================================================================

struct CancellationToken { handle: u64 = 0 }
struct JoinSet           { handle: u64 = 0, rt: u64 = 0 }
struct TaskTracker       { handle: u64 = 0 }

struct JoinSetRawResult {
    task_id: u64   = 0,
    value: i64     = 0,
    status: i64    = 0,
    has_task: bool = false,
}

// ============================================================================
// Native FFI Bindings (src/baguio_task.c)
// ============================================================================

// CancellationToken
extern fn baguio_cancel_token_create(rt_handle: u64) -> u64;
extern fn baguio_cancel_token_child(tok_handle: u64) -> u64;
extern fn baguio_cancel_token_destroy(tok_handle: u64);
extern fn baguio_cancel_token_cancel(tok_handle: u64, from_worker: i64);
extern fn baguio_cancel_token_is_cancelled(tok_handle: u64) -> bool;
extern fn baguio_cancel_token_wait_blocking(tok_handle: u64);
extern fn baguio_cancel_token_register_waker(tok_handle: u64, task_id: u64) -> bool;
extern fn baguio_cancel_token_register_coro_waker(tok_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// JoinSet
extern fn baguio_join_set_create(rt_handle: u64) -> u64;
extern fn baguio_join_set_destroy(js_handle: u64);
extern fn baguio_join_set_attach(js_handle: u64, task_id: u64) -> bool;
extern fn baguio_join_set_len(js_handle: u64) -> i64;
extern fn baguio_join_set_abort_all(js_handle: u64);
extern fn baguio_join_set_detach_all(js_handle: u64);
extern fn baguio_join_set_try_next_raw(js_handle: u64, task_id_out: u64&, val_out: i64&, status_out: i64&) -> i64;
extern fn baguio_join_set_wait_next_raw(js_handle: u64, task_id_out: u64&, val_out: i64&, status_out: i64&) -> bool;
extern fn baguio_join_set_try_next_bytes(js_handle: u64, task_id_out: u64&, out: u8[>..]&, status_out: i64&) -> i64;
extern fn baguio_join_set_wait_next_bytes(js_handle: u64, task_id_out: u64&, out: u8[>..]&, status_out: i64&) -> bool;
extern fn baguio_join_set_register_waker(js_handle: u64, waiter_task_id: u64) -> bool;
extern fn baguio_join_set_register_coro_waker(js_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// TaskTracker
extern fn baguio_tracker_create(rt_handle: u64) -> u64;
extern fn baguio_tracker_destroy(tr_handle: u64);
extern fn baguio_tracker_enter(tr_handle: u64);
extern fn baguio_tracker_exit(tr_handle: u64, from_worker: i64);
extern fn baguio_tracker_track_task(tr_handle: u64, task_id: u64) -> bool;
extern fn baguio_tracker_close(tr_handle: u64, from_worker: i64) -> bool;
extern fn baguio_tracker_reopen(tr_handle: u64) -> bool;
extern fn baguio_tracker_is_closed(tr_handle: u64) -> bool;
extern fn baguio_tracker_len(tr_handle: u64) -> i64;
extern fn baguio_tracker_wait_blocking(tr_handle: u64);
extern fn baguio_tracker_register_waker(tr_handle: u64, waiter_task_id: u64) -> bool;
extern fn baguio_tracker_register_coro_waker(tr_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;

// ============================================================================
// CancellationToken
// ============================================================================

fn cancel_token_new(rt: Runtime) -> CancellationToken {
    return CancellationToken { handle: baguio_cancel_token_create(rt.handle) };
}

fn cancel_token_new() -> CancellationToken {
    return CancellationToken { handle: baguio_cancel_token_create(0) };
}

fn child_token(tok: CancellationToken) -> CancellationToken {
    return CancellationToken { handle: baguio_cancel_token_child(tok.handle) };
}

fn destroy(tok: CancellationToken) { baguio_cancel_token_destroy(tok.handle); }
fn cancel(tok: CancellationToken) { baguio_cancel_token_cancel(tok.handle, -1); }
fn cancel(tok: CancellationToken, ctx: WorkerContext) { baguio_cancel_token_cancel(tok.handle, ctx.worker_id); }
fn is_cancelled(tok: CancellationToken) -> bool { baguio_cancel_token_is_cancelled(tok.handle) }
fn wait_cancelled_blocking(tok: CancellationToken) { baguio_cancel_token_wait_blocking(tok.handle); }

fn watch_cancel(tok: CancellationToken, ctx: WorkerContext) -> bool {
    return baguio_cancel_token_register_waker(tok.handle, ctx.task_id);
}

// ============================================================================
// JoinSet
// ============================================================================

fn join_set_new(rt: Runtime) -> JoinSet {
    return JoinSet { handle: baguio_join_set_create(rt.handle), rt: rt.handle };
}

fn destroy(js: JoinSet) { baguio_join_set_destroy(js.handle); }
fn join_set_len(js: JoinSet) -> i64 { baguio_join_set_len(js.handle) }
fn is_empty(js: JoinSet) -> bool { baguio_join_set_len(js.handle) == 0 }
fn abort_all(js: JoinSet) { baguio_join_set_abort_all(js.handle); }
fn detach_all(js: JoinSet) { baguio_join_set_detach_all(js.handle); }

fn attach(js: JoinSet, h: JoinHandle) -> bool {
    return baguio_join_set_attach(js.handle, h.task_id);
}

// Spawn tasks directly into a JoinSet (from external thread or WorkerContext).
fn join_set_spawn_raw(js: JoinSet, tag: u64, arg0: i64, arg1: i64) -> u64 {
    let tid = baguio_spawn_raw(js.rt, -1, tag, arg0, arg1);
    baguio_join_set_attach(js.handle, tid);
    return tid;
}

fn join_set_spawn_raw(js: JoinSet, ctx: WorkerContext, tag: u64, arg0: i64, arg1: i64) -> u64 {
    let tid = baguio_spawn_raw(js.rt, ctx.worker_id, tag, arg0, arg1);
    baguio_join_set_attach(js.handle, tid);
    return tid;
}

fn join_set_spawn<T>(js: JoinSet, task: T) -> u64 {
    let bytes = encode_value(task);
    let tid = baguio_spawn_bytes(js.rt, -1, 0, bytes[..]);
    baguio_join_set_attach(js.handle, tid);
    return tid;
}

fn join_set_spawn<T>(js: JoinSet, ctx: WorkerContext, task: T) -> u64 {
    let bytes = encode_value(task);
    let tid = baguio_spawn_bytes(js.rt, ctx.worker_id, 0, bytes[..]);
    baguio_join_set_attach(js.handle, tid);
    return tid;
}

fn join_next_raw(js: JoinSet) -> JoinSetRawResult {
    var tid: u64 = 0;
    var val: i64 = 0;
    var st: i64 = 0;
    let has = baguio_join_set_wait_next_raw(js.handle, tid, val, st);
    return JoinSetRawResult { task_id: tid, value: val, status: st, has_task: has };
}

// Non-blocking poll: second return value is 1=popped, 0=pending tasks remain, -1=set empty.
fn try_join_next_raw(js: JoinSet) -> JoinSetRawResult, i64 {
    var tid: u64 = 0;
    var val: i64 = 0;
    var st: i64 = 0;
    let rc = baguio_join_set_try_next_raw(js.handle, tid, val, st);
    return JoinSetRawResult { task_id: tid, value: val, status: st, has_task: rc == 1 }, rc;
}

// Blocking typed join_next: returns (value, join_status, has_task).
fn join_next<R>(js: JoinSet) -> R, i64, bool {
    var tid: u64 = 0;
    var buf: u8[>..] = [];
    var st: i64 = 0;
    let has = baguio_join_set_wait_next_bytes(js.handle, tid, buf, st);
    if !has {
        return default<R>(), JOIN_PENDING, false;
    }
    if st != JOIN_COMPLETED {
        return default<R>(), st, true;
    }
    let val, ok = decode_value<R>(buf[..]);
    if !ok {
        return default<R>(), JOIN_CANCELLED, true;
    }
    return val, JOIN_COMPLETED, true;
}

// Non-blocking typed join_next: returns (value, join_status, try_state[1/0/-1]).
fn try_join_next<R>(js: JoinSet) -> R, i64, i64 {
    var tid: u64 = 0;
    var buf: u8[>..] = [];
    var st: i64 = 0;
    let rc = baguio_join_set_try_next_bytes(js.handle, tid, buf, st);
    if rc != 1 {
        return default<R>(), JOIN_PENDING, rc;
    }
    if st != JOIN_COMPLETED {
        return default<R>(), st, 1;
    }
    let val, ok = decode_value<R>(buf[..]);
    if !ok {
        return default<R>(), JOIN_CANCELLED, 1;
    }
    return val, JOIN_COMPLETED, 1;
}

fn watch_join_next(js: JoinSet, ctx: WorkerContext) -> bool {
    return baguio_join_set_register_waker(js.handle, ctx.task_id);
}

// ============================================================================
// TaskTracker
// ============================================================================

fn task_tracker_new(rt: Runtime) -> TaskTracker {
    return TaskTracker { handle: baguio_tracker_create(rt.handle) };
}

fn task_tracker_new() -> TaskTracker {
    return TaskTracker { handle: baguio_tracker_create(0) };
}

fn destroy(tr: TaskTracker) { baguio_tracker_destroy(tr.handle); }
fn tracker_enter(tr: TaskTracker) { baguio_tracker_enter(tr.handle); }
fn tracker_exit(tr: TaskTracker) { baguio_tracker_exit(tr.handle, -1); }
fn tracker_exit(tr: TaskTracker, ctx: WorkerContext) { baguio_tracker_exit(tr.handle, ctx.worker_id); }
fn track(tr: TaskTracker, h: JoinHandle) -> bool { baguio_tracker_track_task(tr.handle, h.task_id) }
fn close(tr: TaskTracker) -> bool { baguio_tracker_close(tr.handle, -1) }
fn close(tr: TaskTracker, ctx: WorkerContext) -> bool { baguio_tracker_close(tr.handle, ctx.worker_id) }
fn reopen(tr: TaskTracker) -> bool { baguio_tracker_reopen(tr.handle) }
fn is_closed(tr: TaskTracker) -> bool { baguio_tracker_is_closed(tr.handle) }
fn tracker_len(tr: TaskTracker) -> i64 { baguio_tracker_len(tr.handle) }
fn is_empty(tr: TaskTracker) -> bool { baguio_tracker_len(tr.handle) == 0 }
fn wait_blocking(tr: TaskTracker) { baguio_tracker_wait_blocking(tr.handle); }

fn watch_tracker(tr: TaskTracker, ctx: WorkerContext) -> bool {
    return baguio_tracker_register_waker(tr.handle, ctx.task_id);
}
