// baguio/blocking.goose — Dedicated dynamic blocking thread pool (`spawn_blocking`)
// and in-place blocking (`block_in_place`) for CPU-bound or synchronous OS work.
namespace baguio;

import std;
import .runtime;
import .time;

// ============================================================================
// Native FFI Bindings (src/baguio_blocking.c & src/baguio.c)
// ============================================================================

extern fn baguio_sleep_ns(ns: i64);
extern fn baguio_spawn_blocking_sleep_ms(rt_handle: u64, from_worker: i64, delay_ms: i64, result_val: i64) -> u64;

extern fn baguio_blocking_enqueue_raw(rt_handle: u64, from_worker: i64, tag: u64, arg0: i64, arg1: i64, spawn_slot_out: i64&) -> u64;
extern fn baguio_blocking_enqueue_bytes(rt_handle: u64, from_worker: i64, tag: u64, payload: const u8[:], spawn_slot_out: i64&) -> u64;
extern fn baguio_blocking_register_goose_tid(rt_handle: u64, slot_id: i64, tid: i64);
extern fn baguio_blocking_next_goose(rt_handle: u64, slot_id: i64, out: PoppedTask&) -> bool;
extern fn baguio_blocking_finish_if_running(rt_handle: u64, task_id: u64);

extern fn baguio_block_in_place_enter(rt_handle: u64, worker_id: i64) -> i64;
extern fn baguio_block_in_place_exit(rt_handle: u64, worker_id: i64);

// ============================================================================
// OS Blocking Sleep Helpers (for blocking workers & tests)
// ============================================================================

fn sleep_blocking_ns(ns: i64) {
    baguio_sleep_ns(ns);
}

fn sleep_blocking_ms(ms: i64) {
    if ms > 0 {
        baguio_sleep_ns(ms * NS_PER_MS);
    }
}

// ============================================================================
// Lane A: Native C Blocking Pool Jobs (zero Goose thread_fn boilerplate)
// ============================================================================

// Spawn a blocking sleep job on the native OS blocking thread pool.
// Returns a standard JoinHandle that completes with `result_val` after `delay_ms`.
fn spawn_blocking_sleep_ms(rt: Runtime, delay_ms: i64, result_val: i64) -> JoinHandle {
    let id = baguio_spawn_blocking_sleep_ms(rt.handle, -1, delay_ms, result_val);
    return JoinHandle { rt: rt.handle, task_id: id };
}

fn spawn_blocking_sleep_ms(ctx: WorkerContext, delay_ms: i64, result_val: i64) -> JoinHandle {
    let id = baguio_spawn_blocking_sleep_ms(ctx.rt, ctx.worker_id, delay_ms, result_val);
    return JoinHandle { rt: ctx.rt, task_id: id };
}

// ============================================================================
// Lane B: Dynamic Goose `thread_fn` Blocking Thread Pool
// ============================================================================

fn spawn_blocking_raw<W>(rt: Runtime, tag: u64, arg0: i64, arg1: i64) -> JoinHandle {
    reap_blocking_workers(rt);
    var spawn_slot: i64 = -1;
    let id = baguio_blocking_enqueue_raw(rt.handle, -1, tag, arg0, arg1, spawn_slot);
    if spawn_slot >= 0 {
        let tid = thread_spawn(W, rt, spawn_slot);
        baguio_blocking_register_goose_tid(rt.handle, spawn_slot, tid);
    }
    return JoinHandle { rt: rt.handle, task_id: id };
}

fn spawn_blocking_raw<W>(rt: Runtime, arg0: i64, arg1: i64) -> JoinHandle {
    return spawn_blocking_raw(rt, 0, arg0, arg1, W);
}

fn spawn_blocking_raw<W>(ctx: WorkerContext, tag: u64, arg0: i64, arg1: i64) -> JoinHandle {
    let rt = Runtime { handle: ctx.rt };
    reap_blocking_workers(rt);
    var spawn_slot: i64 = -1;
    let id = baguio_blocking_enqueue_raw(ctx.rt, ctx.worker_id, tag, arg0, arg1, spawn_slot);
    if spawn_slot >= 0 {
        let tid = thread_spawn(W, rt, spawn_slot);
        baguio_blocking_register_goose_tid(ctx.rt, spawn_slot, tid);
    }
    return JoinHandle { rt: ctx.rt, task_id: id };
}

fn spawn_blocking_raw<W>(ctx: WorkerContext, arg0: i64, arg1: i64) -> JoinHandle {
    return spawn_blocking_raw(ctx, 0, arg0, arg1, W);
}

fn spawn_blocking<T, W>(rt: Runtime, job: T) -> JoinHandle {
    reap_blocking_workers(rt);
    let bytes = encode_value(job);
    var spawn_slot: i64 = -1;
    let id = baguio_blocking_enqueue_bytes(rt.handle, -1, 0, bytes[..], spawn_slot);
    if spawn_slot >= 0 {
        let tid = thread_spawn(W, rt, spawn_slot);
        baguio_blocking_register_goose_tid(rt.handle, spawn_slot, tid);
    }
    return JoinHandle { rt: rt.handle, task_id: id };
}

fn spawn_blocking<T, W>(ctx: WorkerContext, job: T) -> JoinHandle {
    let rt = Runtime { handle: ctx.rt };
    reap_blocking_workers(rt);
    let bytes = encode_value(job);
    var spawn_slot: i64 = -1;
    let id = baguio_blocking_enqueue_bytes(ctx.rt, ctx.worker_id, 0, bytes[..], spawn_slot);
    if spawn_slot >= 0 {
        let tid = thread_spawn(W, rt, spawn_slot);
        baguio_blocking_register_goose_tid(ctx.rt, spawn_slot, tid);
    }
    return JoinHandle { rt: ctx.rt, task_id: id };
}

fn spawn_blocking_tagged<T, W>(rt: Runtime, tag: u64, job: T) -> JoinHandle {
    reap_blocking_workers(rt);
    let bytes = encode_value(job);
    var spawn_slot: i64 = -1;
    let id = baguio_blocking_enqueue_bytes(rt.handle, -1, tag, bytes[..], spawn_slot);
    if spawn_slot >= 0 {
        let tid = thread_spawn(W, rt, spawn_slot);
        baguio_blocking_register_goose_tid(rt.handle, spawn_slot, tid);
    }
    return JoinHandle { rt: rt.handle, task_id: id };
}

fn spawn_blocking_tagged<T, W>(ctx: WorkerContext, tag: u64, job: T) -> JoinHandle {
    let rt = Runtime { handle: ctx.rt };
    reap_blocking_workers(rt);
    let bytes = encode_value(job);
    var spawn_slot: i64 = -1;
    let id = baguio_blocking_enqueue_bytes(ctx.rt, ctx.worker_id, tag, bytes[..], spawn_slot);
    if spawn_slot >= 0 {
        let tid = thread_spawn(W, rt, spawn_slot);
        baguio_blocking_register_goose_tid(ctx.rt, spawn_slot, tid);
    }
    return JoinHandle { rt: ctx.rt, task_id: id };
}

fn complete_blocking_raw(ctx: WorkerContext, value: i64) {
    baguio_task_complete_raw(ctx.rt, -1, ctx.task_id, value);
}

fn complete_blocking<R>(ctx: WorkerContext, value: R) {
    let bytes = encode_value(value);
    baguio_task_complete_bytes(ctx.rt, -1, ctx.task_id, bytes[..]);
}

// Worker loop for Goose `thread_fn W(rt: Runtime, slot_id: i64)` raw blocking workers.
fn run_blocking_raw_worker<F>(rt: Runtime, slot_id: i64) {
    var popped = PoppedTask { .. };
    while baguio_blocking_next_goose(rt.handle, slot_id, popped) {
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: -1,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx);
        baguio_blocking_finish_if_running(rt.handle, popped.task_id);
    }
}

// Worker loop for Goose `thread_fn W(rt: Runtime, slot_id: i64)` typed blocking workers.
fn run_blocking_worker<T, F>(rt: Runtime, slot_id: i64) {
    var popped = PoppedTask { .. };
    var buf: u8[>..] = [];
    while baguio_blocking_next_goose(rt.handle, slot_id, popped) {
        buf.clear();
        let read_ok = baguio_task_read_payload(rt.handle, popped.task_id, buf);
        if !read_ok {
            baguio_task_complete_raw(rt.handle, -1, popped.task_id, 0);
            continue;
        }
        let job, dec_ok = decode_value<T>(buf[..]);
        if !dec_ok {
            baguio_task_complete_raw(rt.handle, -1, popped.task_id, 0);
            continue;
        }
        var ctx = WorkerContext {
            rt: rt.handle,
            worker_id: -1,
            task_id: popped.task_id,
            tag: popped.tag,
            arg0: popped.arg0,
            arg1: popped.arg1,
            budget: popped.budget,
            wake_reason: popped.wake_reason,
            settled: false,
        };
        F(ctx, job);
        baguio_blocking_finish_if_running(rt.handle, popped.task_id);
    }
}

// ============================================================================
// In-Place Blocking (`tokio::task::block_in_place`)
// ============================================================================

// Offload this worker's remaining LIFO + local deque tasks to the global queue
// and unpark sibling workers before running synchronous blocking work in place.
// Returns the number of local tasks offloaded to siblings.
fn block_in_place_enter(ctx: WorkerContext) -> i64 {
    return baguio_block_in_place_enter(ctx.rt, ctx.worker_id);
}

fn block_in_place_exit(ctx: WorkerContext) {
    baguio_block_in_place_exit(ctx.rt, ctx.worker_id);
}

// Execute a blocking closure/function in place on the current worker thread
// after offloading all remaining local tasks to sibling workers.
fn block_in_place<R, F>(ctx: WorkerContext) -> R {
    baguio_block_in_place_enter(ctx.rt, ctx.worker_id);
    let res = F();
    baguio_block_in_place_exit(ctx.rt, ctx.worker_id);
    return res;
}

fn block_in_place_void<F>(ctx: WorkerContext) {
    baguio_block_in_place_enter(ctx.rt, ctx.worker_id);
    F();
    baguio_block_in_place_exit(ctx.rt, ctx.worker_id);
}
