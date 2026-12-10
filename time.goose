// baguio/time.goose — Integrated monotonic clock & timer driver.
namespace baguio;

import .runtime;

const NS_PER_US: i64  = 1000;
const NS_PER_MS: i64  = 1000000;
const NS_PER_SEC: i64 = 1000000000;

extern fn baguio_clock_ns() -> i64;
extern fn baguio_timer_after_ns(rt_handle: u64, delay_ns: i64, task_id: u64) -> u64;
extern fn baguio_timer_at_ns(rt_handle: u64, deadline_ns: i64, task_id: u64) -> u64;
extern fn baguio_timer_cancel(rt_handle: u64, timer_id: u64) -> bool;
extern fn baguio_timer_fire_due(rt_handle: u64, from_worker: i64) -> i64;

fn now_ns() -> i64 { baguio_clock_ns() }
fn duration_us(us: i64) -> i64 { us * NS_PER_US }
fn duration_ms(ms: i64) -> i64 { ms * NS_PER_MS }
fn duration_secs(s: i64) -> i64 { s * NS_PER_SEC }

// Schedule a timer to wake the current task after `delay_ns` nanoseconds.
// Pair with `park(ctx, state)` or `park_raw(ctx, a, b)`.
fn timer_after_ns(ctx: WorkerContext, delay_ns: i64) -> u64 {
    return baguio_timer_after_ns(ctx.rt, delay_ns, ctx.task_id);
}

fn timer_after_ms(ctx: WorkerContext, delay_ms: i64) -> u64 {
    return baguio_timer_after_ns(ctx.rt, delay_ms * NS_PER_MS, ctx.task_id);
}

fn timer_at_ns(ctx: WorkerContext, deadline_ns: i64) -> u64 {
    return baguio_timer_at_ns(ctx.rt, deadline_ns, ctx.task_id);
}

fn timer_cancel(rt: Runtime, timer_id: u64) -> bool {
    return baguio_timer_cancel(rt.handle, timer_id);
}

fn timer_cancel(ctx: WorkerContext, timer_id: u64) -> bool {
    return baguio_timer_cancel(ctx.rt, timer_id);
}

fn fire_due_timers(rt: Runtime) -> i64 {
    return baguio_timer_fire_due(rt.handle, -1);
}
