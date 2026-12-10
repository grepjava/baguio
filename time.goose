// baguio/time.goose — O(1) 6-level hierarchical timing wheel, deterministic
// mock clock (`time_pause` / `time_advance_ns`), `Interval` with
// `MissedTickBehavior`, and `timeout` combinators.
namespace baguio;

import .runtime;

const NS_PER_US: i64  = 1000;
const NS_PER_MS: i64  = 1000000;
const NS_PER_SEC: i64 = 1000000000;

// Interval MissedTickBehavior (mirrors tokio::time::MissedTickBehavior)
const MISSED_TICK_BURST: i64 = 0; // Fire missed ticks immediately to catch up
const MISSED_TICK_DELAY: i64 = 1; // Schedule next tick at now + period
const MISSED_TICK_SKIP: i64  = 2; // Skip missed ticks, preserving original phase

extern fn baguio_clock_ns() -> i64;
extern fn baguio_rt_now_ns(rt_handle: u64) -> i64;
extern fn baguio_time_pause(rt_handle: u64);
extern fn baguio_time_resume(rt_handle: u64);
extern fn baguio_time_set_auto_advance(rt_handle: u64, enabled: bool);
extern fn baguio_time_is_paused(rt_handle: u64) -> bool;
extern fn baguio_time_advance_ns(rt_handle: u64, delta_ns: i64) -> i64;
extern fn baguio_timer_after_ns(rt_handle: u64, delay_ns: i64, task_id: u64) -> u64;
extern fn baguio_timer_at_ns(rt_handle: u64, deadline_ns: i64, task_id: u64) -> u64;
extern fn baguio_timer_cancel(rt_handle: u64, timer_id: u64) -> bool;
extern fn baguio_timer_fire_due(rt_handle: u64, from_worker: i64) -> i64;
extern fn baguio_timer_active_count(rt_handle: u64) -> i64;

// ============================================================================
// Monotonic & Runtime Clock (Respects Paused / Mock Time)
// ============================================================================

fn now_ns() -> i64 { baguio_clock_ns() }
fn now_ns(rt: Runtime) -> i64 { baguio_rt_now_ns(rt.handle) }
fn now_ns(ctx: WorkerContext) -> i64 { baguio_rt_now_ns(ctx.rt) }

fn duration_us(us: i64) -> i64 { us * NS_PER_US }
fn duration_ms(ms: i64) -> i64 { ms * NS_PER_MS }
fn duration_secs(s: i64) -> i64 { s * NS_PER_SEC }

// ============================================================================
// Deterministic Mock Clock (tokio::time::pause / resume / advance)
// ============================================================================

fn time_pause(rt: Runtime) { baguio_time_pause(rt.handle); }
fn time_resume(rt: Runtime) { baguio_time_resume(rt.handle); }
fn time_set_auto_advance(rt: Runtime, enabled: bool) { baguio_time_set_auto_advance(rt.handle, enabled); }
fn time_is_paused(rt: Runtime) -> bool { baguio_time_is_paused(rt.handle) }
fn time_advance_ns(rt: Runtime, delta_ns: i64) -> i64 { baguio_time_advance_ns(rt.handle, delta_ns) }
fn time_advance_ms(rt: Runtime, delta_ms: i64) -> i64 { baguio_time_advance_ns(rt.handle, delta_ms * NS_PER_MS) }

// ============================================================================
// O(1) Hierarchical Timing Wheel Primitives
// ============================================================================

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

// Schedule a timer targeting an arbitrary task_id from any thread.
fn timer_after_ns(rt: Runtime, delay_ns: i64, task_id: u64) -> u64 {
    return baguio_timer_after_ns(rt.handle, delay_ns, task_id);
}

fn timer_at_ns(rt: Runtime, deadline_ns: i64, task_id: u64) -> u64 {
    return baguio_timer_at_ns(rt.handle, deadline_ns, task_id);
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

fn timer_active_count(rt: Runtime) -> i64 {
    return baguio_timer_active_count(rt.handle);
}

// ============================================================================
// Timeout Helpers for Runtime Tasks
// ============================================================================

fn timeout_after_ns(ctx: WorkerContext, delay_ns: i64) -> u64 {
    return baguio_timer_after_ns(ctx.rt, delay_ns, ctx.task_id);
}

fn timeout_after_ms(ctx: WorkerContext, delay_ms: i64) -> u64 {
    return baguio_timer_after_ns(ctx.rt, delay_ms * NS_PER_MS, ctx.task_id);
}

fn timeout_at_ns(ctx: WorkerContext, deadline_ns: i64) -> u64 {
    return baguio_timer_at_ns(ctx.rt, deadline_ns, ctx.task_id);
}

fn is_timeout(ctx: WorkerContext) -> bool {
    return ctx.wake_reason == WAKE_TIMEOUT;
}

// ============================================================================
// Interval with MissedTickBehavior (Burst / Delay / Skip)
// ============================================================================

struct Interval {
    period_ns: i64            = 1000000,
    next_tick_ns: i64         = 0,
    missed_tick_behavior: i64 = MISSED_TICK_BURST,
}

fn interval_at(start_ns: i64, period_ns: i64) -> Interval {
    let p = if period_ns > 0 { period_ns } else { 1 };
    return Interval {
        period_ns: p,
        next_tick_ns: start_ns,
        missed_tick_behavior: MISSED_TICK_BURST,
    };
}

fn interval_new(rt: Runtime, period_ns: i64) -> Interval {
    let p = if period_ns > 0 { period_ns } else { 1 };
    return interval_at(now_ns(rt) + p, p);
}

fn interval_ms(rt: Runtime, period_ms: i64) -> Interval {
    return interval_new(rt, period_ms * NS_PER_MS);
}

fn interval_set_missed_tick(iv: Interval&, behavior: i64) {
    iv.missed_tick_behavior = behavior;
}

// Advance interval after a tick has been observed at `cur_now_ns` and return
// the deadline for the next tick according to `missed_tick_behavior`.
fn interval_next_deadline(iv: Interval&, cur_now_ns: i64) -> i64 {
    let p = if iv.period_ns > 0 { iv.period_ns } else { 1 };
    if iv.missed_tick_behavior == MISSED_TICK_DELAY {
        iv.next_tick_ns = cur_now_ns + p;
    } else if iv.missed_tick_behavior == MISSED_TICK_SKIP {
        if cur_now_ns < iv.next_tick_ns {
            iv.next_tick_ns += p;
        } else {
            let behind = cur_now_ns - iv.next_tick_ns;
            let steps = (behind / p) + 1;
            iv.next_tick_ns += steps * p;
        }
    } else {
        // MISSED_TICK_BURST: advance by exactly one period so missed ticks fire immediately.
        iv.next_tick_ns += p;
    }
    return iv.next_tick_ns;
}

// Arm the wheel timer for the interval's current `next_tick_ns`.
fn interval_arm(ctx: WorkerContext, iv: Interval) -> u64 {
    return baguio_timer_at_ns(ctx.rt, iv.next_tick_ns, ctx.task_id);
}

fn interval_reset(iv: Interval&, cur_now_ns: i64) {
    let p = if iv.period_ns > 0 { iv.period_ns } else { 1 };
    iv.next_tick_ns = cur_now_ns + p;
}

fn interval_reset_at(iv: Interval&, deadline_ns: i64) {
    iv.next_tick_ns = deadline_ns;
}
