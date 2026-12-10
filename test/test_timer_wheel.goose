// test_timer_wheel.goose — Comprehensive Phase 3 test suite:
//   1. 100,000 concurrent timers across all 6 hierarchical wheel levels (1 ms to
//      300 days via deterministic paused clock + auto_advance), verifying exact
//      chronological order across all levels and active_count == 0.
//   2. Random/50% cancellations of 10,000 timers, generation ABA safety on
//      recycled slab slots, explicit time_advance_ns, and monotonic time_resume.
//   3. Interval accuracy for MISSED_TICK_BURST, MISSED_TICK_DELAY, and
//      MISSED_TICK_SKIP under deterministic mock clock.
//   4. timeout combinators for both Runtime tasks (multi-worker paused auto-advance)
//      and CoroRuntime coroutines (TimeoutRecv, TimeoutNotify, TimeoutOneshot,
//      TimeoutJoin, SleepUntil) with ABA-free race safety and zero timer leaks.
//   5. Benchmark of 1,000,000 timer insert+cancel cycles asserting > 2M ops/sec.
import std;
import baguio from "..";

// ============================================================================
// Part 1 Handler: 100,000 Concurrent Timers Across All 6 Wheel Levels
// ============================================================================

fn handle_wheel_bulk(ctx: baguio::WorkerContext) {
    if ctx.tag == 0 {
        // Bulk timer task: arg0 == 0 (arm), arg0 == 1 (fired), arg1 == deadline_ns
        if ctx.arg0 == 0 {
            baguio::timer_at_ns(ctx, ctx.arg1);
            baguio::park_raw(ctx, 1, ctx.arg1);
            return;
        }
        assert(baguio::is_timeout(ctx));
        assert(baguio::now_ns(ctx) >= ctx.arg1);
        baguio::complete_raw(ctx, 1);
        return;
    }

    // Ordered probe task: tag == probe_ch.handle, arg0 == probe_idx (arm) / 1000 + probe_idx (fired)
    if ctx.arg0 < 1000 {
        baguio::timer_at_ns(ctx, ctx.arg1);
        baguio::park_raw(ctx, 1000 + ctx.arg0, ctx.arg1);
        return;
    }
    assert(baguio::is_timeout(ctx));
    assert(baguio::now_ns(ctx) >= ctx.arg1);
    let ch = baguio::Channel { handle: ctx.tag };
    let st = baguio::try_send_raw(ch, ctx.arg0 - 1000);
    assert(st == baguio::CH_OK);
    baguio::complete_raw(ctx, 1);
}

// ============================================================================
// Part 3 Handler: Interval (Burst / Delay / Skip)
// ============================================================================

struct IntervalTask {
    iv: baguio::Interval,
    t0_ns: i64,
    ticks_done: i64,
    target_ticks: i64,
    stall_on_tick: i64,
    stall_ms: i64,
    armed: bool,
    out_ch: baguio::Channel,
}

fn handle_interval_task(ctx: baguio::WorkerContext, task: IntervalTask) {
    var st = task;
    if !st.armed {
        st.armed = true;
        baguio::interval_arm(ctx, st.iv);
        baguio::park(ctx, st);
        return;
    }

    assert(baguio::is_timeout(ctx));
    let rt = baguio::runtime(ctx);
    let fired_ms = (baguio::now_ns(ctx) - st.t0_ns) / baguio::NS_PER_MS;
    let send_st = baguio::try_send_raw(st.out_ch, fired_ms);
    assert(send_st == baguio::CH_OK);

    st.ticks_done++;
    if st.ticks_done == st.stall_on_tick {
        // Simulate a slow tick handler that stalls virtual time past multiple periods.
        baguio::time_advance_ms(rt, st.stall_ms);
    }

    if st.ticks_done >= st.target_ticks {
        baguio::complete_raw(ctx, st.ticks_done);
        return;
    }

    let cur_now = baguio::now_ns(ctx);
    baguio::interval_next_deadline(st.iv, cur_now);
    baguio::interval_arm(ctx, st.iv);
    baguio::park(ctx, st);
}

// ============================================================================
// Part 4A Handler: Multi-worker Runtime Timeout Combinators
// ============================================================================

struct RtTimeoutTask {
    mode: i64, // 0 = expect timeout, 1 = expect ready before timeout, 2 = delayed sender
    ch: baguio::Channel,
    out_ch: baguio::Channel,
    timeout_ms: i64,
    send_delay_ms: i64,
    send_val: i64,
    timer_id: u64,
    phase: i64,
}

fn handle_rt_timeout(ctx: baguio::WorkerContext, task: RtTimeoutTask) {
    var st = task;
    if st.mode == 2 {
        // Delayed sender task
        if st.phase == 0 {
            st.phase = 1;
            baguio::timer_after_ms(ctx, st.send_delay_ms);
            baguio::park(ctx, st);
            return;
        }
        let s = baguio::try_send_raw(st.ch, st.send_val);
        assert(s == baguio::CH_OK);
        baguio::complete_raw(ctx, 1);
        return;
    }

    // Receiver with timeout (mode 0 or mode 1)
    if st.phase == 0 {
        let v, rc = baguio::try_recv_raw(st.ch);
        if rc == baguio::CH_OK {
            baguio::try_send_raw(st.out_ch, v);
            baguio::complete_raw(ctx, 1);
            return;
        }
        st.phase = 1;
        st.timer_id = baguio::timeout_after_ms(ctx, st.timeout_ms);
        let registered = baguio::watch_recv(st.ch, ctx);
        if !registered {
            // Item arrived concurrently before watch registered
            baguio::timer_cancel(ctx, st.timer_id);
            let v2, rc2 = baguio::try_recv_raw(st.ch);
            assert(rc2 == baguio::CH_OK);
            baguio::try_send_raw(st.out_ch, v2);
            baguio::complete_raw(ctx, 1);
            return;
        }
        baguio::park(ctx, st);
        return;
    }

    if baguio::is_timeout(ctx) {
        baguio::try_send_raw(st.out_ch, -999);
        baguio::complete_raw(ctx, 0);
        return;
    }

    // Woken by channel readiness before timeout: cancel timeout timer cleanly.
    let cancelled = baguio::timer_cancel(ctx, st.timer_id);
    assert(cancelled);
    let v, rc = baguio::try_recv_raw(st.ch);
    assert(rc == baguio::CH_OK);
    baguio::try_send_raw(st.out_ch, v);
    baguio::complete_raw(ctx, 1);
}

thread_fn rt_timeout_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<RtTimeoutTask>(rt, worker_id) { ctx, task =>
        handle_rt_timeout(ctx, task);
    };
}

// ============================================================================
// Part 4B Handler: CoroRuntime Timeout Combinators & ABA-Free Race Safety
// ============================================================================

coro fn timeout_coro(
    mode: i64,
    ch: baguio::Channel,
    notify: baguio::Notify,
    os: baguio::Oneshot,
    jh: baguio::JoinHandle,
    out_ch: baguio::Channel
) yield baguio::Wait resume baguio::Event {
    if mode == 1 {
        // TimeoutRecv -> expect Timeout
        let ev = yield baguio::wait_timeout_recv_ms(ch, 15);
        let code = if ev == baguio::Event.Timeout { 101 } else { -1 };
        baguio::try_send_raw(out_ch, code);
    } else if mode == 2 {
        // TimeoutRecv -> expect Ready before 500ms timeout
        let ev = yield baguio::wait_timeout_recv_ms(ch, 500);
        if ev == baguio::Event.Ready {
            let v, rc = baguio::try_recv_raw(ch);
            let code = if rc == baguio::CH_OK { v } else { -2 };
            baguio::try_send_raw(out_ch, code);
        } else {
            baguio::try_send_raw(out_ch, -3);
        }
    } else if mode == 3 {
        // TimeoutNotify -> expect Timeout
        let ev = yield baguio::wait_timeout_notify_ms(notify, 15);
        let code = if ev == baguio::Event.Timeout { 103 } else { -4 };
        baguio::try_send_raw(out_ch, code);
    } else if mode == 4 {
        // TimeoutNotify -> expect Ready before 500ms timeout
        let ev = yield baguio::wait_timeout_notify_ms(notify, 500);
        let code = if ev == baguio::Event.Ready { 104 } else { -5 };
        baguio::try_send_raw(out_ch, code);
    } else if mode == 5 {
        // TimeoutOneshot -> expect Timeout
        let ev = yield baguio::wait_timeout_oneshot_ms(os, 15);
        let code = if ev == baguio::Event.Timeout { 105 } else { -6 };
        baguio::try_send_raw(out_ch, code);
    } else if mode == 6 {
        // TimeoutOneshot -> expect Ready before 500ms timeout
        let ev = yield baguio::wait_timeout_oneshot_ms(os, 500);
        if ev == baguio::Event.Ready {
            let v, rc = baguio::try_recv_raw(os);
            let code = if rc == baguio::CH_OK { v } else { -7 };
            baguio::try_send_raw(out_ch, code);
        } else {
            baguio::try_send_raw(out_ch, -8);
        }
    } else if mode == 7 {
        // TimeoutJoin -> expect Timeout on slow task
        let ev = yield baguio::wait_timeout_join_ms(jh, 15);
        let code = if ev == baguio::Event.Timeout { 107 } else { -9 };
        baguio::try_send_raw(out_ch, code);
    } else if mode == 8 {
        // TimeoutJoin -> expect Ready on fast task
        let ev = yield baguio::wait_timeout_join_ms(jh, 500);
        let code = if ev == baguio::Event.Ready { 108 } else { -10 };
        baguio::try_send_raw(out_ch, code);
    } else if mode == 9 {
        // SleepUntil absolute monotonic deadline
        let target = baguio::now_ns() + 15 * baguio::NS_PER_MS;
        yield baguio::wait_sleep_until(target);
        let ok = if baguio::now_ns() >= target { 109 } else { -11 };
        baguio::try_send_raw(out_ch, ok);
    }
}

fn step_timeout_coro(f: timeout_coro&, ev: baguio::Event) -> baguio::PollStep {
    return baguio::poll_coro(f, ev);
}

thread_fn coro_timeout_worker(rt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<timeout_coro>(rt, worker_id, step_timeout_coro);
}

// ============================================================================
// Helpers
// ============================================================================

fn run_interval_case(behavior: i64, target_ticks: i64) -> i64[>..] {
    let rt = baguio::runtime_current_thread(baguio::Config { start_paused: 1, .. });
    let t0 = baguio::now_ns(rt);
    let out_ch = baguio::channel_new(rt, 32);

    var iv = baguio::interval_ms(rt, 10);
    baguio::interval_set_missed_tick(iv, behavior);

    let task = IntervalTask {
        iv: iv,
        t0_ns: t0,
        ticks_done: 0,
        target_ticks: target_ticks,
        stall_on_tick: 1,
        stall_ms: 35,
        armed: false,
        out_ch: out_ch,
    };
    let h = baguio::spawn(rt, task);
    baguio::run_until_idle<IntervalTask>(rt) { ctx, t =>
        handle_interval_task(ctx, t);
    };
    let done_count, ok = baguio::join_take_raw(h);
    assert(ok && done_count == target_ticks);
    assert(baguio::timer_active_count(rt) == 0);

    var stamps: i64[>..] = [];
    for i in target_ticks {
        let v, rc = baguio::try_recv_raw(out_ch);
        assert(rc == baguio::CH_OK);
        stamps.push(v);
    }

    baguio::destroy(out_ch);
    baguio::destroy(rt);
    return stamps;
}

fn main() {
    // ========================================================================
    // Part 1: 100,000 Concurrent Timers Across All 6 Wheel Levels (Paused)
    // ========================================================================
    let wall_p1_start = baguio::now_ns();
    let rt1 = baguio::runtime_current_thread(baguio::Config { start_paused: 1, .. });
    assert(baguio::time_is_paused(rt1));

    let t0 = baguio::now_ns(rt1);
    let probe_ch = baguio::channel_new(rt1, 128);

    // 60 strictly ordered probes covering every level 0..5 (1ms .. 300 days)
    let ms = baguio::NS_PER_MS;
    let sec = baguio::NS_PER_SEC;
    let min = 60 * sec;
    let hour = 3600 * sec;
    let day = 86400 * sec;

    var probe_delays: i64[>..] = [];
    for k in 10 { probe_delays.push((1 + k * 6) * ms); }               // Level 0: 1..55 ms
    for k in 10 { probe_delays.push((100 + k * 350) * ms); }           // Level 1: 100..3250 ms
    for k in 10 { probe_delays.push((5 + k * 25) * sec); }             // Level 2: 5..230 s
    for k in 10 { probe_delays.push((5 + k * 25) * min); }             // Level 3: 5..230 min
    for k in 10 { probe_delays.push((5 + k * 25) * hour); }            // Level 4: 5..230 hours
    for k in 10 { probe_delays.push((15 + k * 30) * day); }            // Level 5: 15..285 days

    // Spawn probes in reverse order to verify wheel sorts them chronologically!
    var p: i64 = 59;
    while p >= 0 {
        baguio::spawn_detached_raw(rt1, probe_ch.handle, p, t0 + probe_delays[p]);
        p--;
    }

    // Spawn 100,000 concurrent bulk timers spread across all 6 wheel levels
    let bulk_n: i64 = 100000;
    for i in bulk_n {
        let lvl = i % 6;
        var delay: i64 = ms;
        if lvl == 0 {
            delay = (1 + (i % 60)) * ms;
        } else if lvl == 1 {
            delay = (64 + (i % 3900)) * ms;
        } else if lvl == 2 {
            delay = (5 + (i % 250)) * sec;
        } else if lvl == 3 {
            delay = (5 + (i % 250)) * min;
        } else if lvl == 4 {
            delay = (5 + (i % 250)) * hour;
        } else {
            delay = (14 + (i % 300)) * day;
        }
        baguio::spawn_detached_raw(rt1, 0, 0, t0 + delay);
    }

    baguio::run_raw_until_idle(rt1) { ctx =>
        handle_wheel_bulk(ctx);
    };

    let wall_p1_ms = (baguio::now_ns() - wall_p1_start) / ms;
    let m1 = baguio::metrics(rt1);
    assert(m1.tasks_completed == bulk_n + 60);
    assert(m1.timers_fired == bulk_n + 60);
    assert(baguio::timer_active_count(rt1) == 0);
    // Virtual clock must have jumped >= 285 days in milliseconds of wall time!
    let virtual_days = (baguio::now_ns(rt1) - t0) / day;
    assert(virtual_days >= 285);
    assert(wall_p1_ms < 5000);

    // Verify all 60 probes across levels 0..5 fired in exact chronological order 0..59
    for k in 60 {
        let got, rc = baguio::try_recv_raw(probe_ch);
        assert(rc == baguio::CH_OK);
        assert(got == k);
    }
    baguio::destroy(probe_ch);
    baguio::destroy(rt1);

    // ========================================================================
    // Part 2: 50% Cancellations, Generation ABA Safety, Manual Advance & Resume
    // ========================================================================
    let rt2 = baguio::runtime_current_thread(baguio::Config { start_paused: 1, .. });
    baguio::time_set_auto_advance(rt2, false);

    let cancel_n: i64 = 10000;
    var tids: u64[>..] = [];
    for i in cancel_n {
        let lvl = i % 6;
        var delay: i64 = ms;
        if lvl == 0 { delay = (2 + (i % 50)) * ms; }
        else if lvl == 1 { delay = (100 + (i % 3000)) * ms; }
        else if lvl == 2 { delay = (10 + (i % 200)) * sec; }
        else if lvl == 3 { delay = (10 + (i % 200)) * min; }
        else if lvl == 4 { delay = (10 + (i % 200)) * hour; }
        else { delay = (20 + (i % 200)) * day; }
        tids.push(baguio::timer_after_ns(rt2, delay, 0));
    }
    assert(baguio::timer_active_count(rt2) == cancel_n);

    // Cancel all odd indices (5,000 timers) and verify double-cancel returns false
    var cancelled_ids: u64[>..] = [];
    for i in cancel_n {
        if (i % 2) == 1 {
            assert(baguio::timer_cancel(rt2, tids[i]));
            assert(!baguio::timer_cancel(rt2, tids[i]));
            cancelled_ids.push(tids[i]);
        }
    }
    assert(baguio::timer_active_count(rt2) == 5000);

    // Re-allocate 5,000 timers into recycled slab slots; verify stale IDs cannot cancel them!
    var recycled_ids: u64[>..] = [];
    for i in 5000 {
        recycled_ids.push(baguio::timer_after_ns(rt2, 50 * day, 0));
    }
    assert(baguio::timer_active_count(rt2) == 10000);
    for old_id in cancelled_ids {
        assert(!baguio::timer_cancel(rt2, old_id));
    }
    assert(baguio::timer_active_count(rt2) == 10000);

    // Cleanly cancel the 5,000 recycled timers
    for rid in recycled_ids {
        assert(baguio::timer_cancel(rt2, rid));
    }
    assert(baguio::timer_active_count(rt2) == 5000);

    // Explicitly advance mock clock by 365 days -> fires the 5,000 surviving timers
    let before_adv = baguio::now_ns(rt2);
    let after_adv = baguio::time_advance_ns(rt2, 365 * day);
    assert(after_adv == before_adv + 365 * day);
    assert(baguio::timer_active_count(rt2) == 0);
    let m2 = baguio::metrics(rt2);
    assert(m2.timers_fired == 5000);

    // Resume clock and verify monotonicity (time does not jump backwards!)
    baguio::time_resume(rt2);
    assert(!baguio::time_is_paused(rt2));
    let after_resume = baguio::now_ns(rt2);
    assert(after_resume >= after_adv);
    baguio::destroy(rt2);

    // ========================================================================
    // Part 3: Interval MissedTickBehavior (Burst / Delay / Skip)
    // ========================================================================
    let burst = run_interval_case(baguio::MISSED_TICK_BURST, 5);
    assert(burst.len == 5);
    assert(burst[0] == 10 && burst[1] == 45 && burst[2] == 45 && burst[3] == 45 && burst[4] == 50);

    let delay_iv = run_interval_case(baguio::MISSED_TICK_DELAY, 4);
    assert(delay_iv.len == 4);
    assert(delay_iv[0] == 10 && delay_iv[1] == 55 && delay_iv[2] == 65 && delay_iv[3] == 75);

    let skip_iv = run_interval_case(baguio::MISSED_TICK_SKIP, 4);
    assert(skip_iv.len == 4);
    assert(skip_iv[0] == 10 && skip_iv[1] == 50 && skip_iv[2] == 60 && skip_iv[3] == 70);

    // ========================================================================
    // Part 4A: Multi-worker Runtime Timeout Combinators (Paused Auto-Advance)
    // ========================================================================
    let rt4 = baguio::runtime_new(baguio::Config { num_workers: 4, start_paused: 1, .. });
    let w4 = baguio::start_workers(rt4, rt_timeout_worker);

    let ch_to = baguio::channel_new(rt4, 4);
    let ch_ok = baguio::channel_new(rt4, 4);
    let out4a = baguio::channel_new(rt4, 4);
    let out4b = baguio::channel_new(rt4, 4);

    // Case A: empty channel with 5-second timeout -> auto-advance fires timeout immediately
    let h_to = baguio::spawn(rt4, RtTimeoutTask {
        mode: 0, ch: ch_to, out_ch: out4a, timeout_ms: 5000, send_delay_ms: 0, send_val: 0, timer_id: 0, phase: 0,
    });
    // Case B: channel receives 4242 after 10ms vs 5-second timeout -> succeeds and cancels timer
    let h_ok = baguio::spawn(rt4, RtTimeoutTask {
        mode: 1, ch: ch_ok, out_ch: out4b, timeout_ms: 5000, send_delay_ms: 0, send_val: 0, timer_id: 0, phase: 0,
    });
    let h_snd = baguio::spawn(rt4, RtTimeoutTask {
        mode: 2, ch: ch_ok, out_ch: out4b, timeout_ms: 0, send_delay_ms: 10, send_val: 4242, timer_id: 0, phase: 0,
    });

    baguio::wait_idle(rt4);
    let r_to, ok_to = baguio::join_take_raw(h_to);
    let r_ok, ok_ok = baguio::join_take_raw(h_ok);
    let r_snd, ok_snd = baguio::join_take_raw(h_snd);
    assert(ok_to && r_to == 0);
    assert(ok_ok && r_ok == 1);
    assert(ok_snd && r_snd == 1);

    let v_to, rc_to = baguio::try_recv_raw(out4a);
    let v_ok, rc_ok = baguio::try_recv_raw(out4b);
    assert(rc_to == baguio::CH_OK && v_to == -999);
    assert(rc_ok == baguio::CH_OK && v_ok == 4242);
    assert(baguio::timer_active_count(rt4) == 0);

    baguio::destroy(ch_to);
    baguio::destroy(ch_ok);
    baguio::destroy(out4a);
    baguio::destroy(out4b);
    baguio::close(rt4, w4);

    // ========================================================================
    // Part 4B: CoroRuntime Timeout Combinators (ABA-free, Zero Leaks)
    // ========================================================================
    let crt = baguio::coro_runtime_new(2);
    let cw = baguio::coro_start_workers(crt, coro_timeout_worker);
    let helper_rt = baguio::runtime_new(1);

    let c_ch_to = baguio::channel_new(helper_rt, 4);
    let c_ch_ok = baguio::channel_new(helper_rt, 4);
    let c_n_to  = baguio::notify_new(helper_rt);
    let c_n_ok  = baguio::notify_new(helper_rt);
    let c_os_to = baguio::oneshot_new(helper_rt);
    let c_os_ok = baguio::oneshot_new(helper_rt);
    let c_out   = baguio::channel_new(helper_rt, 32);

    let slow_jh = baguio::spawn_blocking_sleep_ms(helper_rt, 120, 777);
    let fast_jh = baguio::spawn_blocking_sleep_ms(helper_rt, 10, 888);

    let coro_t0 = baguio::now_ns();
    baguio::coro_spawn(crt, timeout_coro { mode: 1, ch: c_ch_to, notify: c_n_to, os: c_os_to, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 2, ch: c_ch_ok, notify: c_n_to, os: c_os_to, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 3, ch: c_ch_to, notify: c_n_to, os: c_os_to, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 4, ch: c_ch_to, notify: c_n_ok, os: c_os_to, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 5, ch: c_ch_to, notify: c_n_to, os: c_os_to, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 6, ch: c_ch_to, notify: c_n_to, os: c_os_ok, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 7, ch: c_ch_to, notify: c_n_to, os: c_os_to, jh: slow_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 8, ch: c_ch_to, notify: c_n_to, os: c_os_to, jh: fast_jh, out_ch: c_out });
    baguio::coro_spawn(crt, timeout_coro { mode: 9, ch: c_ch_to, notify: c_n_to, os: c_os_to, jh: slow_jh, out_ch: c_out });

    // Deliver early signals (5ms) for the "expect Ready" coroutines
    baguio::sleep_blocking_ms(5);
    baguio::try_send_raw(c_ch_ok, 202);
    baguio::notify_one(c_n_ok);
    baguio::send_raw(c_os_ok, 206);

    baguio::coro_wait_idle(crt);
    let coro_elapsed_ms = (baguio::now_ns() - coro_t0) / ms;

    // Late sends AFTER timeout to prove stale C wakers are safely discarded without crashes/leaks!
    baguio::try_send_raw(c_ch_to, 9999);
    baguio::notify_one(c_n_to);
    baguio::send_raw(c_os_to, 9999);

    var coro_sum: i64 = 0;
    for i in 9 {
        let v, rc = baguio::try_recv_raw(c_out);
        assert(rc == baguio::CH_OK);
        assert(v > 0);
        coro_sum += v;
    }
    // Expected codes: 101 + 202 + 103 + 104 + 105 + 206 + 107 + 108 + 109 = 1145
    assert(coro_sum == 1145);

    // Must close quickly (< 250ms, proving obsolete 500ms timers were dropped immediately!)
    let close_t0 = baguio::now_ns();
    baguio::coro_close(crt, cw);
    let close_ms = (baguio::now_ns() - close_t0) / ms;
    assert(close_ms < 250);

    let jv_slow, jok_slow = baguio::join_take_raw(slow_jh);
    let jv_fast, jok_fast = baguio::join_take_raw(fast_jh);
    assert(jok_slow && jv_slow == 777);
    assert(jok_fast && jv_fast == 888);

    baguio::destroy(c_ch_to);
    baguio::destroy(c_ch_ok);
    baguio::destroy(c_n_to);
    baguio::destroy(c_n_ok);
    baguio::destroy(c_os_to);
    baguio::destroy(c_os_ok);
    baguio::destroy(c_out);
    baguio::destroy(helper_rt);

    // ========================================================================
    // Part 5: Benchmark — 1,000,000 Timer Insert + Cancel Cycles (> 2M ops/s)
    // ========================================================================
    let rt_bench = baguio::runtime_current_thread(baguio::Config { start_paused: 1, .. });
    baguio::time_set_auto_advance(rt_bench, false);

    let bench_cycles: i64 = 1000000;
    let b_delays: i64[6] = [
        5 * ms,
        250 * ms,
        15 * sec,
        15 * min,
        6 * hour,
        30 * day,
    ];

    let bench_t0 = baguio::now_ns();
    for i in bench_cycles {
        let d = b_delays[i % 6];
        let tid = baguio::timer_after_ns(rt_bench, d, 0);
        let ok = baguio::timer_cancel(rt_bench, tid);
        assert(ok);
    }
    let bench_ns = baguio::now_ns() - bench_t0;
    assert(baguio::timer_active_count(rt_bench) == 0);
    baguio::destroy(rt_bench);

    let total_ops = bench_cycles * 2;
    let ops_per_sec = if bench_ns > 0 { (total_ops * sec) / bench_ns } else { 0 };
    assert(ops_per_sec > 2000000);

    print("PASS test_timer_wheel: 100k_wall_ms=", wall_p1_ms,
          " virtual_days=", virtual_days,
          " interval=ok coro_ms=", coro_elapsed_ms,
          " close_ms=", close_ms,
          " bench_ops_s=", ops_per_sec);
}
