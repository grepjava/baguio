// Test: Phase 4 multi-branch Select combinator & JoinAll / TryJoinAll:
//   1. Runtime Select racing Channel, UnboundedChannel, Watch, Broadcast, Oneshot,
//      JoinHandle, CancellationToken, and Timing Wheel timeout (zero timer leaks)
//   2. Mutex / RwLock losing-branch non-leak verification & winning-branch handoff
//   3. Fair randomized vs biased branch selection statistics (200 trials each)
//   4. CoroRuntime Wait.Select & Event.Selected { branch, reason } + local timeout
//   5. join_all_raw, try_join_all_raw, join_all<T>, try_join_all<T>
import std;
import baguio from "..";

struct PairVal {
    idx: i64,
    sq: i64,
}

// ============================================================================
// Runtime Select & JoinAll Tasks
// ============================================================================

enum SelTask {
    // Generic multi-branch select task: parks once on `spec`, returns `branch * 1000 + reason`.
    RunSelect {
        spec: baguio::SelectSpec,
        parked: bool,
    },
    // Select on (Mutex, Timeout); if branch 0 wins, holds briefly then unlocks.
    SelectMutex {
        mu: baguio::Mutex,
        timeout_ms: i64,
        parked: bool,
    },
    // Select on (RwWrite, Timeout); if branch 0 wins, unlocks write lock.
    SelectRwWrite {
        rw: baguio::RwLock,
        timeout_ms: i64,
        parked: bool,
    },
    // Runs N iterations of select on two always-ready channels, returning branch-0 win count.
    BiasBench {
        ch0: baguio::Channel,
        ch1: baguio::Channel,
        biased: bool,
        iters: i64,
    },
    // Simple compute / sleeper tasks for join_all / try_join_all tests
    ComputeRaw {
        val: i64,
    },
    ComputeTyped {
        idx: i64,
    },
    SleepLong {
        parked: bool,
    },
    WaitNotify {
        n: baguio::Notify,
        parked: bool,
    },
}

fn handle_sel_task(ctx: baguio::WorkerContext, task: SelTask) {
    match task {
        RunSelect t => {
            if !t.parked {
                let b, r = baguio::watch_select(t.spec, ctx);
                if b >= 0 {
                    baguio::complete_raw(ctx, b * 1000 + r);
                    return;
                }
                baguio::park<SelTask>(ctx, SelTask.RunSelect { spec: t.spec, parked: true });
                return;
            }
            let b = baguio::select_branch(ctx);
            let r = baguio::select_reason(ctx);
            baguio::complete_raw(ctx, b * 1000 + r);
        },
        SelectMutex t => {
            var b: i64 = -1;
            var r: i64 = 0;
            if !t.parked {
                var spec = baguio::select_new(ctx);
                baguio::on_mutex(spec, t.mu);
                baguio::on_timeout_ms(spec, t.timeout_ms);
                let b0, r0 = baguio::watch_select(spec, ctx);
                if b0 < 0 {
                    baguio::park<SelTask>(ctx, SelTask.SelectMutex {
                        mu: t.mu, timeout_ms: t.timeout_ms, parked: true,
                    });
                    return;
                }
                b = b0;
                r = r0;
            } else {
                b = baguio::select_branch(ctx);
                r = baguio::select_reason(ctx);
            }
            if b == 0 {
                // Verify we actually hold the mutex before unlocking!
                assert(!baguio::try_lock(t.mu));
                baguio::unlock(t.mu, ctx);
            }
            baguio::complete_raw(ctx, b * 1000 + r);
        },
        SelectRwWrite t => {
            var b: i64 = -1;
            var r: i64 = 0;
            if !t.parked {
                var spec = baguio::select_new(ctx);
                baguio::on_rw_write(spec, t.rw);
                baguio::on_timeout_ms(spec, t.timeout_ms);
                let b0, r0 = baguio::watch_select(spec, ctx);
                if b0 < 0 {
                    baguio::park<SelTask>(ctx, SelTask.SelectRwWrite {
                        rw: t.rw, timeout_ms: t.timeout_ms, parked: true,
                    });
                    return;
                }
                b = b0;
                r = r0;
            } else {
                b = baguio::select_branch(ctx);
                r = baguio::select_reason(ctx);
            }
            if b == 0 {
                assert(!baguio::try_read(t.rw));
                baguio::write_unlock(t.rw, ctx);
            }
            baguio::complete_raw(ctx, b * 1000 + r);
        },
        BiasBench t => {
            var b0_wins: i64 = 0;
            for _ in t.iters {
                var spec = if t.biased { baguio::select_biased(ctx) } else { baguio::select_new(ctx) };
                baguio::on_recv(spec, t.ch0);
                baguio::on_recv(spec, t.ch1);
                let b, _ = baguio::watch_select(spec, ctx);
                assert(b == 0 || b == 1);
                if b == 0 { b0_wins++; }
            }
            baguio::complete_raw(ctx, b0_wins);
        },
        ComputeRaw t => {
            baguio::complete_raw(ctx, t.val);
        },
        ComputeTyped t => {
            baguio::complete<PairVal>(ctx, PairVal { idx: t.idx, sq: t.idx * t.idx });
        },
        SleepLong t => {
            if !t.parked {
                baguio::timer_after_ms(ctx, 60000);
                baguio::park<SelTask>(ctx, SelTask.SleepLong { parked: true });
                return;
            }
            baguio::complete_raw(ctx, 0);
        },
        WaitNotify t => {
            if !t.parked && baguio::watch(t.n, ctx) {
                baguio::park<SelTask>(ctx, SelTask.WaitNotify { n: t.n, parked: true });
                return;
            }
            baguio::complete_raw(ctx, 0);
        },
    }
}

thread_fn sel_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_worker<SelTask>(rt, wid) { ctx, task =>
        handle_sel_task(ctx, task);
    };
}

// ============================================================================
// CoroRuntime Select Coroutines
// ============================================================================

coro fn coro_select_notify(ch: baguio::Channel, n: baguio::Notify, tok: baguio::CancellationToken, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var spec = baguio::select_new();
    baguio::on_recv(spec, ch);
    baguio::on_notify(spec, n);
    baguio::on_cancel(spec, tok);
    baguio::on_timeout_ms(spec, 500);
    let ev = yield baguio::wait_select(spec);
    match ev {
        Selected s => {
            let code = s.branch * 1000 + s.reason;
            baguio::send_blocking_raw(out, code);
            return code;
        },
        _ => {
            baguio::send_blocking_raw(out, -1);
            return -1;
        },
    }
}

coro fn coro_select_timeout(ch: baguio::Channel, timeout_ms: i64, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var spec = baguio::select_new();
    baguio::on_recv(spec, ch);
    baguio::on_timeout_ms(spec, timeout_ms);
    let ev = yield baguio::wait_select(spec);
    match ev {
        Selected s => {
            let code = s.branch * 1000 + s.reason;
            baguio::send_blocking_raw(out, code);
            return code;
        },
        _ => {
            baguio::send_blocking_raw(out, -1);
            return -1;
        },
    }
}

coro fn coro_select_mutex_timeout(mu: baguio::Mutex, timeout_ms: i64, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var spec = baguio::select_new();
    baguio::on_mutex(spec, mu);
    baguio::on_timeout_ms(spec, timeout_ms);
    let ev = yield baguio::wait_select(spec);
    match ev {
        Selected s => {
            if s.branch == 0 {
                baguio::unlock(mu);
            }
            let code = s.branch * 1000 + s.reason;
            baguio::send_blocking_raw(out, code);
            return code;
        },
        _ => {
            baguio::send_blocking_raw(out, -1);
            return -1;
        },
    }
}

coro fn coro_select_immediate(ch0: baguio::Channel, ch1: baguio::Channel, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var spec = baguio::select_biased();
    baguio::on_recv(spec, ch0);
    baguio::on_recv(spec, ch1);
    let ev = yield baguio::wait_select(spec);
    match ev {
        Selected s => {
            let code = s.branch * 1000 + s.reason;
            baguio::send_blocking_raw(out, code);
            return code;
        },
        _ => {
            baguio::send_blocking_raw(out, -1);
            return -1;
        },
    }
}

enum SelCoro {
    SN { f: coro_select_notify },
    ST { f: coro_select_timeout },
    SM { f: coro_select_mutex_timeout },
    SI { f: coro_select_immediate },
}

fn step_sel_coro(frame: SelCoro&, ev: baguio::Event) -> baguio::PollStep {
    match frame {
        SN a => { var f = a.f; let st = baguio::poll_coro(f, ev); frame = SelCoro.SN { f: f }; return st; },
        ST b => { var f = b.f; let st = baguio::poll_coro(f, ev); frame = SelCoro.ST { f: f }; return st; },
        SM c => { var f = c.f; let st = baguio::poll_coro(f, ev); frame = SelCoro.SM { f: f }; return st; },
        SI d => { var f = d.f; let st = baguio::poll_coro(f, ev); frame = SelCoro.SI { f: f }; return st; },
    }
}

thread_fn sel_coro_worker(rt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<SelCoro>(rt, wid, step_sel_coro);
}

fn sleep_host_ms(ms: i64) {
    let rt = baguio::runtime_current_thread();
    let _, _ = baguio::block_on_raw(rt, 1, ms, 0) { ctx =>
        if ctx.arg1 == 0 {
            baguio::timer_after_ms(ctx, ctx.arg0);
            baguio::park_raw(ctx, ctx.arg0, 1);
        } else {
            baguio::complete_raw(ctx, 1);
        }
    };
    baguio::destroy(rt);
}

fn main() {
    // ------------------------------------------------------------------------
    // Part 1: Runtime multi-branch Select on paused virtual clock + timer leak check
    // ------------------------------------------------------------------------
    let rt = baguio::runtime_new(2);
    baguio::time_pause(rt);
    baguio::time_set_auto_advance(rt, false);
    let workers = baguio::start_workers(rt, sel_worker);

    let ch_a = baguio::channel_new(rt, 4);
    let ub   = baguio::unbounded_channel_new(rt);
    let wa   = baguio::watch_new_raw(rt, 0);
    let tok  = baguio::cancel_token_new(rt);
    var wrx  = baguio::subscribe(wa);

    // 1a: Unbounded channel wins over timeout; verify timer_active_count drops to 0!
    var s1 = baguio::select_new(rt);
    baguio::on_recv(s1, ch_a);          // branch 0
    baguio::on_unbounded_recv(s1, ub);  // branch 1
    baguio::on_watch(s1, wrx);          // branch 2
    baguio::on_cancel(s1, tok);         // branch 3
    baguio::on_timeout_ms(s1, 1000);    // branch 4
    let h1 = baguio::spawn<SelTask>(rt, SelTask.RunSelect { spec: s1, parked: false });
    sleep_host_ms(10);
    assert(baguio::timer_active_count(rt) == 1);
    assert(baguio::send_raw(ub, 42) == baguio::CH_OK);
    let r1, ok1 = baguio::join_take_raw(h1);
    assert(ok1 && (r1 / 1000) == 1 && (r1 % 1000) == baguio::WAKE_READY);
    assert(baguio::timer_active_count(rt) == 0);
    let v_ub, st_ub = baguio::try_recv_raw(ub);
    assert(st_ub == baguio::CH_OK && v_ub == 42);

    // 1b: Watch wins over timeout; verify timer_active_count == 0
    var s2 = baguio::select_new(rt);
    baguio::on_recv(s2, ch_a);          // branch 0
    baguio::on_unbounded_recv(s2, ub);  // branch 1
    baguio::on_watch(s2, wrx);          // branch 2
    baguio::on_cancel(s2, tok);         // branch 3
    baguio::on_timeout_ms(s2, 1000);    // branch 4
    let h2 = baguio::spawn<SelTask>(rt, SelTask.RunSelect { spec: s2, parked: false });
    sleep_host_ms(10);
    assert(baguio::send_raw(wa, 99));
    let r2, ok2 = baguio::join_take_raw(h2);
    assert(ok2 && (r2 / 1000) == 2 && (r2 % 1000) == baguio::WAKE_READY);
    assert(baguio::timer_active_count(rt) == 0);
    assert(baguio::borrow_raw(wrx) == 99);

    // 1c: CancellationToken wins with WAKE_CANCELLED; verify timer_active_count == 0
    var s3 = baguio::select_new(rt);
    baguio::on_recv(s3, ch_a);          // branch 0
    baguio::on_watch(s3, wrx);          // branch 1
    baguio::on_cancel(s3, tok);         // branch 2
    baguio::on_timeout_ms(s3, 1000);    // branch 3
    let h3 = baguio::spawn<SelTask>(rt, SelTask.RunSelect { spec: s3, parked: false });
    sleep_host_ms(10);
    baguio::cancel(tok);
    let r3, ok3 = baguio::join_take_raw(h3);
    assert(ok3 && (r3 / 1000) == 2 && (r3 % 1000) == baguio::WAKE_CANCELLED);
    assert(baguio::timer_active_count(rt) == 0);

    // 1d: Virtual clock timeout wins with WAKE_TIMEOUT
    let tok2 = baguio::cancel_token_new(rt);
    var s4 = baguio::select_new(rt);
    baguio::on_recv(s4, ch_a);          // branch 0
    baguio::on_cancel(s4, tok2);        // branch 1
    baguio::on_timeout_ms(s4, 1000);    // branch 2
    let h4 = baguio::spawn<SelTask>(rt, SelTask.RunSelect { spec: s4, parked: false });
    sleep_host_ms(10);
    assert(baguio::timer_active_count(rt) == 1);
    baguio::time_advance_ms(rt, 1000);
    let r4, ok4 = baguio::join_take_raw(h4);
    assert(ok4 && (r4 / 1000) == 2 && (r4 % 1000) == baguio::WAKE_TIMEOUT);
    assert(baguio::timer_active_count(rt) == 0);

    // 1e: Broadcast + Oneshot + JoinHandle branches
    let bc = baguio::broadcast_new(rt, 8);
    var brx = baguio::subscribe(bc);
    let os = baguio::oneshot_new(rt);
    let wn = baguio::notify_new(rt);
    let sleeper = baguio::spawn<SelTask>(rt, SelTask.WaitNotify { n: wn, parked: false });
    var s5 = baguio::select_new(rt);
    baguio::on_broadcast(s5, brx);      // branch 0
    baguio::on_oneshot(s5, os);         // branch 1
    baguio::on_join(s5, sleeper);       // branch 2
    let h5 = baguio::spawn<SelTask>(rt, SelTask.RunSelect { spec: s5, parked: false });
    sleep_host_ms(10);
    assert(baguio::send_raw(bc, 555) == baguio::CH_OK);
    let r5, ok5 = baguio::join_take_raw(h5);
    assert(ok5 && (r5 / 1000) == 0 && (r5 % 1000) == baguio::WAKE_READY);
    let bv, bst = baguio::try_recv_raw(brx);
    assert(bst == baguio::CH_OK && bv == 555);
    baguio::cancel(sleeper);
    baguio::release(sleeper);
    baguio::destroy(os);
    baguio::destroy(wn);
    baguio::destroy(bc);

    // ------------------------------------------------------------------------
    // Part 2: Mutex & RwLock losing-branch non-leak & winning-branch handoff
    // ------------------------------------------------------------------------
    let mu = baguio::mutex_new(rt);
    assert(baguio::try_lock(mu));
    let hm_lose = baguio::spawn<SelTask>(rt, SelTask.SelectMutex { mu: mu, timeout_ms: 50, parked: false });
    sleep_host_ms(10);
    // Timeout wins while mu is held!
    baguio::time_advance_ms(rt, 50);
    let rm_lose, ok_ml = baguio::join_take_raw(hm_lose);
    assert(ok_ml && (rm_lose / 1000) == 1 && (rm_lose % 1000) == baguio::WAKE_TIMEOUT);
    // Unlock mu: dead select waiter MUST be skipped, leaving mu unlocked!
    baguio::unlock(mu);
    assert(baguio::try_lock(mu));

    // Now test winning branch: unlock BEFORE timeout -> branch 0 wins and unlocks cleanly!
    let hm_win = baguio::spawn<SelTask>(rt, SelTask.SelectMutex { mu: mu, timeout_ms: 500, parked: false });
    sleep_host_ms(10);
    baguio::unlock(mu);
    let rm_win, ok_mw = baguio::join_take_raw(hm_win);
    assert(ok_mw && (rm_win / 1000) == 0 && (rm_win % 1000) == baguio::WAKE_READY);
    assert(baguio::timer_active_count(rt) == 0);
    assert(baguio::try_lock(mu));
    baguio::unlock(mu);
    baguio::destroy(mu);

    // RwLock write branch losing to timeout -> no lock leak!
    let rw = baguio::rwlock_new(rt);
    assert(baguio::try_read(rw));
    let hrw_lose = baguio::spawn<SelTask>(rt, SelTask.SelectRwWrite { rw: rw, timeout_ms: 50, parked: false });
    sleep_host_ms(10);
    baguio::time_advance_ms(rt, 50);
    let rrw_lose, ok_rl = baguio::join_take_raw(hrw_lose);
    assert(ok_rl && (rrw_lose / 1000) == 1 && (rrw_lose % 1000) == baguio::WAKE_TIMEOUT);
    baguio::read_unlock(rw);
    // Write lock MUST now be freely acquirable!
    assert(baguio::try_write(rw));
    let hrw_win = baguio::spawn<SelTask>(rt, SelTask.SelectRwWrite { rw: rw, timeout_ms: 500, parked: false });
    sleep_host_ms(10);
    baguio::write_unlock(rw);
    let rrw_win, ok_rw = baguio::join_take_raw(hrw_win);
    assert(ok_rw && (rrw_win / 1000) == 0 && (rrw_win % 1000) == baguio::WAKE_READY);
    assert(baguio::try_write(rw));
    baguio::write_unlock(rw);
    baguio::destroy(rw);

    // ------------------------------------------------------------------------
    // Part 3: Fair Randomized vs Biased Branch Selection (200 trials each)
    // ------------------------------------------------------------------------
    let ch_b0 = baguio::channel_new(rt, 4);
    let ch_b1 = baguio::channel_new(rt, 4);
    assert(baguio::send_blocking_raw(ch_b0, 1));
    assert(baguio::send_blocking_raw(ch_b1, 2));

    let h_biased = baguio::spawn<SelTask>(rt, SelTask.BiasBench {
        ch0: ch_b0, ch1: ch_b1, biased: true, iters: 200,
    });
    let biased_b0, ok_bi = baguio::join_take_raw(h_biased);
    assert(ok_bi && biased_b0 == 200);

    let h_fair = baguio::spawn<SelTask>(rt, SelTask.BiasBench {
        ch0: ch_b0, ch1: ch_b1, biased: false, iters: 200,
    });
    let fair_b0, ok_fa = baguio::join_take_raw(h_fair);
    assert(ok_fa && fair_b0 >= 40 && fair_b0 <= 160);

    baguio::destroy(ch_b0);
    baguio::destroy(ch_b1);

    // ------------------------------------------------------------------------
    // Part 5: join_all_raw, try_join_all_raw, join_all<T>, try_join_all<T>
    // ------------------------------------------------------------------------
    var jhs_raw: baguio::JoinHandle[>..] = [];
    for i in 8 {
        jhs_raw.push(baguio::spawn<SelTask>(rt, SelTask.ComputeRaw { val: (i + 1) * 10 }));
    }
    let jvals_raw, jok_raw = baguio::join_all_raw(jhs_raw[..]);
    assert(jok_raw && jvals_raw.len == 8);
    var jraw_sum: i64 = 0;
    for i in 8 {
        assert(jvals_raw[i] == (i + 1) * 10);
        jraw_sum += jvals_raw[i];
    }
    assert(jraw_sum == 360);

    // try_join_all_raw fail-fast: task 1 cancelled, tasks 2..4 sleep 60s -> returns immediately!
    var tjhs_raw: baguio::JoinHandle[>..] = [];
    tjhs_raw.push(baguio::spawn<SelTask>(rt, SelTask.ComputeRaw { val: 7 }));
    let h_fail = baguio::spawn<SelTask>(rt, SelTask.SleepLong { parked: false });
    tjhs_raw.push(h_fail);
    for _ in 3 {
        tjhs_raw.push(baguio::spawn<SelTask>(rt, SelTask.SleepLong { parked: false }));
    }
    baguio::cancel(h_fail);
    let t0_fail = baguio::now_ns();
    let tj_vals, tj_ok = baguio::try_join_all_raw(tjhs_raw[..]);
    let fail_ms = (baguio::now_ns() - t0_fail) / baguio::NS_PER_MS;
    assert(!tj_ok && tj_vals.len == 0 && fail_ms < 500);

    // join_all<PairVal>
    var jhs_t: baguio::JoinHandle[>..] = [];
    for i in 6 {
        jhs_t.push(baguio::spawn<SelTask>(rt, SelTask.ComputeTyped { idx: i + 1 }));
    }
    let jvals_t, jok_t = baguio::join_all<PairVal>(jhs_t[..]);
    assert(jok_t && jvals_t.len == 6);
    for i in 6 {
        assert(jvals_t[i].idx == i + 1 && jvals_t[i].sq == (i + 1) * (i + 1));
    }

    // try_join_all<PairVal> fail-fast
    var tjhs_t: baguio::JoinHandle[>..] = [];
    let hf_t = baguio::spawn<SelTask>(rt, SelTask.SleepLong { parked: false });
    tjhs_t.push(hf_t);
    tjhs_t.push(baguio::spawn<SelTask>(rt, SelTask.SleepLong { parked: false }));
    baguio::cancel(hf_t);
    let tjt_vals, tjt_ok = baguio::try_join_all<PairVal>(tjhs_t[..]);
    assert(!tjt_ok && tjt_vals.len == 0);

    baguio::destroy(tok2);
    baguio::destroy(tok);
    baguio::destroy(wa);
    baguio::destroy(ub);
    baguio::destroy(ch_a);
    baguio::close(rt, workers);

    // ------------------------------------------------------------------------
    // Part 4: CoroRuntime Wait.Select & Event.Selected { branch, reason }
    // ------------------------------------------------------------------------
    let crt = baguio::coro_runtime_new(2);
    let cw = baguio::coro_start_workers(crt, sel_coro_worker);

    // 4a: Notify branch wins over Channel, Cancel, and 500ms local timeout
    let c_ch = baguio::channel_new(4);
    let c_n  = baguio::notify_new();
    let c_tk = baguio::cancel_token_new();
    let c_o1 = baguio::channel_new(4);
    baguio::coro_spawn<SelCoro>(crt, SelCoro.SN { f: coro_select_notify { ch: c_ch, n: c_n, tok: c_tk, out: c_o1 } });
    sleep_host_ms(10);
    baguio::notify_one(c_n);
    let co1, ok_co1 = baguio::recv_blocking_raw(c_o1);
    assert(ok_co1 && (co1 / 1000) == 1 && (co1 % 1000) == baguio::WAKE_READY);

    // 4b: Local 20ms timeout branch wins over empty channel
    let c_o2 = baguio::channel_new(4);
    baguio::coro_spawn<SelCoro>(crt, SelCoro.ST { f: coro_select_timeout { ch: c_ch, timeout_ms: 20, out: c_o2 } });
    let co2, ok_co2 = baguio::recv_blocking_raw(c_o2);
    assert(ok_co2 && (co2 / 1000) == 1 && (co2 % 1000) == baguio::WAKE_TIMEOUT);

    // 4c: Mutex branch loses to 15ms timeout in CoroRuntime -> zero lock leak!
    let c_mu = baguio::mutex_new();
    let c_o3 = baguio::channel_new(4);
    assert(baguio::try_lock(c_mu));
    baguio::coro_spawn<SelCoro>(crt, SelCoro.SM { f: coro_select_mutex_timeout { mu: c_mu, timeout_ms: 15, out: c_o3 } });
    let co3, ok_co3 = baguio::recv_blocking_raw(c_o3);
    assert(ok_co3 && (co3 / 1000) == 1 && (co3 % 1000) == baguio::WAKE_TIMEOUT);
    baguio::unlock(c_mu);
    assert(baguio::try_lock(c_mu));
    baguio::unlock(c_mu);

    // 4d: Immediate biased selection in CoroRuntime
    let c_i0 = baguio::channel_new(4);
    let c_i1 = baguio::channel_new(4);
    let c_o4 = baguio::channel_new(4);
    assert(baguio::send_blocking_raw(c_i0, 1));
    assert(baguio::send_blocking_raw(c_i1, 2));
    baguio::coro_spawn<SelCoro>(crt, SelCoro.SI { f: coro_select_immediate { ch0: c_i0, ch1: c_i1, out: c_o4 } });
    let co4, ok_co4 = baguio::recv_blocking_raw(c_o4);
    assert(ok_co4 && (co4 / 1000) == 0 && (co4 % 1000) == baguio::WAKE_READY);

    baguio::coro_wait_idle(crt);
    let close_t0 = baguio::now_ns();
    baguio::coro_close(crt, cw);
    let close_ms = (baguio::now_ns() - close_t0) / baguio::NS_PER_MS;
    assert(close_ms < 200);

    baguio::destroy(c_o4);
    baguio::destroy(c_i1);
    baguio::destroy(c_i0);
    baguio::destroy(c_o3);
    baguio::destroy(c_mu);
    baguio::destroy(c_o2);
    baguio::destroy(c_o1);
    baguio::destroy(c_tk);
    baguio::destroy(c_n);
    baguio::destroy(c_ch);

    print("PASS test_select: rt_select=ok lock_noleak=ok biased=", biased_b0,
          "/200 fair=", fair_b0, "/200 coro_select=ok close_ms=", close_ms,
          " join_all=ok");
}
