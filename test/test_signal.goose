// test/test_signal.goose — Phase 6.3 async OS signal tests:
//   1. Runtime zero-polling wakeup on SIG_USR1 subscribed AFTER workers start.
//   2. CoroRuntime fan-out across 2 subscribers on SIG_USR2 (`wait_signal` +
//      `Select` `on_signal` vs `on_timeout_ms`).
//   3. SIG_TERM triggering CancellationToken + graceful `shutdown_timeout`
//      with zero FD leaks (`io_active_count == 0`).
import std;
import baguio from "..";

// ============================================================================
// Part 1 & 3: Runtime Signal Waiter + Graceful Cancellation Coordinator
// ============================================================================

const TAG_WAIT_SIG: u64    = 1;
const TAG_COORD_TERM: u64  = 2;
const TAG_SUB_WORKER: u64  = 3;

struct RtSigState {
    kind: u64                      = 0,
    sig: baguio::SignalStream      = baguio::SignalStream { .. },
    tok: baguio::CancellationToken = baguio::CancellationToken { .. },
    done_ch: baguio::Channel       = baguio::Channel { .. },
    got_count: i64                 = 0,
}

fn rt_sig_step(ctx: baguio::WorkerContext, st: RtSigState) {
    var s = st;
    if s.kind == TAG_WAIT_SIG {
        let n = baguio::signal_try_recv(s.sig);
        if n > 0 {
            s.got_count += n;
            assert(baguio::try_send_raw(s.done_ch, ctx, s.got_count) == baguio::CH_OK);
            baguio::complete_raw(ctx, s.got_count);
            return;
        }
        assert(n == 0);
        if baguio::watch_signal(s.sig, ctx) {
            baguio::park<RtSigState>(ctx, s);
            return;
        }
        baguio::yield_task<RtSigState>(ctx, s);
        return;
    }

    if s.kind == TAG_COORD_TERM {
        let n = baguio::signal_try_recv(s.sig);
        if n > 0 {
            baguio::cancel(s.tok, ctx);
            assert(baguio::try_send_raw(s.done_ch, ctx, n) == baguio::CH_OK);
            baguio::complete_raw(ctx, n);
            return;
        }
        assert(n == 0);
        if baguio::watch_signal(s.sig, ctx) {
            baguio::park<RtSigState>(ctx, s);
            return;
        }
        baguio::yield_task<RtSigState>(ctx, s);
        return;
    }

    if s.kind == TAG_SUB_WORKER {
        if baguio::is_cancelled(s.tok) {
            assert(baguio::try_send_raw(s.done_ch, ctx, 1) == baguio::CH_OK);
            baguio::complete_raw(ctx, 1);
            return;
        }
        if baguio::watch_cancel(s.tok, ctx) {
            baguio::park<RtSigState>(ctx, s);
            return;
        }
        baguio::yield_task<RtSigState>(ctx, s);
    }
}

thread_fn rt_sig_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_worker<RtSigState>(rt, wid, rt_sig_step);
}

// ============================================================================
// Part 2: CoroRuntime — Multi-Subscriber Fan-Out + Select `on_signal`
// ============================================================================

coro fn sig_wait_coro(sig: baguio::SignalStream, done: baguio::Channel)
    yield baguio::Wait resume baguio::Event
{
    var total: i64 = 0;
    while total == 0 {
        let n = baguio::signal_try_recv(sig);
        if n > 0 {
            total += n;
            break;
        }
        assert(n == 0);
        yield baguio::wait_signal(sig);
    }
    assert(baguio::try_send_raw(done, total) == baguio::CH_OK);
}

coro fn sig_select_coro(sig: baguio::SignalStream, done: baguio::Channel)
    yield baguio::Wait resume baguio::Event
{
    var total: i64 = 0;
    while total == 0 {
        let n = baguio::signal_try_recv(sig);
        if n > 0 {
            total += n;
            break;
        }
        var sel = baguio::select_new();
        let b_sig = baguio::on_signal(sel, sig);
        let b_to  = baguio::on_timeout_ms(sel, 5000);
        let ev = yield baguio::wait_select(sel);
        match ev {
            Selected s => {
                assert(s.branch == b_sig);
                assert(s.branch != b_to);
                assert(s.reason == baguio::WAKE_READY);
            },
            _ => { assert(false); },
        }
    }
    assert(baguio::try_send_raw(done, total) == baguio::CH_OK);
}

enum SigCoro {
    Wait { f: sig_wait_coro },
    Sel  { f: sig_select_coro },
}

fn step_sig_coro(c: SigCoro&, ev: baguio::Event) -> baguio::PollStep {
    match c {
        Wait a => {
            var f = a.f;
            let st = baguio::poll_coro(f, ev);
            c = SigCoro.Wait { f: f };
            return st;
        },
        Sel a => {
            var f = a.f;
            let st = baguio::poll_coro(f, ev);
            c = SigCoro.Sel { f: f };
            return st;
        },
    }
}

thread_fn sig_coro_worker(crt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<SigCoro>(crt, wid, step_sig_coro);
}

fn main() {
    // --- Part 1: Runtime SIG_USR1 zero-polling wakeup (subscribed AFTER workers start) ---
    let rt = baguio::runtime_new(2);
    let tids = baguio::start_workers(rt, rt_sig_worker);

    // Give workers a moment to spin up and park before subscribing
    baguio::sleep_blocking_ms(15);

    let sig1 = baguio::signal_unix(rt, baguio::SIG_USR1);
    assert(baguio::is_valid(sig1));
    let ch1 = baguio::channel_new(rt, 4);
    let h1 = baguio::spawn<RtSigState>(rt, RtSigState { kind: TAG_WAIT_SIG, sig: sig1, done_ch: ch1, .. });

    baguio::sleep_blocking_ms(20);
    assert(baguio::signal_raise_self(baguio::SIG_USR1));

    let v1, ok1 = baguio::recv_blocking_raw(ch1);
    assert(ok1 && v1 >= 1);
    let jv1, jok1 = baguio::join_take_raw(h1);
    assert(jok1 && jv1 >= 1);
    baguio::close(sig1);
    assert(baguio::io_active_count(rt) == 0);
    baguio::destroy(ch1);

    // --- Part 2: CoroRuntime SIG_USR2 fan-out (2 subscribers: wait_signal + Select) ---
    let crt = baguio::coro_runtime_new(2);
    let ctids = baguio::coro_start_workers(crt, sig_coro_worker);

    let sig2a = baguio::signal_unix(crt, baguio::SIG_USR2);
    let sig2b = baguio::signal_unix(crt, baguio::SIG_USR2);
    assert(baguio::is_valid(sig2a));
    assert(baguio::is_valid(sig2b));
    assert(baguio::io_active_count(crt) == 2);

    let ch2a = baguio::channel_new(2);
    let ch2b = baguio::channel_new(2);
    baguio::coro_spawn<SigCoro>(crt, SigCoro.Wait { f: sig_wait_coro { sig: sig2a, done: ch2a } });
    baguio::coro_spawn<SigCoro>(crt, SigCoro.Sel  { f: sig_select_coro { sig: sig2b, done: ch2b } });

    baguio::sleep_blocking_ms(25);
    assert(baguio::signal_raise_self(baguio::SIG_USR2));

    let va, oka = baguio::recv_blocking_raw(ch2a);
    let vb, okb = baguio::recv_blocking_raw(ch2b);
    assert(oka && va >= 1);
    assert(okb && vb >= 1);

    baguio::coro_wait_idle(crt);
    baguio::close(sig2a);
    baguio::close(sig2b);
    assert(baguio::io_active_count(crt) == 0);
    baguio::coro_close(crt, ctids);
    baguio::destroy(ch2a);
    baguio::destroy(ch2b);

    // --- Part 3: SIG_TERM graceful shutdown_timeout teardown ---
    let sig_term = baguio::signal_unix(rt, baguio::SIG_TERM);
    assert(baguio::is_valid(sig_term));
    let tok = baguio::cancel_token_new(rt);
    let term_ch = baguio::channel_new(rt, 8);
    let worker_ch = baguio::channel_new(rt, 8);

    let hc = baguio::spawn<RtSigState>(rt, RtSigState {
        kind: TAG_COORD_TERM,
        sig: sig_term,
        tok: tok,
        done_ch: term_ch,
        ..
    });
    var wh: baguio::JoinHandle[>..] = [];
    var k: i64 = 0;
    while k < 4 {
        wh.push(baguio::spawn<RtSigState>(rt, RtSigState {
            kind: TAG_SUB_WORKER,
            tok: tok,
            done_ch: worker_ch,
            ..
        }));
        k++;
    }

    baguio::sleep_blocking_ms(20);
    assert(baguio::signal_raise_self(baguio::SIG_TERM));

    let tv, tok_ok = baguio::recv_blocking_raw(term_ch);
    assert(tok_ok && tv >= 1);
    var done_w: i64 = 0;
    while done_w < 4 {
        let _, wok = baguio::recv_blocking_raw(worker_ch);
        assert(wok);
        done_w++;
    }
    let _, jhc = baguio::join_take_raw(hc);
    assert(jhc);
    let _, all_w = baguio::join_all_raw(wh[..]);
    assert(all_w);

    baguio::close(sig_term);
    assert(baguio::io_active_count(rt) == 0);

    // Verify graceful shutdown_timeout completes cleanly with 0 in-flight tasks
    let clean = baguio::shutdown_timeout(rt, 2000);
    assert(clean);
    baguio::join_workers(tids);
    baguio::destroy(tok);
    baguio::destroy(term_ch);
    baguio::destroy(worker_ch);
    baguio::destroy(rt);

    print("PASS test_signal: rt_sigusr1=ok coro_fanout_select_sigusr2=ok sigterm_graceful_shutdown=ok io_leaks=0\n");
}
