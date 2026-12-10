// Test: Event-driven wakers for CoroRuntime across Channel (recv & send),
// Notify, Semaphore, Oneshot, CancellationToken, TaskTracker, and JoinSet:
//   1. Zero spurious polls and zero spurious wake/park cycles while idle
//   2. Direct event-driven wakeups for every supported sync & lifecycle primitive
//   3. Sub-millisecond average wakeup latency from host thread to parked worker
import std;
import baguio from "..";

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

// ----------------------------------------------------------------------------
// Coroutines for each primitive
// ----------------------------------------------------------------------------

coro fn wait_chan_recv_coro(ch: baguio::Channel, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    loop {
        let v, st = baguio::try_recv_raw(ch);
        if st == baguio::CH_OK {
            baguio::send_blocking_raw(done, v);
            return v;
        }
        assert(st != baguio::CH_CLOSED);
        let ev = yield baguio::wait_recv(ch);
        assert(ev != baguio::Event.Cancelled);
    }
}

coro fn wait_chan_send_coro(ch: baguio::Channel, val: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    loop {
        let st = baguio::try_send_raw(ch, val);
        if st == baguio::CH_OK {
            baguio::send_blocking_raw(done, val);
            return val;
        }
        assert(st != baguio::CH_CLOSED);
        let ev = yield baguio::wait_send(ch);
        assert(ev != baguio::Event.Closed && ev != baguio::Event.Cancelled);
    }
}

coro fn wait_notify_coro(n: baguio::Notify, val: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    if !baguio::try_consume(n) {
        let ev = yield baguio::wait_notify_on(n);
        assert(ev == baguio::Event.Ready);
    }
    baguio::send_blocking_raw(done, val);
    return val;
}

coro fn wait_sem_coro(s: baguio::Semaphore, val: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    while !baguio::try_acquire(s, 1) {
        let ev = yield baguio::wait_semaphore(s, 1);
        assert(ev != baguio::Event.Closed && ev != baguio::Event.Cancelled);
    }
    baguio::release(s, 1);
    baguio::send_blocking_raw(done, val);
    return val;
}

coro fn wait_oneshot_coro(os: baguio::Oneshot, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    loop {
        let v, st = baguio::try_recv_raw(os);
        if st == baguio::CH_OK {
            baguio::send_blocking_raw(done, v);
            return v;
        }
        assert(st != baguio::CH_CLOSED);
        let ev = yield baguio::wait_oneshot(os);
        assert(ev != baguio::Event.Cancelled);
    }
}

coro fn wait_cancel_coro(tok: baguio::CancellationToken, val: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    if !baguio::is_cancelled(tok) {
        let ev = yield baguio::wait_cancel(tok);
        assert(ev == baguio::Event.Cancelled);
    }
    assert(baguio::is_cancelled(tok));
    baguio::send_blocking_raw(done, val);
    return val;
}

coro fn wait_tracker_coro(tr: baguio::TaskTracker, val: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    if !(baguio::is_closed(tr) && baguio::is_empty(tr)) {
        let _ = yield baguio::wait_tracker(tr);
    }
    assert(baguio::is_closed(tr) && baguio::is_empty(tr));
    baguio::send_blocking_raw(done, val);
    return val;
}

coro fn wait_join_set_coro(js: baguio::JoinSet, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    loop {
        let res, rc = baguio::try_join_next_raw(js);
        if rc == 1 {
            assert(res.status == baguio::JOIN_COMPLETED);
            baguio::send_blocking_raw(done, res.value);
            return res.value;
        }
        assert(rc == 0);
        let _ = yield baguio::wait_join_set(js);
    }
}

coro fn latency_pong_coro(ping: baguio::Notify, pong: baguio::Channel, rounds: i64) -> i64
    yield baguio::Wait resume baguio::Event
{
    for i in rounds {
        if !baguio::try_consume(ping) {
            let ev = yield baguio::wait_notify_on(ping);
            assert(ev == baguio::Event.Ready);
        }
        let woken_ns = baguio::now_ns();
        baguio::send_blocking_raw(pong, woken_ns);
    }
    return rounds;
}

enum WakerTask {
    ChanRecv { f: wait_chan_recv_coro },
    ChanSend { f: wait_chan_send_coro },
    Notify   { f: wait_notify_coro },
    Sem      { f: wait_sem_coro },
    Oneshot  { f: wait_oneshot_coro },
    Cancel   { f: wait_cancel_coro },
    Tracker  { f: wait_tracker_coro },
    JoinSet  { f: wait_join_set_coro },
    PingPong { f: latency_pong_coro },
}

fn step_waker_task(t: WakerTask&, ev: baguio::Event) -> baguio::PollStep {
    match t {
        ChanRecv x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.ChanRecv { f: f };
            return step;
        },
        ChanSend x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.ChanSend { f: f };
            return step;
        },
        Notify x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.Notify { f: f };
            return step;
        },
        Sem x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.Sem { f: f };
            return step;
        },
        Oneshot x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.Oneshot { f: f };
            return step;
        },
        Cancel x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.Cancel { f: f };
            return step;
        },
        Tracker x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.Tracker { f: f };
            return step;
        },
        JoinSet x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.JoinSet { f: f };
            return step;
        },
        PingPong x => {
            var f = x.f;
            let step = baguio::poll_coro(f, ev);
            t = WakerTask.PingPong { f: f };
            return step;
        },
    }
}

thread_fn coro_waker_worker(rt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<WakerTask>(rt, worker_id, step_waker_task);
}

thread_fn task_rt_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        let gate = baguio::Notify { handle: ctx.arg0 as u64 };
        if ctx.arg1 > 0 || baguio::try_consume(gate) {
            let res = if ctx.arg1 < 0 { -ctx.arg1 } else { ctx.arg1 };
            baguio::complete_raw(ctx, res);
        } else {
            if baguio::watch(gate, ctx) {
                baguio::park_raw(ctx, ctx.arg0, -ctx.arg1);
            } else {
                baguio::complete_raw(ctx, -ctx.arg1);
            }
        }
    };
}

fn main() {
    let rt = baguio::coro_runtime_new(4);
    let tids = baguio::coro_start_workers(rt, coro_waker_worker);

    // Small backing Runtime for the JoinSet coroutine test.
    let task_rt = baguio::runtime_new(1);
    let task_tids = baguio::start_workers(task_rt, task_rt_worker);
    let js_gate = baguio::notify_new(task_rt);
    let js = baguio::join_set_new(task_rt);
    baguio::join_set_spawn_raw(js, 1, js_gate.handle as i64, -808);

    // Create all sync & lifecycle primitives.
    let done = baguio::channel_new(16);
    let rx_ch = baguio::channel_new(4);
    let tx_ch = baguio::channel_new(1);
    assert(baguio::try_send_raw(tx_ch, 999) == baguio::CH_OK); // Pre-fill so sender parks!
    let notify = baguio::notify_new();
    let sem = baguio::semaphore_new(0); // 0 permits -> waiter parks!
    let os = baguio::oneshot_new();
    let tok = baguio::cancel_token_new();
    let tr = baguio::task_tracker_new();
    baguio::tracker_enter(tr);

    // Spawn all 8 event-driven waiting coroutines.
    baguio::coro_spawn<WakerTask>(rt, WakerTask.ChanRecv { f: wait_chan_recv_coro { ch: rx_ch, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.ChanSend { f: wait_chan_send_coro { ch: tx_ch, val: 202, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.Notify   { f: wait_notify_coro { n: notify, val: 303, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.Sem      { f: wait_sem_coro { s: sem, val: 404, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.Oneshot  { f: wait_oneshot_coro { os: os, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.Cancel   { f: wait_cancel_coro { tok: tok, val: 606, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.Tracker  { f: wait_tracker_coro { tr: tr, val: 707, done: done } });
    baguio::coro_spawn<WakerTask>(rt, WakerTask.JoinSet  { f: wait_join_set_coro { js: js, done: done } });

    // Wait briefly so all 8 coroutines perform their initial poll, register
    // their C wakers, and all 4 worker threads enter condvar park.
    sleep_host_ms(25);
    assert(baguio::coro_in_flight(rt) == 8);
    assert(baguio::coro_total_polls(rt) == 8);

    // Part 1: Verify ZERO spurious polls and ZERO spurious parks over 60ms idle!
    let polls_idle_start = baguio::coro_total_polls(rt);
    let parks_idle_start = baguio::coro_total_parks(rt);
    sleep_host_ms(60);
    let polls_idle_end = baguio::coro_total_polls(rt);
    let parks_idle_end = baguio::coro_total_parks(rt);
    assert(polls_idle_end == polls_idle_start);
    assert(parks_idle_end == parks_idle_start);

    // Part 2: Trigger all 8 primitives and verify event-driven wakeups.
    assert(baguio::try_send_raw(rx_ch, 101) == baguio::CH_OK);
    let prefill, pre_st = baguio::try_recv_raw(tx_ch);
    assert(pre_st == baguio::CH_OK && prefill == 999);
    baguio::notify_one(notify);
    baguio::release(sem, 1);
    assert(baguio::send_raw(os, 505));
    baguio::cancel(tok);
    baguio::close(tr);
    baguio::tracker_exit(tr);
    baguio::notify_one(js_gate);

    var sum: i64 = 0;
    for i in 8 {
        let v, ok = baguio::recv_blocking_raw(done);
        assert(ok);
        sum += v;
    }
    assert(sum == 101 + 202 + 303 + 404 + 505 + 606 + 707 + 808);
    let sent_v, sent_ok = baguio::recv_blocking_raw(tx_ch);
    assert(sent_ok && sent_v == 202);

    baguio::coro_wait_idle(rt);
    assert(baguio::coro_in_flight(rt) == 0);
    let wakes_after_part2 = baguio::coro_total_wakes(rt);
    assert(wakes_after_part2 >= 8);

    // Part 3: Sub-millisecond event-driven wakeup latency benchmark (20 rounds).
    let ping = baguio::notify_new();
    let pong = baguio::channel_new(4);
    let rounds: i64 = 20;
    baguio::coro_spawn<WakerTask>(rt, WakerTask.PingPong {
        f: latency_pong_coro { ping: ping, pong: pong, rounds: rounds },
    });

    // Give the coroutine time to register on `ping` and park its worker.
    sleep_host_ms(10);

    var total_lat_ns: i64 = 0;
    for i in rounds {
        sleep_host_ms(1); // Ensure worker re-parks before each wakeup signal.
        let t0 = baguio::now_ns();
        baguio::notify_one(ping);
        let t1, ok = baguio::recv_blocking_raw(pong);
        assert(ok);
        let dt = t1 - t0;
        if dt > 0 { total_lat_ns += dt; }
    }
    let avg_lat_us = (total_lat_ns / rounds) / 1000;
    assert(avg_lat_us < 1000); // Sub-millisecond (< 1000 us) average wakeup latency!

    baguio::coro_wait_idle(rt);
    assert(baguio::coro_in_flight(rt) == 0);
    let total_wakes = baguio::coro_total_wakes(rt);

    // Cleanup.
    baguio::destroy(ping);
    baguio::destroy(pong);
    baguio::destroy(done);
    baguio::destroy(rx_ch);
    baguio::destroy(tx_ch);
    baguio::destroy(notify);
    baguio::destroy(sem);
    baguio::destroy(os);
    baguio::destroy(tok);
    baguio::destroy(tr);
    baguio::destroy(js);
    baguio::destroy(js_gate);
    baguio::close(task_rt, task_tids);
    baguio::coro_close(rt, tids);

    print("PASS test_coro_wakers: idle_spurious_polls=0 idle_spurious_parks=0 wakes=", total_wakes,
          " avg_wakeup_us=", avg_lat_us);
}
