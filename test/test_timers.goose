// Test: Integrated monotonic timer wheel (sleep_after_ms, timer_at_ns,
// timer_cancel, and timed waking of parked workers).
import std;
import baguio from "..";

struct SleepTask {
    id: i64,
    delay_ms: i64,
    armed: bool,
    start_ns: i64,
    out_ch: baguio::Channel,
}

thread_fn timer_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<SleepTask>(rt, worker_id) { ctx, st =>
        var t = st;
        if !t.armed {
            t.armed = true;
            t.start_ns = baguio::now_ns();
            baguio::timer_after_ms(ctx, t.delay_ms);
            baguio::park(ctx, t);
        } else {
            assert(ctx.wake_reason == baguio::WAKE_TIMEOUT);
            let elapsed_ms = (baguio::now_ns() - t.start_ns) / baguio::NS_PER_MS;
            baguio::send_blocking_raw(t.out_ch, t.id);
            baguio::complete_raw(ctx, elapsed_ms);
        }
    };
}

fn main() {
    let rt = baguio::runtime_new(2);
    let tids = baguio::start_workers(rt, timer_worker);

    let out_ch = baguio::channel_new(rt, 16);

    // Spawn 3 timers out of order: 60ms, 15ms, 35ms.
    // They should complete in ascending deadline order: id=2 (15ms), id=3 (35ms), id=1 (60ms).
    let h1 = baguio::spawn(rt, SleepTask { id: 1, delay_ms: 60, armed: false, start_ns: 0, out_ch: out_ch });
    let h2 = baguio::spawn(rt, SleepTask { id: 2, delay_ms: 15, armed: false, start_ns: 0, out_ch: out_ch });
    let h3 = baguio::spawn(rt, SleepTask { id: 3, delay_ms: 35, armed: false, start_ns: 0, out_ch: out_ch });

    let first, ok1 = baguio::recv_blocking_raw(out_ch);
    let second, ok2 = baguio::recv_blocking_raw(out_ch);
    let third, ok3 = baguio::recv_blocking_raw(out_ch);
    assert(ok1 && ok2 && ok3);
    assert(first == 2 && second == 3 && third == 1);

    let e1, j1 = baguio::join_raw(h1);
    let e2, j2 = baguio::join_raw(h2);
    let e3, j3 = baguio::join_raw(h3);
    assert(j1 && j2 && j3);
    assert(e2 >= 12);
    assert(e3 >= 30);
    assert(e1 >= 55);

    // Test timer cancellation directly.
    let tid = baguio::baguio_timer_after_ns(rt.handle, baguio::duration_secs(30), 0);
    assert(baguio::timer_cancel(rt, tid));
    assert(!baguio::timer_cancel(rt, tid));

    let m = baguio::metrics(rt);
    assert(m.timers_fired >= 3);

    baguio::destroy(out_ch);
    baguio::close(rt, tids);
    print("PASS test_timers: order=", first, ",", second, ",", third,
          " elapsed_ms=", e2, ",", e3, ",", e1,
          " timers_fired=", m.timers_fired);
}
