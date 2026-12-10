// Test: Phase 2 — Dedicated dynamic blocking thread pool (`spawn_blocking`),
// `block_in_place` worker offload, idle thread keep-alive teardown,
// CoroRuntime `Wait.Join`, and graceful `shutdown` / `shutdown_timeout` drain.
import std;
import baguio from "..";

const TAG_PING: u64         = 1;
const TAG_WATCH_BLK: u64    = 2;
const TAG_BIP_PARENT: u64   = 3;
const TAG_BIP_SIBLING: u64  = 4;
const TAG_BIP_CLOSURE: u64  = 5;
const TAG_BLK_RAW: u64      = 10;

fn handle_async_task(ctx: baguio::WorkerContext) {
    if ctx.tag == TAG_PING {
        baguio::complete_raw(ctx, ctx.arg0 + 1);
        return;
    }

    if ctx.tag == TAG_WATCH_BLK {
        // arg0 = delay_ms (if arg1 == 0: not yet spawned), arg1 = blocking task_id once spawned
        if ctx.arg1 == 0 {
            let bh = baguio::spawn_blocking_sleep_ms(ctx, ctx.arg0, 4242);
            if baguio::watch_join(ctx, bh) {
                baguio::park_raw(ctx, ctx.arg0, bh.task_id as! i64);
                return;
            }
            let v, ok = baguio::join_take_raw(bh);
            assert(ok);
            baguio::complete_raw(ctx, v);
            return;
        }
        let bh = baguio::JoinHandle { rt: ctx.rt, task_id: ctx.arg1 as! u64 };
        let v, st = baguio::try_join_raw(bh);
        if st == baguio::JOIN_PENDING {
            if baguio::watch_join(ctx, bh) {
                baguio::park_raw(ctx, ctx.arg0, ctx.arg1);
                return;
            }
        }
        let fv, ok = baguio::join_take_raw(bh);
        assert(ok);
        baguio::complete_raw(ctx, fv);
        return;
    }

    if ctx.tag == TAG_BIP_PARENT {
        // arg0 = sibling count, arg1 = channel handle
        let count = ctx.arg0;
        let ch = baguio::Channel { handle: ctx.arg1 as! u64 };
        for i in count {
            baguio::spawn_detached_raw(ctx, TAG_BIP_SIBLING, i + 1, ch.handle as! i64);
        }
        // Enter block_in_place: offloads all local deque + LIFO sibling tasks to global queue!
        let offloaded = baguio::block_in_place_enter(ctx);
        assert(offloaded >= 1);
        // Sleep 60ms in place on this worker thread; sibling worker must execute all 20 tasks meanwhile.
        baguio::sleep_blocking_ms(60);
        let bip_done_ns = baguio::now_ns();
        baguio::block_in_place_exit(ctx);
        baguio::complete_raw(ctx, bip_done_ns);
        return;
    }

    if ctx.tag == TAG_BIP_SIBLING {
        let ch = baguio::Channel { handle: ctx.arg1 as! u64 };
        let ts = baguio::now_ns();
        baguio::try_send_raw(ch, ctx, ts);
        baguio::complete_raw(ctx, ctx.arg0);
        return;
    }

    if ctx.tag == TAG_BIP_CLOSURE {
        let val = baguio::block_in_place<i64>(ctx) {
            baguio::sleep_blocking_ms(10);
            ctx.arg0 * 7
        };
        baguio::block_in_place_void(ctx) {
            baguio::sleep_blocking_ms(5);
        };
        baguio::complete_raw(ctx, val);
        return;
    }
}

thread_fn async_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        handle_async_task(ctx);
    };
}

// Lane B raw Goose blocking worker
fn handle_raw_blocking(ctx: baguio::WorkerContext) {
    if ctx.tag == TAG_BLK_RAW {
        baguio::sleep_blocking_ms(ctx.arg0);
        baguio::complete_blocking_raw(ctx, ctx.arg1 * 3);
    }
}

thread_fn raw_blocking_worker(rt: baguio::Runtime, slot_id: i64) {
    baguio::run_blocking_raw_worker(rt, slot_id) { ctx =>
        handle_raw_blocking(ctx);
    };
}

// Lane B typed Goose blocking worker
struct BlockingWork {
    id: i64,
    delay_ms: i64,
}

struct BlockingOut {
    id: i64,
    squared: i64,
}

fn handle_typed_blocking(ctx: baguio::WorkerContext, job: BlockingWork) {
    baguio::sleep_blocking_ms(job.delay_ms);
    baguio::complete_blocking<BlockingOut>(ctx, BlockingOut {
        id: job.id,
        squared: job.id * job.id,
    });
}

thread_fn typed_blocking_worker(rt: baguio::Runtime, slot_id: i64) {
    baguio::run_blocking_worker<BlockingWork>(rt, slot_id) { ctx, job =>
        handle_typed_blocking(ctx, job);
    };
}

// CoroRuntime task awaiting a blocking JoinHandle via Wait.Join
coro fn coro_wait_blocking(h: baguio::JoinHandle, out_ch: baguio::Channel) yield baguio::Wait resume baguio::Event {
    let ev = yield baguio::wait_join(h);
    assert(ev == baguio::Event.Ready);
    let v, ok = baguio::join_take_raw(h);
    assert(ok);
    baguio::send_blocking_raw(out_ch, v);
}

fn step_coro_wait_blocking(f: coro_wait_blocking&, ev: baguio::Event) -> baguio::PollStep {
    return baguio::poll_coro(f, ev);
}

thread_fn coro_worker(crt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<coro_wait_blocking>(crt, worker_id, step_coro_wait_blocking);
}

fn main() {
    // ========================================================================
    // Part 1: 200 concurrent 50ms blocking jobs on a 2-worker runtime
    //         Verify async workers stay responsive (< 1ms avg latency) and
    //         async watch_join wakes cleanly when blocking job finishes.
    // ========================================================================
    var cfg1 = baguio::Config {
        num_workers: 2,
        max_blocking_threads: 256,
        blocking_keep_alive_ms: 5000,
        ..
    };
    let rt1 = baguio::runtime_new(cfg1);
    let tids1 = baguio::start_workers(rt1, async_worker);

    // Warm up async workers
    let warm_h = baguio::spawn_raw(rt1, TAG_PING, 0, 0);
    let warm_v, warm_ok = baguio::join_take_raw(warm_h);
    assert(warm_ok && warm_v == 1);

    let blk_start_ns = baguio::now_ns();
    var blk_handles: baguio::JoinHandle[>..] = [];
    for i in 200 {
        blk_handles.push(baguio::spawn_blocking_sleep_ms(rt1, 50, i + 1));
    }

    // Also spawn an async task that launches & asynchronously watches a blocking job
    let watch_h = baguio::spawn_raw(rt1, TAG_WATCH_BLK, 40, 0);

    // Snapshot blocking pool scaling while jobs are in flight
    let m1_peak = baguio::metrics(rt1);
    assert(m1_peak.blocking_threads_alive >= 16);

    // Run 100 async worker ping-pong tasks WHILE all 200 blocking jobs are sleeping!
    let pings: i64 = 100;
    let ping_t0 = baguio::now_ns();
    for i in pings {
        let ph = baguio::spawn_raw(rt1, TAG_PING, i, 0);
        let pv, pok = baguio::join_take_raw(ph);
        assert(pok && pv == i + 1);
    }
    let ping_elapsed_ns = baguio::now_ns() - ping_t0;
    let ping_avg_us = (ping_elapsed_ns / pings) / 1000;
    assert(ping_avg_us < 1000); // Strictly < 1ms average async worker latency!

    // Join all 200 concurrent blocking jobs
    var blk_sum: i64 = 0;
    for h in blk_handles {
        let v, ok = baguio::join_take_raw(h);
        assert(ok);
        blk_sum += v;
    }
    let blk_total_ms = (baguio::now_ns() - blk_start_ns) / baguio::NS_PER_MS;
    assert(blk_sum == 200 * 201 / 2);
    // 200 x 50ms serially would take 10,000ms; concurrently should finish well under 1000ms!
    assert(blk_total_ms < 1000);

    // Verify async watch_join completed cleanly
    let wv, wok = baguio::join_take_raw(watch_h);
    assert(wok && wv == 4242);

    baguio::close(rt1, tids1);

    // ========================================================================
    // Part 2: Goose `thread_fn` typed blocking pool + max_blocking_threads cap
    //         + CoroRuntime Wait.Join on a blocking JoinHandle
    // ========================================================================
    var cfg2 = baguio::Config {
        num_workers: 2,
        max_blocking_threads: 8,
        blocking_keep_alive_ms: 5000,
        ..
    };
    let rt2 = baguio::runtime_new(cfg2);
    let tids2 = baguio::start_workers(rt2, async_worker);

    let typed_t0 = baguio::now_ns();
    var typed_handles: baguio::JoinHandle[>..] = [];
    for i in 24 {
        typed_handles.push(baguio::spawn_blocking<BlockingWork>(
            rt2,
            BlockingWork { id: i + 1, delay_ms: 20 },
            typed_blocking_worker,
        ));
    }

    let m2_mid = baguio::metrics(rt2);
    assert(m2_mid.blocking_threads_alive >= 2);
    assert(m2_mid.blocking_threads_alive <= 8);

    var sq_sum: i64 = 0;
    for h, idx in typed_handles {
        let out, ok = baguio::join_take<BlockingOut>(h);
        assert(ok);
        assert(out.id == idx + 1);
        assert(out.squared == (idx + 1) * (idx + 1));
        sq_sum += out.squared;
    }
    let typed_ms = (baguio::now_ns() - typed_t0) / baguio::NS_PER_MS;
    assert(sq_sum == 24 * 25 * 49 / 6);
    assert(typed_ms < 400); // 3 waves x 20ms (~60ms) << 480ms serial

    // Verify CoroRuntime event-driven Wait.Join on a blocking task
    let crt = baguio::coro_runtime_new(2);
    let ctids = baguio::coro_start_workers(crt, coro_worker);
    let coro_ch = baguio::channel_new(rt2, 4);
    let bh_coro = baguio::spawn_blocking_sleep_ms(rt2, 25, 9876);
    baguio::coro_spawn(crt, coro_wait_blocking { h: bh_coro, out_ch: coro_ch });
    let cv, cok = baguio::recv_blocking_raw(coro_ch);
    assert(cok && cv == 9876);
    baguio::coro_wait_idle(crt);
    assert(baguio::coro_total_polls(crt) <= 3); // Zero busy-polling!
    baguio::coro_close(crt, ctids);
    baguio::destroy(coro_ch);

    baguio::close(rt2, tids2);

    // ========================================================================
    // Part 3: Idle blocking thread scale-down (blocking_keep_alive_ms = 60)
    // ========================================================================
    var cfg3 = baguio::Config {
        num_workers: 2,
        max_blocking_threads: 32,
        blocking_keep_alive_ms: 60,
        ..
    };
    let rt3 = baguio::runtime_new(cfg3);
    let tids3 = baguio::start_workers(rt3, async_worker);

    var ka_handles: baguio::JoinHandle[>..] = [];
    for i in 12 {
        ka_handles.push(baguio::spawn_blocking_sleep_ms(rt3, 10, i));
    }
    for i in 6 {
        ka_handles.push(baguio::spawn_blocking_raw(rt3, TAG_BLK_RAW, 10, i + 1, raw_blocking_worker));
    }
    let m3_peak = baguio::metrics(rt3);
    assert(m3_peak.blocking_threads_alive >= 4);

    for h in ka_handles {
        let _, ok = baguio::join_take_raw(h);
        assert(ok);
    }

    // Wait longer than keep_alive_ms (60ms) so all idle blocking threads exit automatically
    baguio::sleep_blocking_ms(220);
    baguio::reap_blocking_workers(rt3);
    let m3_idle = baguio::metrics(rt3);
    assert(m3_idle.blocking_threads_alive == 0);
    assert(m3_idle.blocking_threads_idle == 0);
    assert(m3_idle.blocking_queue_depth == 0);

    baguio::close(rt3, tids3);

    // ========================================================================
    // Part 4: `block_in_place` offloads local deque + LIFO tasks to sibling
    // ========================================================================
    let rt4 = baguio::runtime_new(2);
    let tids4 = baguio::start_workers(rt4, async_worker);
    let bip_n: i64 = 20;
    let bip_ch = baguio::channel_new(rt4, bip_n + 4);

    let bip_h = baguio::spawn_raw(rt4, TAG_BIP_PARENT, bip_n, bip_ch.handle as! i64);

    // Collect all 20 sibling completion timestamps
    var max_sib_ts: i64 = 0;
    for i in bip_n {
        let ts, ok = baguio::recv_blocking_raw(bip_ch);
        assert(ok);
        if ts > max_sib_ts { max_sib_ts = ts; }
    }

    let bip_done_ns, bip_ok = baguio::join_take_raw(bip_h);
    assert(bip_ok);
    // All 20 sibling tasks MUST have finished while parent worker was blocked in place!
    assert(max_sib_ts < bip_done_ns);

    // Also verify block_in_place<R> and block_in_place_void trailing block helpers
    let bip_ch_res = baguio::spawn_raw(rt4, TAG_BIP_CLOSURE, 6, 0);
    let bip_v, bip_vok = baguio::join_take_raw(bip_ch_res);
    assert(bip_vok && bip_v == 42);

    baguio::destroy(bip_ch);
    baguio::close(rt4, tids4);

    // ========================================================================
    // Part 5: Graceful shutdown & shutdown_timeout drain with active blocking jobs
    // ========================================================================
    // 5a: All blocking jobs complete within shutdown_timeout -> returns true
    let rt5a = baguio::runtime_new(2);
    let tids5a = baguio::start_workers(rt5a, async_worker);
    var drain_hs: baguio::JoinHandle[>..] = [];
    for i in 8 {
        drain_hs.push(baguio::spawn_blocking_sleep_ms(rt5a, 30, i + 10));
    }
    for i in 4 {
        drain_hs.push(baguio::spawn_blocking_raw(rt5a, TAG_BLK_RAW, 30, i + 1, raw_blocking_worker));
    }
    let drained_ok = baguio::shutdown_timeout_ms(rt5a, 600);
    assert(drained_ok);
    let m5a = baguio::metrics(rt5a);
    assert(m5a.tasks_completed == 12);
    assert(m5a.tasks_in_flight == 0);
    for h in drain_hs {
        let _, ok = baguio::join_take_raw(h);
        assert(ok);
    }
    baguio::join_workers(tids5a);
    baguio::join_blocking_workers(rt5a);
    baguio::destroy(rt5a);

    // 5b: Blocking job exceeds shutdown_timeout -> escalates (returns false) and tears down safely
    let rt5b = baguio::runtime_new(2);
    let tids5b = baguio::start_workers(rt5b, async_worker);
    let slow_h = baguio::spawn_blocking_sleep_ms(rt5b, 150, 555);
    let drained_slow = baguio::shutdown_timeout_ms(rt5b, 25);
    assert(!drained_slow);
    baguio::release(slow_h);
    baguio::join_workers(tids5b);
    baguio::join_blocking_workers(rt5b);
    baguio::destroy(rt5b);

    print("PASS test_blocking_pool: 200x50ms_total_ms=", blk_total_ms,
          " peak_threads=", m1_peak.blocking_threads_alive,
          " async_ping_avg_us=", ping_avg_us,
          " typed_24x20ms_ms=", typed_ms,
          " idle_after_ka=", m3_idle.blocking_threads_alive);
}
