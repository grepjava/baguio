// Test: Tokio-style local LIFO slot, 256-slot lock-free deque, overflow to
// global queue, and real cross-worker work stealing.
import std;
import baguio from "..";

const TAG_SEED: u64 = 1;
const TAG_LEAF: u64 = 2;
const TAG_YIELD: u64 = 3;

// CPU-bound leaf work so sibling workers steal from the seed worker's deque.
fn spin_work(n: i64) -> i64 {
    var acc: i64 = n;
    for i in 2000 {
        acc = (acc * 1103515245 + 12345 + i) & 0x7FFFFFFF;
    }
    return acc;
}

thread_fn raw_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        if ctx.tag == TAG_SEED {
            let count = ctx.arg0;
            let out_ch = baguio::Channel { handle: ctx.arg1 as! u64 };
            for i in count {
                baguio::spawn_raw(ctx, TAG_LEAF, i + 1, out_ch.handle as! i64);
            }
            baguio::complete_raw(ctx, count);
        } else if ctx.tag == TAG_LEAF {
            let v = ctx.arg0;
            let _ = spin_work(v);
            let out_ch = baguio::Channel { handle: ctx.arg1 as! u64 };
            baguio::send_blocking_raw(out_ch, v);
            baguio::complete_raw(ctx, v * v);
        } else if ctx.tag == TAG_YIELD {
            if ctx.arg0 > 0 {
                baguio::yield_raw(ctx, ctx.arg0 - 1, ctx.arg1 + 10);
            } else {
                baguio::complete_raw(ctx, ctx.arg1);
            }
        }
    };
}

struct TypedJob {
    id: i64,
    label: u8[..16],
    steps_left: i64,
    acc: i64,
}

struct TypedResult {
    id: i64,
    total: i64,
}

thread_fn typed_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<TypedJob>(rt, worker_id) { ctx, job =>
        var j = job;
        if j.steps_left > 0 {
            j.steps_left -= 1;
            j.acc += j.id;
            baguio::yield_task(ctx, j);
        } else {
            baguio::complete(ctx, TypedResult { id: j.id, total: j.acc });
        }
    };
}

fn main() {
    // --- Part 1: Deterministic 256-slot local deque overflow on 1 worker ---
    let rt_ov = baguio::runtime_new(1);
    let tids_ov = baguio::start_workers(rt_ov, raw_worker);
    let ov_n: i64 = 400;
    let ov_ch = baguio::channel_new(rt_ov, ov_n + 16);
    let ov_seed = baguio::spawn_raw(rt_ov, TAG_SEED, ov_n, ov_ch.handle as! i64);
    let ov_res, ov_ok = baguio::join_raw(ov_seed);
    assert(ov_ok && ov_res == ov_n);
    var ov_sum: i64 = 0;
    for i in ov_n {
        let v, ok = baguio::recv_blocking_raw(ov_ch);
        assert(ok);
        ov_sum += v;
    }
    assert(ov_sum == ov_n * (ov_n + 1) / 2);
    baguio::wait_idle(rt_ov);
    let m_ov = baguio::metrics(rt_ov);
    assert(m_ov.overflow_batches >= 1);
    assert(m_ov.tasks_completed == ov_n + 1);
    baguio::destroy(ov_ch);
    baguio::close(rt_ov, tids_ov);

    // --- Part 2: 4-worker lock-free work stealing & LIFO slot ---
    var cfg = baguio::Config {
        num_workers: 4,
        global_queue_interval: 61,
        max_lifo_polls: 31,
        coop_budget: 128,
        ..
    };
    let rt = baguio::runtime_new(cfg);
    let tids = baguio::start_workers(rt, raw_worker);

    let n: i64 = 600;
    let out_ch = baguio::channel_new(rt, n + 16);

    let seed_h = baguio::spawn_raw(rt, TAG_SEED, n, out_ch.handle as! i64);
    let seed_res, seed_ok = baguio::join_raw(seed_h);
    assert(seed_ok && seed_res == n);

    var sum: i64 = 0;
    for i in n {
        let v, ok = baguio::recv_blocking_raw(out_ch);
        assert(ok);
        sum += v;
    }
    assert(sum == n * (n + 1) / 2);

    // Test cooperative yielding task.
    let yh = baguio::spawn_raw(rt, TAG_YIELD, 5, 7);
    let yres, yok = baguio::join_raw(yh);
    assert(yok && yres == 57);

    baguio::wait_idle(rt);
    let m = baguio::metrics(rt);
    assert(m.tasks_spawned == n + 2);
    assert(m.tasks_completed == n + 2);
    assert(m.tasks_in_flight == 0);
    assert(m.local_pushes > 0);
    assert(m.tasks_stolen > 0);

    var active_workers: i64 = 0;
    for w in 4 {
        let wm = baguio::worker_metrics(rt, w);
        if wm.polls > 0 { active_workers++; }
    }
    assert(active_workers >= 2);

    baguio::destroy(out_ch);
    baguio::close(rt, tids);

    // --- Part 3: Generic typed struct tasks with multi-step yields & JoinHandle<TypedResult> ---
    let rt2 = baguio::runtime_new(4);
    let tids2 = baguio::start_workers(rt2, typed_worker);

    var handles: baguio::JoinHandle[>..] = [];
    for i in 64 {
        handles.push(baguio::spawn(rt2, TypedJob {
            id: i + 1,
            label: "task",
            steps_left: 4,
            acc: 0,
        }));
    }

    var typed_sum: i64 = 0;
    for h, idx in handles {
        let res, ok = baguio::join<TypedResult>(h);
        assert(ok);
        assert(res.id == idx + 1);
        assert(res.total == (idx + 1) * 4);
        typed_sum += res.total;
        baguio::release(h);
    }
    assert(typed_sum == (64 * 65 / 2) * 4);

    baguio::close(rt2, tids2);
    print("PASS test_deque_and_steal: stolen=", m.tasks_stolen,
          " steal_successes=", m.steal_successes,
          " overflow_batches(1w)=", m_ov.overflow_batches,
          " lifo_polls=", m.lifo_polls,
          " active_workers=", active_workers);
}
