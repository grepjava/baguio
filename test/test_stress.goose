// Stress test: 10,000 tasks across 8 workers with recursive fan-out,
// work stealing, local queue overflows, cooperative yields, and clean shutdown.
import std;
import baguio from "..";

const TAG_FANOUT: u64 = 1;
const TAG_COMPUTE: u64 = 2;

fn handle_stress(ctx: baguio::WorkerContext) {
    if ctx.tag == TAG_FANOUT {
        let count = ctx.arg0;
        let ch = baguio::Channel { handle: ctx.arg1 as! u64 };
        for i in count {
            baguio::spawn_raw(ctx, TAG_COMPUTE, i + 1, ch.handle as! i64);
        }
        baguio::complete_raw(ctx, count);
    } else {
        let v = ctx.arg0;
        let ch = baguio::Channel { handle: ctx.arg1 as! u64 };
        if (v % 17) == 0 && ctx.wake_reason == baguio::WAKE_READY && v > 0 {
            baguio::yield_raw(ctx, -v, ctx.arg1);
            return;
        }
        let abs_v = if v < 0 { -v } else { v };
        baguio::send_blocking_raw(ch, abs_v);
        baguio::complete_raw(ctx, abs_v);
    }
}

thread_fn stress_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        handle_stress(ctx);
    };
}

fn main() {
    let workers = min(8, max(2, hardware_threads()));
    let rt = baguio::runtime_new(workers);
    let tids = baguio::start_workers(rt, stress_worker);

    let groups: i64 = 20;
    let per_group: i64 = 500;
    let total_leaf = groups * per_group; // 10,000 leaf tasks + 20 fanout tasks = 10,020 tasks!

    let out_ch = baguio::channel_new(rt, 256);

    var group_hs: baguio::JoinHandle[>..] = [];
    for g in groups {
        group_hs.push(baguio::spawn_raw(rt, TAG_FANOUT, per_group, out_ch.handle as! i64));
    }

    var sum: i64 = 0;
    for i in total_leaf {
        let v, ok = baguio::recv_blocking_raw(out_ch);
        assert(ok);
        sum += v;
    }

    for h in group_hs {
        let c, ok = baguio::join_raw(h);
        assert(ok && c == per_group);
    }

    let expected = groups * (per_group * (per_group + 1) / 2);
    assert(sum == expected);

    baguio::wait_idle(rt);
    let m = baguio::metrics(rt);
    assert(m.tasks_spawned == total_leaf + groups);
    assert(m.tasks_completed == total_leaf + groups);
    assert(m.tasks_in_flight == 0);
    assert(m.tasks_stolen > 0);

    baguio::destroy(out_ch);
    baguio::close(rt, tids);

    print("PASS test_stress: tasks=", m.tasks_completed,
          " workers=", m.num_workers,
          " stolen=", m.tasks_stolen,
          " overflows=", m.overflow_batches,
          " parks=", m.park_count);
}
