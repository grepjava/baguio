// examples/work_stealing_demo.goose — Demonstrates Tokio-style work stealing
// when a single seed task floods one worker's local deque with uneven CPU work.
import std;
import baguio from "..";

// Deterministic pseudo-work proportional to `iters`.
fn mix_work(seed: i64, iters: i64) -> i64 {
    var x: i64 = seed * 6364136223846793005 + 1442695040888963407;
    for i in iters {
        x = (x ^ (x >> 13)) * 1274126177 + i;
    }
    return x & 0xFFFF;
}

fn handle_raw_task(ctx: baguio::WorkerContext) {
    if ctx.tag == 1 {
        // Seed task: flood our own local deque with 512 tasks of varying cost.
        // Idle sibling workers will steal batches directly from our lock-free ring buffer!
        let n = ctx.arg0;
        for i in n {
            let cost = if (i % 8) == 0 { 8000 } else { 1000 };
            baguio::spawn_raw(ctx, 2, i + 1, cost);
        }
        baguio::complete_raw(ctx, n);
        return;
    }

    // Compute task: run CPU work and complete.
    let res = mix_work(ctx.arg0, ctx.arg1);
    baguio::complete_raw(ctx, res);
}

thread_fn ws_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        handle_raw_task(ctx);
    };
}

fn main() {
    let workers: i64 = 4;
    let rt = baguio::runtime_new(workers);
    let tids = baguio::start_workers(rt, ws_worker);

    let t0 = baguio::now_ns();
    let seed = baguio::spawn_raw(rt, 1, 512, 0);
    let spawned, ok = baguio::join_raw(seed);
    assert(ok && spawned == 512);

    baguio::wait_idle(rt);
    let elapsed_ms = (baguio::now_ns() - t0) / baguio::NS_PER_MS;

    let m = baguio::metrics(rt);
    print("Work-stealing demo finished in ", elapsed_ms, " ms");
    print("  tasks completed : ", m.tasks_completed);
    print("  tasks stolen    : ", m.tasks_stolen, " (", m.steal_successes, " successful steal ops)");
    print("  overflow batches: ", m.overflow_batches);
    print("  LIFO polls      : ", m.lifo_polls);
    print("  worker parks    : ", m.park_count);

    for w in workers {
        let wm = baguio::worker_metrics(rt, w);
        print("  worker[", w, "]: polls=", wm.polls,
              " steal_ops=", wm.steals,
              " stolen_tasks=", wm.tasks_stolen,
              " parks=", wm.parks);
    }

    baguio::close(rt, tids);
}
