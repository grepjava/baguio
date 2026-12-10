// examples/benchmark.goose — Benchmarks for baguio's Tokio-style work-stealing
// runtime:
//   1. Raw task spawn + execute throughput (fan-out from local deques)
//   2. Skewed CPU work-stealing speedup (1 vs 2 vs 4 vs 8 workers)
//   3. Bounded Channel MPMC throughput
import std;
import baguio from "..";

fn cpu_kernel(seed: i64, iters: i64) -> i64 {
    var x: i64 = seed * 6364136223846793005 + 1442695040888963407;
    for i in iters {
        x = (x ^ (x >> 13)) * 1274126177 + i;
    }
    return x & 0xFFFF;
}

// arg0 == 1 -> fan-out spawn `arg1` tiny tasks (kind=2)
// arg0 == 2 -> tiny no-op task
// arg0 == 3 -> fan-out spawn `arg1` skewed CPU tasks (kind=4)
// arg0 == 4 -> CPU kernel with `arg1` iterations
fn handle_bench_raw(ctx: baguio::WorkerContext) {
    if ctx.arg0 == 1 {
        let n = ctx.arg1;
        for i in n {
            baguio::spawn_raw(ctx, 2, i);
        }
        baguio::complete_raw(ctx, n);
        return;
    }
    if ctx.arg0 == 2 {
        baguio::complete_raw(ctx, ctx.arg1);
        return;
    }
    if ctx.arg0 == 3 {
        let n = ctx.arg1;
        for i in n {
            // Skewed cost: 1 in 4 tasks is 4x heavier -> tests dynamic work stealing!
            let iters = if (i % 4) == 0 { 16000 } else { 4000 };
            baguio::spawn_raw(ctx, 4, iters);
        }
        baguio::complete_raw(ctx, n);
        return;
    }
    let r = cpu_kernel(ctx.worker_id + 1, ctx.arg1);
    baguio::complete_raw(ctx, r);
}

thread_fn bench_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        handle_bench_raw(ctx);
    };
}

fn bench_throughput(workers: i64, seeds: i64, per_seed: i64) {
    let rt = baguio::runtime_new(workers);
    let tids = baguio::start_workers(rt, bench_worker);
    let total_tasks = seeds * (per_seed + 1);

    let t0 = baguio::now_ns();
    for s in seeds {
        baguio::spawn_raw(rt, 1, per_seed);
    }
    baguio::wait_idle(rt);
    let dt_ns = max(1, baguio::now_ns() - t0);

    let m = baguio::metrics(rt);
    assert(m.tasks_completed == total_tasks);
    let dt_ms = dt_ns / baguio::NS_PER_MS;
    let ktasks_per_sec = (total_tasks * 1000000) / dt_ns;
    print("  [", workers, "w] ", total_tasks, " tasks in ", dt_ms, " ms (~",
          ktasks_per_sec, " K tasks/s, stolen=", m.tasks_stolen,
          ", overflows=", m.overflow_batches, ")");

    baguio::close(rt, tids);
}

fn bench_cpu_steal(workers: i64, num_tasks: i64) -> i64 {
    let rt = baguio::runtime_new(workers);
    let tids = baguio::start_workers(rt, bench_worker);

    let t0 = baguio::now_ns();
    // All tasks are spawned from a single seed task on one worker to maximize
    // work-stealing pressure!
    baguio::spawn_raw(rt, 3, num_tasks);
    baguio::wait_idle(rt);
    let dt_ns = max(1, baguio::now_ns() - t0);

    let m = baguio::metrics(rt);
    assert(m.tasks_completed == num_tasks + 1);
    let dt_ms = dt_ns / baguio::NS_PER_MS;
    print("  [", workers, "w] ", num_tasks, " skewed CPU tasks in ", dt_ms,
          " ms (stolen=", m.tasks_stolen, ", steal_ops=", m.steal_successes, ")");

    baguio::close(rt, tids);
    return dt_ns;
}

enum ChanBenchTask {
    Sender   { ch: baguio::Channel, count: i64, sent: i64 },
    Receiver { ch: baguio::Channel, count: i64, got: i64, sum: i64 },
}

fn handle_chan_bench(ctx_in: baguio::WorkerContext, t: ChanBenchTask) {
    var ctx = ctx_in;
    match t {
        Sender s => {
            var i = s.sent;
            while i < s.count {
                let st = baguio::try_send_raw(s.ch, ctx, i + 1);
                if st == baguio::CH_OK {
                    i++;
                    if !baguio::consume_budget(ctx) {
                        baguio::yield_task<ChanBenchTask>(ctx, ChanBenchTask.Sender { ch: s.ch, count: s.count, sent: i });
                        return;
                    }
                } else if st == baguio::CH_CLOSED {
                    break;
                } else {
                    if baguio::watch_send(s.ch, ctx) {
                        baguio::park<ChanBenchTask>(ctx, ChanBenchTask.Sender { ch: s.ch, count: s.count, sent: i });
                        return;
                    }
                }
            }
            baguio::complete_raw(ctx, i);
        },
        Receiver r => {
            var got = r.got;
            var sum = r.sum;
            while got < r.count {
                let v, st = baguio::try_recv_raw(r.ch, ctx);
                if st == baguio::CH_OK {
                    sum += v;
                    got++;
                    if !baguio::consume_budget(ctx) {
                        baguio::yield_task<ChanBenchTask>(ctx, ChanBenchTask.Receiver { ch: r.ch, count: r.count, got: got, sum: sum });
                        return;
                    }
                } else if st == baguio::CH_CLOSED {
                    break;
                } else {
                    if baguio::watch_recv(r.ch, ctx) {
                        baguio::park<ChanBenchTask>(ctx, ChanBenchTask.Receiver { ch: r.ch, count: r.count, got: got, sum: sum });
                        return;
                    }
                }
            }
            baguio::complete_raw(ctx, sum);
        },
    }
}

thread_fn chan_bench_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<ChanBenchTask>(rt, worker_id) { ctx, task =>
        handle_chan_bench(ctx, task);
    };
}

fn bench_channel(workers: i64, pairs: i64, msgs_per_pair: i64) {
    let rt = baguio::runtime_new(workers);
    let tids = baguio::start_workers(rt, chan_bench_worker);
    let ch = baguio::channel_new(rt, 256);
    let total_msgs = pairs * msgs_per_pair;

    let t0 = baguio::now_ns();
    for p in pairs {
        baguio::spawn<ChanBenchTask>(rt, ChanBenchTask.Sender {
            ch: ch, count: msgs_per_pair, sent: 0,
        });
        baguio::spawn<ChanBenchTask>(rt, ChanBenchTask.Receiver {
            ch: ch, count: msgs_per_pair, got: 0, sum: 0,
        });
    }
    baguio::wait_idle(rt);
    let dt_ns = max(1, baguio::now_ns() - t0);
    let dt_ms = dt_ns / baguio::NS_PER_MS;
    let kmsgs_per_sec = (total_msgs * 1000000) / dt_ns;
    print("  [", workers, "w] ", total_msgs, " msgs (", pairs, "P/", pairs, "C, cap=256) in ",
          dt_ms, " ms (~", kmsgs_per_sec, " K msgs/s)");

    baguio::destroy(ch);
    baguio::close(rt, tids);
}

fn main() {
    let hw = hardware_threads();
    print("=== baguio Work-Stealing Scheduler Benchmarks (hardware_threads=", hw, ") ===");

    print("\n1. Raw Task Spawn + Execute Throughput (200,000+ tasks):");
    bench_throughput(1, 200, 1000);
    bench_throughput(2, 200, 1000);
    bench_throughput(4, 200, 1000);
    if hw >= 8 {
        bench_throughput(8, 200, 1000);
    }

    print("\n2. Single-Seed Skewed CPU Work-Stealing Speedup (4,000 tasks):");
    let t1 = bench_cpu_steal(1, 4000);
    let t2 = bench_cpu_steal(2, 4000);
    let t4 = bench_cpu_steal(4, 4000);
    print("  speedup 2w vs 1w: ", (t1 * 100) / t2, "%");
    print("  speedup 4w vs 1w: ", (t1 * 100) / t4, "%");
    if hw >= 8 {
        let t8 = bench_cpu_steal(8, 4000);
        print("  speedup 8w vs 1w: ", (t1 * 100) / t8, "%");
    }

    print("\n3. Bounded Channel MPMC Throughput:");
    bench_channel(4, 4, 25000);
}
