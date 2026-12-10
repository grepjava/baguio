// examples/pipeline.goose — Multi-stage asynchronous task pipeline using
// baguio's work-stealing Runtime with bounded Channels (backpressure + wakers),
// Barrier synchronization, and Oneshot completion notification.
import std;
import baguio from "..";

enum StageTask {
    // Stage 1: generates numbers 1..count into stage1_ch.
    Generator { next: i64, count: i64, out_ch: baguio::Channel },
    // Stage 2: transforms x -> x * 3 + 1 from in_ch to out_ch; last worker closes out_ch via barrier.
    Transform { in_ch: baguio::Channel, out_ch: baguio::Channel, done_barrier: baguio::Barrier, has_pending: bool, pending: i64, waiting_barrier: bool },
    // Stage 3: aggregates all transformed items and sends the final sum on Oneshot.
    Sink { in_ch: baguio::Channel, sum: i64, count: i64, done: baguio::Oneshot },
}

fn step_stage(ctx_in: baguio::WorkerContext, task: StageTask) {
    var ctx = ctx_in;
    match task {
        Generator g => {
            var cur = g.next;
            while cur <= g.count {
                let st = baguio::try_send_raw(g.out_ch, ctx, cur);
                if st == baguio::CH_OK {
                    cur++;
                    if !baguio::consume_budget(ctx) {
                        baguio::yield_task<StageTask>(ctx, StageTask.Generator {
                            next: cur, count: g.count, out_ch: g.out_ch,
                        });
                        return;
                    }
                    continue;
                }
                if st == baguio::CH_CLOSED { break; }
                // Backpressure: channel is full; register send waker & park task.
                if baguio::watch_send(g.out_ch, ctx) {
                    baguio::park<StageTask>(ctx, StageTask.Generator {
                        next: cur, count: g.count, out_ch: g.out_ch,
                    });
                    return;
                }
            }
            baguio::close(g.out_ch, ctx);
            baguio::complete_raw(ctx, g.count);
        },
        Transform t => {
            if t.waiting_barrier {
                // Woken after all transform workers finished draining in_ch.
                baguio::complete_raw(ctx, 1);
                return;
            }
            var has_p = t.has_pending;
            var pval = t.pending;
            loop {
                if has_p {
                    let st = baguio::try_send_raw(t.out_ch, ctx, pval);
                    if st == baguio::CH_OK {
                        has_p = false;
                        if !baguio::consume_budget(ctx) {
                            baguio::yield_task<StageTask>(ctx, StageTask.Transform {
                                in_ch: t.in_ch, out_ch: t.out_ch, done_barrier: t.done_barrier,
                                has_pending: false, pending: 0, waiting_barrier: false,
                            });
                            return;
                        }
                    } else if st == baguio::CH_CLOSED {
                        baguio::complete_raw(ctx, 0);
                        return;
                    } else {
                        if baguio::watch_send(t.out_ch, ctx) {
                            baguio::park<StageTask>(ctx, StageTask.Transform {
                                in_ch: t.in_ch, out_ch: t.out_ch, done_barrier: t.done_barrier,
                                has_pending: true, pending: pval, waiting_barrier: false,
                            });
                            return;
                        }
                        continue;
                    }
                }

                let v, st = baguio::try_recv_raw(t.in_ch, ctx);
                if st == baguio::CH_OK {
                    pval = v * 3 + 1;
                    has_p = true;
                    continue;
                }
                if st == baguio::CH_CLOSED {
                    // Coordinate with sibling transform workers: leader closes out_ch.
                    let bar = baguio::arrive_async(t.done_barrier, ctx);
                    if bar == 0 {
                        baguio::park<StageTask>(ctx, StageTask.Transform {
                            in_ch: t.in_ch, out_ch: t.out_ch, done_barrier: t.done_barrier,
                            has_pending: false, pending: 0, waiting_barrier: true,
                        });
                        return;
                    }
                    if bar == 2 {
                        baguio::close(t.out_ch, ctx);
                    }
                    baguio::complete_raw(ctx, 1);
                    return;
                }
                if baguio::watch_recv(t.in_ch, ctx) {
                    baguio::park<StageTask>(ctx, StageTask.Transform {
                        in_ch: t.in_ch, out_ch: t.out_ch, done_barrier: t.done_barrier,
                        has_pending: false, pending: 0, waiting_barrier: false,
                    });
                    return;
                }
            }
        },
        Sink s => {
            var acc = s.sum;
            var cnt = s.count;
            loop {
                let v, st = baguio::try_recv_raw(s.in_ch, ctx);
                if st == baguio::CH_OK {
                    acc += v;
                    cnt++;
                    if !baguio::consume_budget(ctx) {
                        baguio::yield_task<StageTask>(ctx, StageTask.Sink {
                            in_ch: s.in_ch, sum: acc, count: cnt, done: s.done,
                        });
                        return;
                    }
                    continue;
                }
                if st == baguio::CH_CLOSED {
                    baguio::send_raw(s.done, ctx, acc);
                    baguio::complete_raw(ctx, cnt);
                    return;
                }
                if baguio::watch_recv(s.in_ch, ctx) {
                    baguio::park<StageTask>(ctx, StageTask.Sink {
                        in_ch: s.in_ch, sum: acc, count: cnt, done: s.done,
                    });
                    return;
                }
            }
        },
    }
}

thread_fn pipeline_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<StageTask>(rt, worker_id) { ctx, task =>
        step_stage(ctx, task);
    };
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, pipeline_worker);

    let items: i64 = 5000;
    let transformers: i64 = 4;
    let ch1 = baguio::channel_new(rt, 32);
    let ch2 = baguio::channel_new(rt, 32);
    let done_bar = baguio::barrier_new(rt, transformers);
    let final_sum = baguio::oneshot_new(rt);

    let t0 = baguio::now_ns();

    baguio::spawn<StageTask>(rt, StageTask.Generator {
        next: 1, count: items, out_ch: ch1,
    });
    for i in transformers {
        baguio::spawn<StageTask>(rt, StageTask.Transform {
            in_ch: ch1, out_ch: ch2, done_barrier: done_bar,
            has_pending: false, pending: 0, waiting_barrier: false,
        });
    }
    let sink_h = baguio::spawn<StageTask>(rt, StageTask.Sink {
        in_ch: ch2, sum: 0, count: 0, done: final_sum,
    });

    let sum, ok_sum = baguio::recv_blocking_raw(final_sum);
    let processed, ok_cnt = baguio::join_raw(sink_h);
    let elapsed_ms = (baguio::now_ns() - t0) / baguio::NS_PER_MS;

    // sum(3*k + 1 for k=1..5000) = 3 * (5000 * 5001 / 2) + 5000 = 37,512,500
    let expected = 3 * (items * (items + 1) / 2) + items;
    assert(ok_sum && sum == expected);
    assert(ok_cnt && processed == items);

    let m = baguio::metrics(rt);
    print("Pipeline processed ", processed, " items in ", elapsed_ms, " ms");
    print("  sum=", sum, " (expected=", expected, ")");
    print("  completed=", m.tasks_completed, " stolen=", m.tasks_stolen, " parks=", m.park_count);

    baguio::destroy(final_sum);
    baguio::destroy(done_bar);
    baguio::destroy(ch1);
    baguio::destroy(ch2);
    baguio::close(rt, tids);
}
