// Test: Structured task lifecycle primitives:
//   1. shutdown_timeout (clean drain & escalation to shutdown_now)
//   2. Hierarchical CancellationToken (parent/child cascade, sibling isolation, async watch_cancel)
//   3. JoinSet (out-of-order completion, typed & raw, try_join_next, watch_join_next, abort_all)
//   4. TaskTracker (track, enter/exit, close/reopen, wait_blocking, watch_tracker)
//   5. Current-thread runtime (runtime_current_thread, block_on, block_on_raw, run_until_idle)
import std;
import baguio from "..";

struct TypedResult {
    id: i64,
    doubled: i64,
}

enum LifeTask {
    DelayedRaw     { id: i64, delay_ms: i64, armed: bool },
    DelayedTyped   { id: i64, delay_ms: i64, armed: bool },
    WaitCancel     { tok: baguio::CancellationToken, parked_ch: baguio::Channel, armed: bool },
    JoinSetWatcher { js: baguio::JoinSet, sum: i64, count: i64 },
    TrackerWaiter  { tr: baguio::TaskTracker, armed: bool },
    CurrentRoot    { depth: i64, ch: baguio::Channel, phase: i64, child: baguio::JoinHandle },
    CurrentChild   { val: i64, delay_ms: i64, ch: baguio::Channel, armed: bool },
}

fn handle_life_task(ctx: baguio::WorkerContext, task: LifeTask) {
    match task {
        DelayedRaw d => {
            if !d.armed && d.delay_ms > 0 {
                baguio::timer_after_ms(ctx, d.delay_ms);
                baguio::park<LifeTask>(ctx, LifeTask.DelayedRaw {
                    id: d.id, delay_ms: d.delay_ms, armed: true,
                });
                return;
            }
            baguio::complete_raw(ctx, d.id);
        },
        DelayedTyped d => {
            if !d.armed && d.delay_ms > 0 {
                baguio::timer_after_ms(ctx, d.delay_ms);
                baguio::park<LifeTask>(ctx, LifeTask.DelayedTyped {
                    id: d.id, delay_ms: d.delay_ms, armed: true,
                });
                return;
            }
            baguio::complete<TypedResult>(ctx, TypedResult { id: d.id, doubled: d.id * 2 });
        },
        WaitCancel w => {
            if baguio::is_cancelled(w.tok) {
                let reason = if w.armed { ctx.wake_reason } else { baguio::WAKE_CANCELLED };
                baguio::complete_raw(ctx, reason);
                return;
            }
            if baguio::watch_cancel(w.tok, ctx) {
                baguio::try_send_raw(w.parked_ch, ctx, 1);
                baguio::park<LifeTask>(ctx, LifeTask.WaitCancel {
                    tok: w.tok, parked_ch: w.parked_ch, armed: true,
                });
            } else {
                baguio::complete_raw(ctx, baguio::WAKE_CANCELLED);
            }
        },
        JoinSetWatcher jw => {
            var cur_sum = jw.sum;
            var cur_cnt = jw.count;
            loop {
                let res, rc = baguio::try_join_next_raw(jw.js);
                if rc == 1 {
                    if res.status == baguio::JOIN_COMPLETED {
                        cur_sum += res.value;
                        cur_cnt += 1;
                    }
                } else if rc == 0 {
                    if baguio::watch_join_next(jw.js, ctx) {
                        baguio::park<LifeTask>(ctx, LifeTask.JoinSetWatcher {
                            js: jw.js, sum: cur_sum, count: cur_cnt,
                        });
                        return;
                    }
                } else {
                    // JoinSet is now empty!
                    baguio::complete_raw(ctx, cur_sum * 100 + cur_cnt);
                    return;
                }
            }
        },
        TrackerWaiter tw => {
            if baguio::is_closed(tw.tr) && baguio::is_empty(tw.tr) {
                baguio::complete_raw(ctx, 777);
                return;
            }
            if baguio::watch_tracker(tw.tr, ctx) {
                baguio::park<LifeTask>(ctx, LifeTask.TrackerWaiter { tr: tw.tr, armed: true });
            } else {
                baguio::complete_raw(ctx, 777);
            }
        },
        CurrentRoot r => {
            if r.phase == 0 {
                let ch_h = baguio::spawn<LifeTask>(ctx, LifeTask.CurrentChild {
                    val: r.depth * 10, delay_ms: 8, ch: r.ch, armed: false,
                });
                let next = LifeTask.CurrentRoot { depth: r.depth, ch: r.ch, phase: 1, child: ch_h };
                if baguio::watch_join(ctx, ch_h) {
                    baguio::park<LifeTask>(ctx, next);
                } else {
                    baguio::yield_task<LifeTask>(ctx, next);
                }
                return;
            }
            let cv, st = baguio::try_join_raw(r.child);
            if st == baguio::JOIN_PENDING {
                if baguio::watch_join(ctx, r.child) {
                    baguio::park<LifeTask>(ctx, task);
                    return;
                }
            }
            baguio::release(r.child);
            let msg, mst = baguio::try_recv_raw(r.ch, ctx);
            assert(mst == baguio::CH_OK);
            baguio::complete<TypedResult>(ctx, TypedResult { id: cv, doubled: msg });
        },
        CurrentChild c => {
            if !c.armed && c.delay_ms > 0 {
                baguio::timer_after_ms(ctx, c.delay_ms);
                baguio::park<LifeTask>(ctx, LifeTask.CurrentChild {
                    val: c.val, delay_ms: c.delay_ms, ch: c.ch, armed: true,
                });
                return;
            }
            let st = baguio::try_send_raw(c.ch, ctx, c.val + 5);
            assert(st == baguio::CH_OK);
            baguio::complete_raw(ctx, c.val);
        },
    }
}

thread_fn life_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<LifeTask>(rt, worker_id) { ctx, task =>
        handle_life_task(ctx, task);
    };
}

fn test_shutdown_timeout() {
    // Case A: Graceful drain finishes within timeout -> returns true.
    let rt1 = baguio::runtime_new(2);
    let tids1 = baguio::start_workers(rt1, life_worker);
    for i in 4 {
        baguio::spawn_detached<LifeTask>(rt1, LifeTask.DelayedRaw { id: i + 1, delay_ms: 15, armed: false });
    }
    let drained1 = baguio::shutdown_timeout_ms(rt1, 500);
    assert(drained1);
    baguio::join_workers(tids1);
    let m1 = baguio::metrics(rt1);
    assert(m1.tasks_completed == 4 && m1.tasks_in_flight == 0);
    baguio::destroy(rt1);

    // Case B: Long-parked task exceeds timeout -> escalates to shutdown_now and returns false.
    let rt2 = baguio::runtime_new(2);
    let tids2 = baguio::start_workers(rt2, life_worker);
    baguio::spawn_detached<LifeTask>(rt2, LifeTask.DelayedRaw { id: 99, delay_ms: 10000, armed: false });
    let t0 = baguio::now_ns();
    let drained2 = baguio::close_timeout(rt2, tids2, 35 * baguio::NS_PER_MS);
    let elapsed_ms = (baguio::now_ns() - t0) / baguio::NS_PER_MS;
    assert(!drained2);
    assert(elapsed_ms >= 25 && elapsed_ms < 2000);
}

fn test_cancellation_token(rt: baguio::Runtime) {
    let root = baguio::cancel_token_new(rt);
    let child_a = baguio::child_token(root);
    let child_b = baguio::child_token(root);
    let grand_a1 = baguio::child_token(child_a);
    let parked_ch = baguio::channel_new(rt, 4);

    assert(!baguio::is_cancelled(root));
    assert(!baguio::is_cancelled(child_a));
    assert(!baguio::is_cancelled(child_b));
    assert(!baguio::is_cancelled(grand_a1));

    // Async waiter on grand_a1 and child_b; wait until both register wakers and park.
    let h_ga = baguio::spawn<LifeTask>(rt, LifeTask.WaitCancel { tok: grand_a1, parked_ch: parked_ch, armed: false });
    let h_cb = baguio::spawn<LifeTask>(rt, LifeTask.WaitCancel { tok: child_b, parked_ch: parked_ch, armed: false });
    let _, p1 = baguio::recv_blocking_raw(parked_ch);
    let _, p2 = baguio::recv_blocking_raw(parked_ch);
    assert(p1 && p2);

    // Cancel child_a -> cascades to grand_a1, leaves root and child_b untouched.
    baguio::cancel(child_a);
    assert(baguio::is_cancelled(child_a));
    assert(baguio::is_cancelled(grand_a1));
    assert(!baguio::is_cancelled(root));
    assert(!baguio::is_cancelled(child_b));

    let reason_ga, ok_ga = baguio::join_take_raw(h_ga);
    assert(ok_ga && reason_ga == baguio::WAKE_CANCELLED);

    // Child spawned from an ALREADY-cancelled token is immediately cancelled.
    let late_child = baguio::child_token(child_a);
    assert(baguio::is_cancelled(late_child));
    baguio::destroy(late_child);

    // Cancel root -> cascades to child_b and wakes h_cb.
    assert(!baguio::is_finished(h_cb));
    baguio::cancel(root);
    assert(baguio::is_cancelled(root));
    assert(baguio::is_cancelled(child_b));
    let reason_cb, ok_cb = baguio::join_take_raw(h_cb);
    assert(ok_cb && reason_cb == baguio::WAKE_CANCELLED);

    // Destroy in mixed order (parent before child and child before parent).
    baguio::destroy(parked_ch);
    baguio::destroy(root);
    baguio::destroy(grand_a1);
    baguio::destroy(child_a);
    baguio::destroy(child_b);
}

fn test_join_set(rt: baguio::Runtime) {
    // 1. Out-of-order completion on staggered delays.
    let js = baguio::join_set_new(rt);
    assert(baguio::is_empty(js));
    baguio::join_set_spawn<LifeTask>(js, LifeTask.DelayedRaw { id: 1, delay_ms: 60, armed: false });
    baguio::join_set_spawn<LifeTask>(js, LifeTask.DelayedRaw { id: 2, delay_ms: 5,  armed: false });
    baguio::join_set_spawn<LifeTask>(js, LifeTask.DelayedRaw { id: 3, delay_ms: 40, armed: false });
    baguio::join_set_spawn<LifeTask>(js, LifeTask.DelayedRaw { id: 4, delay_ms: 15, armed: false });
    assert(baguio::join_set_len(js) == 4);

    var order: i64[>..] = [];
    var sum: i64 = 0;
    loop {
        let r = baguio::join_next_raw(js);
        if !r.has_task { break; }
        assert(r.status == baguio::JOIN_COMPLETED);
        order.push(r.value);
        sum += r.value;
    }
    assert(order.len == 4 && sum == 10);
    // The 5ms task (id=2) must finish before the 60ms task (id=1).
    assert(order[0] == 2 || order[1] == 2);
    assert(order[3] == 1);
    assert(baguio::is_empty(js));

    // 2. Typed JoinSet + async watch_join_next from a worker task.
    let js_typed = baguio::join_set_new(rt);
    for i in 5 {
        baguio::join_set_spawn<LifeTask>(js_typed, LifeTask.DelayedTyped {
            id: i + 1, delay_ms: (5 - i) * 4, armed: false,
        });
    }
    var typed_sum: i64 = 0;
    loop {
        let tr, st, has = baguio::join_next<TypedResult>(js_typed);
        if !has { break; }
        assert(st == baguio::JOIN_COMPLETED);
        assert(tr.doubled == tr.id * 2);
        typed_sum += tr.doubled;
    }
    assert(typed_sum == 30);
    baguio::destroy(js_typed);

    // 3. Async JoinSetWatcher draining a JoinSet using watch_join_next.
    let js_async = baguio::join_set_new(rt);
    for i in 6 {
        baguio::join_set_spawn<LifeTask>(js_async, LifeTask.DelayedRaw {
            id: i + 1, delay_ms: 10, armed: false,
        });
    }
    let watcher_h = baguio::spawn<LifeTask>(rt, LifeTask.JoinSetWatcher { js: js_async, sum: 0, count: 0 });
    let w_res, w_ok = baguio::join_take_raw(watcher_h);
    assert(w_ok && w_res == 21 * 100 + 6);
    baguio::destroy(js_async);

    // 4. abort_all cancels all pending tasks cleanly.
    for i in 8 {
        baguio::join_set_spawn<LifeTask>(js, LifeTask.DelayedRaw { id: 100 + i, delay_ms: 10000, armed: false });
    }
    assert(baguio::join_set_len(js) == 8);
    baguio::abort_all(js);
    var cancelled_cnt: i64 = 0;
    loop {
        let r = baguio::join_next_raw(js);
        if !r.has_task { break; }
        assert(r.status == baguio::JOIN_CANCELLED);
        cancelled_cnt += 1;
    }
    assert(cancelled_cnt == 8 && baguio::is_empty(js));
    baguio::destroy(js);
}

fn test_task_tracker(rt: baguio::Runtime) {
    let tr = baguio::task_tracker_new(rt);
    assert(!baguio::is_closed(tr) && baguio::is_empty(tr));

    var hs: baguio::JoinHandle[>..] = [];
    for i in 6 {
        let h = baguio::spawn<LifeTask>(rt, LifeTask.DelayedRaw { id: i + 1, delay_ms: 15, armed: false });
        assert(baguio::track(tr, h));
        hs.push(h);
    }
    // Also test manual enter/exit token.
    baguio::tracker_enter(tr);

    // Async waiter registered BEFORE close.
    let waiter_h = baguio::spawn<LifeTask>(rt, LifeTask.TrackerWaiter { tr: tr, armed: false });

    assert(baguio::close(tr));
    assert(!baguio::close(tr));
    assert(baguio::is_closed(tr));
    assert(baguio::reopen(tr));
    assert(!baguio::is_closed(tr));
    assert(baguio::close(tr));

    // Wait for spawned tasks to finish; tracker still has count == 1 from manual enter.
    for h in hs {
        let _, ok = baguio::join_take_raw(h);
        assert(ok);
    }
    assert(baguio::tracker_len(tr) == 1);
    assert(!baguio::is_finished(waiter_h));

    // Releasing the manual token completes the tracker and wakes both async & blocking waiters!
    baguio::tracker_exit(tr);
    baguio::wait_blocking(tr);
    assert(baguio::is_empty(tr));

    let wv, wok = baguio::join_take_raw(waiter_h);
    assert(wok && wv == 777);
    baguio::destroy(tr);
}

fn test_current_thread_runtime() {
    // 1. Typed block_on with nested child spawn, timer sleep, and channel!
    let rt = baguio::runtime_current_thread();
    assert(baguio::num_workers(rt) == 1);
    let ch = baguio::channel_new(rt, 4);

    let res, ok = baguio::block_on<LifeTask, TypedResult>(rt, LifeTask.CurrentRoot {
        depth: 7, ch: ch, phase: 0, child: baguio::JoinHandle { .. },
    }) { ctx, task =>
        handle_life_task(ctx, task);
    };
    assert(ok && res.id == 70 && res.doubled == 75);

    // 2. Raw block_on_raw (single-threaded zero-steal).
    let raw_v, raw_ok = baguio::block_on_raw(rt, 1, 21, 2) { ctx =>
        baguio::complete_raw(ctx, ctx.arg0 * ctx.arg1);
    };
    assert(raw_ok && raw_v == 42);

    // 3. run_until_idle draining multiple pre-spawned tasks on current thread.
    let h1 = baguio::spawn<LifeTask>(rt, LifeTask.DelayedRaw { id: 11, delay_ms: 5, armed: false });
    let h2 = baguio::spawn<LifeTask>(rt, LifeTask.DelayedRaw { id: 22, delay_ms: 10, armed: false });
    baguio::run_until_idle<LifeTask>(rt) { ctx, task =>
        handle_life_task(ctx, task);
    };
    let v1, ok1 = baguio::join_take_raw(h1);
    let v2, ok2 = baguio::join_take_raw(h2);
    assert(ok1 && ok2 && v1 == 11 && v2 == 22);

    let m = baguio::metrics(rt);
    assert(m.steal_attempts == 0);
    assert(m.tasks_in_flight == 0);

    baguio::destroy(ch);
    baguio::destroy(rt);
}

fn main() {
    test_shutdown_timeout();

    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, life_worker);

    test_cancellation_token(rt);
    test_join_set(rt);
    test_task_tracker(rt);

    baguio::wait_idle(rt);
    baguio::close(rt, tids);

    test_current_thread_runtime();

    print("PASS test_lifecycle: shutdown_timeout=ok cancel_tree=ok join_set=ok tracker=ok current_thread=ok");
}
