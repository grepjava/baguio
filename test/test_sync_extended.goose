// Test: Phase 4 extended sync primitives on both Runtime and CoroRuntime:
//   1. Async Mutex (multi-threaded contention + ownership handoff + FIFO fairness + CoroRuntime)
//   2. Async RwLock (concurrent readers + exclusive writers + writer non-starvation + CoroRuntime)
//   3. Watch channel (monotonic versions + fan-out + coalescing + typed + close + CoroRuntime)
//   4. Broadcast channel (fan-out + exact CH_LAGGED count & resync + typed + CoroRuntime)
//   5. Unbounded Mpsc channel (5,000-item multi-chunk burst + typed + async & CoroRuntime)
import std;
import baguio from "..";

struct ConfigMsg {
    epoch: i64,
    limit: i64,
}

struct EventMsg {
    id: i64,
    weight: i64,
}

// ============================================================================
// Runtime Task Enum & Handler
// ============================================================================

enum ExtSyncTask {
    MutexContend {
        mu: baguio::Mutex,
        counter: baguio::Watch,
        iters: i64,
        done: i64,
        phase: i64, // 0=acquire, 1=acquired(yield once while holding), 2=finish_cs
        saved: i64,
    },
    MutexFifo {
        mu: baguio::Mutex,
        out: baguio::Channel,
        id: i64,
        parked: bool,
    },
    RwConcurrentReader {
        rw: baguio::RwLock,
        entered: baguio::Channel,
        gate: baguio::CancellationToken,
        phase: i64, // 0=lock_read, 1=wait_gate, 2=unlock
    },
    RwFairStep {
        rw: baguio::RwLock,
        is_writer: bool,
        id: i64,
        order_ch: baguio::Channel,
        parked: bool,
    },
    RwContendReader {
        rw: baguio::RwLock,
        counter: baguio::Watch,
        iters: i64,
        done: i64,
        phase: i64,
    },
    RwContendWriter {
        rw: baguio::RwLock,
        counter: baguio::Watch,
        iters: i64,
        done: i64,
        phase: i64,
        saved: i64,
    },
    WatchSub {
        rx: baguio::WatchReceiver,
        target: i64,
        sum: i64,
    },
    BroadcastSub {
        rx: baguio::BroadcastReceiver,
        expected: i64,
        got: i64,
        sum: i64,
    },
    UnboundedConsumer {
        ch: baguio::UnboundedChannel,
        sum: i64,
        got: i64,
    },
}

fn handle_ext_sync(ctx: baguio::WorkerContext, task: ExtSyncTask) {
    match task {
        MutexContend t => {
            var cur = t;
            loop {
                if cur.done >= cur.iters {
                    baguio::complete_raw(ctx, cur.done);
                    return;
                }
                if cur.phase == 0 {
                    if baguio::watch_lock(cur.mu, ctx) {
                        cur.phase = 1;
                        baguio::park<ExtSyncTask>(ctx, ExtSyncTask.MutexContend {
                            mu: cur.mu, counter: cur.counter, iters: cur.iters,
                            done: cur.done, phase: cur.phase, saved: 0,
                        });
                        return;
                    }
                    cur.phase = 1;
                }
                if cur.phase == 1 {
                    let v = baguio::borrow_raw(cur.counter);
                    cur.saved = v;
                    cur.phase = 2;
                    // Yield across threads while holding the mutex to expose any race!
                    baguio::yield_task<ExtSyncTask>(ctx, ExtSyncTask.MutexContend {
                        mu: cur.mu, counter: cur.counter, iters: cur.iters,
                        done: cur.done, phase: cur.phase, saved: cur.saved,
                    });
                    return;
                }
                // phase == 2: verify no other task modified counter while we held the lock
                let check = baguio::borrow_raw(cur.counter);
                assert(check == cur.saved);
                baguio::send_raw(cur.counter, ctx, cur.saved + 1);
                baguio::unlock(cur.mu, ctx);
                cur.done++;
                cur.phase = 0;
            }
        },
        MutexFifo t => {
            if !t.parked {
                if baguio::watch_lock(t.mu, ctx) {
                    baguio::park<ExtSyncTask>(ctx, ExtSyncTask.MutexFifo {
                        mu: t.mu, out: t.out, id: t.id, parked: true,
                    });
                    return;
                }
            }
            baguio::send_blocking_raw(t.out, t.id);
            baguio::unlock(t.mu, ctx);
            baguio::complete_raw(ctx, t.id);
        },
        RwConcurrentReader t => {
            if t.phase == 0 {
                if baguio::watch_read(t.rw, ctx) {
                    baguio::park<ExtSyncTask>(ctx, ExtSyncTask.RwConcurrentReader {
                        rw: t.rw, entered: t.entered, gate: t.gate, phase: 1,
                    });
                    return;
                }
            }
            if t.phase <= 1 {
                baguio::send_blocking_raw(t.entered, 1);
                if !baguio::is_cancelled(t.gate) && baguio::watch_cancel(t.gate, ctx) {
                    baguio::park<ExtSyncTask>(ctx, ExtSyncTask.RwConcurrentReader {
                        rw: t.rw, entered: t.entered, gate: t.gate, phase: 2,
                    });
                    return;
                }
            }
            baguio::read_unlock(t.rw, ctx);
            baguio::complete_raw(ctx, 1);
        },
        RwFairStep t => {
            if !t.parked {
                let parked = if t.is_writer {
                    baguio::watch_write(t.rw, ctx)
                } else {
                    baguio::watch_read(t.rw, ctx)
                };
                if parked {
                    baguio::park<ExtSyncTask>(ctx, ExtSyncTask.RwFairStep {
                        rw: t.rw, is_writer: t.is_writer, id: t.id,
                        order_ch: t.order_ch, parked: true,
                    });
                    return;
                }
            }
            baguio::send_blocking_raw(t.order_ch, t.id);
            if t.is_writer {
                baguio::write_unlock(t.rw, ctx);
            } else {
                baguio::read_unlock(t.rw, ctx);
            }
            baguio::complete_raw(ctx, t.id);
        },
        RwContendReader t => {
            var cur = t;
            loop {
                if cur.done >= cur.iters {
                    baguio::complete_raw(ctx, cur.done);
                    return;
                }
                if cur.phase == 0 {
                    if baguio::watch_read(cur.rw, ctx) {
                        baguio::park<ExtSyncTask>(ctx, ExtSyncTask.RwContendReader {
                            rw: cur.rw, counter: cur.counter, iters: cur.iters,
                            done: cur.done, phase: 1,
                        });
                        return;
                    }
                    cur.phase = 1;
                }
                if cur.phase == 1 {
                    let v = baguio::borrow_raw(cur.counter);
                    assert(v >= 0);
                    baguio::read_unlock(cur.rw, ctx);
                    cur.done++;
                    cur.phase = 0;
                    if (cur.done % 4) == 0 {
                        baguio::yield_task<ExtSyncTask>(ctx, ExtSyncTask.RwContendReader {
                            rw: cur.rw, counter: cur.counter, iters: cur.iters,
                            done: cur.done, phase: 0,
                        });
                        return;
                    }
                }
            }
        },
        RwContendWriter t => {
            var cur = t;
            loop {
                if cur.done >= cur.iters {
                    baguio::complete_raw(ctx, cur.done);
                    return;
                }
                if cur.phase == 0 {
                    if baguio::watch_write(cur.rw, ctx) {
                        baguio::park<ExtSyncTask>(ctx, ExtSyncTask.RwContendWriter {
                            rw: cur.rw, counter: cur.counter, iters: cur.iters,
                            done: cur.done, phase: 1, saved: 0,
                        });
                        return;
                    }
                    cur.phase = 1;
                }
                if cur.phase == 1 {
                    let v = baguio::borrow_raw(cur.counter);
                    cur.saved = v;
                    cur.phase = 2;
                    baguio::yield_task<ExtSyncTask>(ctx, ExtSyncTask.RwContendWriter {
                        rw: cur.rw, counter: cur.counter, iters: cur.iters,
                        done: cur.done, phase: 2, saved: cur.saved,
                    });
                    return;
                }
                let check = baguio::borrow_raw(cur.counter);
                assert(check == cur.saved);
                baguio::send_raw(cur.counter, ctx, cur.saved + 1);
                baguio::write_unlock(cur.rw, ctx);
                cur.done++;
                cur.phase = 0;
            }
        },
        WatchSub t => {
            var rx = t.rx;
            var sum = t.sum;
            loop {
                if baguio::has_changed(rx) {
                    let v = baguio::borrow_raw(rx);
                    sum += v;
                    if v >= t.target {
                        baguio::complete_raw(ctx, sum);
                        return;
                    }
                }
                if baguio::watch_changed(rx, ctx) {
                    baguio::park<ExtSyncTask>(ctx, ExtSyncTask.WatchSub {
                        rx: rx, target: t.target, sum: sum,
                    });
                    return;
                }
                // If closed and no change left, finish.
                if !baguio::has_changed(rx) {
                    baguio::complete_raw(ctx, sum);
                    return;
                }
            }
        },
        BroadcastSub t => {
            var rx = t.rx;
            var got = t.got;
            var sum = t.sum;
            loop {
                if got >= t.expected {
                    baguio::complete_raw(ctx, sum);
                    return;
                }
                let v, st = baguio::try_recv_raw(rx);
                if st == baguio::CH_OK {
                    sum += v;
                    got++;
                } else if st == baguio::CH_EMPTY {
                    if baguio::watch_recv(rx, ctx) {
                        baguio::park<ExtSyncTask>(ctx, ExtSyncTask.BroadcastSub {
                            rx: rx, expected: t.expected, got: got, sum: sum,
                        });
                        return;
                    }
                } else {
                    baguio::complete_raw(ctx, sum);
                    return;
                }
            }
        },
        UnboundedConsumer t => {
            var sum = t.sum;
            var got = t.got;
            loop {
                let v, st = baguio::try_recv_raw(t.ch);
                if st == baguio::CH_OK {
                    sum += v;
                    got++;
                } else if st == baguio::CH_EMPTY {
                    if baguio::watch_recv(t.ch, ctx) {
                        baguio::park<ExtSyncTask>(ctx, ExtSyncTask.UnboundedConsumer {
                            ch: t.ch, sum: sum, got: got,
                        });
                        return;
                    }
                } else {
                    baguio::complete_raw(ctx, sum);
                    return;
                }
            }
        },
    }
}

thread_fn ext_sync_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_worker<ExtSyncTask>(rt, wid) { ctx, task =>
        handle_ext_sync(ctx, task);
    };
}

// ============================================================================
// CoroRuntime Coroutines for Phase 4 Sync Primitives
// ============================================================================

coro fn coro_mutex_task(mu: baguio::Mutex, counter: baguio::Watch, iters: i64) -> i64
    yield baguio::Wait resume baguio::Event
{
    var i: i64 = 0;
    while i < iters {
        if !baguio::try_lock(mu) {
            let ev = yield baguio::wait_mutex(mu);
            assert(ev == baguio::Event.Ready);
        }
        let v = baguio::borrow_raw(counter);
        yield baguio::wait_yield();
        assert(baguio::borrow_raw(counter) == v);
        baguio::send_raw(counter, v + 1);
        baguio::unlock(mu);
        i++;
    }
    return iters;
}

coro fn coro_rw_reader(rw: baguio::RwLock, entered: baguio::Channel, gate: baguio::CancellationToken) -> i64
    yield baguio::Wait resume baguio::Event
{
    if !baguio::try_read(rw) {
        let ev = yield baguio::wait_rw_read(rw);
        assert(ev == baguio::Event.Ready);
    }
    baguio::send_blocking_raw(entered, 1);
    if !baguio::is_cancelled(gate) {
        let _ = yield baguio::wait_cancel(gate);
    }
    baguio::read_unlock(rw);
    return 1;
}

coro fn coro_rw_writer(rw: baguio::RwLock, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    if !baguio::try_write(rw) {
        let ev = yield baguio::wait_rw_write(rw);
        assert(ev == baguio::Event.Ready);
    }
    baguio::send_blocking_raw(out, 777);
    baguio::write_unlock(rw);
    return 1;
}

coro fn coro_watch_sub(rx_in: baguio::WatchReceiver, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var rx = rx_in;
    loop {
        if baguio::has_changed(rx) {
            let v = baguio::borrow_raw(rx);
            baguio::send_blocking_raw(out, v);
            if v == 999 { return v; }
        }
        let ev = yield baguio::wait_watch(rx);
        if ev == baguio::Event.Closed {
            return -1;
        }
    }
}

coro fn coro_broadcast_sub(rx_in: baguio::BroadcastReceiver, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var rx = rx_in;
    var sum: i64 = 0;
    loop {
        let v, st = baguio::try_recv_raw(rx);
        if st == baguio::CH_OK {
            sum += v;
        } else if st == baguio::CH_EMPTY {
            let ev = yield baguio::wait_broadcast(rx);
            if ev == baguio::Event.Closed {
                // Drain any remaining items before exiting
                loop {
                    let v2, st2 = baguio::try_recv_raw(rx);
                    if st2 == baguio::CH_OK { sum += v2; } else { break; }
                }
                baguio::send_blocking_raw(out, sum);
                return sum;
            }
        } else if st == baguio::CH_LAGGED {
            continue;
        } else {
            baguio::send_blocking_raw(out, sum);
            return sum;
        }
    }
}

coro fn coro_unbounded_sub(ch: baguio::UnboundedChannel, out: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var sum: i64 = 0;
    loop {
        let v, st = baguio::try_recv_raw(ch);
        if st == baguio::CH_OK {
            sum += v;
        } else if st == baguio::CH_EMPTY {
            let ev = yield baguio::wait_unbounded_recv(ch);
            if ev == baguio::Event.Closed {
                loop {
                    let v2, st2 = baguio::try_recv_raw(ch);
                    if st2 == baguio::CH_OK { sum += v2; } else { break; }
                }
                baguio::send_blocking_raw(out, sum);
                return sum;
            }
        } else {
            baguio::send_blocking_raw(out, sum);
            return sum;
        }
    }
}

enum ExtCoro {
    Mu { f: coro_mutex_task },
    RwR { f: coro_rw_reader },
    RwW { f: coro_rw_writer },
    Wa { f: coro_watch_sub },
    Bc { f: coro_broadcast_sub },
    Ub { f: coro_unbounded_sub },
}

fn step_ext_coro(frame: ExtCoro&, ev: baguio::Event) -> baguio::PollStep {
    match frame {
        Mu m  => { var f = m.f; let st = baguio::poll_coro(f, ev); frame = ExtCoro.Mu { f: f }; return st; },
        RwR r => { var f = r.f; let st = baguio::poll_coro(f, ev); frame = ExtCoro.RwR { f: f }; return st; },
        RwW w => { var f = w.f; let st = baguio::poll_coro(f, ev); frame = ExtCoro.RwW { f: f }; return st; },
        Wa a  => { var f = a.f; let st = baguio::poll_coro(f, ev); frame = ExtCoro.Wa { f: f }; return st; },
        Bc b  => { var f = b.f; let st = baguio::poll_coro(f, ev); frame = ExtCoro.Bc { f: f }; return st; },
        Ub u  => { var f = u.f; let st = baguio::poll_coro(f, ev); frame = ExtCoro.Ub { f: f }; return st; },
    }
}

thread_fn ext_coro_worker(rt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<ExtCoro>(rt, wid, step_ext_coro);
}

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

fn main() {
    let rt = baguio::runtime_new(4);
    let workers = baguio::start_workers(rt, ext_sync_worker);

    // ------------------------------------------------------------------------
    // Part 1: Async Mutex (multi-threaded contention + FIFO fairness)
    // ------------------------------------------------------------------------
    let mu = baguio::mutex_new(rt);
    let mu_counter = baguio::watch_new_raw(rt, 0);
    var mu_hs: baguio::JoinHandle[>..] = [];
    for _ in 64 {
        mu_hs.push(baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.MutexContend {
            mu: mu, counter: mu_counter, iters: 50, done: 0, phase: 0, saved: 0,
        }));
    }
    for h in mu_hs {
        let d, ok = baguio::join_take_raw(h);
        assert(ok && d == 50);
    }
    let mu_final = baguio::borrow_raw(mu_counter);
    assert(mu_final == 3200);
    baguio::destroy(mu_counter);
    baguio::destroy(mu);

    // 1b: Strict FIFO fairness on a 1-worker runtime (deterministic enqueue order)
    let rt1 = baguio::runtime_new(1);
    let w1 = baguio::start_workers(rt1, ext_sync_worker);
    let mu_fifo = baguio::mutex_new(rt1);
    let fifo_out = baguio::channel_new(rt1, 16);
    assert(baguio::try_lock(mu_fifo));
    var fifo_hs: baguio::JoinHandle[>..] = [];
    for i in 5 {
        fifo_hs.push(baguio::spawn<ExtSyncTask>(rt1, ExtSyncTask.MutexFifo {
            mu: mu_fifo, out: fifo_out, id: i + 1, parked: false,
        }));
        // Give the single worker time to poll & enqueue each waiter in order
        sleep_host_ms(5);
    }
    baguio::unlock(mu_fifo);
    for h in fifo_hs {
        let _, ok = baguio::join_take_raw(h);
        assert(ok);
    }
    for i in 5 {
        let v, ok = baguio::recv_blocking_raw(fifo_out);
        assert(ok && v == i + 1);
    }
    baguio::destroy(fifo_out);
    baguio::destroy(mu_fifo);
    baguio::close(rt1, w1);

    // ------------------------------------------------------------------------
    // Part 2: Async RwLock (concurrent readers + writer non-starvation + stress)
    // ------------------------------------------------------------------------
    let rw = baguio::rwlock_new(rt);
    let rw_entered = baguio::channel_new(rt, 16);
    let rw_gate = baguio::cancel_token_new(rt);
    var r_hs: baguio::JoinHandle[>..] = [];
    for _ in 4 {
        r_hs.push(baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.RwConcurrentReader {
            rw: rw, entered: rw_entered, gate: rw_gate, phase: 0,
        }));
    }
    // All 4 readers MUST enter concurrently before we release the gate!
    for _ in 4 {
        let v, ok = baguio::recv_blocking_raw(rw_entered);
        assert(ok && v == 1);
    }
    assert(!baguio::try_write(rw));
    baguio::cancel(rw_gate);
    for h in r_hs {
        let _, ok = baguio::join_take_raw(h);
        assert(ok);
    }
    baguio::destroy(rw_gate);
    baguio::destroy(rw_entered);

    // 2b: Writer non-starvation (fair FIFO: Reader1 holds -> Writer queues -> Reader2 queues behind Writer)
    let rw_order = baguio::channel_new(rt, 8);
    assert(baguio::try_read(rw));
    let h_writer = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.RwFairStep {
        rw: rw, is_writer: true, id: 100, order_ch: rw_order, parked: false,
    });
    sleep_host_ms(10);
    // Try_read must fail while a writer is queued!
    assert(!baguio::try_read(rw));
    let h_reader2 = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.RwFairStep {
        rw: rw, is_writer: false, id: 200, order_ch: rw_order, parked: false,
    });
    sleep_host_ms(10);
    // Release initial reader: Writer (100) MUST acquire before Reader2 (200)!
    baguio::read_unlock(rw);
    let _, ok_w = baguio::join_take_raw(h_writer);
    let _, ok_r2 = baguio::join_take_raw(h_reader2);
    assert(ok_w && ok_r2);
    let first_id, ok_f1 = baguio::recv_blocking_raw(rw_order);
    let second_id, ok_f2 = baguio::recv_blocking_raw(rw_order);
    assert(ok_f1 && ok_f2 && first_id == 100 && second_id == 200);
    baguio::destroy(rw_order);

    // 2c: Contended 16 readers + 8 writers x 25 iterations
    let rw_counter = baguio::watch_new_raw(rt, 0);
    var rw_hs: baguio::JoinHandle[>..] = [];
    for _ in 16 {
        rw_hs.push(baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.RwContendReader {
            rw: rw, counter: rw_counter, iters: 25, done: 0, phase: 0,
        }));
    }
    for _ in 8 {
        rw_hs.push(baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.RwContendWriter {
            rw: rw, counter: rw_counter, iters: 25, done: 0, phase: 0, saved: 0,
        }));
    }
    for h in rw_hs {
        let d, ok = baguio::join_take_raw(h);
        assert(ok && d == 25);
    }
    let rw_writes = baguio::borrow_raw(rw_counter);
    assert(rw_writes == 200);
    baguio::destroy(rw_counter);
    baguio::destroy(rw);

    // ------------------------------------------------------------------------
    // Part 3: Watch Channel (raw + typed + coalescing + close)
    // ------------------------------------------------------------------------
    let wa = baguio::watch_new_raw(rt, 10);
    var wrx_slow = baguio::subscribe(wa);
    let wrx_task1 = baguio::subscribe(wa);
    let wrx_task2 = baguio::subscribe(wa);
    assert(baguio::borrow_raw(wa) == 10);
    assert(!baguio::has_changed(wrx_slow));

    let hw1 = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.WatchSub { rx: wrx_task1, target: 40, sum: 0 });
    let hw2 = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.WatchSub { rx: wrx_task2, target: 40, sum: 0 });
    sleep_host_ms(10);
    assert(baguio::send_raw(wa, 20));
    sleep_host_ms(10);
    assert(baguio::send_raw(wa, 30));
    sleep_host_ms(10);
    assert(baguio::send_raw(wa, 40));

    let ws1, ok_ws1 = baguio::join_take_raw(hw1);
    let ws2, ok_ws2 = baguio::join_take_raw(hw2);
    assert(ok_ws1 && ok_ws2 && ws1 >= 40 && ws2 >= 40);

    // Slow receiver saw version bump and coalesces directly to latest value (40)
    assert(baguio::has_changed(wrx_slow));
    assert(baguio::borrow_raw(wrx_slow) == 40);
    assert(!baguio::has_changed(wrx_slow));
    assert(baguio::watch_version(wa) == 4);
    baguio::close(wa);
    assert(baguio::is_closed(wa));
    assert(!baguio::changed_blocking(wrx_slow));
    baguio::destroy(wa);

    // Typed Watch
    let wa_t = baguio::watch_new<ConfigMsg>(rt, ConfigMsg { epoch: 1, limit: 100 });
    var wrx_t = baguio::subscribe(wa_t);
    let cfg0, ok_c0 = baguio::borrow<ConfigMsg>(wrx_t);
    assert(ok_c0 && cfg0.epoch == 1 && cfg0.limit == 100);
    assert(baguio::send<ConfigMsg>(wa_t, ConfigMsg { epoch: 2, limit: 500 }));
    assert(baguio::changed_blocking(wrx_t));
    let cfg1, ok_c1 = baguio::borrow<ConfigMsg>(wrx_t);
    assert(ok_c1 && cfg1.epoch == 2 && cfg1.limit == 500);
    baguio::destroy(wa_t);

    // ------------------------------------------------------------------------
    // Part 4: Broadcast Channel (fan-out + exact lag count & recovery + typed)
    // ------------------------------------------------------------------------
    let bc = baguio::broadcast_new(rt, 16);
    let bsub1 = baguio::subscribe(bc);
    let bsub2 = baguio::subscribe(bc);
    let bsub3 = baguio::subscribe(bc);
    let hb1 = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.BroadcastSub { rx: bsub1, expected: 10, got: 0, sum: 0 });
    let hb2 = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.BroadcastSub { rx: bsub2, expected: 10, got: 0, sum: 0 });
    let hb3 = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.BroadcastSub { rx: bsub3, expected: 10, got: 0, sum: 0 });
    sleep_host_ms(5);
    for i in 10 {
        let st = baguio::send_raw(bc, i + 1);
        assert(st == baguio::CH_OK);
    }
    let bs1, ok_bs1 = baguio::join_take_raw(hb1);
    let bs2, ok_bs2 = baguio::join_take_raw(hb2);
    let bs3, ok_bs3 = baguio::join_take_raw(hb3);
    assert(ok_bs1 && ok_bs2 && ok_bs3);
    assert(bs1 == 55 && bs2 == 55 && bs3 == 55);
    baguio::destroy(bc);

    // Lag recovery test on capacity 4
    let bc_lag = baguio::broadcast_new(rt, 4);
    var slow_rx = baguio::subscribe(bc_lag);
    for i in 10 {
        assert(baguio::send_raw(bc_lag, i + 1) == baguio::CH_OK);
    }
    let skipped, st_lag = baguio::try_recv_raw(slow_rx);
    assert(st_lag == baguio::CH_LAGGED && skipped == 6);
    var tail_sum: i64 = 0;
    for i in 4 {
        let v, st = baguio::try_recv_raw(slow_rx);
        assert(st == baguio::CH_OK && v == 7 + i);
        tail_sum += v;
    }
    assert(tail_sum == 34); // 7+8+9+10
    let _, st_empty = baguio::try_recv_raw(slow_rx);
    assert(st_empty == baguio::CH_EMPTY);
    baguio::destroy(bc_lag);

    // Typed Broadcast + lag
    let bc_t = baguio::broadcast_new(rt, 2);
    var rx_t = baguio::subscribe(bc_t);
    assert(baguio::send<EventMsg>(bc_t, EventMsg { id: 1, weight: 10 }) == baguio::CH_OK);
    assert(baguio::send<EventMsg>(bc_t, EventMsg { id: 2, weight: 20 }) == baguio::CH_OK);
    assert(baguio::send<EventMsg>(bc_t, EventMsg { id: 3, weight: 30 }) == baguio::CH_OK);
    let _, st_tl, lag_t = baguio::try_recv<EventMsg>(rx_t);
    assert(st_tl == baguio::CH_LAGGED && lag_t == 1);
    let ev2, st_t2, _ = baguio::try_recv<EventMsg>(rx_t);
    let ev3, st_t3, _ = baguio::try_recv<EventMsg>(rx_t);
    assert(st_t2 == baguio::CH_OK && ev2.id == 2 && ev2.weight == 20);
    assert(st_t3 == baguio::CH_OK && ev3.id == 3 && ev3.weight == 30);
    baguio::destroy(bc_t);

    // ------------------------------------------------------------------------
    // Part 5: Unbounded Mpsc Channel (5,000-item multi-chunk burst + typed)
    // ------------------------------------------------------------------------
    let ub = baguio::unbounded_channel_new(rt);
    for i in 5000 {
        let st = baguio::send_raw(ub, i + 1);
        assert(st == baguio::CH_OK);
    }
    assert(baguio::chan_len(ub) == 5000);
    let hub = baguio::spawn<ExtSyncTask>(rt, ExtSyncTask.UnboundedConsumer { ch: ub, sum: 0, got: 0 });
    baguio::close(ub);
    let ub_sum, ok_ub = baguio::join_take_raw(hub);
    assert(ok_ub && ub_sum == 12502500);
    assert(baguio::chan_len(ub) == 0);
    baguio::destroy(ub);

    // Typed Unbounded Mpsc
    let ub_t = baguio::unbounded_channel_new(rt);
    for i in 100 {
        assert(baguio::send<EventMsg>(ub_t, EventMsg { id: i, weight: i * 5 }) == baguio::CH_OK);
    }
    var ub_t_sum: i64 = 0;
    for i in 100 {
        let m, ok_m = baguio::recv_blocking<EventMsg>(ub_t);
        assert(ok_m && m.id == i && m.weight == i * 5);
        ub_t_sum += m.weight;
    }
    assert(ub_t_sum == 24750);
    baguio::destroy(ub_t);

    baguio::close(rt, workers);

    // ------------------------------------------------------------------------
    // Part 6: CoroRuntime integration for all 5 Phase 4 sync primitives
    // ------------------------------------------------------------------------
    let crt = baguio::coro_runtime_new(2);
    let cw = baguio::coro_start_workers(crt, ext_coro_worker);

    // 6a: Coro Mutex contention (16 coros x 20 iters = 320)
    let c_mu = baguio::mutex_new();
    let c_cnt = baguio::watch_new_raw(0);
    for _ in 16 {
        baguio::coro_spawn<ExtCoro>(crt, ExtCoro.Mu { f: coro_mutex_task { mu: c_mu, counter: c_cnt, iters: 20 } });
    }
    baguio::coro_wait_idle(crt);
    assert(baguio::borrow_raw(c_cnt) == 320);
    baguio::destroy(c_cnt);
    baguio::destroy(c_mu);

    // 6b: Coro RwLock (2 concurrent readers + 1 writer)
    let c_rw = baguio::rwlock_new();
    let c_rw_in = baguio::channel_new(8);
    let c_rw_gate = baguio::cancel_token_new();
    let c_rw_out = baguio::channel_new(8);
    baguio::coro_spawn<ExtCoro>(crt, ExtCoro.RwR { f: coro_rw_reader { rw: c_rw, entered: c_rw_in, gate: c_rw_gate } });
    baguio::coro_spawn<ExtCoro>(crt, ExtCoro.RwR { f: coro_rw_reader { rw: c_rw, entered: c_rw_in, gate: c_rw_gate } });
    for _ in 2 {
        let v, ok = baguio::recv_blocking_raw(c_rw_in);
        assert(ok && v == 1);
    }
    baguio::coro_spawn<ExtCoro>(crt, ExtCoro.RwW { f: coro_rw_writer { rw: c_rw, out: c_rw_out } });
    sleep_host_ms(10);
    baguio::cancel(c_rw_gate);
    let wv, ok_wv = baguio::recv_blocking_raw(c_rw_out);
    assert(ok_wv && wv == 777);
    baguio::coro_wait_idle(crt);
    baguio::destroy(c_rw_out);
    baguio::destroy(c_rw_gate);
    baguio::destroy(c_rw_in);
    baguio::destroy(c_rw);

    // 6c: Coro Watch, Broadcast, UnboundedChannel
    let c_wa = baguio::watch_new_raw(0);
    let c_wa_out = baguio::channel_new(8);
    baguio::coro_spawn<ExtCoro>(crt, ExtCoro.Wa { f: coro_watch_sub { rx_in: baguio::subscribe(c_wa), out: c_wa_out } });

    let c_bc = baguio::broadcast_new(8);
    let c_bc_out = baguio::channel_new(8);
    baguio::coro_spawn<ExtCoro>(crt, ExtCoro.Bc { f: coro_broadcast_sub { rx_in: baguio::subscribe(c_bc), out: c_bc_out } });

    let c_ub = baguio::unbounded_channel_new();
    let c_ub_out = baguio::channel_new(8);
    baguio::coro_spawn<ExtCoro>(crt, ExtCoro.Ub { f: coro_unbounded_sub { ch: c_ub, out: c_ub_out } });

    sleep_host_ms(15);
    baguio::send_raw(c_wa, 999);
    for i in 5 { baguio::send_raw(c_bc, (i + 1) * 10); }
    baguio::close(c_bc);
    for i in 100 { baguio::send_raw(c_ub, i + 1); }
    baguio::close(c_ub);

    let cw_v, ok_cw = baguio::recv_blocking_raw(c_wa_out);
    let cb_v, ok_cb = baguio::recv_blocking_raw(c_bc_out);
    let cu_v, ok_cu = baguio::recv_blocking_raw(c_ub_out);
    assert(ok_cw && cw_v == 999);
    assert(ok_cb && cb_v == 150);
    assert(ok_cu && cu_v == 5050);

    baguio::coro_wait_idle(crt);
    baguio::coro_close(crt, cw);

    baguio::destroy(c_wa_out);
    baguio::destroy(c_wa);
    baguio::destroy(c_bc_out);
    baguio::destroy(c_bc);
    baguio::destroy(c_ub_out);
    baguio::destroy(c_ub);

    print("PASS test_sync_extended: mutex=", mu_final, " rw_writes=", rw_writes,
          " watch_ver=4 bc_lag=", skipped, " unbounded_sum=", ub_sum, " coro=ok");
}
