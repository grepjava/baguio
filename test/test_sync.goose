// Test: Task-aware synchronization primitives (Oneshot, bounded Channel with
// backpressure, Notify, Semaphore, and Barrier).
import std;
import baguio from "..";

struct Msg {
    seq: i64,
    payload: i64,
}

enum SyncTask {
    OneshotSender { os: baguio::Oneshot, val: i64 },
    OneshotReceiver { os: baguio::Oneshot },
    ChanProducer { ch: baguio::Channel, start: i64, count: i64, sent: i64 },
    ChanConsumer { ch: baguio::Channel, sum: i64, got: i64 },
    NotifyWaiter { n: baguio::Notify, out: baguio::Channel, id: i64, parked: bool },
    SemTask { sem: baguio::Semaphore, out: baguio::Channel, id: i64, acquired: bool },
    BarrierTask { bar: baguio::Barrier, out: baguio::Channel, waited: bool },
}

fn handle_sync_task(ctx: baguio::WorkerContext, task: SyncTask) {
    match task {
        OneshotSender s => {
            let ok = baguio::send(s.os, ctx, Msg { seq: 1, payload: s.val });
            assert(ok);
            baguio::complete_raw(ctx, 1);
        },
        OneshotReceiver r => {
            let msg, st = baguio::try_recv<Msg>(r.os);
            if st == baguio::CH_OK {
                baguio::complete_raw(ctx, msg.payload);
            } else if st == baguio::CH_EMPTY {
                if baguio::watch(r.os, ctx) {
                    baguio::park<SyncTask>(ctx, task);
                } else {
                    baguio::yield_task<SyncTask>(ctx, task);
                }
            } else {
                baguio::complete_raw(ctx, -1);
            }
        },
        ChanProducer p => {
            var cur = p;
            while cur.sent < cur.count {
                let st = baguio::try_send(cur.ch, ctx, Msg {
                    seq: cur.start + cur.sent,
                    payload: (cur.start + cur.sent) * 3,
                });
                if st == baguio::CH_OK {
                    cur.sent += 1;
                } else if st == baguio::CH_FULL {
                    if baguio::watch_send(cur.ch, ctx) {
                        baguio::park<SyncTask>(ctx, SyncTask.ChanProducer {
                            ch: cur.ch, start: cur.start, count: cur.count, sent: cur.sent,
                        });
                        return;
                    }
                } else {
                    break;
                }
            }
            baguio::complete_raw(ctx, cur.sent);
        },
        ChanConsumer c => {
            var cur = c;
            loop {
                let msg, st = baguio::try_recv<Msg>(cur.ch, ctx);
                if st == baguio::CH_OK {
                    cur.sum += msg.payload;
                    cur.got += 1;
                } else if st == baguio::CH_EMPTY {
                    if baguio::watch_recv(cur.ch, ctx) {
                        baguio::park<SyncTask>(ctx, SyncTask.ChanConsumer {
                            ch: cur.ch, sum: cur.sum, got: cur.got,
                        });
                        return;
                    }
                } else {
                    baguio::complete_raw(ctx, cur.sum);
                    return;
                }
            }
        },
        NotifyWaiter w => {
            if w.parked || baguio::try_consume(w.n) {
                baguio::send_blocking_raw(w.out, w.id);
                baguio::complete_raw(ctx, w.id);
            } else if baguio::watch(w.n, ctx) {
                baguio::park<SyncTask>(ctx, SyncTask.NotifyWaiter {
                    n: w.n, out: w.out, id: w.id, parked: true,
                });
            } else {
                baguio::send_blocking_raw(w.out, w.id);
                baguio::complete_raw(ctx, w.id);
            }
        },
        SemTask s => {
            if !s.acquired {
                if baguio::try_acquire(s.sem, 1) {
                    baguio::yield_task<SyncTask>(ctx, SyncTask.SemTask {
                        sem: s.sem, out: s.out, id: s.id, acquired: true,
                    });
                } else if baguio::watch_acquire(s.sem, ctx, 1) {
                    baguio::park<SyncTask>(ctx, task);
                } else {
                    baguio::yield_task<SyncTask>(ctx, task);
                }
            } else {
                baguio::send_blocking_raw(s.out, s.id);
                baguio::release(s.sem, ctx, 1);
                baguio::complete_raw(ctx, s.id);
            }
        },
        BarrierTask b => {
            if !b.waited {
                let res = baguio::arrive_async(b.bar, ctx);
                if res == 0 {
                    baguio::park<SyncTask>(ctx, SyncTask.BarrierTask {
                        bar: b.bar, out: b.out, waited: true,
                    });
                } else {
                    let is_leader: i64 = if res == 2 { 1 } else { 0 };
                    baguio::send_blocking_raw(b.out, is_leader);
                    baguio::complete_raw(ctx, is_leader);
                }
            } else {
                baguio::send_blocking_raw(b.out, 0);
                baguio::complete_raw(ctx, 0);
            }
        },
    }
}

thread_fn sync_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<SyncTask>(rt, worker_id) { ctx, task =>
        handle_sync_task(ctx, task);
    };
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, sync_worker);

    // 1. Oneshot async send/recv
    let os = baguio::oneshot_new(rt);
    let os_rx = baguio::spawn<SyncTask>(rt, SyncTask.OneshotReceiver { os: os });
    let os_tx = baguio::spawn<SyncTask>(rt, SyncTask.OneshotSender { os: os, val: 1337 });
    let v_os, ok_os = baguio::join_raw(os_rx);
    let _, ok_tx = baguio::join_raw(os_tx);
    assert(ok_os && ok_tx && v_os == 1337);
    baguio::destroy(os);

    // 2. Bounded Channel (capacity 4!) with 2 async producers x 50 items = 100 items, 1 async consumer
    let ch = baguio::channel_new(rt, 4);
    let cons = baguio::spawn<SyncTask>(rt, SyncTask.ChanConsumer { ch: ch, sum: 0, got: 0 });
    let p1 = baguio::spawn<SyncTask>(rt, SyncTask.ChanProducer { ch: ch, start: 1, count: 50, sent: 0 });
    let p2 = baguio::spawn<SyncTask>(rt, SyncTask.ChanProducer { ch: ch, start: 51, count: 50, sent: 0 });
    let s1, p1_ok = baguio::join_raw(p1);
    let s2, p2_ok = baguio::join_raw(p2);
    assert(p1_ok && p2_ok && s1 == 50 && s2 == 50);
    baguio::close(ch);
    let ch_sum, c_ok = baguio::join_raw(cons);
    assert(c_ok && ch_sum == (100 * 101 / 2) * 3);
    baguio::destroy(ch);

    // 3. Notify (stored permit + broadcast notify_waiters waking async tasks)
    let n = baguio::notify_new(rt);
    baguio::notify_one(n);
    assert(baguio::try_consume(n));
    assert(!baguio::try_consume(n));
    let n_out = baguio::channel_new(rt, 8);
    let nw1 = baguio::spawn<SyncTask>(rt, SyncTask.NotifyWaiter { n: n, out: n_out, id: 10, parked: false });
    let nw2 = baguio::spawn<SyncTask>(rt, SyncTask.NotifyWaiter { n: n, out: n_out, id: 20, parked: false });
    // Repeatedly broadcast until both tasks finish (handles startup race cleanly).
    while !baguio::is_finished(nw1) || !baguio::is_finished(nw2) {
        baguio::notify_waiters(n);
    }
    let nr1, nok1 = baguio::join_raw(nw1);
    let nr2, nok2 = baguio::join_raw(nw2);
    assert(nok1 && nok2 && nr1 + nr2 == 30);
    baguio::destroy(n_out);
    baguio::destroy(n);

    // 4. Semaphore (3 permits across 16 concurrent async tasks)
    let sem = baguio::semaphore_new(rt, 3);
    let sem_out = baguio::channel_new(rt, 32);
    var sem_hs: baguio::JoinHandle[>..] = [];
    for i in 16 {
        sem_hs.push(baguio::spawn<SyncTask>(rt, SyncTask.SemTask {
            sem: sem, out: sem_out, id: i + 1, acquired: false,
        }));
    }
    var sem_sum: i64 = 0;
    for h in sem_hs {
        let r, ok = baguio::join_raw(h);
        assert(ok);
        sem_sum += r;
    }
    assert(sem_sum == 16 * 17 / 2);
    assert(baguio::available_permits(sem) == 3);
    baguio::destroy(sem_out);
    baguio::destroy(sem);

    // 5. Barrier (4-party async barrier -> exactly 1 leader)
    let bar = baguio::barrier_new(rt, 4);
    let bar_out = baguio::channel_new(rt, 8);
    var bar_hs: baguio::JoinHandle[>..] = [];
    for i in 4 {
        bar_hs.push(baguio::spawn<SyncTask>(rt, SyncTask.BarrierTask {
            bar: bar, out: bar_out, waited: false,
        }));
    }
    var leaders: i64 = 0;
    for h in bar_hs {
        let r, ok = baguio::join_raw(h);
        assert(ok);
        leaders += r;
    }
    assert(leaders == 1);
    baguio::destroy(bar_out);
    baguio::destroy(bar);

    baguio::close(rt, tids);
    print("PASS test_sync: oneshot=", v_os, " chan_sum=", ch_sum,
          " sem_sum=", sem_sum, " barrier_leaders=", leaders);
}
