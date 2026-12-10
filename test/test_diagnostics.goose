// Test: Phase 7.2 Deep Telemetry, Poll-Duration Histograms & Live Task Dump
//   1. Per-worker busy_duration_ns, poll_min_ns, poll_max_ns & total_busy_duration_ns
//   2. 12-bucket poll-duration histogram + percentiles (p50 <= p95 <= p99) + reset
//   3. Live active_timers & global_queue_depth metrics
//   4. Live Task Dump / Deadlock Inspector (`dump_tasks` & `dump_tasks_text`)
//      inspecting tasks parked concurrently across Timer, Channel, Mutex, I/O, and Select
import std;
import baguio from "..";

enum DiagTask {
    BusySpin { iters: i64 },
    ParkTimer { delay_ms: i64, parked: bool },
    ParkChan { ch: baguio::Channel, parked: bool },
    ParkMutex { mu: baguio::Mutex, parked: bool },
    ParkIo { listener: baguio::TcpListener, parked: bool },
    ParkSelect { ch: baguio::Channel, n: baguio::Notify, parked: bool },
}

fn diag_step(ctx: baguio::WorkerContext, task: DiagTask) {
    match task {
        BusySpin t => {
            var acc: i64 = 0;
            for i in t.iters {
                acc += (i * 31) ^ (acc >> 3);
            }
            baguio::complete_raw(ctx, acc);
        },
        ParkTimer t => {
            if !t.parked {
                let _ = baguio::timer_after_ms(ctx, t.delay_ms);
                baguio::park<DiagTask>(ctx, DiagTask.ParkTimer { delay_ms: t.delay_ms, parked: true });
                return;
            }
            baguio::complete_raw(ctx, 1);
        },
        ParkChan t => {
            if !t.parked {
                let _, st = baguio::try_recv_raw(t.ch);
                if st == baguio::CH_OK {
                    baguio::complete_raw(ctx, 2);
                    return;
                }
                if baguio::watch_recv(t.ch, ctx) {
                    baguio::park<DiagTask>(ctx, DiagTask.ParkChan { ch: t.ch, parked: true });
                    return;
                }
            }
            let v, _ = baguio::try_recv_raw(t.ch);
            baguio::complete_raw(ctx, v);
        },
        ParkMutex t => {
            if !t.parked {
                if baguio::watch_lock(t.mu, ctx) {
                    baguio::park<DiagTask>(ctx, DiagTask.ParkMutex { mu: t.mu, parked: true });
                    return;
                }
            }
            baguio::unlock(t.mu, ctx);
            baguio::complete_raw(ctx, 3);
        },
        ParkIo t => {
            if !t.parked {
                if baguio::watch_readable(t.listener, ctx) {
                    baguio::park<DiagTask>(ctx, DiagTask.ParkIo { listener: t.listener, parked: true });
                    return;
                }
            }
            baguio::complete_raw(ctx, 4);
        },
        ParkSelect t => {
            if !t.parked {
                var spec = baguio::select_new(ctx);
                baguio::on_recv(spec, t.ch);
                baguio::on_notify(spec, t.n);
                let b, _ = baguio::watch_select(spec, ctx);
                if b < 0 {
                    baguio::park<DiagTask>(ctx, DiagTask.ParkSelect { ch: t.ch, n: t.n, parked: true });
                    return;
                }
                baguio::complete_raw(ctx, 10 + b);
                return;
            }
            let b = baguio::select_branch(ctx);
            baguio::complete_raw(ctx, 10 + b);
        },
    }
}

thread_fn diag_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<DiagTask>(rt, worker_id, diag_step);
}

fn bytes_contains(hay: const u8[:], needle: const u8[:]) -> bool {
    if needle.len == 0 { return true; }
    if hay.len < needle.len { return false; }
    let limit = hay.len - needle.len + 1;
    for i in limit {
        var ok = true;
        for j in needle.len {
            if hay[i + j] != needle[j] {
                ok = false;
                break;
            }
        }
        if ok { return true; }
    }
    return false;
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, diag_worker);

    // ------------------------------------------------------------------------
    // 1. Poll-duration histogram & per-worker busy duration
    // ------------------------------------------------------------------------
    var spin_hs: baguio::JoinHandle[>..] = [];
    for i in 200 {
        let iters = if (i % 10) == 0 { 50000 } else { 500 };
        spin_hs.push(baguio::spawn<DiagTask>(rt, DiagTask.BusySpin { iters: iters }));
    }
    for h in spin_hs {
        let _, ok = baguio::join_take_raw(h);
        assert(ok);
    }

    let m1 = baguio::metrics(rt);
    assert(m1.tasks_completed == 200);
    assert(m1.total_busy_duration_ns > 0);
    assert(m1.global_queue_depth == 0);
    assert(m1.active_timers == 0);

    var sum_busy: i64 = 0;
    var sum_polls: i64 = 0;
    for w in 4 {
        let wm = baguio::worker_metrics(rt, w);
        assert(wm.worker_id == w);
        sum_busy += wm.busy_duration_ns;
        sum_polls += wm.polls;
        if wm.polls > 0 {
            assert(wm.busy_duration_ns > 0);
            assert(wm.poll_min_ns <= wm.poll_max_ns);
        }
    }
    assert(sum_polls == 200);
    assert(sum_busy == m1.total_busy_duration_ns);

    let h1 = baguio::poll_histogram(rt);
    assert(h1.total_samples == 200);
    assert(h1.total_ns == m1.total_busy_duration_ns);
    assert(h1.mean_ns >= 0);
    assert(h1.min_ns <= h1.p50_ns);
    assert(h1.p50_ns <= h1.p95_ns);
    assert(h1.p95_ns <= h1.p99_ns);
    assert(h1.p99_ns <= h1.max_ns);

    var bsum: i64 = 0;
    for bi in baguio::HIST_BUCKETS {
        bsum += baguio::hist_bucket_count(h1, bi);
    }
    assert(bsum == h1.total_samples);

    // Reset histogram and verify zeroed
    baguio::reset_poll_histogram(rt);
    let h_zero = baguio::poll_histogram(rt);
    assert(h_zero.total_samples == 0);
    assert(h_zero.total_ns == 0);
    assert(h_zero.p99_ns == 0);

    // ------------------------------------------------------------------------
    // 2. Live Task Dump / Deadlock Inspector across 5 distinct wait resources
    // ------------------------------------------------------------------------
    let ch1 = baguio::channel_new(rt, 4);
    let ch2 = baguio::channel_new(rt, 4);
    let nfy = baguio::notify_new(rt);
    let mu  = baguio::mutex_new(rt);
    assert(baguio::try_lock(mu)); // hold mutex so ParkMutex task blocks

    let listener = baguio::tcp_bind(rt, "127.0.0.1", 0);
    assert(baguio::is_valid(listener));

    let ht = baguio::spawn_tagged<DiagTask>(rt, 101, DiagTask.ParkTimer { delay_ms: 10000, parked: false });
    let hc = baguio::spawn_tagged<DiagTask>(rt, 102, DiagTask.ParkChan { ch: ch1, parked: false });
    let hm = baguio::spawn_tagged<DiagTask>(rt, 103, DiagTask.ParkMutex { mu: mu, parked: false });
    let hi = baguio::spawn_tagged<DiagTask>(rt, 104, DiagTask.ParkIo { listener: listener, parked: false });
    let hs = baguio::spawn_tagged<DiagTask>(rt, 105, DiagTask.ParkSelect { ch: ch2, n: nfy, parked: false });

    // Wait briefly until all 5 tasks have polled once and parked on their resources.
    var saw_all_parked = false;
    for _ in 200 {
        let entries = baguio::dump_tasks(rt);
        var parked_cnt: i64 = 0;
        for e in entries {
            if e.state == baguio::TASK_DUMP_PARKED && e.wait_kind != baguio::WAIT_NONE {
                parked_cnt++;
            }
        }
        if parked_cnt == 5 {
            saw_all_parked = true;
            break;
        }
        baguio::sleep_blocking_ms(2);
    }
    assert(saw_all_parked);

    let m_parked = baguio::metrics(rt);
    assert(m_parked.active_timers == 1);
    assert(m_parked.io_registrations == 1);
    assert(m_parked.tasks_in_flight == 5);

    let entries = baguio::dump_tasks(rt);
    assert(entries.len == 5);

    var found_timer = false;
    var found_chan  = false;
    var found_mutex = false;
    var found_io    = false;
    var found_sel   = false;

    for e in entries {
        assert(e.state == baguio::TASK_DUMP_PARKED);
        assert(e.poll_count >= 1);
        assert(e.age_ns > 0);
        assert(e.since_poll_ns >= 0);
        if e.tag == 101 {
            assert(e.wait_kind == baguio::WAIT_TIMER);
            assert(e.wait_resource > 0);
            found_timer = true;
        } else if e.tag == 102 {
            assert(e.wait_kind == baguio::WAIT_CHAN_RECV);
            assert(e.wait_resource == ch1.handle);
            found_chan = true;
        } else if e.tag == 103 {
            assert(e.wait_kind == baguio::WAIT_MUTEX);
            assert(e.wait_resource == mu.handle);
            found_mutex = true;
        } else if e.tag == 104 {
            assert(e.wait_kind == baguio::WAIT_IO_READABLE);
            assert(e.wait_resource == listener.id);
            found_io = true;
        } else if e.tag == 105 {
            assert(e.wait_kind == baguio::WAIT_SELECT);
            assert(e.wait_resource == 2);
            found_sel = true;
        }
    }
    assert(found_timer && found_chan && found_mutex && found_io && found_sel);

    let text = baguio::dump_tasks_text(rt);
    assert(bytes_contains(text[..], "state=PARKED"));
    assert(bytes_contains(text[..], "wait=timer("));
    assert(bytes_contains(text[..], "wait=chan_recv("));
    assert(bytes_contains(text[..], "wait=mutex("));
    assert(bytes_contains(text[..], "wait=io_readable("));
    assert(bytes_contains(text[..], "wait=select("));

    // Unblock all 5 parked tasks cleanly
    assert(baguio::cancel(ht));
    baguio::release(ht);
    assert(baguio::try_send_raw(ch1, 77) == baguio::CH_OK);
    baguio::unlock(mu);
    baguio::close(listener);
    baguio::notify_one(nfy);

    let vc, okc = baguio::join_take_raw(hc);
    assert(okc && vc == 77);
    let vm, okm = baguio::join_take_raw(hm);
    assert(okm && vm == 3);
    let vi, oki = baguio::join_take_raw(hi);
    assert(oki && vi == 4);
    let vs, oks = baguio::join_take_raw(hs);
    assert(oks && vs == 11);

    baguio::wait_idle(rt);
    let after = baguio::dump_tasks(rt);
    assert(after.len == 0);
    assert(baguio::io_active_count(rt) == 0);

    baguio::destroy(ch1);
    baguio::destroy(ch2);
    baguio::destroy(nfy);
    baguio::destroy(mu);

    let m_end = baguio::metrics(rt);
    assert(m_end.tasks_in_flight == 0);

    baguio::close(rt, tids[..]);

    print(
        "PASS test_diagnostics: busy_us=", m1.total_busy_duration_ns / 1000,
        " p50_ns=", h1.p50_ns, " p95_ns=", h1.p95_ns, " p99_ns=", h1.p99_ns,
        " dump_5_waiters=ok text_bytes=", text.len, "\n"
    );
}
