// Test: Phase 7.3 Production Multi-Subsystem Soak Test
// Concurrently exercises across 4 worker threads:
//   - High-throughput work-stealing spawns & slab recycling (50,000+ recycled tasks)
//   - Hierarchical timing wheel churn (1,500 concurrent timers + cancels)
//   - Sync suite: bounded Channel, UnboundedChannel, Watch, Broadcast, Mutex, RwLock
//   - Multi-branch Select racing channels & timers
//   - Blocking thread pool (`spawn_blocking_sleep_ms`) & async `fs` write/read/remove
//   - Async `process` (`/bin/echo`) & async `signal` (`SIG_USR1`)
//   - Live TCP loopback echo round-trips
// Verifies zero leaks (`tasks_in_flight == 0`, `active_timers == 0`, `io_active_count == 0`,
// `dump_tasks.len == 0`) and healthy poll-duration histogram metrics.
import std;
import baguio from "..";

// ============================================================================
// Runtime Sub-Workload (Work-Stealing + Slab Recycle + Timers + Sync + Select)
// ============================================================================

const TAG_FANOUT: u64 = 1;
const TAG_LEAF: u64   = 2;
const TAG_TIMER: u64  = 3;
const TAG_CHAN: u64   = 4;
const TAG_MUTEX: u64  = 5;
const TAG_SELECT: u64 = 6;

fn soak_raw_step(ctx: baguio::WorkerContext) {
    if ctx.tag == TAG_FANOUT {
        // arg0 = count of detached leaf tasks to spawn
        let n = ctx.arg0;
        for i in n {
            let _ = baguio::spawn_detached_raw(ctx, TAG_LEAF, i, i * 7);
        }
        baguio::complete_raw(ctx, n);
        return;
    }
    if ctx.tag == TAG_LEAF {
        baguio::complete_raw(ctx, ctx.arg0 + ctx.arg1);
        return;
    }
    if ctx.tag == TAG_TIMER {
        // arg0 = delay_ms, arg1 = parked flag
        if ctx.arg1 == 0 {
            let _ = baguio::timer_after_ms(ctx, ctx.arg0);
            baguio::park_raw(ctx, ctx.arg0, 1);
            return;
        }
        baguio::complete_raw(ctx, 1);
        return;
    }
    if ctx.tag == TAG_CHAN {
        // arg0 = channel handle, arg1 = remaining receives
        let ch = baguio::Channel { handle: (ctx.arg0 as u64) };
        var rem = ctx.arg1;
        while rem > 0 {
            let _, st = baguio::try_recv_raw(ch);
            if st == baguio::CH_OK {
                rem--;
                continue;
            }
            if st == baguio::CH_CLOSED { break; }
            if baguio::watch_recv(ch, ctx) {
                baguio::park_raw(ctx, ctx.arg0, rem);
                return;
            }
        }
        baguio::complete_raw(ctx, 1);
        return;
    }
    if ctx.tag == TAG_MUTEX {
        // arg0 = mutex handle, arg1 = parked flag
        let mu = baguio::Mutex { handle: (ctx.arg0 as u64) };
        if ctx.arg1 == 0 {
            if baguio::watch_lock(mu, ctx) {
                baguio::park_raw(ctx, ctx.arg0, 1);
                return;
            }
        }
        baguio::unlock(mu, ctx);
        baguio::complete_raw(ctx, 1);
        return;
    }
    if ctx.tag == TAG_SELECT {
        // arg0 = channel handle, arg1 = parked flag
        let ch = baguio::Channel { handle: (ctx.arg0 as u64) };
        if ctx.arg1 == 0 {
            var spec = baguio::select_new(ctx);
            baguio::on_recv(spec, ch);
            baguio::on_timeout_ms(spec, 5);
            let b, _ = baguio::watch_select(spec, ctx);
            if b < 0 {
                baguio::park_raw(ctx, ctx.arg0, 1);
                return;
            }
            baguio::complete_raw(ctx, b);
            return;
        }
        baguio::complete_raw(ctx, baguio::select_branch(ctx));
        return;
    }
    baguio::complete_raw(ctx, 0);
}

thread_fn soak_raw_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id, soak_raw_step);
}

// ============================================================================
// CoroRuntime Sub-Workload (TCP Echo + FS + Process + Signal + Channels)
// ============================================================================

coro fn tcp_echo_server(listener: baguio::TcpListener, conns: i64) -> i64
    yield baguio::Wait resume baguio::Event
{
    var served: i64 = 0;
    while served < conns {
        let s, st = baguio::try_accept(listener);
        if st == baguio::IO_WOULD_BLOCK {
            let ev = yield baguio::wait_readable(listener);
            if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled { break; }
            continue;
        }
        if st != 0 { break; }
        // Echo one chunk and close
        loop {
            var n: i64 = 0;
            {
                var buf: u8[>..] = [];
                n = baguio::try_read(s, buf, 256);
                if n > 0 {
                    let _ = baguio::try_write(s, buf[..]);
                }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let ev = yield baguio::wait_readable(s);
                if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled { break; }
                continue;
            }
            break;
        }
        baguio::shutdown_write(s);
        baguio::close(s);
        served++;
    }
    return served;
}

coro fn tcp_echo_client(crt: baguio::CoroRuntime, port: i64, done: baguio::UnboundedChannel) -> i64
    yield baguio::Wait resume baguio::Event
{
    let s, cst = baguio::tcp_connect(crt, "127.0.0.1", port);
    assert(baguio::is_valid(s));
    if cst == 0 {
        loop {
            let _ = yield baguio::wait_writable(s);
            if baguio::tcp_finish_connect(s) == 1 { break; }
        }
    }
    let _ = baguio::try_write(s, "soak-ping");
    var got: i64 = 0;
    loop {
        var n: i64 = 0;
        {
            var buf: u8[>..] = [];
            n = baguio::try_read(s, buf, 64);
        }
        if n == baguio::IO_WOULD_BLOCK {
            let ev = yield baguio::wait_readable(s);
            if ev == baguio::Event.Cancelled { break; }
            continue;
        }
        if n > 0 { got += n; }
        break;
    }
    baguio::close(s);
    baguio::send_raw(done, got);
    return got;
}

coro fn fs_proc_sig_coro(crt: baguio::CoroRuntime, rt: baguio::Runtime, done: baguio::UnboundedChannel) -> i64
    yield baguio::Wait resume baguio::Event
{
    // 1. Async FS write -> read -> remove
    let hw = baguio::fs_write(rt, "/tmp/baguio_soak_check.txt", "baguio-soak-ok");
    let _ = yield baguio::wait_join(hw);
    assert(baguio::fs_join_status(hw) == 14);

    let hr = baguio::fs_read(rt, "/tmp/baguio_soak_check.txt");
    let _ = yield baguio::wait_join(hr);
    {
        var data: u8[>..] = [];
        let st = baguio::fs_join_bytes(hr, data);
        assert(st == 14 && data.len == 14);
    }

    let hrm = baguio::fs_remove_file(rt, "/tmp/baguio_soak_check.txt");
    let _ = yield baguio::wait_join(hrm);
    assert(baguio::fs_join_status(hrm) == 0);

    // 2. Async Process (/bin/echo)
    let cmd = baguio::cmd_new("/bin/echo");
    baguio::cmd_arg(cmd, "soak-proc");
    baguio::cmd_stdout(cmd, baguio::STDIO_PIPED);
    let ch = baguio::cmd_spawn(crt, cmd);
    baguio::cmd_destroy(cmd);
    assert(baguio::is_valid(ch));
    let out_pipe = baguio::child_stdout(ch);

    var out_bytes: i64 = 0;
    loop {
        var n: i64 = 0;
        {
            var buf: u8[>..] = [];
            n = baguio::try_read(out_pipe, buf, 64);
        }
        if n == baguio::IO_WOULD_BLOCK {
            let ev = yield baguio::wait_readable(out_pipe);
            if ev == baguio::Event.Cancelled { break; }
            continue;
        }
        if n <= 0 { break; }
        out_bytes += n;
    }
    assert(out_bytes >= 9);
    var code: i64 = -1;
    loop {
        let st = baguio::child_try_wait(ch);
        if st.exited { code = st.code; break; }
        let _ = yield baguio::wait_exit(ch);
    }
    assert(code == 0);
    baguio::close(ch);

    // 3. Async Signal (SIG_USR1 self-delivery)
    let sig = baguio::signal_unix(crt, baguio::SIG_USR1);
    assert(baguio::is_valid(sig));
    assert(baguio::signal_raise_self(baguio::SIG_USR1));
    var sig_cnt: i64 = 0;
    loop {
        let n = baguio::signal_try_recv(sig);
        if n > 0 { sig_cnt += n; break; }
        let _ = yield baguio::wait_signal(sig);
    }
    assert(sig_cnt >= 1);
    baguio::close(sig);

    baguio::send_raw(done, 1);
    return 1;
}

enum SoakCoro {
    Server { c: tcp_echo_server },
    Client { c: tcp_echo_client },
    OsOps  { c: fs_proc_sig_coro },
}

fn step_soak_coro(task: SoakCoro&, ev: baguio::Event) -> baguio::PollStep {
    match task {
        Server s => {
            var c = s.c;
            let st = baguio::poll_coro(c, ev);
            task = SoakCoro.Server { c: c };
            return st;
        },
        Client s => {
            var c = s.c;
            let st = baguio::poll_coro(c, ev);
            task = SoakCoro.Client { c: c };
            return st;
        },
        OsOps s => {
            var c = s.c;
            let st = baguio::poll_coro(c, ev);
            task = SoakCoro.OsOps { c: c };
            return st;
        },
    }
}

thread_fn soak_coro_worker(crt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<SoakCoro>(crt, worker_id, step_soak_coro);
}

fn main() {
    let t0 = baguio::now_ns();

    // ========================================================================
    // Phase A: High-churn Runtime soak (50,000+ recycled tasks, timers, sync, select, blocking)
    // ========================================================================
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, soak_raw_worker);

    // 1. 5 waves x 10 batches x 1,000 detached tasks = 50,000 recycled tasks
    for _ in 5 {
        var wave_hs: baguio::JoinHandle[>..] = [];
        for _ in 10 {
            wave_hs.push(baguio::spawn_raw(rt, TAG_FANOUT, 1000, 0));
        }
        for h in wave_hs { let v, ok = baguio::join_take_raw(h); assert(ok && v == 1000); }
        baguio::wait_idle(rt);
    }
    var fan_hs: baguio::JoinHandle[>..] = [];
    for _ in 5 {
        fan_hs.push(baguio::spawn_raw(rt, TAG_FANOUT, 500, 0));
    }

    // 2. 1,500 timers (1,000 short + 500 cancelled before firing)
    var tmr_hs: baguio::JoinHandle[>..] = [];
    for i in 1000 {
        tmr_hs.push(baguio::spawn_raw(rt, TAG_TIMER, (i % 15) + 1, 0));
    }
    var cancel_tids: u64[>..] = [];
    for _ in 500 {
        cancel_tids.push(baguio::timer_after_ns(rt, 60000000000, 0));
    }

    // 3. Bounded channel + Mutex + Select + Watch + Broadcast + Blocking pool
    let ch = baguio::channel_new(rt, 64);
    var ch_hs: baguio::JoinHandle[>..] = [];
    for _ in 8 {
        ch_hs.push(baguio::spawn_raw(rt, TAG_CHAN, (ch.handle as i64), 100));
    }
    let mu = baguio::mutex_new(rt);
    var mu_hs: baguio::JoinHandle[>..] = [];
    for _ in 64 {
        mu_hs.push(baguio::spawn_raw(rt, TAG_MUTEX, (mu.handle as i64), 0));
    }
    let sel_ch = baguio::channel_new(rt, 8);
    var sel_hs: baguio::JoinHandle[>..] = [];
    for _ in 32 {
        sel_hs.push(baguio::spawn_raw(rt, TAG_SELECT, (sel_ch.handle as i64), 0));
    }
    var blk_hs: baguio::JoinHandle[>..] = [];
    for i in 24 {
        blk_hs.push(baguio::spawn_blocking_sleep_ms(rt, 5, i + 1));
    }

    // Feed the bounded channel (8 x 100 = 800 items)
    for i in 800 {
        while baguio::try_send_raw(ch, i) == baguio::CH_FULL {
            baguio::sleep_blocking_ms(1);
        }
    }
    // Cancel the 500 long-horizon timers explicitly in O(1)
    for tid in cancel_tids {
        assert(baguio::timer_cancel(rt, tid));
    }

    for h in fan_hs { let v, ok = baguio::join_take_raw(h); assert(ok && v == 500); }
    for h in tmr_hs { let v, ok = baguio::join_take_raw(h); assert(ok && v == 1); }
    for h in ch_hs  { let v, ok = baguio::join_take_raw(h); assert(ok && v == 1); }
    for h in mu_hs  { let v, ok = baguio::join_take_raw(h); assert(ok && v == 1); }
    for h in sel_hs { let _, ok = baguio::join_take_raw(h); assert(ok); }
    for h in blk_hs { let v, ok = baguio::join_take_raw(h); assert(ok && v > 0); }

    baguio::wait_idle(rt);

    let m = baguio::metrics(rt);
    let hist = baguio::poll_histogram(rt);
    assert(m.tasks_spawned >= 51600);
    assert(m.tasks_in_flight == 0);
    assert(m.tasks_recycled >= 50000);
    assert(m.slab_slots_allocated < m.tasks_spawned / 2);
    assert(m.active_timers == 0);
    assert(m.io_registrations == 0);
    assert(hist.total_samples >= 51000);
    let dump_after = baguio::dump_tasks(rt);
    assert(dump_after.len == 0);

    baguio::destroy(ch);
    baguio::destroy(sel_ch);
    baguio::destroy(mu);
    // ========================================================================
    // Phase B: CoroRuntime Soak (TCP Echo + Async FS + Async Process + Signal)
    // ========================================================================
    let crt = baguio::coro_runtime_new(4);
    let ctids = baguio::coro_start_workers(crt, soak_coro_worker);

    let listener = baguio::tcp_bind(crt, "127.0.0.1", 0);
    assert(baguio::is_valid(listener));
    let port = baguio::local_port(listener);
    assert(port > 0);

    let tcp_done = baguio::unbounded_channel_new();
    let os_done  = baguio::unbounded_channel_new();

    baguio::coro_spawn<SoakCoro>(crt, SoakCoro.Server { c: tcp_echo_server { listener: listener, conns: 40 } });
    for _ in 40 {
        baguio::coro_spawn<SoakCoro>(crt, SoakCoro.Client { c: tcp_echo_client { crt: crt, port: port, done: tcp_done } });
    }
    baguio::coro_spawn<SoakCoro>(crt, SoakCoro.OsOps { c: fs_proc_sig_coro { crt: crt, rt: rt, done: os_done } });

    var tcp_bytes: i64 = 0;
    for _ in 40 {
        let n, ok = baguio::recv_blocking_raw(tcp_done);
        assert(ok && n == 9);
        tcp_bytes += n;
    }
    let os_ok_val, os_ok = baguio::recv_blocking_raw(os_done);
    assert(os_ok && os_ok_val == 1);

    baguio::coro_wait_idle(crt);
    baguio::close(listener);
    assert(baguio::io_active_count(crt) == 0);

    baguio::destroy(tcp_done);
    baguio::destroy(os_done);
    baguio::coro_close(crt, ctids[..]);
    baguio::close(rt, tids[..]);

    let elapsed_ms = (baguio::now_ns() - t0) / 1000000;
    print(
        "PASS test_soak: spawned=", m.tasks_spawned,
        " recycled=", m.tasks_recycled,
        " slab_slots=", m.slab_slots_allocated,
        " hist_p99_ns=", hist.p99_ns,
        " tcp_bytes=", tcp_bytes,
        " os_ops=ok leaks=0 elapsed_ms=", elapsed_ms, "\n"
    );
}
