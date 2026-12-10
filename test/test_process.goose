// test/test_process.goose — Phase 6.2 async subprocess tests:
//   1. Streaming 64 KiB stdin -> child (`cat`) -> stdout + stderr + exit code 42
//      on CoroRuntime via Phase 5 reactor pipes & `pidfd_open`/`SIGCHLD`.
//   2. Command `env` + `current_dir` + `BufReader` line streaming on Runtime.
//   3. `Select` racing `on_exit` vs `on_timeout_ms` + `kill_on_drop` cleanup
//      + invalid binary failure handling + `io_active_count == 0` leak check.
import std;
import baguio from "..";

fn bytes_eq(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    var i: i64 = 0;
    while i < a.len {
        if a[i] != b[i] { return false; }
        i++;
    }
    return true;
}

// ============================================================================
// Part 1: CoroRuntime — 64 KiB Stdin/Stdout/Stderr Streaming + Exit Code
// ============================================================================

coro fn proc_writer_coro(child: baguio::Child, total_bytes: i64, done: baguio::Channel)
    yield baguio::Wait resume baguio::Event
{
    let stdin_io = baguio::child_stdin(child);
    var sent: i64 = 0;
    while sent < total_bytes {
        var n: i64 = 0;
        {
            var chunk: u8[>..] = [];
            var want = total_bytes - sent;
            if want > 4096 { want = 4096; }
            var i: i64 = 0;
            while i < want {
                chunk.push((((sent + i) % 251) as u8));
                i++;
            }
            n = baguio::try_write(stdin_io, chunk[..]);
        }
        if n > 0 {
            sent += n;
        } else if n == baguio::IO_WOULD_BLOCK {
            yield baguio::wait_writable(stdin_io);
        } else {
            assert(false);
        }
    }
    // Close stdin so child `cat` observes EOF and exits!
    baguio::child_close_stdin(child);
    assert(baguio::try_send_raw(done, sent) == baguio::CH_OK);
}

coro fn proc_reader_coro(child: baguio::Child, expected_bytes: i64, done: baguio::Channel)
    yield baguio::Wait resume baguio::Event
{
    let out_io = baguio::child_stdout(child);
    let err_io = baguio::child_stderr(child);

    var got_out: i64 = 0;
    var out_eof = false;
    while !out_eof {
        var n: i64 = 0;
        {
            var buf: u8[>..] = [];
            n = baguio::try_read(out_io, buf, 4096);
            if n > 0 {
                var i: i64 = 0;
                while i < n {
                    let exp = ((got_out + i) % 251) as u8;
                    assert(buf[i] == exp);
                    i++;
                }
                got_out += n;
            }
        }
        if n == 0 {
            out_eof = true;
        } else if n == baguio::IO_WOULD_BLOCK {
            yield baguio::wait_readable(out_io);
        } else if n < 0 {
            assert(false);
        }
    }
    assert(got_out == expected_bytes);

    // Drain stderr (expect "err_msg\n")
    var err_len: i64 = 0;
    var err_eof = false;
    var err_matched = false;
    while !err_eof {
        var n: i64 = 0;
        {
            var ebuf: u8[>..] = [];
            n = baguio::try_read(err_io, ebuf, 256);
            if n > 0 {
                err_len += n;
                if bytes_eq(ebuf[..], "err_msg\n") { err_matched = true; }
            }
        }
        if n == 0 {
            err_eof = true;
        } else if n == baguio::IO_WOULD_BLOCK {
            yield baguio::wait_readable(err_io);
        } else if n < 0 {
            assert(false);
        }
    }
    assert(err_len == 8);
    assert(err_matched);

    // Wait for child exit via pidfd/SIGCHLD reactor FD
    var exit_code: i64 = -1;
    loop {
        let st = baguio::child_try_wait(child);
        if st.exited {
            assert(st.signal == 0);
            exit_code = st.code;
            break;
        }
        yield baguio::wait_exit(child);
    }
    assert(exit_code == 42);
    assert(baguio::try_send_raw(done, exit_code) == baguio::CH_OK);
}

// ============================================================================
// Part 3: CoroRuntime — Select Timeout vs `on_exit` + `kill_on_drop`
// ============================================================================

coro fn proc_timeout_kill_coro(crt: baguio::CoroRuntime, done: baguio::Channel)
    yield baguio::Wait resume baguio::Event
{
    let cmd = baguio::cmd_new("sleep");
    baguio::cmd_arg(cmd, "60");
    baguio::cmd_stdin(cmd, baguio::STDIO_NULL);
    baguio::cmd_stdout(cmd, baguio::STDIO_NULL);
    baguio::cmd_stderr(cmd, baguio::STDIO_NULL);
    baguio::cmd_kill_on_drop(cmd, true);

    let child = baguio::cmd_spawn(crt, cmd);
    baguio::cmd_destroy(cmd);
    assert(baguio::is_valid(child));
    assert(baguio::child_pid(child) > 0);

    var sel = baguio::select_new();
    let b_exit = baguio::on_exit(sel, child);
    let b_to   = baguio::on_timeout_ms(sel, 80);
    let ev = yield baguio::wait_select(sel);
    match ev {
        Selected s => {
            assert(s.branch == b_to);
            assert(s.branch != b_exit);
            assert(s.reason == baguio::WAKE_TIMEOUT);
        },
        _ => { assert(false); },
    }

    // Still running prior to kill_on_drop
    let st_before = baguio::child_try_wait(child);
    assert(!st_before.exited);

    // Close honors kill_on_drop: sends SIGKILL and reaps immediately!
    let t0 = baguio::now_ns();
    baguio::close(child);
    let elapsed_ms = (baguio::now_ns() - t0) / baguio::NS_PER_MS;
    assert(elapsed_ms < 2000);

    assert(baguio::try_send_raw(done, 1) == baguio::CH_OK);
}

enum ProcCoro {
    Writer { f: proc_writer_coro },
    Reader { f: proc_reader_coro },
    TimeoutKill { f: proc_timeout_kill_coro },
}

fn step_proc_coro(c: ProcCoro&, ev: baguio::Event) -> baguio::PollStep {
    match c {
        Writer a => {
            var f = a.f;
            let st = baguio::poll_coro(f, ev);
            c = ProcCoro.Writer { f: f };
            return st;
        },
        Reader a => {
            var f = a.f;
            let st = baguio::poll_coro(f, ev);
            c = ProcCoro.Reader { f: f };
            return st;
        },
        TimeoutKill a => {
            var f = a.f;
            let st = baguio::poll_coro(f, ev);
            c = ProcCoro.TimeoutKill { f: f };
            return st;
        },
    }
}

thread_fn proc_coro_worker(crt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<ProcCoro>(crt, wid, step_proc_coro);
}

// ============================================================================
// Part 2: Runtime — Command `env` + `current_dir` + `BufReader` Line Streaming
// ============================================================================

struct RtProcState {
    step: i64                = 0,
    child: baguio::Child     = baguio::Child { .. },
    br: baguio::BufReader    = baguio::BufReader { .. },
    lines_ok: i64            = 0,
    done_ch: baguio::Channel = baguio::Channel { .. },
}

fn rt_proc_step(ctx: baguio::WorkerContext, st: RtProcState) {
    var s = st;
    if s.step == 0 {
        let cmd = baguio::cmd_new("sh");
        baguio::cmd_arg(cmd, "-c");
        baguio::cmd_arg(cmd, "pwd; echo $BAGUIO_PHASE6_ENV");
        baguio::cmd_current_dir(cmd, "/tmp");
        baguio::cmd_env(cmd, "BAGUIO_PHASE6_ENV", "hello_phase6");
        baguio::cmd_stdin(cmd, baguio::STDIO_NULL);
        baguio::cmd_stdout(cmd, baguio::STDIO_PIPED);
        baguio::cmd_stderr(cmd, baguio::STDIO_NULL);

        s.child = baguio::cmd_spawn(ctx, cmd);
        baguio::cmd_destroy(cmd);
        assert(baguio::is_valid(s.child));
        s.br = baguio::buf_reader_new(baguio::child_stdout(s.child), 256);
        s.step = 1;
    }

    if s.step == 1 {
        loop {
            var line: u8[>..] = [];
            let rc = baguio::buf_reader_try_read_line(s.br, line);
            if rc > 0 {
                if s.lines_ok == 0 {
                    assert(bytes_eq(line[..], "/tmp\n"));
                } else if s.lines_ok == 1 {
                    assert(bytes_eq(line[..], "hello_phase6\n"));
                }
                s.lines_ok++;
            } else if rc == 0 {
                baguio::buf_reader_destroy(s.br);
                s.step = 2;
                break;
            } else if rc == baguio::IO_WOULD_BLOCK {
                if baguio::watch_readable(baguio::child_stdout(s.child), ctx) {
                    baguio::park<RtProcState>(ctx, s);
                    return;
                }
            } else {
                assert(false);
            }
        }
    }

    if s.step == 2 {
        loop {
            let es = baguio::child_try_wait(s.child);
            if es.exited {
                assert(es.code == 0);
                assert(es.signal == 0);
                assert(s.lines_ok == 2);
                baguio::close(s.child);
                assert(baguio::try_send_raw(s.done_ch, ctx, s.lines_ok) == baguio::CH_OK);
                baguio::complete_raw(ctx, es.code);
                return;
            }
            if baguio::watch_exit(s.child, ctx) {
                baguio::park<RtProcState>(ctx, s);
                return;
            }
        }
    }
}

thread_fn rt_proc_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_worker<RtProcState>(rt, wid, rt_proc_step);
}

fn main() {
    // --- Part 1 & 3 on CoroRuntime ---
    let crt = baguio::coro_runtime_new(2);
    let ctids = baguio::coro_start_workers(crt, proc_coro_worker);

    let cmd = baguio::cmd_new("sh");
    baguio::cmd_arg(cmd, "-c");
    baguio::cmd_arg(cmd, "cat; echo err_msg >&2; exit 42");
    baguio::cmd_stdin(cmd, baguio::STDIO_PIPED);
    baguio::cmd_stdout(cmd, baguio::STDIO_PIPED);
    baguio::cmd_stderr(cmd, baguio::STDIO_PIPED);

    let child = baguio::cmd_spawn(crt, cmd);
    baguio::cmd_destroy(cmd);
    assert(baguio::is_valid(child));

    let w_done = baguio::channel_new(2);
    let r_done = baguio::channel_new(2);
    let payload_bytes: i64 = 65536;
    baguio::coro_spawn<ProcCoro>(crt, ProcCoro.Writer { f: proc_writer_coro { child: child, total_bytes: payload_bytes, done: w_done } });
    baguio::coro_spawn<ProcCoro>(crt, ProcCoro.Reader { f: proc_reader_coro { child: child, expected_bytes: payload_bytes, done: r_done } });

    let wv, wok = baguio::recv_blocking_raw(w_done);
    let rv, rok = baguio::recv_blocking_raw(r_done);
    assert(wok && wv == payload_bytes);
    assert(rok && rv == 42);
    baguio::close(child);
    assert(baguio::io_active_count(crt) == 0);

    // Invalid executable must fail cleanly with 0 FD leaks
    let bad_cmd = baguio::cmd_new("/nonexistent_baguio_binary_xyz");
    baguio::cmd_stdin(bad_cmd, baguio::STDIO_PIPED);
    baguio::cmd_stdout(bad_cmd, baguio::STDIO_PIPED);
    let bad_child = baguio::cmd_spawn(crt, bad_cmd);
    baguio::cmd_destroy(bad_cmd);
    assert(!baguio::is_valid(bad_child));
    assert(baguio::io_active_count(crt) == 0);

    // Part 3: Select timeout + kill_on_drop
    let k_done = baguio::channel_new(2);
    baguio::coro_spawn<ProcCoro>(crt, ProcCoro.TimeoutKill { f: proc_timeout_kill_coro { crt: crt, done: k_done } });
    let kv, kok = baguio::recv_blocking_raw(k_done);
    assert(kok && kv == 1);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    baguio::coro_close(crt, ctids);
    baguio::destroy(w_done);
    baguio::destroy(r_done);
    baguio::destroy(k_done);

    // --- Part 2 on Runtime ---
    let rt = baguio::runtime_new(2);
    let tids = baguio::start_workers(rt, rt_proc_worker);
    let rt_done = baguio::channel_new(rt, 2);

    let h = baguio::spawn<RtProcState>(rt, RtProcState { done_ch: rt_done, .. });
    let lcnt, lok = baguio::recv_blocking_raw(rt_done);
    assert(lok && lcnt == 2);
    let code, jok = baguio::join_take_raw(h);
    assert(jok && code == 0);
    assert(baguio::io_active_count(rt) == 0);

    baguio::destroy(rt_done);
    baguio::close(rt, tids);

    print("PASS test_process: stream_64k_exit42=ok env_cwd_bufreader=ok select_kill_on_drop=ok io_leaks=0\n");
}
