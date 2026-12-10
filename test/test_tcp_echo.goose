// Test: Phase 5 Async I/O Reactor, TCP, Buffered I/O & Unix Domain Sockets:
//   1. CoroRuntime (4 workers): 500 concurrent TCP echo connections with half-close
//      (`shutdown_write`), large 64 KB backpressure payloads exercising `wait_writable`,
//      IoCopier streaming, and strict `io_active_count == 0` leak check.
//   2. CoroRuntime: BufReader (`read_line` + `read_exact`), BufWriter (`write` + `flush`),
//      and `Select` racing `on_readable(TcpStream)` against `on_timeout_ms`.
//   3. Runtime (4 workers): task-based TCP echo server + 24 concurrent client tasks,
//      `Select` I/O timeout, Unix domain socket (`UnixListener` / `UnixStream`),
//      and `metrics.io_registrations == 0` leak verification.
import std;
import baguio from "..";

// ============================================================================
// Part 1 & 2: CoroRuntime TCP Echo (500 concurrent clients), BufReader/BufWriter,
//             and Select(TcpStream, Timeout)
// ============================================================================

coro fn tcp_echo_conn_coro(stream: baguio::TcpStream, done_ch: baguio::UnboundedChannel) -> i64
    yield baguio::Wait resume baguio::Event
{
    baguio::set_nodelay(stream, true);
    let io = baguio::as_io(stream);
    let copier = baguio::io_copier_new(io, io, 16384);
    var total: i64 = 0;
    loop {
        let st = baguio::io_copier_step(copier);
        if st == baguio::IO_COPY_DONE {
            total = baguio::io_copier_total(copier);
            break;
        }
        if st == baguio::IO_COPY_WAIT_READ {
            let ev = yield baguio::wait_readable(stream);
            if ev == baguio::Event.Cancelled { break; }
        } else if st == baguio::IO_COPY_WAIT_WRITE {
            let ev = yield baguio::wait_writable(stream);
            if ev == baguio::Event.Cancelled { break; }
        } else {
            break;
        }
    }
    baguio::io_copier_destroy(copier);
    baguio::shutdown_write(stream);
    baguio::close(stream);
    baguio::send_raw(done_ch, total);
    return total;
}

coro fn tcp_echo_client_coro(crt: baguio::CoroRuntime, port: i64, client_id: i64,
                             payload_len: i64, done_ch: baguio::UnboundedChannel) -> i64
    yield baguio::Wait resume baguio::Event
{
    let stream, cst = baguio::tcp_connect(crt, "127.0.0.1", port);
    assert(baguio::is_valid(stream));
    if cst == 0 {
        loop {
            let _ = yield baguio::wait_writable(stream);
            let fst = baguio::tcp_finish_connect(stream);
            if fst == 1 { break; }
            assert(fst == 0);
        }
    } else {
        assert(cst == 1);
    }
    baguio::set_nodelay(stream, true);

    // Interleave writing `payload_len` bytes and reading echoed bytes so even
    // large 64 KB payloads never deadlock TCP socket buffers on loopback!
    let writer = baguio::buf_writer_new(stream, 4096);
    var sent: i64 = 0;
    var received: i64 = 0;
    var expected_sum: i64 = 0;
    var actual_sum: i64 = 0;
    var half_closed = false;

    loop {
        // 1. Feed chunks into BufWriter and flush non-blocking.
        var write_blocked = false;
        while sent < payload_len {
            let rem = payload_len - sent;
            let chunk = if rem < 4096 { rem } else { 4096 };
            var wrc: i64 = 0;
            {
                var tmp: u8[>..] = [];
                var i: i64 = 0;
                while i < chunk {
                    let b = ((client_id * 31 + sent + i) % 251) as u8;
                    tmp.push(b);
                    expected_sum += b;
                    i++;
                }
                wrc = baguio::buf_writer_write(writer, tmp[..]);
            }
            sent += chunk;
            if wrc == baguio::IO_WOULD_BLOCK {
                write_blocked = true;
                break;
            }
            assert(wrc == 0);
        }

        if !half_closed && sent >= payload_len {
            let frc = baguio::buf_writer_try_flush(writer);
            if frc == 0 {
                baguio::shutdown_write(stream);
                half_closed = true;
            } else if frc == baguio::IO_WOULD_BLOCK {
                write_blocked = true;
            } else {
                assert(false);
            }
        }

        // 2. Drain any echoed bytes currently available.
        var read_blocked = false;
        var read_eof = false;
        loop {
            var rn: i64 = 0;
            {
                var rbuf: u8[>..] = [];
                rn = baguio::try_read(stream, rbuf, 16384);
                if rn > 0 {
                    var i: i64 = 0;
                    while i < rbuf.len {
                        actual_sum += rbuf[i];
                        i++;
                    }
                    received += rn;
                }
            }
            if rn == 0 {
                read_eof = true;
                break;
            }
            if rn == baguio::IO_WOULD_BLOCK {
                read_blocked = true;
                break;
            }
            assert(rn > 0);
        }

        if half_closed && read_eof {
            break;
        }

        // 3. Wait on whichever readiness direction(s) are needed!
        if !half_closed && write_blocked && read_blocked {
            var spec = baguio::select_new();
            baguio::on_readable(spec, stream);
            baguio::on_writable(spec, stream);
            let _ = yield baguio::wait_select(spec);
        } else if !half_closed && write_blocked {
            let _ = yield baguio::wait_writable(stream);
        } else if read_blocked {
            let _ = yield baguio::wait_readable(stream);
        }
    }

    baguio::buf_writer_destroy(writer);
    baguio::close(stream);
    assert(received == payload_len);
    assert(actual_sum == expected_sum);
    baguio::send_raw(done_ch, received);
    return received;
}

struct TcpAcceptState {
    crt: baguio::CoroRuntime,
    listener: baguio::TcpListener,
    expected_conns: i64,
    accepted: i64 = 0,
    srv_done: baguio::UnboundedChannel,
}

// Part 2: BufReader (read_line + read_exact) & BufWriter framed protocol
coro fn framed_server_coro(listener: baguio::TcpListener, done_ch: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var stream = baguio::TcpStream { .. };
    loop {
        let s, st = baguio::try_accept(listener);
        if st == 0 { stream = s; break; }
        assert(st == baguio::IO_WOULD_BLOCK);
        let _ = yield baguio::wait_accept(listener);
    }
    baguio::close(listener);

    let reader = baguio::buf_reader_new(stream, 256);
    let writer = baguio::buf_writer_new(stream, 256);

    // Read 3 lines via buf_reader_try_read_line and echo them via BufWriter.
    var lines: i64 = 0;
    while lines < 3 {
        var n: i64 = 0;
        {
            var line: u8[>..] = [];
            n = baguio::buf_reader_try_read_line(reader, line);
            if n > 0 {
                assert(line[line.len - 1] == 10);
                let _ = baguio::buf_writer_write(writer, line[..]);
            }
        }
        if n == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_readable(stream);
            continue;
        }
        assert(n > 0);
        lines++;
    }

    // Read exact 1024-byte binary block via buf_reader_try_read_exact.
    loop {
        var n: i64 = 0;
        {
            var blk: u8[>..] = [];
            n = baguio::buf_reader_try_read_exact(reader, 1024, blk);
            if n == 1024 {
                let _ = baguio::buf_writer_write(writer, blk[..]);
            }
        }
        if n == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_readable(stream);
            continue;
        }
        assert(n == 1024);
        break;
    }

    // Flush everything and close.
    while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
        let _ = yield baguio::wait_writable(stream);
    }
    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::shutdown_write(stream);
    baguio::close(stream);
    baguio::send_blocking_raw(done_ch, 1);
    return 1;
}

coro fn framed_client_coro(crt: baguio::CoroRuntime, port: i64, done_ch: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    let stream, cst = baguio::tcp_connect(crt, "127.0.0.1", port);
    assert(baguio::is_valid(stream));
    if cst == 0 {
        loop {
            let _ = yield baguio::wait_writable(stream);
            let fst = baguio::tcp_finish_connect(stream);
            if fst == 1 { break; }
            assert(fst == 0);
        }
    }

    let reader = baguio::buf_reader_new(stream, 128);
    let writer = baguio::buf_writer_new(stream, 128);

    let _ = baguio::buf_writer_write(writer, "alpha-line\n");
    let _ = baguio::buf_writer_write(writer, "beta-second-line\n");
    let _ = baguio::buf_writer_write(writer, "gamma-third-line\n");
    {
        var blk: u8[>..] = [];
        var i: i64 = 0;
        while i < 1024 {
            blk.push(((i * 7 + 13) % 256) as u8);
            i++;
        }
        let _ = baguio::buf_writer_write(writer, blk[..]);
    }
    while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
        let _ = yield baguio::wait_writable(stream);
    }

    // Verify all 3 echoed lines + exact 1024-byte block.
    var got_lines: i64 = 0;
    var line_bytes: i64 = 0;
    while got_lines < 3 {
        var n: i64 = 0;
        {
            var line: u8[>..] = [];
            n = baguio::buf_reader_try_read_line(reader, line);
            if n > 0 { line_bytes += n; }
        }
        if n == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_readable(stream);
            continue;
        }
        assert(n > 0);
        got_lines++;
    }
    assert(line_bytes == 11 + 17 + 17);

    var block_ok = false;
    loop {
        var n: i64 = 0;
        {
            var blk: u8[>..] = [];
            n = baguio::buf_reader_try_read_exact(reader, 1024, blk);
            if n == 1024 {
                var ok = true;
                var i: i64 = 0;
                while i < 1024 {
                    if blk[i] != (((i * 7 + 13) % 256) as u8) { ok = false; break; }
                    i++;
                }
                block_ok = ok;
            }
        }
        if n == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_readable(stream);
            continue;
        }
        assert(n == 1024);
        break;
    }
    assert(block_ok);

    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::close(stream);
    baguio::send_blocking_raw(done_ch, 2);
    return 2;
}

coro fn coro_io_select_timeout(stream: baguio::TcpStream, out_ch: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    // Drain initial optimistic readability bit if any before waiting.
    {
        var tmp: u8[>..] = [];
        let rn = baguio::try_read(stream, tmp, 64);
        assert(rn == baguio::IO_WOULD_BLOCK);
    }
    var spec = baguio::select_new();
    baguio::on_readable(spec, stream);
    baguio::on_timeout_ms(spec, 25);
    let ev = yield baguio::wait_select(spec);
    match ev {
        Selected s => {
            let code = s.branch * 1000 + s.reason;
            baguio::send_blocking_raw(out_ch, code);
            return code;
        },
        _ => {
            baguio::send_blocking_raw(out_ch, -1);
            return -1;
        },
    }
}

enum TcpCoro {
    Accept       { s: TcpAcceptState },
    EchoConn     { f: tcp_echo_conn_coro },
    EchoClient   { f: tcp_echo_client_coro },
    FramedSrv    { f: framed_server_coro },
    FramedCli    { f: framed_client_coro },
    SelectTimeout { f: coro_io_select_timeout },
}

fn step_tcp_coro(frame: TcpCoro&, ev: baguio::Event) -> baguio::PollStep {
    match frame {
        Accept a => {
            var s = a.s;
            if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled {
                baguio::close(s.listener);
                return baguio::PollStep { wait: baguio::wait_yield(), suspended: false };
            }
            while s.accepted < s.expected_conns {
                let stream, st = baguio::try_accept(s.listener);
                if st == 0 {
                    s.accepted++;
                    baguio::coro_spawn<TcpCoro>(s.crt, TcpCoro.EchoConn {
                        f: tcp_echo_conn_coro { stream: stream, done_ch: s.srv_done },
                    });
                } else if st == baguio::IO_WOULD_BLOCK {
                    frame = TcpCoro.Accept { s: s };
                    return baguio::PollStep { wait: baguio::wait_accept(s.listener), suspended: true };
                } else {
                    break;
                }
            }
            baguio::close(s.listener);
            return baguio::PollStep { wait: baguio::wait_yield(), suspended: false };
        },
        EchoConn b      => { var f = b.f; let st = baguio::poll_coro(f, ev); frame = TcpCoro.EchoConn { f: f }; return st; },
        EchoClient c    => { var f = c.f; let st = baguio::poll_coro(f, ev); frame = TcpCoro.EchoClient { f: f }; return st; },
        FramedSrv d     => { var f = d.f; let st = baguio::poll_coro(f, ev); frame = TcpCoro.FramedSrv { f: f }; return st; },
        FramedCli e     => { var f = e.f; let st = baguio::poll_coro(f, ev); frame = TcpCoro.FramedCli { f: f }; return st; },
        SelectTimeout g => { var f = g.f; let st = baguio::poll_coro(f, ev); frame = TcpCoro.SelectTimeout { f: f }; return st; },
    }
}

thread_fn tcp_coro_worker(rt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<TcpCoro>(rt, wid, step_tcp_coro);
}

// ============================================================================
// Part 3: Runtime Task-Based TCP Echo + Select + Unix Domain Sockets
// ============================================================================

enum RtNetTask {
    TcpAccept {
        listener: baguio::TcpListener,
        accepted: i64,
        total: i64,
    },
    TcpEchoConn {
        stream: baguio::TcpStream,
        copier: baguio::IoCopier,
    },
    TcpClient {
        stream: baguio::TcpStream,
        connected: bool,
        sent: bool,
        client_id: i64,
        received: i64,
    },
    RtSelectTimeout {
        stream: baguio::TcpStream,
        parked: bool,
    },
    UnixAcceptEcho {
        listener: baguio::UnixListener,
        stream: baguio::UnixStream,
        accepted: bool,
        copier: baguio::IoCopier,
    },
    UnixClient {
        stream: baguio::UnixStream,
        connected: bool,
        sent: bool,
        received: i64,
    },
}

fn handle_rt_net(ctx: baguio::WorkerContext, task: RtNetTask) {
    match task {
        TcpAccept t => {
            var acc = t.accepted;
            while acc < t.total {
                let s, st = baguio::try_accept(t.listener);
                if st == 0 {
                    acc++;
                    let io = baguio::as_io(s);
                    let cp = baguio::io_copier_new(io, io, 4096);
                    baguio::spawn_detached<RtNetTask>(ctx, RtNetTask.TcpEchoConn {
                        stream: s, copier: cp,
                    });
                } else if st == baguio::IO_WOULD_BLOCK {
                    if baguio::watch_accept(t.listener, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.TcpAccept {
                            listener: t.listener, accepted: acc, total: t.total,
                        });
                        return;
                    }
                } else {
                    break;
                }
            }
            baguio::close(t.listener);
            baguio::complete_raw(ctx, acc);
        },
        TcpEchoConn t => {
            loop {
                let st = baguio::io_copier_step(t.copier);
                if st == baguio::IO_COPY_DONE {
                    let tot = baguio::io_copier_total(t.copier);
                    baguio::io_copier_destroy(t.copier);
                    baguio::shutdown_write(t.stream);
                    baguio::close(t.stream);
                    baguio::complete_raw(ctx, tot);
                    return;
                } else if st == baguio::IO_COPY_WAIT_READ {
                    if baguio::watch_readable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.TcpEchoConn {
                            stream: t.stream, copier: t.copier,
                        });
                        return;
                    }
                } else if st == baguio::IO_COPY_WAIT_WRITE {
                    if baguio::watch_writable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.TcpEchoConn {
                            stream: t.stream, copier: t.copier,
                        });
                        return;
                    }
                } else {
                    baguio::io_copier_destroy(t.copier);
                    baguio::close(t.stream);
                    baguio::complete_raw(ctx, -1);
                    return;
                }
            }
        },
        TcpClient t => {
            var connected = t.connected;
            var sent = t.sent;
            var received = t.received;

            if !connected {
                let fst = baguio::tcp_finish_connect(t.stream);
                if fst == 0 {
                    if baguio::watch_writable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.TcpClient {
                            stream: t.stream, connected: false, sent: false,
                            client_id: t.client_id, received: 0,
                        });
                        return;
                    }
                    baguio::yield_task<RtNetTask>(ctx, RtNetTask.TcpClient {
                        stream: t.stream, connected: false, sent: false,
                        client_id: t.client_id, received: 0,
                    });
                    return;
                }
                assert(fst == 1);
                connected = true;
            }

            if !sent {
                let wn = baguio::try_write(t.stream, "hello-baguio-runtime-tcp-echo!");
                if wn == baguio::IO_WOULD_BLOCK {
                    if baguio::watch_writable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.TcpClient {
                            stream: t.stream, connected: true, sent: false,
                            client_id: t.client_id, received: 0,
                        });
                        return;
                    }
                }
                assert(wn == 30);
                baguio::shutdown_write(t.stream);
                sent = true;
            }

            loop {
                var rbuf: u8[>..] = [];
                let rn = baguio::try_read(t.stream, rbuf, 1024);
                if rn > 0 {
                    received += rn;
                } else if rn == 0 {
                    baguio::close(t.stream);
                    baguio::complete_raw(ctx, received);
                    return;
                } else if rn == baguio::IO_WOULD_BLOCK {
                    if baguio::watch_readable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.TcpClient {
                            stream: t.stream, connected: true, sent: true,
                            client_id: t.client_id, received: received,
                        });
                        return;
                    }
                } else {
                    baguio::close(t.stream);
                    baguio::complete_raw(ctx, -1);
                    return;
                }
            }
        },
        RtSelectTimeout t => {
            if !t.parked {
                var tmp: u8[>..] = [];
                let rn = baguio::try_read(t.stream, tmp, 64);
                assert(rn == baguio::IO_WOULD_BLOCK);
                var spec = baguio::select_new(ctx);
                baguio::on_readable(spec, t.stream);
                baguio::on_timeout_ms(spec, 25);
                let b, r = baguio::watch_select(spec, ctx);
                if b >= 0 {
                    baguio::complete_raw(ctx, b * 1000 + r);
                    return;
                }
                baguio::park<RtNetTask>(ctx, RtNetTask.RtSelectTimeout {
                    stream: t.stream, parked: true,
                });
                return;
            }
            let b = baguio::select_branch(ctx);
            let r = baguio::select_reason(ctx);
            baguio::complete_raw(ctx, b * 1000 + r);
        },
        UnixAcceptEcho t => {
            var accepted = t.accepted;
            var stream = t.stream;
            var copier = t.copier;
            if !accepted {
                loop {
                    let s, st = baguio::try_accept(t.listener);
                    if st == 0 {
                        stream = s;
                        let io = baguio::as_io(s);
                        copier = baguio::io_copier_new(io, io, 4096);
                        accepted = true;
                        baguio::close(t.listener);
                        break;
                    } else if st == baguio::IO_WOULD_BLOCK {
                        if baguio::watch_accept(t.listener, ctx) {
                            baguio::park<RtNetTask>(ctx, RtNetTask.UnixAcceptEcho {
                                listener: t.listener, stream: stream, accepted: false, copier: copier,
                            });
                            return;
                        }
                    } else {
                        baguio::close(t.listener);
                        baguio::complete_raw(ctx, -1);
                        return;
                    }
                }
            }
            loop {
                let st = baguio::io_copier_step(copier);
                if st == baguio::IO_COPY_DONE {
                    let tot = baguio::io_copier_total(copier);
                    baguio::io_copier_destroy(copier);
                    baguio::shutdown_write(stream);
                    baguio::close(stream);
                    baguio::complete_raw(ctx, tot);
                    return;
                } else if st == baguio::IO_COPY_WAIT_READ {
                    if baguio::watch_readable(stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.UnixAcceptEcho {
                            listener: t.listener, stream: stream, accepted: true, copier: copier,
                        });
                        return;
                    }
                } else if st == baguio::IO_COPY_WAIT_WRITE {
                    if baguio::watch_writable(stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.UnixAcceptEcho {
                            listener: t.listener, stream: stream, accepted: true, copier: copier,
                        });
                        return;
                    }
                } else {
                    baguio::io_copier_destroy(copier);
                    baguio::close(stream);
                    baguio::complete_raw(ctx, -1);
                    return;
                }
            }
        },
        UnixClient t => {
            var connected = t.connected;
            var sent = t.sent;
            var received = t.received;
            if !connected {
                let fst = baguio::unix_finish_connect(t.stream);
                if fst == 0 {
                    if baguio::watch_writable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.UnixClient {
                            stream: t.stream, connected: false, sent: false, received: 0,
                        });
                        return;
                    }
                }
                assert(fst == 1);
                connected = true;
            }
            if !sent {
                let wn = baguio::try_write(t.stream, "baguio-unix-domain-socket-ok!");
                assert(wn == 29);
                baguio::shutdown_write(t.stream);
                sent = true;
            }
            loop {
                var rbuf: u8[>..] = [];
                let rn = baguio::try_read(t.stream, rbuf, 1024);
                if rn > 0 {
                    received += rn;
                } else if rn == 0 {
                    baguio::close(t.stream);
                    baguio::complete_raw(ctx, received);
                    return;
                } else if rn == baguio::IO_WOULD_BLOCK {
                    if baguio::watch_readable(t.stream, ctx) {
                        baguio::park<RtNetTask>(ctx, RtNetTask.UnixClient {
                            stream: t.stream, connected: true, sent: true, received: received,
                        });
                        return;
                    }
                } else {
                    baguio::close(t.stream);
                    baguio::complete_raw(ctx, -1);
                    return;
                }
            }
        },
    }
}

thread_fn rt_net_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_worker<RtNetTask>(rt, wid) { ctx, task =>
        handle_rt_net(ctx, task);
    };
}

fn main() {
    let t0 = baguio::now_ns();

    // ========================================================================
    // Part 1: 500 concurrent TCP echo connections on CoroRuntime (4 workers)
    //         including 32 x 64 KB backpressure connections + half-close
    // ========================================================================
    let crt = baguio::coro_runtime_new(4);
    let cworkers = baguio::coro_start_workers(crt, tcp_coro_worker);

    let listener = baguio::tcp_bind(crt, "127.0.0.1", 0, 1024);
    assert(baguio::is_valid(listener));
    let port = baguio::local_port(listener);
    assert(port > 0);

    let num_conns: i64 = 500;
    let srv_done = baguio::unbounded_channel_new();
    let cli_done = baguio::unbounded_channel_new();

    baguio::coro_spawn<TcpCoro>(crt, TcpCoro.Accept {
        s: TcpAcceptState {
            crt: crt, listener: listener, expected_conns: num_conns, accepted: 0, srv_done: srv_done,
        },
    });

    var expected_total_bytes: i64 = 0;
    for i in num_conns {
        // Every 16th connection sends 64 KB to saturate loopback send buffers & test backpressure.
        let plen: i64 = if (i % 16) == 0 { 65536 } else { 512 + (i % 7) * 128 };
        expected_total_bytes += plen;
        baguio::coro_spawn<TcpCoro>(crt, TcpCoro.EchoClient {
            f: tcp_echo_client_coro {
                crt: crt, port: port, client_id: i, payload_len: plen, done_ch: cli_done,
            },
        });
    }

    var cli_bytes: i64 = 0;
    var srv_bytes: i64 = 0;
    for _ in num_conns {
        let n, ok = baguio::recv_blocking_raw(cli_done);
        assert(ok);
        cli_bytes += n;
    }
    for _ in num_conns {
        let n, ok = baguio::recv_blocking_raw(srv_done);
        assert(ok);
        srv_bytes += n;
    }
    assert(cli_bytes == expected_total_bytes);
    assert(srv_bytes == expected_total_bytes);

    baguio::coro_wait_idle(crt);
    let active_after_500 = baguio::io_active_count(crt);
    assert(active_after_500 == 0);
    let echo_ms = (baguio::now_ns() - t0) / baguio::NS_PER_MS;

    baguio::destroy(srv_done);
    baguio::destroy(cli_done);

    // ========================================================================
    // Part 2: BufReader (read_line + read_exact), BufWriter & Select timeout
    // ========================================================================
    let flistener = baguio::tcp_bind(crt, "127.0.0.1", 0);
    let fport = baguio::local_port(flistener);
    let fdone = baguio::channel_new(4);
    baguio::coro_spawn<TcpCoro>(crt, TcpCoro.FramedSrv {
        f: framed_server_coro { listener: flistener, done_ch: fdone },
    });
    baguio::coro_spawn<TcpCoro>(crt, TcpCoro.FramedCli {
        f: framed_client_coro { crt: crt, port: fport, done_ch: fdone },
    });
    let f1, s1 = baguio::recv_blocking_raw(fdone);
    let f2, s2 = baguio::recv_blocking_raw(fdone);
    assert(s1 && s2);
    assert(f1 + f2 == 3);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    // Select racing idle TcpStream readability vs 25 ms timeout
    let slistener = baguio::tcp_bind(crt, "127.0.0.1", 0);
    let sport = baguio::local_port(slistener);
    let scli, scst = baguio::tcp_connect(crt, "127.0.0.1", sport);
    assert(baguio::is_valid(scli) && scst >= 0);
    let sout = baguio::channel_new(2);
    baguio::coro_spawn<TcpCoro>(crt, TcpCoro.SelectTimeout {
        f: coro_io_select_timeout { stream: scli, out_ch: sout },
    });
    let scode, sst = baguio::recv_blocking_raw(sout);
    assert(sst);
    assert(scode == 1 * 1000 + baguio::WAKE_TIMEOUT);
    baguio::close(scli);
    baguio::close(slistener);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    baguio::destroy(fdone);
    baguio::destroy(sout);
    baguio::coro_close(crt, cworkers[..]);

    // ========================================================================
    // Part 3: Runtime (4 workers) TCP echo + Select timeout + Unix sockets
    // ========================================================================
    let rt = baguio::runtime_new(4);
    let rworkers = baguio::start_workers(rt, rt_net_worker);

    let rlistener = baguio::tcp_bind(rt, "127.0.0.1", 0);
    let rport = baguio::local_port(rlistener);
    let rt_clients: i64 = 24;

    let h_accept = baguio::spawn<RtNetTask>(rt, RtNetTask.TcpAccept {
        listener: rlistener, accepted: 0, total: rt_clients,
    });

    var client_handles: baguio::JoinHandle[>..] = [];
    for i in rt_clients {
        let cs, st = baguio::tcp_connect(rt, "127.0.0.1", rport);
        assert(baguio::is_valid(cs) && st >= 0);
        client_handles.push(baguio::spawn<RtNetTask>(rt, RtNetTask.TcpClient {
            stream: cs, connected: (st == 1), sent: false, client_id: i, received: 0,
        }));
    }
    let vals, all_ok = baguio::join_all_raw(client_handles[..]);
    assert(all_ok && vals.len == rt_clients);
    for v in vals { assert(v == 30); }
    let accepted_n, acc_ok = baguio::join_take_raw(h_accept);
    assert(acc_ok && accepted_n == rt_clients);
    baguio::wait_idle(rt);

    // Runtime Select(TcpStream, Timeout)
    let rl2 = baguio::tcp_bind(rt, "127.0.0.1", 0);
    let rp2 = baguio::local_port(rl2);
    let rc2, rc2_st = baguio::tcp_connect(rt, "127.0.0.1", rp2);
    assert(baguio::is_valid(rc2) && rc2_st >= 0);
    let h_sel = baguio::spawn<RtNetTask>(rt, RtNetTask.RtSelectTimeout {
        stream: rc2, parked: false,
    });
    let rsel_code, rsel_ok = baguio::join_take_raw(h_sel);
    assert(rsel_ok && rsel_code == 1 * 1000 + baguio::WAKE_TIMEOUT);
    baguio::close(rc2);
    baguio::close(rl2);

    // Unix domain socket (UnixListener + UnixStream)
    let sock_path = "/tmp/baguio_phase5_test.sock";
    let ulistener = baguio::unix_bind(rt, sock_path);
    assert(baguio::is_valid(ulistener));
    let h_usrv = baguio::spawn<RtNetTask>(rt, RtNetTask.UnixAcceptEcho {
        listener: ulistener,
        stream: baguio::UnixStream { .. },
        accepted: false,
        copier: baguio::IoCopier { src: baguio::IoReg { .. }, dst: baguio::IoReg { .. }, handle: 0 },
    });
    let ucli, ust = baguio::unix_connect(rt, sock_path);
    assert(baguio::is_valid(ucli) && ust >= 0);
    let h_ucli = baguio::spawn<RtNetTask>(rt, RtNetTask.UnixClient {
        stream: ucli, connected: (ust == 1), sent: false, received: 0,
    });
    let ucli_n, ucli_ok = baguio::join_take_raw(h_ucli);
    let usrv_n, usrv_ok = baguio::join_take_raw(h_usrv);
    assert(ucli_ok && usrv_ok && ucli_n == 29 && usrv_n == 29);

    baguio::wait_idle(rt);
    let m = baguio::metrics(rt);
    assert(m.io_registrations == 0);
    assert(baguio::io_active_count(rt) == 0);

    baguio::close(rt, rworkers[..]);

    print("PASS test_tcp_echo: coro_500_conns_bytes=", expected_total_bytes,
          " coro_500_ms=", echo_ms,
          " framed_buf_io=ok rt_24_conns=ok unix_sock=ok io_leaks=0");
}
