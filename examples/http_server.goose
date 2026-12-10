// Example: Multi-core HTTP/1.1 Keep-Alive Server using Goose `coro fn`,
// `BufReader` (`read_line`), `BufWriter` (`write` + `flush`), and graceful
// `CancellationToken` shutdown.
//
// Runs a self-contained concurrent HTTP/1.1 benchmark (32 clients x 50 keep-alive
// requests = 1,600 HTTP requests) on localhost and prints requests/sec.
import std;
import baguio from "..";

coro fn http_connection(stream: baguio::TcpStream) -> i64
    yield baguio::Wait resume baguio::Event
{
    baguio::set_nodelay(stream, true);
    let reader = baguio::buf_reader_new(stream, 4096);
    let writer = baguio::buf_writer_new(stream, 4096);
    var served: i64 = 0;

    loop {
        // 1. Read HTTP request line (e.g. "GET /ping HTTP/1.1\r\n").
        var req_kind: i64 = 0; // 0 = EOF/err, 1 = /ping, 2 = /
        loop {
            var n: i64 = 0;
            {
                var line: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, line);
                if n > 0 {
                    // Check if request line starts with "GET /ping"
                    if line.len >= 9 && line[5] == 112 && line[6] == 105 && line[7] == 110 && line[8] == 103 {
                        req_kind = 1;
                    } else {
                        req_kind = 2;
                    }
                }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let ev = yield baguio::wait_readable(stream);
                if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled { break; }
                continue;
            }
            if n <= 0 { req_kind = 0; }
            break;
        }
        if req_kind == 0 { break; }

        // 2. Drain HTTP headers until empty line ("\r\n" or "\n").
        var headers_ok = true;
        var close_after = false;
        loop {
            var n: i64 = 0;
            var done_hdrs = false;
            {
                var hline: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, hline);
                if n > 0 {
                    if n == 1 || (n == 2 && hline[0] == 13 && hline[1] == 10) {
                        done_hdrs = true;
                    } else if hline.len >= 17 && hline[0] == 67 && hline[1] == 111 &&
                              hline[12] == 99 && hline[13] == 108 && hline[14] == 111 {
                        // "Connection: close"
                        close_after = true;
                    }
                }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let ev = yield baguio::wait_readable(stream);
                if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled {
                    headers_ok = false;
                    break;
                }
                continue;
            }
            if n <= 0 {
                headers_ok = false;
                break;
            }
            if done_hdrs { break; }
        }
        if !headers_ok { break; }

        // 3. Write HTTP/1.1 200 OK response via BufWriter and flush.
        if req_kind == 1 {
            let _ = baguio::buf_writer_write(writer,
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\npong");
        } else {
            let _ = baguio::buf_writer_write(writer,
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 13\r\nConnection: keep-alive\r\n\r\nhello baguio!");
        }
        var flush_ok = true;
        while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
            let ev = yield baguio::wait_writable(stream);
            if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled {
                flush_ok = false;
                break;
            }
        }
        if !flush_ok { break; }
        served++;
        if close_after { break; }
    }

    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::shutdown_write(stream);
    baguio::close(stream);
    return served;
}

coro fn http_bench_client(crt: baguio::CoroRuntime, port: i64, reqs: i64, done: baguio::UnboundedChannel) -> i64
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
    baguio::set_nodelay(stream, true);

    let reader = baguio::buf_reader_new(stream, 4096);
    let writer = baguio::buf_writer_new(stream, 4096);
    var ok_reqs: i64 = 0;

    while ok_reqs < reqs {
        let _ = baguio::buf_writer_write(writer,
            "GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
        while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_writable(stream);
        }

        // Read status line & verify "HTTP/1.1 200 OK"
        loop {
            var n: i64 = 0;
            {
                var status: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, status);
                if n > 0 {
                    // Check '2', '0', '0' at indices 9, 10, 11
                    assert(status.len >= 12 && status[9] == 50 && status[10] == 48 && status[11] == 48);
                }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let _ = yield baguio::wait_readable(stream);
                continue;
            }
            assert(n > 0);
            break;
        }

        // Drain response headers until "\r\n"
        loop {
            var n: i64 = 0;
            var empty = false;
            {
                var h: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, h);
                if n == 2 && h[0] == 13 && h[1] == 10 { empty = true; }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let _ = yield baguio::wait_readable(stream);
                continue;
            }
            assert(n > 0);
            if empty { break; }
        }

        // Read exact 4-byte body ("pong")
        loop {
            var n: i64 = 0;
            {
                var body: u8[>..] = [];
                n = baguio::buf_reader_try_read_exact(reader, 4, body);
                if n == 4 {
                    assert(body[0] == 112 && body[1] == 111 && body[2] == 110 && body[3] == 103);
                }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let _ = yield baguio::wait_readable(stream);
                continue;
            }
            assert(n == 4);
            break;
        }
        ok_reqs++;
    }

    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::shutdown_write(stream);
    baguio::close(stream);
    baguio::send_raw(done, ok_reqs);
    return ok_reqs;
}

struct HttpAccept {
    crt: baguio::CoroRuntime,
    listener: baguio::TcpListener,
    cancel: baguio::CancellationToken,
}

enum HttpCoro {
    Accept { s: HttpAccept },
    Conn   { f: http_connection },
    Client { f: http_bench_client },
}

fn step_http(frame: HttpCoro&, ev: baguio::Event) -> baguio::PollStep {
    match frame {
        Accept a => {
            let s = a.s;
            if baguio::is_cancelled(s.cancel) {
                baguio::close(s.listener);
                return baguio::PollStep { wait: baguio::wait_yield(), suspended: false };
            }
            loop {
                let stream, st = baguio::try_accept(s.listener);
                if st == 0 {
                    baguio::coro_spawn<HttpCoro>(s.crt, HttpCoro.Conn {
                        f: http_connection { stream: stream },
                    });
                } else if st == baguio::IO_WOULD_BLOCK {
                    var spec = baguio::select_new();
                    baguio::on_readable(spec, s.listener);
                    baguio::on_cancel(spec, s.cancel);
                    frame = HttpCoro.Accept { s: s };
                    return baguio::PollStep { wait: baguio::wait_select(spec), suspended: true };
                } else {
                    break;
                }
            }
            baguio::close(s.listener);
            return baguio::PollStep { wait: baguio::wait_yield(), suspended: false };
        },
        Conn b   => { var f = b.f; let st = baguio::poll_coro(f, ev); frame = HttpCoro.Conn { f: f }; return st; },
        Client c => { var f = c.f; let st = baguio::poll_coro(f, ev); frame = HttpCoro.Client { f: f }; return st; },
    }
}

thread_fn http_worker(rt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<HttpCoro>(rt, wid, step_http);
}

fn main() {
    let workers = 4;
    let clients: i64 = 32;
    let reqs_per_client: i64 = 50;

    let crt = baguio::coro_runtime_new(workers);
    let tids = baguio::coro_start_workers(crt, http_worker);

    let listener = baguio::tcp_bind(crt, "127.0.0.1", 0, 1024);
    assert(baguio::is_valid(listener));
    let port = baguio::local_port(listener);
    let cancel = baguio::cancel_token_new();
    let done = baguio::unbounded_channel_new();

    baguio::coro_spawn<HttpCoro>(crt, HttpCoro.Accept {
        s: HttpAccept { crt: crt, listener: listener, cancel: cancel },
    });

    let t0 = baguio::now_ns();
    for _ in clients {
        baguio::coro_spawn<HttpCoro>(crt, HttpCoro.Client {
            f: http_bench_client { crt: crt, port: port, reqs: reqs_per_client, done: done },
        });
    }

    var total_reqs: i64 = 0;
    for _ in clients {
        let n, ok = baguio::recv_blocking_raw(done);
        assert(ok);
        total_reqs += n;
    }
    let elapsed_ns = baguio::now_ns() - t0;
    let elapsed_ms = if elapsed_ns >= baguio::NS_PER_MS { elapsed_ns / baguio::NS_PER_MS } else { 1 };
    let rps = (total_reqs * baguio::NS_PER_SEC) / (if elapsed_ns > 0 { elapsed_ns } else { 1 });

    baguio::cancel(cancel);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    baguio::destroy(cancel);
    baguio::destroy(done);
    baguio::coro_close(crt, tids[..]);

    print("http_server: port=", port,
          " workers=", workers,
          " clients=", clients,
          " requests=", total_reqs,
          " elapsed_ms=", elapsed_ms,
          " req/s=", rps);
}
