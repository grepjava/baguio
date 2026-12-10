// Benchmark: Comprehensive Tokio-Parity Benchmark Suite for baguio
// Measures:
//   1. Raw task spawn throughput (1 worker vs 4 workers + work-stealing + poll histogram)
//   2. Ping-pong bounded channel round-trip latency (20,000 hops)
//   3. Hierarchical timing wheel churn (50,000 insert + cancel ops/sec)
//   4. Multi-core HTTP/1.1 keep-alive RPS (32 concurrent clients x 100 reqs = 3,200 reqs)
import std;
import baguio from "..";

// ============================================================================
// 1. Raw Spawn & Work-Stealing Benchmark
// ============================================================================

const TAG_FAN: u64  = 1;
const TAG_WORK: u64 = 2;
const TAG_PING: u64 = 3;
const TAG_PONG: u64 = 4;

fn bench_raw_step(ctx: baguio::WorkerContext) {
    if ctx.tag == TAG_FAN {
        let n = ctx.arg0;
        for i in n {
            let _ = baguio::spawn_detached_raw(ctx, TAG_WORK, i, i + 1);
        }
        baguio::complete_raw(ctx, n);
        return;
    }
    if ctx.tag == TAG_WORK {
        baguio::complete_raw(ctx, ctx.arg0 + ctx.arg1);
        return;
    }
    if ctx.tag == TAG_PING {
        // arg0 = tx handle, arg1 = rx handle (packed remaining hops via channel value)
        let tx = baguio::Channel { handle: (ctx.arg0 as u64) };
        let rx = baguio::Channel { handle: (ctx.arg1 as u64) };
        loop {
            let v, st = baguio::try_recv_raw(rx);
            if st == baguio::CH_OK {
                if v <= 0 {
                    baguio::complete_raw(ctx, 1);
                    return;
                }
                let _ = baguio::try_send_raw(tx, v - 1);
                continue;
            }
            if st == baguio::CH_CLOSED {
                baguio::complete_raw(ctx, 1);
                return;
            }
            if baguio::watch_recv(rx, ctx) {
                baguio::park_raw(ctx, ctx.arg0, ctx.arg1);
                return;
            }
        }
    }
    if ctx.tag == TAG_PONG {
        let rx = baguio::Channel { handle: (ctx.arg0 as u64) };
        let tx = baguio::Channel { handle: (ctx.arg1 as u64) };
        loop {
            let v, st = baguio::try_recv_raw(rx);
            if st == baguio::CH_OK {
                let _ = baguio::try_send_raw(tx, v);
                if v <= 0 {
                    baguio::complete_raw(ctx, 1);
                    return;
                }
                continue;
            }
            if st == baguio::CH_CLOSED {
                baguio::complete_raw(ctx, 1);
                return;
            }
            if baguio::watch_recv(rx, ctx) {
                baguio::park_raw(ctx, ctx.arg0, ctx.arg1);
                return;
            }
        }
    }
    baguio::complete_raw(ctx, 0);
}

thread_fn bench_raw_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_raw_worker(rt, wid, bench_raw_step);
}

fn run_spawn_bench(workers: i64, waves: i64, fanouts: i64, per_fan: i64) -> i64 {
    let rt = baguio::runtime_new(workers);
    let tids = baguio::start_workers(rt, bench_raw_worker);
    let total = waves * fanouts * per_fan;
    let t0 = baguio::now_ns();
    for _ in waves {
        var hs: baguio::JoinHandle[>..] = [];
        for _ in fanouts {
            hs.push(baguio::spawn_raw(rt, TAG_FAN, per_fan, 0));
        }
        for h in hs {
            let _, ok = baguio::join_take_raw(h);
            assert(ok);
        }
        baguio::wait_idle(rt);
    }
    let dt_ns = baguio::now_ns() - t0;
    let tps = (total * 1000000000) / max(1, dt_ns);
    let m = baguio::metrics(rt);
    let h = baguio::poll_histogram(rt);
    print(
        "  spawn (", workers, "w): ", total, " tasks in ", dt_ns / 1000000, " ms => ",
        tps, " tasks/sec | steals=", m.tasks_stolen,
        " | slab_slots=", m.slab_slots_allocated,
        " | poll p50=", h.p50_ns, "ns p95=", h.p95_ns, "ns p99=", h.p99_ns, "ns\n"
    );
    baguio::close(rt, tids[..]);
    return tps;
}

// ============================================================================
// 4. HTTP/1.1 Keep-Alive RPS Benchmark
// ============================================================================

coro fn http_conn_coro(stream: baguio::TcpStream) -> i64
    yield baguio::Wait resume baguio::Event
{
    baguio::set_nodelay(stream, true);
    let reader = baguio::buf_reader_new(stream, 4096);
    let writer = baguio::buf_writer_new(stream, 4096);
    var served: i64 = 0;

    loop {
        var got_req = false;
        loop {
            var n: i64 = 0;
            {
                var line: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, line);
            }
            if n == baguio::IO_WOULD_BLOCK {
                let ev = yield baguio::wait_readable(stream);
                if ev == baguio::Event.Cancelled { break; }
                continue;
            }
            if n > 0 { got_req = true; }
            break;
        }
        if !got_req { break; }

        var hdr_ok = true;
        loop {
            var n: i64 = 0;
            var empty = false;
            {
                var hline: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, hline);
                if n == 1 || (n == 2 && hline[0] == 13 && hline[1] == 10) {
                    empty = true;
                }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let ev = yield baguio::wait_readable(stream);
                if ev == baguio::Event.Cancelled { hdr_ok = false; break; }
                continue;
            }
            if n <= 0 { hdr_ok = false; break; }
            if empty { break; }
        }
        if !hdr_ok { break; }

        let _ = baguio::buf_writer_write(writer,
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\npong");
        var ok = true;
        while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
            let ev = yield baguio::wait_writable(stream);
            if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled { ok = false; break; }
        }
        if !ok { break; }
        served++;
    }

    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::shutdown_write(stream);
    baguio::close(stream);
    return served;
}

struct AcceptState {
    crt: baguio::CoroRuntime,
    listener: baguio::TcpListener,
    stop: baguio::CancellationToken,
}

coro fn http_client_coro(crt: baguio::CoroRuntime, port: i64, reqs: i64, done: baguio::UnboundedChannel) -> i64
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
    baguio::set_nodelay(s, true);
    let reader = baguio::buf_reader_new(s, 4096);
    let writer = baguio::buf_writer_new(s, 4096);

    var completed: i64 = 0;
    for _ in reqs {
        let _ = baguio::buf_writer_write(writer, "GET /ping HTTP/1.1\r\nHost: localhost\r\n\r\n");
        while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_writable(s);
        }
        // Read response status + headers + empty line
        loop {
            var n: i64 = 0;
            var empty = false;
            {
                var line: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, line);
                if n == 1 || (n == 2 && line[0] == 13 && line[1] == 10) { empty = true; }
            }
            if n == baguio::IO_WOULD_BLOCK {
                let _ = yield baguio::wait_readable(s);
                continue;
            }
            if n <= 0 || empty { break; }
        }
        // Read 4-byte body ("pong")
        var body_rem: i64 = 4;
        while body_rem > 0 {
            var n: i64 = 0;
            {
                var b: u8[>..] = [];
                n = baguio::buf_reader_try_read(reader, body_rem, b);
            }
            if n == baguio::IO_WOULD_BLOCK {
                let _ = yield baguio::wait_readable(s);
                continue;
            }
            if n <= 0 { break; }
            body_rem -= n;
        }
        completed++;
    }

    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::shutdown_write(s);
    baguio::close(s);
    baguio::send_raw(done, completed);
    return completed;
}

enum HttpBenchCoro {
    Accept { s: AcceptState },
    Conn   { c: http_conn_coro },
    Client { c: http_client_coro },
}

fn step_http_bench(task: HttpBenchCoro&, ev: baguio::Event) -> baguio::PollStep {
    match task {
        Accept a => {
            let s = a.s;
            loop {
                if baguio::is_cancelled(s.stop) {
                    return baguio::PollStep { wait: baguio::Wait.YieldNow, suspended: false };
                }
                let stream, st = baguio::try_accept(s.listener);
                if st == 0 {
                    baguio::coro_spawn<HttpBenchCoro>(s.crt, HttpBenchCoro.Conn {
                        c: http_conn_coro { stream: stream },
                    });
                } else if st == baguio::IO_WOULD_BLOCK {
                    var spec = baguio::select_new();
                    baguio::on_readable(spec, s.listener);
                    baguio::on_cancel(spec, s.stop);
                    task = HttpBenchCoro.Accept { s: s };
                    return baguio::PollStep { wait: baguio::wait_select(spec), suspended: true };
                } else {
                    return baguio::PollStep { wait: baguio::Wait.YieldNow, suspended: false };
                }
            }
        },
        Conn a => {
            var c = a.c;
            let st = baguio::poll_coro(c, ev);
            task = HttpBenchCoro.Conn { c: c };
            return st;
        },
        Client a => {
            var c = a.c;
            let st = baguio::poll_coro(c, ev);
            task = HttpBenchCoro.Client { c: c };
            return st;
        },
    }
}

thread_fn http_bench_worker(crt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<HttpBenchCoro>(crt, wid, step_http_bench);
}

fn main() {
    print("=== baguio Tokio-Parity Benchmark Suite ===\n");

    // 1. Raw spawn throughput (1 worker vs 4 workers)
    let _ = run_spawn_bench(1, 5, 10, 2000);
    let _ = run_spawn_bench(4, 5, 10, 2000);

    // 2. Bounded channel ping-pong latency (20,000 round-trips)
    {
        let rt = baguio::runtime_new(2);
        let tids = baguio::start_workers(rt, bench_raw_worker);
        let ch_a = baguio::channel_new(rt, 4);
        let ch_b = baguio::channel_new(rt, 4);
        let hops: i64 = 20000;
        let t0 = baguio::now_ns();
        let h1 = baguio::spawn_raw(rt, TAG_PING, (ch_a.handle as i64), (ch_b.handle as i64));
        let h2 = baguio::spawn_raw(rt, TAG_PONG, (ch_a.handle as i64), (ch_b.handle as i64));
        assert(baguio::try_send_raw(ch_b, hops) == baguio::CH_OK);
        let _, ok1 = baguio::join_take_raw(h1);
        let _, ok2 = baguio::join_take_raw(h2);
        assert(ok1 && ok2);
        let dt_ns = baguio::now_ns() - t0;
        let avg_ns = dt_ns / hops;
        let hps = (hops * 1000000000) / max(1, dt_ns);
        print(
            "  chan ping-pong: ", hops, " round-trips in ", dt_ns / 1000000, " ms => ",
            hps, " rt/sec | avg_rt=", avg_ns, " ns\n"
        );
        baguio::destroy(ch_a);
        baguio::destroy(ch_b);
        baguio::close(rt, tids[..]);
    }

    // 3. Timing wheel churn (50,000 schedule + cancel ops)
    {
        let rt = baguio::runtime_new(1);
        let n_ops: i64 = 50000;
        let t0 = baguio::now_ns();
        for i in n_ops {
            let tid = baguio::timer_after_ns(rt, ((i % 1000) + 100) * 1000000, 0);
            assert(baguio::timer_cancel(rt, tid));
        }
        let dt_ns = baguio::now_ns() - t0;
        let ops_s = (n_ops * 2 * 1000000000) / max(1, dt_ns);
        print(
            "  timer wheel churn: ", n_ops, " insert+cancel pairs in ", dt_ns / 1000,
            " us => ", ops_s, " ops/sec\n"
        );
        baguio::destroy(rt);
    }

    // 4. HTTP/1.1 Keep-Alive TCP Loopback RPS (32 clients x 100 reqs = 3,200 reqs)
    {
        let crt = baguio::coro_runtime_new(4);
        let ctids = baguio::coro_start_workers(crt, http_bench_worker);
        let listener = baguio::tcp_bind(crt, "127.0.0.1", 0);
        assert(baguio::is_valid(listener));
        let port = baguio::local_port(listener);
        let stop = baguio::cancel_token_new();
        let done = baguio::unbounded_channel_new();

        let clients: i64 = 32;
        let reqs_per_client: i64 = 100;
        let total_reqs = clients * reqs_per_client;

        baguio::coro_spawn<HttpBenchCoro>(crt, HttpBenchCoro.Accept {
            s: AcceptState { crt: crt, listener: listener, stop: stop }
        });

        let t0 = baguio::now_ns();
        for _ in clients {
            baguio::coro_spawn<HttpBenchCoro>(crt, HttpBenchCoro.Client {
                c: http_client_coro { crt: crt, port: port, reqs: reqs_per_client, done: done }
            });
        }

        var served_total: i64 = 0;
        for _ in clients {
            let c, ok = baguio::recv_blocking_raw(done);
            assert(ok && c == reqs_per_client);
            served_total += c;
        }
        let dt_ns = baguio::now_ns() - t0;
        let rps = (served_total * 1000000000) / max(1, dt_ns);
        let avg_us = (dt_ns / 1000) / max(1, served_total);
        print(
            "  http/1.1 keep-alive (4w, 32 clients): ", served_total, " reqs in ",
            dt_ns / 1000000, " ms => ", rps, " req/sec | avg=", avg_us, " us/req\n"
        );

        baguio::cancel(stop);
        baguio::coro_wait_idle(crt);
        baguio::close(listener);
        assert(baguio::io_active_count(crt) == 0);
        baguio::destroy(stop);
        baguio::destroy(done);
        baguio::coro_close(crt, ctids[..]);
    }

    print("=== Done ===\n");
}
