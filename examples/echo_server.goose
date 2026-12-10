// Example: Multi-core work-stealing async TCP Echo Server using Goose `coro fn`,
// edge-triggered epoll/kqueue reactor, IoCopier, and CancellationToken shutdown.
//
// Runs a self-contained multi-client benchmark (64 concurrent clients x 50 round-trips)
// on localhost and prints throughput & latency metrics.
import std;
import baguio from "..";

coro fn echo_connection(stream: baguio::TcpStream) -> i64
    yield baguio::Wait resume baguio::Event
{
    baguio::set_nodelay(stream, true);
    let io = baguio::as_io(stream);
    let copier = baguio::io_copier_new(io, io, 8192);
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
    return total;
}

coro fn bench_client(crt: baguio::CoroRuntime, port: i64, rounds: i64, done: baguio::UnboundedChannel) -> i64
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
    var completed: i64 = 0;

    while completed < rounds {
        let _ = baguio::buf_writer_write(writer, "ping from baguio async echo client!\n");
        while baguio::buf_writer_try_flush(writer) == baguio::IO_WOULD_BLOCK {
            let _ = yield baguio::wait_writable(stream);
        }
        loop {
            var n: i64 = 0;
            {
                var line: u8[>..] = [];
                n = baguio::buf_reader_try_read_line(reader, line);
            }
            if n == baguio::IO_WOULD_BLOCK {
                let _ = yield baguio::wait_readable(stream);
                continue;
            }
            assert(n == 36);
            break;
        }
        completed++;
    }

    baguio::buf_reader_destroy(reader);
    baguio::buf_writer_destroy(writer);
    baguio::shutdown_write(stream);
    baguio::close(stream);
    baguio::send_raw(done, completed);
    return completed;
}

struct EchoAccept {
    crt: baguio::CoroRuntime,
    listener: baguio::TcpListener,
    cancel: baguio::CancellationToken,
}

enum EchoCoro {
    Accept { s: EchoAccept },
    Conn   { f: echo_connection },
    Client { f: bench_client },
}

fn step_echo(frame: EchoCoro&, ev: baguio::Event) -> baguio::PollStep {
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
                    baguio::coro_spawn<EchoCoro>(s.crt, EchoCoro.Conn {
                        f: echo_connection { stream: stream },
                    });
                } else if st == baguio::IO_WOULD_BLOCK {
                    var spec = baguio::select_new();
                    baguio::on_readable(spec, s.listener);
                    baguio::on_cancel(spec, s.cancel);
                    frame = EchoCoro.Accept { s: s };
                    return baguio::PollStep { wait: baguio::wait_select(spec), suspended: true };
                } else {
                    break;
                }
            }
            baguio::close(s.listener);
            return baguio::PollStep { wait: baguio::wait_yield(), suspended: false };
        },
        Conn b   => { var f = b.f; let st = baguio::poll_coro(f, ev); frame = EchoCoro.Conn { f: f }; return st; },
        Client c => { var f = c.f; let st = baguio::poll_coro(f, ev); frame = EchoCoro.Client { f: f }; return st; },
    }
}

thread_fn echo_worker(rt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<EchoCoro>(rt, wid, step_echo);
}

fn main() {
    let workers = 4;
    let clients: i64 = 64;
    let rounds: i64  = 50;

    let crt = baguio::coro_runtime_new(workers);
    let tids = baguio::coro_start_workers(crt, echo_worker);

    let listener = baguio::tcp_bind(crt, "127.0.0.1", 0, 1024);
    assert(baguio::is_valid(listener));
    let port = baguio::local_port(listener);
    let cancel = baguio::cancel_token_new();
    let done = baguio::unbounded_channel_new();

    baguio::coro_spawn<EchoCoro>(crt, EchoCoro.Accept {
        s: EchoAccept { crt: crt, listener: listener, cancel: cancel },
    });

    let t0 = baguio::now_ns();
    for _ in clients {
        baguio::coro_spawn<EchoCoro>(crt, EchoCoro.Client {
            f: bench_client { crt: crt, port: port, rounds: rounds, done: done },
        });
    }

    var total_msgs: i64 = 0;
    for _ in clients {
        let n, ok = baguio::recv_blocking_raw(done);
        assert(ok);
        total_msgs += n;
    }
    let elapsed_ns = baguio::now_ns() - t0;
    let elapsed_ms = if elapsed_ns >= baguio::NS_PER_MS { elapsed_ns / baguio::NS_PER_MS } else { 1 };
    let msg_per_sec = (total_msgs * baguio::NS_PER_SEC) / (if elapsed_ns > 0 { elapsed_ns } else { 1 });

    baguio::cancel(cancel);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    baguio::destroy(cancel);
    baguio::destroy(done);
    baguio::coro_close(crt, tids[..]);

    print("echo_server: port=", port,
          " workers=", workers,
          " clients=", clients,
          " messages=", total_msgs,
          " elapsed_ms=", elapsed_ms,
          " msg/s=", msg_per_sec);
}
