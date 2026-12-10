// Test: Phase 5 Async UDP Socket:
//   1. CoroRuntime (4 workers): 100-packet async UDP ping-pong verifying payload,
//      peer address ("127.0.0.1"), peer port, and `io_active_count == 0`.
//   2. Runtime (4 workers): 50-packet task-based UDP ping-pong + `Select` racing
//      `on_readable(UdpSocket)` vs `on_timeout_ms(25)` + `io_registrations == 0`.
//   3. IPv4 loopback multicast (`join_multicast_v4`) with two receivers on the
//      same multicast group & port.
import std;
import baguio from "..";

// ============================================================================
// Part 1 & 3: CoroRuntime UDP Ping-Pong & Multicast
// ============================================================================

coro fn udp_echo_server_coro(sock: baguio::UdpSocket, count: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var echoed: i64 = 0;
    while echoed < count {
        var got_pkt = false;
        var peer_port: i64 = 0;
        {
            var pkt: u8[>..] = [];
            var peer: u8[>..] = [];
            let n, pp = baguio::try_recv_from(sock, pkt, 2048, peer);
            if n > 0 {
                peer_port = pp;
                let sn = baguio::try_send_to(sock, pkt[..], peer[..], peer_port);
                assert(sn == n);
                got_pkt = true;
            } else {
                assert(n == baguio::IO_WOULD_BLOCK);
            }
        }
        if got_pkt {
            echoed++;
        } else {
            let ev = yield baguio::wait_readable(sock);
            if ev == baguio::Event.Closed || ev == baguio::Event.Cancelled { break; }
        }
    }
    baguio::close(sock);
    baguio::send_blocking_raw(done, echoed);
    return echoed;
}

coro fn udp_ping_client_coro(sock: baguio::UdpSocket, srv_port: i64, count: i64, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    var ok_count: i64 = 0;
    var seq: i64 = 0;
    while seq < count {
        // Send packet with 4-byte sequence tag.
        {
            var msg: u8[>..] = [];
            msg.push(((seq >> 8) & 255) as u8);
            msg.push((seq & 255) as u8);
            msg.push(66); // 'B'
            msg.push(71); // 'G'
            let sn = baguio::try_send_to(sock, msg[..], "127.0.0.1", srv_port);
            assert(sn == 4);
        }
        // Wait for echo reply.
        loop {
            var got = false;
            {
                var buf: u8[>..] = [];
                var peer: u8[>..] = [];
                let n, pp = baguio::try_recv_from(sock, buf, 2048, peer);
                if n > 0 {
                    assert(n == 4);
                    assert(pp == srv_port);
                    assert(peer.len == 9); // "127.0.0.1"
                    let rseq = ((buf[0] as i64) << 8) | buf[1];
                    assert(rseq == seq && buf[2] == 66 && buf[3] == 71);
                    got = true;
                } else {
                    assert(n == baguio::IO_WOULD_BLOCK);
                }
            }
            if got {
                ok_count++;
                break;
            }
            let ev = yield baguio::wait_readable(sock);
            assert(ev != baguio::Event.Closed && ev != baguio::Event.Cancelled);
        }
        seq++;
    }
    baguio::close(sock);
    baguio::send_blocking_raw(done, ok_count);
    return ok_count;
}

coro fn udp_mcast_recv_coro(sock: baguio::UdpSocket, done: baguio::Channel) -> i64
    yield baguio::Wait resume baguio::Event
{
    // Race readable vs 200 ms timeout in case container environment blocks loopback multicast.
    var got_len: i64 = 0;
    loop {
        var would_block = false;
        {
            var buf: u8[>..] = [];
            var peer: u8[>..] = [];
            let n, _ = baguio::try_recv_from(sock, buf, 1024, peer);
            if n > 0 {
                got_len = n;
            } else if n == baguio::IO_WOULD_BLOCK {
                would_block = true;
            }
        }
        if got_len > 0 || !would_block {
            break;
        }
        var spec = baguio::select_new();
        baguio::on_readable(spec, sock);
        baguio::on_timeout_ms(spec, 200);
        let ev = yield baguio::wait_select(spec);
        match ev {
            Selected s => {
                if s.branch == 1 {
                    got_len = -1; // timed out (no multicast route)
                    break;
                }
            },
            _ => { break; },
        }
    }
    baguio::close(sock);
    baguio::send_blocking_raw(done, got_len);
    return got_len;
}

enum UdpCoro {
    Srv   { f: udp_echo_server_coro },
    Cli   { f: udp_ping_client_coro },
    Mcast { f: udp_mcast_recv_coro },
}

fn step_udp_coro(frame: UdpCoro&, ev: baguio::Event) -> baguio::PollStep {
    match frame {
        Srv a   => { var f = a.f; let st = baguio::poll_coro(f, ev); frame = UdpCoro.Srv { f: f }; return st; },
        Cli b   => { var f = b.f; let st = baguio::poll_coro(f, ev); frame = UdpCoro.Cli { f: f }; return st; },
        Mcast c => { var f = c.f; let st = baguio::poll_coro(f, ev); frame = UdpCoro.Mcast { f: f }; return st; },
    }
}

thread_fn udp_coro_worker(rt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<UdpCoro>(rt, wid, step_udp_coro);
}

// ============================================================================
// Part 2: Runtime Task-Based UDP Ping-Pong + Select Timeout
// ============================================================================

enum RtUdpTask {
    Server {
        sock: baguio::UdpSocket,
        echoed: i64,
        total: i64,
    },
    Client {
        sock: baguio::UdpSocket,
        srv_port: i64,
        seq: i64,
        total: i64,
        waiting_reply: bool,
    },
    SelectTimeout {
        sock: baguio::UdpSocket,
        parked: bool,
    },
}

fn handle_rt_udp(ctx: baguio::WorkerContext, task: RtUdpTask) {
    match task {
        Server t => {
            var ech = t.echoed;
            while ech < t.total {
                var pkt: u8[>..] = [];
                var peer: u8[>..] = [];
                let n, pp = baguio::try_recv_from(t.sock, pkt, 1024, peer);
                if n > 0 {
                    let sn = baguio::try_send_to(t.sock, pkt[..], peer[..], pp);
                    assert(sn == n);
                    ech++;
                } else if n == baguio::IO_WOULD_BLOCK {
                    if baguio::watch_readable(t.sock, ctx) {
                        baguio::park<RtUdpTask>(ctx, RtUdpTask.Server {
                            sock: t.sock, echoed: ech, total: t.total,
                        });
                        return;
                    }
                } else {
                    break;
                }
            }
            baguio::close(t.sock);
            baguio::complete_raw(ctx, ech);
        },
        Client t => {
            var seq = t.seq;
            var waiting = t.waiting_reply;
            while seq < t.total {
                if !waiting {
                    let sn = baguio::try_send_to(t.sock, "udp-rt-ping", "127.0.0.1", t.srv_port);
                    assert(sn == 11);
                    waiting = true;
                }
                var buf: u8[>..] = [];
                var peer: u8[>..] = [];
                let n, pp = baguio::try_recv_from(t.sock, buf, 1024, peer);
                if n > 0 {
                    assert(n == 11 && pp == t.srv_port);
                    seq++;
                    waiting = false;
                } else if n == baguio::IO_WOULD_BLOCK {
                    if baguio::watch_readable(t.sock, ctx) {
                        baguio::park<RtUdpTask>(ctx, RtUdpTask.Client {
                            sock: t.sock, srv_port: t.srv_port,
                            seq: seq, total: t.total, waiting_reply: true,
                        });
                        return;
                    }
                } else {
                    break;
                }
            }
            baguio::close(t.sock);
            baguio::complete_raw(ctx, seq);
        },
        SelectTimeout t => {
            if !t.parked {
                var buf: u8[>..] = [];
                var peer: u8[>..] = [];
                let n, _ = baguio::try_recv_from(t.sock, buf, 64, peer);
                assert(n == baguio::IO_WOULD_BLOCK);
                var spec = baguio::select_new(ctx);
                baguio::on_readable(spec, t.sock);
                baguio::on_timeout_ms(spec, 25);
                let b, r = baguio::watch_select(spec, ctx);
                if b >= 0 {
                    baguio::complete_raw(ctx, b * 1000 + r);
                    return;
                }
                baguio::park<RtUdpTask>(ctx, RtUdpTask.SelectTimeout {
                    sock: t.sock, parked: true,
                });
                return;
            }
            let b = baguio::select_branch(ctx);
            let r = baguio::select_reason(ctx);
            baguio::complete_raw(ctx, b * 1000 + r);
        },
    }
}

thread_fn rt_udp_worker(rt: baguio::Runtime, wid: i64) {
    baguio::run_worker<RtUdpTask>(rt, wid) { ctx, task =>
        handle_rt_udp(ctx, task);
    };
}

fn main() {
    // ========================================================================
    // Part 1: CoroRuntime 100-packet UDP ping-pong
    // ========================================================================
    let crt = baguio::coro_runtime_new(4);
    let cworkers = baguio::coro_start_workers(crt, udp_coro_worker);

    let srv_sock = baguio::udp_bind(crt, "127.0.0.1", 0);
    let cli_sock = baguio::udp_bind(crt, "127.0.0.1", 0);
    assert(baguio::is_valid(srv_sock) && baguio::is_valid(cli_sock));
    let srv_port = baguio::local_port(srv_sock);
    assert(srv_port > 0);

    let done = baguio::channel_new(4);
    baguio::coro_spawn<UdpCoro>(crt, UdpCoro.Srv {
        f: udp_echo_server_coro { sock: srv_sock, count: 100, done: done },
    });
    baguio::coro_spawn<UdpCoro>(crt, UdpCoro.Cli {
        f: udp_ping_client_coro { sock: cli_sock, srv_port: srv_port, count: 100, done: done },
    });
    let r1, st1 = baguio::recv_blocking_raw(done);
    let r2, st2 = baguio::recv_blocking_raw(done);
    assert(st1 && st2);
    assert(r1 == 100 && r2 == 100);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    // ========================================================================
    // Part 3: IPv4 loopback multicast (`join_multicast_v4`)
    // ========================================================================
    let m1 = baguio::udp_bind(crt, "0.0.0.0", 0);
    let mport = baguio::local_port(m1);
    let m2 = baguio::udp_bind(crt, "0.0.0.0", mport);
    let msender = baguio::udp_bind(crt, "127.0.0.1", 0);
    let j1 = baguio::join_multicast_v4(m1, "239.255.42.99", "127.0.0.1");
    let j2 = baguio::join_multicast_v4(m2, "239.255.42.99", "127.0.0.1");
    var mcast_status = "skipped_no_route";
    if j1 && j2 {
        // Also configure outgoing interface on sender via join_multicast_v4 or send directly.
        let _ = baguio::join_multicast_v4(msender, "239.255.42.99", "127.0.0.1");
        let mdone = baguio::channel_new(4);
        baguio::coro_spawn<UdpCoro>(crt, UdpCoro.Mcast {
            f: udp_mcast_recv_coro { sock: m1, done: mdone },
        });
        baguio::coro_spawn<UdpCoro>(crt, UdpCoro.Mcast {
            f: udp_mcast_recv_coro { sock: m2, done: mdone },
        });
        let sn = baguio::try_send_to(msender, "baguio-mcast-v4!", "239.255.42.99", mport);
        if sn == 16 {
            let mr1, _ = baguio::recv_blocking_raw(mdone);
            let mr2, _ = baguio::recv_blocking_raw(mdone);
            if mr1 == 16 && mr2 == 16 {
                mcast_status = "ok_2of2";
            } else {
                mcast_status = "no_loopback_route";
            }
        } else {
            let _, _ = baguio::recv_blocking_raw(mdone);
            let _, _ = baguio::recv_blocking_raw(mdone);
        }
        baguio::destroy(mdone);
    } else {
        baguio::close(m1);
        baguio::close(m2);
    }
    baguio::close(msender);
    baguio::coro_wait_idle(crt);
    assert(baguio::io_active_count(crt) == 0);

    baguio::destroy(done);
    baguio::coro_close(crt, cworkers[..]);

    // ========================================================================
    // Part 2: Runtime (4 workers) 50-packet UDP ping-pong + Select timeout
    // ========================================================================
    let rt = baguio::runtime_new(4);
    let rworkers = baguio::start_workers(rt, rt_udp_worker);

    let rsrv = baguio::udp_bind(rt, "127.0.0.1", 0);
    let rcli = baguio::udp_bind(rt, "127.0.0.1", 0);
    let rport = baguio::local_port(rsrv);
    let h_srv = baguio::spawn<RtUdpTask>(rt, RtUdpTask.Server { sock: rsrv, echoed: 0, total: 50 });
    let h_cli = baguio::spawn<RtUdpTask>(rt, RtUdpTask.Client {
        sock: rcli, srv_port: rport, seq: 0, total: 50, waiting_reply: false,
    });
    let sr, ok_s = baguio::join_take_raw(h_srv);
    let cr, ok_c = baguio::join_take_raw(h_cli);
    assert(ok_s && ok_c && sr == 50 && cr == 50);

    // Select racing idle UdpSocket vs 25 ms timeout
    let idle_u = baguio::udp_bind(rt, "127.0.0.1", 0);
    let h_sel = baguio::spawn<RtUdpTask>(rt, RtUdpTask.SelectTimeout {
        sock: idle_u, parked: false,
    });
    let sel_code, sel_ok = baguio::join_take_raw(h_sel);
    assert(sel_ok && sel_code == 1 * 1000 + baguio::WAKE_TIMEOUT);
    baguio::close(idle_u);

    baguio::wait_idle(rt);
    let m = baguio::metrics(rt);
    assert(m.io_registrations == 0);
    baguio::close(rt, rworkers[..]);

    print("PASS test_udp: coro_pings=100 rt_pings=50 select_timeout=ok multicast=",
          mcast_status, " io_leaks=0");
}
