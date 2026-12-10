// baguio/net.goose — Edge-triggered async I/O reactor handles & non-blocking
// TCP, UDP, and Unix domain socket networking primitives (mirroring tokio::net).
namespace baguio;

import std;
import .runtime;

// ============================================================================
// I/O Readiness & Return Status Constants
// ============================================================================

const IO_READABLE: i64     = 1;
const IO_WRITABLE: i64     = 2;
const IO_READ_CLOSED: i64  = 4;
const IO_WRITE_CLOSED: i64 = 8;
const IO_ERROR: i64        = 16;

const IO_WOULD_BLOCK: i64  = -1;
const IO_ERR: i64          = -2;

// ============================================================================
// Flat Copyable Handles (safe to pass across threads, tasks, and coroutines)
// ============================================================================

struct IoDriver {
    handle: u64 = 0,
}

struct IoReg {
    drv: u64 = 0,
    id: u64  = 0,
}

struct TcpListener {
    drv: u64 = 0,
    id: u64  = 0,
}

struct TcpStream {
    drv: u64 = 0,
    id: u64  = 0,
}

struct UdpSocket {
    drv: u64 = 0,
    id: u64  = 0,
}

struct UnixListener {
    drv: u64 = 0,
    id: u64  = 0,
}

struct UnixStream {
    drv: u64 = 0,
    id: u64  = 0,
}

// ============================================================================
// Native FFI Bindings (src/baguio_io.c)
// ============================================================================

extern fn baguio_rt_io_driver(rt_handle: u64) -> u64;
extern fn baguio_coro_io_driver(c_handle: u64) -> u64;
extern fn baguio_coro_io_poll(c_handle: u64, worker_id: i64) -> i64;
extern fn baguio_io_active_count(drv_handle: u64) -> i64;

extern fn baguio_io_readiness(drv_handle: u64, io_id: u64) -> i64;
extern fn baguio_io_register_readable_waker(drv_handle: u64, io_id: u64, task_id: u64) -> bool;
extern fn baguio_io_register_writable_waker(drv_handle: u64, io_id: u64, task_id: u64) -> bool;
extern fn baguio_io_register_readable_coro_waker(drv_handle: u64, io_id: u64,
                                                 c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_io_register_writable_coro_waker(drv_handle: u64, io_id: u64,
                                                 c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_io_try_read(drv_handle: u64, io_id: u64, out: u8[>..]&, max_bytes: i64) -> i64;
extern fn baguio_io_try_write(drv_handle: u64, io_id: u64, data: const u8[:]) -> i64;
extern fn baguio_io_shutdown_write(drv_handle: u64, io_id: u64) -> bool;
extern fn baguio_io_close(drv_handle: u64, io_id: u64);

extern fn baguio_tcp_bind(drv_handle: u64, addr: const u8[:], port: i64, backlog: i64) -> u64;
extern fn baguio_tcp_local_port(drv_handle: u64, io_id: u64) -> i64;
extern fn baguio_tcp_peer_port(drv_handle: u64, io_id: u64) -> i64;
extern fn baguio_tcp_try_accept(drv_handle: u64, listener_id: u64, stream_id_out: u64&) -> i64;
extern fn baguio_tcp_connect(drv_handle: u64, addr: const u8[:], port: i64, status_out: i64&) -> u64;
extern fn baguio_tcp_finish_connect(drv_handle: u64, io_id: u64) -> i64;
extern fn baguio_tcp_set_nodelay(drv_handle: u64, io_id: u64, enabled: bool) -> bool;

extern fn baguio_udp_bind(drv_handle: u64, addr: const u8[:], port: i64) -> u64;
extern fn baguio_udp_local_port(drv_handle: u64, io_id: u64) -> i64;
extern fn baguio_udp_try_send_to(drv_handle: u64, io_id: u64, data: const u8[:],
                                 addr: const u8[:], port: i64) -> i64;
extern fn baguio_udp_try_recv_from(drv_handle: u64, io_id: u64, out: u8[>..]&, max_bytes: i64,
                                   peer_addr_out: u8[>..]&, peer_port_out: i64&) -> i64;
extern fn baguio_udp_join_multicast_v4(drv_handle: u64, io_id: u64,
                                       multiaddr: const u8[:], iface: const u8[:]) -> bool;

extern fn baguio_unix_bind(drv_handle: u64, path: const u8[:], backlog: i64) -> u64;
extern fn baguio_unix_try_accept(drv_handle: u64, listener_id: u64, stream_id_out: u64&) -> i64;
extern fn baguio_unix_connect(drv_handle: u64, path: const u8[:], status_out: i64&) -> u64;

// ============================================================================
// I/O Driver Access & Generic IoReg Conversions
// ============================================================================

fn io_driver(rt: Runtime) -> IoDriver {
    return IoDriver { handle: baguio_rt_io_driver(rt.handle) };
}

fn io_driver(ctx: WorkerContext) -> IoDriver {
    return IoDriver { handle: baguio_rt_io_driver(ctx.rt) };
}

fn io_active_count(drv: IoDriver) -> i64 {
    return baguio_io_active_count(drv.handle);
}

fn io_active_count(rt: Runtime) -> i64 {
    return baguio_io_active_count(baguio_rt_io_driver(rt.handle));
}

fn as_io(l: TcpListener) -> IoReg  { return IoReg { drv: l.drv, id: l.id }; }
fn as_io(s: TcpStream) -> IoReg    { return IoReg { drv: s.drv, id: s.id }; }
fn as_io(u: UdpSocket) -> IoReg    { return IoReg { drv: u.drv, id: u.id }; }
fn as_io(l: UnixListener) -> IoReg { return IoReg { drv: l.drv, id: l.id }; }
fn as_io(s: UnixStream) -> IoReg   { return IoReg { drv: s.drv, id: s.id }; }
fn as_io(r: IoReg) -> IoReg        { return r; }

fn is_valid(r: IoReg) -> bool        { return r.drv != 0 && r.id != 0; }
fn is_valid(l: TcpListener) -> bool  { return l.drv != 0 && l.id != 0; }
fn is_valid(s: TcpStream) -> bool    { return s.drv != 0 && s.id != 0; }
fn is_valid(u: UdpSocket) -> bool    { return u.drv != 0 && u.id != 0; }
fn is_valid(l: UnixListener) -> bool { return l.drv != 0 && l.id != 0; }
fn is_valid(s: UnixStream) -> bool   { return s.drv != 0 && s.id != 0; }

// ============================================================================
// Readiness, Task Waker Registration, Stream Read/Write & Close
// ============================================================================

fn io_readiness(r: IoReg) -> i64        { return baguio_io_readiness(r.drv, r.id); }
fn io_readiness(l: TcpListener) -> i64  { return baguio_io_readiness(l.drv, l.id); }
fn io_readiness(s: TcpStream) -> i64    { return baguio_io_readiness(s.drv, s.id); }
fn io_readiness(u: UdpSocket) -> i64    { return baguio_io_readiness(u.drv, u.id); }
fn io_readiness(l: UnixListener) -> i64 { return baguio_io_readiness(l.drv, l.id); }
fn io_readiness(s: UnixStream) -> i64   { return baguio_io_readiness(s.drv, s.id); }

// Register `ctx`'s task for edge-triggered readability. Returns true if parked
// (caller should call `park(ctx, state)`), or false if already readable/closed.
fn watch_readable(r: IoReg, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(r.drv, r.id, ctx.task_id);
}
fn watch_readable(l: TcpListener, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(l.drv, l.id, ctx.task_id);
}
fn watch_readable(s: TcpStream, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(s.drv, s.id, ctx.task_id);
}
fn watch_readable(u: UdpSocket, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(u.drv, u.id, ctx.task_id);
}
fn watch_readable(l: UnixListener, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(l.drv, l.id, ctx.task_id);
}
fn watch_readable(s: UnixStream, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(s.drv, s.id, ctx.task_id);
}
fn watch_accept(l: TcpListener, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(l.drv, l.id, ctx.task_id);
}
fn watch_accept(l: UnixListener, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(l.drv, l.id, ctx.task_id);
}

// Register `ctx`'s task for edge-triggered writability.
fn watch_writable(r: IoReg, ctx: WorkerContext) -> bool {
    return baguio_io_register_writable_waker(r.drv, r.id, ctx.task_id);
}
fn watch_writable(s: TcpStream, ctx: WorkerContext) -> bool {
    return baguio_io_register_writable_waker(s.drv, s.id, ctx.task_id);
}
fn watch_writable(u: UdpSocket, ctx: WorkerContext) -> bool {
    return baguio_io_register_writable_waker(u.drv, u.id, ctx.task_id);
}
fn watch_writable(s: UnixStream, ctx: WorkerContext) -> bool {
    return baguio_io_register_writable_waker(s.drv, s.id, ctx.task_id);
}

// Non-blocking stream read: appends up to `max_bytes` to `out`.
// Returns >0 bytes read, 0 on EOF, IO_WOULD_BLOCK (-1), or IO_ERR (-2).
fn try_read(r: IoReg, out: u8[>..]&, max_bytes: i64) -> i64 {
    return baguio_io_try_read(r.drv, r.id, out, max_bytes);
}
fn try_read(s: TcpStream, out: u8[>..]&, max_bytes: i64) -> i64 {
    return baguio_io_try_read(s.drv, s.id, out, max_bytes);
}
fn try_read(s: UnixStream, out: u8[>..]&, max_bytes: i64) -> i64 {
    return baguio_io_try_read(s.drv, s.id, out, max_bytes);
}

// Non-blocking stream write: returns >=0 bytes written, IO_WOULD_BLOCK (-1), or IO_ERR (-2).
fn try_write(r: IoReg, data: const u8[:]) -> i64 {
    return baguio_io_try_write(r.drv, r.id, data);
}
fn try_write(s: TcpStream, data: const u8[:]) -> i64 {
    return baguio_io_try_write(s.drv, s.id, data);
}
fn try_write(s: UnixStream, data: const u8[:]) -> i64 {
    return baguio_io_try_write(s.drv, s.id, data);
}

// Half-close write direction (sends TCP FIN while keeping reads open).
fn shutdown_write(r: IoReg) -> bool      { return baguio_io_shutdown_write(r.drv, r.id); }
fn shutdown_write(s: TcpStream) -> bool  { return baguio_io_shutdown_write(s.drv, s.id); }
fn shutdown_write(s: UnixStream) -> bool { return baguio_io_shutdown_write(s.drv, s.id); }

// Deregister from epoll/kqueue, close OS socket, wake pending waiters, recycle slab slot.
fn close(r: IoReg)        { baguio_io_close(r.drv, r.id); }
fn close(l: TcpListener)  { baguio_io_close(l.drv, l.id); }
fn close(s: TcpStream)    { baguio_io_close(s.drv, s.id); }
fn close(u: UdpSocket)    { baguio_io_close(u.drv, u.id); }
fn close(l: UnixListener) { baguio_io_close(l.drv, l.id); }
fn close(s: UnixStream)   { baguio_io_close(s.drv, s.id); }

// ============================================================================
// TCP Listener & Stream
// ============================================================================

fn tcp_bind(drv: IoDriver, addr: const u8[:], port: i64, backlog: i64) -> TcpListener {
    let id = baguio_tcp_bind(drv.handle, addr, port, backlog);
    return TcpListener { drv: drv.handle, id: id };
}
fn tcp_bind(drv: IoDriver, addr: const u8[:], port: i64) -> TcpListener {
    return tcp_bind(drv, addr, port, 1024);
}
fn tcp_bind(rt: Runtime, addr: const u8[:], port: i64, backlog: i64) -> TcpListener {
    return tcp_bind(io_driver(rt), addr, port, backlog);
}
fn tcp_bind(rt: Runtime, addr: const u8[:], port: i64) -> TcpListener {
    return tcp_bind(io_driver(rt), addr, port, 1024);
}
fn tcp_bind(ctx: WorkerContext, addr: const u8[:], port: i64) -> TcpListener {
    return tcp_bind(io_driver(ctx), addr, port, 1024);
}

fn local_port(l: TcpListener) -> i64 { return baguio_tcp_local_port(l.drv, l.id); }
fn local_port(s: TcpStream) -> i64   { return baguio_tcp_local_port(s.drv, s.id); }
fn peer_port(s: TcpStream) -> i64    { return baguio_tcp_peer_port(s.drv, s.id); }

// Non-blocking accept: returns `(stream, status)` where status is 0 (ok),
// IO_WOULD_BLOCK (-1), or IO_ERR (-2).
fn try_accept(l: TcpListener) -> TcpStream, i64 {
    var cid: u64 = 0;
    let st = baguio_tcp_try_accept(l.drv, l.id, cid);
    return TcpStream { drv: l.drv, id: cid }, st;
}

// Initiate non-blocking TCP connect.
// Returns `(stream, status)`: status == 1 (connected), 0 (in progress: wait writable
// then call `tcp_finish_connect`), or -1 (failed).
fn tcp_connect(drv: IoDriver, addr: const u8[:], port: i64) -> TcpStream, i64 {
    var st: i64 = -1;
    let id = baguio_tcp_connect(drv.handle, addr, port, st);
    return TcpStream { drv: drv.handle, id: id }, st;
}
fn tcp_connect(rt: Runtime, addr: const u8[:], port: i64) -> TcpStream, i64 {
    return tcp_connect(io_driver(rt), addr, port);
}
fn tcp_connect(ctx: WorkerContext, addr: const u8[:], port: i64) -> TcpStream, i64 {
    return tcp_connect(io_driver(ctx), addr, port);
}

// Check SO_ERROR after a non-blocking connect becomes writable.
// Returns 1 (connected), 0 (still in progress), or -1 (error).
fn tcp_finish_connect(s: TcpStream) -> i64 {
    return baguio_tcp_finish_connect(s.drv, s.id);
}

fn set_nodelay(s: TcpStream, enabled: bool) -> bool {
    return baguio_tcp_set_nodelay(s.drv, s.id, enabled);
}

// ============================================================================
// UDP Socket
// ============================================================================

fn udp_bind(drv: IoDriver, addr: const u8[:], port: i64) -> UdpSocket {
    let id = baguio_udp_bind(drv.handle, addr, port);
    return UdpSocket { drv: drv.handle, id: id };
}
fn udp_bind(rt: Runtime, addr: const u8[:], port: i64) -> UdpSocket {
    return udp_bind(io_driver(rt), addr, port);
}
fn udp_bind(ctx: WorkerContext, addr: const u8[:], port: i64) -> UdpSocket {
    return udp_bind(io_driver(ctx), addr, port);
}

fn local_port(u: UdpSocket) -> i64 { return baguio_udp_local_port(u.drv, u.id); }

fn try_send_to(u: UdpSocket, data: const u8[:], addr: const u8[:], port: i64) -> i64 {
    return baguio_udp_try_send_to(u.drv, u.id, data, addr, port);
}

fn try_recv_from(u: UdpSocket, out: u8[>..]&, max_bytes: i64,
                 peer_addr_out: u8[>..]&) -> i64, i64 {
    var peer_port: i64 = 0;
    let n = baguio_udp_try_recv_from(u.drv, u.id, out, max_bytes, peer_addr_out, peer_port);
    return n, peer_port;
}

fn join_multicast_v4(u: UdpSocket, multiaddr: const u8[:], iface: const u8[:]) -> bool {
    return baguio_udp_join_multicast_v4(u.drv, u.id, multiaddr, iface);
}

// ============================================================================
// Unix Domain Sockets
// ============================================================================

fn unix_bind(drv: IoDriver, path: const u8[:], backlog: i64) -> UnixListener {
    let id = baguio_unix_bind(drv.handle, path, backlog);
    return UnixListener { drv: drv.handle, id: id };
}
fn unix_bind(drv: IoDriver, path: const u8[:]) -> UnixListener {
    return unix_bind(drv, path, 1024);
}
fn unix_bind(rt: Runtime, path: const u8[:], backlog: i64) -> UnixListener {
    return unix_bind(io_driver(rt), path, backlog);
}
fn unix_bind(rt: Runtime, path: const u8[:]) -> UnixListener {
    return unix_bind(io_driver(rt), path, 1024);
}
fn unix_bind(ctx: WorkerContext, path: const u8[:]) -> UnixListener {
    return unix_bind(io_driver(ctx), path, 1024);
}

fn try_accept(l: UnixListener) -> UnixStream, i64 {
    var cid: u64 = 0;
    let st = baguio_unix_try_accept(l.drv, l.id, cid);
    return UnixStream { drv: l.drv, id: cid }, st;
}

fn unix_connect(drv: IoDriver, path: const u8[:]) -> UnixStream, i64 {
    var st: i64 = -1;
    let id = baguio_unix_connect(drv.handle, path, st);
    return UnixStream { drv: drv.handle, id: id }, st;
}
fn unix_connect(rt: Runtime, path: const u8[:]) -> UnixStream, i64 {
    return unix_connect(io_driver(rt), path);
}
fn unix_connect(ctx: WorkerContext, path: const u8[:]) -> UnixStream, i64 {
    return unix_connect(io_driver(ctx), path);
}

fn unix_finish_connect(s: UnixStream) -> i64 {
    return baguio_tcp_finish_connect(s.drv, s.id);
}
