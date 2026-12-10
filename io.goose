// baguio/io.goose — Coroutine-safe buffered async readers, writers, and stream
// copy helpers (mirroring tokio::io::BufReader, BufWriter, and tokio::io::copy).
//
// All handles (`BufReader`, `BufWriter`, `IoCopier`) are fixed-size flat structs
// so they can live across `yield` inside any Goose `coro fn` and migrate freely
// across worker threads with zero buffer copying.
namespace baguio;

import std;
import .runtime;
import .net;
import .coro;

const IO_DEFAULT_BUF_CAP: i64 = 8192;

const IO_COPY_DONE: i64       = 0;
const IO_COPY_WAIT_READ: i64  = 1;
const IO_COPY_WAIT_WRITE: i64 = 2;

extern fn baguio_buf_reader_create(drv_handle: u64, io_id: u64, cap: i64) -> u64;
extern fn baguio_buf_reader_destroy(r_handle: u64);
extern fn baguio_buf_reader_buffered(r_handle: u64) -> i64;
extern fn baguio_buf_reader_is_eof(r_handle: u64) -> bool;
extern fn baguio_buf_reader_try_read(r_handle: u64, out: u8[>..]&, max_bytes: i64) -> i64;
extern fn baguio_buf_reader_try_read_line(r_handle: u64, out: u8[>..]&) -> i64;
extern fn baguio_buf_reader_try_read_exact(r_handle: u64, out: u8[>..]&, n: i64) -> i64;

extern fn baguio_buf_writer_create(drv_handle: u64, io_id: u64, cap: i64) -> u64;
extern fn baguio_buf_writer_destroy(w_handle: u64);
extern fn baguio_buf_writer_pending(w_handle: u64) -> i64;
extern fn baguio_buf_writer_write(w_handle: u64, data: const u8[:]) -> i64;
extern fn baguio_buf_writer_try_flush(w_handle: u64) -> i64;

extern fn baguio_io_copier_create(src_drv: u64, src_id: u64,
                                  dst_drv: u64, dst_id: u64, chunk_size: i64) -> u64;
extern fn baguio_io_copier_destroy(c_handle: u64);
extern fn baguio_io_copier_step(c_handle: u64) -> i64;
extern fn baguio_io_copier_total(c_handle: u64) -> i64;

// ============================================================================
// BufReader
// ============================================================================

struct BufReader {
    io: IoReg,
    handle: u64 = 0,
}

fn buf_reader_new(io: IoReg, cap: i64) -> BufReader {
    return BufReader { io: io, handle: baguio_buf_reader_create(io.drv, io.id, cap) };
}
fn buf_reader_new(io: IoReg) -> BufReader {
    return buf_reader_new(io, IO_DEFAULT_BUF_CAP);
}
fn buf_reader_new(s: TcpStream, cap: i64) -> BufReader {
    return buf_reader_new(as_io(s), cap);
}
fn buf_reader_new(s: TcpStream) -> BufReader {
    return buf_reader_new(as_io(s), IO_DEFAULT_BUF_CAP);
}
fn buf_reader_new(s: UnixStream, cap: i64) -> BufReader {
    return buf_reader_new(as_io(s), cap);
}
fn buf_reader_new(s: UnixStream) -> BufReader {
    return buf_reader_new(as_io(s), IO_DEFAULT_BUF_CAP);
}

fn buf_reader_destroy(r: BufReader) {
    baguio_buf_reader_destroy(r.handle);
}

fn buf_reader_buffered(r: BufReader) -> i64 {
    return baguio_buf_reader_buffered(r.handle);
}

fn buf_reader_is_eof(r: BufReader) -> bool {
    return baguio_buf_reader_is_eof(r.handle);
}

fn buf_reader_try_read(r: BufReader, max_bytes: i64, out: u8[>..]&) -> i64 {
    return baguio_buf_reader_try_read(r.handle, out, max_bytes);
}

fn buf_reader_try_read_line(r: BufReader, out: u8[>..]&) -> i64 {
    return baguio_buf_reader_try_read_line(r.handle, out);
}

fn buf_reader_try_read_exact(r: BufReader, n: i64, out: u8[>..]&) -> i64 {
    return baguio_buf_reader_try_read_exact(r.handle, out, n);
}

// ============================================================================
// BufWriter
// ============================================================================

struct BufWriter {
    io: IoReg,
    handle: u64 = 0,
}

fn buf_writer_new(io: IoReg, cap: i64) -> BufWriter {
    return BufWriter { io: io, handle: baguio_buf_writer_create(io.drv, io.id, cap) };
}
fn buf_writer_new(io: IoReg) -> BufWriter {
    return buf_writer_new(io, IO_DEFAULT_BUF_CAP);
}
fn buf_writer_new(s: TcpStream, cap: i64) -> BufWriter {
    return buf_writer_new(as_io(s), cap);
}
fn buf_writer_new(s: TcpStream) -> BufWriter {
    return buf_writer_new(as_io(s), IO_DEFAULT_BUF_CAP);
}
fn buf_writer_new(s: UnixStream, cap: i64) -> BufWriter {
    return buf_writer_new(as_io(s), cap);
}
fn buf_writer_new(s: UnixStream) -> BufWriter {
    return buf_writer_new(as_io(s), IO_DEFAULT_BUF_CAP);
}

fn buf_writer_destroy(w: BufWriter) {
    baguio_buf_writer_destroy(w.handle);
}

fn buf_writer_pending(w: BufWriter) -> i64 {
    return baguio_buf_writer_pending(w.handle);
}

fn buf_writer_write(w: BufWriter, data: const u8[:]) -> i64 {
    return baguio_buf_writer_write(w.handle, data);
}

fn buf_writer_try_flush(w: BufWriter) -> i64 {
    return baguio_buf_writer_try_flush(w.handle);
}

// ============================================================================
// IoCopier (tokio::io::copy)
// ============================================================================

struct IoCopier {
    src: IoReg,
    dst: IoReg,
    handle: u64 = 0,
}

fn io_copier_new(src: IoReg, dst: IoReg, chunk_size: i64) -> IoCopier {
    return IoCopier {
        src: src,
        dst: dst,
        handle: baguio_io_copier_create(src.drv, src.id, dst.drv, dst.id, chunk_size),
    };
}
fn io_copier_new(src: TcpStream, dst: TcpStream) -> IoCopier {
    return io_copier_new(as_io(src), as_io(dst), 16384);
}
fn io_copier_new(src: UnixStream, dst: UnixStream) -> IoCopier {
    return io_copier_new(as_io(src), as_io(dst), 16384);
}

fn io_copier_destroy(c: IoCopier) {
    baguio_io_copier_destroy(c.handle);
}

fn io_copier_step(c: IoCopier) -> i64 {
    return baguio_io_copier_step(c.handle);
}

fn io_copier_total(c: IoCopier) -> i64 {
    return baguio_io_copier_total(c.handle);
}

// Coroutine helper: copies all bytes from `src` to `dst` until EOF, returning total bytes copied.
coro fn io_copy_coro(src: IoReg, dst: IoReg) -> i64 yield Wait resume Event {
    let copier = io_copier_new(src, dst, 16384);
    var res: i64 = 0;
    loop {
        let st = io_copier_step(copier);
        if st == IO_COPY_DONE {
            res = io_copier_total(copier);
            break;
        }
        if st == IO_COPY_WAIT_READ {
            let ev = yield wait_readable(src);
            if ev == Event.Cancelled {
                res = IO_ERR;
                break;
            }
        } else if st == IO_COPY_WAIT_WRITE {
            let ev = yield wait_writable(dst);
            if ev == Event.Cancelled {
                res = IO_ERR;
                break;
            }
        } else {
            res = IO_ERR;
            break;
        }
    }
    io_copier_destroy(copier);
    return res;
}
