// baguio/fs.goose — Async filesystem API (mirroring tokio::fs) built on
// baguio's native C blocking thread pool (`baguio_spawn_blocking_native`).
//
// All async operations return standard `JoinHandle`s that work seamlessly with
// Runtime (`watch_join` / `fs_join_*`), CoroRuntime (`wait_join`), and
// multi-branch `Select` (`on_join`) without blocking async worker threads.
namespace baguio;

import std;
import .runtime;

// ============================================================================
// Constants & Flat Copyable Types
// ============================================================================

const FS_OPEN_READ: i64   = 0;
const FS_OPEN_CREATE: i64 = 1;
const FS_OPEN_RW: i64     = 2;
const FS_OPEN_APPEND: i64 = 3;

const SEEK_START: i64     = 0;
const SEEK_CURRENT: i64   = 1;
const SEEK_END: i64       = 2;

const FS_DIR_ENTRY_OTHER: i64 = 0;
const FS_DIR_ENTRY_FILE: i64  = 1;
const FS_DIR_ENTRY_DIR: i64   = 2;

struct File {
    handle: u64 = 0,
}

// Raw FFI layout matching `baguio_fs_metadata_t`.
struct FsMetadataRaw {
    size: i64        = 0,
    modified_ns: i64 = 0,
    permissions: i64 = 0,
    is_file: i64     = 0,
    is_dir: i64      = 0,
    exists: i64      = 0,
}

struct FsMetadata {
    size: i64        = 0,
    modified_ns: i64 = 0,
    permissions: i64 = 0,
    is_file: bool    = false,
    is_dir: bool     = false,
    exists: bool     = false,
}

// ============================================================================
// Native FFI Bindings (src/baguio_fs.c)
// ============================================================================

extern fn baguio_fs_read(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_write(rt_handle: u64, from_worker: i64, path: const u8[:], data: const u8[:]) -> u64;
extern fn baguio_fs_copy(rt_handle: u64, from_worker: i64, from_path: const u8[:], to_path: const u8[:]) -> u64;
extern fn baguio_fs_rename(rt_handle: u64, from_worker: i64, from_path: const u8[:], to_path: const u8[:]) -> u64;
extern fn baguio_fs_remove_file(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_remove_dir(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_remove_dir_all(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_create_dir(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_create_dir_all(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_metadata(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;
extern fn baguio_fs_read_dir(rt_handle: u64, from_worker: i64, path: const u8[:]) -> u64;

extern fn baguio_fs_open(rt_handle: u64, from_worker: i64, path: const u8[:], mode: i64) -> u64;
extern fn baguio_fs_file_read(rt_handle: u64, from_worker: i64, file_handle: u64, max_bytes: i64) -> u64;
extern fn baguio_fs_file_write(rt_handle: u64, from_worker: i64, file_handle: u64, data: const u8[:]) -> u64;
extern fn baguio_fs_file_seek(rt_handle: u64, from_worker: i64, file_handle: u64, offset: i64, whence: i64) -> u64;
extern fn baguio_fs_file_sync(rt_handle: u64, from_worker: i64, file_handle: u64, data_only: bool) -> u64;
extern fn baguio_fs_file_metadata(rt_handle: u64, from_worker: i64, file_handle: u64) -> u64;
extern fn baguio_fs_file_close(rt_handle: u64, from_worker: i64, file_handle: u64) -> u64;
extern fn baguio_fs_file_close_sync(file_handle: u64);

extern fn baguio_fs_join_status(rt_handle: u64, task_id: u64) -> i64;
extern fn baguio_fs_join_bytes(rt_handle: u64, task_id: u64, out: u8[>..]&) -> i64;
extern fn baguio_fs_join_file(rt_handle: u64, task_id: u64, file_handle_out: u64&) -> i64;
extern fn baguio_fs_join_metadata(rt_handle: u64, task_id: u64, meta_out: FsMetadataRaw&) -> i64;

// ============================================================================
// One-Shot Async Filesystem Operations
// ============================================================================

fn fs_read(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_read(rt.handle, -1, path) };
}
fn fs_read(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_read(ctx.rt, ctx.worker_id, path) };
}

fn fs_write(rt: Runtime, path: const u8[:], data: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_write(rt.handle, -1, path, data) };
}
fn fs_write(ctx: WorkerContext, path: const u8[:], data: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_write(ctx.rt, ctx.worker_id, path, data) };
}

fn fs_copy(rt: Runtime, from_path: const u8[:], to_path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_copy(rt.handle, -1, from_path, to_path) };
}
fn fs_copy(ctx: WorkerContext, from_path: const u8[:], to_path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_copy(ctx.rt, ctx.worker_id, from_path, to_path) };
}

fn fs_rename(rt: Runtime, from_path: const u8[:], to_path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_rename(rt.handle, -1, from_path, to_path) };
}
fn fs_rename(ctx: WorkerContext, from_path: const u8[:], to_path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_rename(ctx.rt, ctx.worker_id, from_path, to_path) };
}

fn fs_remove_file(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_remove_file(rt.handle, -1, path) };
}
fn fs_remove_file(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_remove_file(ctx.rt, ctx.worker_id, path) };
}

fn fs_remove_dir(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_remove_dir(rt.handle, -1, path) };
}
fn fs_remove_dir(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_remove_dir(ctx.rt, ctx.worker_id, path) };
}

fn fs_remove_dir_all(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_remove_dir_all(rt.handle, -1, path) };
}
fn fs_remove_dir_all(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_remove_dir_all(ctx.rt, ctx.worker_id, path) };
}

fn fs_create_dir(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_create_dir(rt.handle, -1, path) };
}
fn fs_create_dir(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_create_dir(ctx.rt, ctx.worker_id, path) };
}

fn fs_create_dir_all(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_create_dir_all(rt.handle, -1, path) };
}
fn fs_create_dir_all(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_create_dir_all(ctx.rt, ctx.worker_id, path) };
}

fn fs_metadata(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_metadata(rt.handle, -1, path) };
}
fn fs_metadata(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_metadata(ctx.rt, ctx.worker_id, path) };
}

fn fs_read_dir(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_read_dir(rt.handle, -1, path) };
}
fn fs_read_dir(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_read_dir(ctx.rt, ctx.worker_id, path) };
}

// ============================================================================
// Handle-Based Async File Operations
// ============================================================================

fn is_valid(f: File) -> bool { return f.handle != 0; }

fn fs_open(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_open(rt.handle, -1, path, FS_OPEN_READ) };
}
fn fs_open(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_open(ctx.rt, ctx.worker_id, path, FS_OPEN_READ) };
}

fn fs_create(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_open(rt.handle, -1, path, FS_OPEN_CREATE) };
}
fn fs_create(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_open(ctx.rt, ctx.worker_id, path, FS_OPEN_CREATE) };
}

fn fs_open_rw(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_open(rt.handle, -1, path, FS_OPEN_RW) };
}
fn fs_open_rw(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_open(ctx.rt, ctx.worker_id, path, FS_OPEN_RW) };
}

fn fs_open_append(rt: Runtime, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_open(rt.handle, -1, path, FS_OPEN_APPEND) };
}
fn fs_open_append(ctx: WorkerContext, path: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_open(ctx.rt, ctx.worker_id, path, FS_OPEN_APPEND) };
}

fn fs_file_read(rt: Runtime, f: File, max_bytes: i64) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_read(rt.handle, -1, f.handle, max_bytes) };
}
fn fs_file_read(ctx: WorkerContext, f: File, max_bytes: i64) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_read(ctx.rt, ctx.worker_id, f.handle, max_bytes) };
}

fn fs_file_write(rt: Runtime, f: File, data: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_write(rt.handle, -1, f.handle, data) };
}
fn fs_file_write(ctx: WorkerContext, f: File, data: const u8[:]) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_write(ctx.rt, ctx.worker_id, f.handle, data) };
}

fn fs_file_seek(rt: Runtime, f: File, offset: i64, whence: i64) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_seek(rt.handle, -1, f.handle, offset, whence) };
}
fn fs_file_seek(ctx: WorkerContext, f: File, offset: i64, whence: i64) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_seek(ctx.rt, ctx.worker_id, f.handle, offset, whence) };
}

fn fs_file_sync_all(rt: Runtime, f: File) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_sync(rt.handle, -1, f.handle, false) };
}
fn fs_file_sync_all(ctx: WorkerContext, f: File) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_sync(ctx.rt, ctx.worker_id, f.handle, false) };
}

fn fs_file_sync_data(rt: Runtime, f: File) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_sync(rt.handle, -1, f.handle, true) };
}
fn fs_file_sync_data(ctx: WorkerContext, f: File) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_sync(ctx.rt, ctx.worker_id, f.handle, true) };
}

fn fs_file_metadata(rt: Runtime, f: File) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_metadata(rt.handle, -1, f.handle) };
}
fn fs_file_metadata(ctx: WorkerContext, f: File) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_metadata(ctx.rt, ctx.worker_id, f.handle) };
}

fn fs_file_close(rt: Runtime, f: File) -> JoinHandle {
    return JoinHandle { rt: rt.handle, task_id: baguio_fs_file_close(rt.handle, -1, f.handle) };
}
fn fs_file_close(ctx: WorkerContext, f: File) -> JoinHandle {
    return JoinHandle { rt: ctx.rt, task_id: baguio_fs_file_close(ctx.rt, ctx.worker_id, f.handle) };
}

fn close(f: File) {
    baguio_fs_file_close_sync(f.handle);
}

// ============================================================================
// JoinHandle Result Decoders & Directory Entry Iteration
// ============================================================================

// Wait/extract status (returns >= 0 on success, < 0 on -errno/cancel) and release handle.
fn fs_join_status(h: JoinHandle) -> i64 {
    return baguio_fs_join_status(h.rt, h.task_id);
}

// Wait/extract bytes (appends into `out`; returns byte count >= 0 or < 0 error) and release handle.
fn fs_join_bytes(h: JoinHandle, out: u8[>..]&) -> i64 {
    return baguio_fs_join_bytes(h.rt, h.task_id, out);
}

// Wait/extract opened File handle (returns File, status >= 0 or < 0) and release handle.
fn fs_join_file(h: JoinHandle) -> File, i64 {
    var fh: u64 = 0;
    let st = baguio_fs_join_file(h.rt, h.task_id, fh);
    return File { handle: fh }, st;
}

// Wait/extract FsMetadata (returns FsMetadata, status >= 0 or < 0) and release handle.
fn fs_join_metadata(h: JoinHandle) -> FsMetadata, i64 {
    var raw = FsMetadataRaw { .. };
    let st = baguio_fs_join_metadata(h.rt, h.task_id, raw);
    let meta = FsMetadata {
        size: raw.size,
        modified_ns: raw.modified_ns,
        permissions: raw.permissions,
        is_file: raw.is_file != 0,
        is_dir: raw.is_dir != 0,
        exists: raw.exists != 0,
    };
    return meta, st;
}

// Wait/extract packed directory listing into `out`; returns entry count >= 0 or < 0 error.
fn fs_join_dir(h: JoinHandle, out: u8[>..]&) -> i64 {
    return baguio_fs_join_bytes(h.rt, h.task_id, out);
}

// Iterate packed directory listing produced by `fs_join_dir`.
// Appends entry name into `name_out`, sets `kind_out` (FS_DIR_ENTRY_*), advances `cursor`.
fn fs_dir_next(buf: const u8[:], cursor: i64&, name_out: u8[>..]&, kind_out: i64&) -> bool {
    if cursor + 5 > buf.len {
        return false;
    }
    let kind: i64 = buf[cursor];
    let b0: i64 = buf[cursor + 1];
    let b1: i64 = buf[cursor + 2];
    let b2: i64 = buf[cursor + 3];
    let b3: i64 = buf[cursor + 4];
    let nlen = b0 + (b1 << 8) + (b2 << 16) + (b3 << 24);
    let start = cursor + 5;
    if start + nlen > buf.len {
        return false;
    }
    var i: i64 = 0;
    while i < nlen {
        name_out.push(buf[start + i]);
        i++;
    }
    cursor = start + nlen;
    kind_out = kind;
    return true;
}
