// baguio/process.goose — Async OS subprocess spawning & pipe streaming
// (mirroring tokio::process) with non-blocking stdin/stdout/stderr pipes and
// race-free child exit notification (`pidfd_open` / `SIGCHLD`) registered
// directly into Phase 5's edge-triggered I/O reactor.
namespace baguio;

import std;
import .runtime;
import .net;
import .signal;

// ============================================================================
// Stdio Configuration Constants
// ============================================================================

const STDIO_INHERIT: i64 = 0;
const STDIO_PIPED: i64   = 1;
const STDIO_NULL: i64    = 2;

// ============================================================================
// Flat Copyable Handles & Status Types
// ============================================================================

struct Command {
    handle: u64 = 0,
}

// Raw FFI layout matching `baguio_child_info_t`.
struct ChildInfoRaw {
    pid: i64          = 0,
    stdin_io_id: u64  = 0,
    stdout_io_id: u64 = 0,
    stderr_io_id: u64 = 0,
    exit_io_id: u64   = 0,
}

struct Child {
    handle: u64       = 0,
    drv: u64          = 0,
    pid: i64          = 0,
    stdin_io_id: u64  = 0,
    stdout_io_id: u64 = 0,
    stderr_io_id: u64 = 0,
    exit_io_id: u64   = 0,
}

struct ExitStatus {
    exited: bool = false,
    code: i64    = 0,
    signal: i64  = 0,
}

// ============================================================================
// Native FFI Bindings (src/baguio_process.c)
// ============================================================================

extern fn baguio_cmd_create(program: const u8[:]) -> u64;
extern fn baguio_cmd_destroy(cmd_handle: u64);
extern fn baguio_cmd_arg(cmd_handle: u64, arg: const u8[:]);
extern fn baguio_cmd_env(cmd_handle: u64, key: const u8[:], val: const u8[:]);
extern fn baguio_cmd_env_clear(cmd_handle: u64);
extern fn baguio_cmd_current_dir(cmd_handle: u64, dir: const u8[:]);
extern fn baguio_cmd_stdin(cmd_handle: u64, cfg: i64);
extern fn baguio_cmd_stdout(cmd_handle: u64, cfg: i64);
extern fn baguio_cmd_stderr(cmd_handle: u64, cfg: i64);
extern fn baguio_cmd_kill_on_drop(cmd_handle: u64, enabled: bool);

extern fn baguio_cmd_spawn(drv_handle: u64, cmd_handle: u64, info_out: ChildInfoRaw&) -> u64;
extern fn baguio_child_try_wait(child_handle: u64, code_out: i64&, signal_out: i64&) -> bool;
extern fn baguio_child_kill(child_handle: u64) -> bool;
extern fn baguio_child_signal(child_handle: u64, sig_kind: i64) -> bool;
extern fn baguio_child_close_stdin(child_handle: u64);
extern fn baguio_child_close_stdout(child_handle: u64);
extern fn baguio_child_close_stderr(child_handle: u64);
extern fn baguio_child_close(child_handle: u64);

// ============================================================================
// Command Builder
// ============================================================================

fn cmd_new(program: const u8[:]) -> Command {
    return Command { handle: baguio_cmd_create(program) };
}

fn cmd_arg(cmd: Command, arg: const u8[:]) {
    baguio_cmd_arg(cmd.handle, arg);
}

fn cmd_env(cmd: Command, key: const u8[:], val: const u8[:]) {
    baguio_cmd_env(cmd.handle, key, val);
}

fn cmd_env_clear(cmd: Command) {
    baguio_cmd_env_clear(cmd.handle);
}

fn cmd_current_dir(cmd: Command, dir: const u8[:]) {
    baguio_cmd_current_dir(cmd.handle, dir);
}

fn cmd_stdin(cmd: Command, cfg: i64) {
    baguio_cmd_stdin(cmd.handle, cfg);
}

fn cmd_stdout(cmd: Command, cfg: i64) {
    baguio_cmd_stdout(cmd.handle, cfg);
}

fn cmd_stderr(cmd: Command, cfg: i64) {
    baguio_cmd_stderr(cmd.handle, cfg);
}

fn cmd_kill_on_drop(cmd: Command, enabled: bool) {
    baguio_cmd_kill_on_drop(cmd.handle, enabled);
}

fn cmd_destroy(cmd: Command) {
    baguio_cmd_destroy(cmd.handle);
}

fn destroy(cmd: Command) {
    baguio_cmd_destroy(cmd.handle);
}

// ============================================================================
// Spawning & Child Control
// ============================================================================

fn cmd_spawn(drv: IoDriver, cmd: Command) -> Child {
    var info = ChildInfoRaw { .. };
    let h = baguio_cmd_spawn(drv.handle, cmd.handle, info);
    if h == 0 {
        return Child { .. };
    }
    return Child {
        handle: h,
        drv: drv.handle,
        pid: info.pid,
        stdin_io_id: info.stdin_io_id,
        stdout_io_id: info.stdout_io_id,
        stderr_io_id: info.stderr_io_id,
        exit_io_id: info.exit_io_id,
    };
}

fn cmd_spawn(rt: Runtime, cmd: Command) -> Child {
    return cmd_spawn(io_driver(rt), cmd);
}

fn cmd_spawn(ctx: WorkerContext, cmd: Command) -> Child {
    return cmd_spawn(io_driver(ctx), cmd);
}

fn is_valid(c: Child) -> bool {
    return c.handle != 0 && c.pid > 0;
}

fn child_pid(c: Child) -> i64 {
    return c.pid;
}

fn child_stdin(c: Child) -> IoReg {
    return IoReg { drv: c.drv, id: c.stdin_io_id };
}

fn child_stdout(c: Child) -> IoReg {
    return IoReg { drv: c.drv, id: c.stdout_io_id };
}

fn child_stderr(c: Child) -> IoReg {
    return IoReg { drv: c.drv, id: c.stderr_io_id };
}

fn child_exit_io(c: Child) -> IoReg {
    return IoReg { drv: c.drv, id: c.exit_io_id };
}

fn child_close_stdin(c: Child) {
    baguio_child_close_stdin(c.handle);
}

fn child_close_stdout(c: Child) {
    baguio_child_close_stdout(c.handle);
}

fn child_close_stderr(c: Child) {
    baguio_child_close_stderr(c.handle);
}

// Non-blocking poll for child exit. Reaps zombie cleanly once exited.
fn child_try_wait(c: Child) -> ExitStatus {
    var code: i64 = 0;
    var sig: i64 = 0;
    let exited = baguio_child_try_wait(c.handle, code, sig);
    return ExitStatus { exited: exited, code: code, signal: sig };
}

fn child_kill(c: Child) -> bool {
    return baguio_child_kill(c.handle);
}

fn child_signal(c: Child, sig_kind: i64) -> bool {
    return baguio_child_signal(c.handle, sig_kind);
}

// Register `ctx`'s task to wake when `c` exits (via pidfd/SIGCHLD reactor FD).
// Returns true if parked (caller should call `park(ctx, state)`), false if already exited.
fn watch_exit(c: Child, ctx: WorkerContext) -> bool {
    let st = child_try_wait(c);
    if st.exited { return false; }
    if c.exit_io_id == 0 { return false; }
    return baguio_io_register_readable_waker(c.drv, c.exit_io_id, ctx.task_id);
}

fn child_close(c: Child) {
    baguio_child_close(c.handle);
}

fn close(c: Child) {
    baguio_child_close(c.handle);
}
