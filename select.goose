// baguio/select.goose — First-class multi-branch Select combinator & JoinAll
// helpers mirroring tokio::select! and futures::future::join_all / try_join_all.
namespace baguio;

import std;
import .runtime;
import .time;
import .sync;
import .task;
import .net;
import .signal;
import .process;

const SELECT_MAX_BRANCHES: i64 = 16;

const SEL_CHAN_RECV: i64      = 1;
const SEL_CHAN_SEND: i64      = 2;
const SEL_UNBOUNDED_RECV: i64 = 3;
const SEL_ONESHOT: i64        = 4;
const SEL_NOTIFY: i64         = 5;
const SEL_WATCH: i64          = 6;
const SEL_BROADCAST: i64      = 7;
const SEL_MUTEX: i64          = 8;
const SEL_RW_READ: i64        = 9;
const SEL_RW_WRITE: i64       = 10;
const SEL_CANCEL: i64         = 11;
const SEL_JOIN: i64           = 12;
const SEL_TIMEOUT_AT: i64     = 13;
const SEL_IO_READABLE: i64    = 14;
const SEL_IO_WRITABLE: i64    = 15;

// Packed 8-byte fields matching baguio_select_branch_t / baguio_select_spec_t
struct SelectBranch {
    kind: i64   = 0,
    handle: u64 = 0,
    extra: u64  = 0,
}

struct SelectSpec {
    rt_handle: u64 = 0,
    biased: i64    = 0,
    len: i64       = 0,
    branches: SelectBranch[16] = [SelectBranch { .. }; 16],
}

extern fn baguio_select_watch_task(spec: const SelectSpec&, task_id: u64, reason_out: i64&) -> i64;
extern fn baguio_select_watch_coro(spec: const SelectSpec&, c_handle: u64,
                                   worker_id: i64, slot_id: i64,
                                   reason_out: i64&, sel_handle_out: u64&) -> i64;
extern fn baguio_select_cancel_handle(sel_handle: u64, branch_idx: i64, reason: i64) -> bool;
extern fn baguio_select_release_handle(sel_handle: u64);

// ============================================================================
// SelectSpec Builders (Fair Randomized by Default; Optional Biased Order)
// ============================================================================

fn select_new(rt: Runtime) -> SelectSpec {
    return SelectSpec { rt_handle: rt.handle, biased: 0, len: 0, .. };
}

fn select_new(ctx: WorkerContext) -> SelectSpec {
    return SelectSpec { rt_handle: ctx.rt, biased: 0, len: 0, .. };
}

fn select_new() -> SelectSpec {
    return SelectSpec { rt_handle: 0, biased: 0, len: 0, .. };
}

fn select_biased(rt: Runtime) -> SelectSpec {
    return SelectSpec { rt_handle: rt.handle, biased: 1, len: 0, .. };
}

fn select_biased(ctx: WorkerContext) -> SelectSpec {
    return SelectSpec { rt_handle: ctx.rt, biased: 1, len: 0, .. };
}

fn select_biased() -> SelectSpec {
    return SelectSpec { rt_handle: 0, biased: 1, len: 0, .. };
}

fn select_set_biased(s: SelectSpec&, biased: bool) {
    s.biased = if biased { 1 } else { 0 };
}

fn select_push(s: SelectSpec&, kind: i64, handle: u64, extra: u64) -> i64 {
    assert(s.len < SELECT_MAX_BRANCHES);
    let idx = s.len;
    s.branches[idx] = SelectBranch { kind: kind, handle: handle, extra: extra };
    s.len++;
    return idx;
}

fn on_recv(s: SelectSpec&, ch: Channel) -> i64 {
    return select_push(s, SEL_CHAN_RECV, ch.handle, 0);
}

fn on_send(s: SelectSpec&, ch: Channel) -> i64 {
    return select_push(s, SEL_CHAN_SEND, ch.handle, 0);
}

fn on_unbounded_recv(s: SelectSpec&, ch: UnboundedChannel) -> i64 {
    return select_push(s, SEL_UNBOUNDED_RECV, ch.handle, 0);
}

fn on_oneshot(s: SelectSpec&, os: Oneshot) -> i64 {
    return select_push(s, SEL_ONESHOT, os.handle, 0);
}

fn on_notify(s: SelectSpec&, n: Notify) -> i64 {
    return select_push(s, SEL_NOTIFY, n.handle, 0);
}

fn on_watch(s: SelectSpec&, rx: WatchReceiver) -> i64 {
    return select_push(s, SEL_WATCH, rx.handle, rx.seen_version);
}

fn on_broadcast(s: SelectSpec&, rx: BroadcastReceiver) -> i64 {
    return select_push(s, SEL_BROADCAST, rx.handle, rx.next_seq);
}

fn on_mutex(s: SelectSpec&, m: Mutex) -> i64 {
    return select_push(s, SEL_MUTEX, m.handle, 0);
}

fn on_rw_read(s: SelectSpec&, rw: RwLock) -> i64 {
    return select_push(s, SEL_RW_READ, rw.handle, 0);
}

fn on_rw_write(s: SelectSpec&, rw: RwLock) -> i64 {
    return select_push(s, SEL_RW_WRITE, rw.handle, 0);
}

fn on_cancel(s: SelectSpec&, tok: CancellationToken) -> i64 {
    return select_push(s, SEL_CANCEL, tok.handle, 0);
}

fn on_join(s: SelectSpec&, h: JoinHandle) -> i64 {
    return select_push(s, SEL_JOIN, h.rt, h.task_id);
}

fn on_readable(s: SelectSpec&, r: IoReg) -> i64 {
    return select_push(s, SEL_IO_READABLE, r.drv, r.id);
}
fn on_readable(s: SelectSpec&, l: TcpListener) -> i64 {
    return select_push(s, SEL_IO_READABLE, l.drv, l.id);
}
fn on_readable(s: SelectSpec&, st: TcpStream) -> i64 {
    return select_push(s, SEL_IO_READABLE, st.drv, st.id);
}
fn on_readable(s: SelectSpec&, u: UdpSocket) -> i64 {
    return select_push(s, SEL_IO_READABLE, u.drv, u.id);
}
fn on_readable(s: SelectSpec&, l: UnixListener) -> i64 {
    return select_push(s, SEL_IO_READABLE, l.drv, l.id);
}
fn on_readable(s: SelectSpec&, st: UnixStream) -> i64 {
    return select_push(s, SEL_IO_READABLE, st.drv, st.id);
}
fn on_readable(s: SelectSpec&, sig: SignalStream) -> i64 {
    return select_push(s, SEL_IO_READABLE, sig.drv, sig.io_id);
}
fn on_signal(s: SelectSpec&, sig: SignalStream) -> i64 {
    return select_push(s, SEL_IO_READABLE, sig.drv, sig.io_id);
}
fn on_exit(s: SelectSpec&, c: Child) -> i64 {
    return select_push(s, SEL_IO_READABLE, c.drv, c.exit_io_id);
}

fn on_writable(s: SelectSpec&, r: IoReg) -> i64 {
    return select_push(s, SEL_IO_WRITABLE, r.drv, r.id);
}
fn on_writable(s: SelectSpec&, st: TcpStream) -> i64 {
    return select_push(s, SEL_IO_WRITABLE, st.drv, st.id);
}
fn on_writable(s: SelectSpec&, u: UdpSocket) -> i64 {
    return select_push(s, SEL_IO_WRITABLE, u.drv, u.id);
}
fn on_writable(s: SelectSpec&, st: UnixStream) -> i64 {
    return select_push(s, SEL_IO_WRITABLE, st.drv, st.id);
}

fn on_timeout_at(s: SelectSpec&, deadline_ns: i64) -> i64 {
    return select_push(s, SEL_TIMEOUT_AT, 0, deadline_ns as u64);
}

fn on_timeout_ns(s: SelectSpec&, delay_ns: i64) -> i64 {
    let base = if s.rt_handle != 0 { baguio_rt_now_ns(s.rt_handle) } else { baguio_clock_ns() };
    let d = if delay_ns > 0 { delay_ns } else { 0 };
    return select_push(s, SEL_TIMEOUT_AT, 0, (base + d) as u64);
}

fn on_timeout_ms(s: SelectSpec&, delay_ms: i64) -> i64 {
    return on_timeout_ns(s, delay_ms * NS_PER_MS);
}

// ============================================================================
// Runtime Task Select Registration & Wake Reason Decoding
// ============================================================================

// Register `ctx`'s task across all branches of `s`.
// Returns `(branch_idx, reason)`:
//   - If `branch_idx >= 0`: a branch won immediately (do NOT park!).
//   - If `branch_idx < 0`: task is parked; call `park(ctx, state)`. When woken,
//     extract winner via `select_branch(ctx)` and `select_reason(ctx)`.
fn watch_select(s: SelectSpec, ctx: WorkerContext) -> i64, i64 {
    var spec = s;
    if spec.rt_handle == 0 { spec.rt_handle = ctx.rt; }
    var reason: i64 = WAKE_READY;
    let branch = baguio_select_watch_task(spec, ctx.task_id, reason);
    return branch, reason;
}

fn is_select_wake(wake_reason: i64) -> bool {
    return (wake_reason & WAKE_SELECT_FLAG) != 0;
}

fn select_branch(wake_reason: i64) -> i64 {
    if (wake_reason & WAKE_SELECT_FLAG) == 0 { return -1; }
    return (wake_reason >> 8) & 65535;
}

fn select_reason(wake_reason: i64) -> i64 {
    if (wake_reason & WAKE_SELECT_FLAG) == 0 { return wake_reason; }
    return wake_reason & 255;
}

fn select_branch(ctx: WorkerContext) -> i64 {
    return select_branch(ctx.wake_reason);
}

fn select_reason(ctx: WorkerContext) -> i64 {
    return select_reason(ctx.wake_reason);
}

// ============================================================================
// Structured JoinAll / TryJoinAll Combinators
// ============================================================================

// Join and release all raw handles in order; returns `(values, all_completed)`.
fn join_all_raw(handles: const JoinHandle[:]) -> i64[>..], bool {
    var out: i64[>..] = [];
    var all_ok = true;
    for h in handles {
        let v, ok = join_take_raw(h);
        if !ok { all_ok = false; }
        out.push(v);
    }
    return out, all_ok;
}

// Join raw handles failing fast: as soon as any handle fails/cancels, cancels
// all remaining handles, releases them, and returns `([], false)`.
fn try_join_all_raw(handles: const JoinHandle[:]) -> i64[>..], bool {
    var out: i64[>..] = [];
    var idx: i64 = 0;
    while idx < handles.len {
        let v, ok = join_take_raw(handles[idx]);
        if !ok {
            var k = idx + 1;
            while k < handles.len {
                cancel(handles[k]);
                release(handles[k]);
                k++;
            }
            out.clear();
            return out, false;
        }
        out.push(v);
        idx++;
    }
    return out, true;
}

// Join and release all typed handles in order; returns `(values, all_completed)`.
fn join_all<R>(handles: const JoinHandle[:]) -> R[>..], bool {
    var out: R[>..] = [];
    var all_ok = true;
    for h in handles {
        let v, ok = join_take<R>(h);
        if !ok { all_ok = false; }
        out.push(v);
    }
    return out, all_ok;
}

// Fail-fast typed join_all: cancels and releases remaining handles on first failure.
fn try_join_all<R>(handles: const JoinHandle[:]) -> R[>..], bool {
    var out: R[>..] = [];
    var idx: i64 = 0;
    while idx < handles.len {
        let v, ok = join_take<R>(handles[idx]);
        if !ok {
            var k = idx + 1;
            while k < handles.len {
                cancel(handles[k]);
                release(handles[k]);
                k++;
            }
            out.clear();
            return out, false;
        }
        out.push(v);
        idx++;
    }
    return out, true;
}
