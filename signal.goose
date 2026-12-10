// baguio/signal.goose — Async OS signal streams (mirroring tokio::signal)
// backed by a lock-free async-signal-safe self-pipe registered directly into
// Phase 5's edge-triggered I/O reactor.
namespace baguio;

import std;
import .runtime;
import .net;

// ============================================================================
// Portable Signal Kind Constants
// ============================================================================

const SIG_INT: i64  = 1;
const SIG_TERM: i64 = 2;
const SIG_HUP: i64  = 3;
const SIG_USR1: i64 = 4;
const SIG_USR2: i64 = 5;
const SIG_ALRM: i64 = 6;
const SIG_CHLD: i64 = 7;
const SIG_PIPE: i64 = 8;

// ============================================================================
// Flat Copyable Handle
// ============================================================================

struct SignalStream {
    handle: u64 = 0,
    drv: u64    = 0,
    io_id: u64  = 0,
    sig: i64    = 0,
}

// ============================================================================
// Native FFI Bindings (src/baguio_signal.c)
// ============================================================================

extern fn baguio_signal_subscribe(drv_handle: u64, sig_kind: i64, io_id_out: u64&) -> u64;
extern fn baguio_signal_try_recv(sig_handle: u64) -> i64;
extern fn baguio_signal_close(sig_handle: u64);
extern fn baguio_signal_raise_self(sig_kind: i64) -> bool;

// ============================================================================
// Subscription, Receiving, Readiness & Cleanup
// ============================================================================

fn signal_unix(drv: IoDriver, sig_kind: i64) -> SignalStream {
    var io_id: u64 = 0;
    let h = baguio_signal_subscribe(drv.handle, sig_kind, io_id);
    return SignalStream { handle: h, drv: drv.handle, io_id: io_id, sig: sig_kind };
}

fn signal_unix(rt: Runtime, sig_kind: i64) -> SignalStream {
    return signal_unix(io_driver(rt), sig_kind);
}

fn signal_unix(ctx: WorkerContext, sig_kind: i64) -> SignalStream {
    return signal_unix(io_driver(ctx), sig_kind);
}

fn signal_ctrl_c(drv: IoDriver) -> SignalStream {
    return signal_unix(drv, SIG_INT);
}

fn signal_ctrl_c(rt: Runtime) -> SignalStream {
    return signal_unix(io_driver(rt), SIG_INT);
}

fn signal_ctrl_c(ctx: WorkerContext) -> SignalStream {
    return signal_unix(io_driver(ctx), SIG_INT);
}

fn is_valid(s: SignalStream) -> bool {
    return s.handle != 0 && s.drv != 0 && s.io_id != 0;
}

fn as_io(s: SignalStream) -> IoReg {
    return IoReg { drv: s.drv, id: s.io_id };
}

// Non-blocking drain of coalesced signal deliveries.
// Returns >0 (count of deliveries since last recv), 0 if none pending, or -1 if closed.
fn signal_try_recv(s: SignalStream) -> i64 {
    return baguio_signal_try_recv(s.handle);
}

// Register `ctx`'s task for edge-triggered signal arrival.
// Returns true if parked (caller should call `park(ctx, state)`), false if ready/closed.
fn watch_signal(s: SignalStream, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(s.drv, s.io_id, ctx.task_id);
}

fn watch_readable(s: SignalStream, ctx: WorkerContext) -> bool {
    return baguio_io_register_readable_waker(s.drv, s.io_id, ctx.task_id);
}

fn close(s: SignalStream) {
    baguio_signal_close(s.handle);
}

// Deliver a signal to the current process (useful for testing & self-signaling).
fn signal_raise_self(sig_kind: i64) -> bool {
    return baguio_signal_raise_self(sig_kind);
}
