// baguio/metrics.goose — Deep runtime telemetry, poll-duration histograms,
// and live task dump / deadlock inspection (analogous to tokio::runtime::RuntimeMetrics
// and tokio::runtime::Handle::dump).
namespace baguio;

import std;

// ============================================================================
// Constants (match include/baguio.h)
// ============================================================================

const HIST_BUCKETS: i64 = 12;

const TASK_DUMP_PARKED: i64   = 0;
const TASK_DUMP_NOTIFIED: i64 = 1;
const TASK_DUMP_RUNNING: i64  = 2;

const WAIT_NONE: i64           = 0;
const WAIT_TIMER: i64          = 1;
const WAIT_CHAN_RECV: i64      = 2;
const WAIT_CHAN_SEND: i64      = 3;
const WAIT_UNBOUNDED_RECV: i64 = 4;
const WAIT_ONESHOT: i64        = 5;
const WAIT_NOTIFY: i64         = 6;
const WAIT_SEMAPHORE: i64      = 7;
const WAIT_BARRIER: i64        = 8;
const WAIT_MUTEX: i64          = 9;
const WAIT_RWLOCK_READ: i64    = 10;
const WAIT_RWLOCK_WRITE: i64   = 11;
const WAIT_WATCH: i64          = 12;
const WAIT_BROADCAST: i64      = 13;
const WAIT_CANCEL_TOKEN: i64   = 14;
const WAIT_JOIN: i64           = 15;
const WAIT_JOIN_SET: i64       = 16;
const WAIT_TRACKER: i64        = 17;
const WAIT_IO_READABLE: i64    = 18;
const WAIT_IO_WRITABLE: i64    = 19;
const WAIT_SELECT: i64         = 20;

// ============================================================================
// Packed C-ABI Telemetry Types (8-byte fields match include/baguio.h)
// ============================================================================

struct PollHistogram {
    total_samples: i64 = 0,
    total_ns: i64      = 0,
    mean_ns: i64       = 0,
    min_ns: i64        = 0,
    max_ns: i64        = 0,
    p50_ns: i64        = 0,
    p95_ns: i64        = 0,
    p99_ns: i64        = 0,
    b0: i64            = 0, // <= 10 us
    b1: i64            = 0, // <= 25 us
    b2: i64            = 0, // <= 50 us
    b3: i64            = 0, // <= 100 us
    b4: i64            = 0, // <= 250 us
    b5: i64            = 0, // <= 500 us
    b6: i64            = 0, // <= 1 ms
    b7: i64            = 0, // <= 2.5 ms
    b8: i64            = 0, // <= 5 ms
    b9: i64            = 0, // <= 10 ms
    b10: i64           = 0, // <= 50 ms
    b11: i64           = 0, // > 50 ms
}

struct TaskDumpEntry {
    task_id: u64       = 0,
    tag: u64           = 0,
    state: i64         = 0,
    poll_count: i64    = 0,
    age_ns: i64        = 0,
    since_poll_ns: i64 = -1,
    wait_kind: i64     = 0,
    wait_resource: u64 = 0,
}

// ============================================================================
// Native FFI Bindings (src/baguio.c)
// ============================================================================

extern fn baguio_rt_poll_histogram(rt_handle: u64, out: PollHistogram&);
extern fn baguio_rt_reset_poll_histogram(rt_handle: u64);
extern fn baguio_rt_dump_tasks(rt_handle: u64, out: u8[>..]&) -> i64;
extern fn baguio_task_dump_read(buf: const u8[:], index: i64, out: TaskDumpEntry&) -> bool;
extern fn baguio_rt_dump_tasks_text(rt_handle: u64, out: u8[>..]&) -> i64;

// ============================================================================
// High-Level Diagnostics API
// ============================================================================

fn poll_histogram(rt: Runtime) -> PollHistogram {
    var h = PollHistogram { .. };
    baguio_rt_poll_histogram(rt.handle, h);
    return h;
}

fn reset_poll_histogram(rt: Runtime) {
    baguio_rt_reset_poll_histogram(rt.handle);
}

fn hist_bucket_count(h: PollHistogram, idx: i64) -> i64 {
    if idx == 0  { return h.b0; }
    if idx == 1  { return h.b1; }
    if idx == 2  { return h.b2; }
    if idx == 3  { return h.b3; }
    if idx == 4  { return h.b4; }
    if idx == 5  { return h.b5; }
    if idx == 6  { return h.b6; }
    if idx == 7  { return h.b7; }
    if idx == 8  { return h.b8; }
    if idx == 9  { return h.b9; }
    if idx == 10 { return h.b10; }
    if idx == 11 { return h.b11; }
    return 0;
}

fn hist_bucket_label(idx: i64) -> const u8[:] {
    if idx == 0  { return "<=10us"; }
    if idx == 1  { return "<=25us"; }
    if idx == 2  { return "<=50us"; }
    if idx == 3  { return "<=100us"; }
    if idx == 4  { return "<=250us"; }
    if idx == 5  { return "<=500us"; }
    if idx == 6  { return "<=1ms"; }
    if idx == 7  { return "<=2.5ms"; }
    if idx == 8  { return "<=5ms"; }
    if idx == 9  { return "<=10ms"; }
    if idx == 10 { return "<=50ms"; }
    return ">50ms";
}

fn task_state_name(state: i64) -> const u8[:] {
    if state == TASK_DUMP_RUNNING  { return "RUNNING"; }
    if state == TASK_DUMP_NOTIFIED { return "NOTIFIED"; }
    return "PARKED";
}

fn wait_kind_name(kind: i64) -> const u8[:] {
    if kind == WAIT_NONE           { return "none"; }
    if kind == WAIT_TIMER          { return "timer"; }
    if kind == WAIT_CHAN_RECV      { return "chan_recv"; }
    if kind == WAIT_CHAN_SEND      { return "chan_send"; }
    if kind == WAIT_UNBOUNDED_RECV { return "unbounded_recv"; }
    if kind == WAIT_ONESHOT        { return "oneshot"; }
    if kind == WAIT_NOTIFY         { return "notify"; }
    if kind == WAIT_SEMAPHORE      { return "semaphore"; }
    if kind == WAIT_BARRIER        { return "barrier"; }
    if kind == WAIT_MUTEX          { return "mutex"; }
    if kind == WAIT_RWLOCK_READ    { return "rwlock_read"; }
    if kind == WAIT_RWLOCK_WRITE   { return "rwlock_write"; }
    if kind == WAIT_WATCH          { return "watch"; }
    if kind == WAIT_BROADCAST      { return "broadcast"; }
    if kind == WAIT_CANCEL_TOKEN   { return "cancel_token"; }
    if kind == WAIT_JOIN           { return "join"; }
    if kind == WAIT_JOIN_SET       { return "join_set"; }
    if kind == WAIT_TRACKER        { return "tracker"; }
    if kind == WAIT_IO_READABLE    { return "io_readable"; }
    if kind == WAIT_IO_WRITABLE    { return "io_writable"; }
    if kind == WAIT_SELECT         { return "select"; }
    return "unknown";
}

// Snapshot all live tasks in the slab as structured TaskDumpEntry records.
fn dump_tasks(rt: Runtime) -> TaskDumpEntry[>..] {
    var raw: u8[>..] = [];
    let n = baguio_rt_dump_tasks(rt.handle, raw);
    var out: TaskDumpEntry[>..] = [];
    for i in n {
        var e = TaskDumpEntry { .. };
        if baguio_task_dump_read(raw[..], i, e) {
            out.push(e);
        }
    }
    return out;
}

// Snapshot all live tasks in the slab as a human-readable multi-line diagnostic report.
fn dump_tasks_text(rt: Runtime) -> u8[>..] {
    var buf: u8[>..] = [];
    baguio_rt_dump_tasks_text(rt.handle, buf);
    return buf;
}
