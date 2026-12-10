// baguio/coro.goose — Multi-threaded work-stealing executor for Goose `coro fn`
// tasks, with Tokio-style LIFO slot, cooperative offloading/stealing across OS
// threads, integrated timers, ABA-free timeout combinators, multi-branch Select,
// and zero-polling event-driven sync wakers.
namespace baguio;

import std;
import slot_pool;
import .runtime;
import .time;
import .sync;
import .task;
import .net;
import .signal;
import .process;
import .select;

// ============================================================================
// Standard Coroutine Wait / Event Protocol
// ============================================================================

enum Wait {
    YieldNow,
    SleepNs { ns: i64 },
    SleepMs { ms: i64 },
    SleepUntil { deadline_ns: i64 },
    ChannelRecv { ch: Channel },
    ChannelSend { ch: Channel },
    Notify { notify: Notify },
    Semaphore { sem: Semaphore, permits: i64 },
    Oneshot { os: Oneshot },
    Cancelled { token: CancellationToken },
    TaskTracker { tracker: TaskTracker },
    JoinSet { js: JoinSet },
    Join { handle: JoinHandle },
    TimeoutRecv { ch: Channel, deadline_ns: i64 },
    TimeoutNotify { notify: Notify, deadline_ns: i64 },
    TimeoutOneshot { os: Oneshot, deadline_ns: i64 },
    TimeoutJoin { handle: JoinHandle, deadline_ns: i64 },
    Mutex { mutex: Mutex },
    RwRead { rw: RwLock },
    RwWrite { rw: RwLock },
    Watch { rx: WatchReceiver },
    Broadcast { rx: BroadcastReceiver },
    UnboundedRecv { ch: UnboundedChannel },
    Select { spec: SelectSpec },
    IoReadable { io: IoReg },
    IoWritable { io: IoReg },
}

enum Event {
    Ready,
    Timeout,
    Closed,
    Cancelled,
    Selected { branch: i64, reason: i64 },
}

// ============================================================================
// Direct Wait Constructors (compatible with Goose v2026.6+ and master)
// ============================================================================

fn wait_yield() -> Wait { return Wait.YieldNow; }
fn wait_sleep_ns(ns: i64) -> Wait {
    if ns <= 0 { return Wait.YieldNow; }
    return Wait.SleepNs { ns: ns };
}
fn wait_sleep_ms(ms: i64) -> Wait {
    if ms <= 0 { return Wait.YieldNow; }
    return Wait.SleepMs { ms: ms };
}
fn wait_sleep_until(deadline_ns: i64) -> Wait {
    return Wait.SleepUntil { deadline_ns: deadline_ns };
}
fn wait_recv(ch: Channel) -> Wait { return Wait.ChannelRecv { ch: ch }; }
fn wait_send(ch: Channel) -> Wait { return Wait.ChannelSend { ch: ch }; }
fn wait_notify_on(n: Notify) -> Wait { return Wait.Notify { notify: n }; }
fn wait_semaphore(s: Semaphore, permits: i64) -> Wait {
    return Wait.Semaphore { sem: s, permits: permits };
}
fn wait_oneshot(os: Oneshot) -> Wait { return Wait.Oneshot { os: os }; }
fn wait_cancel(tok: CancellationToken) -> Wait { return Wait.Cancelled { token: tok }; }
fn wait_tracker(tr: TaskTracker) -> Wait { return Wait.TaskTracker { tracker: tr }; }
fn wait_join_set(js: JoinSet) -> Wait { return Wait.JoinSet { js: js }; }
fn wait_join(h: JoinHandle) -> Wait { return Wait.Join { handle: h }; }
fn wait_mutex(m: Mutex) -> Wait { return Wait.Mutex { mutex: m }; }
fn wait_rw_read(rw: RwLock) -> Wait { return Wait.RwRead { rw: rw }; }
fn wait_rw_write(rw: RwLock) -> Wait { return Wait.RwWrite { rw: rw }; }
fn wait_watch(rx: WatchReceiver) -> Wait { return Wait.Watch { rx: rx }; }
fn wait_broadcast(rx: BroadcastReceiver) -> Wait { return Wait.Broadcast { rx: rx }; }
fn wait_unbounded_recv(ch: UnboundedChannel) -> Wait { return Wait.UnboundedRecv { ch: ch }; }
fn wait_select(spec: SelectSpec) -> Wait { return Wait.Select { spec: spec }; }
fn wait_readable(io: IoReg) -> Wait { return Wait.IoReadable { io: io }; }
fn wait_readable(l: TcpListener) -> Wait { return Wait.IoReadable { io: as_io(l) }; }
fn wait_readable(s: TcpStream) -> Wait { return Wait.IoReadable { io: as_io(s) }; }
fn wait_readable(u: UdpSocket) -> Wait { return Wait.IoReadable { io: as_io(u) }; }
fn wait_readable(l: UnixListener) -> Wait { return Wait.IoReadable { io: as_io(l) }; }
fn wait_readable(s: UnixStream) -> Wait { return Wait.IoReadable { io: as_io(s) }; }
fn wait_accept(l: TcpListener) -> Wait { return Wait.IoReadable { io: as_io(l) }; }
fn wait_accept(l: UnixListener) -> Wait { return Wait.IoReadable { io: as_io(l) }; }
fn wait_readable(sig: SignalStream) -> Wait { return Wait.IoReadable { io: as_io(sig) }; }
fn wait_signal(sig: SignalStream) -> Wait { return Wait.IoReadable { io: as_io(sig) }; }
fn wait_exit(c: Child) -> Wait { return Wait.IoReadable { io: child_exit_io(c) }; }
fn wait_writable(io: IoReg) -> Wait { return Wait.IoWritable { io: io }; }
fn wait_writable(s: TcpStream) -> Wait { return Wait.IoWritable { io: as_io(s) }; }
fn wait_writable(u: UdpSocket) -> Wait { return Wait.IoWritable { io: as_io(u) }; }
fn wait_writable(s: UnixStream) -> Wait { return Wait.IoWritable { io: as_io(s) }; }

fn wait_timeout_recv_at(ch: Channel, deadline_ns: i64) -> Wait {
    return Wait.TimeoutRecv { ch: ch, deadline_ns: deadline_ns };
}
fn wait_timeout_recv_ms(ch: Channel, timeout_ms: i64) -> Wait {
    return Wait.TimeoutRecv { ch: ch, deadline_ns: now_ns() + timeout_ms * NS_PER_MS };
}
fn wait_timeout_notify_at(n: Notify, deadline_ns: i64) -> Wait {
    return Wait.TimeoutNotify { notify: n, deadline_ns: deadline_ns };
}
fn wait_timeout_notify_ms(n: Notify, timeout_ms: i64) -> Wait {
    return Wait.TimeoutNotify { notify: n, deadline_ns: now_ns() + timeout_ms * NS_PER_MS };
}
fn wait_timeout_oneshot_at(os: Oneshot, deadline_ns: i64) -> Wait {
    return Wait.TimeoutOneshot { os: os, deadline_ns: deadline_ns };
}
fn wait_timeout_oneshot_ms(os: Oneshot, timeout_ms: i64) -> Wait {
    return Wait.TimeoutOneshot { os: os, deadline_ns: now_ns() + timeout_ms * NS_PER_MS };
}
fn wait_timeout_join_at(h: JoinHandle, deadline_ns: i64) -> Wait {
    return Wait.TimeoutJoin { handle: h, deadline_ns: deadline_ns };
}
fn wait_timeout_join_ms(h: JoinHandle, timeout_ms: i64) -> Wait {
    return Wait.TimeoutJoin { handle: h, deadline_ns: now_ns() + timeout_ms * NS_PER_MS };
}

// ============================================================================
// Composable Async Awaitables for User `coro fn` Tasks
// (Requires Goose post-v2026.6 / commit 53f6ea2+ for namespaced sub-coroutines)
// ============================================================================

coro fn yield_now() yield Wait resume Event {
    yield Wait.YieldNow;
}

coro fn sleep_ns(ns: i64) yield Wait resume Event {
    if ns <= 0 {
        yield Wait.YieldNow;
        return;
    }
    yield Wait.SleepNs { ns: ns };
}

coro fn sleep_ms(ms: i64) yield Wait resume Event {
    if ms <= 0 {
        yield Wait.YieldNow;
        return;
    }
    yield Wait.SleepMs { ms: ms };
}

coro fn sleep_until(deadline_ns: i64) yield Wait resume Event {
    yield Wait.SleepUntil { deadline_ns: deadline_ns };
}

struct RecvRaw {
    value: i64,
    ok: bool,
}

coro fn recv_raw(ch: Channel) -> RecvRaw yield Wait resume Event {
    loop {
        let v, st = try_recv_raw(ch);
        if st == CH_OK { return RecvRaw { value: v, ok: true }; }
        if st == CH_CLOSED { return RecvRaw { value: 0, ok: false }; }
        let ev = yield Wait.ChannelRecv { ch: ch };
        if ev == Event.Cancelled { return RecvRaw { value: 0, ok: false }; }
    }
}

coro fn send_raw(ch: Channel, val: i64) -> bool yield Wait resume Event {
    loop {
        let st = try_send_raw(ch, val);
        if st == CH_OK { return true; }
        if st == CH_CLOSED { return false; }
        let ev = yield Wait.ChannelSend { ch: ch };
        if ev == Event.Closed || ev == Event.Cancelled { return false; }
    }
}

coro fn recv_unbounded_raw(ch: UnboundedChannel) -> RecvRaw yield Wait resume Event {
    loop {
        let v, st = try_recv_raw(ch);
        if st == CH_OK { return RecvRaw { value: v, ok: true }; }
        if st == CH_CLOSED { return RecvRaw { value: 0, ok: false }; }
        let ev = yield Wait.UnboundedRecv { ch: ch };
        if ev == Event.Cancelled { return RecvRaw { value: 0, ok: false }; }
    }
}

coro fn recv_oneshot_raw(os: Oneshot) -> RecvRaw yield Wait resume Event {
    loop {
        let v, st = try_recv_raw(os);
        if st == CH_OK { return RecvRaw { value: v, ok: true }; }
        if st == CH_CLOSED { return RecvRaw { value: 0, ok: false }; }
        let ev = yield Wait.Oneshot { os: os };
        if ev == Event.Cancelled { return RecvRaw { value: 0, ok: false }; }
    }
}

coro fn wait_notify(n: Notify) yield Wait resume Event {
    if try_consume(n) { return; }
    yield Wait.Notify { notify: n };
}

coro fn acquire(s: Semaphore, permits: i64) -> bool yield Wait resume Event {
    loop {
        if try_acquire(s, permits) { return true; }
        let ev = yield Wait.Semaphore { sem: s, permits: permits };
        if ev == Event.Closed || ev == Event.Cancelled { return false; }
    }
}

coro fn lock(m: Mutex) yield Wait resume Event {
    if try_lock(m) { return; }
    yield Wait.Mutex { mutex: m };
}

coro fn read_lock(rw: RwLock) yield Wait resume Event {
    if try_read(rw) { return; }
    yield Wait.RwRead { rw: rw };
}

coro fn write_lock(rw: RwLock) yield Wait resume Event {
    if try_write(rw) { return; }
    yield Wait.RwWrite { rw: rw };
}

coro fn wait_cancelled(tok: CancellationToken) yield Wait resume Event {
    if is_cancelled(tok) { return; }
    yield Wait.Cancelled { token: tok };
}

coro fn wait_tracker_done(tr: TaskTracker) yield Wait resume Event {
    if is_closed(tr) && is_empty(tr) { return; }
    yield Wait.TaskTracker { tracker: tr };
}

coro fn await_join(h: JoinHandle) -> bool yield Wait resume Event {
    let st = join_status(h);
    if st != JOIN_PENDING { return st == JOIN_COMPLETED; }
    let ev = yield Wait.Join { handle: h };
    return ev != Event.Cancelled;
}

// ============================================================================
// Coroutine Runtime Coordinator & Event-Driven Waker FFI
// ============================================================================

extern fn baguio_coro_coord_create(num_workers: i64) -> u64;
extern fn baguio_coro_coord_destroy(c_handle: u64);
extern fn baguio_coro_task_added(c_handle: u64, count: i64);
extern fn baguio_coro_task_done(c_handle: u64);
extern fn baguio_coro_record_steal(c_handle: u64, worker_id: i64, count: i64);
extern fn baguio_coro_record_poll(c_handle: u64, worker_id: i64);
extern fn baguio_coro_should_offload(c_handle: u64, worker_id: i64, local_ready: i64) -> bool;
extern fn baguio_coro_notify_handoff(c_handle: u64, count: i64);
extern fn baguio_coro_handoff_taken(c_handle: u64, count: i64);
extern fn baguio_coro_wake_slot(c_handle: u64, worker_id: i64, slot_id: i64, reason: i64);
extern fn baguio_coro_pop_woken(c_handle: u64, worker_id: i64, slot_out: i64&, reason_out: i64&) -> bool;
extern fn baguio_coro_park_until(c_handle: u64, worker_id: i64, next_deadline_ns: i64) -> bool;
extern fn baguio_coro_shutdown(c_handle: u64);
extern fn baguio_coro_wait_idle(c_handle: u64);
extern fn baguio_coro_is_shutdown(c_handle: u64) -> bool;
extern fn baguio_coro_in_flight(c_handle: u64) -> i64;
extern fn baguio_coro_total_steals(c_handle: u64) -> i64;
extern fn baguio_coro_total_polls(c_handle: u64) -> i64;
extern fn baguio_coro_total_parks(c_handle: u64) -> i64;
extern fn baguio_coro_total_wakes(c_handle: u64) -> i64;

// Sync primitive coro-waker registration
extern fn baguio_oneshot_register_coro_waker(os_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_chan_register_recv_coro_waker(ch_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_chan_register_send_coro_waker(ch_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_notify_register_coro_waker(n_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64) -> i64;
extern fn baguio_sem_register_coro_waker(s_handle: u64, c_handle: u64, worker_id: i64, slot_id: i64, permits: i64) -> i64;

// Flat copyable handle to a multi-threaded coroutine runtime.
struct CoroRuntime {
    handle: u64      = 0,
    num_workers: i64 = 1,
}

struct CoroEnvelope<T> {
    coord: u64,
    ev: Event,
    frame: T,
}

struct CoroReadyItem {
    slot: i64,
    ev: Event,
}

struct CoroTimerItem {
    deadline_ns: i64,
    slot: i64,
    epoch: i64,
    has_sync_waiter: bool,
    select_handle: u64 = 0,
    select_branch: i64 = -1,
}

// Single-value return wrapper for coroutine step blocks (Goose blocks return one value).
struct PollStep {
    wait: Wait,
    suspended: bool,
}

// Convenience helper: resumes any `coro fn` yielding Wait and resuming Event.
fn poll_coro<C>(f: C&, ev: Event) -> PollStep {
    let w, suspended = resume(f, ev);
    return PollStep { wait: w, suspended: suspended };
}

fn coro_runtime_new(workers: i64) -> CoroRuntime {
    let nw = if workers > 0 { workers } else { max(1, hardware_threads()) };
    return CoroRuntime {
        handle: baguio_coro_coord_create(nw),
        num_workers: nw,
    };
}

fn coro_runtime_new() -> CoroRuntime {
    return coro_runtime_new(0);
}

fn coro_shutdown(rt: CoroRuntime) { baguio_coro_shutdown(rt.handle); }
fn coro_wait_idle(rt: CoroRuntime) { baguio_coro_wait_idle(rt.handle); }
fn coro_destroy(rt: CoroRuntime) { baguio_coro_coord_destroy(rt.handle); }
fn coro_in_flight(rt: CoroRuntime) -> i64 { baguio_coro_in_flight(rt.handle) }
fn coro_total_steals(rt: CoroRuntime) -> i64 { baguio_coro_total_steals(rt.handle) }
fn coro_total_polls(rt: CoroRuntime) -> i64 { baguio_coro_total_polls(rt.handle) }
fn coro_total_parks(rt: CoroRuntime) -> i64 { baguio_coro_total_parks(rt.handle) }
fn coro_total_wakes(rt: CoroRuntime) -> i64 { baguio_coro_total_wakes(rt.handle) }

// CoroRuntime async networking & I/O driver overloads
fn io_driver(rt: CoroRuntime) -> IoDriver {
    return IoDriver { handle: baguio_coro_io_driver(rt.handle) };
}
fn io_active_count(rt: CoroRuntime) -> i64 {
    return baguio_io_active_count(baguio_coro_io_driver(rt.handle));
}
fn tcp_bind(rt: CoroRuntime, addr: const u8[:], port: i64, backlog: i64) -> TcpListener {
    return tcp_bind(io_driver(rt), addr, port, backlog);
}
fn tcp_bind(rt: CoroRuntime, addr: const u8[:], port: i64) -> TcpListener {
    return tcp_bind(io_driver(rt), addr, port, 1024);
}
fn tcp_connect(rt: CoroRuntime, addr: const u8[:], port: i64) -> TcpStream, i64 {
    return tcp_connect(io_driver(rt), addr, port);
}
fn udp_bind(rt: CoroRuntime, addr: const u8[:], port: i64) -> UdpSocket {
    return udp_bind(io_driver(rt), addr, port);
}
fn unix_bind(rt: CoroRuntime, path: const u8[:], backlog: i64) -> UnixListener {
    return unix_bind(io_driver(rt), path, backlog);
}
fn unix_bind(rt: CoroRuntime, path: const u8[:]) -> UnixListener {
    return unix_bind(io_driver(rt), path, 1024);
}
fn unix_connect(rt: CoroRuntime, path: const u8[:]) -> UnixStream, i64 {
    return unix_connect(io_driver(rt), path);
}
fn signal_unix(rt: CoroRuntime, sig_kind: i64) -> SignalStream {
    return signal_unix(io_driver(rt), sig_kind);
}
fn signal_ctrl_c(rt: CoroRuntime) -> SignalStream {
    return signal_ctrl_c(io_driver(rt));
}
fn cmd_spawn(rt: CoroRuntime, cmd: Command) -> Child {
    return cmd_spawn(io_driver(rt), cmd);
}

fn coro_start_workers<W>(rt: CoroRuntime) -> i64[>..] {
    var tids: i64[>..] = [];
    for i in rt.num_workers {
        tids.push(thread_spawn(W, rt, i));
    }
    return tids;
}

fn coro_close(rt: CoroRuntime, tids: const i64[:]) {
    coro_shutdown(rt);
    join_workers(tids);
    coro_destroy(rt);
}

// Spawn a flat Goose `coro fn` frame (or enum of frames) onto the work-stealing
// coroutine runtime. Safe to call from `main` or from inside any worker/coroutine.
fn coro_spawn<T>(rt: CoroRuntime, frame: T) {
    baguio_coro_task_added(rt.handle, 1);
    qput(CoroEnvelope<T> { coord: rt.handle, ev: Event.Ready, frame: frame });
    baguio_coro_notify_handoff(rt.handle, 1);
}

fn coro_event_from_reason(reason: i64) -> Event {
    if is_select_wake(reason) {
        return Event.Selected {
            branch: select_branch(reason),
            reason: select_reason(reason),
        };
    }
    if reason == WAKE_TIMEOUT { return Event.Timeout; }
    if reason == WAKE_CLOSED { return Event.Closed; }
    if reason == WAKE_CANCELLED { return Event.Cancelled; }
    return Event.Ready;
}

fn coro_event_from_wait_rc(rc: i64) -> Event {
    if rc == CORO_WAIT_CLOSED { return Event.Closed; }
    if rc == CORO_WAIT_CANCELLED { return Event.Cancelled; }
    return Event.Ready;
}

const CORO_EPOCH_MASK: i64 = 2147483647; // 0x7FFFFFFF (positive 31-bit epoch)

fn coro_pack_token(slot: i64, epoch: i64) -> i64 {
    return (slot << 32) | (epoch & CORO_EPOCH_MASK);
}

fn coro_token_slot(tok: i64) -> i64 {
    return tok >> 32;
}

fn coro_token_epoch(tok: i64) -> i64 {
    return tok & CORO_EPOCH_MASK;
}

fn coro_ensure_slot(slot_epoch: i64[>..]&, slot_waiting: bool[>..]&, slot_select: u64[>..]&, slot: i64) {
    while slot_epoch.len <= slot {
        slot_epoch.push(1);
        slot_waiting.push(false);
        slot_select.push(0);
    }
}

fn coro_bump_epoch(slot_epoch: i64[>..]&, slot_waiting: bool[>..]&, slot_select: u64[>..]&, slot: i64) -> i64 {
    coro_ensure_slot(slot_epoch, slot_waiting, slot_select, slot);
    if slot_select[slot] != 0 {
        baguio_select_release_handle(slot_select[slot]);
        slot_select[slot] = 0;
    }
    var ep = slot_epoch[slot] + 1;
    if ep >= CORO_EPOCH_MASK { ep = 1; }
    slot_epoch[slot] = ep;
    slot_waiting[slot] = false;
    return ep;
}

// Multi-threaded Tokio-style coroutine worker loop with zero-polling event-driven
// wakers, multi-branch Select, and ABA-free epoch-checked timeout combinators:
// idle workers sleep at 0% CPU until an exact timer, handoff, or sync wakeup fires.
// `F(frame: T&, ev: Event) -> PollStep` resumes the coroutine frame and
// returns `PollStep { wait, suspended }`.
fn coro_worker_loop<T, F>(rt: CoroRuntime, worker_id: i64) {
    var pool: slot_pool<T> = slot_pool<T> { .. };
    var slot_epoch: i64[>..] = [];
    var slot_waiting: bool[>..] = [];
    var slot_select: u64[>..] = [];
    var ready: CoroReadyItem[>..<] = [];
    var ready_head: i64 = 0;
    var lifo_slot: i64 = -1;
    var lifo_ev: Event = Event.Ready;
    var lifo_polls: i64 = 0;
    var timers: CoroTimerItem[>..<] = [];
    var active_waiters: i64 = 0;
    var tick: i64 = 0;

    loop {
        tick++;

        // 1. Fire due local timers & discard obsolete timers cancelled by sync wakeups.
        if timers.len > 0 {
            let now = now_ns();
            var i: i64 = 0;
            while i < timers.len {
                let t = timers[i];
                let stale = t.slot < 0 || t.slot >= slot_epoch.len ||
                            !slot_waiting[t.slot] || slot_epoch[t.slot] != t.epoch;
                if stale {
                    let last = timers.pop();
                    if i < timers.len { timers[i] = last; }
                } else if t.deadline_ns <= now {
                    if t.select_handle != 0 {
                        // Atomically try to claim the Select set on behalf of the timeout branch.
                        if baguio_select_cancel_handle(t.select_handle, t.select_branch, WAKE_TIMEOUT) {
                            coro_bump_epoch(slot_epoch, slot_waiting, slot_select, t.slot);
                            if t.has_sync_waiter && active_waiters > 0 {
                                active_waiters--;
                            }
                            ready.push(CoroReadyItem {
                                slot: t.slot,
                                ev: Event.Selected { branch: t.select_branch, reason: WAKE_TIMEOUT },
                            });
                        }
                        // If cancel returned false, another branch already won and its wakeup
                        // is in flight in `baguio_coro_pop_woken`; simply drop this timer.
                    } else {
                        coro_bump_epoch(slot_epoch, slot_waiting, slot_select, t.slot);
                        if t.has_sync_waiter && active_waiters > 0 {
                            active_waiters--;
                        }
                        ready.push(CoroReadyItem { slot: t.slot, ev: Event.Timeout });
                    }
                    let last = timers.pop();
                    if i < timers.len { timers[i] = last; }
                } else {
                    i++;
                }
            }
        }

        // 2. Drain event-driven woken slots signaled directly by C sync primitives.
        //    Verify packed (slot << 32 | epoch) to drop stale wakeups after timeouts.
        var wtok: i64 = -1;
        var wreason: i64 = 0;
        while baguio_coro_pop_woken(rt.handle, worker_id, wtok, wreason) {
            let s = coro_token_slot(wtok);
            let ep = coro_token_epoch(wtok);
            if s >= 0 && s < slot_epoch.len && slot_waiting[s] && slot_epoch[s] == ep {
                coro_bump_epoch(slot_epoch, slot_waiting, slot_select, s);
                if active_waiters > 0 { active_waiters--; }
                ready.push(CoroReadyItem { slot: s, ev: coro_event_from_reason(wreason) });
            }
        }

        // Compact ready queue when head passes half or empties.
        if ready_head > 0 && ready_head >= ready.len {
            ready.clear();
            ready_head = 0;
        } else if ready_head >= 128 && ready_head * 2 >= ready.len {
            let rem = ready.len - ready_head;
            for k in rem {
                ready[k] = ready[ready_head + k];
            }
            ready.resize(rem, CoroReadyItem { slot: -1, ev: Event.Ready });
            ready_head = 0;
        }

        // 3. Cooperative work-stealing offload: if sibling workers are parked
        //    or local queue exceeds 256, migrate half of our ready frames.
        let ready_count = ready.len - ready_head;
        if baguio_coro_should_offload(rt.handle, worker_id, ready_count) {
            let to_move = (ready_count + 1) / 2;
            var moved: i64 = 0;
            while moved < to_move && ready_head < ready.len {
                let item = ready[ready_head];
                ready_head++;
                coro_bump_epoch(slot_epoch, slot_waiting, slot_select, item.slot);
                qput(CoroEnvelope<T> { coord: rt.handle, ev: item.ev, frame: pool.items[item.slot] });
                pool.free(item.slot);
                moved++;
            }
            if moved > 0 {
                baguio_coro_notify_handoff(rt.handle, moved);
            }
        }

        // 4. Pick next coroutine to poll:
        //    - Every 61 ticks check shared handoff queue for fairness.
        //    - Otherwise LIFO slot (capped at 31 consecutive polls).
        //    - Otherwise local FIFO ready queue.
        //    - Otherwise steal a batch from shared handoff queue.
        var cur_slot: i64 = -1;
        var cur_ev: Event = Event.Ready;

        if (tick % 61) == 0 {
            // Periodic non-blocking I/O poll so CPU-bound coroutine bursts never starve sockets.
            baguio_coro_io_poll(rt.handle, worker_id);
            let env, got = qpoll<CoroEnvelope<T>>();
            if got {
                if env.coord == rt.handle {
                    baguio_coro_handoff_taken(rt.handle, 1);
                    cur_slot = pool.alloc_index(env.frame);
                    coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                    cur_ev = env.ev;
                } else {
                    qput(env);
                }
            }
        }

        if cur_slot < 0 && lifo_slot >= 0 {
            if lifo_polls < 31 {
                cur_slot = lifo_slot;
                cur_ev = lifo_ev;
                lifo_slot = -1;
                lifo_polls++;
            } else {
                ready.push(CoroReadyItem { slot: lifo_slot, ev: lifo_ev });
                lifo_slot = -1;
                lifo_polls = 0;
            }
        }

        if cur_slot < 0 && ready_head < ready.len {
            lifo_polls = 0;
            cur_slot = ready[ready_head].slot;
            cur_ev = ready[ready_head].ev;
            ready_head++;
        }

        if cur_slot < 0 {
            lifo_polls = 0;
            // Steal / drain a batch from the handoff queue (up to 32 frames).
            var stolen: i64 = 0;
            while stolen < 32 {
                let env, got = qpoll<CoroEnvelope<T>>();
                guard got else { break; }
                if env.coord != rt.handle {
                    qput(env);
                    break;
                }
                baguio_coro_handoff_taken(rt.handle, 1);
                let s = pool.alloc_index(env.frame);
                coro_bump_epoch(slot_epoch, slot_waiting, slot_select, s);
                if cur_slot < 0 {
                    cur_slot = s;
                    cur_ev = env.ev;
                } else {
                    ready.push(CoroReadyItem { slot: s, ev: env.ev });
                }
                stolen++;
            }
            if stolen > 0 {
                baguio_coro_record_steal(rt.handle, worker_id, stolen);
            }
        }

        // 5. If we have a runnable coroutine, resume it!
        if cur_slot >= 0 {
            baguio_coro_record_poll(rt.handle, worker_id);
            let step = F(pool.items[cur_slot], cur_ev);
            let w = step.wait;
            if !step.suspended {
                coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                pool.free(cur_slot);
                baguio_coro_task_done(rt.handle);
            } else {
                match w {
                    YieldNow => {
                        ready.push(CoroReadyItem { slot: cur_slot, ev: Event.Ready });
                    },
                    SleepNs s => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        timers.push(CoroTimerItem {
                            deadline_ns: now_ns() + s.ns,
                            slot: cur_slot,
                            epoch: ep,
                            has_sync_waiter: false,
                            ..
                        });
                    },
                    SleepMs s => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        timers.push(CoroTimerItem {
                            deadline_ns: now_ns() + s.ms * NS_PER_MS,
                            slot: cur_slot,
                            epoch: ep,
                            has_sync_waiter: false,
                            ..
                        });
                    },
                    SleepUntil s => {
                        if s.deadline_ns <= now_ns() {
                            ready.push(CoroReadyItem { slot: cur_slot, ev: Event.Timeout });
                        } else {
                            let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                            slot_waiting[cur_slot] = true;
                            timers.push(CoroTimerItem {
                                deadline_ns: s.deadline_ns,
                                slot: cur_slot,
                                epoch: ep,
                                has_sync_waiter: false,
                                ..
                            });
                        }
                    },
                    ChannelRecv r => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_chan_register_recv_coro_waker(r.ch.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    ChannelSend s => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_chan_register_send_coro_waker(s.ch.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Notify n => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_notify_register_coro_waker(n.notify.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Semaphore sm => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_sem_register_coro_waker(sm.sem.handle, rt.handle, worker_id, tok, sm.permits);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Oneshot o => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_oneshot_register_coro_waker(o.os.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Cancelled c => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_cancel_token_register_coro_waker(c.token.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    TaskTracker tr => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_tracker_register_coro_waker(tr.tracker.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    JoinSet js => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_join_set_register_coro_waker(js.js.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Join j => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_join_register_coro_waker(j.handle.rt, j.handle.task_id, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    TimeoutRecv tr => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_chan_register_recv_coro_waker(tr.ch.handle, rt.handle, worker_id, tok);
                        if rc != CORO_WAIT_PARKED {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        } else if tr.deadline_ns <= now_ns() {
                            coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                            ready.push(CoroReadyItem { slot: cur_slot, ev: Event.Timeout });
                        } else {
                            active_waiters++;
                            timers.push(CoroTimerItem {
                                deadline_ns: tr.deadline_ns,
                                slot: cur_slot,
                                epoch: ep,
                                has_sync_waiter: true,
                                ..
                            });
                        }
                    },
                    TimeoutNotify tn => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_notify_register_coro_waker(tn.notify.handle, rt.handle, worker_id, tok);
                        if rc != CORO_WAIT_PARKED {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        } else if tn.deadline_ns <= now_ns() {
                            coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                            ready.push(CoroReadyItem { slot: cur_slot, ev: Event.Timeout });
                        } else {
                            active_waiters++;
                            timers.push(CoroTimerItem {
                                deadline_ns: tn.deadline_ns,
                                slot: cur_slot,
                                epoch: ep,
                                has_sync_waiter: true,
                                ..
                            });
                        }
                    },
                    TimeoutOneshot to => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_oneshot_register_coro_waker(to.os.handle, rt.handle, worker_id, tok);
                        if rc != CORO_WAIT_PARKED {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        } else if to.deadline_ns <= now_ns() {
                            coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                            ready.push(CoroReadyItem { slot: cur_slot, ev: Event.Timeout });
                        } else {
                            active_waiters++;
                            timers.push(CoroTimerItem {
                                deadline_ns: to.deadline_ns,
                                slot: cur_slot,
                                epoch: ep,
                                has_sync_waiter: true,
                                ..
                            });
                        }
                    },
                    TimeoutJoin tj => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_join_register_coro_waker(tj.handle.rt, tj.handle.task_id, rt.handle, worker_id, tok);
                        if rc != CORO_WAIT_PARKED {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        } else if tj.deadline_ns <= now_ns() {
                            coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                            ready.push(CoroReadyItem { slot: cur_slot, ev: Event.Timeout });
                        } else {
                            active_waiters++;
                            timers.push(CoroTimerItem {
                                deadline_ns: tj.deadline_ns,
                                slot: cur_slot,
                                epoch: ep,
                                has_sync_waiter: true,
                                ..
                            });
                        }
                    },
                    Mutex m => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_mutex_register_coro_waker(m.mutex.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    RwRead rw => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_rwlock_register_read_coro_waker(rw.rw.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    RwWrite rw => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_rwlock_register_write_coro_waker(rw.rw.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Watch wa => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_watch_register_coro_waker(wa.rx.handle, wa.rx.seen_version, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Broadcast bc => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_broadcast_register_coro_waker(bc.rx.handle, bc.rx.next_seq, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    UnboundedRecv ur => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_unbounded_register_recv_coro_waker(ur.ch.handle, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    IoReadable r => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_io_register_readable_coro_waker(r.io.drv, r.io.id, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    IoWritable w => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        let rc = baguio_io_register_writable_coro_waker(w.io.drv, w.io.id, rt.handle, worker_id, tok);
                        if rc == CORO_WAIT_PARKED {
                            active_waiters++;
                        } else {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem { slot: cur_slot, ev: coro_event_from_wait_rc(rc) });
                        }
                    },
                    Select sl => {
                        let ep = coro_bump_epoch(slot_epoch, slot_waiting, slot_select, cur_slot);
                        slot_waiting[cur_slot] = true;
                        let tok = coro_pack_token(cur_slot, ep);
                        var reason: i64 = WAKE_READY;
                        var sel_h: u64 = 0;
                        let branch = baguio_select_watch_coro(sl.spec, rt.handle, worker_id, tok, reason, sel_h);
                        if branch >= 0 {
                            slot_waiting[cur_slot] = false;
                            ready.push(CoroReadyItem {
                                slot: cur_slot,
                                ev: Event.Selected { branch: branch, reason: reason },
                            });
                        } else {
                            active_waiters++;
                            slot_select[cur_slot] = sel_h;
                            // If no Runtime timing wheel is attached, arm earliest local timeout branch.
                            if sl.spec.rt_handle == 0 {
                                var best_branch: i64 = -1;
                                var best_dl: i64 = 0;
                                var bi: i64 = 0;
                                while bi < sl.spec.len && bi < SELECT_MAX_BRANCHES {
                                    let b = sl.spec.branches[bi];
                                    if b.kind == SEL_TIMEOUT_AT {
                                        let dl = b.extra as i64;
                                        if best_branch < 0 || dl < best_dl {
                                            best_branch = bi;
                                            best_dl = dl;
                                        }
                                    }
                                    bi++;
                                }
                                if best_branch >= 0 {
                                    timers.push(CoroTimerItem {
                                        deadline_ns: best_dl,
                                        slot: cur_slot,
                                        epoch: ep,
                                        has_sync_waiter: true,
                                        select_handle: sel_h,
                                        select_branch: best_branch,
                                    });
                                }
                            }
                        }
                    },
                }
            }
            continue;
        }

        // 6. Nothing ready right now: compute earliest active local timer deadline
        //    and park at 0% CPU until a timer, sync event, handoff, or shutdown fires.
        var next_dl: i64 = 0;
        for t in timers {
            let alive_timer = t.slot >= 0 && t.slot < slot_epoch.len &&
                              slot_waiting[t.slot] && slot_epoch[t.slot] == t.epoch;
            if alive_timer && (next_dl == 0 || t.deadline_ns < next_dl) {
                next_dl = t.deadline_ns;
            }
        }

        if timers.len == 0 && active_waiters == 0 && baguio_coro_is_shutdown(rt.handle) {
            break;
        }

        let alive = baguio_coro_park_until(rt.handle, worker_id, next_dl);
        if !alive && timers.len == 0 && active_waiters == 0 {
            break;
        }
    }
}
