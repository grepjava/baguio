# baguio — Phased Roadmap to Tokio Parity

This document defines a phased engineering plan to bring **`baguio`** from its current work-stealing scheduler core to full functional parity with Rust's **Tokio** runtime while remaining idiomatic to **The Goose Programming Language** (C11 package sidecar via `baguio.build`, isolated `thread_fn` worker memory, flat value semantics, and native `coro fn` coroutines).

---

## Current Baseline (Phase 0 — Complete)

| Area | Current Implementation |
|---|---|
| Work-stealing engine | 256-slot lock-free per-worker ring buffers (`[steal:32\|real:32]` + `tail`), half-batch stealing, 128-task batch overflow, LIFO slot (cap 31), global injection queue (poll every 61 ticks), searching throttle + cascade unpark + Dekker pre-park verification (`src/baguio.c`). |
| Task execution | Segmented task slab (1024/chunk, 128B SBO), atomic state machine, worker-private settle tracking, cooperative budget (`128`), `JoinHandle` blocking + async wakers, cancellation (`runtime.goose`). |
| Coroutines | Multi-threaded `CoroRuntime` for Goose `coro fn` frames with LIFO slot, cooperative half-batch offloading/stealing, local timers, and wait events (`coro.goose`). |
| Timers | Monotonic `CLOCK_MONOTONIC` binary min-heap integrated into worker parking (`time.goose`). |
| Sync primitives | Task-aware `Oneshot`, bounded MPMC/MPSC `Channel`, `Notify`, `Semaphore`, `Barrier` (`sync.goose`). |
| Verification | 6 automated test suites (`test/run_tests.sh`), 5 examples + benchmarks (~2.37M tasks/s, linear 8-worker work-stealing scaling, ~3.8M MPMC channel msgs/s). |

---

## Phase Dependency Overview

```
Phase 1 (Slab Recycling, Lifecycle & Event-Driven Coro Wakers)
   ├──► Phase 2 (Blocking Thread Pool: spawn_blocking / block_in_place)
   │       └──► Phase 6 (Async OS: fs, process, signal)
   ├──► Phase 3 (O(1) Hierarchical Timing Wheel & Time Combinators)
   ├──► Phase 4 (Full Sync Suite + Select / Join Combinators)
   └──► Phase 5 (epoll / kqueue / IOCP I/O Reactor & Networking)
           └──► Phase 6 (Async OS: fs, process, signal)
                   └──► Phase 7 (Windows/macOS Parity, Telemetry, Task Dumps & Soak Suite)
```

---

## Phase 1: Production Scheduler Hardening & Unbounded Lifetime

**Parity Target:** Infinite-uptime task allocation, `JoinSet`, `CancellationToken`, `TaskTracker`, `shutdown_timeout`, current-thread runtime, and zero-polling `CoroRuntime` wakers.

### 1.1 Generation-Tagged Task Slab Recycling
Currently task slots in `src/baguio.c` grow monotonically up to `4096 * 1024` (~4.19M) tasks. Long-running servers require unbounded task lifetimes with ABA protection:
- Encode `task_id` as `(generation:32 << 32) | slot_index:32` (never `0`).
- Add a 2-bit refcount (`REF_SCHEDULER | REF_JOIN_HANDLE`) on `bg_task_t`:
  - `baguio_task_release(rt, task_id)` drops `REF_JOIN_HANDLE` (detached spawns never set it).
  - Completing/cancelling a task drops `REF_SCHEDULER`.
  - When both bits clear, increment `t->generation`, reset payload/result buffers (retaining small-buffer capacity), and push `slot_index` onto a per-worker / sharded freelist.
- All task lookups (`rt_get_task`) validate `t->generation == (task_id >> 32)` so stale handles fail safely with `BAGUIO_JOIN_CANCELLED`.

### 1.2 Structured Task Lifecycle Primitives
- **`shutdown_timeout(rt, timeout_ns) -> bool`:** Graceful drain that escalates to `shutdown_now` if in-flight tasks do not reach zero before the monotonic deadline.
- **`CancellationToken`:** Hierarchical parent/child tree (`child_token()`, `cancel()`, `is_cancelled()`, `watch_cancel(ctx)` + `Wait.Cancelled`) matching `tokio_util::sync::CancellationToken`.
- **`JoinSet`:** Dynamic set of spawned `JoinHandle`s supporting `join_next` (blocking & async waker), `try_join_next`, `abort_all`, and `len`.
- **`TaskTracker`:** Wait for all tracked tasks to complete after closing (`track`, `close`, `wait`).
- **Current-thread runtime (`runtime_current_thread` + `block_on`):** Single-threaded zero-steal executor mode for lightweight CLI tools and deterministic tests.

### 1.3 Event-Driven Wakers for `CoroRuntime`
Currently `coro.goose` re-checks suspended sync waiters (`ChannelRecv`, `ChannelSend`, `Notify`, `Semaphore`) on a 200 µs timer poll. Replace with direct event-driven wakeups:
- Extend C sync primitives (`Channel`, `Notify`, `Semaphore`, `Oneshot`, `CancellationToken`) to support a lightweight `coro_waker` (`coord_handle`, `worker_id`, `slot_id`) alongside runtime `task_id` wakers.
- Add a per-worker lock-free/mutex-guarded woken-slot ring in `bg_coro_coord_t` that directly signals `c->cv` on wake.
- Eliminate the 200 µs poll timeout in `coro_worker_loop` so idle coroutine workers sleep at 0% CPU until an exact timer or sync event fires.

### Deliverables & Acceptance Criteria
- **Files:** Updates to `include/baguio.h`, `src/baguio.c`, `runtime.goose`, `coro.goose`; new `task.goose` (`JoinSet`, `CancellationToken`, `TaskTracker`).
- **Tests:**
  - `test_slab_recycle.goose`: Spawn and join 10,000,000+ tasks on a 4-worker runtime verifying bounded RSS (< 16 MB) and stale `JoinHandle` safety.
  - `test_lifecycle.goose`: Verify `shutdown_timeout`, hierarchical `CancellationToken`, `JoinSet` out-of-order completion, and `TaskTracker`.
  - `test_coro_wakers.goose`: Verify sub-millisecond wakeup latency and 0 spurious polls on idle `CoroRuntime` waiters.

---

## Phase 2: Dedicated Blocking Thread Pool (`tokio::task::spawn_blocking`)

**Parity Target:** `tokio::task::spawn_blocking`, `tokio::task::block_in_place`, configurable `max_blocking_threads` and `thread_keep_alive`.

### 2.1 Dynamic Blocking Pool (`src/baguio_blocking.c`)
- Extend `Config` with:
  - `max_blocking_threads` (default `512`)
  - `blocking_keep_alive_ms` (default `10_000`)
- Maintain a FIFO queue of blocking jobs + dynamic OS thread pool:
  - Spawn a new blocking OS thread on demand when all existing blocking threads are busy and `active_threads < max_blocking_threads`.
  - Idle blocking threads exit automatically after `blocking_keep_alive_ms` with no work.
- Blocking jobs allocate a standard `JoinHandle` in the runtime's task slab so async tasks on worker threads can `watch_join(ctx, handle)` and resume automatically on a worker thread when the blocking job finishes.
- Support both C-level native blocking jobs (used internally by Phase 6 `fs.goose`) and Goose `thread_fn` blocking workers for arbitrary Goose blocking functions.

### 2.2 Graceful Drain & Metrics
- Integrate blocking pool draining into `shutdown` and `shutdown_timeout` (wait for mandatory blocking tasks to finish before returning).
- Add blocking pool counters to `Metrics`: `blocking_threads_alive`, `blocking_threads_idle`, `blocking_queue_depth`.

### Deliverables & Acceptance Criteria
- **Files:** `src/baguio_blocking.c`, `blocking.goose`, updates to `baguio.build`, `include/baguio.h`, `runtime.goose`.
- **Tests:** `test_blocking_pool.goose` — launch 200 concurrent 50ms blocking jobs on a 2-worker runtime and verify async worker tasks continue completing with < 1ms latency throughout, plus idle thread scale-down verification.

---

## Phase 3: $O(1)$ Hierarchical Timing Wheel & Time Combinators (`tokio::time`)

**Parity Target:** Tokio's 6-level hierarchical hashed timer wheel, `Interval` with missed-tick policies, `timeout` / `timeout_at`, and deterministic paused/mock time.

### 3.1 Hierarchical Hashed Timing Wheel (`src/baguio_timer.c`)
Replace the mutex-protected binary min-heap (`bg_timer_wheel_t`) with Tokio's exact 6-level hierarchical wheel:
- **Geometry:** 6 levels × 64 slots per level (`1 ms`, `64 ms`, `4.096 s`, `262.144 s`, `16,777 s`, `~12.4 days`; max span ~2.18 years).
- **Occupancy bitmask:** One `uint64_t` bitmap per level; finding the next firing slot is a single `ctzll` instruction ($O(1)$).
- **Intrusive doubly-linked slot lists:** $O(1)$ insert, $O(1)$ cancel, amortized $O(1)$ cascade on level rollover.
- **Shard / lock minimization:** Pre-allocated slab of timer nodes with generation-checked `timer_id` handles (zero `malloc` on hot paths).

### 3.2 High-Level Time Combinators (`time.goose` & `coro.goose`)
- **`Interval`:** `interval_new(rt, period_ns)` / `interval_at(rt, start_ns, period_ns)` with `MissedTickBehavior`:
  - `Burst` (fire immediately to catch up)
  - `Delay` (reset next deadline to `now + period`)
  - `Skip` (advance to next aligned multiple of `period`)
- **`timeout_ms` / `timeout_at`:**
  - For `Runtime` tasks: pair any waker registration with a timer ID; `ctx.wake_reason == WAKE_TIMEOUT` distinguishes expiry from readiness.
  - For `CoroRuntime`: `Wait.Timeout { inner, deadline_ns }` returning `Event.Timeout` vs `Event.Ready`.

### 3.3 Deterministic Mock Clock (`tokio::time::pause`)
- Add `Config.start_paused` plus `time_pause(rt)`, `time_advance_ns(rt, delta)`, `time_resume(rt)`:
  - When paused, `baguio_clock_ns_rt(rt)` reads an atomic virtual clock instead of `CLOCK_MONOTONIC`.
  - Optional auto-advance: when all workers are parked and no external work is pending, automatically jump virtual time to the next wheel deadline (matching Tokio's `start_paused = true` test behavior).

### Deliverables & Acceptance Criteria
- **Files:** `src/baguio_timer.c`, updates to `baguio.build`, `include/baguio.h`, `time.goose`, `coro.goose`.
- **Tests & Benchmarks:**
  - `test_timer_wheel.goose`: 100,000 concurrent timers across all 6 wheel levels (1ms to multi-hour virtual deadlines via paused clock), random cancellations, and `Interval` `Burst`/`Delay`/`Skip` accuracy.
  - Benchmark: > 2M timer insert+cancel ops/sec.

---

## Phase 4: Complete Sync Suite & Multi-Branch Combinators (`tokio::sync`, `select`, `join`)

**Parity Target:** `Mutex`, `RwLock`, `watch`, `broadcast`, unbounded `mpsc`, plus `select` and `join` combinators.

### 4.1 Additional Task-Aware Sync Primitives (`src/baguio_sync.c`, `sync.goose`)
- **Async `Mutex`:** Fair FIFO waiter queue (`try_lock`, `lock_blocking`, `watch_lock`, `unlock` with ownership handoff so woken task doesn't starve under contention).
- **Async `RwLock`:** Fair reader-writer lock (`try_read`, `try_write`, `watch_read`, `watch_write`, `read_unlock`, `write_unlock`) preventing writer starvation when readers stream continuously.
- **`Watch` channel:** Single-value state broadcast with monotonic `version: u64`; receivers track `last_seen_version` and wake only when `current_version != last_seen_version` (zero message loss on slow readers).
- **`Broadcast` channel:** Fixed-capacity ring buffer with per-receiver cursor `next_seq: u64`; returns `CH_LAGGED { skipped }` when a slow receiver falls behind by more than capacity.
- **Unbounded `Mpsc` channel:** Segmented chunked linked queue (32 items/chunk) with zero-blocking `send` and async/blocking `recv`.

### 4.2 Multi-Branch `Select` & `Join` Combinators
Because Goose does not have Rust procedural macros like `tokio::select!`, expose a clean, zero-overhead **first-class `Select` API**:
- **C-side `bg_select_set_t`:** Register a task (or coroutine) on $K$ heterogeneous wait sources (channel recv/send, oneshot, notify, timer deadline, cancellation token, or Phase 5 I/O readiness) under a shared atomic `claimed` flag so **at most one branch wins** and wakes the task with the winning `branch_index`; losing wakers auto-deregister cleanly.
- **Goose API:**
  - `Runtime`: `SelectBuilder` -> `on_recv(ch)`, `on_send(ch)`, `on_oneshot(o)`, `on_notify(n)`, `on_timeout_ms(ms)`, `on_cancel(tok)` -> `watch_select(ctx)` (delivers winning branch index in `ctx.wake_reason`).
  - `CoroRuntime`: `yield baguio::wait_select(branches)` -> resumes with `Event.Selected { branch, event }` with randomized branch polling order (matching Tokio's `biased` vs fair random `select!`).
- **Structured `JoinAll`:** Helper over `JoinHandle[:]` / `JoinSet` collecting all results or failing fast (`try_join_all`).

### Deliverables & Acceptance Criteria
- **Files:** `src/baguio_sync.c`, updates to `include/baguio.h`, `sync.goose`, `coro.goose`; new `select.goose`.
- **Tests:**
  - `test_sync_extended.goose`: Contended `Mutex` fairness, `RwLock` concurrent readers + exclusive writers, `Watch` version updates, `Broadcast` fan-out + lag recovery, unbounded `Mpsc`.
  - `test_select.goose`: Racing bounded channels against timeouts and `CancellationToken`, verifying zero waker leaks and fair randomized branch selection.

---

## Phase 5: Async I/O Reactor & Networking (`tokio::net`, `tokio::io`)

**Parity Target:** `mio`-style edge-triggered I/O reactor integrated directly into worker parking, plus `TcpListener`, `TcpStream`, `UdpSocket`, and Unix sockets.

### 5.1 Lock-Step I/O Driver Integrated with Worker Parking (`src/baguio_io.c`)
Follow Tokio's exact **driver-lease** architecture so there is **no dedicated background I/O thread**:
- Platform backends:
  - **Linux:** `epoll_create1(EPOLL_CLOEXEC)` + `EPOLLET | EPOLLIN | EPOLLOUT | EPOLLRDHUP`.
  - **macOS / BSD:** `kqueue()` + `EVFILT_READ` / `EVFILT_WRITE` with `EV_CLEAR`.
  - **Windows (Phase 7):** `WSAPoll` / IOCP via `wepoll`-style readiness shim.
- **Driver Lease (`rt->io_driver_lock`):**
  - When a worker is about to park in `baguio_worker_next`, it tries to acquire `io_driver_lock`.
  - The worker that acquires it blocks in `epoll_wait` / `kevent` using the next timer wheel deadline as its timeout (woken early via an `eventfd` / self-pipe when external tasks are injected or shutdown starts).
  - Non-driver workers park normally on `park_cv`.
  - When I/O events arrive, the driver updates atomic readiness bitmasks on each `bg_io_reg_t`, wakes all registered reader/writer tasks/coroutines, releases `io_driver_lock`, and immediately begins polling work!
- **Per-FD Registration (`bg_io_reg_t`):**
  - Generation-tagged slab entry holding `fd`, atomic `readiness` bits (`READABLE | WRITABLE | READ_CLOSED | WRITE_CLOSED | ERROR`), and reader/writer waker lists.
  - Edge-triggered readiness clearing: `try_read` / `try_write` clears `READABLE`/`WRITABLE` only upon `EAGAIN`/`EWOULDBLOCK`, avoiding redundant `epoll_ctl` syscalls.

### 5.2 Networking & Buffered I/O (`net.goose`, `io.goose`)
- **`TcpListener`:** `tcp_bind(rt, addr, port)`, `try_accept`, `watch_accept`, `local_addr`, `close`.
- **`TcpStream`:** `tcp_connect` (non-blocking connect + `SO_ERROR` check), `try_read`, `try_write`, `watch_readable`, `watch_writable`, `set_nodelay`, `shutdown_write`, `close`.
- **`UdpSocket`:** `udp_bind`, `try_send_to`, `try_recv_from`, `watch_readable`, `watch_writable`.
- **`UnixListener` / `UnixStream`:** POSIX domain sockets on Linux/macOS.
- **`CoroRuntime` integration:** Add `Wait.IoReadable { io }` and `Wait.IoWritable { io }` so users write straight-line async socket handlers as Goose `coro fn`s (e.g. an async HTTP or Redis server running across all CPU cores!).
- **Buffered I/O (`io.goose`):** `BufReader` (`read_line`, `read_exact`), `BufWriter` (`write_all`, `flush`), and `io_copy` (bidirectional stream copy).

### Deliverables & Acceptance Criteria
- **Files:** `src/baguio_io.c`, `net.goose`, `io.goose`, updates to `baguio.build`, `include/baguio.h`, `src/baguio.c`, `coro.goose`.
- **Tests & Examples:**
  - `test_tcp_echo.goose`: Multi-threaded TCP echo server handling 500 concurrent client connections with half-close, backpressure, and `timeout` cancellation.
  - `test_udp.goose`: Async UDP ping-pong & multicast.
  - `examples/echo_server.goose` & `examples/http_server.goose`: Multi-core `coro fn` TCP/HTTP server benchmark.

---

## Phase 6: Async OS Integrations (`tokio::fs`, `tokio::process`, `tokio::signal`)

**Parity Target:** Non-blocking filesystem, subprocess management, and OS signal handling.

### 6.1 Async Filesystem (`fs.goose`)
- Built on the Phase 2 `spawn_blocking` pool (matching Tokio's default cross-platform `tokio::fs` strategy):
  - One-shot helpers: `fs::read(rt, path)`, `fs::read_to_string(rt, path)`, `fs::write(rt, path, data)`, `fs::copy`, `fs::rename`, `fs::remove_file`, `fs::create_dir_all`, `fs::metadata`, `fs::read_dir`.
  - Handle-based `fs::File`: `open`, `create`, `read`, `write`, `seek`, `sync_all`, `sync_data`, `close`.
- Optional future extension: Linux `io_uring` backend behind a build flag (`-DBAGUIO_IO_URING`).

### 6.2 Async Subprocesses (`process.goose`, `src/baguio_process.c`)
- `Command` builder (`arg`, `env`, `current_dir`, `stdin`/`stdout`/`stderr` piped/null/inherit, `kill_on_drop`).
- Non-blocking pipe FDs registered directly into the Phase 5 I/O reactor (`ChildStdin`, `ChildStdout`, `ChildStderr`).
- Async child exit notification via `pidfd_open` (Linux 5.3+) or `SIGCHLD` + self-pipe fallback, integrated into the Phase 5 reactor for zero-polling `child.wait()`.

### 6.3 Async Signals (`signal.goose`, `src/baguio_signal.c`)
- Linux `signalfd` / POSIX self-pipe signal handler registered into the Phase 5 reactor.
- `signal::ctrl_c(rt)` and `signal::unix(rt, sig_num)` (`SIGTERM`, `SIGHUP`, `SIGUSR1`, `SIGUSR2`) waking tasks/coroutines cleanly for graceful server shutdown.

### Deliverables & Acceptance Criteria
- **Files:** `src/baguio_process.c`, `src/baguio_signal.c`, `fs.goose`, `process.goose`, `signal.goose`.
- **Tests:**
  - `test_fs.goose`: Concurrent async file read/write/rename/dir-walk without blocking worker threads.
  - `test_process.goose`: Spawn child processes streaming stdin/stdout through reactor pipes and verifying exit codes + `kill_on_drop`.
  - `test_signal.goose`: Self-deliver `SIGUSR1`/`SIGTERM` and verify clean wakeup and `shutdown_timeout` teardown.

---

## Phase 7: Cross-Platform Support, Diagnostics & Production Hardening

**Parity Target:** Windows/macOS parity, `tokio::runtime::RuntimeMetrics` histograms, live task dump diagnostics, and sanitizer/soak verification.

### 7.1 Full Cross-Platform Parity
- **Windows backend (`src/baguio_os_win.h`):**
  - Replace POSIX primitives with `SRWLOCK`, `CONDITION_VARIABLE`, `QueryPerformanceCounter`, `SleepConditionVariableSRW`.
  - Wire Winsock2 (`ws2_32`) readiness/IOCP into `src/baguio_io.c` and set `c_libs_windows = ["ws2_32"]` in `baguio.build`.
- **macOS verification:** Validate `kqueue`, `mach_absolute_time` / `CLOCK_MONOTONIC`, and `pthread` parking on Apple Silicon & x86_64.

### 7.2 Deep Telemetry & Task Dump Diagnostics
- **Extended `RuntimeMetrics`:**
  - Per-worker busy duration (`busy_duration_ns`), poll-duration HDR histogram buckets (10 µs .. 100 ms), global injection queue depth, active timer count, active I/O registrations, and blocking pool stats.
- **Task Dump / Deadlock Inspector (`baguio::dump_tasks(rt)`):**
  - Snapshot all live tasks in the slab: `task_id`, state (`RUNNING` / `NOTIFIED` / `PARKED`), poll count, age since spawn, time since last poll, and current wait resource (timer deadline, channel handle, socket FD, mutex handle) — analogous to `tokio::runtime::Handle::dump`.

### 7.3 Sanitizer, Stress & Parity Benchmark Suite
- Run the entire C engine and test suite under **AddressSanitizer (ASan)**, **UndefinedBehaviorSanitizer (UBSan)**, and **ThreadSanitizer (TSan)** with zero findings.
- Add 60-second soak tests combining work-stealing spawns, slab recycling, 50k timers, MPMC/broadcast channels, `select`, `spawn_blocking`, and live TCP connections.
- Publish comparative benchmarks against Tokio (raw spawn throughput, work-stealing scaling, ping-pong channel latency, timer churn, TCP echo RPS).

### Deliverables & Acceptance Criteria
- **Files:** `src/baguio_os_win.h`, `metrics.goose`, `test/run_sanitizers.sh`, `examples/http_bench.goose`, updated `baguio.build` and `README.md`.
- **Exit Gate:** 100% pass across Linux/macOS/Windows, zero ASan/UBSan/TSan warnings, zero memory growth over 10M+ recycled tasks, and complete Tokio feature parity matrix in `README.md`.

---

## Summary Parity Matrix

| Tokio Module / Feature | Phase 0 (Now) | Target Phase |
|---|---|---|
| Multi-threaded work-stealing scheduler (`local`, `LIFO`, `inject`, `steal`, `park`) | Complete | — |
| `JoinHandle`, `cancel`, cooperative budget | Complete | — |
| Unbounded task slab recycling + `JoinSet` / `CancellationToken` / `TaskTracker` | — | **Phase 1** |
| Current-thread runtime + `shutdown_timeout` | — | **Phase 1** |
| Event-driven `CoroRuntime` wakers (zero 200 µs polling) | — | **Phase 1** |
| `spawn_blocking` / `block_in_place` dynamic blocking pool | — | **Phase 2** |
| $O(1)$ 6-level hierarchical timer wheel, `Interval`, `timeout`, mock clock | Min-heap only | **Phase 3** |
| `Oneshot`, bounded `Channel`, `Notify`, `Semaphore`, `Barrier` | Complete | — |
| `Mutex`, `RwLock`, `watch`, `broadcast`, unbounded `mpsc`, `select` / `join` | — | **Phase 4** |
| `epoll`/`kqueue`/IOCP I/O reactor, `Tcp`/`Udp`/`Unix`, `BufReader`/`BufWriter` | — | **Phase 5** |
| `fs`, `process`, `signal` | — | **Phase 6** |
| Windows backend, poll histograms, task dump, ASan/TSan soak suite | POSIX only | **Phase 7** |
