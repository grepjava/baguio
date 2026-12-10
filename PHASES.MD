# baguio — Phased Roadmap to Tokio Parity

This document defines a phased engineering plan to bring **`baguio`** from its core work-stealing scheduler to full functional parity with Rust's **Tokio** runtime while remaining idiomatic to **The Goose Programming Language** (C11 package sidecar via `baguio.build`, isolated `thread_fn` worker memory, flat value semantics, and native `coro fn` coroutines).

---

## Progress Tracker

| Phase | Scope | Status | Verification |
|---|---|---|---|
| **Phase 0** | Core work-stealing scheduler, timers, sync, `CoroRuntime` | **Complete** | 6/6 baseline tests, 5 examples |
| **Phase 1** | Slab recycling, lifecycle primitives, event-driven `CoroRuntime` wakers | **Complete** | 9/9 tests (`test_slab_recycle`: 10.1M tasks / 3 MB RSS; `test_lifecycle`; `test_coro_wakers`: 0 spurious polls, ~10 µs avg wakeup) |
| **Phase 2** | Dedicated blocking thread pool (`spawn_blocking` / `block_in_place`) | **Complete** | 10/10 tests (`test_blocking_pool`: 200×50ms in 55 ms, 7–13 µs async latency, idle scale-down to 0, `block_in_place` offload, `shutdown_timeout` drain) |
| **Phase 3** | $O(1)$ 6-level hierarchical timing wheel, `Interval`, `timeout`, mock clock | **Complete** | 11/11 tests (`test_timer_wheel`: 100k timers across 6 levels / 313 virtual days in 64–85 ms, 28M–45M ops/s insert+cancel, `Interval` Burst/Delay/Skip, ABA-free `CoroRuntime` timeouts) |
| **Phase 4** | Extended sync (`Mutex`, `RwLock`, `Watch`, `Broadcast`, unbounded `Mpsc`) & `Select` / `JoinAll` | Planned | — |
| **Phase 5** | `epoll` / `kqueue` I/O reactor & networking (`Tcp`, `Udp`, `Unix`, buffered I/O) | Planned | — |
| **Phase 6** | Async OS integrations (`fs`, `process`, `signal`) | Planned | — |
| **Phase 7** | Cross-platform Windows/macOS parity, telemetry histograms, task dump, sanitizer/soak suite | Planned | — |

---

## Current Baseline (Phase 0 — Complete)

| Area | Current Implementation |
|---|---|
| Work-stealing engine | 256-slot lock-free per-worker ring buffers (`[steal:32\|real:32]` + `tail`), half-batch stealing, 128-task batch overflow, LIFO slot (cap 31), global injection queue (poll every 61 ticks), searching throttle + cascade unpark + Dekker pre-park verification (`src/baguio.c`). |
| Task execution | Segmented task slab (1024/chunk, 128B SBO), atomic state machine, worker-private settle tracking, cooperative budget (`128`), `JoinHandle` blocking + async wakers, cancellation (`runtime.goose`). |
| Coroutines | Multi-threaded `CoroRuntime` for Goose `coro fn` frames with LIFO slot, cooperative half-batch offloading/stealing, local timers, and wait events (`coro.goose`). |
| Timers | Monotonic `CLOCK_MONOTONIC` binary min-heap integrated into worker parking (`time.goose`) — upgraded to $O(1)$ 6-level wheel in Phase 3. |
| Sync primitives | Task-aware `Oneshot`, bounded MPMC/MPSC `Channel`, `Notify`, `Semaphore`, `Barrier` (`sync.goose`). |
| Verification | 6 automated test suites (`test/run_tests.sh`), 5 examples + benchmarks (~2.37M tasks/s, linear 8-worker work-stealing scaling, ~3.8M MPMC channel msgs/s). |

---

## Phase Dependency Overview

```
Phase 1 (Slab Recycling, Lifecycle & Event-Driven Coro Wakers)       [COMPLETE]
   ├──► Phase 2 (Blocking Thread Pool: spawn_blocking / block_in_place) [COMPLETE]
   │       └──► Phase 6 (Async OS: fs, process, signal)
   ├──► Phase 3 (O(1) Hierarchical Timing Wheel & Time Combinators)     [COMPLETE]
   ├──► Phase 4 (Full Sync Suite + Select / Join Combinators)
   └──► Phase 5 (epoll / kqueue / IOCP I/O Reactor & Networking)
           └──► Phase 6 (Async OS: fs, process, signal)
                   └──► Phase 7 (Windows/macOS Parity, Telemetry, Task Dumps & Soak Suite)
```

---

## Phase 1: Production Scheduler Hardening & Unbounded Lifetime — Complete

**Parity Target:** Infinite-uptime task allocation, `JoinSet`, `CancellationToken`, `TaskTracker`, `shutdown_timeout`, current-thread runtime, and zero-polling `CoroRuntime` wakers.

### 1.1 Generation-Tagged Task Slab Recycling
- [x] Encode `task_id` as `(generation:32 << 32) | slot_index:32` (never `0`).
- [x] Add a 2-bit refcount (`REF_SCHEDULER | REF_JOIN_HANDLE`) on `bg_task_t`:
  - `baguio_task_release(rt, task_id)` drops `REF_JOIN_HANDLE` (detached spawns never set it).
  - Completing/cancelling a task drops `REF_SCHEDULER`.
  - When both bits clear, increment `t->generation`, reset payload/result buffers (retaining small-buffer capacity), and push `slot_index` onto per-worker / global freelists.
- [x] All task lookups (`bg_rt_get_task`) validate `t->generation == (task_id >> 32)` so stale handles fail safely with `BAGUIO_JOIN_CANCELLED`.

### 1.2 Structured Task Lifecycle Primitives
- [x] **`shutdown_timeout(rt, timeout_ns) -> bool`:** Graceful drain that escalates to `shutdown_now` if in-flight tasks do not reach zero before the monotonic deadline.
- [x] **`CancellationToken`:** Hierarchical parent/child tree (`child_token()`, `cancel()`, `is_cancelled()`, `watch_cancel(ctx)` + `Wait.Cancelled`).
- [x] **`JoinSet`:** Dynamic set of spawned `JoinHandle`s supporting `join_next` (blocking & async waker), `try_join_next`, `abort_all`, `detach_all`, and `len`.
- [x] **`TaskTracker`:** Wait for all tracked tasks to complete after closing (`track`, `enter`/`exit`, `close`/`reopen`, `wait`).
- [x] **Current-thread runtime (`runtime_current_thread` + `block_on` / `run_until_idle`):** Single-threaded zero-steal executor mode.

### 1.3 Event-Driven Wakers for `CoroRuntime`
- [x] Extended C sync & lifecycle primitives (`Channel`, `Notify`, `Semaphore`, `Oneshot`, `CancellationToken`, `TaskTracker`, `JoinSet`) with unified `bg_waker_list_t` supporting both `task_id` and `coro_waker` (`coord_handle`, `worker_id`, `slot_id`).
- [x] Added per-worker woken-slot ring in `bg_coro_coord_t` signaling `w->cv` directly on wake.
- [x] Eliminated the 200 µs poll timeout in `coro_worker_loop` so idle coroutine workers sleep at 0% CPU until an exact timer or event fires.

### Deliverables & Acceptance Criteria
- [x] **Files:** Updated `include/baguio.h`, `src/baguio_internal.h`, `src/baguio.c`, `src/baguio_sync.c`, `runtime.goose`, `coro.goose`, `baguio.build`, `baguio.goose`; added `src/baguio_task.c` and `task.goose`.
- [x] **Tests:**
  - `test/test_slab_recycle.goose`: 10,100,018 tasks spawned & 100% recycled in ~1.4 s with ~2,507 slab slots and **3 MB RSS** (< 16 MB), plus stale `JoinHandle` ABA safety.
  - `test/test_lifecycle.goose`: Verified `shutdown_timeout`, hierarchical `CancellationToken`, `JoinSet` out-of-order completion, `TaskTracker`, and current-thread runtime.
  - `test/test_coro_wakers.goose`: Verified 0 idle spurious polls, 0 idle spurious parks, and ~10 µs average event-driven wakeup latency across all primitives.

---

## Phase 2: Dedicated Blocking Thread Pool (`tokio::task::spawn_blocking`) — Complete

**Parity Target:** `tokio::task::spawn_blocking`, `tokio::task::block_in_place`, configurable `max_blocking_threads` and `thread_keep_alive`.

### 2.1 Dynamic Blocking Pool (`src/baguio_blocking.c`, `blocking.goose`)
- [x] Extended `Config` (`baguio_config_t` / `baguio::Config`) with:
  - `max_blocking_threads` (default `512`)
  - `blocking_keep_alive_ms` (default `10_000`)
- [x] Maintained FIFO job queues + dynamic OS thread pool:
  - Spawns new blocking OS threads on demand when queued jobs exceed idle + starting workers up to `max_blocking_threads`.
  - Idle blocking threads exit automatically after `blocking_keep_alive_ms` with no work.
- [x] Blocking jobs allocate standard slab `JoinHandle`s so async worker tasks (`watch_join`) and `CoroRuntime` coroutines (`Wait.Join` / `wait_join` / `await_join`) resume automatically on completion.
- [x] Supports both C-level native blocking jobs (`baguio_spawn_blocking_native`, `baguio_spawn_blocking_sleep_ms`, ready for Phase 6 `fs.goose`) and Goose `thread_fn` blocking workers (`spawn_blocking_raw`, `spawn_blocking<T>`, `run_blocking_raw_worker`, `run_blocking_worker<T>`).
- [x] Implemented `block_in_place` (`block_in_place_enter`, `block_in_place_exit`, `block_in_place<R>`, `block_in_place_void`) offloading remaining local deque + LIFO slot tasks to the global injection queue and unparking sibling workers before blocking.

### 2.2 Graceful Drain & Metrics
- [x] Integrated blocking pool draining and thread-exit barriers into `shutdown`, `shutdown_timeout`, `close`, `close_timeout`, and `destroy`.
- [x] Added blocking pool counters to `Metrics`: `blocking_threads_alive`, `blocking_threads_idle`, `blocking_queue_depth`.

### Deliverables & Acceptance Criteria
- [x] **Files:** Added `src/baguio_blocking.c`, `blocking.goose`; updated `baguio.build`, `include/baguio.h`, `src/baguio_internal.h`, `src/baguio.c`, `runtime.goose`, `coro.goose`, `baguio.goose`.
- [x] **Tests:** `test/test_blocking_pool.goose` — 200 concurrent 50ms blocking jobs on a 2-worker runtime finished in **55 ms** (`peak_threads=200`) with **7–13 µs** (< 1 ms) average async worker latency throughout; 24 × 20ms typed Goose blocking jobs capped at 8 threads completed in **60 ms**; idle threads scaled down to **0** after `blocking_keep_alive_ms = 60`; `block_in_place` offloaded all 20 siblings to the sibling worker; `CoroRuntime` `Wait.Join` and `shutdown_timeout` drain/escalation verified across 10/10 repeat runs.

---

## Phase 3: $O(1)$ Hierarchical Timing Wheel & Time Combinators (`tokio::time`) — Complete

**Parity Target:** Tokio's 6-level hierarchical hashed timer wheel, `Interval` with missed-tick policies, `timeout` / `timeout_at`, and deterministic paused/mock time.

### 3.1 Hierarchical Hashed Timing Wheel (`src/baguio_timer.c`)
- [x] Replaced the mutex-protected binary min-heap (`bg_timer_wheel_t`) in `src/baguio.c` with Tokio's 6-level × 64-slot hierarchical wheel (`1 ms`, `64 ms`, `4.096 s`, `262.144 s`, `16,777 s`, `~12.43 days`; max span ~2.18 years) plus an immediate queue for already-due timers.
- [x] Per-level `uint64_t` occupancy bitmask with hardware `ctz64` / `clz64` + `rotr64` for $O(1)$ level selection and earliest-slot lookup, preserving exact nanosecond deadlines at Level 0.
- [x] Intrusive doubly-linked slot lists backed by a segmented timer node slab (`4096` nodes/chunk, up to 4.19M concurrent timers) with generation-checked `timer_id = (gen << 32) | idx` and $O(1)$ intrusive freelist (zero `malloc` on hot paths, $O(1)$ insert, $O(1)$ cancel, amortized $O(1)$ cascade).

### 3.2 High-Level Time Combinators (`time.goose` & `coro.goose`)
- [x] **`Interval`:** `interval_new`, `interval_ms`, `interval_at`, `interval_set_missed_tick`, `interval_next_deadline`, `interval_arm`, `interval_reset`, `interval_reset_at` with `MissedTickBehavior`:
  - `MISSED_TICK_BURST` (fire immediately to catch up)
  - `MISSED_TICK_DELAY` (reset next deadline to `now + period`)
  - `MISSED_TICK_SKIP` (advance to next aligned multiple of `period`)
- [x] **`timeout` / `timeout_at`:**
  - For `Runtime` tasks: `timeout_after_ns`, `timeout_after_ms`, `timeout_at_ns`, `is_timeout` (`ctx.wake_reason == WAKE_TIMEOUT`).
  - For `CoroRuntime`: `Wait.SleepUntil`, `Wait.TimeoutRecv`, `Wait.TimeoutNotify`, `Wait.TimeoutOneshot`, `Wait.TimeoutJoin` with ABA-free `(slot << 32) | epoch` packed waker tokens so racing sync wakeups vs timers never produce stale wakeups or timer leaks.

### 3.3 Deterministic Mock Clock (`tokio::time::pause`)
- [x] Added `Config.start_paused` (`baguio_config_t.start_paused`) plus `now_ns(rt)`, `now_ns(ctx)`, `time_pause`, `time_resume`, `time_set_auto_advance`, `time_is_paused`, `time_advance_ns`, `time_advance_ms`, and `timer_active_count`.
- [x] Integrated automatic idle clock advance in `rt_worker_next_impl`: when paused with `auto_advance = true` and all workers are parked with no runnable work, virtual time jumps directly to the next wheel deadline (preserving monotonicity across `time_resume`).

### Deliverables & Acceptance Criteria
- [x] **Files:** Added `src/baguio_timer.c`; updated `baguio.build`, `include/baguio.h`, `src/baguio_internal.h`, `src/baguio.c`, `runtime.goose`, `time.goose`, `coro.goose`.
- [x] **Tests & Benchmarks:** `test/test_timer_wheel.goose` — 100,060 concurrent timers spanning all 6 wheel levels (**313 virtual days**) cascaded and fired in exact chronological order in **64–85 ms** of wall time (`active_count == 0`); 50% cancellation + generation ABA safety on recycled slab slots verified; `Interval` `Burst`/`Delay`/`Skip` exact tick accuracy verified; multi-worker `Runtime` and `CoroRuntime` timeout combinators verified with 0 ms teardown; benchmark achieved **28.1M–45.6M timer insert+cancel ops/sec** (target: > 2M ops/sec), passing 10/10 repeat stress runs.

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

| Tokio Module / Feature | Status | Target Phase |
|---|---|---|
| Multi-threaded work-stealing scheduler (`local`, `LIFO`, `inject`, `steal`, `park`) | **Complete** | Phase 0 |
| `JoinHandle`, `cancel`, cooperative budget | **Complete** | Phase 0 |
| Unbounded task slab recycling + `JoinSet` / `CancellationToken` / `TaskTracker` | **Complete** | Phase 1 |
| Current-thread runtime + `shutdown_timeout` | **Complete** | Phase 1 |
| Event-driven `CoroRuntime` wakers (zero 200 µs polling) | **Complete** | Phase 1 |
| `spawn_blocking` / `block_in_place` dynamic blocking pool | **Complete** | Phase 2 |
| $O(1)$ 6-level hierarchical timer wheel, `Interval`, `timeout`, mock clock | **Complete** | Phase 3 |
| `Oneshot`, bounded `Channel`, `Notify`, `Semaphore`, `Barrier` | **Complete** | Phase 0 |
| `Mutex`, `RwLock`, `watch`, `broadcast`, unbounded `mpsc`, `select` / `join` | Planned | **Phase 4** |
| `epoll`/`kqueue`/IOCP I/O reactor, `Tcp`/`Udp`/`Unix`, `BufReader`/`BufWriter` | Planned | **Phase 5** |
| `fs`, `process`, `signal` | Planned | **Phase 6** |
| Windows backend, poll histograms, task dump, ASan/TSan soak suite | POSIX only | **Phase 7** |
