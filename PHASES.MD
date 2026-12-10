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
| **Phase 4** | Extended sync (`Mutex`, `RwLock`, `Watch`, `Broadcast`, unbounded `Mpsc`) & `Select` / `JoinAll` | **Complete** | 13/13 tests (`test_sync_extended`: 3,200 contended mutex ops + FIFO, 200 RwLock writes + writer non-starvation, Watch/Broadcast lag recovery, 5k unbounded burst, CoroRuntime; `test_select`: zero timer/lock leaks, biased 200/200 vs fair randomized, CoroRuntime `Wait.Select`, `join_all`/`try_join_all`) |
| **Phase 5** | `epoll` / `kqueue` I/O reactor & networking (`Tcp`, `Udp`, `Unix`, buffered I/O) | **Complete** | 15/15 tests (`test_tcp_echo`: 500 concurrent TCP conns / 2.52 MB in 38–71 ms + 64 KB backpressure + BufReader/BufWriter + Select timeout + Unix sockets + 0 FD leaks; `test_udp`: Coro/Runtime UDP ping-pong + Select + 2/2 IPv4 multicast; `echo_server` ~86.7k msg/s & `http_server` ~85.9k req/s) |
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
   ├──► Phase 4 (Full Sync Suite + Select / Join Combinators)           [COMPLETE]
   └──► Phase 5 (epoll / kqueue / IOCP I/O Reactor & Networking)        [COMPLETE]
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

## Phase 4: Complete Sync Suite & Multi-Branch Combinators (`tokio::sync`, `select`, `join`) — Complete

**Parity Target:** `Mutex`, `RwLock`, `watch`, `broadcast`, unbounded `mpsc`, plus `select` and `join` combinators.

### 4.1 Additional Task-Aware & Coroutine-Aware Sync Primitives (`src/baguio_sync.c`, `sync.goose`, `coro.goose`)
- [x] **Async `Mutex`:** Fair FIFO waiter queue (`mutex_new`, `try_lock`, `lock_blocking`, `watch_lock`, `unlock`, `Wait.Mutex`) with direct ownership handoff so woken tasks/coroutines never starve under contention and stale select waiters are pruned without leaking lock ownership.
- [x] **Async `RwLock`:** Fair FIFO reader-writer lock (`rwlock_new`, `try_read`, `try_write`, `read_blocking`, `write_blocking`, `watch_read`, `watch_write`, `read_unlock`, `write_unlock`, `Wait.RwRead`, `Wait.RwWrite`) preventing writer starvation when readers stream continuously while waking consecutive leading readers concurrently.
- [x] **`Watch` channel:** Single-value state broadcast (`watch_new_raw`, `watch_new<T>`, `subscribe`, `send_raw`/`send<T>`, `borrow_raw`/`borrow<T>`, `has_changed`, `changed_blocking`, `watch_changed`, `Wait.Watch`) with monotonic `version: u64`; `WatchReceiver { handle, seen_version }` wakes only when `current_version != seen_version`.
- [x] **`Broadcast` channel:** Fixed-capacity ring buffer (`broadcast_new`, `subscribe`, `send_raw`/`send<T>`, `try_recv_raw`/`try_recv<T>`, `recv_blocking_raw`/`recv_blocking<T>`, `watch_recv`, `Wait.Broadcast`) with per-receiver cursor `BroadcastReceiver { handle, next_seq }`; returns `CH_LAGGED` with exact skipped count and resyncs `next_seq` on slow receivers.
- [x] **Unbounded `Mpsc` channel:** Segmented 32-item chunked linked queue with 1-chunk spare cache (`unbounded_channel_new`, `send_raw`/`send<T>`, `try_recv_raw`/`try_recv<T>`, `recv_blocking_raw`/`recv_blocking<T>`, `watch_recv`, `Wait.UnboundedRecv`) with zero-blocking `send` and async/blocking/coro `recv`.

### 4.2 Multi-Branch `Select` & `JoinAll` Combinators (`src/baguio_select.c`, `select.goose`, `coro.goose`)
- [x] **C-side `struct bg_select_set`:** Registers a task or coroutine across up to 16 heterogeneous wait sources (`Channel` recv/send, `UnboundedChannel` recv, `Oneshot`, `Notify`, `Watch`, `Broadcast`, `Mutex`, `RwLock` read/write, `CancellationToken`, `JoinHandle`, and Timing Wheel `SEL_TIMEOUT_AT`) under an atomic `claimed` flag + 2-party `deliver_gate` rendezvous + refcounting so **at most one branch wins**, losing timers auto-cancel, and stale wakers are skipped cleanly without losing wakeups or leaking locks.
- [x] **Goose `SelectSpec` API (`select.goose`):**
  - Fair Fisher-Yates randomized branch order by default (`select_new`) and optional deterministic priority (`select_biased`), with builders `on_recv`, `on_send`, `on_unbounded_recv`, `on_oneshot`, `on_notify`, `on_watch`, `on_broadcast`, `on_mutex`, `on_rw_read`, `on_rw_write`, `on_cancel`, `on_join`, `on_timeout_at`/`on_timeout_ns`/`on_timeout_ms`.
  - `Runtime`: `watch_select(spec, ctx)` + `is_select_wake` / `select_branch` / `select_reason` decoding packed `WAKE_SELECT_FLAG` wake reasons.
  - `CoroRuntime`: `yield baguio::wait_select(spec)` (`Wait.Select`) resuming with `Event.Selected { branch, reason }`, supporting both `Runtime` timing-wheel deadlines and local coroutine timers with atomic `baguio_select_cancel_handle` + `baguio_select_release_handle` cleanup.
- [x] **Structured `JoinAll` / `TryJoinAll`:** `join_all_raw`, `try_join_all_raw`, `join_all<R>`, and `try_join_all<R>` collecting results in order or failing fast by cancelling and releasing remaining handles.

### Deliverables & Acceptance Criteria
- [x] **Files:** Added `src/baguio_select.c`, `select.goose`; updated `baguio.build`, `baguio.goose`, `include/baguio.h`, `src/baguio_internal.h`, `src/baguio.c`, `src/baguio_task.c`, `src/baguio_timer.c`, `src/baguio_sync.c`, `runtime.goose`, `sync.goose`, `coro.goose`.
- [x] **Tests:**
  - `test/test_sync_extended.goose`: Verified 3,200 contended multi-threaded `Mutex` increments (yielding inside critical sections) + strict FIFO order; 4 concurrent `RwLock` readers + writer non-starvation FIFO + 200 contended writes; `Watch` raw/typed versions, coalescing & close; `Broadcast` 3-way fan-out + exact `CH_LAGGED` skip count (`6`) & recovery; 5,000-item multi-chunk unbounded `Mpsc` burst (`sum=12502500`) + typed items; plus all 5 primitives on `CoroRuntime` (10/10 repeat runs).
  - `test/test_select.goose`: Verified heterogeneous multi-branch `Select` on paused virtual clock with `timer_active_count == 0` after non-timeout wins; zero lock leaks when `Mutex`/`RwLock` branches lose to timeout and clean handoff when they win; `select_biased` (`200/200`) vs fair randomized (`94/200`) selection; `CoroRuntime` `Wait.Select` & `Event.Selected` with `close_ms=0`; and `join_all_raw` / `try_join_all_raw` / `join_all<T>` / `try_join_all<T>` (10/10 repeat runs).

---

## Phase 5: Async I/O Reactor & Networking (`tokio::net`, `tokio::io`) — Complete

**Parity Target:** `mio`-style edge-triggered I/O reactor integrated directly into worker parking, plus `TcpListener`, `TcpStream`, `UdpSocket`, Unix domain sockets, and buffered I/O.

### 5.1 Lock-Step I/O Driver Integrated with Worker Parking (`src/baguio_io.c`, `src/baguio.c`, `src/baguio_sync.c`)
Follows Tokio's exact **driver-lease** architecture with **no dedicated background I/O thread** and lazy initialization (zero overhead for non-I/O workloads):
- [x] Platform backends:
  - **Linux:** `epoll_create1(EPOLL_CLOEXEC)` + `EPOLLET | EPOLLIN | EPOLLOUT | EPOLLRDHUP` + level-triggered `eventfd` wake coalescing (drain-before-clear race-free protocol).
  - **macOS / BSD:** `kqueue()` + `EVFILT_READ` / `EVFILT_WRITE` with `EV_CLEAR` + non-blocking self-pipe wake.
  - **Windows (Phase 7):** Stubbed cleanly under `#ifdef _WIN32` for upcoming IOCP / `wepoll` parity.
- [x] **Driver Lease on BOTH `Runtime` and `CoroRuntime`:**
  - When a worker is about to park in `rt_worker_next_impl` (`src/baguio.c`) or `baguio_coro_park_until` (`src/baguio_sync.c`), it attempts to acquire `drv->lease_held`.
  - The lease holder blocks in `epoll_wait` / `kevent` bounded by the next timer wheel / local coroutine timer deadline and wakes immediately via `bg_io_driver_wake` when external tasks, handoffs, sync wakers, or shutdowns arrive.
  - Non-driver workers park normally on `park_cv` / `w->cv`, and lease handoff wakes an idle sibling whenever the driver worker returns with runnable I/O work.
  - Periodic 0 ms non-blocking turn every 61 ticks in both `Runtime` and `CoroRuntime` ensures CPU-bound loops never starve sockets.
- [x] **Generation-Tagged Per-FD Slab (`bg_io_reg_t`) & Race-Free Edge Tracking:**
  - 1024-slot chunked slab (up to 262,144 open FDs) with `(gen:32 << 32) | idx:32` handles, unified `Task` / `CoroRuntime` / `Select` (`BAGUIO_SEL_IO_READABLE`, `BAGUIO_SEL_IO_WRITABLE`) waker lists, `MSG_NOSIGNAL`/`SO_NOSIGPIPE`, and `Metrics.io_registrations`.
  - Atomic `[epoch:32 | readiness:32]` state machine: `try_read` / `try_write` / `try_accept` / `try_recv_from` / `try_send_to` clear readiness bits only when `EAGAIN`/`EWOULDBLOCK` occurs under the same epoch, preventing lost edge-triggered wakeups without extra `epoll_ctl` syscalls.

### 5.2 Networking & Buffered I/O (`net.goose`, `io.goose`, `select.goose`, `coro.goose`)
- [x] **`TcpListener`:** `tcp_bind`, `try_accept`, `watch_accept`, `wait_accept`, `local_port`, `close` (overloaded for `Runtime`, `CoroRuntime`, `WorkerContext`, and `IoDriver`).
- [x] **`TcpStream`:** `tcp_connect` (non-blocking connect + `tcp_finish_connect` `SO_ERROR` check), `try_read`, `try_write`, `watch_readable`, `watch_writable`, `set_nodelay`, `shutdown_write`, `local_port`, `peer_port`, `close`.
- [x] **`UdpSocket`:** `udp_bind`, `local_port`, `try_send_to`, `try_recv_from`, `join_multicast_v4`, `watch_readable`, `watch_writable`, `close`.
- [x] **`UnixListener` / `UnixStream`:** `unix_bind`, `try_accept`, `unix_connect`, `unix_finish_connect`, `try_read`, `try_write`, `shutdown_write`, `close`.
- [x] **`CoroRuntime` & `Select` Integration:** `Wait.IoReadable { io }`, `Wait.IoWritable { io }`, `wait_readable` / `wait_writable` / `wait_accept`, and `Select` builders `on_readable` / `on_writable` for all socket types.
- [x] **Coroutine-Safe Buffered I/O (`io.goose`):** Fixed-size C-backed `BufReader` (`buf_reader_try_read`, `buf_reader_try_read_line`, `buf_reader_try_read_exact`), `BufWriter` (`buf_writer_write`, `buf_writer_try_flush`), and `IoCopier` (`io_copier_step`, `io_copy_coro`) that persist across `yield` inside `coro fn` with zero frame bloat.

### Deliverables & Acceptance Criteria
- [x] **Files:** Added `src/baguio_io.c`, `net.goose`, `io.goose`; updated `baguio.build`, `baguio.goose`, `include/baguio.h`, `src/baguio_internal.h`, `src/baguio.c`, `src/baguio_sync.c`, `src/baguio_select.c`, `runtime.goose`, `select.goose`, `coro.goose`.
- [x] **Tests & Examples:**
  - `test/test_tcp_echo.goose`: Multi-threaded `CoroRuntime` TCP echo server handling **500 concurrent connections** (**2,515,712 bytes** including 32 × 64 KB backpressure payloads + `shutdown_write` half-close) in **38–71 ms** with `io_active_count == 0`; `BufReader` (`read_line` + `read_exact`) & `BufWriter` framed protocol; `Select` racing `on_readable(TcpStream)` vs timeout; `Runtime` 24-connection TCP echo, `Select` timeout, Unix domain socket (`UnixListener`/`UnixStream`), and `metrics.io_registrations == 0` (10/10 repeat runs).
  - `test/test_udp.goose`: 100-packet `CoroRuntime` UDP ping-pong, 50-packet `Runtime` UDP ping-pong, `Select` racing `on_readable(UdpSocket)` vs timeout, and IPv4 loopback multicast (`join_multicast_v4`, 2/2 receivers) with `io_leaks == 0` (10/10 repeat runs).
  - `examples/echo_server.goose` (64 concurrent clients × 50 round-trips = 3,200 messages in **36 ms**, **~86.7k msg/s**) and `examples/http_server.goose` (32 concurrent HTTP/1.1 keep-alive clients × 50 requests = 1,600 requests in **18 ms**, **~85.9k req/s**).

---

## Phase 6: Async OS Integrations (`tokio::fs`, `tokio::process`, `tokio::signal`) — **Complete**

**Parity Target:** Non-blocking filesystem, subprocess management, and OS signal handling.

### 6.1 Async Filesystem (`src/baguio_fs.c`, `fs.goose`) — **Complete**
- Built on Phase 2's native C `spawn_blocking` pool (`baguio_spawn_blocking_native`) with dual raw-status + byte-buffer task completion (`bg_rt_complete_task_both`), returning standard `JoinHandle`s usable by `Runtime` (`watch_join`), `CoroRuntime` (`wait_join`), and `Select` (`on_join`) without ever blocking async worker threads:
  - One-shot helpers: `fs_read`, `fs_write`, `fs_copy`, `fs_rename`, `fs_remove_file`, `fs_remove_dir`, `fs_remove_dir_all`, `fs_create_dir`, `fs_create_dir_all`, `fs_metadata` (`size`, `modified_ns`, `permissions`, `is_file`, `is_dir`, `exists`), and `fs_read_dir` + `fs_dir_next`.
  - Refcounted, mutex-serialized handle-based `File`: `fs_open`, `fs_create`, `fs_open_rw`, `fs_open_append`, `fs_file_read`, `fs_file_write`, `fs_file_seek` (`SEEK_START`/`SEEK_CURRENT`/`SEEK_END`), `fs_file_sync_all`, `fs_file_sync_data`, `fs_file_metadata`, `fs_file_close` (plus synchronous `close(File)`).
  - Join decoders: `fs_join_status`, `fs_join_bytes`, `fs_join_file`, `fs_join_metadata`, `fs_join_dir`.
- Optional future extension: Linux `io_uring` backend behind a build flag (`-DBAGUIO_IO_URING`).

### 6.2 Async Subprocesses (`src/baguio_process.c`, `process.goose`) — **Complete**
- `Command` builder (`cmd_new`, `cmd_arg`, `cmd_env`, `cmd_env_clear`, `cmd_current_dir`, `cmd_stdin`/`cmd_stdout`/`cmd_stderr` with `STDIO_INHERIT`/`STDIO_PIPED`/`STDIO_NULL`, `cmd_kill_on_drop`, `cmd_spawn`, `cmd_destroy`) preparing `argv`/`envp` in the parent before `fork()` for zero allocations in forked children and detecting immediate `chdir`/`execvp` errors via a `CLOEXEC` pipe.
- Non-blocking pipe FDs registered directly into the Phase 5 I/O reactor with directional interest masks (`BG_IO_INTEREST_READ` / `BG_IO_INTEREST_WRITE` in `bg_io_register_raw_fd`), exposing `child_stdin`, `child_stdout`, `child_stderr` as `IoReg` handles compatible with `try_read`/`try_write`, `BufReader`/`BufWriter`, `IoCopier`, `watch_*`, `wait_*`, and `Select`.
- Race-free async child exit notification via Linux `pidfd_open` (5.3+) registered directly into the Phase 5 reactor, with automatic `SIGCHLD` self-pipe fallback on macOS/BSD/older Linux (`child_try_wait`, `watch_exit`, `wait_exit`, `on_exit`, `child_kill`, `child_signal`, `child_close` honoring `kill_on_drop` with zero FD leaks).

### 6.3 Async Signals (`src/baguio_signal.c`, `signal.goose`) — **Complete**
- Lock-free async-signal-safe POSIX `sigaction` self-pipe fan-out table (`BG_MAX_SIGNAL_SUBS`) registered directly into the Phase 5 reactor (`bg_io_register_raw_fd` + `bg_io_raw_read` edge-triggered draining), working reliably even when subscribed after multi-threaded workers are already running and resetting dispositions cleanly in forked children.
- Portable signal constants (`SIG_INT`, `SIG_TERM`, `SIG_HUP`, `SIG_USR1`, `SIG_USR2`, `SIG_ALRM`, `SIG_CHLD`, `SIG_PIPE`), `signal_ctrl_c`, `signal_unix`, `signal_try_recv`, `signal_raise_self`, `watch_signal`, `wait_signal`, `on_signal`, and `close` (with in-flight handler drain + previous `sigaction` restoration).

### Deliverables & Acceptance Criteria — **Verified**
- **Files:** `src/baguio_fs.c`, `src/baguio_process.c`, `src/baguio_signal.c`, `fs.goose`, `process.goose`, `signal.goose`, updated `src/baguio_internal.h`, `src/baguio.c`, `src/baguio_io.c`, `include/baguio.h`, `select.goose`, `coro.goose`, `baguio.goose`, `baguio.build`, `test/run_tests.sh`, `.gitignore`.
- **Tests (18/18 full suite passing + 10/10 repeat stress runs on all Phase 6 tests + 7/7 examples building cleanly):**
  - `test/test_fs.goose`: 24 concurrent async file write/read tasks on `Runtime` offloaded to native blocking pool, `copy`/`rename`/`metadata`/`read_dir` (26 entries)/`remove_*`, and handle-based `File` (`create`/`write`/`sync_data`/`sync_all`/`metadata`/`open_rw`/`seek`/`read` + `Select` `on_join`) on `CoroRuntime`.
  - `test/test_process.goose`: 64 KiB streaming stdin -> `cat` -> stdout + stderr + exit code `42` on `CoroRuntime`, `env` + `current_dir` + `BufReader` line streaming on `Runtime`, `Select` timeout vs `on_exit` + `kill_on_drop` reap, invalid binary handling, and `io_active_count == 0` leak verification.
  - `test/test_signal.goose`: Post-startup `SIG_USR1` zero-polling wakeup on `Runtime`, multi-subscriber `SIG_USR2` fan-out (`wait_signal` + `Select` `on_signal`) on `CoroRuntime`, and `SIG_TERM` -> `CancellationToken` -> graceful `shutdown_timeout` teardown with `io_active_count == 0`.

---

## Phase 7: Cross-Platform Support, Diagnostics & Production Hardening — **Complete**

**Parity Target:** Windows/macOS parity, `tokio::runtime::RuntimeMetrics` histograms, live task dump diagnostics, and sanitizer/soak verification.

### 7.1 Full Cross-Platform Parity — **Complete**
- **Windows backend (`src/baguio_os_win.h`, `src/baguio_io.c`, `src/baguio_fs.c`, `src/baguio_process.c`, `src/baguio_signal.c`, `baguio.build`):**
  - Consolidated Win32 synchronization, monotonic `QueryPerformanceCounter`, `SRWLOCK` / `CONDITION_VARIABLE` / `SleepConditionVariableSRW` timed waits, Winsock2 initialization (`bg_win_wsa_init`), non-blocking socket setup, loopback wake-socket pairs (`bg_win_wake_pair_create`), and Win32-to-POSIX error translation in `src/baguio_os_win.h`.
  - Implemented full Winsock2 `WSAPoll` edge-triggered I/O reactor in `src/baguio_io.c` (TCP listener/stream, UDP unicast/IPv4 multicast, loopback wake pair, `BufReader`/`BufWriter`) and wired `c_libs_windows = ["ws2_32"];` in `baguio.build`.
  - Added full Win32 backends for async filesystem (`CreateFileA`, `FindFirstFileA`, `MoveFileExA`, `CopyFileA`, `FlushFileBuffers` in `src/baguio_fs.c`), subprocesses (`CreateProcessA`, `TerminateProcess`, `GetExitCodeProcess` in `src/baguio_process.c`), and console signals (`SetConsoleCtrlHandler` + loopback wake socket in `src/baguio_signal.c`).
- **macOS & BSD audit:** Verified `kqueue` (`EVFILT_READ`/`EVFILT_WRITE`/`EV_CLEAR`), `CLOCK_MONOTONIC`, `st_mtimespec` across `__APPLE__` / `__FreeBSD__` / `__NetBSD__` / `__OpenBSD__`, and POSIX `pthread` parking across all 10 C modules.

### 7.2 Deep Telemetry & Task Dump Diagnostics — **Complete**
- **Extended `RuntimeMetrics` & `WorkerMetrics` (`src/baguio.c`, `include/baguio.h`, `runtime.goose`):**
  - Added `global_queue_depth`, `active_timers` (tracked live in `src/baguio_timer.c`), `total_busy_duration_ns`, and per-worker `busy_duration_ns`, `poll_min_ns`, and `poll_max_ns` measured around every task poll.
- **Lock-Free 12-Bucket Logarithmic Poll-Duration Histogram (`metrics.goose`, `baguio_rt_poll_histogram`, `baguio_rt_reset_poll_histogram`):**
  - Per-worker lock-free bucket counters (`<=10us`, `<=25us`, `<=50us`, `<=100us`, `<=250us`, `<=500us`, `<=1ms`, `<=2ms`, `<=5ms`, `<=10ms`, `<=50ms`, `>50ms`) aggregated on read with interpolated `p50_ns`, `p95_ns`, and `p99_ns` percentile estimates (`PollHistogram`).
- **Live Task Dump / Deadlock Inspector (`metrics.goose`, `baguio_rt_dump_tasks`, `dump_tasks`, `dump_tasks_text`):**
  - Non-blocking slab scan snapshotting every live task: `task_id`, `state` (`RUNNING` / `NOTIFIED` / `PARKED` / `QUEUED` / `COMPLETED`), `worker_id`, `polls`, `age_ns`, `since_last_poll_ns`, `wait_kind` (`BAGUIO_WAIT_*` 0..20 instrumented across timers, oneshot, bounded/unbounded channels, notify, semaphore, barrier, mutex, rwlock, watch, broadcast, join, join-set, cancel-token, tracker, select, I/O read/write), and `wait_resource` handle/deadline.

### 7.3 Sanitizer, Stress & Parity Benchmark Suite — **Complete**
- **Strict C11, `-fanalyzer` & Sanitizer Audit (`test/run_sanitizers.sh`):**
  - Stage 1: All 10 C modules pass `-std=c11 -Wall -Wextra -Wshadow -Wstrict-prototypes -Werror` + hardened C stress harness (`20,042` recycled tasks, `p99=9.9 µs`).
  - Stage 2: All 10 C modules pass GCC `-fanalyzer -Werror` static memory/UAF/OOB/null-deref analysis cleanly (hardened `join_set_unref_n` batched refcount drop in `src/baguio_task.c`, null guards in `src/baguio.c` / `src/baguio_io.c`, and forward-scan trim in `src/baguio_fs.c`).
  - Stages 3 & 4: Auto-detected **ASan+UBSan** and **TSan** stages wired for CI/hosts with `libasan`/`libubsan`/`libtsan` installed.
- **Combined Multi-Subsystem Soak & Diagnostics Tests:**
  - `test/test_diagnostics.goose`: Verifies `busy_duration_ns`, `global_queue_depth`, `active_timers`, `PollHistogram` (`p50`/`p95`/`p99` + reset), and live `dump_tasks` / `dump_tasks_text` across 5 simultaneously blocked waiters (`TIMER`, `MUTEX`, `CHAN_RECV`, `NOTIFY`, `SEMAPHORE`).
  - `test/test_soak.goose`: Exercises 50k+ work-stealing spawns with bounded slab recycling, 2,500 timers (including cancellations), bounded/unbounded/broadcast channels, `Mutex`, `Select`, `spawn_blocking`, live loopback TCP echo, async `fs`, and `process` with zero leaked timers/I/O registrations (`io_active_count == 0`, `active_timers == 0`).
- **Tokio-Parity Benchmark Suite & Documentation (`examples/http_bench.goose`, `README.md`):**
  - Measured on Linux x86_64: **2.0–2.06M tasks/sec** (1w), **3.25–3.62M tasks/sec** (4w work-stealing), **387–403k rt/sec** channel ping-pong (`~2.5 µs` avg RT), **19.6–29.3M ops/sec** timing wheel churn, and **147–230k req/sec** HTTP/1.1 keep-alive (4w, 32 clients, `4–6 µs/req`).
  - Updated `README.md` with architecture diagram, complete Tokio feature parity matrix, measured benchmarks, diagnostics examples, and build/audit commands.

### Deliverables & Acceptance Criteria — **Verified**
- **Files:** `src/baguio_os_win.h`, `metrics.goose`, `test/test_diagnostics.goose`, `test/test_soak.goose`, `test/run_sanitizers.sh`, `examples/http_bench.goose`, updated `baguio.build`, `baguio.goose`, `runtime.goose`, `include/baguio.h`, `src/baguio_internal.h`, `src/baguio.c`, `src/baguio_task.c`, `src/baguio_timer.c`, `src/baguio_sync.c`, `src/baguio_select.c`, `src/baguio_io.c`, `src/baguio_fs.c`, `src/baguio_process.c`, `src/baguio_signal.c`, `test/run_tests.sh`, `.gitignore`, `README.md`.
- **Verification (20/20 full test suite passing + 10/10 repeat stress runs on `test_diagnostics` & `test_soak` + 8/8 examples building cleanly + `run_sanitizers.sh` clean):**
  - `test/test_diagnostics.goose`, `test/test_soak.goose`, `test/test_slab_recycle.goose` (10.1M recycled tasks at 3–4 MB RSS), and all 17 earlier tests pass cleanly.
  - `test/run_sanitizers.sh` passes strict C11 warnings, hardened C harness, and GCC `-fanalyzer -Werror` with zero findings across all 10 C modules.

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
| `Mutex`, `RwLock`, `watch`, `broadcast`, unbounded `mpsc`, `select` / `join` | **Complete** | Phase 4 |
| `epoll`/`kqueue`/`WSAPoll` I/O reactor, `Tcp`/`Udp`/`Unix`, `BufReader`/`BufWriter` | **Complete** | Phase 5 |
| `fs`, `process`, `signal` | **Complete** | Phase 6 |
| Windows backend, poll histograms, task dump, sanitizer & soak suite | **Complete** | **Phase 7** |
