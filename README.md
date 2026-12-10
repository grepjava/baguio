# baguio

A Tokio-inspired multi-threaded work-stealing async runtime and scheduler for [The Goose Programming Language](https://github.com/aardappel/goose).

`baguio` pairs a lock-free C11 work-stealing scheduler core (compiled seamlessly via Goose's package build sidecar [`baguio.build`](baguio.build)) with idiomatic Goose APIs for structured tasks, cooperative `coro fn` coroutines, monotonic timers, and task-aware synchronization primitives.

---

## Architecture

`baguio` closely follows the design of Tokio's multi-threaded work-stealing runtime:

```
                         External Spawns (main / other threads)
                                          │
                                          ▼
                            ┌───────────────────────────┐
                            │   Global Injection Queue  │
                            │  (checked every 61 ticks  │
                            │   + batch overflow sink)  │
                            └──────┬─────────────┬──────┘
                                   │             │
                  ┌────────────────▼───┐     ┌───▼────────────────┐
                  │     Worker 0       │     │     Worker N-1     │
                  │ ┌────────────────┐ │     │ ┌────────────────┐ │
                  │ │   LIFO Slot    │ │     │ │   LIFO Slot    │ │
                  │ │ (cap: 31 polls)│ │     │ │ (cap: 31 polls)│ │
                  │ └───────┬────────┘ │     │ └───────┬────────┘ │
                  │ ┌───────▼────────┐ │     │ ┌───────▼────────┐ │
                  │ │ 256-slot Local │◄┼─────┼─┤ 256-slot Local │ │
                  │ │ Lock-Free Ring │─┼─────┼►│ Lock-Free Ring │ │
                  │ └────────────────┘ │     │ └────────────────┘ │
                  │   (batch ½ steal)  │     │   (batch ½ steal)  │
                  └────────┬───────────┘     └──────────┬─────────┘
                           │                            │
                           ▼                            ▼
             ┌────────────────────────────────────────────────────┐
             │  Idle / Searching Coordinator & Min-Heap Timers    │
             │  • Searching throttle: <= max(1, workers / 2)      │
             │  • Cascade unpark when last searcher finds work    │
             │  • Dekker seq_cst pre-park check (no lost wakeups) │
             │  • Monotonic CLOCK_MONOTONIC timed worker parking  │
             └────────────────────────────────────────────────────┘
```

### Key Scheduler Mechanics

| Component | Design |
|---|---|
| **Per-worker local deque** | 256-slot lock-free ring buffer with Tokio's 2-phase atomic `head` (`[steal:32 \| real:32]`) and `tail:32`. |
| **Work stealing** | Randomized xorshift64\* victim selection, two steal passes, lock-free **half-batch stealing** (`ceil(len / 2)` tasks transferred in one CAS). |
| **Batch overflow** | When a worker's 256-slot local deque fills, half (`128` tasks) plus the incoming task are moved to the global injection queue in a single batch. |
| **Per-worker LIFO slot** | Hot cache-locality fast path for newly spawned/woken tasks, capped at `max_lifo_polls = 31` consecutive polls to prevent starvation. |
| **Global fairness** | Every `global_queue_interval = 61` ticks, workers poll the global injection queue and fire due timers before local queues. |
| **Idle / Searching / Parking** | Packed atomic `idle_state`, searching-worker cap (`<= max(1, num_workers / 2)`), cascade unparking, LIFO parked-worker stack, and Dekker `seq_cst` pre-park verification. |
| **Cooperative budgeting** | Each task poll receives a `coop_budget` (default `128`) decremented via `baguio::consume_budget(ctx)` so tight loops yield cleanly. |
| **Task state machine** | Atomic `RUNNING \| NOTIFIED \| COMPLETE \| CANCELLED` bitflags with worker-private settle tracking prevent lost wakeups and ABA races. |
| **Segmented task slab** | 1024-slot chunks (up to 4096 chunks) with 128-byte small-buffer optimization (SBO) for typed payloads/results and a zero-serialization raw `i64` fast path. |
| **Timer wheel** | Integrated min-heap timer driver using `CLOCK_MONOTONIC` driving timed worker parking with sub-millisecond wakeup precision. |
| **Sync primitives** | Task-aware `Oneshot`, bounded MPMC/MPSC `Channel`, `Notify`, `Semaphore`, and `Barrier` with both async waker registration and blocking operations. |
| **Coroutine runtime** | `CoroRuntime` runs native Goose `coro fn` frames across OS worker threads with LIFO slots, cooperative half-batch offloading/stealing, local timers, and async wait events. |

---

## Package Layout

```
baguio/
├── baguio.build                 # Goose package sidecar (compiles src/baguio.c with -O2 -std=c11)
├── baguio.goose                 # Package entry module
├── runtime.goose                # Runtime, Config, WorkerContext, JoinHandle, Metrics, worker loops
├── time.goose                   # Monotonic clock & timer driver API
├── sync.goose                   # Oneshot, Channel, Notify, Semaphore, Barrier
├── coro.goose                   # Multi-threaded work-stealing executor for Goose `coro fn`
├── include/baguio.h             # C11 FFI header
├── src/baguio.c                 # Lock-free work-stealing engine, timers, sync, coro coordinator
├── test/                        # Automated test suite (6 test suites + run_tests.sh)
└── examples/                    # Quickstart, work-stealing demo, coro runtime, pipeline, benchmark
```

---

## Getting Started

Import `baguio` into any Goose program and compile with `goose build` (Goose programs using `thread_fn` require `goose build`):

```goose
import std;
import baguio from "path/to/baguio";

struct WorkItem   { id: i64, value: i64 }
struct WorkResult { id: i64, squared: i64, worker_id: i64 }

fn process(ctx: baguio::WorkerContext, item: WorkItem) {
    baguio::complete(ctx, WorkResult {
        id: item.id,
        squared: item.value * item.value,
        worker_id: ctx.worker_id,
    });
}

thread_fn worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<WorkItem>(rt, worker_id) { ctx, item =>
        process(ctx, item);
    };
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, worker);

    var handles: baguio::JoinHandle[>..] = [];
    for i in 12 {
        handles.push(baguio::spawn<WorkItem>(rt, WorkItem { id: i + 1, value: i + 1 }));
    }

    var total: i64 = 0;
    for h in handles {
        let res, ok = baguio::join<WorkResult>(h);
        assert(ok);
        total += res.squared;
    }
    print("total=", total); // 650

    baguio::close(rt, tids);
}
```

### Multi-Threaded Goose `coro fn` Runtime

`baguio::CoroRuntime` schedules flat Goose `coro fn` frames across OS worker threads with timers, yields, bounded channels, semaphores, and notifies:

```goose
import std;
import baguio from "path/to/baguio";

coro fn async_job(id: i64, out_ch: baguio::Channel) -> i64 yield baguio::Wait resume baguio::Event {
    yield baguio::wait_sleep_ms(5);
    yield baguio::wait_yield();
    loop {
        let st = baguio::try_send_raw(out_ch, id * 10);
        if st == baguio::CH_OK { break; }
        yield baguio::wait_send(out_ch);
    }
    return id;
}

fn step_job(f: async_job&, ev: baguio::Event) -> baguio::PollStep {
    return baguio::poll_coro(f, ev);
}

thread_fn coro_worker(rt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<async_job>(rt, worker_id, step_job);
}
```

> **Note on Goose versions:** Direct `yield baguio::wait_*()` constructors work on Goose `v2026.6` and later. Composable namespaced sub-coroutines (`baguio::sleep_ms`, `baguio::yield_now`, `baguio::recv_raw`, `baguio::send_raw`, `baguio::acquire`, `baguio::wait_notify`) are also included in `coro.goose` and require Goose post-`v2026.6` (commit `53f6ea2` or newer).

---

## API Overview

### Runtime (`runtime.goose`)
- **Lifecycle:** `default_config()`, `runtime_new()`, `runtime_new(workers)`, `runtime_with_config(cfg)`, `start_workers(rt, worker_fn)`, `wait_idle(rt)`, `shutdown(rt)`, `shutdown_now(rt)`, `close(rt, tids)`, `destroy(rt)`
- **Spawning:**
  - External: `spawn<T>(rt, task)`, `spawn_tagged<T>(rt, tag, task)`, `spawn_raw(rt, arg0, arg1)`, `spawn_raw(rt, tag, arg0, arg1)`
  - Local worker fast path: `spawn<T>(ctx, task)`, `spawn_tagged<T>(ctx, tag, task)`, `spawn_raw(ctx, arg0, arg1)`, `spawn_raw(ctx, tag, arg0, arg1)`
- **Worker loops & polling:** `run_worker<T>(rt, worker_id) { ctx, task => ... }`, `run_raw_worker(rt, worker_id) { ctx => ... }`, `complete(ctx, val)`, `complete_raw(ctx, val)`, `park(ctx, state)`, `park_raw(ctx, a0, a1)`, `yield_task(ctx, state)`, `yield_raw(ctx, a0, a1)`, `consume_budget(ctx)`
- **JoinHandle:** `join<R>(h)`, `try_join<R>(h)`, `join_raw(h)`, `try_join_raw(h)`, `watch_join(ctx, h)`, `cancel(h)`, `is_finished(h)`, `join_status(h)`, `release(h)`
- **Metrics:** `metrics(rt)` (`Metrics`), `worker_metrics(rt, worker_id)` (`WorkerMetrics`)

### Time (`time.goose`)
- `now_ns()`, `duration_us(us)`, `duration_ms(ms)`, `duration_secs(s)`
- `timer_after_ns(ctx, ns)`, `timer_after_ms(ctx, ms)`, `timer_at_ns(ctx, deadline_ns)`, `timer_cancel(rt, timer_id)`, `fire_due_timers(rt, worker_id)`

### Sync (`sync.goose`)
- **`Oneshot`:** `oneshot_new(rt)`, `send<T>` / `send_raw`, `try_recv<T>` / `try_recv_raw`, `recv_blocking<T>` / `recv_blocking_raw`, `watch(o, ctx)`, `close`, `destroy`
- **`Channel` (bounded MPMC/MPSC):** `channel_new(rt, cap)`, `try_send<T>` / `try_send_raw`, `send_blocking<T>` / `send_blocking_raw`, `try_recv<T>` / `try_recv_raw`, `recv_blocking<T>` / `recv_blocking_raw`, `watch_send(ch, ctx)`, `watch_recv(ch, ctx)`, `chan_len`, `chan_cap`, `is_closed`, `close`, `destroy`
- **`Notify`:** `notify_new(rt)`, `notify_one`, `notify_waiters`, `try_consume`, `has_permit`, `watch(n, ctx)`, `wait_blocking`, `destroy`
- **`Semaphore`:** `semaphore_new(rt, permits)`, `try_acquire`, `acquire_blocking`, `watch_acquire(s, ctx, permits)`, `release`, `available_permits`, `close`, `destroy`
- **`Barrier`:** `barrier_new(rt, parties)`, `arrive_async(b, ctx)`, `wait_blocking`, `destroy`

### Coroutines (`coro.goose`)
- `coro_runtime_new(workers)`, `coro_start_workers(rt, worker_fn)`, `coro_spawn<T>(rt, frame)`, `coro_worker_loop<T>(rt, worker_id, step_fn)`, `poll_coro(f, ev)`, `coro_wait_idle(rt)`, `coro_close(rt, tids)`
- Wait constructors: `wait_yield()`, `wait_sleep_ns(ns)`, `wait_sleep_ms(ms)`, `wait_recv(ch)`, `wait_send(ch)`, `wait_notify_on(n)`, `wait_semaphore(s, permits)`
- Metrics: `coro_in_flight(rt)`, `coro_total_polls(rt)`, `coro_total_steals(rt)`

---

## Building, Testing & Examples

Run the full test suite (6 test suites covering lock-free deques, batch stealing & overflow, LIFO slots, `JoinHandle` & cancellation, monotonic timers, all sync primitives, multi-threaded `coro fn` scheduling, and a 10,000+ task 8-worker stress test):

```bash
bash test/run_tests.sh
# Or with an explicit goose compiler path:
GOOSE=/path/to/goose bash test/run_tests.sh
```

Build and run any example:

```bash
goose build examples/quickstart.goose -o examples/quickstart && ./examples/quickstart
goose build examples/work_stealing_demo.goose -o examples/work_stealing_demo && ./examples/work_stealing_demo
goose build examples/coro_runtime.goose -o examples/coro_runtime && ./examples/coro_runtime
goose build examples/pipeline.goose -o examples/pipeline && ./examples/pipeline
goose build examples/benchmark.goose -o examples/benchmark && ./examples/benchmark
```

---

## Benchmarks

Measured with `examples/benchmark.goose` on Linux x86_64 (GCC `-O2`, 24 hardware threads):

| Benchmark | Workers | Result |
|---|---|---|
| Raw task spawn + execute (200,200 tasks) | 1w | 86 ms (~2.33M tasks/s) |
| Raw task spawn + execute (200,200 tasks) | 2w | 83 ms (~2.39M tasks/s, 24k stolen) |
| Skewed single-seed CPU work stealing (4,000 tasks) | 1w | 95 ms (baseline) |
| Skewed single-seed CPU work stealing (4,000 tasks) | 2w | 48 ms (**1.99x** speedup, 1,486 stolen) |
| Skewed single-seed CPU work stealing (4,000 tasks) | 4w | 24 ms (**3.94x** speedup, 3,487 stolen) |
| Skewed single-seed CPU work stealing (4,000 tasks) | 8w | 9 ms (**9.93x** speedup, 4,991 stolen) |
| Bounded MPMC `Channel` (100,000 msgs, 4P/4C, cap 256) | 4w | 25 ms (**~3.85–4.05M msgs/s**) |
