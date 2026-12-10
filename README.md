# baguio

A Tokio-inspired multi-threaded work-stealing async runtime and scheduler for [The Goose Programming Language](https://github.com/aardappel/goose).

`baguio` pairs a lock-free C11 runtime engine (compiled seamlessly via Goose's package build sidecar [`baguio.build`](baguio.build)) with idiomatic Goose APIs for structured tasks, cooperative `coro fn` coroutines, an $O(1)$ hierarchical timing wheel, a full async synchronization suite, multi-branch `Select`/`JoinAll` combinators, an edge-triggered I/O reactor (`epoll` / `kqueue` / Winsock2 `WSAPoll`), async filesystem/subprocess/signal integrations, and deep runtime telemetry with live task dumps.

---

## Architecture

`baguio` closely mirrors the architecture of Tokio's multi-threaded runtime:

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
        ┌────────────────────────────────────────────────────────────────┐
        │   Integrated Drivers & Idle / Searching / Parking Coordinator  │
        │  • 6-level O(1) hashed timing wheel + mock/paused clock        │
        │  • Driver-lease I/O reactor (epoll / kqueue / Winsock2 WSAPoll)│
        │  • Dynamic blocking thread pool (spawn_blocking/block_in_place)│
        │  • Generation-tagged slab with per-worker lock-free freelists  │
        │  • Per-worker poll-duration histograms & live task dump        │
        └────────────────────────────────────────────────────────────────┘
```

### Core Engine Highlights

| Component | Design |
|---|---|
| **Per-worker local deque** | 256-slot lock-free ring buffer with 2-phase atomic `head` (`[steal:32 \| real:32]`) and `tail:32`. |
| **Work stealing & overflow** | Randomized xorshift64\* victim selection, half-batch lock-free stealing, and 128-task batch overflow to the global queue. |
| **LIFO slot & global fairness** | Per-worker LIFO cache-locality fast path capped at `31` consecutive polls; global injection queue checked every `61` ticks. |
| **ABA-safe task slab recycling** | 1024-slot segmented chunks with 32-bit generation tags, 2-bit refcounts (`REF_SCHEDULER \| REF_JOIN_HANDLE`), per-worker lock-free freelists, and 128-byte SBO buffers. |
| **Structured task lifecycle** | `current_thread` executor (`block_on` / `run_until_idle`), `shutdown_timeout`, hierarchical `CancellationToken`, `JoinSet`, and `TaskTracker`. |
| **Dynamic blocking pool** | On-demand OS thread pool (`max_blocking_threads = 512`, `keep_alive_ms = 10000`) for `spawn_blocking`, native C blocking jobs, and `block_in_place`. |
| **6-level hierarchical timing wheel** | $O(1)$ insert/cancel/fire across 6 levels of 64 slots with 64-bit occupancy bitmasks, `Interval` (`Burst`/`Delay`/`Skip`), `timeout`, and deterministic mock clock (`pause` / `advance` / `resume`). |
| **Async sync & select** | `Oneshot`, bounded `Channel`, `UnboundedChannel`, `Notify`, `Semaphore`, `Barrier`, fair FIFO `Mutex` & `RwLock`, `Watch`, `Broadcast`, multi-branch `Select` (up to 16 heterogeneous branches, fair or biased), and `JoinAll` / `TryJoinAll`. |
| **Edge-triggered I/O reactor** | Driver-lease worker parking on `epoll` (Linux), `kqueue` (macOS/BSD), and `WSAPoll` (Windows) supporting `TcpListener`/`TcpStream`, `UdpSocket` (incl. IPv4 multicast), `UnixListener`/`UnixStream`, `BufReader`, `BufWriter`, and `IoCopier`. |
| **Async OS integrations** | Offloaded `fs` (`read`/`write`/`copy`/`rename`/`metadata`/`read_dir`/`File`), non-blocking `process` (`Command`/`Child` with piped stdio, `pidfd_open`/`SIGCHLD` exit wake, `kill_on_drop`), and async-signal-safe `signal` (`ctrl_c`, `signal_unix`). |
| **Deep telemetry & task dump** | Per-worker `busy_duration_ns`, lock-free 12-bucket logarithmic poll-duration histogram (`<=10us` .. `>50ms`, `p50`/`p95`/`p99`), `active_timers`, `global_queue_depth`, and live `dump_tasks` / `dump_tasks_text` deadlock inspector. |
| **Event-driven `CoroRuntime`** | Native Goose `coro fn` work-stealing executor with zero-polling wakers across timers, sync, I/O, processes, signals, and `Select`. |

---

## Tokio Feature Parity Matrix

| Tokio Module / Feature | baguio Module | Status |
|---|---|---|
| `tokio::runtime` (multi-threaded work-stealing + `current_thread` + `block_on`) | [`runtime.goose`](runtime.goose) | **Complete** |
| `tokio::task` (`JoinHandle`, `cancel`, `JoinSet`, `TaskTracker`, `spawn_blocking`, `block_in_place`) | [`task.goose`](task.goose), [`blocking.goose`](blocking.goose) | **Complete** |
| `tokio_util::sync::CancellationToken` (hierarchical child tokens) | [`task.goose`](task.goose) | **Complete** |
| `tokio::time` (6-level $O(1)$ wheel, `Sleep`, `Interval`, `timeout`, paused mock clock) | [`time.goose`](time.goose) | **Complete** |
| `tokio::sync` (`oneshot`, bounded & unbounded `mpsc`, `Notify`, `Semaphore`, `Barrier`, `Mutex`, `RwLock`, `watch`, `broadcast`) | [`sync.goose`](sync.goose) | **Complete** |
| `tokio::select!` & `join!` / `try_join!` (fair/biased heterogeneous racing) | [`select.goose`](select.goose) | **Complete** |
| `tokio::net` (`TcpListener`, `TcpStream`, `UdpSocket`, `UnixListener`, `UnixStream`) | [`net.goose`](net.goose) | **Complete** |
| `tokio::io` (`BufReader`, `BufWriter`, `read_line`, `read_exact`, `copy`) | [`io.goose`](io.goose) | **Complete** |
| `tokio::fs` (one-shot file/dir ops + handle-based `File` with `seek`/`sync`) | [`fs.goose`](fs.goose) | **Complete** |
| `tokio::process` (`Command`, `Child`, piped stdio, `pidfd_open`/`SIGCHLD`, `kill_on_drop`) | [`process.goose`](process.goose) | **Complete** |
| `tokio::signal` (`ctrl_c`, `signal_unix` self-pipe fan-out) | [`signal.goose`](signal.goose) | **Complete** |
| `tokio::runtime::RuntimeMetrics` & `Handle::dump` (histograms + live task dump) | [`metrics.goose`](metrics.goose) | **Complete** |
| Cross-platform OS support (Linux `epoll`, macOS/BSD `kqueue`, Windows `SRWLOCK`/`WSAPoll`) | [`src/baguio_os_win.h`](src/baguio_os_win.h), [`src/baguio_io.c`](src/baguio_io.c) | **Complete** |

---

## Package Layout

```
baguio/
├── baguio.build                 # Goose package sidecar (compiles all 10 C11 modules; pthread / ws2_32)
├── baguio.goose                 # Package entry module re-exporting all Goose modules
├── runtime.goose                # Runtime, Config, WorkerContext, JoinHandle, Metrics, block_on
├── task.goose                   # CancellationToken, JoinSet, TaskTracker
├── blocking.goose               # spawn_blocking, block_in_place, dynamic blocking pool
├── time.goose                   # O(1) timing wheel, Interval, timeout, mock clock
├── sync.goose                   # Oneshot, Channel, UnboundedChannel, Notify, Semaphore, Barrier, Mutex, RwLock, Watch, Broadcast
├── select.goose                 # Multi-branch Select (16 branches) & JoinAll / TryJoinAll
├── net.goose                    # TcpListener, TcpStream, UdpSocket, UnixListener, UnixStream
├── io.goose                     # BufReader, BufWriter, IoCopier
├── fs.goose                     # Async filesystem & File handle API
├── process.goose                # Async Command & Child subprocess API
├── signal.goose                 # Async OS signal streams (ctrl_c, signal_unix)
├── metrics.goose                # PollHistogram, TaskDumpEntry, dump_tasks, dump_tasks_text
├── coro.goose                   # Event-driven work-stealing CoroRuntime for Goose `coro fn`
├── include/baguio.h             # Public C11 FFI header
├── src/
│   ├── baguio_internal.h        # Shared C11 primitives, SBO buffers, waker lists, slab types
│   ├── baguio_os_win.h          # Windows SRWLOCK, CONDITION_VARIABLE, QPC, Winsock2 helpers
│   ├── baguio.c                 # Work-stealing scheduler, task slab, telemetry, histograms, task dump
│   ├── baguio_task.c            # CancellationToken, JoinSet, TaskTracker
│   ├── baguio_blocking.c        # Dynamic blocking thread pool & block_in_place
│   ├── baguio_timer.c           # 6-level hierarchical hashed timing wheel & mock clock
│   ├── baguio_sync.c            # Sync primitives & event-driven coroutine coordinator
│   ├── baguio_select.c          # Lock-free multi-branch Select engine
│   ├── baguio_io.c              # epoll / kqueue / WSAPoll reactor & buffered I/O
│   ├── baguio_fs.c              # Offloaded async filesystem operations
│   ├── baguio_process.c         # Async subprocesses (pidfd_open / SIGCHLD / CreateProcessA)
│   └── baguio_signal.c          # Async OS signals (self-pipe / ConsoleCtrlHandler)
├── test/                        # 20 automated test suites + run_tests.sh + run_sanitizers.sh
└── examples/                    # quickstart, work_stealing_demo, coro_runtime, pipeline, benchmark, echo_server, http_server, http_bench
```

---

## Measured Benchmarks

Measured on Linux x86_64 (`gcc 16.2.1 -O2`, Goose `v2026.6`, loopback TCP) via [`examples/http_bench.goose`](examples/http_bench.goose) and [`test/test_slab_recycle.goose`](test/test_slab_recycle.goose):

| Benchmark | Measured Result | Notes |
|---|---|---|
| **Raw task spawn (1 worker)** | **2.06M tasks/sec** | 100k tasks in 48 ms (`p50 = 5.0 µs`, `p99 = 9.9 µs`) |
| **Raw task spawn (4 workers, work-stealing)** | **3.25M tasks/sec** | 100k tasks in 30 ms (`29,790` stolen tasks, bounded slab) |
| **10M+ recycled tasks memory stability** | **10.1M tasks / 4 MB RSS** | 1.74 s total, `2,501` peak slab slots, zero memory growth |
| **Bounded channel ping-pong (2 workers)** | **403k round-trips/sec** | `2.48 µs` average round-trip latency across 20k hops |
| **6-level timing wheel churn** | **29.3M ops/sec** | 50k insert + cancel pairs in 3.4 ms |
| **HTTP/1.1 Keep-Alive RPS (4w, 32 clients)** | **147k req/sec** | 3,200 full HTTP/1.1 requests in 21 ms (`6 µs/req`, `BufReader` + `BufWriter`) |

---

## Getting Started

Import `baguio` into any Goose program and compile with `goose build`:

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
    baguio::run_worker<WorkItem>(rt, worker_id, process);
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
        let res, ok = baguio::join_take<WorkResult>(h);
        assert(ok);
        total += res.squared;
    }
    print("total=", total, "\n"); // 650

    // Inspect poll latency histogram & live tasks
    let hist = baguio::poll_histogram(rt);
    print("polls=", hist.total_samples, " p99_ns=", hist.p99_ns, "\n");

    baguio::close(rt, tids[..]);
}
```

### Live Task Dump & Deadlock Inspection

```goose
let entries = baguio::dump_tasks(rt);
for e in entries {
    print("task=", e.task_id, " state=", baguio::task_state_name(e.state),
          " wait=", baguio::wait_kind_name(e.wait_kind), "\n");
}
// Or format a complete human-readable diagnostic snapshot:
let report = baguio::dump_tasks_text(rt);
print(report[..]);
```

---

## Building, Testing & Hardening

Run the full 20-test automated suite:

```bash
bash test/run_tests.sh
# Or with an explicit goose compiler path:
GOOSE=/path/to/goose bash test/run_tests.sh
```

Run the C11 strict compiler warning audit, GCC `-fanalyzer` static analysis, hardened C harness, and ASan/UBSan/TSan suite (when sanitizer runtimes are installed):

```bash
bash test/run_sanitizers.sh
```

Build and run any example:

```bash
goose build examples/quickstart.goose -o examples/quickstart && ./examples/quickstart
goose build examples/http_server.goose -o examples/http_server && ./examples/http_server
goose build examples/http_bench.goose -o examples/http_bench && ./examples/http_bench
```

See [PHASES.MD](PHASES.MD) for the full architectural design and phase-by-phase completion report.
