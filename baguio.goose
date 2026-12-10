// baguio — Tokio-inspired lock-free multi-threaded work-stealing scheduler
// for the Goose programming language.
//
// Entry module: `import baguio from "<path-or-repo>";`
// Re-exports all baguio runtime, timer, synchronization, structured task
// lifecycle, blocking thread pool, async networking, buffered I/O,
// async OS integrations (fs, process, signal), deep telemetry / task dump,
// select/join combinators, and coroutine APIs under `namespace baguio;`.
namespace baguio;

import .runtime;
import .time;
import .sync;
import .task;
import .blocking;
import .net;
import .fs;
import .signal;
import .process;
import .metrics;
import .select;
import .coro;
import .io;
