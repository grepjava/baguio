/* baguio.h — Tokio-inspired lock-free multi-threaded work-stealing scheduler
 * engine for the Goose programming language.
 *
 * Architecture mirrors Tokio's multi-threaded scheduler:
 *   - Per-worker 256-slot lock-free work-stealing ring buffer (2-phase atomic
 *     head [steal|real] + tail), with batch overflow (128 tasks) to global queue.
 *   - Per-worker LIFO slot for cache locality with starvation cap (31 polls).
 *   - Global MPSC/MPMC injection queue checked every `global_queue_interval`
 *     ticks (default 61) with adaptive batch popping.
 *   - Idle / Searching / Parking coordinator with searching throttle
 *     (<= num_workers / 2), cascade unparking, and randomized victim stealing.
 *   - O(1) 6-level hierarchical hashed timing wheel with occupancy bitmasks,
 *     generation-checked timer slab, and deterministic paused/mock clock.
 *   - Generation-tagged task slab with 2-bit refcount (REF_SCHEDULER |
 *     REF_JOIN_HANDLE) and per-worker / global freelists for unbounded uptime.
 *   - Race-free bitflag task state machine (RUNNING | NOTIFIED | COMPLETE | CANCELLED)
 *     with 128-byte small-buffer optimization for task state & results.
 *   - Dedicated dynamic blocking thread pool (`spawn_blocking`, `block_in_place`)
 *     with on-demand thread scaling, idle keep-alive teardown, and graceful drain.
 *   - Structured lifecycle primitives: shutdown_timeout, current-thread runtime,
 *     CancellationToken, JoinSet, and TaskTracker.
 *   - Task-aware & coroutine-aware sync primitives: Oneshot, bounded Channel,
 *     Notify, Semaphore, Barrier.
 *   - Event-driven coroutine work-stealing coordinator for Goose `coro fn` executors.
 */

#ifndef BAGUIO_H
#define BAGUIO_H

#include <stdint.h>
#include <stdbool.h>
#include "goose.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Goose `const u8[:]` slice layout across extern fn (spec §7.10). */
typedef struct {
    const uint8_t *data;
    int64_t len;
} baguio_bytes_t;

/* Native C blocking job callback signature (used by spawn_blocking_native & fs). */
typedef void (*baguio_blocking_fn_t)(uint64_t rt_handle, uint64_t task_id, void *user_ctx);

/* Runtime configuration (all 8-byte fields, packed to match Goose struct). */
#pragma pack(push, 1)
typedef struct {
    int64_t num_workers;            /* <= 0 means default (4) */
    int64_t global_queue_interval;  /* ticks between global queue checks (default 61) */
    int64_t max_lifo_polls;         /* max consecutive LIFO polls before flush (default 31) */
    int64_t coop_budget;            /* default cooperative poll budget per turn (default 128) */
    int64_t max_blocking_threads;   /* <= 0 means default (512) */
    int64_t blocking_keep_alive_ms; /* <= 0 means default (10000 ms) */
    int64_t start_paused;           /* non-zero starts with paused mock clock (default 0) */
} baguio_config_t;

/* Popped task descriptor returned to a worker (all 8-byte fields, packed). */
typedef struct {
    uint64_t task_id;               /* 0 if shutdown / no task */
    uint64_t tag;                   /* user task tag (for raw fast-path tasks) */
    int64_t  arg0;                  /* raw argument 0 */
    int64_t  arg1;                  /* raw argument 1 */
    int64_t  budget;                /* cooperative budget for this poll */
    int64_t  wake_reason;           /* 0=Ready, 1=Timeout, 2=Closed, 3=Cancelled */
} baguio_popped_t;

/* Runtime observability metrics (all 8-byte fields, packed). */
typedef struct {
    int64_t num_workers;
    int64_t tasks_spawned;
    int64_t tasks_completed;
    int64_t tasks_cancelled;
    int64_t tasks_in_flight;
    int64_t local_pushes;
    int64_t lifo_polls;
    int64_t global_injections;
    int64_t overflow_batches;
    int64_t steal_attempts;
    int64_t steal_successes;
    int64_t tasks_stolen;
    int64_t park_count;
    int64_t unpark_count;
    int64_t timers_fired;
    int64_t tasks_recycled;
    int64_t slab_slots_allocated;
    int64_t blocking_threads_alive;
    int64_t blocking_threads_idle;
    int64_t blocking_queue_depth;
    int64_t io_registrations;
    int64_t global_queue_depth;
    int64_t active_timers;
    int64_t total_busy_duration_ns;
} baguio_metrics_t;

/* Per-worker observability metrics (all 8-byte fields, packed). */
typedef struct {
    int64_t worker_id;
    int64_t polls;
    int64_t steals;
    int64_t tasks_stolen;
    int64_t local_depth;
    int64_t parks;
    int64_t busy_duration_ns;
    int64_t poll_min_ns;
    int64_t poll_max_ns;
} baguio_worker_metrics_t;

/* Logarithmic poll-duration histogram (12 buckets: <=10us .. >50ms, packed). */
#define BAGUIO_HIST_BUCKETS 12
typedef struct {
    int64_t total_samples;
    int64_t total_ns;
    int64_t mean_ns;
    int64_t min_ns;
    int64_t max_ns;
    int64_t p50_ns;
    int64_t p95_ns;
    int64_t p99_ns;
    int64_t b0;   /* <= 10 us */
    int64_t b1;   /* <= 25 us */
    int64_t b2;   /* <= 50 us */
    int64_t b3;   /* <= 100 us */
    int64_t b4;   /* <= 250 us */
    int64_t b5;   /* <= 500 us */
    int64_t b6;   /* <= 1 ms */
    int64_t b7;   /* <= 2.5 ms */
    int64_t b8;   /* <= 5 ms */
    int64_t b9;   /* <= 10 ms */
    int64_t b10;  /* <= 50 ms */
    int64_t b11;  /* > 50 ms */
} baguio_poll_histogram_t;

/* Live task dump entry (64 bytes, all 8-byte fields, packed). */
typedef struct {
    uint64_t task_id;
    uint64_t tag;
    int64_t  state;         /* BAGUIO_TASK_DUMP_PARKED / NOTIFIED / RUNNING */
    int64_t  poll_count;
    int64_t  age_ns;        /* elapsed since spawn */
    int64_t  since_poll_ns; /* elapsed since last poll, or -1 if never polled */
    int64_t  wait_kind;     /* BAGUIO_WAIT_* */
    uint64_t wait_resource; /* timer deadline, sync handle, io_id, target task_id, etc. */
} baguio_task_dump_entry_t;
#pragma pack(pop)

/* Live task dump states */
#define BAGUIO_TASK_DUMP_PARKED   0
#define BAGUIO_TASK_DUMP_NOTIFIED 1
#define BAGUIO_TASK_DUMP_RUNNING  2

/* Task wait resource kinds (for live task dump / deadlock inspection) */
#define BAGUIO_WAIT_NONE           0
#define BAGUIO_WAIT_TIMER          1
#define BAGUIO_WAIT_CHAN_RECV      2
#define BAGUIO_WAIT_CHAN_SEND      3
#define BAGUIO_WAIT_UNBOUNDED_RECV 4
#define BAGUIO_WAIT_ONESHOT        5
#define BAGUIO_WAIT_NOTIFY         6
#define BAGUIO_WAIT_SEMAPHORE      7
#define BAGUIO_WAIT_BARRIER        8
#define BAGUIO_WAIT_MUTEX          9
#define BAGUIO_WAIT_RWLOCK_READ    10
#define BAGUIO_WAIT_RWLOCK_WRITE   11
#define BAGUIO_WAIT_WATCH          12
#define BAGUIO_WAIT_BROADCAST      13
#define BAGUIO_WAIT_CANCEL_TOKEN   14
#define BAGUIO_WAIT_JOIN           15
#define BAGUIO_WAIT_JOIN_SET       16
#define BAGUIO_WAIT_TRACKER        17
#define BAGUIO_WAIT_IO_READABLE    18
#define BAGUIO_WAIT_IO_WRITABLE    19
#define BAGUIO_WAIT_SELECT         20

/* Poll outcome constants */
#define BAGUIO_POLL_READY     0
#define BAGUIO_POLL_PENDING   1
#define BAGUIO_POLL_YIELD     2
#define BAGUIO_POLL_CANCELLED 3

/* Wake reason constants */
#define BAGUIO_WAKE_READY     0
#define BAGUIO_WAKE_TIMEOUT   1
#define BAGUIO_WAKE_CLOSED    2
#define BAGUIO_WAKE_CANCELLED   3
#define BAGUIO_WAKE_SELECT_FLAG (1LL << 30)

/* Join status constants */
#define BAGUIO_JOIN_PENDING   0
#define BAGUIO_JOIN_COMPLETED 1
#define BAGUIO_JOIN_CANCELLED 2

/* Channel status constants */
#define BAGUIO_CH_OK          0
#define BAGUIO_CH_EMPTY       1
#define BAGUIO_CH_FULL        2
#define BAGUIO_CH_CLOSED      3
#define BAGUIO_CH_LAGGED      4

/* Multi-branch Select kinds */
#define BAGUIO_SELECT_MAX_BRANCHES 16
#define BAGUIO_SEL_CHAN_RECV       1
#define BAGUIO_SEL_CHAN_SEND       2
#define BAGUIO_SEL_UNBOUNDED_RECV  3
#define BAGUIO_SEL_ONESHOT         4
#define BAGUIO_SEL_NOTIFY          5
#define BAGUIO_SEL_WATCH           6
#define BAGUIO_SEL_BROADCAST       7
#define BAGUIO_SEL_MUTEX           8
#define BAGUIO_SEL_RW_READ         9
#define BAGUIO_SEL_RW_WRITE       10
#define BAGUIO_SEL_CANCEL         11
#define BAGUIO_SEL_JOIN           12
#define BAGUIO_SEL_TIMEOUT_AT     13
#define BAGUIO_SEL_IO_READABLE    14
#define BAGUIO_SEL_IO_WRITABLE    15

/* Edge-triggered I/O readiness bitmask & non-blocking status codes */
#define BAGUIO_IO_READABLE        (1LL << 0)
#define BAGUIO_IO_WRITABLE        (1LL << 1)
#define BAGUIO_IO_READ_CLOSED     (1LL << 2)
#define BAGUIO_IO_WRITE_CLOSED    (1LL << 3)
#define BAGUIO_IO_ERROR           (1LL << 4)

#define BAGUIO_IO_WOULD_BLOCK     (-1LL)
#define BAGUIO_IO_ERR             (-2LL)

#pragma pack(push, 1)
typedef struct {
    int64_t  kind;
    uint64_t handle;
    uint64_t extra;
} baguio_select_branch_t;

typedef struct {
    uint64_t               rt_handle;
    int64_t                biased;
    int64_t                len;
    baguio_select_branch_t branches[BAGUIO_SELECT_MAX_BRANCHES];
} baguio_select_spec_t;
#pragma pack(pop)

/* Coroutine event-driven wait registration outcomes */
#define BAGUIO_CORO_WAIT_PARKED    0
#define BAGUIO_CORO_WAIT_READY     1
#define BAGUIO_CORO_WAIT_CLOSED    2
#define BAGUIO_CORO_WAIT_CANCELLED 3

/* --------------------------------------------------------------------------
 * Runtime lifecycle & diagnostics
 * -------------------------------------------------------------------------- */
uint64_t baguio_rt_create(const baguio_config_t *cfg);
uint64_t baguio_rt_create_current_thread(const baguio_config_t *cfg);
void     baguio_rt_destroy(uint64_t rt_handle);
void     baguio_rt_shutdown(uint64_t rt_handle);
void     baguio_rt_shutdown_now(uint64_t rt_handle);
bool     baguio_rt_shutdown_timeout(uint64_t rt_handle, int64_t timeout_ns);
void     baguio_rt_wait_idle(uint64_t rt_handle);
bool     baguio_rt_is_shutdown(uint64_t rt_handle);
int64_t  baguio_rt_num_workers(uint64_t rt_handle);
void     baguio_rt_metrics(uint64_t rt_handle, baguio_metrics_t *out);
void     baguio_rt_worker_metrics(uint64_t rt_handle, int64_t worker_id, baguio_worker_metrics_t *out);
void     baguio_rt_poll_histogram(uint64_t rt_handle, baguio_poll_histogram_t *out);
void     baguio_rt_reset_poll_histogram(uint64_t rt_handle);
int64_t  baguio_rt_dump_tasks(uint64_t rt_handle, gs_rref out);
bool     baguio_task_dump_read(baguio_bytes_t buf, int64_t index, baguio_task_dump_entry_t *out);
int64_t  baguio_rt_dump_tasks_text(uint64_t rt_handle, gs_rref out);
int64_t  baguio_process_rss_bytes(void);

/* --------------------------------------------------------------------------
 * Task spawning, polling, state updates, waking, joining, cancellation
 * -------------------------------------------------------------------------- */
uint64_t baguio_spawn_bytes(uint64_t rt_handle, int64_t from_worker, uint64_t tag, baguio_bytes_t payload);
uint64_t baguio_spawn_raw(uint64_t rt_handle, int64_t from_worker, uint64_t tag, int64_t arg0, int64_t arg1);
uint64_t baguio_spawn_bytes_detached(uint64_t rt_handle, int64_t from_worker, uint64_t tag, baguio_bytes_t payload);
uint64_t baguio_spawn_raw_detached(uint64_t rt_handle, int64_t from_worker, uint64_t tag, int64_t arg0, int64_t arg1);

/* Worker pulls next task (handles LIFO slot, global interval, local deque,
 * work stealing, timer firing, and timed parking). Returns false on shutdown. */
bool     baguio_worker_next(uint64_t rt_handle, int64_t worker_id, baguio_popped_t *out);

/* Single-threaded / current-thread driver step: like baguio_worker_next,
 * additionally returning false as soon as `watch_task_id` completes/cancels
 * (or when `watch_task_id == 0` and `tasks_in_flight == 0`). */
bool     baguio_worker_next_until(uint64_t rt_handle, int64_t worker_id, uint64_t watch_task_id, baguio_popped_t *out);

/* Read a task's serialized byte payload into a Goose u8[>..] builder. */
bool     baguio_task_read_payload(uint64_t rt_handle, uint64_t task_id, gs_rref out);

/* Finish polling a task:
 *   - complete_bytes / complete_raw: marks task complete with result and wakes joiners.
 *   - suspend_bytes / suspend_raw: saves updated state and yields (if reschedule_now=true,
 *     re-enqueues immediately; else stays idle until woken by timer/sync/wake). */
void     baguio_task_complete_bytes(uint64_t rt_handle, int64_t worker_id, uint64_t task_id, baguio_bytes_t result);
void     baguio_task_complete_raw(uint64_t rt_handle, int64_t worker_id, uint64_t task_id, int64_t result);
void     baguio_task_suspend_bytes(uint64_t rt_handle, int64_t worker_id, uint64_t task_id, baguio_bytes_t state, bool reschedule_now);
void     baguio_task_suspend_raw(uint64_t rt_handle, int64_t worker_id, uint64_t task_id, int64_t arg0, int64_t arg1, bool reschedule_now);
void     baguio_task_finish_if_running(uint64_t rt_handle, int64_t worker_id, uint64_t task_id);

/* Wake a suspended (or currently running) task without losing wakeups. */
bool     baguio_task_wake(uint64_t rt_handle, int64_t from_worker, uint64_t task_id, int64_t reason);

/* Cancel a task. */
bool     baguio_task_cancel(uint64_t rt_handle, uint64_t task_id);

/* Join / await task completion. */
int64_t  baguio_join_status(uint64_t rt_handle, uint64_t task_id);
int64_t  baguio_join_wait_raw(uint64_t rt_handle, uint64_t task_id, int64_t *status_out);
int64_t  baguio_join_wait_bytes(uint64_t rt_handle, uint64_t task_id, gs_rref out);
bool     baguio_join_try_bytes(uint64_t rt_handle, uint64_t task_id, gs_rref out, int64_t *status_out);
bool     baguio_join_try_raw(uint64_t rt_handle, uint64_t task_id, int64_t *val_out, int64_t *status_out);
bool     baguio_join_register_waker(uint64_t rt_handle, uint64_t target_task_id, uint64_t waiter_task_id);
int64_t  baguio_join_register_coro_waker(uint64_t rt_handle, uint64_t target_task_id, uint64_t c_handle, int64_t worker_id, int64_t slot_id);
void     baguio_task_release(uint64_t rt_handle, uint64_t task_id);

/* --------------------------------------------------------------------------
 * Dedicated Blocking Thread Pool & block_in_place (src/baguio_blocking.c)
 * -------------------------------------------------------------------------- */
void     baguio_sleep_ns(int64_t ns);

/* Lane A: Native C blocking OS thread pool (used by C subsystems & async fs) */
uint64_t baguio_spawn_blocking_native(uint64_t rt_handle, int64_t from_worker,
                                      baguio_blocking_fn_t fn, void *user_ctx);
uint64_t baguio_spawn_blocking_sleep_ms(uint64_t rt_handle, int64_t from_worker,
                                        int64_t delay_ms, int64_t result_val);

/* Lane B: Goose `thread_fn` dynamic blocking pool coordinator */
uint64_t baguio_blocking_enqueue_raw(uint64_t rt_handle, int64_t from_worker,
                                     uint64_t tag, int64_t arg0, int64_t arg1,
                                     int64_t *spawn_slot_out);
uint64_t baguio_blocking_enqueue_bytes(uint64_t rt_handle, int64_t from_worker,
                                       uint64_t tag, baguio_bytes_t payload,
                                       int64_t *spawn_slot_out);
void     baguio_blocking_register_goose_tid(uint64_t rt_handle, int64_t slot_id, int64_t tid);
bool     baguio_blocking_next_goose(uint64_t rt_handle, int64_t slot_id, baguio_popped_t *out);
void     baguio_blocking_finish_if_running(uint64_t rt_handle, uint64_t task_id);
bool     baguio_blocking_pop_exited_tid(uint64_t rt_handle, int64_t *tid_out);
bool     baguio_blocking_wait_goose_exit(uint64_t rt_handle);

/* Offload current worker's LIFO + local deque tasks to global queue before blocking */
int64_t  baguio_block_in_place_enter(uint64_t rt_handle, int64_t worker_id);
void     baguio_block_in_place_exit(uint64_t rt_handle, int64_t worker_id);

/* --------------------------------------------------------------------------
 * O(1) 6-Level Hierarchical Timing Wheel & Deterministic Mock Clock
 * -------------------------------------------------------------------------- */
int64_t  baguio_clock_ns(void);
int64_t  baguio_rt_now_ns(uint64_t rt_handle);
void     baguio_time_pause(uint64_t rt_handle);
void     baguio_time_resume(uint64_t rt_handle);
void     baguio_time_set_auto_advance(uint64_t rt_handle, bool enabled);
bool     baguio_time_is_paused(uint64_t rt_handle);
int64_t  baguio_time_advance_ns(uint64_t rt_handle, int64_t delta_ns);
uint64_t baguio_timer_after_ns(uint64_t rt_handle, int64_t delay_ns, uint64_t task_id);
uint64_t baguio_timer_at_ns(uint64_t rt_handle, int64_t deadline_ns, uint64_t task_id);
bool     baguio_timer_cancel(uint64_t rt_handle, uint64_t timer_id);
int64_t  baguio_timer_fire_due(uint64_t rt_handle, int64_t from_worker);
int64_t  baguio_timer_active_count(uint64_t rt_handle);

/* --------------------------------------------------------------------------
 * Structured Task Lifecycle Primitives: CancellationToken, JoinSet, TaskTracker
 * -------------------------------------------------------------------------- */

/* CancellationToken (hierarchical parent/child cancellation tree) */
uint64_t baguio_cancel_token_create(uint64_t rt_handle);
uint64_t baguio_cancel_token_child(uint64_t tok_handle);
void     baguio_cancel_token_destroy(uint64_t tok_handle);
void     baguio_cancel_token_cancel(uint64_t tok_handle, int64_t from_worker);
bool     baguio_cancel_token_is_cancelled(uint64_t tok_handle);
void     baguio_cancel_token_wait_blocking(uint64_t tok_handle);
bool     baguio_cancel_token_register_waker(uint64_t tok_handle, uint64_t task_id);
int64_t  baguio_cancel_token_register_coro_waker(uint64_t tok_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* JoinSet (dynamic set of spawned tasks with out-of-order completion) */
uint64_t baguio_join_set_create(uint64_t rt_handle);
void     baguio_join_set_destroy(uint64_t js_handle);
bool     baguio_join_set_attach(uint64_t js_handle, uint64_t task_id);
int64_t  baguio_join_set_len(uint64_t js_handle);
void     baguio_join_set_abort_all(uint64_t js_handle);
void     baguio_join_set_detach_all(uint64_t js_handle);
/* try_next_* returns: 1 = popped result, 0 = still pending, -1 = set is empty */
int64_t  baguio_join_set_try_next_raw(uint64_t js_handle, uint64_t *task_id_out, int64_t *val_out, int64_t *status_out);
bool     baguio_join_set_wait_next_raw(uint64_t js_handle, uint64_t *task_id_out, int64_t *val_out, int64_t *status_out);
int64_t  baguio_join_set_try_next_bytes(uint64_t js_handle, uint64_t *task_id_out, gs_rref out, int64_t *status_out);
bool     baguio_join_set_wait_next_bytes(uint64_t js_handle, uint64_t *task_id_out, gs_rref out, int64_t *status_out);
bool     baguio_join_set_register_waker(uint64_t js_handle, uint64_t waiter_task_id);
int64_t  baguio_join_set_register_coro_waker(uint64_t js_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* TaskTracker (wait for all tracked tasks to finish after close) */
uint64_t baguio_tracker_create(uint64_t rt_handle);
void     baguio_tracker_destroy(uint64_t tr_handle);
void     baguio_tracker_enter(uint64_t tr_handle);
void     baguio_tracker_exit(uint64_t tr_handle, int64_t from_worker);
bool     baguio_tracker_track_task(uint64_t tr_handle, uint64_t task_id);
bool     baguio_tracker_close(uint64_t tr_handle, int64_t from_worker);
bool     baguio_tracker_reopen(uint64_t tr_handle);
bool     baguio_tracker_is_closed(uint64_t tr_handle);
int64_t  baguio_tracker_len(uint64_t tr_handle);
void     baguio_tracker_wait_blocking(uint64_t tr_handle);
bool     baguio_tracker_register_waker(uint64_t tr_handle, uint64_t waiter_task_id);
int64_t  baguio_tracker_register_coro_waker(uint64_t tr_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* --------------------------------------------------------------------------
 * Sync primitives: Oneshot, Bounded Channel, Notify, Semaphore, Barrier
 * -------------------------------------------------------------------------- */

/* Oneshot */
uint64_t baguio_oneshot_create(uint64_t rt_handle);
void     baguio_oneshot_destroy(uint64_t os_handle);
bool     baguio_oneshot_send_raw(uint64_t os_handle, int64_t from_worker, int64_t val);
bool     baguio_oneshot_send_bytes(uint64_t os_handle, int64_t from_worker, baguio_bytes_t data);
void     baguio_oneshot_close(uint64_t os_handle, int64_t from_worker);
int64_t  baguio_oneshot_try_recv_raw(uint64_t os_handle, int64_t *val_out);
int64_t  baguio_oneshot_try_recv_bytes(uint64_t os_handle, gs_rref out);
int64_t  baguio_oneshot_recv_blocking_raw(uint64_t os_handle, int64_t *val_out);
int64_t  baguio_oneshot_recv_blocking_bytes(uint64_t os_handle, gs_rref out);
bool     baguio_oneshot_register_waker(uint64_t os_handle, uint64_t task_id);
int64_t  baguio_oneshot_register_coro_waker(uint64_t os_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* Bounded Channel (MPMC / MPSC) */
uint64_t baguio_chan_create(uint64_t rt_handle, int64_t capacity);
void     baguio_chan_destroy(uint64_t ch_handle);
void     baguio_chan_close(uint64_t ch_handle, int64_t from_worker);
bool     baguio_chan_is_closed(uint64_t ch_handle);
int64_t  baguio_chan_len(uint64_t ch_handle);
int64_t  baguio_chan_capacity(uint64_t ch_handle);
int64_t  baguio_chan_try_send_raw(uint64_t ch_handle, int64_t from_worker, int64_t val);
int64_t  baguio_chan_try_recv_raw(uint64_t ch_handle, int64_t from_worker, int64_t *val_out);
int64_t  baguio_chan_send_blocking_raw(uint64_t ch_handle, int64_t from_worker, int64_t val);
int64_t  baguio_chan_recv_blocking_raw(uint64_t ch_handle, int64_t from_worker, int64_t *val_out);
int64_t  baguio_chan_try_send_bytes(uint64_t ch_handle, int64_t from_worker, baguio_bytes_t data);
int64_t  baguio_chan_try_recv_bytes(uint64_t ch_handle, int64_t from_worker, gs_rref out);
int64_t  baguio_chan_send_blocking_bytes(uint64_t ch_handle, int64_t from_worker, baguio_bytes_t data);
int64_t  baguio_chan_recv_blocking_bytes(uint64_t ch_handle, int64_t from_worker, gs_rref out);
bool     baguio_chan_register_recv_waker(uint64_t ch_handle, uint64_t task_id);
bool     baguio_chan_register_send_waker(uint64_t ch_handle, uint64_t task_id);
int64_t  baguio_chan_register_recv_coro_waker(uint64_t ch_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);
int64_t  baguio_chan_register_send_coro_waker(uint64_t ch_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* Notify */
uint64_t baguio_notify_create(uint64_t rt_handle);
void     baguio_notify_destroy(uint64_t n_handle);
void     baguio_notify_one(uint64_t n_handle, int64_t from_worker);
void     baguio_notify_waiters(uint64_t n_handle, int64_t from_worker);
bool     baguio_notify_try_consume(uint64_t n_handle);
bool     baguio_notify_has_permit(uint64_t n_handle);
bool     baguio_notify_register_waker(uint64_t n_handle, uint64_t task_id);
int64_t  baguio_notify_register_coro_waker(uint64_t n_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);
void     baguio_notify_wait_blocking(uint64_t n_handle);

/* Semaphore */
uint64_t baguio_sem_create(uint64_t rt_handle, int64_t initial_permits);
void     baguio_sem_destroy(uint64_t s_handle);
void     baguio_sem_close(uint64_t s_handle, int64_t from_worker);
int64_t  baguio_sem_available(uint64_t s_handle);
bool     baguio_sem_try_acquire(uint64_t s_handle, int64_t permits);
bool     baguio_sem_acquire_blocking(uint64_t s_handle, int64_t permits);
bool     baguio_sem_register_waker(uint64_t s_handle, uint64_t task_id, int64_t permits);
int64_t  baguio_sem_register_coro_waker(uint64_t s_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id, int64_t permits);
void     baguio_sem_release(uint64_t s_handle, int64_t from_worker, int64_t permits);

/* Barrier */
uint64_t baguio_barrier_create(uint64_t rt_handle, int64_t parties);
void     baguio_barrier_destroy(uint64_t b_handle);
bool     baguio_barrier_wait_blocking(uint64_t b_handle);
int64_t  baguio_barrier_arrive_async(uint64_t b_handle, int64_t from_worker, uint64_t task_id);

/* Async Mutex (fair FIFO queue with ownership handoff) */
uint64_t baguio_mutex_create(uint64_t rt_handle);
void     baguio_mutex_destroy(uint64_t m_handle);
bool     baguio_mutex_try_lock(uint64_t m_handle);
void     baguio_mutex_lock_blocking(uint64_t m_handle);
void     baguio_mutex_unlock(uint64_t m_handle, int64_t from_worker);
bool     baguio_mutex_register_waker(uint64_t m_handle, uint64_t task_id);
int64_t  baguio_mutex_register_coro_waker(uint64_t m_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* Async RwLock (fair reader/writer queue preventing writer starvation) */
uint64_t baguio_rwlock_create(uint64_t rt_handle);
void     baguio_rwlock_destroy(uint64_t rw_handle);
bool     baguio_rwlock_try_read(uint64_t rw_handle);
bool     baguio_rwlock_try_write(uint64_t rw_handle);
void     baguio_rwlock_read_blocking(uint64_t rw_handle);
void     baguio_rwlock_write_blocking(uint64_t rw_handle);
void     baguio_rwlock_read_unlock(uint64_t rw_handle, int64_t from_worker);
void     baguio_rwlock_write_unlock(uint64_t rw_handle, int64_t from_worker);
bool     baguio_rwlock_register_read_waker(uint64_t rw_handle, uint64_t task_id);
bool     baguio_rwlock_register_write_waker(uint64_t rw_handle, uint64_t task_id);
int64_t  baguio_rwlock_register_read_coro_waker(uint64_t rw_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);
int64_t  baguio_rwlock_register_write_coro_waker(uint64_t rw_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* Watch channel (single-value monotonic version state broadcast) */
uint64_t baguio_watch_create_raw(uint64_t rt_handle, int64_t init_val);
uint64_t baguio_watch_create_bytes(uint64_t rt_handle, baguio_bytes_t init_data);
void     baguio_watch_destroy(uint64_t w_handle);
bool     baguio_watch_send_raw(uint64_t w_handle, int64_t from_worker, int64_t val);
bool     baguio_watch_send_bytes(uint64_t w_handle, int64_t from_worker, baguio_bytes_t data);
void     baguio_watch_close(uint64_t w_handle, int64_t from_worker);
bool     baguio_watch_is_closed(uint64_t w_handle);
uint64_t baguio_watch_version(uint64_t w_handle);
bool     baguio_watch_borrow_raw(uint64_t w_handle, int64_t *val_out, uint64_t *ver_out);
bool     baguio_watch_borrow_bytes(uint64_t w_handle, gs_rref out, uint64_t *ver_out);
bool     baguio_watch_changed_blocking(uint64_t w_handle, uint64_t seen_version, uint64_t *new_ver_out);
bool     baguio_watch_register_waker(uint64_t w_handle, uint64_t seen_version, uint64_t task_id);
int64_t  baguio_watch_register_coro_waker(uint64_t w_handle, uint64_t seen_version, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* Broadcast channel (fixed-capacity ring buffer with per-receiver cursor & lag) */
uint64_t baguio_broadcast_create(uint64_t rt_handle, int64_t capacity);
void     baguio_broadcast_destroy(uint64_t bc_handle);
void     baguio_broadcast_close(uint64_t bc_handle, int64_t from_worker);
bool     baguio_broadcast_is_closed(uint64_t bc_handle);
uint64_t baguio_broadcast_subscribe(uint64_t bc_handle);
int64_t  baguio_broadcast_send_raw(uint64_t bc_handle, int64_t from_worker, int64_t val);
int64_t  baguio_broadcast_send_bytes(uint64_t bc_handle, int64_t from_worker, baguio_bytes_t data);
int64_t  baguio_broadcast_try_recv_raw(uint64_t bc_handle, uint64_t *next_seq_inout, int64_t *val_out, int64_t *lagged_out);
int64_t  baguio_broadcast_try_recv_bytes(uint64_t bc_handle, uint64_t *next_seq_inout, gs_rref out, int64_t *lagged_out);
int64_t  baguio_broadcast_recv_blocking_raw(uint64_t bc_handle, uint64_t *next_seq_inout, int64_t *val_out, int64_t *lagged_out);
int64_t  baguio_broadcast_recv_blocking_bytes(uint64_t bc_handle, uint64_t *next_seq_inout, gs_rref out, int64_t *lagged_out);
bool     baguio_broadcast_register_waker(uint64_t bc_handle, uint64_t next_seq, uint64_t task_id);
int64_t  baguio_broadcast_register_coro_waker(uint64_t bc_handle, uint64_t next_seq, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* Unbounded MPSC channel (segmented 32-item chunked linked queue) */
uint64_t baguio_unbounded_create(uint64_t rt_handle);
void     baguio_unbounded_destroy(uint64_t ch_handle);
void     baguio_unbounded_close(uint64_t ch_handle, int64_t from_worker);
bool     baguio_unbounded_is_closed(uint64_t ch_handle);
int64_t  baguio_unbounded_len(uint64_t ch_handle);
int64_t  baguio_unbounded_send_raw(uint64_t ch_handle, int64_t from_worker, int64_t val);
int64_t  baguio_unbounded_send_bytes(uint64_t ch_handle, int64_t from_worker, baguio_bytes_t data);
int64_t  baguio_unbounded_try_recv_raw(uint64_t ch_handle, int64_t *val_out);
int64_t  baguio_unbounded_try_recv_bytes(uint64_t ch_handle, gs_rref out);
int64_t  baguio_unbounded_recv_blocking_raw(uint64_t ch_handle, int64_t *val_out);
int64_t  baguio_unbounded_recv_blocking_bytes(uint64_t ch_handle, gs_rref out);
bool     baguio_unbounded_register_recv_waker(uint64_t ch_handle, uint64_t task_id);
int64_t  baguio_unbounded_register_recv_coro_waker(uint64_t ch_handle, uint64_t c_handle, int64_t worker_id, int64_t slot_id);

/* --------------------------------------------------------------------------
 * Multi-Branch Select Combinator (src/baguio_select.c)
 * -------------------------------------------------------------------------- */
/* Returns winning branch index (>= 0) + reason_out if immediately ready, or -1 if parked. */
int64_t  baguio_select_watch_task(const baguio_select_spec_t *spec, uint64_t task_id, int64_t *reason_out);
int64_t  baguio_select_watch_coro(const baguio_select_spec_t *spec, uint64_t c_handle,
                                  int64_t worker_id, int64_t slot_id,
                                  int64_t *reason_out, uint64_t *sel_handle_out);
bool     baguio_select_cancel_handle(uint64_t sel_handle, int64_t branch_idx, int64_t reason);
void     baguio_select_release_handle(uint64_t sel_handle);

/* --------------------------------------------------------------------------
 * Coroutine Work-Stealing Coordinator (used by baguio.coro)
 * -------------------------------------------------------------------------- */
uint64_t baguio_coro_coord_create(int64_t num_workers);
void     baguio_coro_coord_destroy(uint64_t c_handle);
void     baguio_coro_task_added(uint64_t c_handle, int64_t count);
void     baguio_coro_task_done(uint64_t c_handle);
void     baguio_coro_record_steal(uint64_t c_handle, int64_t worker_id, int64_t count);
void     baguio_coro_record_poll(uint64_t c_handle, int64_t worker_id);
bool     baguio_coro_should_offload(uint64_t c_handle, int64_t worker_id, int64_t local_ready);
void     baguio_coro_notify_handoff(uint64_t c_handle, int64_t count);
void     baguio_coro_handoff_taken(uint64_t c_handle, int64_t count);
void     baguio_coro_wake_slot(uint64_t c_handle, int64_t worker_id, int64_t slot_id, int64_t reason);
bool     baguio_coro_pop_woken(uint64_t c_handle, int64_t worker_id, int64_t *slot_out, int64_t *reason_out);
/* Wait for handoff work, woken sync slot, nearest deadline, or shutdown. Returns false on shutdown. */
bool     baguio_coro_park_until(uint64_t c_handle, int64_t worker_id, int64_t next_deadline_ns);
void     baguio_coro_shutdown(uint64_t c_handle);
void     baguio_coro_wait_idle(uint64_t c_handle);
bool     baguio_coro_is_shutdown(uint64_t c_handle);
int64_t  baguio_coro_in_flight(uint64_t c_handle);
int64_t  baguio_coro_total_steals(uint64_t c_handle);
int64_t  baguio_coro_total_polls(uint64_t c_handle);
int64_t  baguio_coro_total_parks(uint64_t c_handle);
int64_t  baguio_coro_total_wakes(uint64_t c_handle);


/* --------------------------------------------------------------------------
 * Async I/O Reactor & Networking (src/baguio_io.c: epoll / kqueue)
 * -------------------------------------------------------------------------- */
uint64_t baguio_rt_io_driver(uint64_t rt_handle);
uint64_t baguio_coro_io_driver(uint64_t c_handle);
int64_t  baguio_coro_io_poll(uint64_t c_handle, int64_t worker_id);
int64_t  baguio_io_active_count(uint64_t drv_handle);

int64_t  baguio_io_readiness(uint64_t drv_handle, uint64_t io_id);
bool     baguio_io_register_readable_waker(uint64_t drv_handle, uint64_t io_id, uint64_t task_id);
bool     baguio_io_register_writable_waker(uint64_t drv_handle, uint64_t io_id, uint64_t task_id);
int64_t  baguio_io_register_readable_coro_waker(uint64_t drv_handle, uint64_t io_id,
                                                uint64_t c_handle, int64_t worker_id, int64_t slot_id);
int64_t  baguio_io_register_writable_coro_waker(uint64_t drv_handle, uint64_t io_id,
                                                uint64_t c_handle, int64_t worker_id, int64_t slot_id);
int64_t  baguio_io_try_read(uint64_t drv_handle, uint64_t io_id, gs_rref out, int64_t max_bytes);
int64_t  baguio_io_try_write(uint64_t drv_handle, uint64_t io_id, baguio_bytes_t data);
bool     baguio_io_shutdown_write(uint64_t drv_handle, uint64_t io_id);
void     baguio_io_close(uint64_t drv_handle, uint64_t io_id);

/* TCP */
uint64_t baguio_tcp_bind(uint64_t drv_handle, baguio_bytes_t addr, int64_t port, int64_t backlog);
int64_t  baguio_tcp_local_port(uint64_t drv_handle, uint64_t io_id);
int64_t  baguio_tcp_peer_port(uint64_t drv_handle, uint64_t io_id);
int64_t  baguio_tcp_try_accept(uint64_t drv_handle, uint64_t listener_id, uint64_t *stream_id_out);
uint64_t baguio_tcp_connect(uint64_t drv_handle, baguio_bytes_t addr, int64_t port, int64_t *status_out);
int64_t  baguio_tcp_finish_connect(uint64_t drv_handle, uint64_t io_id);
bool     baguio_tcp_set_nodelay(uint64_t drv_handle, uint64_t io_id, bool enabled);

/* UDP */
uint64_t baguio_udp_bind(uint64_t drv_handle, baguio_bytes_t addr, int64_t port);
int64_t  baguio_udp_local_port(uint64_t drv_handle, uint64_t io_id);
int64_t  baguio_udp_try_send_to(uint64_t drv_handle, uint64_t io_id, baguio_bytes_t data,
                                baguio_bytes_t addr, int64_t port);
int64_t  baguio_udp_try_recv_from(uint64_t drv_handle, uint64_t io_id, gs_rref out, int64_t max_bytes,
                                  gs_rref peer_addr_out, int64_t *peer_port_out);
bool     baguio_udp_join_multicast_v4(uint64_t drv_handle, uint64_t io_id,
                                      baguio_bytes_t multiaddr, baguio_bytes_t iface);

/* Unix domain sockets */
uint64_t baguio_unix_bind(uint64_t drv_handle, baguio_bytes_t path, int64_t backlog);
int64_t  baguio_unix_try_accept(uint64_t drv_handle, uint64_t listener_id, uint64_t *stream_id_out);
uint64_t baguio_unix_connect(uint64_t drv_handle, baguio_bytes_t path, int64_t *status_out);

/* Buffered I/O & Stream Copy (coroutine-safe fixed-size handles) */
#define BAGUIO_IO_COPY_DONE       0
#define BAGUIO_IO_COPY_WAIT_READ  1
#define BAGUIO_IO_COPY_WAIT_WRITE 2

uint64_t baguio_buf_reader_create(uint64_t drv_handle, uint64_t io_id, int64_t cap);
void     baguio_buf_reader_destroy(uint64_t r_handle);
int64_t  baguio_buf_reader_buffered(uint64_t r_handle);
bool     baguio_buf_reader_is_eof(uint64_t r_handle);
int64_t  baguio_buf_reader_try_read(uint64_t r_handle, gs_rref out, int64_t max_bytes);
int64_t  baguio_buf_reader_try_read_line(uint64_t r_handle, gs_rref out);
int64_t  baguio_buf_reader_try_read_exact(uint64_t r_handle, gs_rref out, int64_t n);

uint64_t baguio_buf_writer_create(uint64_t drv_handle, uint64_t io_id, int64_t cap);
void     baguio_buf_writer_destroy(uint64_t w_handle);
int64_t  baguio_buf_writer_pending(uint64_t w_handle);
int64_t  baguio_buf_writer_write(uint64_t w_handle, baguio_bytes_t data);
int64_t  baguio_buf_writer_try_flush(uint64_t w_handle);

uint64_t baguio_io_copier_create(uint64_t src_drv, uint64_t src_id,
                                 uint64_t dst_drv, uint64_t dst_id, int64_t chunk_size);
void     baguio_io_copier_destroy(uint64_t c_handle);
int64_t  baguio_io_copier_step(uint64_t c_handle);
int64_t  baguio_io_copier_total(uint64_t c_handle);

/* --------------------------------------------------------------------------
 * Async Filesystem (src/baguio_fs.c: native blocking pool offload)
 * -------------------------------------------------------------------------- */
#define BAGUIO_FS_OPEN_READ   0
#define BAGUIO_FS_OPEN_CREATE 1
#define BAGUIO_FS_OPEN_RW     2
#define BAGUIO_FS_OPEN_APPEND 3

#define BAGUIO_SEEK_START     0
#define BAGUIO_SEEK_CURRENT   1
#define BAGUIO_SEEK_END       2

typedef struct {
    int64_t size;
    int64_t modified_ns;
    int64_t permissions;
    int64_t is_file;
    int64_t is_dir;
    int64_t exists;
} baguio_fs_metadata_t;

uint64_t baguio_fs_read(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_write(uint64_t rt_handle, int64_t from_worker,
                         baguio_bytes_t path, baguio_bytes_t data);
uint64_t baguio_fs_copy(uint64_t rt_handle, int64_t from_worker,
                        baguio_bytes_t from_path, baguio_bytes_t to_path);
uint64_t baguio_fs_rename(uint64_t rt_handle, int64_t from_worker,
                          baguio_bytes_t from_path, baguio_bytes_t to_path);
uint64_t baguio_fs_remove_file(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_remove_dir(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_remove_dir_all(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_create_dir(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_create_dir_all(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_metadata(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);
uint64_t baguio_fs_read_dir(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path);

uint64_t baguio_fs_open(uint64_t rt_handle, int64_t from_worker,
                        baguio_bytes_t path, int64_t mode);
uint64_t baguio_fs_file_read(uint64_t rt_handle, int64_t from_worker,
                             uint64_t file_handle, int64_t max_bytes);
uint64_t baguio_fs_file_write(uint64_t rt_handle, int64_t from_worker,
                              uint64_t file_handle, baguio_bytes_t data);
uint64_t baguio_fs_file_seek(uint64_t rt_handle, int64_t from_worker,
                             uint64_t file_handle, int64_t offset, int64_t whence);
uint64_t baguio_fs_file_sync(uint64_t rt_handle, int64_t from_worker,
                             uint64_t file_handle, bool data_only);
uint64_t baguio_fs_file_metadata(uint64_t rt_handle, int64_t from_worker, uint64_t file_handle);
uint64_t baguio_fs_file_close(uint64_t rt_handle, int64_t from_worker, uint64_t file_handle);
void     baguio_fs_file_close_sync(uint64_t file_handle);

int64_t  baguio_fs_join_status(uint64_t rt_handle, uint64_t task_id);
int64_t  baguio_fs_join_bytes(uint64_t rt_handle, uint64_t task_id, gs_rref out);
int64_t  baguio_fs_join_file(uint64_t rt_handle, uint64_t task_id, uint64_t *file_handle_out);
int64_t  baguio_fs_join_metadata(uint64_t rt_handle, uint64_t task_id,
                                 baguio_fs_metadata_t *meta_out);

/* --------------------------------------------------------------------------
 * Async OS Signals (src/baguio_signal.c: async-signal-safe self-pipe reactor)
 * -------------------------------------------------------------------------- */
#define BAGUIO_SIG_INT  1
#define BAGUIO_SIG_TERM 2
#define BAGUIO_SIG_HUP  3
#define BAGUIO_SIG_USR1 4
#define BAGUIO_SIG_USR2 5
#define BAGUIO_SIG_ALRM 6
#define BAGUIO_SIG_CHLD 7
#define BAGUIO_SIG_PIPE 8

uint64_t baguio_signal_subscribe(uint64_t drv_handle, int64_t sig_kind, uint64_t *io_id_out);
int64_t  baguio_signal_try_recv(uint64_t sig_handle);
void     baguio_signal_close(uint64_t sig_handle);
bool     baguio_signal_raise_self(int64_t sig_kind);

/* --------------------------------------------------------------------------
 * Async Subprocesses (src/baguio_process.c: reactor pipes + pidfd/SIGCHLD)
 * -------------------------------------------------------------------------- */
#define BAGUIO_STDIO_INHERIT 0
#define BAGUIO_STDIO_PIPED   1
#define BAGUIO_STDIO_NULL    2

typedef struct {
    int64_t  pid;
    uint64_t stdin_io_id;
    uint64_t stdout_io_id;
    uint64_t stderr_io_id;
    uint64_t exit_io_id;
} baguio_child_info_t;

uint64_t baguio_cmd_create(baguio_bytes_t program);
void     baguio_cmd_destroy(uint64_t cmd_handle);
void     baguio_cmd_arg(uint64_t cmd_handle, baguio_bytes_t arg);
void     baguio_cmd_env(uint64_t cmd_handle, baguio_bytes_t key, baguio_bytes_t val);
void     baguio_cmd_env_clear(uint64_t cmd_handle);
void     baguio_cmd_current_dir(uint64_t cmd_handle, baguio_bytes_t dir);
void     baguio_cmd_stdin(uint64_t cmd_handle, int64_t cfg);
void     baguio_cmd_stdout(uint64_t cmd_handle, int64_t cfg);
void     baguio_cmd_stderr(uint64_t cmd_handle, int64_t cfg);
void     baguio_cmd_kill_on_drop(uint64_t cmd_handle, bool enabled);

uint64_t baguio_cmd_spawn(uint64_t drv_handle, uint64_t cmd_handle,
                          baguio_child_info_t *info_out);
bool     baguio_child_try_wait(uint64_t child_handle, int64_t *code_out, int64_t *signal_out);
bool     baguio_child_kill(uint64_t child_handle);
bool     baguio_child_signal(uint64_t child_handle, int64_t sig_kind);
void     baguio_child_close_stdin(uint64_t child_handle);
void     baguio_child_close_stdout(uint64_t child_handle);
void     baguio_child_close_stderr(uint64_t child_handle);
void     baguio_child_close(uint64_t child_handle);

#ifdef __cplusplus
}
#endif

#endif /* BAGUIO_H */
