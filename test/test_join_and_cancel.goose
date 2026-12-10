// Test: JoinHandle (blocking & async watch_join), try_join, and task cancellation.
import std;
import baguio from "..";

enum Task {
    Leaf { x: i64 },
    Parent {
        phase: i64,
        left: baguio::JoinHandle,
        right: baguio::JoinHandle,
    },
    SlowParked { steps: i64 },
}

fn handle_task(ctx: baguio::WorkerContext, task: Task) {
    match task {
        Leaf l => {
            baguio::complete_raw(ctx, l.x * l.x + 1);
        },
        Parent p => {
            if p.phase == 0 {
                let lh = baguio::spawn<Task>(ctx, Task.Leaf { x: 6 });
                let rh = baguio::spawn<Task>(ctx, Task.Leaf { x: 9 });
                let next: Task = Task.Parent { phase: 1, left: lh, right: rh };
                if baguio::watch_join(ctx, lh) {
                    baguio::park<Task>(ctx, next);
                } else {
                    baguio::yield_task<Task>(ctx, next);
                }
            } else if p.phase == 1 {
                let _, lst = baguio::try_join_raw(p.left);
                if lst == baguio::JOIN_PENDING {
                    if baguio::watch_join(ctx, p.left) {
                        baguio::park<Task>(ctx, task);
                        return;
                    }
                }
                let next: Task = Task.Parent { phase: 2, left: p.left, right: p.right };
                if baguio::watch_join(ctx, p.right) {
                    baguio::park<Task>(ctx, next);
                } else {
                    baguio::yield_task<Task>(ctx, next);
                }
            } else {
                let lv, lst = baguio::try_join_raw(p.left);
                let rv, rst = baguio::try_join_raw(p.right);
                if rst == baguio::JOIN_PENDING {
                    if baguio::watch_join(ctx, p.right) {
                        baguio::park<Task>(ctx, task);
                        return;
                    }
                }
                assert(lst == baguio::JOIN_COMPLETED && rst == baguio::JOIN_COMPLETED);
                baguio::complete_raw(ctx, lv + rv);
            }
        },
        SlowParked s => {
            baguio::timer_after_ms(ctx, 10000);
            baguio::park<Task>(ctx, task);
        },
    }
}

thread_fn worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<Task>(rt, worker_id) { ctx, task =>
        handle_task(ctx, task);
    };
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, worker);

    // 1. Async parent-child join tree (6*6+1 = 37, 9*9+1 = 82 -> sum = 119).
    let ph = baguio::spawn<Task>(rt, Task.Parent {
        phase: 0,
        left: baguio::JoinHandle { .. },
        right: baguio::JoinHandle { .. },
    });
    let sum, ok = baguio::join_raw(ph);
    assert(ok && sum == 119);
    assert(baguio::is_finished(ph));
    assert(baguio::join_status(ph) == baguio::JOIN_COMPLETED);

    // 2. Task cancellation before timer fires.
    let sh = baguio::spawn<Task>(rt, Task.SlowParked { steps: 1 });
    let cancelled = baguio::cancel(sh);
    assert(cancelled);
    let _, sok = baguio::join_raw(sh);
    assert(!sok);
    assert(baguio::join_status(sh) == baguio::JOIN_CANCELLED);
    // Double cancel returns false.
    assert(!baguio::cancel(sh));

    baguio::wait_idle(rt);
    let m = baguio::metrics(rt);
    assert(m.tasks_cancelled == 1);
    assert(m.tasks_completed == 3);
    assert(m.tasks_in_flight == 0);

    baguio::close(rt, tids);
    print("PASS test_join_and_cancel: parent_sum=", sum, " cancelled=", m.tasks_cancelled);
}
