// examples/quickstart.goose — Minimal introduction to baguio's work-stealing runtime.
import std;
import baguio from "..";

struct WorkItem {
    id: i64,
    value: i64,
}

struct WorkResult {
    id: i64,
    squared: i64,
    worker_id: i64,
}

fn process_item(ctx: baguio::WorkerContext, item: WorkItem) {
    baguio::complete(ctx, WorkResult {
        id: item.id,
        squared: item.value * item.value,
        worker_id: ctx.worker_id,
    });
}

thread_fn worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<WorkItem>(rt, worker_id) { ctx, item =>
        process_item(ctx, item);
    };
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, worker);

    var handles: baguio::JoinHandle[>..] = [];
    for i in 12 {
        let h = baguio::spawn<WorkItem>(rt, WorkItem { id: i + 1, value: i + 1 });
        handles.push(h);
    }

    var total: i64 = 0;
    for h in handles {
        let res, ok = baguio::join<WorkResult>(h);
        assert(ok);
        total += res.squared;
        print("task #", res.id, ": ", res.id, "^2 = ", res.squared, " (worker ", res.worker_id, ")");
    }

    // 1^2 + 2^2 + ... + 12^2 = 650
    assert(total == 650);
    let m = baguio::metrics(rt);
    print("total=", total, " completed=", m.tasks_completed, " stolen=", m.tasks_stolen);

    baguio::close(rt, tids);
}
