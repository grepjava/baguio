// Test: Generation-tagged task slab recycling across 10,000,000+ tasks on a
// 4-worker runtime, bounded RSS (< 16 MB), and stale JoinHandle ABA safety.
import std;
import baguio from "..";

const TAG_BATCH_SPAWN: u64 = 1;
const TAG_LEAF_NOOP: u64   = 2;
const TAG_COMPUTE: u64     = 3;
const TAG_LONG_PARK: u64   = 4;

fn handle_raw(ctx: baguio::WorkerContext) {
    if ctx.tag == TAG_LEAF_NOOP {
        baguio::complete_raw(ctx, ctx.arg0);
        return;
    }
    if ctx.tag == TAG_COMPUTE {
        baguio::complete_raw(ctx, ctx.arg0 * 3 + ctx.arg1);
        return;
    }
    if ctx.tag == TAG_LONG_PARK {
        if ctx.arg1 == 0 {
            baguio::timer_after_ms(ctx, 5000);
            baguio::park_raw(ctx, ctx.arg0, 1);
            return;
        }
        baguio::complete_raw(ctx, ctx.arg0);
        return;
    }
    if ctx.tag == TAG_BATCH_SPAWN {
        // Spawn `arg0` detached tasks in waves of 128 so concurrent live tasks
        // stay bounded and slab slots continuously recycle on worker freelists.
        var rem = ctx.arg0;
        let wave: i64 = if rem > 128 { 128 } else { rem };
        for i in wave {
            baguio::spawn_detached_raw(ctx, TAG_LEAF_NOOP, i, 0);
        }
        rem -= wave;
        if rem > 0 {
            baguio::yield_raw(ctx, rem, 0);
        } else {
            baguio::complete_raw(ctx, 1);
        }
        return;
    }
    baguio::complete_raw(ctx, 0);
}

thread_fn raw_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_raw_worker(rt, worker_id) { ctx =>
        handle_raw(ctx);
    };
}

fn main() {
    let rt = baguio::runtime_new(4);
    let tids = baguio::start_workers(rt, raw_worker);

    // ------------------------------------------------------------------------
    // Part 1: Stale JoinHandle ABA protection & generation wrap safety
    // ------------------------------------------------------------------------
    let h1 = baguio::spawn_raw(rt, TAG_COMPUTE, 10, 7);
    let v1, ok1 = baguio::join_raw(h1);
    assert(ok1 && v1 == 37);
    let slot1 = h1.task_id & 0xFFFFFFFF;
    let gen1  = h1.task_id >> 32;
    assert(gen1 >= 1);

    // Release h1 so its slot can be recycled.
    baguio::release(h1);
    // Double release must be a safe no-op.
    baguio::release(h1);

    // Stale handle must immediately report CANCELLED and fail wake/cancel safely.
    assert(baguio::join_status(h1) == baguio::JOIN_CANCELLED);
    let _, stale_st = baguio::try_join_raw(h1);
    assert(stale_st == baguio::JOIN_CANCELLED);
    let _, stale_ok = baguio::join_raw(h1);
    assert(!stale_ok);
    assert(!baguio::cancel(h1));
    assert(!baguio::wake(rt, h1.task_id, baguio::WAKE_READY));

    // Reuse slot1 with a long-parked task and confirm stale h1 CANNOT cancel it!
    var reused_live = baguio::JoinHandle { .. };
    var found_reuse = false;
    var temp_hs: baguio::JoinHandle[>..] = [];
    for i in 512 {
        let h = baguio::spawn_raw(rt, TAG_LONG_PARK, 999, 0);
        if (h.task_id & 0xFFFFFFFF) == slot1 {
            let gen2 = h.task_id >> 32;
            assert(gen2 > gen1);
            reused_live = h;
            found_reuse = true;
            break;
        }
        temp_hs.push(h);
    }
    assert(found_reuse);

    // Stale h1 pointing to the same slot index must NOT affect reused_live!
    assert(!baguio::cancel(h1));
    assert(!baguio::wake(rt, h1.task_id, baguio::WAKE_READY));
    baguio::release(h1);
    assert(baguio::join_status(reused_live) == baguio::JOIN_PENDING);

    // Cleanly cancel reused_live and temp handles and release them.
    assert(baguio::cancel(reused_live));
    let _, live_ok = baguio::join_take_raw(reused_live);
    assert(!live_ok);
    for h in temp_hs {
        baguio::cancel(h);
        baguio::join_take_raw(h);
    }
    baguio::wait_idle(rt);

    // ------------------------------------------------------------------------
    // Part 2: 100,000 joined + released tasks (exercises REF_JOIN_HANDLE drop)
    // ------------------------------------------------------------------------
    let join_batches: i64 = 1000;
    let batch_sz: i64 = 100;
    var join_sum: i64 = 0;
    var batch: baguio::JoinHandle[>..] = [];
    for b in join_batches {
        batch.clear();
        for i in batch_sz {
            batch.push(baguio::spawn_raw(rt, TAG_COMPUTE, i, b));
        }
        for h in batch {
            let v, ok = baguio::join_take_raw(h);
            assert(ok);
            join_sum += v;
        }
    }
    let expected_join_sum = join_batches * (3 * (batch_sz * (batch_sz - 1) / 2))
                          + batch_sz * (join_batches * (join_batches - 1) / 2);
    assert(join_sum == expected_join_sum);

    // ------------------------------------------------------------------------
    // Part 3: 10,000,000+ recycled tasks on 4 workers with bounded RSS < 16 MB
    // ------------------------------------------------------------------------
    let t0 = baguio::now_ns();
    let drivers: i64 = 16;
    let per_driver: i64 = 625000; // 16 * 625,000 = 10,000,000 tasks!
    var driver_hs: baguio::JoinHandle[>..] = [];
    for d in drivers {
        driver_hs.push(baguio::spawn_raw(rt, TAG_BATCH_SPAWN, per_driver, 0));
    }
    for h in driver_hs {
        let v, ok = baguio::join_take_raw(h);
        assert(ok && v == 1);
    }
    baguio::wait_idle(rt);
    let elapsed_ms = (baguio::now_ns() - t0) / 1000000;

    let m = baguio::metrics(rt);
    let rss_bytes = baguio::process_rss_bytes();
    let rss_mb = rss_bytes / (1024 * 1024);

    assert(m.tasks_spawned >= 10100000);
    assert(m.tasks_completed >= 10100000);
    assert(m.tasks_in_flight == 0);
    assert(m.tasks_recycled >= 10000000);
    // Bounded slab footprint: must reuse a tiny number of slots (< 16k) for 10M+ tasks!
    assert(m.slab_slots_allocated < 16384);
    // Bounded process RSS (< 16 MB) on platforms reporting /proc/self/statm.
    if rss_bytes > 0 {
        assert(rss_bytes < 16 * 1024 * 1024);
    }

    baguio::close(rt, tids);
    print("PASS test_slab_recycle: spawned=", m.tasks_spawned,
          " recycled=", m.tasks_recycled,
          " slab_slots=", m.slab_slots_allocated,
          " rss_mb=", rss_mb,
          " elapsed_ms=", elapsed_ms);
}
