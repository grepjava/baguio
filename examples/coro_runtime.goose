// examples/coro_runtime.goose — Multi-threaded work-stealing coroutine runtime
// running Goose `coro fn` tasks with async timers, yields, bounded channels,
// semaphores, and notify signals.
import std;
import baguio from "..";

coro fn job_feeder(
    count: i64,
    jobs_ch: baguio::Channel,
    start_signal: baguio::Notify
) -> i64 yield baguio::Wait resume baguio::Event {
    // Wait until main releases the start signal.
    while !baguio::try_consume(start_signal) {
        yield baguio::wait_notify_on(start_signal);
    }

    for i in count {
        loop {
            let st = baguio::try_send_raw(jobs_ch, (i + 1) * 10);
            if st == baguio::CH_OK { break; }
            assert(st != baguio::CH_CLOSED);
            yield baguio::wait_send(jobs_ch);
        }
        if (i % 4) == 0 {
            yield baguio::wait_yield();
        }
    }
    baguio::close(jobs_ch);
    return count;
}

coro fn job_processor(
    worker_tag: i64,
    jobs_ch: baguio::Channel,
    results_ch: baguio::Channel,
    rate_limit: baguio::Semaphore
) -> i64 yield baguio::Wait resume baguio::Event {
    var processed: i64 = 0;
    loop {
        var job: i64 = 0;
        var has_job: bool = false;
        loop {
            let v, st = baguio::try_recv_raw(jobs_ch);
            if st == baguio::CH_OK {
                job = v;
                has_job = true;
                break;
            }
            if st == baguio::CH_CLOSED { break; }
            yield baguio::wait_recv(jobs_ch);
        }
        if !has_job { break; }

        // Limit concurrent "I/O" operations to 4 via async Semaphore.
        while !baguio::try_acquire(rate_limit, 1) {
            yield baguio::wait_semaphore(rate_limit, 1);
        }
        // Simulate 2ms async I/O latency without blocking the OS worker thread!
        yield baguio::wait_sleep_ms(2);
        baguio::release(rate_limit, 1);

        let out = job + worker_tag;
        loop {
            let st = baguio::try_send_raw(results_ch, out);
            if st == baguio::CH_OK { break; }
            yield baguio::wait_send(results_ch);
        }
        processed++;
    }
    return processed;
}

enum AppCoro {
    Feeder    { f: job_feeder },
    Processor { f: job_processor },
}

fn step_app_coro(t: AppCoro&, ev: baguio::Event) -> baguio::PollStep {
    match t {
        Feeder fd => {
            var f = fd.f;
            let step = baguio::poll_coro(f, ev);
            t = AppCoro.Feeder { f: f };
            return step;
        },
        Processor pr => {
            var f = pr.f;
            let step = baguio::poll_coro(f, ev);
            t = AppCoro.Processor { f: f };
            return step;
        },
    }
}

thread_fn coro_worker(rt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<AppCoro>(rt, worker_id, step_app_coro);
}

fn main() {
    let rt = baguio::coro_runtime_new(4);
    let tids = baguio::coro_start_workers(rt, coro_worker);

    let num_jobs: i64 = 32;
    let jobs_ch = baguio::channel_new(6);
    let results_ch = baguio::channel_new(num_jobs + 4);
    let start_signal = baguio::notify_new();
    let rate_limit = baguio::semaphore_new(4);

    // Spawn 1 feeder + 8 concurrent processor coroutines across 4 OS workers.
    baguio::coro_spawn<AppCoro>(rt, AppCoro.Feeder {
        f: job_feeder { count: num_jobs, jobs_ch: jobs_ch, start_signal: start_signal },
    });
    for p in 8 {
        baguio::coro_spawn<AppCoro>(rt, AppCoro.Processor {
            f: job_processor {
                worker_tag: 1,
                jobs_ch: jobs_ch,
                results_ch: results_ch,
                rate_limit: rate_limit,
            },
        });
    }

    let t0 = baguio::now_ns();
    baguio::notify_one(start_signal);

    var sum: i64 = 0;
    for i in num_jobs {
        let v, ok = baguio::recv_blocking_raw(results_ch);
        assert(ok);
        sum += v;
    }

    baguio::coro_wait_idle(rt);
    let elapsed_ms = (baguio::now_ns() - t0) / baguio::NS_PER_MS;

    // sum((i+1)*10 + 1 for i in 0..32) = 10*(32*33/2) + 32 = 5312
    assert(sum == 5312);
    print("Coro runtime finished ", num_jobs, " async jobs in ", elapsed_ms, " ms",
          " (sum=", sum,
          ", polls=", baguio::coro_total_polls(rt),
          ", steals=", baguio::coro_total_steals(rt), ")");

    baguio::destroy(rate_limit);
    baguio::destroy(start_signal);
    baguio::destroy(jobs_ch);
    baguio::destroy(results_ch);
    baguio::coro_close(rt, tids);
}
