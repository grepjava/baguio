// Test: Multi-threaded work-stealing coroutine scheduler for Goose `coro fn`
// tasks using baguio::CoroRuntime, timers, cooperative yields, bounded
// Channel, and Semaphore.
import std;
import baguio from "..";

coro fn producer_coro(
    start: i64,
    count: i64,
    in_ch: baguio::Channel
) -> i64 yield baguio::Wait resume baguio::Event {
    for i in count {
        loop {
            let st = baguio::try_send_raw(in_ch, start + i);
            if st == baguio::CH_OK { break; }
            assert(st != baguio::CH_CLOSED);
            let ev = yield baguio::wait_send(in_ch);
            assert(ev != baguio::Event.Closed);
        }
        if (i % 5) == 0 {
            yield baguio::wait_yield();
        }
    }
    return count;
}

coro fn async_worker_coro(
    id: i64,
    delay_ms: i64,
    in_ch: baguio::Channel,
    out_ch: baguio::Channel,
    sem: baguio::Semaphore
) -> i64 yield baguio::Wait resume baguio::Event {
    // Async semaphore acquire (suspends without blocking the OS worker thread).
    while !baguio::try_acquire(sem, 1) {
        let ev = yield baguio::wait_semaphore(sem, 1);
        assert(ev != baguio::Event.Closed);
    }

    // Async timer sleep + cooperative yield.
    if delay_ms > 0 {
        yield baguio::wait_sleep_ms(delay_ms);
    }
    yield baguio::wait_yield();

    // Async bounded channel recv.
    var got_val: i64 = 0;
    var got_ok: bool = false;
    loop {
        let v, st = baguio::try_recv_raw(in_ch);
        if st == baguio::CH_OK {
            got_val = v;
            got_ok = true;
            break;
        }
        if st == baguio::CH_CLOSED { break; }
        let ev = yield baguio::wait_recv(in_ch);
        if ev == baguio::Event.Cancelled { break; }
    }

    baguio::release(sem, 1);

    if got_ok {
        let res = id * 1000 + got_val;
        loop {
            let st = baguio::try_send_raw(out_ch, res);
            if st == baguio::CH_OK { break; }
            assert(st != baguio::CH_CLOSED);
            yield baguio::wait_send(out_ch);
        }
        return res;
    }
    return -1;
}

enum CoroTask {
    Producer { f: producer_coro },
    Worker   { f: async_worker_coro },
}

fn step_coro(t: CoroTask&, ev: baguio::Event) -> baguio::PollStep {
    match t {
        Producer p => {
            var f = p.f;
            let step = baguio::poll_coro(f, ev);
            t = CoroTask.Producer { f: f };
            return step;
        },
        Worker w => {
            var f = w.f;
            let step = baguio::poll_coro(f, ev);
            t = CoroTask.Worker { f: f };
            return step;
        },
    }
}

thread_fn coro_worker(rt: baguio::CoroRuntime, worker_id: i64) {
    baguio::coro_worker_loop<CoroTask>(rt, worker_id, step_coro);
}

fn main() {
    let rt = baguio::coro_runtime_new(4);
    let tids = baguio::coro_start_workers(rt, coro_worker);

    let n: i64 = 40;
    let in_ch = baguio::channel_new(8); // Small bounded channel -> exercises async send/recv suspension!
    let out_ch = baguio::channel_new(n + 8);
    let sem = baguio::semaphore_new(6);

    // Spawn 2 async producer coroutines feeding values 1..20 and 21..40.
    baguio::coro_spawn<CoroTask>(rt, CoroTask.Producer {
        f: producer_coro { start: 1, count: 20, in_ch: in_ch },
    });
    baguio::coro_spawn<CoroTask>(rt, CoroTask.Producer {
        f: producer_coro { start: 21, count: 20, in_ch: in_ch },
    });

    // Spawn 40 async worker coroutines with mixed timers, yields, semaphores, and channels!
    for i in n {
        baguio::coro_spawn<CoroTask>(rt, CoroTask.Worker {
            f: async_worker_coro {
                id: i + 1,
                delay_ms: if i % 4 == 0 { 5 } else { 0 },
                in_ch: in_ch,
                out_ch: out_ch,
                sem: sem,
            },
        });
    }

    // Collect all 40 results.
    var sum: i64 = 0;
    for i in n {
        let v, ok = baguio::recv_blocking_raw(out_ch);
        assert(ok);
        sum += v;
    }

    // Every id in 1..40 is paired with a unique value in 1..40:
    // sum(id * 1000 + v) == 1001 * (40 * 41 / 2)
    let expected = 1001 * (n * (n + 1) / 2);
    assert(sum == expected);

    baguio::coro_wait_idle(rt);
    assert(baguio::coro_in_flight(rt) == 0);
    let polls = baguio::coro_total_polls(rt);
    let steals = baguio::coro_total_steals(rt);
    assert(polls >= n * 2);

    baguio::destroy(sem);
    baguio::destroy(in_ch);
    baguio::destroy(out_ch);
    baguio::coro_close(rt, tids);

    print("PASS test_coro_scheduler: sum=", sum, " polls=", polls, " steals=", steals);
}
