// test/test_fs.goose — Phase 6.1 async filesystem tests:
//   1. Concurrent one-shot async fs ops (write/read/copy/rename/metadata/read_dir/remove)
//      on Runtime (non-blocking worker threads + native blocking pool offload).
//   2. Handle-based async File (create/write/sync/metadata/open_rw/seek/read/close)
//      and Select `on_join` integration on CoroRuntime.
import std;
import baguio from "..";

fn bytes_eq(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    var i: i64 = 0;
    while i < a.len {
        if a[i] != b[i] { return false; }
        i++;
    }
    return true;
}

fn push_bytes(dst: u8[>..]&, src: const u8[:]) {
    var i: i64 = 0;
    while i < src.len {
        dst.push(src[i]);
        i++;
    }
}

fn push_i64(dst: u8[>..]&, v: i64) {
    if v == 0 {
        dst.push('0');
        return;
    }
    var n = v;
    if n < 0 {
        dst.push('-');
        n = -n;
    }
    var tmp: u8[>..] = [];
    while n > 0 {
        let d = (n % 10) as u8;
        tmp.push(('0') + d);
        n = n / 10;
    }
    var i = tmp.len - 1;
    while i >= 0 {
        dst.push(tmp[i]);
        i--;
    }
}

fn make_path(base: const u8[:], suffix: const u8[:], idx: i64) -> u8[>..] {
    var out: u8[>..] = [];
    push_bytes(out, base);
    push_bytes(out, "/");
    push_bytes(out, suffix);
    if idx >= 0 {
        push_i64(out, idx);
    }
    return out;
}

// ============================================================================
// Part 1: Runtime Async Tasks + Concurrent Blocking Pool Offload
// ============================================================================

struct RtFsTaskState {
    step: i64                  = 0,
    idx: i64                   = 0,
    base_id: i64               = 0,
    join_h: baguio::JoinHandle = baguio::JoinHandle { .. },
    done_ch: baguio::Channel   = baguio::Channel { .. },
}

fn make_base(base_id: i64) -> u8[>..] {
    var base: u8[>..] = [];
    push_bytes(base, "/tmp/baguio_fs_test_");
    push_i64(base, base_id);
    return base;
}

fn rt_fs_task_step(ctx: baguio::WorkerContext, st: RtFsTaskState) {
    var s = st;
    let base = make_base(s.base_id);
    if s.step == 0 {
        let p = make_path(base[..], "file_", s.idx);
        var payload: u8[>..] = [];
        push_bytes(payload, "hello_baguio_fs_");
        push_i64(payload, s.idx);
        s.join_h = baguio::fs_write(ctx, p[..], payload[..]);
        s.step = 1;
        if baguio::watch_join(ctx, s.join_h) {
            baguio::park<RtFsTaskState>(ctx, s);
            return;
        }
    }

    if s.step == 1 {
        let wlen = baguio::fs_join_status(s.join_h);
        assert(wlen > 0);
        let p = make_path(base[..], "file_", s.idx);
        s.join_h = baguio::fs_read(ctx, p[..]);
        s.step = 2;
        if baguio::watch_join(ctx, s.join_h) {
            baguio::park<RtFsTaskState>(ctx, s);
            return;
        }
    }

    if s.step == 2 {
        var got: u8[>..] = [];
        let rlen = baguio::fs_join_bytes(s.join_h, got);
        var expected: u8[>..] = [];
        push_bytes(expected, "hello_baguio_fs_");
        push_i64(expected, s.idx);
        assert(rlen == expected.len);
        assert(bytes_eq(got[..], expected[..]));
        assert(baguio::try_send_raw(s.done_ch, ctx, s.idx) == baguio::CH_OK);
        baguio::complete_raw(ctx, rlen);
    }
}

thread_fn rt_fs_worker(rt: baguio::Runtime, worker_id: i64) {
    baguio::run_worker<RtFsTaskState>(rt, worker_id, rt_fs_task_step);
}

// ============================================================================
// Part 2: CoroRuntime Handle-Based File + Select `on_join`
// ============================================================================

coro fn file_handle_coro(rt: baguio::Runtime, base_id: i64, done: baguio::Channel)
    yield baguio::Wait resume baguio::Event
{
    var h_open = baguio::JoinHandle { .. };
    {
        var base: u8[>..] = [];
        push_bytes(base, "/tmp/baguio_fs_test_");
        push_i64(base, base_id);
        let fpath = make_path(base[..], "handle_file.bin", -1);
        h_open = baguio::fs_create(rt, fpath[..]);
    }
    yield baguio::wait_join(h_open);
    let f, open_st = baguio::fs_join_file(h_open);
    assert(open_st == 0);
    assert(baguio::is_valid(f));

    // Write two chunks via handle
    let h_w1 = baguio::fs_file_write(rt, f, "012345");
    yield baguio::wait_join(h_w1);
    assert(baguio::fs_join_status(h_w1) == 6);

    let h_w2 = baguio::fs_file_write(rt, f, "ABCDE_tail");
    yield baguio::wait_join(h_w2);
    assert(baguio::fs_join_status(h_w2) == 10);

    // Sync data & sync all
    let h_sd = baguio::fs_file_sync_data(rt, f);
    yield baguio::wait_join(h_sd);
    assert(baguio::fs_join_status(h_sd) == 0);

    let h_sa = baguio::fs_file_sync_all(rt, f);
    yield baguio::wait_join(h_sa);
    assert(baguio::fs_join_status(h_sa) == 0);

    // Metadata via open file handle
    let h_fm = baguio::fs_file_metadata(rt, f);
    yield baguio::wait_join(h_fm);
    let fmeta, fm_st = baguio::fs_join_metadata(h_fm);
    assert(fm_st == 0);
    assert(fmeta.exists);
    assert(fmeta.is_file);
    assert(!fmeta.is_dir);
    assert(fmeta.size == 16);

    // Async close
    let h_cl = baguio::fs_file_close(rt, f);
    yield baguio::wait_join(h_cl);
    assert(baguio::fs_join_status(h_cl) == 0);

    // Re-open RW, seek to offset 6, read 5 bytes ("ABCDE"), then seek to END
    var h_rw = baguio::JoinHandle { .. };
    {
        var base: u8[>..] = [];
        push_bytes(base, "/tmp/baguio_fs_test_");
        push_i64(base, base_id);
        let fpath = make_path(base[..], "handle_file.bin", -1);
        h_rw = baguio::fs_open_rw(rt, fpath[..]);
    }
    yield baguio::wait_join(h_rw);
    let f2, rw_st = baguio::fs_join_file(h_rw);
    assert(rw_st == 0);
    assert(baguio::is_valid(f2));

    let h_sk = baguio::fs_file_seek(rt, f2, 6, baguio::SEEK_START);
    yield baguio::wait_join(h_sk);
    assert(baguio::fs_join_status(h_sk) == 6);

    let h_rd = baguio::fs_file_read(rt, f2, 5);
    // Race fs_file_read against a generous timeout via Select!
    var sel = baguio::select_new(rt);
    let b_rd = baguio::on_join(sel, h_rd);
    let b_to = baguio::on_timeout_ms(sel, 5000);
    let ev = yield baguio::wait_select(sel);
    match ev {
        Selected s => {
            assert(s.branch == b_rd);
            assert(s.branch != b_to);
            assert(s.reason == baguio::WAKE_READY);
        },
        _ => { assert(false); },
    }
    {
        var chunk: u8[>..] = [];
        let n = baguio::fs_join_bytes(h_rd, chunk);
        assert(n == 5);
        assert(bytes_eq(chunk[..], "ABCDE"));
    }

    let h_end = baguio::fs_file_seek(rt, f2, 0, baguio::SEEK_END);
    yield baguio::wait_join(h_end);
    assert(baguio::fs_join_status(h_end) == 16);

    let h_cl2 = baguio::fs_file_close(rt, f2);
    yield baguio::wait_join(h_cl2);
    assert(baguio::fs_join_status(h_cl2) == 0);

    assert(baguio::try_send_raw(done, 1) == baguio::CH_OK);
}

fn step_fs_coro(f: file_handle_coro&, ev: baguio::Event) -> baguio::PollStep {
    return baguio::poll_coro(f, ev);
}

thread_fn fs_coro_worker(crt: baguio::CoroRuntime, wid: i64) {
    baguio::coro_worker_loop<file_handle_coro>(crt, wid, step_fs_coro);
}

fn main() {
    let rt = baguio::runtime_new(2);
    let tids = baguio::start_workers(rt, rt_fs_worker);

    let base_id = baguio::now_ns();
    var base: u8[>..] = [];
    push_bytes(base, "/tmp/baguio_fs_test_");
    push_i64(base, base_id);

    // 1. Create nested directory tree
    let nested = make_path(base[..], "nested/sub", -1);
    assert(baguio::fs_join_status(baguio::fs_create_dir_all(rt, nested[..])) == 0);

    // Verify metadata on directory
    let dmeta, dm_st = baguio::fs_join_metadata(baguio::fs_metadata(rt, nested[..]));
    assert(dm_st == 0);
    assert(dmeta.exists);
    assert(dmeta.is_dir);
    assert(!dmeta.is_file);
    assert(dmeta.modified_ns > 0);

    // 2. Concurrent async writes + reads from 24 Runtime tasks
    let n_files: i64 = 24;
    let done_ch = baguio::channel_new(rt, n_files);
    var handles: baguio::JoinHandle[>..] = [];
    var i: i64 = 0;
    while i < n_files {
        let h = baguio::spawn<RtFsTaskState>(rt, RtFsTaskState {
            step: 0,
            idx: i,
            base_id: base_id,
            join_h: baguio::JoinHandle { .. },
            done_ch: done_ch,
        });
        handles.push(h);
        i++;
    }

    var done_count: i64 = 0;
    while done_count < n_files {
        let _, ok = baguio::recv_blocking_raw(done_ch);
        assert(ok);
        done_count++;
    }
    let vals, all_ok = baguio::join_all_raw(handles[..]);
    assert(all_ok);
    assert(vals.len == n_files);

    // Verify blocking pool handled the disk I/O off the worker threads
    let m = baguio::metrics(rt);
    assert(m.blocking_threads_alive >= 1);

    // 3. Copy, rename, metadata, read_dir, remove_file, error path
    let src_p  = make_path(base[..], "file_0", -1);
    let copy_p = make_path(base[..], "copied.txt", -1);
    let ren_p  = make_path(base[..], "renamed.txt", -1);

    let copied = baguio::fs_join_status(baguio::fs_copy(rt, src_p[..], copy_p[..]));
    assert(copied == 17); // "hello_baguio_fs_0"
    assert(baguio::fs_join_status(baguio::fs_rename(rt, copy_p[..], ren_p[..])) == 0);

    let rmeta, rm_st = baguio::fs_join_metadata(baguio::fs_metadata(rt, ren_p[..]));
    assert(rm_st == 0 && rmeta.exists && rmeta.is_file && rmeta.size == 17);

    // Non-existent path must return < 0 cleanly
    let miss_meta, miss_st = baguio::fs_join_metadata(baguio::fs_metadata(rt, copy_p[..]));
    assert(miss_st < 0);
    assert(!miss_meta.exists);

    // Directory listing (`read_dir` + `fs_dir_next`)
    var dir_buf: u8[>..] = [];
    let dir_cnt = baguio::fs_join_dir(baguio::fs_read_dir(rt, base[..]), dir_buf);
    // 24 file_* + 1 renamed.txt + 1 nested dir = 26 entries
    assert(dir_cnt == 26);
    var cursor: i64 = 0;
    var parsed_files: i64 = 0;
    var parsed_dirs: i64 = 0;
    var saw_renamed = false;
    var saw_nested = false;
    loop {
        var name: u8[>..] = [];
        var kind: i64 = 0;
        if !baguio::fs_dir_next(dir_buf[..], cursor, name, kind) { break; }
        if kind == baguio::FS_DIR_ENTRY_FILE {
            parsed_files++;
            if bytes_eq(name[..], "renamed.txt") { saw_renamed = true; }
        } else if kind == baguio::FS_DIR_ENTRY_DIR {
            parsed_dirs++;
            if bytes_eq(name[..], "nested") { saw_nested = true; }
        }
    }
    assert(parsed_files == 25);
    assert(parsed_dirs == 1);
    assert(saw_renamed);
    assert(saw_nested);

    assert(baguio::fs_join_status(baguio::fs_remove_file(rt, ren_p[..])) == 0);
    assert(baguio::fs_join_status(baguio::fs_remove_dir(rt, nested[..])) == 0);

    // 4. CoroRuntime handle-based File + Select `on_join`
    let crt = baguio::coro_runtime_new(2);
    let ctids = baguio::coro_start_workers(crt, fs_coro_worker);
    let coro_done = baguio::channel_new(2);
    baguio::coro_spawn(crt, file_handle_coro { rt: rt, base_id: base_id, done: coro_done });
    let cv, cok = baguio::recv_blocking_raw(coro_done);
    assert(cok && cv == 1);
    baguio::coro_wait_idle(crt);
    baguio::coro_close(crt, ctids);
    baguio::destroy(coro_done);

    // 5. Recursive cleanup & verification
    assert(baguio::fs_join_status(baguio::fs_remove_dir_all(rt, base[..])) == 0);
    let _, gone_st = baguio::fs_join_metadata(baguio::fs_metadata(rt, base[..]));
    assert(gone_st < 0);

    baguio::destroy(done_ch);
    baguio::close(rt, tids);

    print("PASS test_fs: concurrent_24_files=ok dir_entries=", dir_cnt, " handle_seek_sync_select=ok cleanup=ok\n");
}
