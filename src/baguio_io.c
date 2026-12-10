/* baguio_io.c — Edge-triggered lock-step I/O reactor (Linux epoll / macOS & BSD
 * kqueue) with Tokio-style driver-lease worker integration, generation-tagged
 * FD slab, race-free [epoch|readiness] edge tracking, and async TCP/UDP/Unix
 * networking primitives for Runtime tasks, CoroRuntime coroutines, and Select.
 */

#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif
#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "baguio_internal.h"

#ifndef _WIN32

#include <fcntl.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>

#if defined(__linux__)
#include <sys/epoll.h>
#include <sys/eventfd.h>
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#include <sys/event.h>
#include <sys/time.h>
#endif

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

/* ==========================================================================
 * Generation-Tagged FD Registration Slab
 * ========================================================================== */

#define BG_IO_CHUNK_BITS 10u
#define BG_IO_CHUNK_SIZE (1u << BG_IO_CHUNK_BITS) /* 1024 registrations/chunk */
#define BG_IO_CHUNK_MASK (BG_IO_CHUNK_SIZE - 1u)
#define BG_IO_MAX_CHUNKS 256u                     /* up to 262,144 open FDs */
#define BG_IO_FREE_NIL   0xFFFFFFFFu
#define BG_IO_MAX_EVENTS 128

static inline uint64_t io_pack_id(uint32_t gen, uint32_t idx) {
    return ((uint64_t)gen << 32) | (uint64_t)idx;
}
static inline uint32_t io_id_gen(uint64_t id) { return (uint32_t)(id >> 32); }
static inline uint32_t io_id_idx(uint64_t id) { return (uint32_t)(id & 0xFFFFFFFFu); }

static inline uint32_t io_state_bits(uint64_t st)  { return (uint32_t)(st & 0xFFFFFFFFu); }
static inline uint32_t io_state_epoch(uint64_t st) { return (uint32_t)(st >> 32); }

typedef struct bg_io_reg {
    _Atomic uint32_t gen;
    _Atomic uint64_t state;      /* upper 32: readiness epoch, lower 32: BAGUIO_IO_* bits */
    bg_mutex_t       mu;
    bool             inited;
    bool             open;
    int              fd;
    uint32_t         interest;
    bg_waker_list_t  read_wakers;
    bg_waker_list_t  write_wakers;
    uint32_t         free_next;
} bg_io_reg_t;

struct bg_io_driver {
    uint64_t               wake_rt_handle; /* owning Runtime handle (0 for CoroRuntime) */
    int                    poll_fd;        /* epoll fd (Linux) or kqueue fd (BSD/macOS) */
#if defined(__linux__)
    int                    wake_fd;        /* eventfd */
#else
    int                    wake_pipe[2];   /* self-pipe [0]=read, [1]=write */
#endif
    _Atomic bool           wake_pending;
    _Atomic bool           lease_held;

    bg_mutex_t             slab_mu;
    _Atomic(bg_io_reg_t *) chunks[BG_IO_MAX_CHUNKS];
    uint32_t               num_chunks;
    uint32_t               next_slot;
    uint32_t               free_head;
    _Atomic int64_t        active_count;
};

static inline bg_io_reg_t *io_slot_ptr(struct bg_io_driver *drv, uint32_t idx) {
    uint32_t chunk = idx >> BG_IO_CHUNK_BITS;
    uint32_t slot  = idx & BG_IO_CHUNK_MASK;
    if (chunk >= BG_IO_MAX_CHUNKS) return NULL;
    bg_io_reg_t *arr = atomic_load_explicit(&drv->chunks[chunk], memory_order_acquire);
    if (!arr) return NULL;
    return &arr[slot];
}

static inline bg_io_reg_t *io_get_reg(struct bg_io_driver *drv, uint64_t io_id) {
    if (!drv || io_id == 0) return NULL;
    uint32_t gen = io_id_gen(io_id);
    if (gen == 0u) return NULL;
    bg_io_reg_t *reg = io_slot_ptr(drv, io_id_idx(io_id));
    if (!reg) return NULL;
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != gen) return NULL;
    return reg;
}

static int io_set_nonblock_cloexec(int fd) {
    if (fd < 0) return -1;
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        (void)fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
    int fdflags = fcntl(fd, F_GETFD, 0);
    if (fdflags >= 0) {
        (void)fcntl(fd, F_SETFD, fdflags | FD_CLOEXEC);
    }
#ifdef SO_NOSIGPIPE
    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
    return 0;
}

/* ==========================================================================
 * Driver Lifecycle & Lock-Step Lease Control
 * ========================================================================== */

struct bg_io_driver *bg_io_driver_create(uint64_t wake_rt_handle) {
    struct bg_io_driver *drv = (struct bg_io_driver *)calloc(1, sizeof(struct bg_io_driver));
    if (!drv) abort();

    drv->wake_rt_handle = wake_rt_handle;
    drv->poll_fd        = -1;
    atomic_init(&drv->wake_pending, false);
    atomic_init(&drv->lease_held, false);
    bg_mutex_init(&drv->slab_mu);
    for (uint32_t i = 0; i < BG_IO_MAX_CHUNKS; i++) {
        atomic_init(&drv->chunks[i], NULL);
    }
    drv->num_chunks = 0;
    drv->next_slot  = 0;
    drv->free_head  = BG_IO_FREE_NIL;
    atomic_init(&drv->active_count, 0);

#if defined(__linux__)
    drv->poll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (drv->poll_fd < 0) abort();
    drv->wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (drv->wake_fd < 0) abort();

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events   = EPOLLIN; /* level-triggered wake fd */
    ev.data.u64 = 0;       /* 0 is reserved for wake_fd (valid io_id has gen >= 1) */
    if (epoll_ctl(drv->poll_fd, EPOLL_CTL_ADD, drv->wake_fd, &ev) < 0) abort();
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
    drv->poll_fd = kqueue();
    if (drv->poll_fd < 0) abort();
    (void)fcntl(drv->poll_fd, F_SETFD, FD_CLOEXEC);
    if (pipe(drv->wake_pipe) < 0) abort();
    io_set_nonblock_cloexec(drv->wake_pipe[0]);
    io_set_nonblock_cloexec(drv->wake_pipe[1]);

    struct kevent kev;
    EV_SET(&kev, (uintptr_t)drv->wake_pipe[0], EVFILT_READ, EV_ADD | EV_ENABLE, 0, 0, NULL);
    if (kevent(drv->poll_fd, &kev, 1, NULL, 0, NULL) < 0) abort();
#endif

    return drv;
}

void bg_io_driver_destroy(struct bg_io_driver *drv) {
    if (!drv) return;

    bg_mutex_lock(&drv->slab_mu);
    for (uint32_t c = 0; c < drv->num_chunks; c++) {
        bg_io_reg_t *arr = atomic_load_explicit(&drv->chunks[c], memory_order_relaxed);
        if (!arr) continue;
        for (uint32_t i = 0; i < BG_IO_CHUNK_SIZE; i++) {
            if (!arr[i].inited) continue;
            bg_mutex_lock(&arr[i].mu);
            if (arr[i].open && arr[i].fd >= 0) {
                close(arr[i].fd);
                arr[i].fd   = -1;
                arr[i].open = false;
            }
            bg_waker_list_clear(&arr[i].read_wakers);
            bg_waker_list_clear(&arr[i].write_wakers);
            bg_mutex_unlock(&arr[i].mu);
            bg_mutex_destroy(&arr[i].mu);
        }
        free(arr);
    }
    bg_mutex_unlock(&drv->slab_mu);
    bg_mutex_destroy(&drv->slab_mu);

#if defined(__linux__)
    if (drv->wake_fd >= 0) close(drv->wake_fd);
#else
    if (drv->wake_pipe[0] >= 0) close(drv->wake_pipe[0]);
    if (drv->wake_pipe[1] >= 0) close(drv->wake_pipe[1]);
#endif
    if (drv->poll_fd >= 0) close(drv->poll_fd);
    free(drv);
}

bool bg_io_driver_try_acquire_lease(struct bg_io_driver *drv) {
    if (!drv) return false;
    bool expected = false;
    return atomic_compare_exchange_strong_explicit(
        &drv->lease_held, &expected, true,
        memory_order_acq_rel, memory_order_relaxed);
}

void bg_io_driver_release_lease(struct bg_io_driver *drv) {
    if (!drv) return;
    atomic_store_explicit(&drv->lease_held, false, memory_order_release);
}

void bg_io_driver_wake(struct bg_io_driver *drv) {
    if (!drv) return;
    if (atomic_exchange_explicit(&drv->wake_pending, true, memory_order_seq_cst)) {
        return; /* coalesced */
    }
#if defined(__linux__)
    uint64_t one = 1;
    ssize_t r;
    do {
        r = write(drv->wake_fd, &one, sizeof(one));
    } while (r < 0 && errno == EINTR);
#else
    uint8_t b = 1;
    ssize_t r;
    do {
        r = write(drv->wake_pipe[1], &b, 1);
    } while (r < 0 && errno == EINTR);
#endif
}

static void io_drain_wake_fd(struct bg_io_driver *drv) {
    /* Drain kernel wake token BEFORE clearing wake_pending so a concurrent
     * bg_io_driver_wake() can never have its token silently eaten while
     * leaving wake_pending == true. */
#if defined(__linux__)
    uint64_t val = 0;
    for (;;) {
        ssize_t r = read(drv->wake_fd, &val, sizeof(val));
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (r == 0) break;
    }
#else
    uint8_t buf[64];
    for (;;) {
        ssize_t r = read(drv->wake_pipe[0], buf, sizeof(buf));
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (r == 0) break;
    }
#endif
    atomic_store_explicit(&drv->wake_pending, false, memory_order_seq_cst);
}

int64_t bg_io_driver_active_count(struct bg_io_driver *drv) {
    if (!drv) return 0;
    return atomic_load_explicit(&drv->active_count, memory_order_acquire);
}

int64_t baguio_io_active_count(uint64_t drv_handle) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    return bg_io_driver_active_count(drv);
}

/* ==========================================================================
 * Edge-Triggered Readiness Helpers
 * ========================================================================== */

static inline void io_clear_ready_if_same_epoch(bg_io_reg_t *reg, uint64_t before, uint32_t clear_bit) {
    uint32_t before_epoch = io_state_epoch(before);
    uint64_t cur = atomic_load_explicit(&reg->state, memory_order_acquire);
    for (;;) {
        if (io_state_epoch(cur) != before_epoch) {
            /* A kernel event arrived concurrently while our syscall executed; keep bit set. */
            return;
        }
        uint64_t next = cur & ~(uint64_t)clear_bit;
        if (next == cur) return;
        if (atomic_compare_exchange_weak_explicit(&reg->state, &cur, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            return;
        }
    }
}

static void io_dispatch_readiness(struct bg_io_driver *drv, uint64_t io_id,
                                  uint32_t add_bits, int64_t from_worker) {
    uint32_t expected_gen = io_id_gen(io_id);
    if (expected_gen == 0u) return;
    bg_io_reg_t *reg = io_slot_ptr(drv, io_id_idx(io_id));
    if (!reg) return;

    bg_waker_list_t wake_r, wake_w;
    bg_waker_list_init(&wake_r);
    bg_waker_list_init(&wake_w);

    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open) {
        bg_mutex_unlock(&reg->mu);
        return;
    }

    /* Atomically bump epoch and OR in new readiness bits. */
    uint64_t cur = atomic_load_explicit(&reg->state, memory_order_relaxed);
    for (;;) {
        uint64_t next = (((uint64_t)(io_state_epoch(cur) + 1u)) << 32) |
                        (uint64_t)(io_state_bits(cur) | add_bits);
        if (atomic_compare_exchange_weak_explicit(&reg->state, &cur, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            break;
        }
    }

    bool wake_read  = (add_bits & (BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED | BAGUIO_IO_ERROR)) != 0;
    bool wake_write = (add_bits & (BAGUIO_IO_WRITABLE | BAGUIO_IO_WRITE_CLOSED | BAGUIO_IO_ERROR)) != 0;
    if (wake_read) {
        wake_r = reg->read_wakers;
        bg_waker_list_init(&reg->read_wakers);
    }
    if (wake_write) {
        wake_w = reg->write_wakers;
        bg_waker_list_init(&reg->write_wakers);
    }
    bg_mutex_unlock(&reg->mu);

    int64_t r_reason = (add_bits & BAGUIO_IO_READ_CLOSED) ? BAGUIO_WAKE_CLOSED : BAGUIO_WAKE_READY;
    int64_t w_reason = (add_bits & BAGUIO_IO_WRITE_CLOSED) ? BAGUIO_WAKE_CLOSED : BAGUIO_WAKE_READY;
    bg_wake_list(drv->wake_rt_handle, from_worker, &wake_r, r_reason);
    bg_wake_list(drv->wake_rt_handle, from_worker, &wake_w, w_reason);
}

int64_t bg_io_driver_turn(struct bg_io_driver *drv, int64_t timeout_ms, int64_t from_worker) {
    if (!drv || drv->poll_fd < 0) return 0;

    int64_t dispatched = 0;

#if defined(__linux__)
    struct epoll_event events[BG_IO_MAX_EVENTS];
    int t_ms = (timeout_ms < 0) ? -1 : ((timeout_ms > 2147483647LL) ? 2147483647 : (int)timeout_ms);
    int n = epoll_wait(drv->poll_fd, events, BG_IO_MAX_EVENTS, t_ms);
    if (n <= 0) return 0;

    for (int i = 0; i < n; i++) {
        uint64_t io_id = events[i].data.u64;
        if (io_id == 0) {
            io_drain_wake_fd(drv);
            continue;
        }
        uint32_t evs = events[i].events;
        uint32_t bits = 0;
        if (evs & EPOLLIN)  bits |= (uint32_t)BAGUIO_IO_READABLE;
        if (evs & EPOLLOUT) bits |= (uint32_t)BAGUIO_IO_WRITABLE;
#ifdef EPOLLRDHUP
        if (evs & EPOLLRDHUP) bits |= (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED);
#endif
        if (evs & EPOLLHUP) bits |= (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE |
                                               BAGUIO_IO_READ_CLOSED | BAGUIO_IO_WRITE_CLOSED);
        if (evs & EPOLLERR) bits |= (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE | BAGUIO_IO_ERROR);
        if (bits != 0) {
            io_dispatch_readiness(drv, io_id, bits, from_worker);
            dispatched++;
        }
    }
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
    struct kevent events[BG_IO_MAX_EVENTS];
    struct timespec ts;
    struct timespec *tsp = NULL;
    if (timeout_ms >= 0) {
        ts.tv_sec  = (time_t)(timeout_ms / 1000LL);
        ts.tv_nsec = (long)((timeout_ms % 1000LL) * 1000000LL);
        tsp = &ts;
    }
    int n = kevent(drv->poll_fd, NULL, 0, events, BG_IO_MAX_EVENTS, tsp);
    if (n <= 0) return 0;

    for (int i = 0; i < n; i++) {
        uint64_t io_id = (uint64_t)(uintptr_t)events[i].udata;
        if (io_id == 0) {
            io_drain_wake_fd(drv);
            continue;
        }
        uint32_t bits = 0;
        if (events[i].filter == EVFILT_READ) {
            bits |= (uint32_t)BAGUIO_IO_READABLE;
            if (events[i].flags & EV_EOF) bits |= (uint32_t)BAGUIO_IO_READ_CLOSED;
        } else if (events[i].filter == EVFILT_WRITE) {
            bits |= (uint32_t)BAGUIO_IO_WRITABLE;
            if (events[i].flags & EV_EOF) bits |= (uint32_t)BAGUIO_IO_WRITE_CLOSED;
        }
        if (events[i].flags & EV_ERROR) {
            bits |= (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE | BAGUIO_IO_ERROR);
        }
        if (bits != 0) {
            io_dispatch_readiness(drv, io_id, bits, from_worker);
            dispatched++;
        }
    }
#endif

    return dispatched;
}

/* ==========================================================================
 * FD Registration & Close
 * ========================================================================== */

static uint64_t io_register_fd_ex(struct bg_io_driver *drv, int fd,
                                  uint32_t interest, uint32_t init_readiness) {
    if (!drv || fd < 0) return 0;
    if (interest == 0u) interest = BG_IO_INTEREST_BOTH;

    bg_mutex_lock(&drv->slab_mu);
    uint32_t idx;
    bg_io_reg_t *reg = NULL;

    if (drv->free_head != BG_IO_FREE_NIL) {
        idx = drv->free_head;
        reg = io_slot_ptr(drv, idx);
        if (!reg) abort();
        drv->free_head = reg->free_next;
        reg->free_next = BG_IO_FREE_NIL;
    } else {
        idx = drv->next_slot;
        uint32_t chunk = idx >> BG_IO_CHUNK_BITS;
        uint32_t slot  = idx & BG_IO_CHUNK_MASK;
        if (chunk >= BG_IO_MAX_CHUNKS) {
            bg_mutex_unlock(&drv->slab_mu);
            return 0;
        }
        bg_io_reg_t *arr = atomic_load_explicit(&drv->chunks[chunk], memory_order_relaxed);
        if (!arr) {
            arr = (bg_io_reg_t *)calloc(BG_IO_CHUNK_SIZE, sizeof(bg_io_reg_t));
            if (!arr) abort();
            atomic_store_explicit(&drv->chunks[chunk], arr, memory_order_release);
            if (chunk + 1u > drv->num_chunks) drv->num_chunks = chunk + 1u;
        }
        drv->next_slot = idx + 1u;
        reg = &arr[slot];
        bg_mutex_init(&reg->mu);
        bg_waker_list_init(&reg->read_wakers);
        bg_waker_list_init(&reg->write_wakers);
        atomic_init(&reg->gen, 0u);
        atomic_init(&reg->state, 0ULL);
        reg->inited    = true;
        reg->free_next = BG_IO_FREE_NIL;
    }

    uint32_t next_gen = atomic_load_explicit(&reg->gen, memory_order_relaxed) + 1u;
    if (next_gen == 0u) next_gen = 1u;

    bg_mutex_lock(&reg->mu);
    reg->fd       = fd;
    reg->interest = interest;
    reg->open     = true;
    atomic_store_explicit(&reg->state, (uint64_t)init_readiness, memory_order_release);
    atomic_store_explicit(&reg->gen, next_gen, memory_order_release);
    bg_mutex_unlock(&reg->mu);

    uint64_t io_id = io_pack_id(next_gen, idx);

    bool ok = true;
#if defined(__linux__)
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLET;
    if (interest & BG_IO_INTEREST_READ) {
        ev.events |= EPOLLIN
#ifdef EPOLLRDHUP
                  | EPOLLRDHUP
#endif
                  ;
    }
    if (interest & BG_IO_INTEREST_WRITE) {
        ev.events |= EPOLLOUT;
    }
    ev.data.u64 = io_id;
    if (epoll_ctl(drv->poll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        ok = false;
    }
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
    struct kevent kevs[2];
    int n_kev = 0;
    if (interest & BG_IO_INTEREST_READ) {
        EV_SET(&kevs[n_kev++], (uintptr_t)fd, EVFILT_READ,  EV_ADD | EV_ENABLE | EV_CLEAR, 0, 0, (void *)(uintptr_t)io_id);
    }
    if (interest & BG_IO_INTEREST_WRITE) {
        EV_SET(&kevs[n_kev++], (uintptr_t)fd, EVFILT_WRITE, EV_ADD | EV_ENABLE | EV_CLEAR, 0, 0, (void *)(uintptr_t)io_id);
    }
    if (n_kev > 0 && kevent(drv->poll_fd, kevs, n_kev, NULL, 0, NULL) < 0) {
        ok = false;
    }
#endif

    if (!ok) {
        bg_mutex_lock(&reg->mu);
        reg->open = false;
        reg->fd   = -1;
        uint32_t dead_gen = next_gen + 1u;
        if (dead_gen == 0u) dead_gen = 1u;
        atomic_store_explicit(&reg->gen, dead_gen, memory_order_release);
        bg_mutex_unlock(&reg->mu);
        reg->free_next = drv->free_head;
        drv->free_head = idx;
        bg_mutex_unlock(&drv->slab_mu);
        return 0;
    }

    atomic_fetch_add_explicit(&drv->active_count, 1, memory_order_release);
    bg_mutex_unlock(&drv->slab_mu);
    return io_id;
}

static uint64_t io_register_fd(struct bg_io_driver *drv, int fd, uint32_t init_readiness) {
    return io_register_fd_ex(drv, fd, BG_IO_INTEREST_BOTH, init_readiness);
}

uint64_t bg_io_register_raw_fd(struct bg_io_driver *drv, int fd,
                               uint32_t interest, uint32_t init_readiness) {
    if (!drv || fd < 0) return 0;
    io_set_nonblock_cloexec(fd);
    return io_register_fd_ex(drv, fd, interest, init_readiness);
}

void baguio_io_close(uint64_t drv_handle, uint64_t io_id) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv || io_id == 0) return;

    uint32_t expected_gen = io_id_gen(io_id);
    uint32_t idx          = io_id_idx(io_id);
    bg_io_reg_t *reg = io_slot_ptr(drv, idx);
    if (!reg) return;

    bg_waker_list_t wake_r, wake_w;
    bg_waker_list_init(&wake_r);
    bg_waker_list_init(&wake_w);
    int fd_to_close = -1;
    uint32_t close_interest = BG_IO_INTEREST_BOTH;

    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open) {
        bg_mutex_unlock(&reg->mu);
        return;
    }
    reg->open      = false;
    fd_to_close    = reg->fd;
    close_interest = reg->interest;
    reg->fd        = -1;
    uint32_t dead_gen = expected_gen + 1u;
    if (dead_gen == 0u) dead_gen = 1u;
    atomic_store_explicit(&reg->gen, dead_gen, memory_order_release);
    atomic_fetch_or_explicit(&reg->state,
                             (uint64_t)(BAGUIO_IO_READ_CLOSED | BAGUIO_IO_WRITE_CLOSED),
                             memory_order_acq_rel);
    wake_r = reg->read_wakers;
    wake_w = reg->write_wakers;
    bg_waker_list_init(&reg->read_wakers);
    bg_waker_list_init(&reg->write_wakers);
    bg_mutex_unlock(&reg->mu);

    if (fd_to_close >= 0) {
#if defined(__linux__)
        (void)close_interest;
        (void)epoll_ctl(drv->poll_fd, EPOLL_CTL_DEL, fd_to_close, NULL);
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
        struct kevent kevs[2];
        int n_kev = 0;
        if (close_interest & BG_IO_INTEREST_READ) {
            EV_SET(&kevs[n_kev++], (uintptr_t)fd_to_close, EVFILT_READ,  EV_DELETE, 0, 0, NULL);
        }
        if (close_interest & BG_IO_INTEREST_WRITE) {
            EV_SET(&kevs[n_kev++], (uintptr_t)fd_to_close, EVFILT_WRITE, EV_DELETE, 0, 0, NULL);
        }
        if (n_kev > 0) (void)kevent(drv->poll_fd, kevs, n_kev, NULL, 0, NULL);
        (void)close_interest;
#else
        (void)close_interest;
#endif
        close(fd_to_close);
    }

    bg_mutex_lock(&drv->slab_mu);
    reg->free_next = drv->free_head;
    drv->free_head = idx;
    atomic_fetch_sub_explicit(&drv->active_count, 1, memory_order_release);
    bg_mutex_unlock(&drv->slab_mu);

    bg_wake_list(drv->wake_rt_handle, -1, &wake_r, BAGUIO_WAKE_CLOSED);
    bg_wake_list(drv->wake_rt_handle, -1, &wake_w, BAGUIO_WAKE_CLOSED);
}

int64_t baguio_io_readiness(uint64_t drv_handle, uint64_t io_id) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = io_get_reg(drv, io_id);
    if (!reg) return BAGUIO_IO_READ_CLOSED | BAGUIO_IO_WRITE_CLOSED;
    return (int64_t)io_state_bits(atomic_load_explicit(&reg->state, memory_order_acquire));
}

bool baguio_io_shutdown_write(uint64_t drv_handle, uint64_t io_id) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = io_get_reg(drv, io_id);
    if (!reg) return false;
    uint32_t expected_gen = io_id_gen(io_id);

    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open || reg->fd < 0) {
        bg_mutex_unlock(&reg->mu);
        return false;
    }
    int fd = reg->fd;
    bg_mutex_unlock(&reg->mu);

    return shutdown(fd, SHUT_WR) == 0;
}

/* ==========================================================================
 * Waker Registration (Task, CoroRuntime, and Multi-Branch Select)
 * ========================================================================== */

#define IO_READ_MASK  ((uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED | BAGUIO_IO_ERROR))
#define IO_WRITE_MASK ((uint32_t)(BAGUIO_IO_WRITABLE | BAGUIO_IO_WRITE_CLOSED | BAGUIO_IO_ERROR))

static bool io_register_task_waker(uint64_t drv_handle, uint64_t io_id, uint64_t task_id, bool is_write) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = io_get_reg(drv, io_id);
    if (!reg) return false;
    uint32_t expected_gen = io_id_gen(io_id);
    uint32_t mask = is_write ? IO_WRITE_MASK : IO_READ_MASK;

    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open) {
        bg_mutex_unlock(&reg->mu);
        return false;
    }
    uint32_t bits = io_state_bits(atomic_load_explicit(&reg->state, memory_order_acquire));
    if ((bits & mask) != 0) {
        bg_mutex_unlock(&reg->mu);
        return false;
    }
    bg_waker_list_push_task(is_write ? &reg->write_wakers : &reg->read_wakers, task_id, 0);
    bg_task_set_wait(drv->wake_rt_handle, task_id,
                     is_write ? BAGUIO_WAIT_IO_WRITABLE : BAGUIO_WAIT_IO_READABLE, io_id);
    bg_mutex_unlock(&reg->mu);
    return true;
}

bool baguio_io_register_readable_waker(uint64_t drv_handle, uint64_t io_id, uint64_t task_id) {
    return io_register_task_waker(drv_handle, io_id, task_id, false);
}

bool baguio_io_register_writable_waker(uint64_t drv_handle, uint64_t io_id, uint64_t task_id) {
    return io_register_task_waker(drv_handle, io_id, task_id, true);
}

static int64_t io_register_coro_waker(uint64_t drv_handle, uint64_t io_id,
                                      uint64_t c_handle, int64_t worker_id, int64_t slot_id,
                                      bool is_write) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = io_get_reg(drv, io_id);
    if (!reg) return BAGUIO_CORO_WAIT_CLOSED;
    uint32_t expected_gen = io_id_gen(io_id);
    uint32_t mask = is_write ? IO_WRITE_MASK : IO_READ_MASK;
    uint32_t closed_bit = is_write ? (uint32_t)BAGUIO_IO_WRITE_CLOSED : (uint32_t)BAGUIO_IO_READ_CLOSED;

    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open) {
        bg_mutex_unlock(&reg->mu);
        return BAGUIO_CORO_WAIT_CLOSED;
    }
    uint32_t bits = io_state_bits(atomic_load_explicit(&reg->state, memory_order_acquire));
    if ((bits & mask) != 0) {
        bg_mutex_unlock(&reg->mu);
        return (bits & closed_bit) ? BAGUIO_CORO_WAIT_CLOSED : BAGUIO_CORO_WAIT_READY;
    }
    bg_waker_list_push_coro(is_write ? &reg->write_wakers : &reg->read_wakers,
                            c_handle, worker_id, slot_id, 0);
    bg_mutex_unlock(&reg->mu);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t baguio_io_register_readable_coro_waker(uint64_t drv_handle, uint64_t io_id,
                                               uint64_t c_handle, int64_t worker_id, int64_t slot_id) {
    return io_register_coro_waker(drv_handle, io_id, c_handle, worker_id, slot_id, false);
}

int64_t baguio_io_register_writable_coro_waker(uint64_t drv_handle, uint64_t io_id,
                                               uint64_t c_handle, int64_t worker_id, int64_t slot_id) {
    return io_register_coro_waker(drv_handle, io_id, c_handle, worker_id, slot_id, true);
}

static int64_t io_register_select_impl(uint64_t drv_handle, uint64_t io_id,
                                       struct bg_select_set *sel, int64_t branch, bool is_write) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = io_get_reg(drv, io_id);
    if (!reg) return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    uint32_t expected_gen = io_id_gen(io_id);
    uint32_t mask = is_write ? IO_WRITE_MASK : IO_READ_MASK;
    uint32_t closed_bit = is_write ? (uint32_t)BAGUIO_IO_WRITE_CLOSED : (uint32_t)BAGUIO_IO_READ_CLOSED;

    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open) {
        bg_mutex_unlock(&reg->mu);
        return bg_select_try_claim(sel, branch, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    uint32_t bits = io_state_bits(atomic_load_explicit(&reg->state, memory_order_acquire));
    if ((bits & mask) != 0) {
        int64_t r = (bits & closed_bit) ? BAGUIO_WAKE_CLOSED : BAGUIO_WAKE_READY;
        bg_mutex_unlock(&reg->mu);
        return bg_select_try_claim(sel, branch, r) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(is_write ? &reg->write_wakers : &reg->read_wakers, sel, branch, 0);
    bg_mutex_unlock(&reg->mu);
    return 0;
}

int64_t bg_io_register_readable_select(uint64_t drv_handle, uint64_t io_id,
                                       struct bg_select_set *sel, int64_t branch) {
    return io_register_select_impl(drv_handle, io_id, sel, branch, false);
}

int64_t bg_io_register_writable_select(uint64_t drv_handle, uint64_t io_id,
                                       struct bg_select_set *sel, int64_t branch) {
    return io_register_select_impl(drv_handle, io_id, sel, branch, true);
}

/* ==========================================================================
 * Non-Blocking Stream Read / Write (works for TCP, Unix, and future Pipes)
 * ========================================================================== */

static int io_load_fd(struct bg_io_driver *drv, uint64_t io_id, bg_io_reg_t **reg_out) {
    bg_io_reg_t *reg = io_get_reg(drv, io_id);
    if (!reg) return -1;
    uint32_t expected_gen = io_id_gen(io_id);
    bg_mutex_lock(&reg->mu);
    if (atomic_load_explicit(&reg->gen, memory_order_acquire) != expected_gen || !reg->open || reg->fd < 0) {
        bg_mutex_unlock(&reg->mu);
        return -1;
    }
    int fd = reg->fd;
    bg_mutex_unlock(&reg->mu);
    if (reg_out) *reg_out = reg;
    return fd;
}

int64_t baguio_io_try_read(uint64_t drv_handle, uint64_t io_id, gs_rref out, int64_t max_bytes) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0) return BAGUIO_IO_ERR;
    if (max_bytes <= 0) return 0;

    size_t want = (size_t)max_bytes;
    uint8_t stack_buf[16384];
    uint8_t *buf = stack_buf;
    if (want > sizeof(stack_buf)) {
        if (want > 65536u) want = 65536u;
        buf = (uint8_t *)malloc(want);
        if (!buf) abort();
    }

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    ssize_t n;
    for (;;) {
        n = recv(fd, buf, want, 0);
        if (n < 0 && errno == ENOTSOCK) {
            n = read(fd, buf, want);
        }
        if (n < 0 && errno == EINTR) continue;
        break;
    }

    int64_t res;
    if (n > 0) {
        gs_bld_append(out, buf, (int64_t)n);
        res = (int64_t)n;
    } else if (n == 0) {
        atomic_fetch_or_explicit(&reg->state, (uint64_t)BAGUIO_IO_READ_CLOSED, memory_order_acq_rel);
        res = 0;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_READABLE);
        res = BAGUIO_IO_WOULD_BLOCK;
    } else {
        res = BAGUIO_IO_ERR;
    }

    if (buf != stack_buf) free(buf);
    return res;
}

int64_t bg_io_raw_read(uint64_t drv_handle, uint64_t io_id, uint8_t *dst, size_t want);
static inline int64_t io_raw_read(uint64_t drv_handle, uint64_t io_id, uint8_t *dst, size_t want) {
    return bg_io_raw_read(drv_handle, io_id, dst, want);
}
int64_t bg_io_raw_read(uint64_t drv_handle, uint64_t io_id, uint8_t *dst, size_t want) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0) return BAGUIO_IO_ERR;
    if (want == 0) return 0;

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    ssize_t n;
    for (;;) {
        n = recv(fd, dst, want, 0);
        if (n < 0 && errno == ENOTSOCK) {
            n = read(fd, dst, want);
        }
        if (n < 0 && errno == EINTR) continue;
        break;
    }
    if (n > 0) return (int64_t)n;
    if (n == 0) {
        atomic_fetch_or_explicit(&reg->state, (uint64_t)BAGUIO_IO_READ_CLOSED, memory_order_acq_rel);
        return 0;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
        io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_READABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}

static int64_t io_raw_write(uint64_t drv_handle, uint64_t io_id, const uint8_t *src, size_t len) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0) return BAGUIO_IO_ERR;
    if (len == 0 || !src) return 0;

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    ssize_t n;
    for (;;) {
        n = send(fd, src, len, MSG_NOSIGNAL);
        if (n < 0 && errno == ENOTSOCK) {
            n = write(fd, src, len);
        }
        if (n < 0 && errno == EINTR) continue;
        break;
    }
    if (n >= 0) return (int64_t)n;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
        io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_WRITABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}

int64_t baguio_io_try_write(uint64_t drv_handle, uint64_t io_id, baguio_bytes_t data) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0) return BAGUIO_IO_ERR;
    if (data.len <= 0 || !data.data) return 0;

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    ssize_t n;
    for (;;) {
        n = send(fd, data.data, (size_t)data.len, MSG_NOSIGNAL);
        if (n < 0 && errno == ENOTSOCK) {
            n = write(fd, data.data, (size_t)data.len);
        }
        if (n < 0 && errno == EINTR) continue;
        break;
    }

    if (n >= 0) return (int64_t)n;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
        io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_WRITABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}

/* ==========================================================================
 * IPv4 Address Parsing Helper
 * ========================================================================== */

static bool io_parse_ipv4(baguio_bytes_t addr, struct in_addr *out) {
    if (!out) return false;
    if (!addr.data || addr.len <= 0) {
        out->s_addr = htonl(INADDR_ANY);
        return true;
    }
    char buf[64];
    size_t n = (size_t)addr.len;
    if (n >= sizeof(buf)) return false;
    memcpy(buf, addr.data, n);
    buf[n] = '\0';
    if (strcmp(buf, "localhost") == 0) {
        return inet_pton(AF_INET, "127.0.0.1", out) == 1;
    }
    if (strcmp(buf, "0.0.0.0") == 0) {
        out->s_addr = htonl(INADDR_ANY);
        return true;
    }
    return inet_pton(AF_INET, buf, out) == 1;
}

/* ==========================================================================
 * TCP Listener & Stream
 * ========================================================================== */

uint64_t baguio_tcp_bind(uint64_t drv_handle, baguio_bytes_t addr, int64_t port, int64_t backlog) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv || port < 0 || port > 65535) return 0;

    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port   = htons((uint16_t)port);
    if (!io_parse_ipv4(addr, &sa.sin_addr)) return 0;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return 0;
    io_set_nonblock_cloexec(fd);

    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    if (bind(fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
        close(fd);
        return 0;
    }
    int bl = (backlog > 0) ? (int)backlog : 1024;
    if (listen(fd, bl) < 0) {
        close(fd);
        return 0;
    }

    uint64_t id = io_register_fd(drv, fd, 0u);
    if (id == 0) {
        close(fd);
        return 0;
    }
    return id;
}

int64_t baguio_tcp_local_port(uint64_t drv_handle, uint64_t io_id) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    int fd = io_load_fd(drv, io_id, NULL);
    if (fd < 0) return -1;
    struct sockaddr_in sa;
    socklen_t len = sizeof(sa);
    if (getsockname(fd, (struct sockaddr *)&sa, &len) < 0) return -1;
    return (int64_t)ntohs(sa.sin_port);
}

int64_t baguio_tcp_peer_port(uint64_t drv_handle, uint64_t io_id) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    int fd = io_load_fd(drv, io_id, NULL);
    if (fd < 0) return -1;
    struct sockaddr_in sa;
    socklen_t len = sizeof(sa);
    if (getpeername(fd, (struct sockaddr *)&sa, &len) < 0) return -1;
    return (int64_t)ntohs(sa.sin_port);
}

int64_t baguio_tcp_try_accept(uint64_t drv_handle, uint64_t listener_id, uint64_t *stream_id_out) {
    if (stream_id_out) *stream_id_out = 0;
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int lfd = io_load_fd(drv, listener_id, &reg);
    if (lfd < 0) return BAGUIO_IO_ERR;

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    int cfd;
    for (;;) {
#if defined(__linux__)
        cfd = accept4(lfd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
#else
        cfd = accept(lfd, NULL, NULL);
        if (cfd >= 0) io_set_nonblock_cloexec(cfd);
#endif
        if (cfd < 0 && errno == EINTR) continue;
        break;
    }

    if (cfd < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_READABLE);
            return BAGUIO_IO_WOULD_BLOCK;
        }
        return BAGUIO_IO_ERR;
    }

#ifdef SO_NOSIGPIPE
    int one = 1;
    (void)setsockopt(cfd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif

    uint64_t cid = io_register_fd(drv, cfd, (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE));
    if (cid == 0) {
        close(cfd);
        return BAGUIO_IO_ERR;
    }
    if (stream_id_out) *stream_id_out = cid;
    return 0;
}

uint64_t baguio_tcp_connect(uint64_t drv_handle, baguio_bytes_t addr, int64_t port, int64_t *status_out) {
    if (status_out) *status_out = -1;
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv || port <= 0 || port > 65535) return 0;

    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port   = htons((uint16_t)port);
    if (!io_parse_ipv4(addr, &sa.sin_addr)) return 0;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return 0;
    io_set_nonblock_cloexec(fd);

    int rc;
    do {
        rc = connect(fd, (struct sockaddr *)&sa, sizeof(sa));
    } while (rc < 0 && errno == EINTR);

    uint32_t init_bits = 0u;
    int64_t st = -1;
    if (rc == 0) {
        init_bits = (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE);
        st = 1; /* connected immediately */
    } else if (errno == EINPROGRESS) {
        init_bits = 0u;
        st = 0; /* handshake in progress: wait writable + tcp_finish_connect */
    } else {
        close(fd);
        return 0;
    }

    uint64_t id = io_register_fd(drv, fd, init_bits);
    if (id == 0) {
        close(fd);
        return 0;
    }
    if (status_out) *status_out = st;
    return id;
}

int64_t baguio_tcp_finish_connect(uint64_t drv_handle, uint64_t io_id) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0) return -1;

    int err = 0;
    socklen_t len = sizeof(err);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) {
        return -1;
    }
    if (err == EINPROGRESS) {
        return 0;
    }
    if (err != 0) {
        return -1;
    }
    atomic_fetch_or_explicit(&reg->state, (uint64_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE),
                             memory_order_acq_rel);
    return 1;
}

bool baguio_tcp_set_nodelay(uint64_t drv_handle, uint64_t io_id, bool enabled) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    int fd = io_load_fd(drv, io_id, NULL);
    if (fd < 0) return false;
    int val = enabled ? 1 : 0;
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &val, sizeof(val)) == 0;
}

/* ==========================================================================
 * UDP Socket
 * ========================================================================== */

uint64_t baguio_udp_bind(uint64_t drv_handle, baguio_bytes_t addr, int64_t port) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv || port < 0 || port > 65535) return 0;

    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port   = htons((uint16_t)port);
    if (!io_parse_ipv4(addr, &sa.sin_addr)) return 0;

    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return 0;
    io_set_nonblock_cloexec(fd);

    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#ifdef SO_REUSEPORT
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
#endif

    if (bind(fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
        close(fd);
        return 0;
    }

    uint64_t id = io_register_fd(drv, fd, (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE));
    if (id == 0) {
        close(fd);
        return 0;
    }
    return id;
}

int64_t baguio_udp_local_port(uint64_t drv_handle, uint64_t io_id) {
    return baguio_tcp_local_port(drv_handle, io_id);
}

int64_t baguio_udp_try_send_to(uint64_t drv_handle, uint64_t io_id, baguio_bytes_t data,
                               baguio_bytes_t addr, int64_t port) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0 || port <= 0 || port > 65535) return BAGUIO_IO_ERR;

    struct sockaddr_in sa;
    memset(&sa, 0, sizeof(sa));
    sa.sin_family = AF_INET;
    sa.sin_port   = htons((uint16_t)port);
    if (!io_parse_ipv4(addr, &sa.sin_addr)) return BAGUIO_IO_ERR;

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    ssize_t n;
    do {
        n = sendto(fd, data.data ? (const void *)data.data : (const void *)"",
                   (size_t)(data.len > 0 ? data.len : 0), MSG_NOSIGNAL,
                   (struct sockaddr *)&sa, sizeof(sa));
    } while (n < 0 && errno == EINTR);

    if (n >= 0) return (int64_t)n;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
        io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_WRITABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}

int64_t baguio_udp_try_recv_from(uint64_t drv_handle, uint64_t io_id, gs_rref out, int64_t max_bytes,
                                 gs_rref peer_addr_out, int64_t *peer_port_out) {
    if (peer_port_out) *peer_port_out = 0;
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_io_reg_t *reg = NULL;
    int fd = io_load_fd(drv, io_id, &reg);
    if (fd < 0) return BAGUIO_IO_ERR;
    if (max_bytes <= 0) return 0;

    size_t want = (size_t)max_bytes;
    if (want > 65535u) want = 65535u;
    uint8_t stack_buf[4096];
    uint8_t *buf = stack_buf;
    if (want > sizeof(stack_buf)) {
        buf = (uint8_t *)malloc(want);
        if (!buf) abort();
    }

    struct sockaddr_in peer;
    memset(&peer, 0, sizeof(peer));
    socklen_t plen = sizeof(peer);

    uint64_t before = atomic_load_explicit(&reg->state, memory_order_acquire);
    ssize_t n;
    do {
        n = recvfrom(fd, buf, want, 0, (struct sockaddr *)&peer, &plen);
    } while (n < 0 && errno == EINTR);

    int64_t res;
    if (n >= 0) {
        if (n > 0) gs_bld_append(out, buf, (int64_t)n);
        char ip_str[INET_ADDRSTRLEN];
        if (inet_ntop(AF_INET, &peer.sin_addr, ip_str, sizeof(ip_str))) {
            gs_bld_append(peer_addr_out, (const uint8_t *)ip_str, (int64_t)strlen(ip_str));
        }
        if (peer_port_out) *peer_port_out = (int64_t)ntohs(peer.sin_port);
        res = (int64_t)n;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        io_clear_ready_if_same_epoch(reg, before, (uint32_t)BAGUIO_IO_READABLE);
        res = BAGUIO_IO_WOULD_BLOCK;
    } else {
        res = BAGUIO_IO_ERR;
    }

    if (buf != stack_buf) free(buf);
    return res;
}

bool baguio_udp_join_multicast_v4(uint64_t drv_handle, uint64_t io_id,
                                  baguio_bytes_t multiaddr, baguio_bytes_t iface) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    int fd = io_load_fd(drv, io_id, NULL);
    if (fd < 0) return false;

    struct ip_mreq mreq;
    memset(&mreq, 0, sizeof(mreq));
    if (!io_parse_ipv4(multiaddr, &mreq.imr_multiaddr)) return false;
    if (!io_parse_ipv4(iface, &mreq.imr_interface)) return false;

    unsigned char loop = 1;
    (void)setsockopt(fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop, sizeof(loop));
    (void)setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &mreq.imr_interface, sizeof(mreq.imr_interface));
    return setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) == 0;
}

/* ==========================================================================
 * Unix Domain Sockets (Linux / macOS / BSD)
 * ========================================================================== */

static bool io_fill_sun(baguio_bytes_t path, struct sockaddr_un *sa) {
    if (!path.data || path.len <= 0) return false;
    if ((size_t)path.len >= sizeof(sa->sun_path)) return false;
    memset(sa, 0, sizeof(*sa));
    sa->sun_family = AF_UNIX;
    memcpy(sa->sun_path, path.data, (size_t)path.len);
    sa->sun_path[path.len] = '\0';
    return true;
}

uint64_t baguio_unix_bind(uint64_t drv_handle, baguio_bytes_t path, int64_t backlog) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv) return 0;

    struct sockaddr_un sa;
    if (!io_fill_sun(path, &sa)) return 0;

    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return 0;
    io_set_nonblock_cloexec(fd);

    (void)unlink(sa.sun_path);
    if (bind(fd, (struct sockaddr *)&sa, sizeof(sa)) < 0) {
        close(fd);
        return 0;
    }
    int bl = (backlog > 0) ? (int)backlog : 1024;
    if (listen(fd, bl) < 0) {
        close(fd);
        return 0;
    }

    uint64_t id = io_register_fd(drv, fd, 0u);
    if (id == 0) {
        close(fd);
        return 0;
    }
    return id;
}

int64_t baguio_unix_try_accept(uint64_t drv_handle, uint64_t listener_id, uint64_t *stream_id_out) {
    return baguio_tcp_try_accept(drv_handle, listener_id, stream_id_out);
}

uint64_t baguio_unix_connect(uint64_t drv_handle, baguio_bytes_t path, int64_t *status_out) {
    if (status_out) *status_out = -1;
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv) return 0;

    struct sockaddr_un sa;
    if (!io_fill_sun(path, &sa)) return 0;

    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd < 0) return 0;
    io_set_nonblock_cloexec(fd);

    int rc;
    do {
        rc = connect(fd, (struct sockaddr *)&sa, sizeof(sa));
    } while (rc < 0 && errno == EINTR);

    uint32_t init_bits = 0u;
    int64_t st = -1;
    if (rc == 0) {
        init_bits = (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE);
        st = 1;
    } else if (errno == EINPROGRESS || errno == EAGAIN) {
        init_bits = 0u;
        st = 0;
    } else {
        close(fd);
        return 0;
    }

    uint64_t id = io_register_fd(drv, fd, init_bits);
    if (id == 0) {
        close(fd);
        return 0;
    }
    if (status_out) *status_out = st;
    return id;
}

#else /* _WIN32 — Winsock2 WSAPoll edge-triggered I/O reactor */

#define IO_WIN_MAX_REG 4096

typedef struct {
    bg_mutex_t       mu;
    SOCKET           sock;
    bool             open;
    uint32_t         interest;
    _Atomic uint32_t gen;
    _Atomic uint64_t state;
    bg_waker_list_t  read_wakers;
    bg_waker_list_t  write_wakers;
} bg_win_io_reg_t;

struct bg_io_driver {
    uint64_t         wake_rt_handle;
    SOCKET           wake_pair[2]; /* [0]=read, [1]=write */
    _Atomic bool     wake_pending;
    _Atomic bool     lease_held;
    _Atomic int64_t  active_count;
    bg_mutex_t       slab_mu;
    bg_win_io_reg_t *regs;
    uint32_t         cap;
};

static inline uint64_t win_pack_io_id(uint32_t gen, uint32_t idx) {
    return ((uint64_t)gen << 32) | (uint64_t)idx;
}
static inline uint32_t win_id_gen(uint64_t id) { return (uint32_t)(id >> 32); }
static inline uint32_t win_id_idx(uint64_t id) { return (uint32_t)(id & 0xFFFFFFFFu); }

static inline uint32_t win_state_bits(uint64_t st) { return (uint32_t)(st & 0xFFFFFFFFu); }
static inline uint64_t win_state_bump(uint64_t old_st, uint32_t add_bits) {
    uint32_t ep   = (uint32_t)(old_st >> 32) + 1u;
    uint32_t bits = (uint32_t)(old_st & 0xFFFFFFFFu) | add_bits;
    return ((uint64_t)ep << 32) | (uint64_t)bits;
}

static bg_win_io_reg_t *win_get_reg(struct bg_io_driver *drv, uint64_t io_id) {
    if (!drv || io_id == 0) return NULL;
    uint32_t idx = win_id_idx(io_id);
    if (idx >= drv->cap) return NULL;
    bg_win_io_reg_t *r = &drv->regs[idx];
    if (atomic_load_explicit(&r->gen, memory_order_acquire) != win_id_gen(io_id)) return NULL;
    return r;
}

static void win_clear_ready(bg_win_io_reg_t *reg, uint64_t before, uint32_t clear_bit) {
    uint64_t cur = before;
    for (;;) {
        if ((cur >> 32) != (before >> 32)) return;
        uint64_t next = (cur & ~((uint64_t)clear_bit));
        if (atomic_compare_exchange_weak_explicit(&reg->state, &cur, next,
                                                  memory_order_acq_rel, memory_order_acquire)) {
            return;
        }
    }
}

struct bg_io_driver *bg_io_driver_create(uint64_t wake_rt_handle) {
    bg_win_wsa_init();
    struct bg_io_driver *drv = (struct bg_io_driver *)calloc(1, sizeof(*drv));
    if (!drv) abort();
    drv->wake_rt_handle = wake_rt_handle;
    if (bg_win_wake_pair_create(drv->wake_pair) != 0) {
        free(drv);
        return NULL;
    }
    atomic_init(&drv->wake_pending, false);
    atomic_init(&drv->lease_held, false);
    atomic_init(&drv->active_count, 0);
    bg_mutex_init(&drv->slab_mu);
    drv->cap  = IO_WIN_MAX_REG;
    drv->regs = (bg_win_io_reg_t *)calloc(drv->cap, sizeof(bg_win_io_reg_t));
    if (!drv->regs) abort();
    for (uint32_t i = 0; i < drv->cap; i++) {
        bg_mutex_init(&drv->regs[i].mu);
        drv->regs[i].sock = INVALID_SOCKET;
        atomic_init(&drv->regs[i].gen, 1u);
        atomic_init(&drv->regs[i].state, 0u);
        bg_waker_list_init(&drv->regs[i].read_wakers);
        bg_waker_list_init(&drv->regs[i].write_wakers);
    }
    return drv;
}

void bg_io_driver_destroy(struct bg_io_driver *drv) {
    if (!drv) return;
    for (uint32_t i = 0; i < drv->cap; i++) {
        bg_win_io_reg_t *r = &drv->regs[i];
        bg_mutex_lock(&r->mu);
        if (r->open && r->sock != INVALID_SOCKET) {
            closesocket(r->sock);
            r->sock = INVALID_SOCKET;
            r->open = false;
        }
        bg_waker_list_clear(&r->read_wakers);
        bg_waker_list_clear(&r->write_wakers);
        bg_mutex_unlock(&r->mu);
        bg_mutex_destroy(&r->mu);
    }
    free(drv->regs);
    if (drv->wake_pair[0] != INVALID_SOCKET) closesocket(drv->wake_pair[0]);
    if (drv->wake_pair[1] != INVALID_SOCKET) closesocket(drv->wake_pair[1]);
    bg_mutex_destroy(&drv->slab_mu);
    free(drv);
}

bool bg_io_driver_try_acquire_lease(struct bg_io_driver *drv) {
    if (!drv) return false;
    bool expected = false;
    return atomic_compare_exchange_strong_explicit(&drv->lease_held, &expected, true,
                                                   memory_order_acq_rel, memory_order_acquire);
}

void bg_io_driver_release_lease(struct bg_io_driver *drv) {
    if (!drv) return;
    atomic_store_explicit(&drv->lease_held, false, memory_order_release);
}

void bg_io_driver_wake(struct bg_io_driver *drv) {
    if (!drv || drv->wake_pair[1] == INVALID_SOCKET) return;
    if (!atomic_exchange_explicit(&drv->wake_pending, true, memory_order_acq_rel)) {
        char b = 1;
        (void)send(drv->wake_pair[1], &b, 1, 0);
    }
}

static uint64_t win_register_socket(struct bg_io_driver *drv, SOCKET s,
                                    uint32_t interest, uint32_t init_bits) {
    if (!drv || s == INVALID_SOCKET) return 0;
    (void)bg_win_set_nonblock(s);
    bg_mutex_lock(&drv->slab_mu);
    uint32_t found = drv->cap;
    for (uint32_t i = 0; i < drv->cap; i++) {
        if (!drv->regs[i].open) {
            found = i;
            break;
        }
    }
    if (found == drv->cap) {
        bg_mutex_unlock(&drv->slab_mu);
        return 0;
    }
    bg_win_io_reg_t *r = &drv->regs[found];
    bg_mutex_lock(&r->mu);
    uint32_t g = atomic_load_explicit(&r->gen, memory_order_relaxed);
    if (g == 0) g = 1u;
    r->sock     = s;
    r->open     = true;
    r->interest = interest;
    atomic_store_explicit(&r->state, (uint64_t)init_bits, memory_order_release);
    bg_waker_list_init(&r->read_wakers);
    bg_waker_list_init(&r->write_wakers);
    bg_mutex_unlock(&r->mu);
    atomic_fetch_add_explicit(&drv->active_count, 1, memory_order_relaxed);
    bg_mutex_unlock(&drv->slab_mu);
    bg_io_driver_wake(drv);
    return win_pack_io_id(g, found);
}

uint64_t bg_io_register_raw_fd(struct bg_io_driver *drv, int fd,
                               uint32_t interest, uint32_t init_readiness) {
    return win_register_socket(drv, (SOCKET)(intptr_t)fd, interest, init_readiness);
}

int64_t bg_io_driver_turn(struct bg_io_driver *drv, int64_t timeout_ms, int64_t from_worker) {
    if (!drv) return 0;
    WSAPOLLFD fds[IO_WIN_MAX_REG + 1];
    uint32_t  map_idx[IO_WIN_MAX_REG + 1];
    ULONG nfds = 0;

    fds[nfds].fd      = drv->wake_pair[0];
    fds[nfds].events  = POLLRDNORM;
    fds[nfds].revents = 0;
    map_idx[nfds]     = UINT32_MAX;
    nfds++;

    bg_mutex_lock(&drv->slab_mu);
    for (uint32_t i = 0; i < drv->cap; i++) {
        bg_win_io_reg_t *r = &drv->regs[i];
        if (!r->open || r->sock == INVALID_SOCKET) continue;
        SHORT ev = 0;
        uint32_t cur = win_state_bits(atomic_load_explicit(&r->state, memory_order_relaxed));
        if ((r->interest & BG_IO_INTEREST_READ) && !(cur & BAGUIO_IO_READABLE))  ev |= POLLRDNORM;
        if ((r->interest & BG_IO_INTEREST_WRITE) && !(cur & BAGUIO_IO_WRITABLE)) ev |= POLLWRNORM;
        if (ev == 0) continue;
        fds[nfds].fd      = r->sock;
        fds[nfds].events  = ev;
        fds[nfds].revents = 0;
        map_idx[nfds]     = i;
        nfds++;
    }
    bg_mutex_unlock(&drv->slab_mu);

    int tmo = (timeout_ms < 0) ? -1 : (timeout_ms > 60000 ? 60000 : (int)timeout_ms);
    int n = WSAPoll(fds, nfds, tmo);
    if (n <= 0) return 0;

    int64_t woken = 0;
    if (fds[0].revents & (POLLRDNORM | POLLERR | POLLHUP)) {
        char drain[64];
        while (recv(drv->wake_pair[0], drain, sizeof(drain), 0) > 0) {}
        atomic_store_explicit(&drv->wake_pending, false, memory_order_release);
    }

    for (ULONG k = 1; k < nfds; k++) {
        SHORT rev = fds[k].revents;
        if (rev == 0) continue;
        bg_win_io_reg_t *r = &drv->regs[map_idx[k]];
        uint32_t add = 0;
        if (rev & POLLRDNORM) add |= (uint32_t)BAGUIO_IO_READABLE;
        if (rev & POLLWRNORM) add |= (uint32_t)BAGUIO_IO_WRITABLE;
        if (rev & POLLHUP)    add |= (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED);
        if (rev & POLLERR)    add |= (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE | BAGUIO_IO_ERROR);

        bg_waker_list_t rw_list, ww_list;
        bg_waker_list_init(&rw_list);
        bg_waker_list_init(&ww_list);
        bg_mutex_lock(&r->mu);
        if (r->open) {
            uint64_t cur = atomic_load_explicit(&r->state, memory_order_acquire);
            while (!atomic_compare_exchange_weak_explicit(&r->state, &cur, win_state_bump(cur, add),
                                                          memory_order_acq_rel, memory_order_acquire)) {}
            if (add & (BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED | BAGUIO_IO_ERROR)) {
                rw_list = r->read_wakers;
                bg_waker_list_init(&r->read_wakers);
            }
            if (add & (BAGUIO_IO_WRITABLE | BAGUIO_IO_WRITE_CLOSED | BAGUIO_IO_ERROR)) {
                ww_list = r->write_wakers;
                bg_waker_list_init(&r->write_wakers);
            }
        }
        bg_mutex_unlock(&r->mu);

        if (rw_list.head) {
            bg_wake_list(drv->wake_rt_handle, from_worker, &rw_list, BAGUIO_WAKE_READY);
            woken++;
        }
        if (ww_list.head) {
            bg_wake_list(drv->wake_rt_handle, from_worker, &ww_list, BAGUIO_WAKE_READY);
            woken++;
        }
    }
    return woken;
}

int64_t bg_io_driver_active_count(struct bg_io_driver *drv) {
    return drv ? atomic_load_explicit(&drv->active_count, memory_order_acquire) : 0;
}
int64_t baguio_io_active_count(uint64_t drv_handle) {
    return bg_io_driver_active_count((struct bg_io_driver *)(uintptr_t)drv_handle);
}
int64_t baguio_io_readiness(uint64_t d, uint64_t i) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r) return BAGUIO_IO_ERR;
    return (int64_t)win_state_bits(atomic_load_explicit(&r->state, memory_order_acquire));
}

static bool win_reg_task(uint64_t d, uint64_t id, uint64_t tid, bool is_w) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, id);
    if (!r) return false;
    uint32_t mask = is_w ? (uint32_t)(BAGUIO_IO_WRITABLE | BAGUIO_IO_WRITE_CLOSED | BAGUIO_IO_ERROR)
                         : (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED | BAGUIO_IO_ERROR);
    bg_mutex_lock(&r->mu);
    if (!r->open || (win_state_bits(atomic_load_explicit(&r->state, memory_order_acquire)) & mask)) {
        bg_mutex_unlock(&r->mu);
        return false;
    }
    bg_waker_list_push_task(is_w ? &r->write_wakers : &r->read_wakers, tid, 0);
    bg_task_set_wait(drv->wake_rt_handle, tid,
                     is_w ? BAGUIO_WAIT_IO_WRITABLE : BAGUIO_WAIT_IO_READABLE, id);
    bg_mutex_unlock(&r->mu);
    bg_io_driver_wake(drv);
    return true;
}

bool baguio_io_register_readable_waker(uint64_t d, uint64_t i, uint64_t t) { return win_reg_task(d, i, t, false); }
bool baguio_io_register_writable_waker(uint64_t d, uint64_t i, uint64_t t) { return win_reg_task(d, i, t, true); }

static int64_t win_reg_coro(uint64_t d, uint64_t id, uint64_t c, int64_t w, int64_t s, bool is_w) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, id);
    if (!r) return BAGUIO_CORO_WAIT_CLOSED;
    uint32_t mask = is_w ? (uint32_t)(BAGUIO_IO_WRITABLE | BAGUIO_IO_WRITE_CLOSED | BAGUIO_IO_ERROR)
                         : (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED | BAGUIO_IO_ERROR);
    bg_mutex_lock(&r->mu);
    if (!r->open) { bg_mutex_unlock(&r->mu); return BAGUIO_CORO_WAIT_CLOSED; }
    uint32_t bits = win_state_bits(atomic_load_explicit(&r->state, memory_order_acquire));
    if (bits & mask) { bg_mutex_unlock(&r->mu); return BAGUIO_CORO_WAIT_READY; }
    bg_waker_list_push_coro(is_w ? &r->write_wakers : &r->read_wakers, c, w, s, 0);
    bg_mutex_unlock(&r->mu);
    bg_io_driver_wake(drv);
    return BAGUIO_CORO_WAIT_PARKED;
}

int64_t baguio_io_register_readable_coro_waker(uint64_t d, uint64_t i, uint64_t c, int64_t w, int64_t s) { return win_reg_coro(d, i, c, w, s, false); }
int64_t baguio_io_register_writable_coro_waker(uint64_t d, uint64_t i, uint64_t c, int64_t w, int64_t s) { return win_reg_coro(d, i, c, w, s, true); }

static int64_t win_reg_sel(uint64_t d, uint64_t id, struct bg_select_set *sel, int64_t b, bool is_w) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, id);
    if (!r) return bg_select_try_claim(sel, b, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    uint32_t mask = is_w ? (uint32_t)(BAGUIO_IO_WRITABLE | BAGUIO_IO_WRITE_CLOSED | BAGUIO_IO_ERROR)
                         : (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_READ_CLOSED | BAGUIO_IO_ERROR);
    bg_mutex_lock(&r->mu);
    if (!r->open) {
        bg_mutex_unlock(&r->mu);
        return bg_select_try_claim(sel, b, BAGUIO_WAKE_CLOSED) ? 1 : -1;
    }
    if (win_state_bits(atomic_load_explicit(&r->state, memory_order_acquire)) & mask) {
        bg_mutex_unlock(&r->mu);
        return bg_select_try_claim(sel, b, BAGUIO_WAKE_READY) ? 1 : -1;
    }
    bg_select_ref(sel);
    bg_waker_list_push_select(is_w ? &r->write_wakers : &r->read_wakers, sel, b, 0);
    bg_mutex_unlock(&r->mu);
    bg_io_driver_wake(drv);
    return 0;
}

int64_t bg_io_register_readable_select(uint64_t d, uint64_t i, struct bg_select_set *sel, int64_t b) { return win_reg_sel(d, i, sel, b, false); }
int64_t bg_io_register_writable_select(uint64_t d, uint64_t i, struct bg_select_set *sel, int64_t b) { return win_reg_sel(d, i, sel, b, true); }

int64_t bg_io_raw_read(uint64_t d, uint64_t i, uint8_t *dst, size_t w) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open || r->sock == INVALID_SOCKET) return BAGUIO_IO_ERR;
    uint64_t before = atomic_load_explicit(&r->state, memory_order_acquire);
    int n = recv(r->sock, (char *)dst, (int)w, 0);
    if (n > 0) return (int64_t)n;
    if (n == 0) {
        atomic_fetch_or_explicit(&r->state, (uint64_t)BAGUIO_IO_READ_CLOSED, memory_order_acq_rel);
        return 0;
    }
    if (WSAGetLastError() == WSAEWOULDBLOCK) {
        win_clear_ready(r, before, (uint32_t)BAGUIO_IO_READABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}
static inline int64_t io_raw_read(uint64_t d, uint64_t i, uint8_t *dst, size_t w) {
    return bg_io_raw_read(d, i, dst, w);
}

static int64_t io_raw_write(uint64_t d, uint64_t i, const uint8_t *src, size_t len) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open || r->sock == INVALID_SOCKET) return BAGUIO_IO_ERR;
    if (len == 0) return 0;
    uint64_t before = atomic_load_explicit(&r->state, memory_order_acquire);
    int n = send(r->sock, (const char *)src, (int)len, 0);
    if (n >= 0) return (int64_t)n;
    if (WSAGetLastError() == WSAEWOULDBLOCK) {
        win_clear_ready(r, before, (uint32_t)BAGUIO_IO_WRITABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}

int64_t baguio_io_try_read(uint64_t d, uint64_t i, gs_rref o, int64_t m) {
    if (m <= 0) return 0;
    size_t want = (size_t)(m > 65536 ? 65536 : m);
    uint8_t buf[16384];
    uint8_t *p = (want <= sizeof(buf)) ? buf : (uint8_t *)malloc(want);
    if (!p) abort();
    int64_t n = bg_io_raw_read(d, i, p, want);
    if (n > 0) gs_bld_append(o, p, n);
    if (p != buf) free(p);
    return n;
}

int64_t baguio_io_try_write(uint64_t d, uint64_t i, baguio_bytes_t b) {
    if (!b.data || b.len <= 0) return 0;
    return io_raw_write(d, i, b.data, (size_t)b.len);
}

bool baguio_io_shutdown_write(uint64_t d, uint64_t i) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open || r->sock == INVALID_SOCKET) return false;
    return shutdown(r->sock, SD_SEND) == 0;
}

void baguio_io_close(uint64_t d, uint64_t i) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r) return;
    bg_waker_list_t rw, ww;
    bg_waker_list_init(&rw);
    bg_waker_list_init(&ww);
    bg_mutex_lock(&r->mu);
    if (r->open) {
        r->open = false;
        if (r->sock != INVALID_SOCKET) {
            closesocket(r->sock);
            r->sock = INVALID_SOCKET;
        }
        uint32_t g = atomic_load_explicit(&r->gen, memory_order_relaxed) + 1u;
        if (g == 0) g = 1u;
        atomic_store_explicit(&r->gen, g, memory_order_release);
        rw = r->read_wakers;  bg_waker_list_init(&r->read_wakers);
        ww = r->write_wakers; bg_waker_list_init(&r->write_wakers);
        atomic_fetch_sub_explicit(&drv->active_count, 1, memory_order_relaxed);
    }
    bg_mutex_unlock(&r->mu);
    bg_wake_list(drv->wake_rt_handle, -1, &rw, BAGUIO_WAKE_CLOSED);
    bg_wake_list(drv->wake_rt_handle, -1, &ww, BAGUIO_WAKE_CLOSED);
}

static bool win_parse_ipv4(baguio_bytes_t addr, int64_t port, struct sockaddr_in *out) {
    char ip[64];
    size_t len = (addr.data && addr.len > 0) ? (size_t)addr.len : 0u;
    if (len >= sizeof(ip)) return false;
    if (len == 0u) {
        strcpy(ip, "127.0.0.1");
    } else {
        memcpy(ip, addr.data, len);
        ip[len] = '\0';
    }
    memset(out, 0, sizeof(*out));
    out->sin_family = AF_INET;
    out->sin_port   = htons((u_short)port);
    return inet_pton(AF_INET, ip, &out->sin_addr) == 1;
}

uint64_t baguio_tcp_bind(uint64_t d, baguio_bytes_t a, int64_t p, int64_t bl) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    struct sockaddr_in sa;
    if (!drv || !win_parse_ipv4(a, p, &sa)) return 0;
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) return 0;
    BOOL one = TRUE;
    (void)setsockopt(s, SOL_SOCKET, SO_REUSEADDR, (const char *)&one, sizeof(one));
    if (bind(s, (struct sockaddr *)&sa, sizeof(sa)) != 0 ||
        listen(s, bl > 0 ? (int)bl : 128) != 0) {
        closesocket(s);
        return 0;
    }
    uint64_t id = win_register_socket(drv, s, BG_IO_INTEREST_READ, 0u);
    if (id == 0) closesocket(s);
    return id;
}

int64_t baguio_tcp_local_port(uint64_t d, uint64_t i) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open) return -1;
    struct sockaddr_in sa;
    int len = (int)sizeof(sa);
    if (getsockname(r->sock, (struct sockaddr *)&sa, &len) != 0) return -1;
    return (int64_t)ntohs(sa.sin_port);
}

int64_t baguio_tcp_peer_port(uint64_t d, uint64_t i) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open) return -1;
    struct sockaddr_in sa;
    int len = (int)sizeof(sa);
    if (getpeername(r->sock, (struct sockaddr *)&sa, &len) != 0) return -1;
    return (int64_t)ntohs(sa.sin_port);
}

int64_t baguio_tcp_try_accept(uint64_t d, uint64_t l, uint64_t *o) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, l);
    if (!r || !r->open) return BAGUIO_IO_ERR;
    uint64_t before = atomic_load_explicit(&r->state, memory_order_acquire);
    SOCKET cli = accept(r->sock, NULL, NULL);
    if (cli == INVALID_SOCKET) {
        if (WSAGetLastError() == WSAEWOULDBLOCK) {
            win_clear_ready(r, before, (uint32_t)BAGUIO_IO_READABLE);
            return BAGUIO_IO_WOULD_BLOCK;
        }
        return BAGUIO_IO_ERR;
    }
    uint64_t cid = win_register_socket(drv, cli, BG_IO_INTEREST_BOTH, (uint32_t)BAGUIO_IO_WRITABLE);
    if (cid == 0) { closesocket(cli); return BAGUIO_IO_ERR; }
    if (o) *o = cid;
    return 0;
}

uint64_t baguio_tcp_connect(uint64_t d, baguio_bytes_t a, int64_t p, int64_t *s_out) {
    if (s_out) *s_out = -1;
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    struct sockaddr_in sa;
    if (!drv || !win_parse_ipv4(a, p, &sa)) return 0;
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) return 0;
    (void)bg_win_set_nonblock(s);
    int rc = connect(s, (struct sockaddr *)&sa, sizeof(sa));
    uint32_t init = 0u;
    int64_t st = -1;
    if (rc == 0) {
        init = (uint32_t)(BAGUIO_IO_READABLE | BAGUIO_IO_WRITABLE);
        st   = 1;
    } else if (WSAGetLastError() == WSAEWOULDBLOCK || WSAGetLastError() == WSAEINPROGRESS) {
        st   = 0;
    } else {
        closesocket(s);
        return 0;
    }
    uint64_t id = win_register_socket(drv, s, BG_IO_INTEREST_BOTH, init);
    if (id == 0) { closesocket(s); return 0; }
    if (s_out) *s_out = st;
    return id;
}

int64_t baguio_tcp_finish_connect(uint64_t d, uint64_t i) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open) return -1;
    int err = 0;
    int len = (int)sizeof(err);
    if (getsockopt(r->sock, SOL_SOCKET, SO_ERROR, (char *)&err, &len) != 0) return -1;
    return (err == 0) ? 1 : -1;
}

bool baguio_tcp_set_nodelay(uint64_t d, uint64_t i, bool e) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open) return false;
    BOOL v = e ? TRUE : FALSE;
    return setsockopt(r->sock, IPPROTO_TCP, TCP_NODELAY, (const char *)&v, sizeof(v)) == 0;
}

uint64_t baguio_udp_bind(uint64_t d, baguio_bytes_t a, int64_t p) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    struct sockaddr_in sa;
    if (!drv || !win_parse_ipv4(a, p, &sa)) return 0;
    SOCKET s = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (s == INVALID_SOCKET) return 0;
    if (bind(s, (struct sockaddr *)&sa, sizeof(sa)) != 0) { closesocket(s); return 0; }
    uint64_t id = win_register_socket(drv, s, BG_IO_INTEREST_BOTH, (uint32_t)BAGUIO_IO_WRITABLE);
    if (id == 0) closesocket(s);
    return id;
}

int64_t baguio_udp_local_port(uint64_t d, uint64_t i) { return baguio_tcp_local_port(d, i); }

int64_t baguio_udp_try_send_to(uint64_t d, uint64_t i, baguio_bytes_t b, baguio_bytes_t a, int64_t p) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    struct sockaddr_in sa;
    if (!r || !r->open || !win_parse_ipv4(a, p, &sa)) return BAGUIO_IO_ERR;
    uint64_t before = atomic_load_explicit(&r->state, memory_order_acquire);
    int n = sendto(r->sock, (const char *)b.data, (int)b.len, 0, (struct sockaddr *)&sa, sizeof(sa));
    if (n >= 0) return (int64_t)n;
    if (WSAGetLastError() == WSAEWOULDBLOCK) {
        win_clear_ready(r, before, (uint32_t)BAGUIO_IO_WRITABLE);
        return BAGUIO_IO_WOULD_BLOCK;
    }
    return BAGUIO_IO_ERR;
}

int64_t baguio_udp_try_recv_from(uint64_t d, uint64_t i, gs_rref o, int64_t m, gs_rref pa, int64_t *pp) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    if (!r || !r->open || m <= 0) return BAGUIO_IO_ERR;
    size_t want = (size_t)(m > 65536 ? 65536 : m);
    uint8_t *buf = (uint8_t *)malloc(want);
    if (!buf) abort();
    struct sockaddr_in sa;
    int slen = (int)sizeof(sa);
    uint64_t before = atomic_load_explicit(&r->state, memory_order_acquire);
    int n = recvfrom(r->sock, (char *)buf, (int)want, 0, (struct sockaddr *)&sa, &slen);
    int64_t res;
    if (n >= 0) {
        if (n > 0) gs_bld_append(o, buf, (int64_t)n);
        char ip[64];
        if (inet_ntop(AF_INET, &sa.sin_addr, ip, sizeof(ip))) {
            gs_bld_append(pa, (const uint8_t *)ip, (int64_t)strlen(ip));
        }
        if (pp) *pp = (int64_t)ntohs(sa.sin_port);
        res = (int64_t)n;
    } else if (WSAGetLastError() == WSAEWOULDBLOCK) {
        win_clear_ready(r, before, (uint32_t)BAGUIO_IO_READABLE);
        res = BAGUIO_IO_WOULD_BLOCK;
    } else {
        res = BAGUIO_IO_ERR;
    }
    free(buf);
    return res;
}

bool baguio_udp_join_multicast_v4(uint64_t d, uint64_t i, baguio_bytes_t m, baguio_bytes_t f) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)d;
    bg_win_io_reg_t *r = win_get_reg(drv, i);
    struct sockaddr_in msa, isa;
    if (!r || !r->open || !win_parse_ipv4(m, 0, &msa) || !win_parse_ipv4(f, 0, &isa)) return false;
    struct ip_mreq mr;
    mr.imr_multiaddr = msa.sin_addr;
    mr.imr_interface = isa.sin_addr;
    return setsockopt(r->sock, IPPROTO_IP, IP_ADD_MEMBERSHIP, (const char *)&mr, sizeof(mr)) == 0;
}

uint64_t baguio_unix_bind(uint64_t d, baguio_bytes_t p, int64_t bl) { (void)d;(void)p;(void)bl; return 0; }
int64_t  baguio_unix_try_accept(uint64_t d, uint64_t l, uint64_t *o) { (void)d;(void)l;(void)o; return BAGUIO_IO_ERR; }
uint64_t baguio_unix_connect(uint64_t d, baguio_bytes_t p, int64_t *s) { (void)d;(void)p;(void)s; return 0; }

#endif

/* ==========================================================================
 * Buffered I/O & Stream Copier (Coroutine-Safe Fixed-Size Handles)
 * ========================================================================== */

typedef struct {
    uint64_t drv_handle;
    uint64_t io_id;
    uint8_t *data;
    size_t   pos;
    size_t   len;
    size_t   cap;
    size_t   chunk;
    bool     eof;
} bg_buf_reader_t;

static void br_compact(bg_buf_reader_t *r) {
    if (r->pos == 0) return;
    if (r->pos >= r->len) {
        r->pos = 0;
        r->len = 0;
        return;
    }
    if (r->pos >= 4096u && r->pos * 2u >= r->len) {
        size_t rem = r->len - r->pos;
        memmove(r->data, r->data + r->pos, rem);
        r->pos = 0;
        r->len = rem;
    }
}

static void br_ensure_space(bg_buf_reader_t *r, size_t extra) {
    br_compact(r);
    if (r->len + extra <= r->cap) return;
    if (r->pos > 0) {
        size_t rem = r->len - r->pos;
        memmove(r->data, r->data + r->pos, rem);
        r->pos = 0;
        r->len = rem;
        if (r->len + extra <= r->cap) return;
    }
    size_t new_cap = r->cap ? r->cap * 2u : 8192u;
    while (new_cap < r->len + extra) new_cap *= 2u;
    uint8_t *p = (uint8_t *)realloc(r->data, new_cap);
    if (!p) abort();
    r->data = p;
    r->cap  = new_cap;
}

static int64_t br_fill(bg_buf_reader_t *r) {
    if (r->eof) return 0;
    br_ensure_space(r, r->chunk);
    int64_t n = io_raw_read(r->drv_handle, r->io_id, r->data + r->len, r->chunk);
    if (n > 0) {
        r->len += (size_t)n;
    } else if (n == 0) {
        r->eof = true;
    }
    return n;
}

uint64_t baguio_buf_reader_create(uint64_t drv_handle, uint64_t io_id, int64_t cap) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)calloc(1, sizeof(bg_buf_reader_t));
    if (!r) abort();
    size_t c = (cap > 0) ? (size_t)cap : 8192u;
    r->drv_handle = drv_handle;
    r->io_id      = io_id;
    r->cap        = c;
    r->chunk      = c;
    r->data       = (uint8_t *)malloc(c);
    if (!r->data) abort();
    return (uint64_t)(uintptr_t)r;
}

void baguio_buf_reader_destroy(uint64_t r_handle) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)(uintptr_t)r_handle;
    if (!r) return;
    free(r->data);
    free(r);
}

int64_t baguio_buf_reader_buffered(uint64_t r_handle) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)(uintptr_t)r_handle;
    return r ? (int64_t)(r->len - r->pos) : 0;
}

bool baguio_buf_reader_is_eof(uint64_t r_handle) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)(uintptr_t)r_handle;
    return !r || (r->eof && r->pos >= r->len);
}

int64_t baguio_buf_reader_try_read(uint64_t r_handle, gs_rref out, int64_t max_bytes) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)(uintptr_t)r_handle;
    if (!r) return BAGUIO_IO_ERR;
    if (max_bytes <= 0) return 0;
    if (r->pos == r->len) {
        if (r->eof) return 0;
        int64_t n = br_fill(r);
        if (n <= 0) return n;
    }
    size_t avail = r->len - r->pos;
    size_t take  = ((size_t)max_bytes < avail) ? (size_t)max_bytes : avail;
    gs_bld_append(out, r->data + r->pos, (int64_t)take);
    r->pos += take;
    br_compact(r);
    return (int64_t)take;
}

int64_t baguio_buf_reader_try_read_line(uint64_t r_handle, gs_rref out) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)(uintptr_t)r_handle;
    if (!r) return BAGUIO_IO_ERR;
    for (;;) {
        if (r->pos < r->len) {
            const uint8_t *nl = (const uint8_t *)memchr(r->data + r->pos, '\n', r->len - r->pos);
            if (nl) {
                size_t line_len = (size_t)(nl - (r->data + r->pos)) + 1u;
                gs_bld_append(out, r->data + r->pos, (int64_t)line_len);
                r->pos += line_len;
                br_compact(r);
                return (int64_t)line_len;
            }
        }
        if (r->eof) {
            size_t rem = r->len - r->pos;
            if (rem > 0) {
                gs_bld_append(out, r->data + r->pos, (int64_t)rem);
                r->pos = 0;
                r->len = 0;
                return (int64_t)rem;
            }
            return 0;
        }
        int64_t n = br_fill(r);
        if (n == BAGUIO_IO_WOULD_BLOCK) return BAGUIO_IO_WOULD_BLOCK;
        if (n < 0) return n;
    }
}

int64_t baguio_buf_reader_try_read_exact(uint64_t r_handle, gs_rref out, int64_t n) {
    bg_buf_reader_t *r = (bg_buf_reader_t *)(uintptr_t)r_handle;
    if (!r) return BAGUIO_IO_ERR;
    if (n <= 0) return 0;
    size_t want = (size_t)n;
    for (;;) {
        if (r->len - r->pos >= want) {
            gs_bld_append(out, r->data + r->pos, (int64_t)want);
            r->pos += want;
            br_compact(r);
            return (int64_t)want;
        }
        if (r->eof) return 0;
        int64_t got = br_fill(r);
        if (got == BAGUIO_IO_WOULD_BLOCK) return BAGUIO_IO_WOULD_BLOCK;
        if (got < 0) return got;
    }
}

typedef struct {
    uint64_t drv_handle;
    uint64_t io_id;
    uint8_t *data;
    size_t   pos;
    size_t   len;
    size_t   cap;
    size_t   flush_thresh;
} bg_buf_writer_t;

uint64_t baguio_buf_writer_create(uint64_t drv_handle, uint64_t io_id, int64_t cap) {
    bg_buf_writer_t *w = (bg_buf_writer_t *)calloc(1, sizeof(bg_buf_writer_t));
    if (!w) abort();
    size_t c = (cap > 0) ? (size_t)cap : 8192u;
    w->drv_handle   = drv_handle;
    w->io_id        = io_id;
    w->cap          = c;
    w->flush_thresh = c;
    w->data         = (uint8_t *)malloc(c);
    if (!w->data) abort();
    return (uint64_t)(uintptr_t)w;
}

void baguio_buf_writer_destroy(uint64_t w_handle) {
    bg_buf_writer_t *w = (bg_buf_writer_t *)(uintptr_t)w_handle;
    if (!w) return;
    free(w->data);
    free(w);
}

int64_t baguio_buf_writer_pending(uint64_t w_handle) {
    bg_buf_writer_t *w = (bg_buf_writer_t *)(uintptr_t)w_handle;
    return w ? (int64_t)(w->len - w->pos) : 0;
}

int64_t baguio_buf_writer_try_flush(uint64_t w_handle) {
    bg_buf_writer_t *w = (bg_buf_writer_t *)(uintptr_t)w_handle;
    if (!w) return BAGUIO_IO_ERR;
    while (w->pos < w->len) {
        int64_t n = io_raw_write(w->drv_handle, w->io_id, w->data + w->pos, w->len - w->pos);
        if (n > 0) {
            w->pos += (size_t)n;
        } else if (n == 0) {
            return BAGUIO_IO_WOULD_BLOCK;
        } else {
            if (w->pos >= 4096u && w->pos * 2u >= w->len) {
                size_t rem = w->len - w->pos;
                memmove(w->data, w->data + w->pos, rem);
                w->pos = 0;
                w->len = rem;
            }
            return n;
        }
    }
    w->pos = 0;
    w->len = 0;
    return 0;
}

int64_t baguio_buf_writer_write(uint64_t w_handle, baguio_bytes_t data) {
    bg_buf_writer_t *w = (bg_buf_writer_t *)(uintptr_t)w_handle;
    if (!w) return BAGUIO_IO_ERR;
    if (data.len <= 0 || !data.data) return 0;
    size_t add = (size_t)data.len;
    if (w->pos > 0 && w->pos == w->len) {
        w->pos = 0;
        w->len = 0;
    }
    if (w->len + add > w->cap) {
        if (w->pos > 0) {
            size_t rem = w->len - w->pos;
            memmove(w->data, w->data + w->pos, rem);
            w->pos = 0;
            w->len = rem;
        }
        if (w->len + add > w->cap) {
            size_t new_cap = w->cap ? w->cap * 2u : 8192u;
            while (new_cap < w->len + add) new_cap *= 2u;
            uint8_t *p = (uint8_t *)realloc(w->data, new_cap);
            if (!p) abort();
            w->data = p;
            w->cap  = new_cap;
        }
    }
    memcpy(w->data + w->len, data.data, add);
    w->len += add;
    if (w->len - w->pos >= w->flush_thresh) {
        return baguio_buf_writer_try_flush(w_handle);
    }
    return 0;
}

typedef struct {
    uint64_t src_drv;
    uint64_t src_id;
    uint64_t dst_drv;
    uint64_t dst_id;
    uint8_t *buf;
    size_t   pos;
    size_t   len;
    size_t   cap;
    bool     src_eof;
    int64_t  total_copied;
} bg_io_copier_t;

uint64_t baguio_io_copier_create(uint64_t src_drv, uint64_t src_id,
                                 uint64_t dst_drv, uint64_t dst_id, int64_t chunk_size) {
    bg_io_copier_t *c = (bg_io_copier_t *)calloc(1, sizeof(bg_io_copier_t));
    if (!c) abort();
    size_t cs = (chunk_size > 0) ? (size_t)chunk_size : 16384u;
    c->src_drv = src_drv;
    c->src_id  = src_id;
    c->dst_drv = dst_drv;
    c->dst_id  = dst_id;
    c->cap     = cs;
    c->buf     = (uint8_t *)malloc(cs);
    if (!c->buf) abort();
    return (uint64_t)(uintptr_t)c;
}

void baguio_io_copier_destroy(uint64_t c_handle) {
    bg_io_copier_t *c = (bg_io_copier_t *)(uintptr_t)c_handle;
    if (!c) return;
    free(c->buf);
    free(c);
}

int64_t baguio_io_copier_step(uint64_t c_handle) {
    bg_io_copier_t *c = (bg_io_copier_t *)(uintptr_t)c_handle;
    if (!c) return BAGUIO_IO_ERR;
    for (;;) {
        while (c->pos < c->len) {
            int64_t wn = io_raw_write(c->dst_drv, c->dst_id, c->buf + c->pos, c->len - c->pos);
            if (wn > 0) {
                c->pos += (size_t)wn;
                c->total_copied += wn;
            } else if (wn == BAGUIO_IO_WOULD_BLOCK || wn == 0) {
                return BAGUIO_IO_COPY_WAIT_WRITE;
            } else {
                return BAGUIO_IO_ERR;
            }
        }
        c->pos = 0;
        c->len = 0;
        if (c->src_eof) return BAGUIO_IO_COPY_DONE;

        int64_t rn = io_raw_read(c->src_drv, c->src_id, c->buf, c->cap);
        if (rn > 0) {
            c->len = (size_t)rn;
            continue;
        } else if (rn == 0) {
            c->src_eof = true;
            return BAGUIO_IO_COPY_DONE;
        } else if (rn == BAGUIO_IO_WOULD_BLOCK) {
            return BAGUIO_IO_COPY_WAIT_READ;
        } else {
            return BAGUIO_IO_ERR;
        }
    }
}

int64_t baguio_io_copier_total(uint64_t c_handle) {
    bg_io_copier_t *c = (bg_io_copier_t *)(uintptr_t)c_handle;
    return c ? c->total_copied : 0;
}
