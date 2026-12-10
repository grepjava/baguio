/* baguio_signal.c — Async OS signal streams (mirroring tokio::signal) wired
 * directly into Phase 5's edge-triggered I/O reactor via a lock-free
 * async-signal-safe self-pipe fan-out table.
 *
 * Unlike Linux `signalfd`, which requires every thread in the process to block
 * target signals via `pthread_sigmask` prior to spawning, a POSIX `sigaction`
 * + non-blocking self-pipe design works reliably even when subscribed AFTER
 * async worker threads are already running, and runs identically across Linux,
 * macOS, and BSD.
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
#include <signal.h>
#include <unistd.h>

#define BG_MAX_SIGNAL_SUBS 128
#define BG_MAX_OS_SIG      64

typedef struct {
    _Atomic int32_t os_sig;    /* 0 = unused, >0 = OS signal number */
    _Atomic int32_t write_fd;  /* -1 = unused/closing, >=0 = pipe write end */
} bg_sig_slot_t;

typedef struct {
    uint64_t drv_handle;
    uint64_t io_id;
    int      slot_idx;
    int      os_sig;
    int      write_fd;
    bool     closed;
} bg_signal_stream_t;

static pthread_mutex_t   g_sig_mu = PTHREAD_MUTEX_INITIALIZER;
static bg_sig_slot_t     g_sig_slots[BG_MAX_SIGNAL_SUBS];
static _Atomic int32_t   g_sig_in_handler = 0;
static int               g_sig_refcount[BG_MAX_OS_SIG];
static struct sigaction  g_sig_prev[BG_MAX_OS_SIG];
static bool              g_sig_slots_inited = false;

static int bg_map_sig_kind(int64_t kind) {
    switch (kind) {
        case BAGUIO_SIG_INT:  return SIGINT;
        case BAGUIO_SIG_TERM: return SIGTERM;
        case BAGUIO_SIG_HUP:  return SIGHUP;
        case BAGUIO_SIG_USR1: return SIGUSR1;
        case BAGUIO_SIG_USR2: return SIGUSR2;
        case BAGUIO_SIG_ALRM: return SIGALRM;
        case BAGUIO_SIG_CHLD: return SIGCHLD;
        case BAGUIO_SIG_PIPE: return SIGPIPE;
        default:              return 0;
    }
}

static void bg_sig_init_slots_locked(void) {
    if (g_sig_slots_inited) return;
    for (int i = 0; i < BG_MAX_SIGNAL_SUBS; i++) {
        atomic_init(&g_sig_slots[i].os_sig, 0);
        atomic_init(&g_sig_slots[i].write_fd, -1);
    }
    g_sig_slots_inited = true;
}

/* Strictly async-signal-safe handler: zero locks, zero heap allocations. */
static void bg_sig_handler(int signo) {
    int saved_errno = errno;
    atomic_fetch_add_explicit(&g_sig_in_handler, 1, memory_order_acq_rel);

    uint8_t token = 1u;
    for (int i = 0; i < BG_MAX_SIGNAL_SUBS; i++) {
        int32_t s = atomic_load_explicit(&g_sig_slots[i].os_sig, memory_order_acquire);
        if (s == signo) {
            int32_t wfd = atomic_load_explicit(&g_sig_slots[i].write_fd, memory_order_acquire);
            if (wfd >= 0) {
                ssize_t r = write(wfd, &token, 1);
                (void)r; /* EAGAIN means pipe already has pending tokens -> reader woken */
            }
        }
    }

    atomic_fetch_sub_explicit(&g_sig_in_handler, 1, memory_order_acq_rel);
    errno = saved_errno;
}

/* Called in forked child before execvp() so subprocesses inherit default dispositions. */
void bg_signal_reset_in_child(void) {
    for (int s = 1; s < BG_MAX_OS_SIG; s++) {
        if (g_sig_refcount[s] > 0) {
            signal(s, SIG_DFL);
        }
    }
}

static int bg_sig_create_pipe(int fds[2]) {
#if defined(__linux__)
    if (pipe2(fds, O_NONBLOCK | O_CLOEXEC) == 0) {
        return 0;
    }
#endif
    if (pipe(fds) < 0) return -1;
    for (int i = 0; i < 2; i++) {
        int fl = fcntl(fds[i], F_GETFL, 0);
        if (fl >= 0) (void)fcntl(fds[i], F_SETFL, fl | O_NONBLOCK);
        int fdfl = fcntl(fds[i], F_GETFD, 0);
        if (fdfl >= 0) (void)fcntl(fds[i], F_SETFD, fdfl | FD_CLOEXEC);
    }
    return 0;
}

/* ==========================================================================
 * Public C API
 * ========================================================================== */

uint64_t baguio_signal_subscribe(uint64_t drv_handle, int64_t sig_kind, uint64_t *io_id_out) {
    if (io_id_out) *io_id_out = 0;
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    int os_sig = bg_map_sig_kind(sig_kind);
    if (!drv || os_sig <= 0 || os_sig >= BG_MAX_OS_SIG) return 0;

    int pfd[2] = { -1, -1 };
    if (bg_sig_create_pipe(pfd) < 0) return 0;

    uint64_t io_id = bg_io_register_raw_fd(drv, pfd[0], BG_IO_INTEREST_READ, 0);
    if (io_id == 0) {
        close(pfd[0]);
        close(pfd[1]);
        return 0;
    }

    pthread_mutex_lock(&g_sig_mu);
    bg_sig_init_slots_locked();

    int slot = -1;
    for (int i = 0; i < BG_MAX_SIGNAL_SUBS; i++) {
        if (atomic_load_explicit(&g_sig_slots[i].os_sig, memory_order_relaxed) == 0 &&
            atomic_load_explicit(&g_sig_slots[i].write_fd, memory_order_relaxed) < 0) {
            slot = i;
            break;
        }
    }
    if (slot < 0) {
        pthread_mutex_unlock(&g_sig_mu);
        close(pfd[1]);
        baguio_io_close(drv_handle, io_id);
        return 0;
    }

    /* Publish write_fd BEFORE os_sig so handler never observes os_sig with invalid fd. */
    atomic_store_explicit(&g_sig_slots[slot].write_fd, pfd[1], memory_order_relaxed);
    atomic_store_explicit(&g_sig_slots[slot].os_sig, os_sig, memory_order_release);

    if (g_sig_refcount[os_sig] == 0) {
        struct sigaction sa;
        memset(&sa, 0, sizeof(sa));
        sa.sa_handler = bg_sig_handler;
        sigemptyset(&sa.sa_mask);
        sa.sa_flags = SA_RESTART;
        if (sigaction(os_sig, &sa, &g_sig_prev[os_sig]) < 0) {
            atomic_store_explicit(&g_sig_slots[slot].os_sig, 0, memory_order_seq_cst);
            atomic_store_explicit(&g_sig_slots[slot].write_fd, -1, memory_order_seq_cst);
            pthread_mutex_unlock(&g_sig_mu);
            close(pfd[1]);
            baguio_io_close(drv_handle, io_id);
            return 0;
        }
    }
    g_sig_refcount[os_sig]++;
    pthread_mutex_unlock(&g_sig_mu);

    bg_signal_stream_t *st = (bg_signal_stream_t *)calloc(1, sizeof(bg_signal_stream_t));
    if (!st) abort();
    st->drv_handle = drv_handle;
    st->io_id      = io_id;
    st->slot_idx   = slot;
    st->os_sig     = os_sig;
    st->write_fd   = pfd[1];
    st->closed     = false;

    if (io_id_out) *io_id_out = io_id;
    return (uint64_t)(uintptr_t)st;
}

int64_t baguio_signal_try_recv(uint64_t sig_handle) {
    bg_signal_stream_t *st = (bg_signal_stream_t *)(uintptr_t)sig_handle;
    if (!st || st->closed) return -1;

    uint8_t buf[64];
    int64_t total = 0;
    for (;;) {
        int64_t n = bg_io_raw_read(st->drv_handle, st->io_id, buf, sizeof(buf));
        if (n > 0) {
            total += n;
            continue;
        }
        if (n == BAGUIO_IO_WOULD_BLOCK) {
            return total; /* 0 if none pending, >0 if drained coalesced signals */
        }
        return (total > 0) ? total : -1;
    }
}

void baguio_signal_close(uint64_t sig_handle) {
    bg_signal_stream_t *st = (bg_signal_stream_t *)(uintptr_t)sig_handle;
    if (!st) return;

    pthread_mutex_lock(&g_sig_mu);
    if (st->closed) {
        pthread_mutex_unlock(&g_sig_mu);
        return;
    }
    st->closed = true;

    int slot   = st->slot_idx;
    int os_sig = st->os_sig;
    int wfd    = st->write_fd;

    if (slot >= 0 && slot < BG_MAX_SIGNAL_SUBS) {
        atomic_store_explicit(&g_sig_slots[slot].os_sig, 0, memory_order_seq_cst);
        atomic_store_explicit(&g_sig_slots[slot].write_fd, -1, memory_order_seq_cst);
    }

    if (os_sig > 0 && os_sig < BG_MAX_OS_SIG && g_sig_refcount[os_sig] > 0) {
        g_sig_refcount[os_sig]--;
        if (g_sig_refcount[os_sig] == 0) {
            (void)sigaction(os_sig, &g_sig_prev[os_sig], NULL);
        }
    }

    /* Wait for any concurrent bg_sig_handler on another thread to exit before
     * closing `wfd` so it can never write to a recycled file descriptor. */
    while (atomic_load_explicit(&g_sig_in_handler, memory_order_acquire) > 0) {
        bg_cpu_yield();
    }

    if (wfd >= 0) {
        close(wfd);
    }
    pthread_mutex_unlock(&g_sig_mu);

    baguio_io_close(st->drv_handle, st->io_id);
    free(st);
}

bool baguio_signal_raise_self(int64_t sig_kind) {
    int os_sig = bg_map_sig_kind(sig_kind);
    if (os_sig <= 0) return false;
    return raise(os_sig) == 0;
}

#else /* _WIN32 — ConsoleCtrlHandler + Winsock loopback wake socket */

typedef struct {
    uint64_t drv_handle;
    uint64_t io_id;
    SOCKET   write_sock;
    int64_t  kind;
} bg_win_sig_t;

static bg_win_sig_t *g_win_ctrl_c = NULL;

static BOOL WINAPI bg_win_ctrl_handler(DWORD ctrl_type) {
    if ((ctrl_type == CTRL_C_EVENT || ctrl_type == CTRL_BREAK_EVENT || ctrl_type == CTRL_CLOSE_EVENT) &&
        g_win_ctrl_c && g_win_ctrl_c->write_sock != INVALID_SOCKET) {
        char tok = 1;
        (void)send(g_win_ctrl_c->write_sock, &tok, 1, 0);
        return TRUE;
    }
    return FALSE;
}

void bg_signal_reset_in_child(void) {}

uint64_t baguio_signal_subscribe(uint64_t drv_handle, int64_t sig_kind) {
    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    if (!drv) return 0;
    SOCKET pair[2];
    if (bg_win_wake_pair_create(pair) != 0) return 0;
    uint64_t io_id = bg_io_register_raw_fd(drv, (int)(intptr_t)pair[0], BG_IO_INTEREST_READ, 0u);
    if (io_id == 0) { closesocket(pair[0]); closesocket(pair[1]); return 0; }
    bg_win_sig_t *s = (bg_win_sig_t *)calloc(1, sizeof(*s));
    s->drv_handle = drv_handle;
    s->io_id      = io_id;
    s->write_sock = pair[1];
    s->kind       = sig_kind;
    if (sig_kind == BAGUIO_SIG_INT || sig_kind == BAGUIO_SIG_TERM) {
        g_win_ctrl_c = s;
        SetConsoleCtrlHandler(bg_win_ctrl_handler, TRUE);
    }
    return (uint64_t)(uintptr_t)s;
}

uint64_t baguio_signal_io_id(uint64_t sig_handle) {
    bg_win_sig_t *s = (bg_win_sig_t *)(uintptr_t)sig_handle;
    return s ? s->io_id : 0;
}

int64_t baguio_signal_try_recv(uint64_t sig_handle) {
    bg_win_sig_t *s = (bg_win_sig_t *)(uintptr_t)sig_handle;
    if (!s) return BAGUIO_IO_ERR;
    uint8_t buf[64];
    int64_t total = 0;
    for (;;) {
        int64_t n = bg_io_raw_read(s->drv_handle, s->io_id, buf, sizeof(buf));
        if (n > 0) { total += n; continue; }
        if (total > 0) return total;
        return n;
    }
}

void baguio_signal_close(uint64_t sig_handle) {
    bg_win_sig_t *s = (bg_win_sig_t *)(uintptr_t)sig_handle;
    if (!s) return;
    if (g_win_ctrl_c == s) g_win_ctrl_c = NULL;
    if (s->write_sock != INVALID_SOCKET) closesocket(s->write_sock);
    baguio_io_close(s->drv_handle, s->io_id);
    free(s);
}

bool baguio_signal_raise_self(int64_t sig_kind) {
    if (g_win_ctrl_c && g_win_ctrl_c->kind == sig_kind && g_win_ctrl_c->write_sock != INVALID_SOCKET) {
        char tok = 1;
        return send(g_win_ctrl_c->write_sock, &tok, 1, 0) == 1;
    }
    return false;
}

#endif /* !_WIN32 */
