/* baguio_os_win.h — Windows platform primitives for baguio's C11 runtime:
 *   - SRWLOCK / CONDITION_VARIABLE mutex & monotonic QPC timed condvars
 *   - Winsock2 initialization, non-blocking sockets, and loopback wakeup pair
 *   - Process RSS inspection and Win32-to-errno error translation
 */

#ifndef BAGUIO_OS_WIN_H
#define BAGUIO_OS_WIN_H

#ifdef _WIN32

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#include <process.h>
#include <psapi.h>
#include <io.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <direct.h>
#include <errno.h>

typedef SRWLOCK            bg_mutex_t;
typedef CONDITION_VARIABLE bg_cond_t;

static inline void bg_mutex_init(bg_mutex_t *m)    { InitializeSRWLock(m); }
static inline void bg_mutex_destroy(bg_mutex_t *m) { (void)m; }
static inline void bg_mutex_lock(bg_mutex_t *m)    { AcquireSRWLockExclusive(m); }
static inline void bg_mutex_unlock(bg_mutex_t *m)  { ReleaseSRWLockExclusive(m); }

static inline void bg_cond_init(bg_cond_t *c)      { InitializeConditionVariable(c); }
static inline void bg_cond_destroy(bg_cond_t *c)   { (void)c; }
static inline void bg_cond_signal(bg_cond_t *c)    { WakeConditionVariable(c); }
static inline void bg_cond_broadcast(bg_cond_t *c) { WakeAllConditionVariable(c); }

static inline void bg_cond_wait(bg_cond_t *c, bg_mutex_t *m) {
    SleepConditionVariableSRW(c, m, INFINITE, 0);
}

static inline void bg_cond_timedwait_ns(bg_cond_t *c, bg_mutex_t *m, int64_t deadline_ns) {
    int64_t now = baguio_clock_ns();
    int64_t diff = deadline_ns - now;
    if (diff <= 0) return;
    DWORD ms = (DWORD)((diff + 999999LL) / 1000000LL);
    if (ms == 0) ms = 1;
    SleepConditionVariableSRW(c, m, ms, 0);
}

static inline void bg_cpu_yield(void) {
    SwitchToThread();
}

static inline void bg_win_wsa_init(void) {
    static volatile LONG g_wsa_once = 0;
    if (InterlockedCompareExchange(&g_wsa_once, 1, 0) == 0) {
        WSADATA wsa;
        (void)WSAStartup(MAKEWORD(2, 2), &wsa);
        InterlockedExchange(&g_wsa_once, 2);
    } else {
        while (InterlockedCompareExchange(&g_wsa_once, 2, 2) != 2) {
            SwitchToThread();
        }
    }
}

static inline int bg_win_set_nonblock(SOCKET s) {
    u_long mode = 1;
    return ioctlsocket(s, FIONBIO, &mode);
}

/* Create a connected TCP loopback socket pair for waking WSAPoll() immediately. */
static inline int bg_win_wake_pair_create(SOCKET pair[2]) {
    bg_win_wsa_init();
    pair[0] = INVALID_SOCKET;
    pair[1] = INVALID_SOCKET;

    SOCKET lst = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (lst == INVALID_SOCKET) return -1;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family      = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port        = 0;

    if (bind(lst, (struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        listen(lst, 1) != 0) {
        closesocket(lst);
        return -1;
    }

    int alen = (int)sizeof(addr);
    if (getsockname(lst, (struct sockaddr *)&addr, &alen) != 0) {
        closesocket(lst);
        return -1;
    }

    SOCKET cli = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (cli == INVALID_SOCKET) {
        closesocket(lst);
        return -1;
    }

    if (connect(cli, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        closesocket(cli);
        closesocket(lst);
        return -1;
    }

    SOCKET srv = accept(lst, NULL, NULL);
    closesocket(lst);
    if (srv == INVALID_SOCKET) {
        closesocket(cli);
        return -1;
    }

    int one = 1;
    (void)setsockopt(cli, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, sizeof(one));
    (void)setsockopt(srv, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, sizeof(one));
    (void)bg_win_set_nonblock(srv);
    (void)bg_win_set_nonblock(cli);

    pair[0] = srv; /* read end */
    pair[1] = cli; /* write end */
    return 0;
}

static inline int bg_win_errno_from_gle(DWORD gle) {
    switch (gle) {
        case ERROR_FILE_NOT_FOUND:
        case ERROR_PATH_NOT_FOUND:   return ENOENT;
        case ERROR_ACCESS_DENIED:    return EACCES;
        case ERROR_ALREADY_EXISTS:
        case ERROR_FILE_EXISTS:      return EEXIST;
        case ERROR_DIR_NOT_EMPTY:    return ENOTEMPTY;
        case ERROR_INVALID_HANDLE:   return EBADF;
        case ERROR_NOT_ENOUGH_MEMORY:
        case ERROR_OUTOFMEMORY:      return ENOMEM;
        default:                     return EIO;
    }
}

#endif /* _WIN32 */
#endif /* BAGUIO_OS_WIN_H */
