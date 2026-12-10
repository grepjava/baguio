/* baguio_process.c — Async OS subprocess spawning & management (mirroring
 * tokio::process) with non-blocking stdin/stdout/stderr pipes registered
 * directly into Phase 5's edge-triggered I/O reactor and race-free async exit
 * notification via Linux `pidfd_open` (5.3+) or `SIGCHLD` self-pipe fallback.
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
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(__linux__)
#include <sys/syscall.h>
#endif

extern char **environ;

static pthread_once_t g_proc_sigpipe_once = PTHREAD_ONCE_INIT;
static void proc_ignore_sigpipe(void) {
    signal(SIGPIPE, SIG_IGN);
}

static char *proc_dup_cstr(baguio_bytes_t b) {
    size_t len = (b.data && b.len > 0) ? (size_t)b.len : 0u;
    char *s = (char *)malloc(len + 1u);
    if (!s) abort();
    if (len > 0u) memcpy(s, b.data, len);
    s[len] = '\0';
    return s;
}

static int proc_create_pipe_cloexec(int fds[2]) {
#if defined(__linux__)
    if (pipe2(fds, O_CLOEXEC) == 0) {
        return 0;
    }
#endif
    if (pipe(fds) < 0) return -1;
    for (int i = 0; i < 2; i++) {
        int fdfl = fcntl(fds[i], F_GETFD, 0);
        if (fdfl >= 0) (void)fcntl(fds[i], F_SETFD, fdfl | FD_CLOEXEC);
    }
    return 0;
}

/* ==========================================================================
 * Command Builder (`bg_cmd_t`)
 * ========================================================================== */

typedef struct {
    char *key;
    char *val;
} bg_env_kv_t;

typedef struct bg_cmd {
    char       *program;
    char      **args;
    size_t      args_len;
    size_t      args_cap;
    bg_env_kv_t *envs;
    size_t      envs_len;
    size_t      envs_cap;
    bool        env_clear;
    char       *cwd;
    int64_t     stdin_cfg;
    int64_t     stdout_cfg;
    int64_t     stderr_cfg;
    bool        kill_on_drop;
} bg_cmd_t;

uint64_t baguio_cmd_create(baguio_bytes_t program) {
    bg_cmd_t *cmd = (bg_cmd_t *)calloc(1, sizeof(bg_cmd_t));
    if (!cmd) abort();
    cmd->program      = proc_dup_cstr(program);
    cmd->stdin_cfg    = BAGUIO_STDIO_INHERIT;
    cmd->stdout_cfg   = BAGUIO_STDIO_INHERIT;
    cmd->stderr_cfg   = BAGUIO_STDIO_INHERIT;
    cmd->kill_on_drop = false;
    return (uint64_t)(uintptr_t)cmd;
}

void baguio_cmd_destroy(uint64_t cmd_handle) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (!cmd) return;
    free(cmd->program);
    for (size_t i = 0; i < cmd->args_len; i++) free(cmd->args[i]);
    free(cmd->args);
    for (size_t i = 0; i < cmd->envs_len; i++) {
        free(cmd->envs[i].key);
        free(cmd->envs[i].val);
    }
    free(cmd->envs);
    free(cmd->cwd);
    free(cmd);
}

void baguio_cmd_arg(uint64_t cmd_handle, baguio_bytes_t arg) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (!cmd) return;
    if (cmd->args_len == cmd->args_cap) {
        size_t ncap = cmd->args_cap ? cmd->args_cap * 2u : 8u;
        char **na = (char **)realloc(cmd->args, ncap * sizeof(char *));
        if (!na) abort();
        cmd->args = na;
        cmd->args_cap = ncap;
    }
    cmd->args[cmd->args_len++] = proc_dup_cstr(arg);
}

void baguio_cmd_env(uint64_t cmd_handle, baguio_bytes_t key, baguio_bytes_t val) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (!cmd) return;
    char *k = proc_dup_cstr(key);
    char *v = proc_dup_cstr(val);
    for (size_t i = 0; i < cmd->envs_len; i++) {
        if (strcmp(cmd->envs[i].key, k) == 0) {
            free(cmd->envs[i].val);
            cmd->envs[i].val = v;
            free(k);
            return;
        }
    }
    if (cmd->envs_len == cmd->envs_cap) {
        size_t ncap = cmd->envs_cap ? cmd->envs_cap * 2u : 8u;
        bg_env_kv_t *ne = (bg_env_kv_t *)realloc(cmd->envs, ncap * sizeof(bg_env_kv_t));
        if (!ne) abort();
        cmd->envs = ne;
        cmd->envs_cap = ncap;
    }
    cmd->envs[cmd->envs_len].key = k;
    cmd->envs[cmd->envs_len].val = v;
    cmd->envs_len++;
}

void baguio_cmd_env_clear(uint64_t cmd_handle) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (!cmd) return;
    for (size_t i = 0; i < cmd->envs_len; i++) {
        free(cmd->envs[i].key);
        free(cmd->envs[i].val);
    }
    cmd->envs_len = 0;
    cmd->env_clear = true;
}

void baguio_cmd_current_dir(uint64_t cmd_handle, baguio_bytes_t dir) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (!cmd) return;
    free(cmd->cwd);
    cmd->cwd = proc_dup_cstr(dir);
}

void baguio_cmd_stdin(uint64_t cmd_handle, int64_t cfg) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (cmd) cmd->stdin_cfg = cfg;
}

void baguio_cmd_stdout(uint64_t cmd_handle, int64_t cfg) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (cmd) cmd->stdout_cfg = cfg;
}

void baguio_cmd_stderr(uint64_t cmd_handle, int64_t cfg) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (cmd) cmd->stderr_cfg = cfg;
}

void baguio_cmd_kill_on_drop(uint64_t cmd_handle, bool enabled) {
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (cmd) cmd->kill_on_drop = enabled;
}

/* Build envp array in the parent BEFORE fork() so the child performs zero allocations. */
static char **proc_build_envp(const bg_cmd_t *cmd) {
    if (!cmd->env_clear && cmd->envs_len == 0) {
        return NULL; /* inherit parent's environ directly */
    }

    size_t base_count = 0;
    if (!cmd->env_clear && environ) {
        while (environ[base_count] != NULL) base_count++;
    }

    size_t max_entries = base_count + cmd->envs_len + 1u;
    char **envp = (char **)calloc(max_entries, sizeof(char *));
    if (!envp) abort();
    size_t out = 0;

    if (!cmd->env_clear && environ) {
        for (size_t i = 0; i < base_count; i++) {
            const char *entry = environ[i];
            const char *eq = strchr(entry, '=');
            size_t klen = eq ? (size_t)(eq - entry) : strlen(entry);
            bool overridden = false;
            for (size_t j = 0; j < cmd->envs_len; j++) {
                if (strlen(cmd->envs[j].key) == klen &&
                    memcmp(cmd->envs[j].key, entry, klen) == 0) {
                    overridden = true;
                    break;
                }
            }
            if (!overridden) {
                size_t elen = strlen(entry);
                char *cp = (char *)malloc(elen + 1u);
                if (!cp) abort();
                memcpy(cp, entry, elen + 1u);
                envp[out++] = cp;
            }
        }
    }

    for (size_t j = 0; j < cmd->envs_len; j++) {
        size_t klen = strlen(cmd->envs[j].key);
        size_t vlen = strlen(cmd->envs[j].val);
        char *kv = (char *)malloc(klen + 1u + vlen + 1u);
        if (!kv) abort();
        memcpy(kv, cmd->envs[j].key, klen);
        kv[klen] = '=';
        memcpy(kv + klen + 1u, cmd->envs[j].val, vlen + 1u);
        envp[out++] = kv;
    }

    envp[out] = NULL;
    return envp;
}

static void proc_free_envp(char **envp) {
    if (!envp) return;
    for (size_t i = 0; envp[i] != NULL; i++) free(envp[i]);
    free(envp);
}

/* ==========================================================================
 * Spawned Child (`bg_child_t`)
 * ========================================================================== */

typedef struct bg_child {
    bg_mutex_t mu;
    uint64_t   drv_handle;
    pid_t      pid;
    bool       kill_on_drop;
    bool       reaped;
    int64_t    exit_code;
    int64_t    term_signal;
    uint64_t   stdin_io_id;
    uint64_t   stdout_io_id;
    uint64_t   stderr_io_id;
    uint64_t   exit_io_id;
    uint64_t   sigchld_handle; /* non-zero only if SIGCHLD fallback used instead of pidfd */
} bg_child_t;

static void child_record_status_locked(bg_child_t *c, int wstatus) {
    c->reaped = true;
    if (WIFEXITED(wstatus)) {
        c->exit_code   = (int64_t)WEXITSTATUS(wstatus);
        c->term_signal = 0;
    } else if (WIFSIGNALED(wstatus)) {
        c->term_signal = (int64_t)WTERMSIG(wstatus);
        c->exit_code   = -c->term_signal;
    } else {
        c->exit_code   = -1;
        c->term_signal = 0;
    }
}

static void child_write_exec_err(int fd, int err) {
    ssize_t r = write(fd, &err, sizeof(err));
    (void)r;
}

uint64_t baguio_cmd_spawn(uint64_t drv_handle, uint64_t cmd_handle,
                          baguio_child_info_t *info_out) {
    if (info_out) memset(info_out, 0, sizeof(*info_out));

    struct bg_io_driver *drv = (struct bg_io_driver *)(uintptr_t)drv_handle;
    bg_cmd_t *cmd = (bg_cmd_t *)(uintptr_t)cmd_handle;
    if (!drv || !cmd || !cmd->program || cmd->program[0] == '\0') return 0;

    pthread_once(&g_proc_sigpipe_once, proc_ignore_sigpipe);

    int in_pipe[2]  = { -1, -1 };
    int out_pipe[2] = { -1, -1 };
    int err_pipe[2] = { -1, -1 };
    int exc_pipe[2] = { -1, -1 };

    if (proc_create_pipe_cloexec(exc_pipe) < 0) return 0;

    if (cmd->stdin_cfg == BAGUIO_STDIO_PIPED && proc_create_pipe_cloexec(in_pipe) < 0) goto fail_pipes;
    if (cmd->stdout_cfg == BAGUIO_STDIO_PIPED && proc_create_pipe_cloexec(out_pipe) < 0) goto fail_pipes;
    if (cmd->stderr_cfg == BAGUIO_STDIO_PIPED && proc_create_pipe_cloexec(err_pipe) < 0) goto fail_pipes;

    /* Prepare argv and optional envp before fork() to avoid allocations in child. */
    char **argv = (char **)calloc(cmd->args_len + 2u, sizeof(char *));
    if (!argv) abort();
    argv[0] = cmd->program;
    for (size_t i = 0; i < cmd->args_len; i++) {
        argv[i + 1u] = cmd->args[i];
    }
    argv[cmd->args_len + 1u] = NULL;

    char **envp = proc_build_envp(cmd);

    pid_t pid = fork();
    if (pid < 0) {
        free(argv);
        proc_free_envp(envp);
        goto fail_pipes;
    }

    if (pid == 0) {
        /* ===== Child Process (async-signal-safe operations only) ===== */
        close(exc_pipe[0]);

        signal(SIGPIPE, SIG_DFL);
        bg_signal_reset_in_child();

        int devnull = -1;
        if (cmd->stdin_cfg == BAGUIO_STDIO_NULL ||
            cmd->stdout_cfg == BAGUIO_STDIO_NULL ||
            cmd->stderr_cfg == BAGUIO_STDIO_NULL) {
            devnull = open("/dev/null", O_RDWR);
            if (devnull < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
        }

        if (cmd->stdin_cfg == BAGUIO_STDIO_PIPED) {
            close(in_pipe[1]);
            if (dup2(in_pipe[0], STDIN_FILENO) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
            close(in_pipe[0]);
        } else if (cmd->stdin_cfg == BAGUIO_STDIO_NULL) {
            if (dup2(devnull, STDIN_FILENO) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
        }

        if (cmd->stdout_cfg == BAGUIO_STDIO_PIPED) {
            close(out_pipe[0]);
            if (dup2(out_pipe[1], STDOUT_FILENO) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
            close(out_pipe[1]);
        } else if (cmd->stdout_cfg == BAGUIO_STDIO_NULL) {
            if (dup2(devnull, STDOUT_FILENO) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
        }

        if (cmd->stderr_cfg == BAGUIO_STDIO_PIPED) {
            close(err_pipe[0]);
            if (dup2(err_pipe[1], STDERR_FILENO) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
            close(err_pipe[1]);
        } else if (cmd->stderr_cfg == BAGUIO_STDIO_NULL) {
            if (dup2(devnull, STDERR_FILENO) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
        }

        if (devnull >= 0 && devnull > STDERR_FILENO) {
            close(devnull);
        }

        if (cmd->cwd && cmd->cwd[0] != '\0') {
            if (chdir(cmd->cwd) < 0) {
                child_write_exec_err(exc_pipe[1], errno);
                _exit(127);
            }
        }

        if (envp) {
            environ = envp;
        }
        execvp(cmd->program, argv);
        child_write_exec_err(exc_pipe[1], errno);
        _exit(127);
    }

    /* ===== Parent Process ===== */
    free(argv);
    proc_free_envp(envp);

    close(exc_pipe[1]); exc_pipe[1] = -1;
    if (in_pipe[0]  >= 0) { close(in_pipe[0]);  in_pipe[0]  = -1; }
    if (out_pipe[1] >= 0) { close(out_pipe[1]); out_pipe[1] = -1; }
    if (err_pipe[1] >= 0) { close(err_pipe[1]); err_pipe[1] = -1; }

    /* Detect immediate chdir/execvp failure via CLOEXEC pipe. */
    int child_err = 0;
    ssize_t en;
    do {
        en = read(exc_pipe[0], &child_err, sizeof(child_err));
    } while (en < 0 && errno == EINTR);
    close(exc_pipe[0]); exc_pipe[0] = -1;

    if (en > 0) {
        int wst = 0;
        while (waitpid(pid, &wst, 0) < 0 && errno == EINTR) {}
        if (in_pipe[1]  >= 0) close(in_pipe[1]);
        if (out_pipe[0] >= 0) close(out_pipe[0]);
        if (err_pipe[0] >= 0) close(err_pipe[0]);
        return 0;
    }

    bg_child_t *c = (bg_child_t *)calloc(1, sizeof(bg_child_t));
    if (!c) abort();
    bg_mutex_init(&c->mu);
    c->drv_handle   = drv_handle;
    c->pid          = pid;
    c->kill_on_drop = cmd->kill_on_drop;

    if (in_pipe[1] >= 0) {
        c->stdin_io_id = bg_io_register_raw_fd(drv, in_pipe[1], BG_IO_INTEREST_WRITE,
                                               (uint32_t)BAGUIO_IO_WRITABLE);
        if (c->stdin_io_id == 0) close(in_pipe[1]);
    }
    if (out_pipe[0] >= 0) {
        c->stdout_io_id = bg_io_register_raw_fd(drv, out_pipe[0], BG_IO_INTEREST_READ, 0);
        if (c->stdout_io_id == 0) close(out_pipe[0]);
    }
    if (err_pipe[0] >= 0) {
        c->stderr_io_id = bg_io_register_raw_fd(drv, err_pipe[0], BG_IO_INTEREST_READ, 0);
        if (c->stderr_io_id == 0) close(err_pipe[0]);
    }

    /* Register race-free async child exit notification FD into the I/O reactor. */
    int pfd = -1;
#if defined(__linux__) && defined(SYS_pidfd_open)
    pfd = (int)syscall(SYS_pidfd_open, pid, 0);
#endif
    if (pfd >= 0) {
        c->exit_io_id = bg_io_register_raw_fd(drv, pfd, BG_IO_INTEREST_READ, 0);
        if (c->exit_io_id == 0) {
            close(pfd);
        }
    }
    if (c->exit_io_id == 0) {
        /* Fallback for macOS/BSD or older Linux without pidfd_open: SIGCHLD self-pipe. */
        uint64_t exit_io = 0;
        c->sigchld_handle = baguio_signal_subscribe(drv_handle, BAGUIO_SIG_CHLD, &exit_io);
        c->exit_io_id     = exit_io;
        /* Check if child already exited before SIGCHLD subscription took effect. */
        int wst = 0;
        pid_t r = waitpid(pid, &wst, WNOHANG);
        if (r == pid) {
            child_record_status_locked(c, wst);
        }
    }

    if (info_out) {
        info_out->pid          = (int64_t)c->pid;
        info_out->stdin_io_id  = c->stdin_io_id;
        info_out->stdout_io_id = c->stdout_io_id;
        info_out->stderr_io_id = c->stderr_io_id;
        info_out->exit_io_id   = c->exit_io_id;
    }
    return (uint64_t)(uintptr_t)c;

fail_pipes:
    if (exc_pipe[0] >= 0) close(exc_pipe[0]);
    if (exc_pipe[1] >= 0) close(exc_pipe[1]);
    if (in_pipe[0]  >= 0) close(in_pipe[0]);
    if (in_pipe[1]  >= 0) close(in_pipe[1]);
    if (out_pipe[0] >= 0) close(out_pipe[0]);
    if (out_pipe[1] >= 0) close(out_pipe[1]);
    if (err_pipe[0] >= 0) close(err_pipe[0]);
    if (err_pipe[1] >= 0) close(err_pipe[1]);
    return 0;
}

bool baguio_child_try_wait(uint64_t child_handle, int64_t *code_out, int64_t *signal_out) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) {
        if (code_out) *code_out = -1;
        if (signal_out) *signal_out = 0;
        return true;
    }

    if (c->sigchld_handle != 0) {
        /* Drain coalesced SIGCHLD tokens to re-arm edge-triggered readiness. */
        (void)baguio_signal_try_recv(c->sigchld_handle);
    }

    bg_mutex_lock(&c->mu);
    if (!c->reaped) {
        int wst = 0;
        pid_t r;
        do {
            r = waitpid(c->pid, &wst, WNOHANG);
        } while (r < 0 && errno == EINTR);
        if (r == c->pid) {
            child_record_status_locked(c, wst);
        } else if (r < 0 && errno == ECHILD) {
            c->reaped      = true;
            c->exit_code   = -1;
            c->term_signal = 0;
        }
    }
    bool done = c->reaped;
    int64_t code = c->exit_code;
    int64_t sig  = c->term_signal;
    bg_mutex_unlock(&c->mu);

    if (code_out)   *code_out   = code;
    if (signal_out) *signal_out = sig;
    return done;
}

bool baguio_child_kill(uint64_t child_handle) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) return false;
    bg_mutex_lock(&c->mu);
    bool ok = false;
    if (!c->reaped && c->pid > 0) {
        ok = (kill(c->pid, SIGKILL) == 0);
    }
    bg_mutex_unlock(&c->mu);
    return ok;
}

bool baguio_child_signal(uint64_t child_handle, int64_t sig_kind) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) return false;
    int os_sig = 0;
    switch (sig_kind) {
        case BAGUIO_SIG_INT:  os_sig = SIGINT;  break;
        case BAGUIO_SIG_TERM: os_sig = SIGTERM; break;
        case BAGUIO_SIG_HUP:  os_sig = SIGHUP;  break;
        case BAGUIO_SIG_USR1: os_sig = SIGUSR1; break;
        case BAGUIO_SIG_USR2: os_sig = SIGUSR2; break;
        case BAGUIO_SIG_ALRM: os_sig = SIGALRM; break;
        default: return false;
    }
    bg_mutex_lock(&c->mu);
    bool ok = false;
    if (!c->reaped && c->pid > 0) {
        ok = (kill(c->pid, os_sig) == 0);
    }
    bg_mutex_unlock(&c->mu);
    return ok;
}

void baguio_child_close_stdin(uint64_t child_handle) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) return;
    bg_mutex_lock(&c->mu);
    uint64_t id = c->stdin_io_id;
    c->stdin_io_id = 0;
    bg_mutex_unlock(&c->mu);
    if (id != 0) baguio_io_close(c->drv_handle, id);
}

void baguio_child_close_stdout(uint64_t child_handle) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) return;
    bg_mutex_lock(&c->mu);
    uint64_t id = c->stdout_io_id;
    c->stdout_io_id = 0;
    bg_mutex_unlock(&c->mu);
    if (id != 0) baguio_io_close(c->drv_handle, id);
}

void baguio_child_close_stderr(uint64_t child_handle) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) return;
    bg_mutex_lock(&c->mu);
    uint64_t id = c->stderr_io_id;
    c->stderr_io_id = 0;
    bg_mutex_unlock(&c->mu);
    if (id != 0) baguio_io_close(c->drv_handle, id);
}

void baguio_child_close(uint64_t child_handle) {
    bg_child_t *c = (bg_child_t *)(uintptr_t)child_handle;
    if (!c) return;

    bg_mutex_lock(&c->mu);
    bool need_kill_reap = (!c->reaped && c->kill_on_drop && c->pid > 0);
    bool try_reap       = (!c->reaped && !c->kill_on_drop && c->pid > 0);
    pid_t pid           = c->pid;
    uint64_t in_id      = c->stdin_io_id;    c->stdin_io_id  = 0;
    uint64_t out_id     = c->stdout_io_id;   c->stdout_io_id = 0;
    uint64_t err_id     = c->stderr_io_id;   c->stderr_io_id = 0;
    uint64_t exit_id    = c->exit_io_id;     c->exit_io_id   = 0;
    uint64_t sigchld    = c->sigchld_handle; c->sigchld_handle = 0;
    uint64_t drv_h      = c->drv_handle;
    bg_mutex_unlock(&c->mu);

    if (need_kill_reap) {
        (void)kill(pid, SIGKILL);
        int wst = 0;
        while (waitpid(pid, &wst, 0) < 0 && errno == EINTR) {}
    } else if (try_reap) {
        int wst = 0;
        (void)waitpid(pid, &wst, WNOHANG);
    }

    if (in_id  != 0) baguio_io_close(drv_h, in_id);
    if (out_id != 0) baguio_io_close(drv_h, out_id);
    if (err_id != 0) baguio_io_close(drv_h, err_id);
    if (sigchld != 0) {
        baguio_signal_close(sigchld);
    } else if (exit_id != 0) {
        baguio_io_close(drv_h, exit_id);
    }

    bg_mutex_destroy(&c->mu);
    free(c);
}

#else /* _WIN32 — CreateProcessA subprocess backend */

typedef struct {
    char *program;
    char *cmdline;
    char *cwd;
    bool  kill_on_drop;
} bg_win_cmd_t;

typedef struct {
    HANDLE h_proc;
    DWORD  pid;
    bool   kill_on_drop;
    bool   reaped;
} bg_win_child_t;

static char *wproc_dup(baguio_bytes_t b) {
    size_t n = (b.data && b.len > 0) ? (size_t)b.len : 0u;
    char *s = (char *)malloc(n + 1u);
    if (!s) abort();
    if (n > 0u) memcpy(s, b.data, n);
    s[n] = '\0';
    return s;
}

uint64_t baguio_cmd_create(baguio_bytes_t program) {
    bg_win_cmd_t *c = (bg_win_cmd_t *)calloc(1, sizeof(*c));
    c->program = wproc_dup(program);
    c->cmdline = wproc_dup(program);
    return (uint64_t)(uintptr_t)c;
}
void baguio_cmd_destroy(uint64_t h) {
    bg_win_cmd_t *c = (bg_win_cmd_t *)(uintptr_t)h;
    if (!c) return;
    free(c->program); free(c->cmdline); free(c->cwd); free(c);
}
void baguio_cmd_arg(uint64_t h, baguio_bytes_t arg) {
    bg_win_cmd_t *c = (bg_win_cmd_t *)(uintptr_t)h;
    if (!c) return;
    char *a = wproc_dup(arg);
    size_t n = strlen(c->cmdline) + strlen(a) + 4u;
    char *buf = (char *)malloc(n);
    snprintf(buf, n, "%s \"%s\"", c->cmdline, a);
    free(a); free(c->cmdline); c->cmdline = buf;
}
void baguio_cmd_env(uint64_t h, baguio_bytes_t k, baguio_bytes_t v) { (void)h;(void)k;(void)v; }
void baguio_cmd_env_clear(uint64_t h) { (void)h; }
void baguio_cmd_current_dir(uint64_t h, baguio_bytes_t d) {
    bg_win_cmd_t *c = (bg_win_cmd_t *)(uintptr_t)h;
    if (!c) return;
    free(c->cwd); c->cwd = wproc_dup(d);
}
void baguio_cmd_stdin(uint64_t h, int64_t cfg)  { (void)h;(void)cfg; }
void baguio_cmd_stdout(uint64_t h, int64_t cfg) { (void)h;(void)cfg; }
void baguio_cmd_stderr(uint64_t h, int64_t cfg) { (void)h;(void)cfg; }
void baguio_cmd_kill_on_drop(uint64_t h, bool e) {
    bg_win_cmd_t *c = (bg_win_cmd_t *)(uintptr_t)h;
    if (c) c->kill_on_drop = e;
}

uint64_t baguio_cmd_spawn(uint64_t drv_handle, uint64_t cmd_handle, baguio_child_info_t *info_out) {
    (void)drv_handle;
    if (info_out) memset(info_out, 0, sizeof(*info_out));
    bg_win_cmd_t *c = (bg_win_cmd_t *)(uintptr_t)cmd_handle;
    if (!c) return 0;
    STARTUPINFOA si;
    PROCESS_INFORMATION pi;
    memset(&si, 0, sizeof(si)); si.cb = sizeof(si);
    memset(&pi, 0, sizeof(pi));
    if (!CreateProcessA(NULL, c->cmdline, NULL, NULL, FALSE, 0, NULL, c->cwd, &si, &pi)) {
        return 0;
    }
    CloseHandle(pi.hThread);
    bg_win_child_t *ch = (bg_win_child_t *)calloc(1, sizeof(*ch));
    ch->h_proc = pi.hProcess;
    ch->pid    = pi.dwProcessId;
    ch->kill_on_drop = c->kill_on_drop;
    if (info_out) info_out->pid = (int64_t)pi.dwProcessId;
    return (uint64_t)(uintptr_t)ch;
}

bool baguio_child_try_wait(uint64_t h, int64_t *code_out, int64_t *signal_out) {
    bg_win_child_t *ch = (bg_win_child_t *)(uintptr_t)h;
    if (!ch || !ch->h_proc) return false;
    if (WaitForSingleObject(ch->h_proc, 0) != WAIT_OBJECT_0) return false;
    DWORD code = 0;
    GetExitCodeProcess(ch->h_proc, &code);
    ch->reaped = true;
    if (code_out) *code_out = (int64_t)code;
    if (signal_out) *signal_out = 0;
    return true;
}
bool baguio_child_kill(uint64_t h) {
    bg_win_child_t *ch = (bg_win_child_t *)(uintptr_t)h;
    return (ch && ch->h_proc) ? (TerminateProcess(ch->h_proc, 1) != 0) : false;
}
bool baguio_child_signal(uint64_t h, int64_t k) { (void)k; return baguio_child_kill(h); }
void baguio_child_close_stdin(uint64_t h)  { (void)h; }
void baguio_child_close_stdout(uint64_t h) { (void)h; }
void baguio_child_close_stderr(uint64_t h) { (void)h; }
void baguio_child_close(uint64_t h) {
    bg_win_child_t *ch = (bg_win_child_t *)(uintptr_t)h;
    if (!ch) return;
    if (!ch->reaped && ch->kill_on_drop && ch->h_proc) {
        TerminateProcess(ch->h_proc, 1);
        WaitForSingleObject(ch->h_proc, INFINITE);
    }
    if (ch->h_proc) CloseHandle(ch->h_proc);
    free(ch);
}

#endif /* !_WIN32 */
