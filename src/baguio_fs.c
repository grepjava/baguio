/* baguio_fs.c — Async filesystem operations (mirroring tokio::fs) built on
 * Phase 2's native C blocking thread pool (`baguio_spawn_blocking_native`).
 *
 * Every operation offloads synchronous disk/metadata syscalls onto the dedicated
 * OS blocking pool and returns a standard `JoinHandle` task_id that integrates
 * seamlessly with Runtime (`watch_join`), CoroRuntime (`Wait.Join`), and
 * multi-branch `Select` (`on_join`), ensuring async worker threads never block
 * on disk I/O.
 */

#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE
#endif
#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif

#include "baguio_internal.h"

#ifndef _WIN32

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

/* ==========================================================================
 * Helpers
 * ========================================================================== */

static char *fs_dup_cstr(baguio_bytes_t b) {
    size_t len = (b.data && b.len > 0) ? (size_t)b.len : 0u;
    char *s = (char *)malloc(len + 1u);
    if (!s) abort();
    if (len > 0u) memcpy(s, b.data, len);
    s[len] = '\0';
    return s;
}

static int64_t fs_err(int err) {
    return (err > 0) ? -(int64_t)err : -1;
}

static void fs_fill_metadata(const struct stat *st, baguio_fs_metadata_t *out) {
    memset(out, 0, sizeof(*out));
    out->size        = (int64_t)st->st_size;
#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
    out->modified_ns = (int64_t)st->st_mtimespec.tv_sec * 1000000000LL +
                       (int64_t)st->st_mtimespec.tv_nsec;
#else
    out->modified_ns = (int64_t)st->st_mtim.tv_sec * 1000000000LL +
                       (int64_t)st->st_mtim.tv_nsec;
#endif
    out->permissions = (int64_t)(st->st_mode & 07777);
    out->is_file     = S_ISREG(st->st_mode) ? 1 : 0;
    out->is_dir      = S_ISDIR(st->st_mode) ? 1 : 0;
    out->exists      = 1;
}

static int fs_mkdir_p_impl(const char *path) {
    if (!path || path[0] == '\0') {
        errno = EINVAL;
        return -1;
    }
    size_t len = strlen(path);
    if (len == 0u || len >= 65536u) {
        errno = ENAMETOOLONG;
        return -1;
    }
    size_t end = 0u;
    for (size_t i = 0u; i < len; i++) {
        if (path[i] != '/') {
            end = i + 1u;
        }
    }
    if (end == 0u) end = 1u;
    char *tmp = (char *)malloc(end + 1u);
    if (!tmp) abort();
    memcpy(tmp, path, end);
    tmp[end] = '\0';
    len = end;

    for (size_t i = 1u; i < len; i++) {
        if (tmp[i] == '/') {
            tmp[i] = '\0';
            if (mkdir(tmp, 0755) < 0 && errno != EEXIST) {
                int saved = errno;
                free(tmp);
                errno = saved;
                return -1;
            }
            tmp[i] = '/';
        }
    }
    if (mkdir(tmp, 0755) < 0) {
        if (errno == EEXIST) {
            struct stat st;
            if (stat(tmp, &st) == 0 && S_ISDIR(st.st_mode)) {
                free(tmp);
                return 0;
            }
            free(tmp);
            errno = EEXIST;
            return -1;
        }
        int saved = errno;
        free(tmp);
        errno = saved;
        return -1;
    }
    free(tmp);
    return 0;
}

static int fs_remove_dir_all_impl(const char *path) {
    struct stat st;
    if (lstat(path, &st) < 0) {
        return -1;
    }
    if (!S_ISDIR(st.st_mode)) {
        return unlink(path);
    }

    DIR *dir = opendir(path);
    if (!dir) return -1;

    int rc = 0;
    struct dirent *ent;
    size_t base_len = strlen(path);
    while ((ent = readdir(dir)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) {
            continue;
        }
        size_t name_len = strlen(ent->d_name);
        char *child = (char *)malloc(base_len + 1u + name_len + 1u);
        if (!child) abort();
        memcpy(child, path, base_len);
        child[base_len] = '/';
        memcpy(child + base_len + 1u, ent->d_name, name_len + 1u);

        if (fs_remove_dir_all_impl(child) < 0) {
            rc = -1;
        }
        free(child);
        if (rc < 0) break;
    }
    int saved = errno;
    closedir(dir);
    if (rc < 0) {
        errno = saved;
        return -1;
    }
    return rmdir(path);
}

/* ==========================================================================
 * Handle-Based Async File (`bg_file_t`)
 * ========================================================================== */

typedef struct bg_file {
    bg_mutex_t      mu;
    int             fd;
    bool            closed;
    _Atomic int64_t refs;
} bg_file_t;

static bg_file_t *bg_file_create(int fd) {
    bg_file_t *f = (bg_file_t *)calloc(1, sizeof(bg_file_t));
    if (!f) abort();
    bg_mutex_init(&f->mu);
    f->fd     = fd;
    f->closed = false;
    atomic_init(&f->refs, 1);
    return f;
}

static void bg_file_ref(bg_file_t *f) {
    if (f) atomic_fetch_add_explicit(&f->refs, 1, memory_order_relaxed);
}

static void bg_file_unref(bg_file_t *f) {
    if (!f) return;
    if (atomic_fetch_sub_explicit(&f->refs, 1, memory_order_acq_rel) == 1) {
        if (!f->closed && f->fd >= 0) {
            close(f->fd);
            f->fd = -1;
            f->closed = true;
        }
        bg_mutex_destroy(&f->mu);
        free(f);
    }
}

/* ==========================================================================
 * Blocking Job Structs & Native Workers
 * ========================================================================== */

typedef struct {
    char    *path1;
    char    *path2;
    uint8_t *data;
    int64_t  data_len;
    int64_t  i64_arg0;
    int64_t  i64_arg1;
    bg_file_t *file;
} bg_fs_job_t;

static void fs_job_free(bg_fs_job_t *j) {
    if (!j) return;
    free(j->path1);
    free(j->path2);
    free(j->data);
    if (j->file) bg_file_unref(j->file);
    free(j);
}

static uint64_t fs_submit_job(uint64_t rt_handle, int64_t from_worker,
                              baguio_blocking_fn_t fn, bg_fs_job_t *job) {
    uint64_t tid = baguio_spawn_blocking_native(rt_handle, from_worker, fn, job);
    if (tid == 0) {
        fs_job_free(job);
    }
    return tid;
}

/* --- One-shot: fs_read --- */
static void fs_read_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int fd = open(j->path1, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(errno), NULL, 0);
        fs_job_free(j);
        return;
    }

    struct stat st;
    size_t cap = 4096u;
    if (fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size > 0) {
        cap = (size_t)st.st_size + 1u;
    }

    uint8_t *buf = (uint8_t *)malloc(cap);
    if (!buf) abort();
    size_t len = 0u;
    int saved_err = 0;

    for (;;) {
        if (len == cap) {
            cap *= 2u;
            uint8_t *nb = (uint8_t *)realloc(buf, cap);
            if (!nb) abort();
            buf = nb;
        }
        ssize_t n = read(fd, buf + len, cap - len);
        if (n > 0) {
            len += (size_t)n;
        } else if (n == 0) {
            break;
        } else if (errno == EINTR) {
            continue;
        } else {
            saved_err = errno;
            break;
        }
    }
    close(fd);

    if (saved_err != 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved_err), NULL, 0);
    } else {
        bg_rt_complete_task_both(rt_handle, -1, task_id, (int64_t)len, buf, (int64_t)len);
    }
    free(buf);
    fs_job_free(j);
}

/* --- One-shot: fs_write --- */
static void fs_write_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int fd = open(j->path1, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(errno), NULL, 0);
        fs_job_free(j);
        return;
    }

    int64_t written = 0;
    int saved_err = 0;
    while (written < j->data_len) {
        ssize_t n = write(fd, j->data + written, (size_t)(j->data_len - written));
        if (n > 0) {
            written += (int64_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            saved_err = (n < 0) ? errno : EIO;
            break;
        }
    }
    if (close(fd) < 0 && saved_err == 0) {
        saved_err = errno;
    }

    if (saved_err != 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved_err), NULL, 0);
    } else {
        bg_rt_complete_task_both(rt_handle, -1, task_id, written, NULL, 0);
    }
    fs_job_free(j);
}

/* --- One-shot: fs_copy --- */
static void fs_copy_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int src = open(j->path1, O_RDONLY | O_CLOEXEC);
    if (src < 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(errno), NULL, 0);
        fs_job_free(j);
        return;
    }

    struct stat st;
    mode_t mode = 0644;
    if (fstat(src, &st) == 0) {
        mode = st.st_mode & 0777;
    }

    int dst = open(j->path2, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, mode);
    if (dst < 0) {
        int saved = errno;
        close(src);
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved), NULL, 0);
        fs_job_free(j);
        return;
    }

    uint8_t buf[65536];
    int64_t total = 0;
    int saved_err = 0;

    for (;;) {
        ssize_t n = read(src, buf, sizeof(buf));
        if (n > 0) {
            ssize_t off = 0;
            while (off < n) {
                ssize_t w = write(dst, buf + off, (size_t)(n - off));
                if (w > 0) {
                    off += w;
                    total += (int64_t)w;
                } else if (w < 0 && errno == EINTR) {
                    continue;
                } else {
                    saved_err = (w < 0) ? errno : EIO;
                    break;
                }
            }
            if (saved_err != 0) break;
        } else if (n == 0) {
            break;
        } else if (errno == EINTR) {
            continue;
        } else {
            saved_err = errno;
            break;
        }
    }

    close(src);
    if (close(dst) < 0 && saved_err == 0) {
        saved_err = errno;
    }

    if (saved_err != 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved_err), NULL, 0);
    } else {
        bg_rt_complete_task_both(rt_handle, -1, task_id, total, NULL, 0);
    }
    fs_job_free(j);
}

/* --- One-shot: fs_rename --- */
static void fs_rename_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int64_t res = (rename(j->path1, j->path2) == 0) ? 0 : fs_err(errno);
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- One-shot: fs_remove_file --- */
static void fs_remove_file_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int64_t res = (unlink(j->path1) == 0) ? 0 : fs_err(errno);
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- One-shot: fs_remove_dir --- */
static void fs_remove_dir_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int64_t res = (rmdir(j->path1) == 0) ? 0 : fs_err(errno);
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- One-shot: fs_remove_dir_all --- */
static void fs_remove_dir_all_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int64_t res = (fs_remove_dir_all_impl(j->path1) == 0) ? 0 : fs_err(errno);
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- One-shot: fs_create_dir --- */
static void fs_create_dir_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int64_t res = (mkdir(j->path1, 0755) == 0) ? 0 : fs_err(errno);
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- One-shot: fs_create_dir_all --- */
static void fs_create_dir_all_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int64_t res = (fs_mkdir_p_impl(j->path1) == 0) ? 0 : fs_err(errno);
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- One-shot: fs_metadata --- */
static void fs_metadata_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    struct stat st;
    if (stat(j->path1, &st) < 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(errno), NULL, 0);
        fs_job_free(j);
        return;
    }
    baguio_fs_metadata_t meta;
    fs_fill_metadata(&st, &meta);
    bg_rt_complete_task_both(rt_handle, -1, task_id, 0,
                             (const uint8_t *)&meta, (int64_t)sizeof(meta));
    fs_job_free(j);
}

/* --- One-shot: fs_read_dir --- */
static void fs_read_dir_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    DIR *dir = opendir(j->path1);
    if (!dir) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(errno), NULL, 0);
        fs_job_free(j);
        return;
    }

    size_t cap = 512u;
    size_t len = 0u;
    uint8_t *buf = (uint8_t *)malloc(cap);
    if (!buf) abort();
    int64_t count = 0;
    size_t base_len = strlen(j->path1);

    struct dirent *ent;
    while ((ent = readdir(dir)) != NULL) {
        if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) {
            continue;
        }
        uint8_t kind = 0;
#ifdef DT_REG
        if (ent->d_type == DT_REG) kind = 1;
        else if (ent->d_type == DT_DIR) kind = 2;
#endif
        if (kind == 0) {
            size_t nlen = strlen(ent->d_name);
            char *full = (char *)malloc(base_len + 1u + nlen + 1u);
            if (!full) abort();
            memcpy(full, j->path1, base_len);
            full[base_len] = '/';
            memcpy(full + base_len + 1u, ent->d_name, nlen + 1u);
            struct stat st;
            if (lstat(full, &st) == 0) {
                if (S_ISREG(st.st_mode)) kind = 1;
                else if (S_ISDIR(st.st_mode)) kind = 2;
            }
            free(full);
        }

        uint32_t nlen = (uint32_t)strlen(ent->d_name);
        size_t need = len + 5u + (size_t)nlen;
        if (need > cap) {
            while (cap < need) cap *= 2u;
            uint8_t *nb = (uint8_t *)realloc(buf, cap);
            if (!nb) abort();
            buf = nb;
        }
        buf[len++] = kind;
        buf[len++] = (uint8_t)(nlen & 0xFFu);
        buf[len++] = (uint8_t)((nlen >> 8) & 0xFFu);
        buf[len++] = (uint8_t)((nlen >> 16) & 0xFFu);
        buf[len++] = (uint8_t)((nlen >> 24) & 0xFFu);
        memcpy(buf + len, ent->d_name, nlen);
        len += nlen;
        count++;
    }
    closedir(dir);

    bg_rt_complete_task_both(rt_handle, -1, task_id, count, buf, (int64_t)len);
    free(buf);
    fs_job_free(j);
}

/* --- Handle-based: fs_open --- */
static void fs_open_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    int flags = O_CLOEXEC;
    mode_t mode = 0644;
    switch (j->i64_arg0) {
        case BAGUIO_FS_OPEN_READ:   flags |= O_RDONLY; break;
        case BAGUIO_FS_OPEN_CREATE: flags |= O_WRONLY | O_CREAT | O_TRUNC; break;
        case BAGUIO_FS_OPEN_RW:     flags |= O_RDWR | O_CREAT; break;
        case BAGUIO_FS_OPEN_APPEND: flags |= O_WRONLY | O_CREAT | O_APPEND; break;
        default:                    flags |= O_RDONLY; break;
    }

    int fd = open(j->path1, flags, mode);
    if (fd < 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(errno), NULL, 0);
        fs_job_free(j);
        return;
    }

    bg_file_t *f = bg_file_create(fd);
    uint64_t handle = (uint64_t)(uintptr_t)f;
    bg_rt_complete_task_both(rt_handle, -1, task_id, 0,
                             (const uint8_t *)&handle, (int64_t)sizeof(handle));
    fs_job_free(j);
}

/* --- Handle-based: fs_file_read --- */
static void fs_file_read_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    bg_file_t *f = j->file;
    int64_t max_bytes = j->i64_arg0;
    if (!f || max_bytes <= 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, f ? 0 : fs_err(EBADF), NULL, 0);
        fs_job_free(j);
        return;
    }

    uint8_t *buf = (uint8_t *)malloc((size_t)max_bytes);
    if (!buf) abort();

    bg_mutex_lock(&f->mu);
    ssize_t n = -1;
    int saved_err = 0;
    if (f->closed || f->fd < 0) {
        saved_err = EBADF;
    } else {
        for (;;) {
            n = read(f->fd, buf, (size_t)max_bytes);
            if (n < 0 && errno == EINTR) continue;
            if (n < 0) saved_err = errno;
            break;
        }
    }
    bg_mutex_unlock(&f->mu);

    if (saved_err != 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved_err), NULL, 0);
    } else {
        bg_rt_complete_task_both(rt_handle, -1, task_id, (int64_t)n, buf, (int64_t)n);
    }
    free(buf);
    fs_job_free(j);
}

/* --- Handle-based: fs_file_write --- */
static void fs_file_write_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    bg_file_t *f = j->file;
    if (!f) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(EBADF), NULL, 0);
        fs_job_free(j);
        return;
    }

    bg_mutex_lock(&f->mu);
    int64_t written = 0;
    int saved_err = 0;
    if (f->closed || f->fd < 0) {
        saved_err = EBADF;
    } else {
        while (written < j->data_len) {
            ssize_t n = write(f->fd, j->data + written, (size_t)(j->data_len - written));
            if (n > 0) {
                written += (int64_t)n;
            } else if (n < 0 && errno == EINTR) {
                continue;
            } else {
                saved_err = (n < 0) ? errno : EIO;
                break;
            }
        }
    }
    bg_mutex_unlock(&f->mu);

    if (saved_err != 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved_err), NULL, 0);
    } else {
        bg_rt_complete_task_both(rt_handle, -1, task_id, written, NULL, 0);
    }
    fs_job_free(j);
}

/* --- Handle-based: fs_file_seek --- */
static void fs_file_seek_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    bg_file_t *f = j->file;
    if (!f) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(EBADF), NULL, 0);
        fs_job_free(j);
        return;
    }

    int whence = SEEK_SET;
    if (j->i64_arg1 == BAGUIO_SEEK_CURRENT) whence = SEEK_CUR;
    else if (j->i64_arg1 == BAGUIO_SEEK_END) whence = SEEK_END;

    bg_mutex_lock(&f->mu);
    int64_t res = 0;
    if (f->closed || f->fd < 0) {
        res = fs_err(EBADF);
    } else {
        off_t pos = lseek(f->fd, (off_t)j->i64_arg0, whence);
        res = (pos >= 0) ? (int64_t)pos : fs_err(errno);
    }
    bg_mutex_unlock(&f->mu);

    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- Handle-based: fs_file_sync (all or data) --- */
static void fs_file_sync_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    bg_file_t *f = j->file;
    if (!f) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(EBADF), NULL, 0);
        fs_job_free(j);
        return;
    }

    bg_mutex_lock(&f->mu);
    int64_t res = 0;
    if (f->closed || f->fd < 0) {
        res = fs_err(EBADF);
    } else {
        int rc;
#if defined(__linux__)
        rc = (j->i64_arg0 != 0) ? fdatasync(f->fd) : fsync(f->fd);
#else
        (void)j->i64_arg0;
        rc = fsync(f->fd);
#endif
        res = (rc == 0) ? 0 : fs_err(errno);
    }
    bg_mutex_unlock(&f->mu);

    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j);
}

/* --- Handle-based: fs_file_metadata --- */
static void fs_file_metadata_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    bg_file_t *f = j->file;
    if (!f) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(EBADF), NULL, 0);
        fs_job_free(j);
        return;
    }

    struct stat st;
    bg_mutex_lock(&f->mu);
    int rc = -1;
    int saved_err = 0;
    if (f->closed || f->fd < 0) {
        saved_err = EBADF;
    } else {
        rc = fstat(f->fd, &st);
        if (rc < 0) saved_err = errno;
    }
    bg_mutex_unlock(&f->mu);

    if (rc < 0) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, fs_err(saved_err), NULL, 0);
    } else {
        baguio_fs_metadata_t meta;
        fs_fill_metadata(&st, &meta);
        bg_rt_complete_task_both(rt_handle, -1, task_id, 0,
                                 (const uint8_t *)&meta, (int64_t)sizeof(meta));
    }
    fs_job_free(j);
}

/* --- Handle-based: fs_file_close --- */
static void fs_file_close_fn(uint64_t rt_handle, uint64_t task_id, void *user_ctx) {
    bg_fs_job_t *j = (bg_fs_job_t *)user_ctx;
    bg_file_t *f = j->file;
    if (!f) {
        bg_rt_complete_task_both(rt_handle, -1, task_id, 0, NULL, 0);
        fs_job_free(j);
        return;
    }

    int64_t res = 0;
    bool drop_user_ref = false;
    bg_mutex_lock(&f->mu);
    if (!f->closed) {
        f->closed = true;
        drop_user_ref = true;
        if (f->fd >= 0) {
            if (close(f->fd) < 0) res = fs_err(errno);
            f->fd = -1;
        }
    }
    bg_mutex_unlock(&f->mu);

    if (drop_user_ref) {
        bg_file_unref(f); /* release caller's handle ref */
    }
    bg_rt_complete_task_both(rt_handle, -1, task_id, res, NULL, 0);
    fs_job_free(j); /* release job's ref */
}

/* ==========================================================================
 * Public C API
 * ========================================================================== */

uint64_t baguio_fs_read(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_read_fn, j);
}

uint64_t baguio_fs_write(uint64_t rt_handle, int64_t from_worker,
                         baguio_bytes_t path, baguio_bytes_t data) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    if (data.data && data.len > 0) {
        j->data = (uint8_t *)malloc((size_t)data.len);
        if (!j->data) abort();
        memcpy(j->data, data.data, (size_t)data.len);
        j->data_len = data.len;
    }
    return fs_submit_job(rt_handle, from_worker, fs_write_fn, j);
}

uint64_t baguio_fs_copy(uint64_t rt_handle, int64_t from_worker,
                        baguio_bytes_t from_path, baguio_bytes_t to_path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(from_path);
    j->path2 = fs_dup_cstr(to_path);
    return fs_submit_job(rt_handle, from_worker, fs_copy_fn, j);
}

uint64_t baguio_fs_rename(uint64_t rt_handle, int64_t from_worker,
                          baguio_bytes_t from_path, baguio_bytes_t to_path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(from_path);
    j->path2 = fs_dup_cstr(to_path);
    return fs_submit_job(rt_handle, from_worker, fs_rename_fn, j);
}

uint64_t baguio_fs_remove_file(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_remove_file_fn, j);
}

uint64_t baguio_fs_remove_dir(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_remove_dir_fn, j);
}

uint64_t baguio_fs_remove_dir_all(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_remove_dir_all_fn, j);
}

uint64_t baguio_fs_create_dir(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_create_dir_fn, j);
}

uint64_t baguio_fs_create_dir_all(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_create_dir_all_fn, j);
}

uint64_t baguio_fs_metadata(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_metadata_fn, j);
}

uint64_t baguio_fs_read_dir(uint64_t rt_handle, int64_t from_worker, baguio_bytes_t path) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1 = fs_dup_cstr(path);
    return fs_submit_job(rt_handle, from_worker, fs_read_dir_fn, j);
}

uint64_t baguio_fs_open(uint64_t rt_handle, int64_t from_worker,
                        baguio_bytes_t path, int64_t mode) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->path1    = fs_dup_cstr(path);
    j->i64_arg0 = mode;
    return fs_submit_job(rt_handle, from_worker, fs_open_fn, j);
}

uint64_t baguio_fs_file_read(uint64_t rt_handle, int64_t from_worker,
                             uint64_t file_handle, int64_t max_bytes) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->file     = (bg_file_t *)(uintptr_t)file_handle;
    j->i64_arg0 = max_bytes;
    bg_file_ref(j->file);
    return fs_submit_job(rt_handle, from_worker, fs_file_read_fn, j);
}

uint64_t baguio_fs_file_write(uint64_t rt_handle, int64_t from_worker,
                              uint64_t file_handle, baguio_bytes_t data) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->file = (bg_file_t *)(uintptr_t)file_handle;
    bg_file_ref(j->file);
    if (data.data && data.len > 0) {
        j->data = (uint8_t *)malloc((size_t)data.len);
        if (!j->data) abort();
        memcpy(j->data, data.data, (size_t)data.len);
        j->data_len = data.len;
    }
    return fs_submit_job(rt_handle, from_worker, fs_file_write_fn, j);
}

uint64_t baguio_fs_file_seek(uint64_t rt_handle, int64_t from_worker,
                             uint64_t file_handle, int64_t offset, int64_t whence) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->file     = (bg_file_t *)(uintptr_t)file_handle;
    j->i64_arg0 = offset;
    j->i64_arg1 = whence;
    bg_file_ref(j->file);
    return fs_submit_job(rt_handle, from_worker, fs_file_seek_fn, j);
}

uint64_t baguio_fs_file_sync(uint64_t rt_handle, int64_t from_worker,
                             uint64_t file_handle, bool data_only) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->file     = (bg_file_t *)(uintptr_t)file_handle;
    j->i64_arg0 = data_only ? 1 : 0;
    bg_file_ref(j->file);
    return fs_submit_job(rt_handle, from_worker, fs_file_sync_fn, j);
}

uint64_t baguio_fs_file_metadata(uint64_t rt_handle, int64_t from_worker, uint64_t file_handle) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->file = (bg_file_t *)(uintptr_t)file_handle;
    bg_file_ref(j->file);
    return fs_submit_job(rt_handle, from_worker, fs_file_metadata_fn, j);
}

uint64_t baguio_fs_file_close(uint64_t rt_handle, int64_t from_worker, uint64_t file_handle) {
    bg_fs_job_t *j = (bg_fs_job_t *)calloc(1, sizeof(bg_fs_job_t));
    if (!j) abort();
    j->file = (bg_file_t *)(uintptr_t)file_handle;
    bg_file_ref(j->file);
    return fs_submit_job(rt_handle, from_worker, fs_file_close_fn, j);
}

void baguio_fs_file_close_sync(uint64_t file_handle) {
    bg_file_t *f = (bg_file_t *)(uintptr_t)file_handle;
    if (!f) return;
    bool drop_user_ref = false;
    bg_mutex_lock(&f->mu);
    if (!f->closed) {
        f->closed = true;
        drop_user_ref = true;
        if (f->fd >= 0) {
            close(f->fd);
            f->fd = -1;
        }
    }
    bg_mutex_unlock(&f->mu);
    if (drop_user_ref) {
        bg_file_unref(f);
    }
}

/* ==========================================================================
 * JoinHandle Decoders (Wait/Extract + Release JoinHandle)
 * ========================================================================== */

static int64_t fs_take_both(uint64_t rt_handle, uint64_t task_id,
                            uint8_t *fixed_out, size_t fixed_len,
                            bool has_bytes_out, gs_rref bytes_out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) {
        baguio_task_release(rt_handle, task_id);
        return -ECANCELED;
    }

    uint32_t expected_gen = tid_gen(task_id);
    int64_t raw_val = -ECANCELED;

    bg_mutex_lock(&t->join_mu);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
            bg_mutex_unlock(&t->join_mu);
            baguio_task_release(rt_handle, task_id);
            return -ECANCELED;
        }
        uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (st & TASK_STATE_HOOKS_DONE) {
            if (st & TASK_STATE_COMPLETE) {
                raw_val = t->raw_result;
                if (raw_val >= 0) {
                    if (fixed_out && fixed_len > 0u) {
                        if ((size_t)t->result.len >= fixed_len) {
                            memcpy(fixed_out, bg_buf_ptr(&t->result), fixed_len);
                        } else {
                            raw_val = -EIO;
                        }
                    } else if (has_bytes_out && t->result.len > 0) {
                        gs_bld_append(bytes_out, bg_buf_ptr(&t->result), t->result.len);
                    }
                }
            } else {
                raw_val = -ECANCELED;
            }
            bg_mutex_unlock(&t->join_mu);
            baguio_task_release(rt_handle, task_id);
            return raw_val;
        }
        bg_cond_wait(&t->join_cv, &t->join_mu);
    }
}

int64_t baguio_fs_join_status(uint64_t rt_handle, uint64_t task_id) {
    gs_rref empty;
    memset(&empty, 0, sizeof(empty));
    return fs_take_both(rt_handle, task_id, NULL, 0, false, empty);
}

int64_t baguio_fs_join_bytes(uint64_t rt_handle, uint64_t task_id, gs_rref out) {
    return fs_take_both(rt_handle, task_id, NULL, 0, true, out);
}

int64_t baguio_fs_join_file(uint64_t rt_handle, uint64_t task_id, uint64_t *file_handle_out) {
    uint64_t fh = 0;
    gs_rref empty;
    memset(&empty, 0, sizeof(empty));
    int64_t st = fs_take_both(rt_handle, task_id, (uint8_t *)&fh, sizeof(fh), false, empty);
    if (file_handle_out) *file_handle_out = (st >= 0) ? fh : 0;
    return st;
}

int64_t baguio_fs_join_metadata(uint64_t rt_handle, uint64_t task_id,
                                baguio_fs_metadata_t *meta_out) {
    baguio_fs_metadata_t meta;
    memset(&meta, 0, sizeof(meta));
    gs_rref empty;
    memset(&empty, 0, sizeof(empty));
    int64_t st = fs_take_both(rt_handle, task_id, (uint8_t *)&meta, sizeof(meta), false, empty);
    if (meta_out) *meta_out = meta;
    return st;
}

#else /* _WIN32 — Win32 async filesystem offloaded to native blocking pool */

static char *fs_dup_cstr_w(baguio_bytes_t b) {
    size_t len = (b.data && b.len > 0) ? (size_t)b.len : 0u;
    char *s = (char *)malloc(len + 1u);
    if (!s) abort();
    if (len > 0u) memcpy(s, b.data, len);
    s[len] = '\0';
    return s;
}

typedef struct {
    char    *path;
    char    *path2;
    uint8_t *data;
    int64_t  len;
    int64_t  flags;
    int64_t  offset;
    int64_t  whence;
    int      fd;
} bg_wfs_req_t;

static void wfs_free(bg_wfs_req_t *r) {
    if (!r) return;
    free(r->path);
    free(r->path2);
    free(r->data);
    free(r);
}

static void wfs_read_file_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    FILE *f = fopen(r->path, "rb");
    if (!f) {
        bg_rt_complete_task_both(rt, -1, tid, -(int64_t)(errno ? errno : EIO), NULL, 0);
        wfs_free(r);
        return;
    }
    fseek(f, 0, SEEK_END);
    long sz = ftell(f);
    fseek(f, 0, SEEK_SET);
    uint8_t *buf = (sz > 0) ? (uint8_t *)malloc((size_t)sz) : NULL;
    size_t got = (buf && sz > 0) ? fread(buf, 1, (size_t)sz, f) : 0u;
    fclose(f);
    bg_rt_complete_task_both(rt, -1, tid, (int64_t)got, buf, (int64_t)got);
    free(buf);
    wfs_free(r);
}

static void wfs_write_file_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    FILE *f = fopen(r->path, "wb");
    if (!f) {
        bg_rt_complete_task_both(rt, -1, tid, -(int64_t)(errno ? errno : EIO), NULL, 0);
        wfs_free(r);
        return;
    }
    size_t w = (r->data && r->len > 0) ? fwrite(r->data, 1, (size_t)r->len, f) : 0u;
    int err = ferror(f) ? EIO : 0;
    fclose(f);
    bg_rt_complete_task_both(rt, -1, tid, err ? -(int64_t)err : (int64_t)w, NULL, 0);
    wfs_free(r);
}

static void wfs_simple_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    int64_t res = 0;
    if (r->flags == 1) {
        if (!CopyFileA(r->path, r->path2, FALSE)) res = -(int64_t)bg_win_errno_from_gle(GetLastError());
    } else if (r->flags == 2) {
        if (!MoveFileExA(r->path, r->path2, MOVEFILE_REPLACE_EXISTING)) res = -(int64_t)bg_win_errno_from_gle(GetLastError());
    } else if (r->flags == 3) {
        if (_unlink(r->path) != 0) res = -(int64_t)(errno ? errno : EIO);
    } else if (r->flags == 4) {
        if (_mkdir(r->path) != 0) res = -(int64_t)(errno ? errno : EIO);
    } else if (r->flags == 5) {
        if (_rmdir(r->path) != 0) res = -(int64_t)(errno ? errno : EIO);
    }
    bg_rt_complete_task_both(rt, -1, tid, res, NULL, 0);
    wfs_free(r);
}

static void wfs_meta_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    struct _stat64 st;
    if (_stat64(r->path, &st) != 0) {
        bg_rt_complete_task_both(rt, -1, tid, -(int64_t)(errno ? errno : ENOENT), NULL, 0);
        wfs_free(r);
        return;
    }
    baguio_fs_metadata_t m;
    memset(&m, 0, sizeof(m));
    m.size        = (int64_t)st.st_size;
    m.modified_ns = (int64_t)st.st_mtime * 1000000000LL;
    m.permissions = (int64_t)(st.st_mode & 0777);
    m.is_file     = (st.st_mode & _S_IFREG) ? 1 : 0;
    m.is_dir      = (st.st_mode & _S_IFDIR) ? 1 : 0;
    m.exists      = 1;
    bg_rt_complete_task_both(rt, -1, tid, 0, (const uint8_t *)&m, (int64_t)sizeof(m));
    wfs_free(r);
}

static void wfs_readdir_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    size_t plen = strlen(r->path);
    char *pat = (char *)malloc(plen + 4u);
    if (!pat) abort();
    snprintf(pat, plen + 4u, "%s\\*", r->path);
    WIN32_FIND_DATAA fd;
    HANDLE h = FindFirstFileA(pat, &fd);
    free(pat);
    if (h == INVALID_HANDLE_VALUE) {
        bg_rt_complete_task_both(rt, -1, tid, -(int64_t)bg_win_errno_from_gle(GetLastError()), NULL, 0);
        wfs_free(r);
        return;
    }
    size_t cap = 256u, len = 0u;
    uint8_t *buf = (uint8_t *)malloc(cap);
    if (!buf) abort();
    int64_t count = 0;
    do {
        if (strcmp(fd.cFileName, ".") == 0 || strcmp(fd.cFileName, "..") == 0) continue;
        size_t nlen = strlen(fd.cFileName);
        if (len + nlen + 1u > cap) {
            while (cap < len + nlen + 1u) cap *= 2u;
            buf = (uint8_t *)realloc(buf, cap);
            if (!buf) abort();
        }
        memcpy(buf + len, fd.cFileName, nlen);
        len += nlen;
        buf[len++] = '\n';
        count++;
    } while (FindNextFileA(h, &fd));
    FindClose(h);
    bg_rt_complete_task_both(rt, -1, tid, count, buf, (int64_t)len);
    free(buf);
    wfs_free(r);
}

uint64_t baguio_fs_read_file(uint64_t rt, int64_t w, baguio_bytes_t p) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p);
    return baguio_spawn_blocking_native(rt, w, wfs_read_file_fn, r);
}
uint64_t baguio_fs_write_file(uint64_t rt, int64_t w, baguio_bytes_t p, baguio_bytes_t d) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p);
    if (d.data && d.len > 0) {
        r->data = (uint8_t *)malloc((size_t)d.len);
        memcpy(r->data, d.data, (size_t)d.len);
        r->len = d.len;
    }
    return baguio_spawn_blocking_native(rt, w, wfs_write_file_fn, r);
}
uint64_t baguio_fs_copy(uint64_t rt, int64_t w, baguio_bytes_t s, baguio_bytes_t d) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(s); r->path2 = fs_dup_cstr_w(d); r->flags = 1;
    return baguio_spawn_blocking_native(rt, w, wfs_simple_fn, r);
}
uint64_t baguio_fs_rename(uint64_t rt, int64_t w, baguio_bytes_t s, baguio_bytes_t d) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(s); r->path2 = fs_dup_cstr_w(d); r->flags = 2;
    return baguio_spawn_blocking_native(rt, w, wfs_simple_fn, r);
}
uint64_t baguio_fs_remove_file(uint64_t rt, int64_t w, baguio_bytes_t p) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p); r->flags = 3;
    return baguio_spawn_blocking_native(rt, w, wfs_simple_fn, r);
}
uint64_t baguio_fs_create_dir(uint64_t rt, int64_t w, baguio_bytes_t p) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p); r->flags = 4;
    return baguio_spawn_blocking_native(rt, w, wfs_simple_fn, r);
}
uint64_t baguio_fs_create_dir_all(uint64_t rt, int64_t w, baguio_bytes_t p) { return baguio_fs_create_dir(rt, w, p); }
uint64_t baguio_fs_remove_dir(uint64_t rt, int64_t w, baguio_bytes_t p) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p); r->flags = 5;
    return baguio_spawn_blocking_native(rt, w, wfs_simple_fn, r);
}
uint64_t baguio_fs_remove_dir_all(uint64_t rt, int64_t w, baguio_bytes_t p) { return baguio_fs_remove_dir(rt, w, p); }
uint64_t baguio_fs_metadata(uint64_t rt, int64_t w, baguio_bytes_t p) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p);
    return baguio_spawn_blocking_native(rt, w, wfs_meta_fn, r);
}
uint64_t baguio_fs_read_dir(uint64_t rt, int64_t w, baguio_bytes_t p) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p);
    return baguio_spawn_blocking_native(rt, w, wfs_readdir_fn, r);
}

static void wfs_open_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    int oflags = _O_BINARY;
    bool rd = (r->flags & BAGUIO_FS_OPEN_READ) != 0;
    bool wr = (r->flags & BAGUIO_FS_OPEN_WRITE) != 0;
    if (rd && wr) oflags |= _O_RDWR; else if (wr) oflags |= _O_WRONLY; else oflags |= _O_RDONLY;
    if (r->flags & BAGUIO_FS_OPEN_CREATE) oflags |= _O_CREAT;
    if (r->flags & BAGUIO_FS_OPEN_TRUNC)  oflags |= _O_TRUNC;
    if (r->flags & BAGUIO_FS_OPEN_APPEND) oflags |= _O_APPEND;
    int fd = _open(r->path, oflags, _S_IREAD | _S_IWRITE);
    if (fd < 0) {
        bg_rt_complete_task_both(rt, -1, tid, -(int64_t)(errno ? errno : EIO), NULL, 0);
    } else {
        uint64_t fh = (uint64_t)(fd + 1);
        bg_rt_complete_task_both(rt, -1, tid, 0, (const uint8_t *)&fh, (int64_t)sizeof(fh));
    }
    wfs_free(r);
}
static void wfs_file_op_fn(uint64_t rt, uint64_t tid, void *u) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)u;
    int fd = r->fd;
    if (r->flags == 1) { /* read */
        uint8_t *buf = (uint8_t *)malloc((size_t)(r->len > 0 ? r->len : 1));
        int n = _read(fd, buf, (unsigned int)r->len);
        bg_rt_complete_task_both(rt, -1, tid, n < 0 ? -(int64_t)errno : (int64_t)n, buf, n > 0 ? (int64_t)n : 0);
        free(buf);
    } else if (r->flags == 2) { /* write */
        int n = _write(fd, r->data, (unsigned int)r->len);
        bg_rt_complete_task_both(rt, -1, tid, n < 0 ? -(int64_t)errno : (int64_t)n, NULL, 0);
    } else if (r->flags == 3) { /* seek */
        int w = (r->whence == BAGUIO_SEEK_CUR) ? SEEK_CUR : ((r->whence == BAGUIO_SEEK_END) ? SEEK_END : SEEK_SET);
        __int64 pos = _lseeki64(fd, r->offset, w);
        bg_rt_complete_task_both(rt, -1, tid, pos < 0 ? -(int64_t)errno : (int64_t)pos, NULL, 0);
    } else if (r->flags == 4) { /* sync */
        int rc = _commit(fd);
        bg_rt_complete_task_both(rt, -1, tid, rc < 0 ? -(int64_t)errno : 0, NULL, 0);
    } else if (r->flags == 5) { /* close */
        int rc = _close(fd);
        bg_rt_complete_task_both(rt, -1, tid, rc < 0 ? -(int64_t)errno : 0, NULL, 0);
    } else if (r->flags == 6) { /* fstat */
        struct _stat64 st;
        if (_fstat64(fd, &st) != 0) {
            bg_rt_complete_task_both(rt, -1, tid, -(int64_t)errno, NULL, 0);
        } else {
            baguio_fs_metadata_t m;
            memset(&m, 0, sizeof(m));
            m.size = (int64_t)st.st_size; m.modified_ns = (int64_t)st.st_mtime * 1000000000LL;
            m.permissions = (int64_t)(st.st_mode & 0777); m.is_file = 1; m.exists = 1;
            bg_rt_complete_task_both(rt, -1, tid, 0, (const uint8_t *)&m, (int64_t)sizeof(m));
        }
    }
    wfs_free(r);
}

uint64_t baguio_fs_file_open(uint64_t rt, int64_t w, baguio_bytes_t p, int64_t fl) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->path = fs_dup_cstr_w(p); r->flags = fl;
    return baguio_spawn_blocking_native(rt, w, wfs_open_fn, r);
}
uint64_t baguio_fs_file_read(uint64_t rt, int64_t w, uint64_t fh, int64_t m) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->fd = (int)(fh - 1); r->len = m; r->flags = 1;
    return baguio_spawn_blocking_native(rt, w, wfs_file_op_fn, r);
}
uint64_t baguio_fs_file_write(uint64_t rt, int64_t w, uint64_t fh, baguio_bytes_t d) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->fd = (int)(fh - 1); r->flags = 2;
    if (d.data && d.len > 0) { r->data = (uint8_t *)malloc((size_t)d.len); memcpy(r->data, d.data, (size_t)d.len); r->len = d.len; }
    return baguio_spawn_blocking_native(rt, w, wfs_file_op_fn, r);
}
uint64_t baguio_fs_file_seek(uint64_t rt, int64_t w, uint64_t fh, int64_t o, int64_t wh) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->fd = (int)(fh - 1); r->offset = o; r->whence = wh; r->flags = 3;
    return baguio_spawn_blocking_native(rt, w, wfs_file_op_fn, r);
}
uint64_t baguio_fs_file_sync(uint64_t rt, int64_t w, uint64_t fh, bool d) {
    (void)d;
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->fd = (int)(fh - 1); r->flags = 4;
    return baguio_spawn_blocking_native(rt, w, wfs_file_op_fn, r);
}
uint64_t baguio_fs_file_metadata(uint64_t rt, int64_t w, uint64_t fh) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->fd = (int)(fh - 1); r->flags = 6;
    return baguio_spawn_blocking_native(rt, w, wfs_file_op_fn, r);
}
uint64_t baguio_fs_file_close(uint64_t rt, int64_t w, uint64_t fh) {
    bg_wfs_req_t *r = (bg_wfs_req_t *)calloc(1, sizeof(*r));
    r->fd = (int)(fh - 1); r->flags = 5;
    return baguio_spawn_blocking_native(rt, w, wfs_file_op_fn, r);
}

static int64_t wfs_take(uint64_t rt_handle, uint64_t task_id, uint8_t *fixed_out, size_t fixed_len, bool has_bytes, gs_rref bytes_out) {
    bg_runtime_t *rt = bg_rt_from_handle(rt_handle);
    bg_task_t *t = bg_rt_get_task(rt, task_id);
    if (!t) { baguio_task_release(rt_handle, task_id); return -ECANCELED; }
    uint32_t expected_gen = tid_gen(task_id);
    bg_mutex_lock(&t->join_mu);
    for (;;) {
        uint64_t gr = atomic_load_explicit(&t->gen_refs, memory_order_acquire);
        if (gr_gen(gr) != expected_gen || gr_refs(gr) == 0) {
            bg_mutex_unlock(&t->join_mu); baguio_task_release(rt_handle, task_id); return -ECANCELED;
        }
        uint32_t st = atomic_load_explicit(&t->state, memory_order_acquire);
        if (st & TASK_STATE_HOOKS_DONE) {
            int64_t rv = (st & TASK_STATE_COMPLETE) ? t->raw_result : -ECANCELED;
            if (rv >= 0) {
                if (fixed_out && fixed_len > 0u && (size_t)t->result.len >= fixed_len) memcpy(fixed_out, bg_buf_ptr(&t->result), fixed_len);
                else if (has_bytes && t->result.len > 0) gs_bld_append(bytes_out, bg_buf_ptr(&t->result), t->result.len);
            }
            bg_mutex_unlock(&t->join_mu); baguio_task_release(rt_handle, task_id); return rv;
        }
        bg_cond_wait(&t->join_cv, &t->join_mu);
    }
}
int64_t baguio_fs_join_status(uint64_t rt, uint64_t tid) { gs_rref e; memset(&e, 0, sizeof(e)); return wfs_take(rt, tid, NULL, 0, false, e); }
int64_t baguio_fs_join_bytes(uint64_t rt, uint64_t tid, gs_rref o) { return wfs_take(rt, tid, NULL, 0, true, o); }
int64_t baguio_fs_join_file(uint64_t rt, uint64_t tid, uint64_t *fo) { uint64_t fh = 0; gs_rref e; memset(&e, 0, sizeof(e)); int64_t s = wfs_take(rt, tid, (uint8_t *)&fh, sizeof(fh), false, e); if (fo) *fo = (s >= 0) ? fh : 0; return s; }
int64_t baguio_fs_join_metadata(uint64_t rt, uint64_t tid, baguio_fs_metadata_t *mo) { baguio_fs_metadata_t m; memset(&m, 0, sizeof(m)); gs_rref e; memset(&e, 0, sizeof(e)); int64_t s = wfs_take(rt, tid, (uint8_t *)&m, sizeof(m), false, e); if (mo) *mo = m; return s; }

#endif /* !_WIN32 */
