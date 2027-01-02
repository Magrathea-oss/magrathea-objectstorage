#define _GNU_SOURCE
#include "magrathea_vfs_bridge.h"

#include <stddef.h>

/**
 * Samba VFS module binding for Magrathea Object Storage (G11 / SB-35, ADR 0124 & ADR 0136).
 *
 * Build modes:
 *  - Shared library ABI (libmagrathea_vfs.so): compiles cleanly with GCC/Clang -fPIC -shared
 *    and exposes magrathea_samba_vfs_get_table().
 *  - Real Samba 4.25.4 loadable VFS module (magrathea.so, -DMAGRATHEA_BUILD_SAMBA_MODULE):
 *    exports samba_init_module@@SAMBA_4.25.4_PRIVATE_SAMBA and registers full S3-authoritative
 *    struct vfs_fn_pointers (SMB_VFS_INTERFACE_VERSION = 53) into smbd.
 */

typedef struct {
    const char *module_name;
    const char *protocol_version;
    const char *abi_mode;
    magrathea_vfs_status_t (*stat_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, magrathea_vfs_stat_t *);
    magrathea_vfs_status_t (*pread_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, int64_t, uint8_t *, size_t *);
    magrathea_vfs_status_t (*pwrite_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const uint8_t *, size_t, const char *);
    magrathea_vfs_status_t (*rename_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const char *, const char *);
    magrathea_vfs_status_t (*unlink_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const char *);
    magrathea_vfs_status_t (*lock_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, char *, size_t);
    magrathea_vfs_status_t (*unlock_fn)(
        magrathea_vfs_client_t *, const magrathea_vfs_delegation_t *,
        const char *, const char *);
} magrathea_samba_vfs_table_t;

const magrathea_samba_vfs_table_t *magrathea_samba_vfs_get_table(void);

static const magrathea_samba_vfs_table_t MAGRATHEA_VFS_TABLE = {
    .module_name = "vfs_magrathea",
    .protocol_version = MAGRATHEA_VFS_PROTOCOL_VERSION,
#ifdef MAGRATHEA_BUILD_SAMBA_MODULE
    .abi_mode = "smbd-4.25.4-vfs53",
#else
    .abi_mode = "shared-lib-tcp-s3-verified",
#endif
    .stat_fn = magrathea_vfs_stat,
    .pread_fn = magrathea_vfs_pread,
    .pwrite_fn = magrathea_vfs_pwrite,
    .rename_fn = magrathea_vfs_rename,
    .unlink_fn = magrathea_vfs_unlink,
    .lock_fn = magrathea_vfs_acquire_lock,
    .unlock_fn = magrathea_vfs_release_lock,
};

const magrathea_samba_vfs_table_t *magrathea_samba_vfs_get_table(void) {
    return &MAGRATHEA_VFS_TABLE;
}

#ifdef MAGRATHEA_BUILD_SAMBA_MODULE

#include "samba_vfs_4_25.h"

#include <errno.h>
#include <limits.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define MAGRATHEA_MAX_ACTIVE_WRITERS 64
#define MAGRATHEA_HYDRATE_CHUNK_BYTES (4U * 1024U * 1024U)

typedef struct {
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    int ref_count;
} active_writer_slot_t;

typedef struct {
    magrathea_vfs_client_t *client;
    char connectpath[PATH_MAX];
    char debug_log_path[PATH_MAX];
    char gateway_principal[128];
    char gateway_credential[256];
    char subject_id[128];
    char subject_secret[256];
    atomic_uint_fast64_t nonce_seq;
    active_writer_slot_t active_writers[MAGRATHEA_MAX_ACTIVE_WRITERS];
} magrathea_conn_t;

typedef enum {
    REL_KEY_OK = 0,
    REL_KEY_OUTSIDE_SHARE = 1,
    REL_KEY_INVALID = -1
} rel_key_result_t;

static void magrathea_dbg(const magrathea_conn_t *cfg, const char *fmt, ...) {
    if (!cfg || cfg->debug_log_path[0] == '\0') {
        return;
    }
    FILE *fp = fopen(cfg->debug_log_path, "a");
    if (!fp) {
        return;
    }
    fprintf(fp, "[pid=%ld] ", (long)getpid());
    va_list ap;
    va_start(ap, fmt);
    vfprintf(fp, fmt, ap);
    va_end(ap);
    fputc('\n', fp);
    fclose(fp);
}

typedef struct {
    char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    bool writable;
    bool dirty;
} magrathea_fsp_ext_t;

static int map_status_to_errno(magrathea_vfs_status_t st) {
    switch (st) {
        case MAGRATHEA_VFS_OK: return 0;
        case MAGRATHEA_VFS_ERR_INVALID_ARG: return EINVAL;
        case MAGRATHEA_VFS_ERR_PATH_TRAVERSAL: return EACCES;
        case MAGRATHEA_VFS_ERR_UNAUTHENTICATED: return EACCES;
        case MAGRATHEA_VFS_ERR_PERMISSION_DENIED: return EACCES;
        case MAGRATHEA_VFS_ERR_NOT_FOUND: return ENOENT;
        case MAGRATHEA_VFS_ERR_LOCKED: return EACCES;
        case MAGRATHEA_VFS_ERR_TIMEOUT: return ETIMEDOUT;
        case MAGRATHEA_VFS_ERR_CANCELLED: return ECANCELED;
        case MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED: return EFBIG;
        case MAGRATHEA_VFS_ERR_ALREADY_EXISTS: return EEXIST;
        case MAGRATHEA_VFS_ERR_IO:
        default: return EIO;
    }
}

static bool magrathea_make_delegation(magrathea_conn_t *cfg, magrathea_vfs_delegation_t *out) {
    int64_t now = (int64_t)time(NULL);
    uint64_t seq = atomic_fetch_add(&cfg->nonce_seq, 1) + 1;
    char nonce[64];
    snprintf(nonce, sizeof(nonce), "smbd-%ld-%llu",
             (long)getpid(), (unsigned long long)seq);
    return magrathea_vfs_sign_delegation(
        cfg->subject_secret,
        cfg->gateway_principal,
        cfg->subject_id,
        now,
        now + 120,
        nonce,
        out,
        cfg->gateway_credential) == MAGRATHEA_VFS_OK;
}

static bool is_active_writer(const magrathea_conn_t *cfg, const char *rel_key) {
    if (!rel_key || !*rel_key) {
        return false;
    }
    for (int i = 0; i < MAGRATHEA_MAX_ACTIVE_WRITERS; ++i) {
        if (cfg->active_writers[i].ref_count > 0
            && strcmp(cfg->active_writers[i].key, rel_key) == 0) {
            return true;
        }
    }
    return false;
}

static void add_active_writer(magrathea_conn_t *cfg, const char *rel_key) {
    if (!rel_key || !*rel_key) {
        return;
    }
    int free_idx = -1;
    for (int i = 0; i < MAGRATHEA_MAX_ACTIVE_WRITERS; ++i) {
        if (cfg->active_writers[i].ref_count > 0
            && strcmp(cfg->active_writers[i].key, rel_key) == 0) {
            cfg->active_writers[i].ref_count++;
            return;
        }
        if (free_idx < 0 && cfg->active_writers[i].ref_count == 0) {
            free_idx = i;
        }
    }
    if (free_idx >= 0) {
        snprintf(cfg->active_writers[free_idx].key,
                 sizeof(cfg->active_writers[free_idx].key), "%s", rel_key);
        cfg->active_writers[free_idx].ref_count = 1;
    }
}

static void remove_active_writer(magrathea_conn_t *cfg, const char *rel_key) {
    if (!rel_key || !*rel_key) {
        return;
    }
    for (int i = 0; i < MAGRATHEA_MAX_ACTIVE_WRITERS; ++i) {
        if (cfg->active_writers[i].ref_count > 0
            && strcmp(cfg->active_writers[i].key, rel_key) == 0) {
            cfg->active_writers[i].ref_count--;
            if (cfg->active_writers[i].ref_count <= 0) {
                cfg->active_writers[i].ref_count = 0;
                cfg->active_writers[i].key[0] = '\0';
            }
            return;
        }
    }
}

static rel_key_result_t extract_rel_key(
    const magrathea_conn_t *cfg,
    const char *raw_path,
    char *out_key,
    size_t out_size) {
    if (!raw_path || !out_key || out_size < 2) {
        return REL_KEY_INVALID;
    }
    const char *p = raw_path;
    if (p[0] == '/') {
        size_t cp_len = strlen(cfg->connectpath);
        if (cp_len > 0 && strncmp(p, cfg->connectpath, cp_len) == 0
            && (p[cp_len] == '/' || p[cp_len] == '\0')) {
            p += cp_len;
        } else {
            return REL_KEY_OUTSIDE_SHARE;
        }
    }
    while (*p == '/') {
        ++p;
    }
    while (p[0] == '.' && p[1] == '/') {
        p += 2;
        while (*p == '/') {
            ++p;
        }
    }
    if (*p == '\0' || (p[0] == '.' && p[1] == '\0')) {
        out_key[0] = '\0';
        return REL_KEY_OK;
    }
    size_t len = strlen(p);
    char tmp[MAGRATHEA_VFS_MAX_KEY_LEN + 2];
    if (len >= sizeof(tmp)) {
        return REL_KEY_INVALID;
    }
    memcpy(tmp, p, len + 1);
    for (;;) {
        if (len > 0 && tmp[len - 1] == '/') {
            tmp[--len] = '\0';
        } else if (len >= 2 && tmp[len - 2] == '/' && tmp[len - 1] == '.') {
            len -= 2;
            tmp[len] = '\0';
        } else {
            break;
        }
    }
    if (len == 0 || (len == 1 && tmp[0] == '.')) {
        out_key[0] = '\0';
        return REL_KEY_OK;
    }
    return magrathea_vfs_normalize_key(tmp, out_key, out_size) == MAGRATHEA_VFS_OK
        ? REL_KEY_OK
        : REL_KEY_INVALID;
}

static rel_key_result_t resolve_fsp_key(
    const magrathea_conn_t *cfg,
    const struct files_struct *fsp,
    char *out_key,
    size_t out_size,
    char *out_real_path,
    size_t out_real_size) {
    if (!fsp) {
        return REL_KEY_INVALID;
    }
    if (out_real_path && out_real_size > 0) {
        out_real_path[0] = '\0';
    }
    int fd = fsp_get_pathref_fd(fsp);
    if (fd >= 0) {
        char proc_path[64];
        char real_path[PATH_MAX];
        snprintf(proc_path, sizeof(proc_path), "/proc/self/fd/%d", fd);
        ssize_t n = readlink(proc_path, real_path, sizeof(real_path) - 1);
        if (n > 0) {
            real_path[n] = '\0';
            if (out_real_path && out_real_size > 0) {
                snprintf(out_real_path, out_real_size, "%s", real_path);
            }
            return extract_rel_key(cfg, real_path, out_key, out_size);
        }
    }
    if (fsp->fsp_name && fsp->fsp_name->base_name) {
        return extract_rel_key(cfg, fsp->fsp_name->base_name, out_key, out_size);
    }
    return REL_KEY_INVALID;
}

static rel_key_result_t resolve_dirfsp_key(
    const magrathea_conn_t *cfg,
    const struct files_struct *dirfsp,
    const struct smb_filename *smb_fname,
    char *out_key,
    size_t out_size) {
    if (!smb_fname || !smb_fname->base_name) {
        return REL_KEY_INVALID;
    }
    if (smb_fname->base_name[0] == '/') {
        if (strncmp(smb_fname->base_name, "/proc/self/fd/", 14) == 0) {
            char real_target[PATH_MAX];
            ssize_t n = readlink(smb_fname->base_name, real_target, sizeof(real_target) - 1);
            if (n > 0) {
                real_target[n] = '\0';
                return extract_rel_key(cfg, real_target, out_key, out_size);
            }
        }
        return extract_rel_key(cfg, smb_fname->base_name, out_key, out_size);
    }
    if (dirfsp) {
        char dir_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        char dir_real[PATH_MAX];
        rel_key_result_t dr = resolve_fsp_key(cfg, dirfsp, dir_key, sizeof(dir_key), dir_real, sizeof(dir_real));
        if (dr == REL_KEY_OUTSIDE_SHARE) {
            if (dir_real[0] != '\0') {
                char joined[PATH_MAX];
                int n = strcmp(dir_real, "/") == 0
                    ? snprintf(joined, sizeof(joined), "/%s", smb_fname->base_name)
                    : snprintf(joined, sizeof(joined), "%s/%s", dir_real, smb_fname->base_name);
                if (n > 0 && (size_t)n < sizeof(joined)) {
                    return extract_rel_key(cfg, joined, out_key, out_size);
                }
            }
            return REL_KEY_OUTSIDE_SHARE;
        }
        if (dr == REL_KEY_OK) {
            char combined[MAGRATHEA_VFS_MAX_KEY_LEN + 2];
            if (dir_key[0] != '\0') {
                int n = snprintf(combined, sizeof(combined), "%s/%s", dir_key, smb_fname->base_name);
                if (n > 0 && (size_t)n < sizeof(combined)) {
                    return extract_rel_key(cfg, combined, out_key, out_size);
                }
            } else {
                return extract_rel_key(cfg, smb_fname->base_name, out_key, out_size);
            }
        }
        TALLOC_CTX *frame = talloc_new(NULL);
        if (frame) {
            struct smb_filename *full = full_path_from_dirfsp_atname(frame, dirfsp, smb_fname);
            if (full && full->base_name) {
                rel_key_result_t r = extract_rel_key(cfg, full->base_name, out_key, out_size);
                talloc_free(frame);
                return r;
            }
            talloc_free(frame);
        }
    }
    return extract_rel_key(cfg, smb_fname->base_name, out_key, out_size);
}

static bool build_local_path(
    const magrathea_conn_t *cfg,
    const char *rel_key,
    char *out_path,
    size_t out_size) {
    if (!rel_key || !*rel_key) {
        int n = snprintf(out_path, out_size, "%s", cfg->connectpath);
        return n > 0 && (size_t)n < out_size;
    }
    int n = snprintf(out_path, out_size, "%s/%s", cfg->connectpath, rel_key);
    return n > 0 && (size_t)n < out_size;
}

static void ensure_local_parents(const magrathea_conn_t *cfg, const char *rel_key) {
    if (!rel_key || !*rel_key) {
        return;
    }
    char path[PATH_MAX];
    if (!build_local_path(cfg, rel_key, path, sizeof(path))) {
        return;
    }
    size_t base_len = strlen(cfg->connectpath);
    for (char *p = path + base_len + 1; *p; ++p) {
        if (*p == '/') {
            *p = '\0';
            mkdir(path, 0755);
            *p = '/';
        }
    }
}

static void remove_local_recursive(const char *path) {
    struct stat st;
    if (lstat(path, &st) != 0) {
        return;
    }
    if (!S_ISDIR(st.st_mode)) {
        unlink(path);
        return;
    }
    DIR *d = opendir(path);
    if (d) {
        struct dirent *de;
        while ((de = readdir(d)) != NULL) {
            if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0) {
                continue;
            }
            char child[PATH_MAX];
            int n = snprintf(child, sizeof(child), "%s/%s", path, de->d_name);
            if (n > 0 && (size_t)n < sizeof(child)) {
                remove_local_recursive(child);
            }
        }
        closedir(d);
    }
    rmdir(path);
}

static void set_local_mtime(const char *local_path, int64_t mtime_epoch_sec) {
    if (mtime_epoch_sec <= 0) {
        return;
    }
    struct timespec ts[2];
    ts[0].tv_sec = (time_t)mtime_epoch_sec;
    ts[0].tv_nsec = 0;
    ts[1].tv_sec = (time_t)mtime_epoch_sec;
    ts[1].tv_nsec = 0;
    utimensat(AT_FDCWD, local_path, ts, 0);
}

static void materialize_placeholder(
    magrathea_conn_t *cfg,
    const char *rel_key,
    bool is_dir,
    int64_t size_bytes,
    int64_t mtime_epoch_sec) {
    if (!rel_key || !*rel_key || is_active_writer(cfg, rel_key)) {
        return;
    }
    char local_path[PATH_MAX];
    if (!build_local_path(cfg, rel_key, local_path, sizeof(local_path))) {
        return;
    }
    ensure_local_parents(cfg, rel_key);

    struct stat lst;
    bool local_exists = (lstat(local_path, &lst) == 0);
    if (is_dir) {
        if (local_exists && !S_ISDIR(lst.st_mode)) {
            unlink(local_path);
        }
        mkdir(local_path, 0755);
        return;
    }

    if (local_exists && S_ISDIR(lst.st_mode)) {
        remove_local_recursive(local_path);
        local_exists = false;
    }
    if (!local_exists || lst.st_size != (off_t)size_bytes) {
        int fd = open(local_path, O_CREAT | O_WRONLY, 0644);
        if (fd >= 0) {
            if (ftruncate(fd, (off_t)size_bytes) != 0) {
                /* best effort */
            }
            close(fd);
        }
    }
    set_local_mtime(local_path, mtime_epoch_sec);
}

static magrathea_vfs_status_t hydrate_file_from_s3(
    magrathea_conn_t *cfg,
    const char *rel_key,
    const magrathea_vfs_stat_t *s3_st) {
    char local_path[PATH_MAX];
    if (!build_local_path(cfg, rel_key, local_path, sizeof(local_path))) {
        return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
    }
    ensure_local_parents(cfg, rel_key);

    int fd = open(local_path, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (fd < 0) {
        return MAGRATHEA_VFS_ERR_IO;
    }

    if (s3_st->size_bytes > 0) {
        uint8_t *buf = (uint8_t *)malloc(MAGRATHEA_HYDRATE_CHUNK_BYTES);
        if (!buf) {
            close(fd);
            return MAGRATHEA_VFS_ERR_IO;
        }
        int64_t offset = 0;
        while (offset < s3_st->size_bytes) {
            size_t want = (s3_st->size_bytes - offset) > (int64_t)MAGRATHEA_HYDRATE_CHUNK_BYTES
                ? MAGRATHEA_HYDRATE_CHUNK_BYTES
                : (size_t)(s3_st->size_bytes - offset);
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                free(buf);
                close(fd);
                return MAGRATHEA_VFS_ERR_UNAUTHENTICATED;
            }
            size_t got = want;
            magrathea_vfs_status_t st = magrathea_vfs_pread(cfg->client, &del, rel_key, offset, buf, &got);
            if (st != MAGRATHEA_VFS_OK) {
                free(buf);
                close(fd);
                return st;
            }
            if (got == 0) {
                break;
            }
            size_t written = 0;
            while (written < got) {
                ssize_t w = pwrite(fd, buf + written, got - written, (off_t)(offset + (int64_t)written));
                if (w <= 0) {
                    if (w < 0 && errno == EINTR) {
                        continue;
                    }
                    free(buf);
                    close(fd);
                    return MAGRATHEA_VFS_ERR_IO;
                }
                written += (size_t)w;
            }
            offset += (int64_t)got;
        }
        free(buf);
    }
    close(fd);
    set_local_mtime(local_path, s3_st->mtime_epoch_sec);
    return MAGRATHEA_VFS_OK;
}

static int sync_dir_from_s3(magrathea_conn_t *cfg, const char *rel_dir) {
    char local_dir[PATH_MAX];
    if (!build_local_path(cfg, rel_dir, local_dir, sizeof(local_dir))) {
        return -1;
    }
    ensure_local_parents(cfg, rel_dir);
    mkdir(local_dir, 0755);

    size_t keep_cap = 64;
    size_t keep_len = 0;
    char **keep_names = (char **)calloc(keep_cap, sizeof(char *));
    if (!keep_names) {
        return -1;
    }

    char token[256] = {0};
    char *entries_buf = (char *)malloc(256U * 1024U);
    if (!entries_buf) {
        free(keep_names);
        return -1;
    }

    for (;;) {
        magrathea_vfs_delegation_t del;
        if (!magrathea_make_delegation(cfg, &del)) {
            free(entries_buf);
            for (size_t i = 0; i < keep_len; ++i) free(keep_names[i]);
            free(keep_names);
            errno = EACCES;
            return -1;
        }
        size_t buf_len = 256U * 1024U;
        char next_token[256] = {0};
        magrathea_vfs_status_t st = magrathea_vfs_listdir(
            cfg->client, &del, (rel_dir && *rel_dir) ? rel_dir : "/",
            1000, token[0] ? token : NULL,
            entries_buf, &buf_len, next_token, sizeof(next_token));
        if (st != MAGRATHEA_VFS_OK) {
            free(entries_buf);
            for (size_t i = 0; i < keep_len; ++i) free(keep_names[i]);
            free(keep_names);
            errno = map_status_to_errno(st);
            return -1;
        }

        char *line = entries_buf;
        while (line && *line) {
            char *nl = strchr(line, '\n');
            if (nl) {
                *nl = '\0';
            }
            /* Format: D|name|size|mtime|etag  or  F|name|size|mtime|etag */
            if ((line[0] == 'D' || line[0] == 'F') && line[1] == '|') {
                bool is_dir = (line[0] == 'D');
                char *name = line + 2;
                char *p1 = strchr(name, '|');
                if (p1) {
                    *p1 = '\0';
                    char *p2 = strchr(p1 + 1, '|');
                    int64_t sz = strtoll(p1 + 1, NULL, 10);
                    int64_t mtime = p2 ? strtoll(p2 + 1, NULL, 10) : 0;
                    if (*name && strcmp(name, ".") != 0 && strcmp(name, "..") != 0
                        && strchr(name, '/') == NULL) {
                        char child_rel[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
                        if (rel_dir && *rel_dir) {
                            snprintf(child_rel, sizeof(child_rel), "%s/%s", rel_dir, name);
                        } else {
                            snprintf(child_rel, sizeof(child_rel), "%s", name);
                        }
                        materialize_placeholder(cfg, child_rel, is_dir, sz, mtime);
                        if (keep_len == keep_cap) {
                            keep_cap *= 2;
                            char **grown = (char **)realloc(keep_names, keep_cap * sizeof(char *));
                            if (grown) {
                                keep_names = grown;
                            }
                        }
                        if (keep_len < keep_cap) {
                            keep_names[keep_len++] = strdup(name);
                        }
                    }
                }
            }
            line = nl ? (nl + 1) : NULL;
        }

        if (next_token[0] == '\0') {
            break;
        }
        snprintf(token, sizeof(token), "%s", next_token);
    }

    free(entries_buf);

    /* Prune local entries absent from S3 (except active writers) */
    DIR *d = opendir(local_dir);
    if (d) {
        struct dirent *de;
        while ((de = readdir(d)) != NULL) {
            if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0) {
                continue;
            }
            bool found = false;
            for (size_t i = 0; i < keep_len; ++i) {
                if (keep_names[i] && strcmp(keep_names[i], de->d_name) == 0) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                char child_rel[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
                if (rel_dir && *rel_dir) {
                    snprintf(child_rel, sizeof(child_rel), "%s/%s", rel_dir, de->d_name);
                } else {
                    snprintf(child_rel, sizeof(child_rel), "%s", de->d_name);
                }
                if (!is_active_writer(cfg, child_rel)) {
                    char child_local[PATH_MAX];
                    if (build_local_path(cfg, child_rel, child_local, sizeof(child_local))) {
                        remove_local_recursive(child_local);
                    }
                }
            }
        }
        closedir(d);
    }

    for (size_t i = 0; i < keep_len; ++i) {
        free(keep_names[i]);
    }
    free(keep_names);
    return 0;
}

static int sync_stat_from_s3(
    magrathea_conn_t *cfg,
    const char *rel_key,
    magrathea_vfs_stat_t *s3_st_out) {
    if (!rel_key || !*rel_key) {
        if (s3_st_out) {
            memset(s3_st_out, 0, sizeof(*s3_st_out));
            s3_st_out->exists = true;
            s3_st_out->is_directory = true;
        }
        return 0;
    }
    if (is_active_writer(cfg, rel_key)) {
        if (s3_st_out) {
            memset(s3_st_out, 0, sizeof(*s3_st_out));
            s3_st_out->exists = true;
        }
        return 0;
    }
    magrathea_vfs_delegation_t del;
    if (!magrathea_make_delegation(cfg, &del)) {
        errno = EACCES;
        return -1;
    }
    magrathea_vfs_stat_t s3_st;
    memset(&s3_st, 0, sizeof(s3_st));
    magrathea_vfs_status_t st = magrathea_vfs_stat(cfg->client, &del, rel_key, &s3_st);
    if (st != MAGRATHEA_VFS_OK) {
        errno = map_status_to_errno(st);
        return -1;
    }
    if (s3_st_out) {
        *s3_st_out = s3_st;
    }
    if (!s3_st.exists) {
        char local_path[PATH_MAX];
        if (build_local_path(cfg, rel_key, local_path, sizeof(local_path))) {
            remove_local_recursive(local_path);
        }
        errno = ENOENT;
        return -1;
    }
    materialize_placeholder(cfg, rel_key, s3_st.is_directory, s3_st.size_bytes, s3_st.mtime_epoch_sec);
    return 0;
}

static magrathea_vfs_status_t commit_fsp_to_s3(
    magrathea_conn_t *cfg,
    struct files_struct *fsp,
    magrathea_fsp_ext_t *ext) {
    int fd = fsp_get_io_fd(fsp);
    if (fd < 0) {
        return MAGRATHEA_VFS_ERR_IO;
    }
    struct stat st_buf;
    if (fstat(fd, &st_buf) != 0) {
        return MAGRATHEA_VFS_ERR_IO;
    }
    magrathea_vfs_delegation_t del;
    if (!magrathea_make_delegation(cfg, &del)) {
        return MAGRATHEA_VFS_ERR_UNAUTHENTICATED;
    }
    return magrathea_vfs_commit_fd(
        cfg->client, &del, ext->rel_key, fd, (int64_t)st_buf.st_size, false, NULL);
}

static void free_magrathea_conn_data(void **data) {
    if (!data || !*data) {
        return;
    }
    magrathea_conn_t *cfg = (magrathea_conn_t *)(*data);
    if (cfg->client) {
        magrathea_vfs_client_destroy(cfg->client);
        cfg->client = NULL;
    }
    memset(cfg->gateway_credential, 0, sizeof(cfg->gateway_credential));
    memset(cfg->subject_secret, 0, sizeof(cfg->subject_secret));
    free(cfg);
    *data = NULL;
}

/* ── Samba 4.25.4 VFS Callbacks ── */

static int vfs_magrathea_connect(
    struct vfs_handle_struct *handle,
    const char *service,
    const char *user) {
    int ret = SMB_VFS_NEXT_CONNECT(handle, service, user);
    if (ret < 0) {
        return ret;
    }
    int snum = handle->conn->params->service;
    const char *host = lp_parm_const_string(snum, "magrathea", "gateway_host", "127.0.0.1");
    int port = lp_parm_int(snum, "magrathea", "gateway_port", 0);
    const char *bucket = lp_parm_const_string(snum, "magrathea", "bucket", NULL);
    const char *gw_principal = lp_parm_const_string(snum, "magrathea", "gateway_principal", "samba-gw-1");
    const char *gw_cred = lp_parm_const_string(snum, "magrathea", "gateway_credential", NULL);
    const char *subj_id = lp_parm_const_string(snum, "magrathea", "subject_id", user ? user : "anonymous");
    const char *subj_secret = lp_parm_const_string(snum, "magrathea", "subject_secret", NULL);
    const char *debug_log = lp_parm_const_string(snum, "magrathea", "debug_log", NULL);
    int timeout_ms = lp_parm_int(snum, "magrathea", "timeout_ms", 15000);

    if (port <= 0 || !bucket || !*bucket || !gw_cred || !*gw_cred || !subj_secret || !*subj_secret) {
        SMB_VFS_NEXT_DISCONNECT(handle);
        errno = EINVAL;
        return -1;
    }

    magrathea_conn_t *cfg = (magrathea_conn_t *)calloc(1, sizeof(*cfg));
    if (!cfg) {
        SMB_VFS_NEXT_DISCONNECT(handle);
        errno = ENOMEM;
        return -1;
    }
    const char *raw_cp = handle->conn->connectpath ? handle->conn->connectpath : ".";
    if (!realpath(raw_cp, cfg->connectpath)) {
        snprintf(cfg->connectpath, sizeof(cfg->connectpath), "%s", raw_cp);
    }
    size_t cp_len = strlen(cfg->connectpath);
    while (cp_len > 1 && cfg->connectpath[cp_len - 1] == '/') {
        cfg->connectpath[--cp_len] = '\0';
    }
    if (debug_log && *debug_log) {
        snprintf(cfg->debug_log_path, sizeof(cfg->debug_log_path), "%s", debug_log);
    }
    snprintf(cfg->gateway_principal, sizeof(cfg->gateway_principal), "%s", gw_principal);
    snprintf(cfg->gateway_credential, sizeof(cfg->gateway_credential), "%s", gw_cred);
    snprintf(cfg->subject_id, sizeof(cfg->subject_id), "%s", subj_id);
    snprintf(cfg->subject_secret, sizeof(cfg->subject_secret), "%s", subj_secret);
    atomic_init(&cfg->nonce_seq, 0);

    magrathea_vfs_config_t vcfg = {
        .gateway_host = host,
        .gateway_port = (uint16_t)port,
        .bucket = bucket,
        .gateway_principal_id = gw_principal,
        .gateway_credential = gw_cred,
        .timeout_ms = (uint32_t)(timeout_ms > 0 ? timeout_ms : 15000),
        .max_chunk_bytes = MAGRATHEA_VFS_MAX_CHUNK_BYTES
    };
    cfg->client = magrathea_vfs_client_create(&vcfg);
    if (!cfg->client) {
        free(cfg);
        SMB_VFS_NEXT_DISCONNECT(handle);
        errno = EIO;
        return -1;
    }

    handle->data = cfg;
    handle->free_data = free_magrathea_conn_data;
    magrathea_dbg(cfg, "connect service=%s user=%s connectpath=%s bucket=%s port=%d",
                  service ? service : "", user ? user : "", cfg->connectpath, bucket, port);
    return 0;
}

static void vfs_magrathea_disconnect(struct vfs_handle_struct *handle) {
    if (handle && handle->free_data && handle->data) {
        handle->free_data(&handle->data);
    }
    SMB_VFS_NEXT_DISCONNECT(handle);
}

static uint64_t vfs_magrathea_disk_free(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    uint64_t *bsize,
    uint64_t *dfree,
    uint64_t *dsize) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg) {
        magrathea_vfs_delegation_t del;
        magrathea_vfs_statvfs_t svfs;
        if (magrathea_make_delegation(cfg, &del)
            && magrathea_vfs_statvfs(cfg->client, &del, &svfs) == MAGRATHEA_VFS_OK
            && svfs.total_bytes > 0) {
            *bsize = 512;
            *dsize = (uint64_t)svfs.total_bytes / 512ULL;
            *dfree = (uint64_t)(svfs.free_bytes > 0 ? svfs.free_bytes : 0) / 512ULL;
            return (*dfree) / 2ULL;
        }
    }
    return SMB_VFS_NEXT_DISK_FREE(handle, fsp, bsize, dfree, dsize);
}

static int vfs_magrathea_fstatvfs(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    struct vfs_statvfs_struct *statbuf) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg) {
        magrathea_vfs_delegation_t del;
        magrathea_vfs_statvfs_t svfs;
        if (magrathea_make_delegation(cfg, &del)
            && magrathea_vfs_statvfs(cfg->client, &del, &svfs) == MAGRATHEA_VFS_OK
            && svfs.total_bytes > 0) {
            memset(statbuf, 0, sizeof(*statbuf));
            statbuf->OptimalTransferSize = 1048576U;
            statbuf->BlockSize = 4096U;
            statbuf->TotalBlocks = (uint64_t)svfs.total_bytes / 4096ULL;
            statbuf->BlocksAvail = (uint64_t)(svfs.free_bytes > 0 ? svfs.free_bytes : 0) / 4096ULL;
            statbuf->UserBlocksAvail = statbuf->BlocksAvail;
            statbuf->TotalFileNodes = 100000000ULL;
            statbuf->FreeFileNodes = (uint64_t)(100000000LL - svfs.object_count);
            statbuf->FsIdentifier = 0x4D414752ULL;
            return 0;
        }
    }
    return SMB_VFS_NEXT_FSTATVFS(handle, fsp, statbuf);
}

static DIR *vfs_magrathea_fdopendir(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    const char *mask,
    uint32_t attributes) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && fsp) {
        char rel_dir[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t kr = resolve_fsp_key(cfg, fsp, rel_dir, sizeof(rel_dir), NULL, 0);
        magrathea_dbg(cfg, "fdopendir kr=%d rel_dir='%s'", (int)kr, kr == REL_KEY_OK ? rel_dir : "");
        if (kr == REL_KEY_OK) {
            if (sync_dir_from_s3(cfg, rel_dir) != 0) {
                magrathea_dbg(cfg, "fdopendir sync_dir_from_s3('%s') failed errno=%d", rel_dir, errno);
                return NULL;
            }
        }
    }
    return SMB_VFS_NEXT_FDOPENDIR(handle, fsp, mask, attributes);
}

static int vfs_magrathea_stat(
    struct vfs_handle_struct *handle,
    struct smb_filename *smb_fname) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && smb_fname && smb_fname->base_name) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t kr = extract_rel_key(cfg, smb_fname->base_name, rel_key, sizeof(rel_key));
        if (kr == REL_KEY_INVALID) {
            errno = EACCES;
            return -1;
        }
        if (kr == REL_KEY_OK && rel_key[0] != '\0') {
            if (sync_stat_from_s3(cfg, rel_key, NULL) != 0) {
                return -1;
            }
        }
    }
    return SMB_VFS_NEXT_STAT(handle, smb_fname);
}

static int vfs_magrathea_lstat(
    struct vfs_handle_struct *handle,
    struct smb_filename *smb_fname) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && smb_fname && smb_fname->base_name) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t kr = extract_rel_key(cfg, smb_fname->base_name, rel_key, sizeof(rel_key));
        if (kr == REL_KEY_INVALID) {
            errno = EACCES;
            return -1;
        }
        if (kr == REL_KEY_OK && rel_key[0] != '\0') {
            if (sync_stat_from_s3(cfg, rel_key, NULL) != 0) {
                return -1;
            }
        }
    }
    return SMB_VFS_NEXT_LSTAT(handle, smb_fname);
}

static int vfs_magrathea_fstatat(
    struct vfs_handle_struct *handle,
    const struct files_struct *dirfsp,
    const struct smb_filename *smb_fname,
    SMB_STRUCT_STAT *sbuf,
    int flags) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && smb_fname && smb_fname->base_name) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t kr = resolve_dirfsp_key(cfg, dirfsp, smb_fname, rel_key, sizeof(rel_key));
        if (kr == REL_KEY_INVALID) {
            errno = EACCES;
            return -1;
        }
        if (kr == REL_KEY_OK && rel_key[0] != '\0') {
            if (sync_stat_from_s3(cfg, rel_key, NULL) != 0) {
                return -1;
            }
        }
    }
    return SMB_VFS_NEXT_FSTATAT(handle, dirfsp, smb_fname, sbuf, flags);
}

static int vfs_magrathea_fstat(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    SMB_STRUCT_STAT *sbuf) {
    return SMB_VFS_NEXT_FSTAT(handle, fsp, sbuf);
}

static int vfs_magrathea_mkdirat(
    struct vfs_handle_struct *handle,
    struct files_struct *dirfsp,
    const struct smb_filename *smb_fname,
    mode_t mode) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && smb_fname && smb_fname->base_name) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t kr = resolve_dirfsp_key(cfg, dirfsp, smb_fname, rel_key, sizeof(rel_key));
        if (kr == REL_KEY_INVALID) {
            errno = EACCES;
            return -1;
        }
        if (kr == REL_KEY_OK && rel_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                errno = EACCES;
                return -1;
            }
            magrathea_vfs_status_t st = magrathea_vfs_mkdir(cfg->client, &del, rel_key);
            if (st != MAGRATHEA_VFS_OK) {
                errno = map_status_to_errno(st);
                return -1;
            }
            ensure_local_parents(cfg, rel_key);
        }
    }
    return SMB_VFS_NEXT_MKDIRAT(handle, dirfsp, smb_fname, mode);
}

static int vfs_magrathea_openat(
    struct vfs_handle_struct *handle,
    const struct files_struct *dirfsp,
    const struct smb_filename *smb_fname,
    struct files_struct *fsp,
    const struct vfs_open_how *how) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (!cfg || !smb_fname || !smb_fname->base_name || !how) {
        return SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, how);
    }

    char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    rel_key_result_t kr = resolve_dirfsp_key(cfg, dirfsp, smb_fname, rel_key, sizeof(rel_key));
    if (kr == REL_KEY_OUTSIDE_SHARE) {
        return SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, how);
    }
    if (kr == REL_KEY_INVALID) {
        magrathea_dbg(cfg, "openat INVALID base='%s'", smb_fname->base_name);
        errno = EACCES;
        return -1;
    }

    if (rel_key[0] == '\0') {
        return SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, how);
    }

    bool is_pathref = fsp->fsp_flags.is_pathref || ((how->flags & O_PATH) != 0);
    bool is_dir_open = fsp->fsp_flags.is_directory || ((how->flags & O_DIRECTORY) != 0);
    magrathea_dbg(cfg, "openat rel='%s' flags=0x%x pathref=%d dir=%d",
                  rel_key, how->flags, is_pathref ? 1 : 0, is_dir_open ? 1 : 0);

    if (is_pathref || is_dir_open) {
        magrathea_vfs_stat_t s3_st;
        if (sync_stat_from_s3(cfg, rel_key, &s3_st) != 0) {
            magrathea_dbg(cfg, "openat pathref/dir sync_stat('%s') failed errno=%d", rel_key, errno);
            return -1;
        }
        return SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, how);
    }

    bool creating = (how->flags & O_CREAT) != 0;
    bool excl = (how->flags & O_EXCL) != 0;
    bool truncating = (how->flags & O_TRUNC) != 0;
    bool writable = ((how->flags & O_ACCMODE) != O_RDONLY) || creating || truncating || ((how->flags & O_APPEND) != 0);

    magrathea_vfs_stat_t s3_st;
    memset(&s3_st, 0, sizeof(s3_st));
    if (!is_active_writer(cfg, rel_key)) {
        magrathea_vfs_delegation_t del;
        if (!magrathea_make_delegation(cfg, &del)) {
            errno = EACCES;
            return -1;
        }
        magrathea_vfs_status_t st = magrathea_vfs_stat(cfg->client, &del, rel_key, &s3_st);
        if (st != MAGRATHEA_VFS_OK) {
            errno = map_status_to_errno(st);
            return -1;
        }
    } else {
        s3_st.exists = true;
    }

    if (s3_st.exists && s3_st.is_directory) {
        materialize_placeholder(cfg, rel_key, true, 0, s3_st.mtime_epoch_sec);
        return SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, how);
    }

    if (creating && excl && s3_st.exists) {
        errno = EEXIST;
        return -1;
    }
    if (!creating && !s3_st.exists) {
        char local_path[PATH_MAX];
        if (build_local_path(cfg, rel_key, local_path, sizeof(local_path))) {
            remove_local_recursive(local_path);
        }
        errno = ENOENT;
        return -1;
    }

    if (creating && !s3_st.exists) {
        /* Immediately enforce S3 Bucket Policy & create 0-byte object atomically */
        magrathea_vfs_delegation_t del;
        if (!magrathea_make_delegation(cfg, &del)) {
            errno = EACCES;
            return -1;
        }
        magrathea_vfs_status_t st = magrathea_vfs_pwrite_exclusive(cfg->client, &del, rel_key, NULL, 0);
        if (st != MAGRATHEA_VFS_OK) {
            errno = map_status_to_errno(st);
            return -1;
        }
        ensure_local_parents(cfg, rel_key);
    } else if (truncating && s3_st.exists && !s3_st.is_directory) {
        /* Immediately enforce S3 Bucket Policy & WORM Object Lock before truncating */
        magrathea_vfs_delegation_t del;
        if (!magrathea_make_delegation(cfg, &del)) {
            errno = EACCES;
            return -1;
        }
        magrathea_vfs_status_t st = magrathea_vfs_pwrite(cfg->client, &del, rel_key, NULL, 0, NULL);
        if (st != MAGRATHEA_VFS_OK) {
            errno = map_status_to_errno(st);
            return -1;
        }
        ensure_local_parents(cfg, rel_key);
    } else if (s3_st.exists && !s3_st.is_directory && !is_active_writer(cfg, rel_key)) {
        magrathea_vfs_status_t st = hydrate_file_from_s3(cfg, rel_key, &s3_st);
        if (st != MAGRATHEA_VFS_OK) {
            errno = map_status_to_errno(st);
            return -1;
        }
    }

    struct vfs_open_how local_how = *how;
    if ((local_how.flags & O_ACCMODE) == O_WRONLY) {
        /* Upgrade to O_RDWR locally so pread() during S3 commit always succeeds */
        local_how.flags = (local_how.flags & ~O_ACCMODE) | O_RDWR;
    }

    int fd = SMB_VFS_NEXT_OPENAT(handle, dirfsp, smb_fname, fsp, &local_how);
    if (fd < 0) {
        return fd;
    }

    magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_add_fsp_extension_notype(
        handle, fsp, sizeof(magrathea_fsp_ext_t), NULL);
    if (ext) {
        snprintf(ext->rel_key, sizeof(ext->rel_key), "%s", rel_key);
        ext->writable = writable;
        ext->dirty = truncating;
        if (writable) {
            add_active_writer(cfg, rel_key);
        }
    }
    return fd;
}

static int vfs_magrathea_close(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_fetch_fsp_extension(handle, fsp);
    int commit_errno = 0;
    char failed_local[PATH_MAX] = {0};

    if (cfg && ext) {
        if (ext->writable && ext->dirty) {
            magrathea_vfs_status_t st = commit_fsp_to_s3(cfg, fsp, ext);
            ext->dirty = false;
            if (st != MAGRATHEA_VFS_OK) {
                commit_errno = map_status_to_errno(st);
                build_local_path(cfg, ext->rel_key, failed_local, sizeof(failed_local));
            }
        }
        if (ext->writable) {
            remove_active_writer(cfg, ext->rel_key);
        }
    }

    int ret = SMB_VFS_NEXT_CLOSE(handle, fsp);
    if (commit_errno != 0) {
        if (failed_local[0] != '\0') {
            unlink(failed_local);
        }
        errno = commit_errno;
        return -1;
    }
    return ret;
}

static ssize_t vfs_magrathea_pread(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    void *data,
    size_t n,
    off_t offset) {
    return SMB_VFS_NEXT_PREAD(handle, fsp, data, n, offset);
}

struct magrathea_pread_state {
    ssize_t ret;
    struct vfs_aio_state vfs_aio_state;
};

static void vfs_magrathea_pread_done(struct tevent_req *subreq) {
    struct tevent_req *req = tevent_req_callback_data(subreq, struct tevent_req);
    struct magrathea_pread_state *state = tevent_req_data(req, struct magrathea_pread_state);
    state->ret = SMB_VFS_PREAD_RECV(subreq, &state->vfs_aio_state);
    talloc_free(subreq);
    tevent_req_done(req);
}

static struct tevent_req *vfs_magrathea_pread_send(
    struct vfs_handle_struct *handle,
    TALLOC_CTX *mem_ctx,
    struct tevent_context *ev,
    struct files_struct *fsp,
    void *data,
    size_t n,
    off_t offset) {
    struct magrathea_pread_state *state = NULL;
    struct tevent_req *req = tevent_req_create(mem_ctx, &state, struct magrathea_pread_state);
    if (!req) {
        return NULL;
    }
    struct tevent_req *subreq = SMB_VFS_NEXT_PREAD_SEND(state, ev, handle, fsp, data, n, offset);
    if (tevent_req_nomem(subreq, req)) {
        return tevent_req_post(req, ev);
    }
    tevent_req_set_callback(subreq, vfs_magrathea_pread_done, req);
    return req;
}

static ssize_t vfs_magrathea_pread_recv(
    struct tevent_req *req,
    struct vfs_aio_state *vfs_aio_state) {
    struct magrathea_pread_state *state = tevent_req_data(req, struct magrathea_pread_state);
    if (tevent_req_is_unix_error(req, &vfs_aio_state->error)) {
        return -1;
    }
    *vfs_aio_state = state->vfs_aio_state;
    return state->ret;
}

static ssize_t vfs_magrathea_pwrite(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    const void *data,
    size_t n,
    off_t offset) {
    ssize_t ret = SMB_VFS_NEXT_PWRITE(handle, fsp, data, n, offset);
    if (ret >= 0) {
        magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_fetch_fsp_extension(handle, fsp);
        if (ext) {
            ext->dirty = true;
        }
    }
    return ret;
}

struct magrathea_pwrite_state {
    struct vfs_handle_struct *handle;
    struct files_struct *fsp;
    ssize_t ret;
    struct vfs_aio_state vfs_aio_state;
};

static void vfs_magrathea_pwrite_done(struct tevent_req *subreq) {
    struct tevent_req *req = tevent_req_callback_data(subreq, struct tevent_req);
    struct magrathea_pwrite_state *state = tevent_req_data(req, struct magrathea_pwrite_state);
    state->ret = SMB_VFS_PWRITE_RECV(subreq, &state->vfs_aio_state);
    talloc_free(subreq);
    if (state->ret >= 0) {
        magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_fetch_fsp_extension(
            state->handle, state->fsp);
        if (ext) {
            ext->dirty = true;
        }
    }
    tevent_req_done(req);
}

static struct tevent_req *vfs_magrathea_pwrite_send(
    struct vfs_handle_struct *handle,
    TALLOC_CTX *mem_ctx,
    struct tevent_context *ev,
    struct files_struct *fsp,
    const void *data,
    size_t n,
    off_t offset) {
    struct magrathea_pwrite_state *state = NULL;
    struct tevent_req *req = tevent_req_create(mem_ctx, &state, struct magrathea_pwrite_state);
    if (!req) {
        return NULL;
    }
    state->handle = handle;
    state->fsp = fsp;
    struct tevent_req *subreq = SMB_VFS_NEXT_PWRITE_SEND(state, ev, handle, fsp, data, n, offset);
    if (tevent_req_nomem(subreq, req)) {
        return tevent_req_post(req, ev);
    }
    tevent_req_set_callback(subreq, vfs_magrathea_pwrite_done, req);
    return req;
}

static ssize_t vfs_magrathea_pwrite_recv(
    struct tevent_req *req,
    struct vfs_aio_state *vfs_aio_state) {
    struct magrathea_pwrite_state *state = tevent_req_data(req, struct magrathea_pwrite_state);
    if (tevent_req_is_unix_error(req, &vfs_aio_state->error)) {
        return -1;
    }
    *vfs_aio_state = state->vfs_aio_state;
    return state->ret;
}

struct magrathea_fsync_state {
    struct vfs_handle_struct *handle;
    struct files_struct *fsp;
    int ret;
    struct vfs_aio_state vfs_aio_state;
};

static void vfs_magrathea_fsync_done(struct tevent_req *subreq) {
    struct tevent_req *req = tevent_req_callback_data(subreq, struct tevent_req);
    struct magrathea_fsync_state *state = tevent_req_data(req, struct magrathea_fsync_state);
    state->ret = SMB_VFS_FSYNC_RECV(subreq, &state->vfs_aio_state);
    talloc_free(subreq);
    if (state->ret == 0) {
        magrathea_conn_t *cfg = (magrathea_conn_t *)state->handle->data;
        magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_fetch_fsp_extension(
            state->handle, state->fsp);
        if (cfg && ext && ext->writable && ext->dirty) {
            magrathea_vfs_status_t st = commit_fsp_to_s3(cfg, state->fsp, ext);
            if (st == MAGRATHEA_VFS_OK) {
                ext->dirty = false;
            } else {
                state->ret = -1;
                state->vfs_aio_state.error = map_status_to_errno(st);
            }
        }
    }
    tevent_req_done(req);
}

static struct tevent_req *vfs_magrathea_fsync_send(
    struct vfs_handle_struct *handle,
    TALLOC_CTX *mem_ctx,
    struct tevent_context *ev,
    struct files_struct *fsp) {
    struct magrathea_fsync_state *state = NULL;
    struct tevent_req *req = tevent_req_create(mem_ctx, &state, struct magrathea_fsync_state);
    if (!req) {
        return NULL;
    }
    state->handle = handle;
    state->fsp = fsp;
    struct tevent_req *subreq = SMB_VFS_NEXT_FSYNC_SEND(state, ev, handle, fsp);
    if (tevent_req_nomem(subreq, req)) {
        return tevent_req_post(req, ev);
    }
    tevent_req_set_callback(subreq, vfs_magrathea_fsync_done, req);
    return req;
}

static int vfs_magrathea_fsync_recv(
    struct tevent_req *req,
    struct vfs_aio_state *vfs_aio_state) {
    struct magrathea_fsync_state *state = tevent_req_data(req, struct magrathea_fsync_state);
    if (tevent_req_is_unix_error(req, &vfs_aio_state->error)) {
        return -1;
    }
    *vfs_aio_state = state->vfs_aio_state;
    return state->ret;
}

static int vfs_magrathea_ftruncate(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    off_t offset) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_fetch_fsp_extension(handle, fsp);
    if (offset == 0 && cfg && ext && ext->rel_key[0] != '\0') {
        magrathea_vfs_delegation_t del;
        if (!magrathea_make_delegation(cfg, &del)) {
            errno = EACCES;
            return -1;
        }
        magrathea_vfs_status_t st = magrathea_vfs_pwrite(cfg->client, &del, ext->rel_key, NULL, 0, NULL);
        if (st != MAGRATHEA_VFS_OK) {
            errno = map_status_to_errno(st);
            return -1;
        }
    }
    int ret = SMB_VFS_NEXT_FTRUNCATE(handle, fsp, offset);
    if (ret == 0 && ext) {
        ext->dirty = true;
    }
    return ret;
}

static int vfs_magrathea_fallocate(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    uint32_t mode,
    off_t offset,
    off_t len) {
    int ret = SMB_VFS_NEXT_FALLOCATE(handle, fsp, mode, offset, len);
    if (ret == 0) {
        magrathea_fsp_ext_t *ext = (magrathea_fsp_ext_t *)vfs_fetch_fsp_extension(handle, fsp);
        if (ext) {
            ext->dirty = true;
        }
    }
    return ret;
}

static int vfs_magrathea_unlinkat(
    struct vfs_handle_struct *handle,
    struct files_struct *srcdir_fsp,
    const struct smb_filename *smb_fname,
    int flags) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && smb_fname && smb_fname->base_name) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t kr = resolve_dirfsp_key(cfg, srcdir_fsp, smb_fname, rel_key, sizeof(rel_key));
        if (kr == REL_KEY_INVALID) {
            errno = EACCES;
            return -1;
        }
        if (kr == REL_KEY_OK && rel_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                errno = EACCES;
                return -1;
            }
            if ((flags & AT_REMOVEDIR) != 0) {
                char marker_key[MAGRATHEA_VFS_MAX_KEY_LEN + 2];
                snprintf(marker_key, sizeof(marker_key), "%s/", rel_key);
                magrathea_vfs_status_t st = magrathea_vfs_unlink(cfg->client, &del, marker_key, NULL);
                if (st != MAGRATHEA_VFS_OK && st != MAGRATHEA_VFS_ERR_NOT_FOUND) {
                    errno = map_status_to_errno(st);
                    return -1;
                }
            } else {
                magrathea_vfs_status_t st = magrathea_vfs_unlink(cfg->client, &del, rel_key, NULL);
                if (st != MAGRATHEA_VFS_OK) {
                    errno = map_status_to_errno(st);
                    return -1;
                }
            }
        }
    }
    return SMB_VFS_NEXT_UNLINKAT(handle, srcdir_fsp, smb_fname, flags);
}

static int vfs_magrathea_renameat(
    struct vfs_handle_struct *handle,
    struct files_struct *srcdir_fsp,
    const struct smb_filename *smb_fname_src,
    struct files_struct *dstdir_fsp,
    const struct smb_filename *smb_fname_dst,
    const struct vfs_rename_how *how) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && smb_fname_src && smb_fname_dst) {
        char src_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        char dst_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        rel_key_result_t sr = resolve_dirfsp_key(cfg, srcdir_fsp, smb_fname_src, src_key, sizeof(src_key));
        rel_key_result_t dr = resolve_dirfsp_key(cfg, dstdir_fsp, smb_fname_dst, dst_key, sizeof(dst_key));
        if (sr == REL_KEY_INVALID || dr == REL_KEY_INVALID) {
            errno = EACCES;
            return -1;
        }
        if (sr == REL_KEY_OK && dr == REL_KEY_OK && src_key[0] != '\0' && dst_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                errno = EACCES;
                return -1;
            }
            magrathea_vfs_status_t st = magrathea_vfs_rename(cfg->client, &del, src_key, dst_key, NULL);
            if (st != MAGRATHEA_VFS_OK) {
                errno = map_status_to_errno(st);
                return -1;
            }
            ensure_local_parents(cfg, dst_key);
        }
    }
    return SMB_VFS_NEXT_RENAMEAT(handle, srcdir_fsp, smb_fname_src, dstdir_fsp, smb_fname_dst, how);
}

static bool is_user_xattr(const char *name) {
    return name && strncmp(name, "user.", 5) == 0 && strcmp(name, "user.DOSATTRIB") != 0;
}

static ssize_t vfs_magrathea_fgetxattr(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    const char *name,
    void *value,
    size_t size) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && is_user_xattr(name) && fsp) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        if (resolve_fsp_key(cfg, fsp, rel_key, sizeof(rel_key), NULL, 0) == REL_KEY_OK && rel_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                errno = EACCES;
                return -1;
            }
            uint8_t tmp[4096];
            size_t len = sizeof(tmp);
            magrathea_vfs_status_t st = magrathea_vfs_getxattr(cfg->client, &del, rel_key, name, tmp, &len);
            if (st == MAGRATHEA_VFS_ERR_NOT_FOUND) {
                errno = ENODATA;
                return -1;
            }
            if (st != MAGRATHEA_VFS_OK) {
                errno = map_status_to_errno(st);
                return -1;
            }
            if (size == 0) {
                return (ssize_t)len;
            }
            if (len > size) {
                errno = ERANGE;
                return -1;
            }
            if (len > 0 && value) {
                memcpy(value, tmp, len);
            }
            return (ssize_t)len;
        }
    }
    return SMB_VFS_NEXT_FGETXATTR(handle, fsp, name, value, size);
}

static int vfs_magrathea_fsetxattr(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    const char *name,
    const void *value,
    size_t size,
    int flags) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && is_user_xattr(name) && fsp) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        if (resolve_fsp_key(cfg, fsp, rel_key, sizeof(rel_key), NULL, 0) == REL_KEY_OK && rel_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                errno = EACCES;
                return -1;
            }
            magrathea_vfs_status_t st = magrathea_vfs_setxattr(
                cfg->client, &del, rel_key, name, (const uint8_t *)value, size, NULL);
            if (st != MAGRATHEA_VFS_OK) {
                errno = map_status_to_errno(st);
                return -1;
            }
            return 0;
        }
    }
    return SMB_VFS_NEXT_FSETXATTR(handle, fsp, name, value, size, flags);
}

static int vfs_magrathea_fremovexattr(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    const char *name) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && is_user_xattr(name) && fsp) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        if (resolve_fsp_key(cfg, fsp, rel_key, sizeof(rel_key), NULL, 0) == REL_KEY_OK && rel_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (!magrathea_make_delegation(cfg, &del)) {
                errno = EACCES;
                return -1;
            }
            magrathea_vfs_status_t st = magrathea_vfs_removexattr(cfg->client, &del, rel_key, name, NULL);
            if (st != MAGRATHEA_VFS_OK) {
                errno = map_status_to_errno(st);
                return -1;
            }
            return 0;
        }
    }
    return SMB_VFS_NEXT_FREMOVEXATTR(handle, fsp, name);
}

static ssize_t vfs_magrathea_flistxattr(
    struct vfs_handle_struct *handle,
    struct files_struct *fsp,
    char *list,
    size_t size) {
    magrathea_conn_t *cfg = (magrathea_conn_t *)handle->data;
    if (cfg && fsp) {
        char rel_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
        if (resolve_fsp_key(cfg, fsp, rel_key, sizeof(rel_key), NULL, 0) == REL_KEY_OK && rel_key[0] != '\0') {
            magrathea_vfs_delegation_t del;
            if (magrathea_make_delegation(cfg, &del)) {
                char nl_buf[8192];
                size_t nl_len = sizeof(nl_buf);
                magrathea_vfs_status_t st = magrathea_vfs_listxattr(cfg->client, &del, rel_key, nl_buf, &nl_len);
                if (st == MAGRATHEA_VFS_OK) {
                    /* Convert newline-separated names to NUL-separated POSIX listxattr format */
                    for (size_t i = 0; i < nl_len; ++i) {
                        if (nl_buf[i] == '\n') {
                            nl_buf[i] = '\0';
                        }
                    }
                    if (size == 0) {
                        return (ssize_t)nl_len;
                    }
                    if (nl_len > size) {
                        errno = ERANGE;
                        return -1;
                    }
                    if (nl_len > 0 && list) {
                        memcpy(list, nl_buf, nl_len);
                    }
                    return (ssize_t)nl_len;
                }
            }
        }
    }
    return SMB_VFS_NEXT_FLISTXATTR(handle, fsp, list, size);
}

static struct vfs_fn_pointers vfs_magrathea_fns = {
    .connect_fn = vfs_magrathea_connect,
    .disconnect_fn = vfs_magrathea_disconnect,
    .disk_free_fn = vfs_magrathea_disk_free,
    .fstatvfs_fn = vfs_magrathea_fstatvfs,
    .fdopendir_fn = vfs_magrathea_fdopendir,
    .mkdirat_fn = vfs_magrathea_mkdirat,
    .openat_fn = vfs_magrathea_openat,
    .close_fn = vfs_magrathea_close,
    .pread_fn = vfs_magrathea_pread,
    .pread_send_fn = vfs_magrathea_pread_send,
    .pread_recv_fn = vfs_magrathea_pread_recv,
    .pwrite_fn = vfs_magrathea_pwrite,
    .pwrite_send_fn = vfs_magrathea_pwrite_send,
    .pwrite_recv_fn = vfs_magrathea_pwrite_recv,
    .fsync_send_fn = vfs_magrathea_fsync_send,
    .fsync_recv_fn = vfs_magrathea_fsync_recv,
    .stat_fn = vfs_magrathea_stat,
    .lstat_fn = vfs_magrathea_lstat,
    .fstat_fn = vfs_magrathea_fstat,
    .fstatat_fn = vfs_magrathea_fstatat,
    .unlinkat_fn = vfs_magrathea_unlinkat,
    .renameat_fn = vfs_magrathea_renameat,
    .ftruncate_fn = vfs_magrathea_ftruncate,
    .fallocate_fn = vfs_magrathea_fallocate,
    .fgetxattr_fn = vfs_magrathea_fgetxattr,
    .fsetxattr_fn = vfs_magrathea_fsetxattr,
    .fremovexattr_fn = vfs_magrathea_fremovexattr,
    .flistxattr_fn = vfs_magrathea_flistxattr,
};

NTSTATUS samba_init_module(TALLOC_CTX *ctx) {
    /* Ensure /[Default VFS]/ is registered when loaded early via smb.conf 'preload modules' */
    (void)vfs_default_init(ctx);
    return smb_register_vfs(SMB_VFS_INTERFACE_VERSION, "magrathea", &vfs_magrathea_fns);
}

#endif /* MAGRATHEA_BUILD_SAMBA_MODULE */
