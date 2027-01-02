#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <fcntl.h>
#include <sys/time.h>
#include <libsmbclient.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/**
 * Real SMB3 random-offset partial pwrite & ftruncate probe via libsmbclient.
 *
 * Usage:
 *   smbc_random_io_probe <smb-url> <user> <pass> <offset> <patch-ascii> <truncate-size>
 *
 * Opens <smb-url> with O_RDWR, seeks to <offset>, writes <patch-ascii>, optionally
 * truncates to <truncate-size> (if >= 0), closes, and exits 0 on success.
 */

static char g_user[128];
static char g_pass[128];

static void auth_cb(
    const char *server,
    const char *share,
    char *workgroup, int wgmaxlen,
    char *username, int unmaxlen,
    char *password, int pwmaxlen) {
    (void)server;
    (void)share;
    snprintf(workgroup, (size_t)wgmaxlen, "WORKGROUP");
    snprintf(username, (size_t)unmaxlen, "%s", g_user);
    snprintf(password, (size_t)pwmaxlen, "%s", g_pass);
}

int main(int argc, char **argv) {
    if (argc < 7) {
        fprintf(stderr, "Usage: %s <smb-url> <user> <pass> <offset> <patch-ascii> <truncate-size>\n", argv[0]);
        return 2;
    }
    const char *url = argv[1];
    snprintf(g_user, sizeof(g_user), "%s", argv[2]);
    snprintf(g_pass, sizeof(g_pass), "%s", argv[3]);
    off_t offset = (off_t)strtoll(argv[4], NULL, 10);
    const char *patch = argv[5];
    off_t trunc_size = (off_t)strtoll(argv[6], NULL, 10);

    SMBCCTX *ctx = smbc_new_context();
    if (!ctx) {
        perror("smbc_new_context");
        return 1;
    }
    smbc_setFunctionAuthData(ctx, auth_cb);
    smbc_setOptionUseKerberos(ctx, 0);
    smbc_setOptionFallbackAfterKerberos(ctx, 1);
    if (!smbc_init_context(ctx)) {
        perror("smbc_init_context");
        smbc_free_context(ctx, 1);
        return 1;
    }
    smbc_set_context(ctx);

    int fd = smbc_open(url, O_RDWR, 0644);
    if (fd < 0) {
        fprintf(stderr, "smbc_open(%s) failed: %s (errno=%d)\n", url, strerror(errno), errno);
        smbc_free_context(ctx, 1);
        return 1;
    }

    if (smbc_lseek(fd, offset, SEEK_SET) != offset) {
        fprintf(stderr, "smbc_lseek(%lld) failed: %s\n", (long long)offset, strerror(errno));
        smbc_close(fd);
        smbc_free_context(ctx, 1);
        return 1;
    }

    size_t patch_len = strlen(patch);
    if (patch_len > 0) {
        ssize_t w = smbc_write(fd, patch, patch_len);
        if (w != (ssize_t)patch_len) {
            fprintf(stderr, "smbc_write failed (wrote=%zd): %s\n", w, strerror(errno));
            smbc_close(fd);
            smbc_free_context(ctx, 1);
            return 1;
        }
    }

    if (trunc_size >= 0) {
        if (smbc_ftruncate(fd, trunc_size) != 0) {
            fprintf(stderr, "smbc_ftruncate(%lld) failed: %s\n", (long long)trunc_size, strerror(errno));
            smbc_close(fd);
            smbc_free_context(ctx, 1);
            return 1;
        }
    }

    if (smbc_close(fd) != 0) {
        fprintf(stderr, "smbc_close failed: %s\n", strerror(errno));
        smbc_free_context(ctx, 1);
        return 1;
    }

    smbc_free_context(ctx, 1);
    printf("SMBC_RANDOM_IO_PROBE_OK url=%s offset=%lld patch_len=%zu trunc=%lld\n",
           url, (long long)offset, patch_len, (long long)trunc_size);
    return 0;
}
