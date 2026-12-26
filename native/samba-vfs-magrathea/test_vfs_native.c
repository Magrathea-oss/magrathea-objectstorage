#include "magrathea_vfs_bridge.h"

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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

extern const magrathea_samba_vfs_table_t *magrathea_samba_vfs_get_table(void);

typedef struct {
    char expected_gateway_cred[128];
    char alice_secret[128];
    int64_t now_epoch_sec;
    char stored_key[128];
    uint8_t *stored_data;
    size_t stored_len;
    bool locked;
    char lock_token[64];
} harness_state_t;

static magrathea_vfs_status_t harness_transport(
    void *ctx,
    const char *rpc_name,
    const magrathea_vfs_delegation_t *delegation,
    const char *bucket,
    const char *key,
    const char *dest_key,
    int64_t offset,
    const uint8_t *write_buf,
    size_t write_len,
    uint8_t *read_buf,
    size_t *read_len_io,
    magrathea_vfs_stat_t *stat_out,
    char *lock_token_io,
    size_t lock_token_size) {
    (void)bucket;
    harness_state_t *st = (harness_state_t *)ctx;
    const char *secret = strcmp(delegation->delegated_subject_id, "alice") == 0
        ? st->alice_secret
        : NULL;
    magrathea_vfs_status_t auth = magrathea_vfs_verify_delegation(
        delegation, st->expected_gateway_cred, secret, st->now_epoch_sec, 60);
    if (auth != MAGRATHEA_VFS_OK) {
        return auth;
    }

    if (strcmp(rpc_name, "WriteObject") == 0) {
        if (st->locked && (!lock_token_io || strcmp(lock_token_io, st->lock_token) != 0)) {
            return MAGRATHEA_VFS_ERR_LOCKED;
        }
        free(st->stored_data);
        st->stored_data = (uint8_t *)malloc(write_len > 0 ? write_len : 1);
        assert(st->stored_data != NULL);
        if (write_len > 0) {
            memcpy(st->stored_data, write_buf, write_len);
        }
        st->stored_len = write_len;
        snprintf(st->stored_key, sizeof(st->stored_key), "%s", key);
        return MAGRATHEA_VFS_OK;
    }
    if (strcmp(rpc_name, "Stat") == 0) {
        memset(stat_out, 0, sizeof(*stat_out));
        if (st->stored_data && strcmp(st->stored_key, key) == 0) {
            stat_out->exists = true;
            stat_out->is_directory = false;
            stat_out->size_bytes = (int64_t)st->stored_len;
            stat_out->mtime_epoch_sec = st->now_epoch_sec;
            snprintf(stat_out->etag, sizeof(stat_out->etag), "native-etag");
        }
        return MAGRATHEA_VFS_OK;
    }
    if (strcmp(rpc_name, "ReadRange") == 0) {
        if (!st->stored_data || strcmp(st->stored_key, key) != 0) {
            return MAGRATHEA_VFS_ERR_NOT_FOUND;
        }
        if ((size_t)offset >= st->stored_len) {
            *read_len_io = 0;
            return MAGRATHEA_VFS_OK;
        }
        size_t avail = st->stored_len - (size_t)offset;
        size_t take = *read_len_io < avail ? *read_len_io : avail;
        memcpy(read_buf, st->stored_data + offset, take);
        *read_len_io = take;
        return MAGRATHEA_VFS_OK;
    }
    if (strcmp(rpc_name, "AcquireLock") == 0) {
        if (st->locked) {
            return MAGRATHEA_VFS_ERR_LOCKED;
        }
        st->locked = true;
        snprintf(st->lock_token, sizeof(st->lock_token), "opaquelocktoken:native-1");
        snprintf(lock_token_io, lock_token_size, "%s", st->lock_token);
        return MAGRATHEA_VFS_OK;
    }
    if (strcmp(rpc_name, "ReleaseLock") == 0) {
        if (!st->locked || strcmp(lock_token_io, st->lock_token) != 0) {
            return MAGRATHEA_VFS_ERR_LOCKED;
        }
        st->locked = false;
        st->lock_token[0] = '\0';
        return MAGRATHEA_VFS_OK;
    }
    if (strcmp(rpc_name, "RenameObject") == 0) {
        if (!st->stored_data || strcmp(st->stored_key, key) != 0) {
            return MAGRATHEA_VFS_ERR_NOT_FOUND;
        }
        snprintf(st->stored_key, sizeof(st->stored_key), "%s", dest_key);
        return MAGRATHEA_VFS_OK;
    }
    if (strcmp(rpc_name, "DeleteObject") == 0) {
        if (!st->stored_data || strcmp(st->stored_key, key) != 0) {
            return MAGRATHEA_VFS_ERR_NOT_FOUND;
        }
        free(st->stored_data);
        st->stored_data = NULL;
        st->stored_len = 0;
        st->stored_key[0] = '\0';
        return MAGRATHEA_VFS_OK;
    }
    return MAGRATHEA_VFS_ERR_INVALID_ARG;
}

int main(void) {
    const magrathea_samba_vfs_table_t *vfs = magrathea_samba_vfs_get_table();
    assert(vfs != NULL);
    assert(strcmp(vfs->module_name, "vfs_magrathea") == 0);
    assert(strcmp(vfs->protocol_version, "magrathea.storage.samba.v1") == 0);

    /* 1. Path traversal & normalization bounds */
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    assert(magrathea_vfs_normalize_key("/docs/report.txt", key, sizeof(key)) == MAGRATHEA_VFS_OK);
    assert(strcmp(key, "docs/report.txt") == 0);
    assert(magrathea_vfs_normalize_key("/docs/../secret.txt", key, sizeof(key)) == MAGRATHEA_VFS_ERR_PATH_TRAVERSAL);
    assert(magrathea_vfs_normalize_key("docs\\win.txt", key, sizeof(key)) == MAGRATHEA_VFS_ERR_PATH_TRAVERSAL);

    /* 2. Dual identity + cryptographic delegation proof verification */
    magrathea_vfs_delegation_t valid_del;
    assert(magrathea_vfs_sign_delegation(
        "alice-delegation-secret",
        "samba-gw-1",
        "alice",
        1700000000LL,
        1700000300LL,
        "nonce-001",
        &valid_del,
        "gw-mtls-cred-1") == MAGRATHEA_VFS_OK);
    assert(strlen(valid_del.delegation_proof_hmac_hex) == MAGRATHEA_VFS_HMAC_HEX_LEN);

    /* Valid gateway + valid user proof -> OK */
    assert(magrathea_vfs_verify_delegation(
        &valid_del, "gw-mtls-cred-1", "alice-delegation-secret", 1700000050LL, 60) == MAGRATHEA_VFS_OK);

    /* Invalid gateway credential -> UNAUTHENTICATED */
    assert(magrathea_vfs_verify_delegation(
        &valid_del, "wrong-gw-cred", "alice-delegation-secret", 1700000050LL, 60) == MAGRATHEA_VFS_ERR_UNAUTHENTICATED);

    /* Valid gateway credential attempting to forge bob without bob's proof -> PERMISSION_DENIED */
    magrathea_vfs_delegation_t forged = valid_del;
    snprintf(forged.delegated_subject_id, sizeof(forged.delegated_subject_id), "bob");
    assert(magrathea_vfs_verify_delegation(
        &forged, "gw-mtls-cred-1", "bob-delegation-secret", 1700000050LL, 60) == MAGRATHEA_VFS_ERR_PERMISSION_DENIED);

    /* Expired delegation -> PERMISSION_DENIED */
    assert(magrathea_vfs_verify_delegation(
        &valid_del, "gw-mtls-cred-1", "alice-delegation-secret", 1700000500LL, 60) == MAGRATHEA_VFS_ERR_PERMISSION_DENIED);

    /* 3. End-to-end VFS operations + lock conflict + cancellation + bounds */
    magrathea_vfs_config_t cfg = {
        .gateway_host = "127.0.0.1",
        .gateway_port = 50051,
        .bucket = "shared-smb-bucket",
        .gateway_principal_id = "samba-gw-1",
        .gateway_credential = "gw-mtls-cred-1",
        .timeout_ms = 2000,
        .max_chunk_bytes = 65536
    };
    magrathea_vfs_client_t *client = magrathea_vfs_client_create(&cfg);
    assert(client != NULL);

    harness_state_t state;
    memset(&state, 0, sizeof(state));
    snprintf(state.expected_gateway_cred, sizeof(state.expected_gateway_cred), "gw-mtls-cred-1");
    snprintf(state.alice_secret, sizeof(state.alice_secret), "alice-delegation-secret");
    state.now_epoch_sec = 1700000050LL;
    magrathea_vfs_client_set_transport(client, harness_transport, &state);

    const uint8_t payload[] = "Magrathea Samba VFS Native ASan/UBSan Payload";
    assert(vfs->pwrite_fn(client, &valid_del, "/share/file.bin", payload, sizeof(payload) - 1, NULL) == MAGRATHEA_VFS_OK);

    magrathea_vfs_stat_t st_out;
    assert(vfs->stat_fn(client, &valid_del, "/share/file.bin", &st_out) == MAGRATHEA_VFS_OK);
    assert(st_out.exists && !st_out.is_directory && st_out.size_bytes == (int64_t)(sizeof(payload) - 1));

    uint8_t slice[16];
    size_t slice_len = 9;
    assert(vfs->pread_fn(client, &valid_del, "/share/file.bin", 10, slice, &slice_len) == MAGRATHEA_VFS_OK);
    assert(slice_len == 9 && memcmp(slice, "Samba VFS", 9) == 0);

    /* Lock enforcement */
    char token[64] = {0};
    assert(vfs->lock_fn(client, &valid_del, "/share/file.bin", token, sizeof(token)) == MAGRATHEA_VFS_OK);
    assert(vfs->pwrite_fn(client, &valid_del, "/share/file.bin", payload, 4, NULL) == MAGRATHEA_VFS_ERR_LOCKED);
    assert(vfs->pwrite_fn(client, &valid_del, "/share/file.bin", payload, sizeof(payload) - 1, token) == MAGRATHEA_VFS_OK);
    assert(vfs->unlock_fn(client, &valid_del, "/share/file.bin", token) == MAGRATHEA_VFS_OK);

    /* Rename + Unlink */
    assert(vfs->rename_fn(client, &valid_del, "/share/file.bin", "/share/moved.bin", NULL) == MAGRATHEA_VFS_OK);
    assert(vfs->stat_fn(client, &valid_del, "/share/moved.bin", &st_out) == MAGRATHEA_VFS_OK && st_out.exists);
    assert(vfs->unlink_fn(client, &valid_del, "/share/moved.bin", NULL) == MAGRATHEA_VFS_OK);
    assert(vfs->stat_fn(client, &valid_del, "/share/moved.bin", &st_out) == MAGRATHEA_VFS_OK && !st_out.exists);

    /* Oversized read rejected before transport */
    size_t oversized = 128 * 1024;
    assert(vfs->pread_fn(client, &valid_del, "/share/moved.bin", 0, slice, &oversized) == MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED);

    /* Cancellation fails closed immediately */
    magrathea_vfs_client_cancel(client);
    assert(magrathea_vfs_client_is_cancelled(client));
    assert(vfs->stat_fn(client, &valid_del, "/share/moved.bin", &st_out) == MAGRATHEA_VFS_ERR_CANCELLED);

    free(state.stored_data);
    magrathea_vfs_client_destroy(client);

    printf("MAGRATHEA_NATIVE_SAMBA_VFS_TESTS_OK protocol=%s abi=%s hmac=%s\n",
           vfs->protocol_version, vfs->abi_mode, valid_del.delegation_proof_hmac_hex);
    return 0;
}
