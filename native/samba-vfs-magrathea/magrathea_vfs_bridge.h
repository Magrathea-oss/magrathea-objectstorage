#ifndef MAGRATHEA_VFS_BRIDGE_H
#define MAGRATHEA_VFS_BRIDGE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MAGRATHEA_VFS_PROTOCOL_VERSION "magrathea.storage.samba.v1"
#define MAGRATHEA_VFS_MAX_BUCKET_LEN 63
#define MAGRATHEA_VFS_MAX_KEY_LEN 1024
#define MAGRATHEA_VFS_MAX_CHUNK_BYTES (4U * 1024U * 1024U)
#define MAGRATHEA_VFS_HMAC_HEX_LEN 64

typedef enum {
    MAGRATHEA_VFS_OK = 0,
    MAGRATHEA_VFS_ERR_INVALID_ARG = -1,
    MAGRATHEA_VFS_ERR_PATH_TRAVERSAL = -2,
    MAGRATHEA_VFS_ERR_UNAUTHENTICATED = -3,
    MAGRATHEA_VFS_ERR_PERMISSION_DENIED = -4,
    MAGRATHEA_VFS_ERR_NOT_FOUND = -5,
    MAGRATHEA_VFS_ERR_LOCKED = -6,
    MAGRATHEA_VFS_ERR_TIMEOUT = -7,
    MAGRATHEA_VFS_ERR_CANCELLED = -8,
    MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED = -9,
    MAGRATHEA_VFS_ERR_IO = -10
} magrathea_vfs_status_t;

typedef struct {
    char gateway_principal_id[128];
    char gateway_credential[256];
    char delegated_subject_id[128];
    char delegation_proof_hmac_hex[MAGRATHEA_VFS_HMAC_HEX_LEN + 1];
    int64_t issued_at_epoch_sec;
    int64_t expires_at_epoch_sec;
    char nonce[64];
} magrathea_vfs_delegation_t;

typedef struct {
    bool exists;
    bool is_directory;
    int64_t size_bytes;
    int64_t mtime_epoch_sec;
    char etag[128];
} magrathea_vfs_stat_t;

typedef struct {
    const char *gateway_host;
    uint16_t gateway_port;
    const char *bucket;
    const char *gateway_principal_id;
    const char *gateway_credential;
    uint32_t timeout_ms;
    size_t max_chunk_bytes;
} magrathea_vfs_config_t;

typedef struct magrathea_vfs_client magrathea_vfs_client_t;

/**
 * Normalizes a Samba share-relative path into an S3 object key.
 * Rejects "..", backslashes, NUL bytes, and keys longer than 1024 bytes.
 */
magrathea_vfs_status_t magrathea_vfs_normalize_key(
    const char *share_path,
    char *out_key,
    size_t out_key_size);

/**
 * Computes the canonical HMAC-SHA256 delegation proof hex digest matching
 * HmacDelegatedContextVerifier.computeDelegationProofHex in the Java gRPC gateway:
 *   HMAC-SHA256(subject_secret, "gateway|subject|issued|expires|nonce")
 */
magrathea_vfs_status_t magrathea_vfs_sign_delegation(
    const char *subject_secret,
    const char *gateway_principal_id,
    const char *delegated_subject_id,
    int64_t issued_at_epoch_sec,
    int64_t expires_at_epoch_sec,
    const char *nonce,
    magrathea_vfs_delegation_t *out_envelope,
    const char *gateway_credential);

/**
 * Verifies a delegation envelope in constant time (distinct from gateway auth).
 */
magrathea_vfs_status_t magrathea_vfs_verify_delegation(
    const magrathea_vfs_delegation_t *envelope,
    const char *expected_gateway_credential,
    const char *subject_secret,
    int64_t now_epoch_sec,
    int64_t max_skew_sec);

magrathea_vfs_client_t *magrathea_vfs_client_create(const magrathea_vfs_config_t *config);
void magrathea_vfs_client_destroy(magrathea_vfs_client_t *client);
void magrathea_vfs_client_cancel(magrathea_vfs_client_t *client);
bool magrathea_vfs_client_is_cancelled(const magrathea_vfs_client_t *client);

/**
 * Transport callback hook allowing either a live gRPC/socket bridge or deterministic
 * loopback harness without duplicating path, framing, bounds, or delegation checks.
 */
typedef magrathea_vfs_status_t (*magrathea_vfs_transport_fn)(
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
    size_t lock_token_size);

void magrathea_vfs_client_set_transport(
    magrathea_vfs_client_t *client,
    magrathea_vfs_transport_fn fn,
    void *ctx);

magrathea_vfs_status_t magrathea_vfs_stat(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    magrathea_vfs_stat_t *stat_out);

magrathea_vfs_status_t magrathea_vfs_pread(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    int64_t offset,
    uint8_t *buf,
    size_t *len_io);

magrathea_vfs_status_t magrathea_vfs_pwrite(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const uint8_t *buf,
    size_t len,
    const char *lock_token);

magrathea_vfs_status_t magrathea_vfs_rename(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *src_path,
    const char *dst_path,
    const char *lock_token);

magrathea_vfs_status_t magrathea_vfs_unlink(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *lock_token);

magrathea_vfs_status_t magrathea_vfs_acquire_lock(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    char *lock_token_out,
    size_t lock_token_size);

magrathea_vfs_status_t magrathea_vfs_release_lock(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *lock_token);

#ifdef __cplusplus
}
#endif

#endif /* MAGRATHEA_VFS_BRIDGE_H */
