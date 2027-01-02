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
#define MAGRATHEA_VFS_MAX_CHUNK_BYTES (8U * 1024U * 1024U)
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
    MAGRATHEA_VFS_ERR_IO = -10,
    MAGRATHEA_VFS_ERR_ALREADY_EXISTS = -11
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
    int64_t total_bytes;
    int64_t free_bytes;
    int64_t object_count;
} magrathea_vfs_statvfs_t;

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

magrathea_vfs_status_t magrathea_vfs_normalize_key(
    const char *share_path,
    char *out_key,
    size_t out_key_size);

magrathea_vfs_status_t magrathea_vfs_sign_delegation(
    const char *subject_secret,
    const char *gateway_principal_id,
    const char *delegated_subject_id,
    int64_t issued_at_epoch_sec,
    int64_t expires_at_epoch_sec,
    const char *nonce,
    magrathea_vfs_delegation_t *out_envelope,
    const char *gateway_credential);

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

/* ── Core S3-Counterpart VFS Operations ── */

magrathea_vfs_status_t magrathea_vfs_stat(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    magrathea_vfs_stat_t *stat_out);

magrathea_vfs_status_t magrathea_vfs_mkdir(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path);

magrathea_vfs_status_t magrathea_vfs_listdir(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *dir_path,
    int32_t max_entries,
    const char *continuation_token,
    char *entries_buf_out,
    size_t *entries_len_io,
    char *next_token_out,
    size_t next_token_size);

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

/** Exclusive create (O_CREAT | O_EXCL -> S3 PutObject If-None-Match: *). */
magrathea_vfs_status_t magrathea_vfs_pwrite_exclusive(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const uint8_t *buf,
    size_t len);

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

/* ── Extended Attributes (S3 CopyObject MetadataDirective=REPLACE) ── */

magrathea_vfs_status_t magrathea_vfs_setxattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *attr_name,
    const uint8_t *value,
    size_t value_len,
    const char *lock_token);

magrathea_vfs_status_t magrathea_vfs_getxattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *attr_name,
    uint8_t *value_out,
    size_t *value_len_io);

magrathea_vfs_status_t magrathea_vfs_removexattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *attr_name,
    const char *lock_token);

magrathea_vfs_status_t magrathea_vfs_listxattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    char *names_buf_out,
    size_t *names_len_io);

magrathea_vfs_status_t magrathea_vfs_statvfs(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    magrathea_vfs_statvfs_t *statvfs_out);

/**
 * Commit a staged POSIX file descriptor to S3:
 *  - file_size <= max_chunk_bytes (8 MiB): single PutObject (or WriteExclusive).
 *  - file_size > max_chunk_bytes: streaming 8 MiB S3 Multipart Upload with abort on error.
 */
magrathea_vfs_status_t magrathea_vfs_commit_fd(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    int fd,
    int64_t file_size,
    bool exclusive,
    const char *lock_token);

/* ── S3 Multipart Upload Counterparts (Time Machine 8 MiB bands & sub-range deltas) ── */

magrathea_vfs_status_t magrathea_vfs_multipart_init(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *storage_class,
    const char *lock_token,
    char *upload_id_out,
    size_t upload_id_size);

magrathea_vfs_status_t magrathea_vfs_multipart_upload_part(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id,
    int32_t part_number,
    const uint8_t *part_buf,
    size_t part_len,
    char *part_etag_out,
    size_t part_etag_size);

magrathea_vfs_status_t magrathea_vfs_multipart_copy_part_range(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id,
    int32_t part_number,
    const char *source_share_path,
    int64_t start_offset_inclusive,
    int64_t end_offset_inclusive,
    char *part_etag_out,
    size_t part_etag_size);

magrathea_vfs_status_t magrathea_vfs_multipart_complete(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id,
    const char *parts_csv,
    const char *lock_token,
    char *final_etag_out,
    size_t final_etag_size);

magrathea_vfs_status_t magrathea_vfs_multipart_abort(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id);

#ifdef __cplusplus
}
#endif

#endif /* MAGRATHEA_VFS_BRIDGE_H */
