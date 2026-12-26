#include "magrathea_vfs_bridge.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* ── Self-contained FIPS 180-4 SHA-256 + RFC 2104 HMAC-SHA256 ── */

typedef struct {
    uint32_t state[8];
    uint64_t bitcount;
    uint8_t buffer[64];
    size_t buf_len;
} sha256_ctx_t;

static const uint32_t SHA256_K[64] = {
    0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U,
    0x3956c25bU, 0x59f111f1U, 0x923f82a4U, 0xab1c5ed5U,
    0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U,
    0x72be5d74U, 0x80deb1feU, 0x9bdc06a7U, 0xc19bf174U,
    0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU,
    0x2de92c6fU, 0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU,
    0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U,
    0xc6e00bf3U, 0xd5a79147U, 0x06ca6351U, 0x14292967U,
    0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU, 0x53380d13U,
    0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U,
    0xa2bfe8a1U, 0xa81a664bU, 0xc24b8b70U, 0xc76c51a3U,
    0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U,
    0x19a4c116U, 0x1e376c08U, 0x2748774cU, 0x34b0bcb5U,
    0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU, 0x682e6ff3U,
    0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U,
    0x90befffaU, 0xa4506cebU, 0xbef9a3f7U, 0xc67178f2U
};

static inline uint32_t rotr32(uint32_t x, uint32_t n) {
    return (x >> n) | (x << (32U - n));
}

static void sha256_transform(sha256_ctx_t *ctx, const uint8_t block[64]) {
    uint32_t w[64];
    for (int i = 0; i < 16; ++i) {
        w[i] = ((uint32_t)block[i * 4] << 24)
             | ((uint32_t)block[i * 4 + 1] << 16)
             | ((uint32_t)block[i * 4 + 2] << 8)
             | ((uint32_t)block[i * 4 + 3]);
    }
    for (int i = 16; i < 64; ++i) {
        uint32_t s0 = rotr32(w[i - 15], 7) ^ rotr32(w[i - 15], 18) ^ (w[i - 15] >> 3);
        uint32_t s1 = rotr32(w[i - 2], 17) ^ rotr32(w[i - 2], 19) ^ (w[i - 2] >> 10);
        w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }

    uint32_t a = ctx->state[0], b = ctx->state[1], c = ctx->state[2], d = ctx->state[3];
    uint32_t e = ctx->state[4], f = ctx->state[5], g = ctx->state[6], h = ctx->state[7];

    for (int i = 0; i < 64; ++i) {
        uint32_t s1 = rotr32(e, 6) ^ rotr32(e, 11) ^ rotr32(e, 25);
        uint32_t ch = (e & f) ^ ((~e) & g);
        uint32_t temp1 = h + s1 + ch + SHA256_K[i] + w[i];
        uint32_t s0 = rotr32(a, 2) ^ rotr32(a, 13) ^ rotr32(a, 22);
        uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
        uint32_t temp2 = s0 + maj;

        h = g; g = f; f = e; e = d + temp1;
        d = c; c = b; b = a; a = temp1 + temp2;
    }

    ctx->state[0] += a; ctx->state[1] += b; ctx->state[2] += c; ctx->state[3] += d;
    ctx->state[4] += e; ctx->state[5] += f; ctx->state[6] += g; ctx->state[7] += h;
}

static void sha256_init(sha256_ctx_t *ctx) {
    ctx->state[0] = 0x6a09e667U; ctx->state[1] = 0xbb67ae85U;
    ctx->state[2] = 0x3c6ef372U; ctx->state[3] = 0xa54ff53aU;
    ctx->state[4] = 0x510e527fU; ctx->state[5] = 0x9b05688cU;
    ctx->state[6] = 0x1f83d9abU; ctx->state[7] = 0x5be0cd19U;
    ctx->bitcount = 0;
    ctx->buf_len = 0;
}

static void sha256_update(sha256_ctx_t *ctx, const uint8_t *data, size_t len) {
    ctx->bitcount += (uint64_t)len * 8ULL;
    size_t offset = 0;
    if (ctx->buf_len > 0) {
        size_t take = 64 - ctx->buf_len;
        if (take > len) {
            take = len;
        }
        memcpy(ctx->buffer + ctx->buf_len, data, take);
        ctx->buf_len += take;
        offset += take;
        if (ctx->buf_len == 64) {
            sha256_transform(ctx, ctx->buffer);
            ctx->buf_len = 0;
        }
    }
    while (offset + 64 <= len) {
        sha256_transform(ctx, data + offset);
        offset += 64;
    }
    if (offset < len) {
        ctx->buf_len = len - offset;
        memcpy(ctx->buffer, data + offset, ctx->buf_len);
    }
}

static void sha256_final(sha256_ctx_t *ctx, uint8_t digest[32]) {
    ctx->buffer[ctx->buf_len++] = 0x80U;
    if (ctx->buf_len > 56) {
        memset(ctx->buffer + ctx->buf_len, 0, 64 - ctx->buf_len);
        sha256_transform(ctx, ctx->buffer);
        ctx->buf_len = 0;
    }
    memset(ctx->buffer + ctx->buf_len, 0, 56 - ctx->buf_len);
    for (int i = 0; i < 8; ++i) {
        ctx->buffer[56 + i] = (uint8_t)(ctx->bitcount >> (56 - 8 * i));
    }
    sha256_transform(ctx, ctx->buffer);
    for (int i = 0; i < 8; ++i) {
        digest[i * 4] = (uint8_t)(ctx->state[i] >> 24);
        digest[i * 4 + 1] = (uint8_t)(ctx->state[i] >> 16);
        digest[i * 4 + 2] = (uint8_t)(ctx->state[i] >> 8);
        digest[i * 4 + 3] = (uint8_t)(ctx->state[i]);
    }
}

static void hmac_sha256(
    const uint8_t *key, size_t key_len,
    const uint8_t *msg, size_t msg_len,
    uint8_t out_mac[32]) {
    uint8_t k_block[64];
    memset(k_block, 0, sizeof(k_block));
    if (key_len > 64) {
        sha256_ctx_t kctx;
        sha256_init(&kctx);
        sha256_update(&kctx, key, key_len);
        sha256_final(&kctx, k_block);
    } else {
        memcpy(k_block, key, key_len);
    }

    uint8_t ipad[64], opad[64];
    for (int i = 0; i < 64; ++i) {
        ipad[i] = k_block[i] ^ 0x36U;
        opad[i] = k_block[i] ^ 0x5cU;
    }

    uint8_t inner_digest[32];
    sha256_ctx_t ictx;
    sha256_init(&ictx);
    sha256_update(&ictx, ipad, 64);
    sha256_update(&ictx, msg, msg_len);
    sha256_final(&ictx, inner_digest);

    sha256_ctx_t octx;
    sha256_init(&octx);
    sha256_update(&octx, opad, 64);
    sha256_update(&octx, inner_digest, 32);
    sha256_final(&octx, out_mac);
}

static bool ct_str_equal(const char *a, const char *b) {
    if (!a || !b) {
        return false;
    }
    size_t la = strlen(a);
    size_t lb = strlen(b);
    if (la != lb) {
        return false;
    }
    uint8_t diff = 0;
    for (size_t i = 0; i < la; ++i) {
        diff |= (uint8_t)(a[i] ^ b[i]);
    }
    return diff == 0;
}

static void hex_encode(const uint8_t *in, size_t len, char *out) {
    static const char HEX[] = "0123456789abcdef";
    for (size_t i = 0; i < len; ++i) {
        out[i * 2] = HEX[(in[i] >> 4) & 0x0fU];
        out[i * 2 + 1] = HEX[in[i] & 0x0fU];
    }
    out[len * 2] = '\0';
}

/* ── Client Struct & Operations ── */

struct magrathea_vfs_client {
    char host[128];
    uint16_t port;
    char bucket[MAGRATHEA_VFS_MAX_BUCKET_LEN + 1];
    char gateway_principal_id[128];
    char gateway_credential[256];
    uint32_t timeout_ms;
    size_t max_chunk_bytes;
    bool cancelled;
    magrathea_vfs_transport_fn transport_fn;
    void *transport_ctx;
};

magrathea_vfs_status_t magrathea_vfs_normalize_key(
    const char *share_path,
    char *out_key,
    size_t out_key_size) {
    if (!share_path || !out_key || out_key_size < 2) {
        return MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    const char *p = share_path;
    while (*p == '/') {
        ++p;
    }
    size_t out_len = 0;
    size_t seg_start = 0;
    for (; *p != '\0'; ++p) {
        unsigned char ch = (unsigned char)*p;
        if (ch == '\\' || ch < 0x20U || ch == 0x7fU) {
            return MAGRATHEA_VFS_ERR_PATH_TRAVERSAL;
        }
        if (ch == '/') {
            size_t seg_len = out_len - seg_start;
            if (seg_len == 0) {
                return MAGRATHEA_VFS_ERR_PATH_TRAVERSAL;
            }
            if ((seg_len == 1 && out_key[seg_start] == '.')
                || (seg_len == 2 && out_key[seg_start] == '.' && out_key[seg_start + 1] == '.')) {
                return MAGRATHEA_VFS_ERR_PATH_TRAVERSAL;
            }
            if (out_len + 1 >= out_key_size || out_len + 1 > MAGRATHEA_VFS_MAX_KEY_LEN) {
                return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
            }
            out_key[out_len++] = '/';
            seg_start = out_len;
        } else {
            if (out_len + 1 >= out_key_size || out_len + 1 > MAGRATHEA_VFS_MAX_KEY_LEN) {
                return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
            }
            out_key[out_len++] = (char)ch;
        }
    }
    size_t last_seg_len = out_len - seg_start;
    if ((last_seg_len == 1 && out_key[seg_start] == '.')
        || (last_seg_len == 2 && out_key[seg_start] == '.' && out_key[seg_start + 1] == '.')) {
        return MAGRATHEA_VFS_ERR_PATH_TRAVERSAL;
    }
    out_key[out_len] = '\0';
    return MAGRATHEA_VFS_OK;
}

magrathea_vfs_status_t magrathea_vfs_sign_delegation(
    const char *subject_secret,
    const char *gateway_principal_id,
    const char *delegated_subject_id,
    int64_t issued_at_epoch_sec,
    int64_t expires_at_epoch_sec,
    const char *nonce,
    magrathea_vfs_delegation_t *out_envelope,
    const char *gateway_credential) {
    if (!subject_secret || !*subject_secret || !gateway_principal_id || !*gateway_principal_id
        || !delegated_subject_id || !*delegated_subject_id || !nonce || !*nonce
        || !out_envelope || !gateway_credential || !*gateway_credential) {
        return MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    if (strcmp(gateway_principal_id, delegated_subject_id) == 0) {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    if (issued_at_epoch_sec <= 0 || expires_at_epoch_sec <= issued_at_epoch_sec) {
        return MAGRATHEA_VFS_ERR_INVALID_ARG;
    }

    char canonical[512];
    int written = snprintf(
        canonical, sizeof(canonical),
        "%s|%s|%lld|%lld|%s",
        gateway_principal_id,
        delegated_subject_id,
        (long long)issued_at_epoch_sec,
        (long long)expires_at_epoch_sec,
        nonce);
    if (written <= 0 || (size_t)written >= sizeof(canonical)) {
        return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
    }

    uint8_t mac[32];
    hmac_sha256(
        (const uint8_t *)subject_secret, strlen(subject_secret),
        (const uint8_t *)canonical, (size_t)written,
        mac);

    memset(out_envelope, 0, sizeof(*out_envelope));
    snprintf(out_envelope->gateway_principal_id, sizeof(out_envelope->gateway_principal_id),
             "%s", gateway_principal_id);
    snprintf(out_envelope->gateway_credential, sizeof(out_envelope->gateway_credential),
             "%s", gateway_credential);
    snprintf(out_envelope->delegated_subject_id, sizeof(out_envelope->delegated_subject_id),
             "%s", delegated_subject_id);
    hex_encode(mac, sizeof(mac), out_envelope->delegation_proof_hmac_hex);
    out_envelope->issued_at_epoch_sec = issued_at_epoch_sec;
    out_envelope->expires_at_epoch_sec = expires_at_epoch_sec;
    snprintf(out_envelope->nonce, sizeof(out_envelope->nonce), "%s", nonce);
    return MAGRATHEA_VFS_OK;
}

magrathea_vfs_status_t magrathea_vfs_verify_delegation(
    const magrathea_vfs_delegation_t *envelope,
    const char *expected_gateway_credential,
    const char *subject_secret,
    int64_t now_epoch_sec,
    int64_t max_skew_sec) {
    if (!envelope || !expected_gateway_credential || !*expected_gateway_credential) {
        return MAGRATHEA_VFS_ERR_UNAUTHENTICATED;
    }
    if (!ct_str_equal(envelope->gateway_credential, expected_gateway_credential)) {
        return MAGRATHEA_VFS_ERR_UNAUTHENTICATED;
    }
    if (!subject_secret || !*subject_secret || envelope->delegated_subject_id[0] == '\0') {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    if (strcmp(envelope->gateway_principal_id, envelope->delegated_subject_id) == 0) {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    if (envelope->issued_at_epoch_sec <= 0
        || envelope->expires_at_epoch_sec <= envelope->issued_at_epoch_sec
        || now_epoch_sec > envelope->expires_at_epoch_sec + max_skew_sec
        || envelope->issued_at_epoch_sec > now_epoch_sec + max_skew_sec) {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }

    magrathea_vfs_delegation_t expected;
    magrathea_vfs_status_t st = magrathea_vfs_sign_delegation(
        subject_secret,
        envelope->gateway_principal_id,
        envelope->delegated_subject_id,
        envelope->issued_at_epoch_sec,
        envelope->expires_at_epoch_sec,
        envelope->nonce,
        &expected,
        expected_gateway_credential);
    if (st != MAGRATHEA_VFS_OK) {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    if (!ct_str_equal(envelope->delegation_proof_hmac_hex, expected.delegation_proof_hmac_hex)) {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    return MAGRATHEA_VFS_OK;
}

magrathea_vfs_client_t *magrathea_vfs_client_create(const magrathea_vfs_config_t *config) {
    if (!config || !config->bucket || !*config->bucket
        || !config->gateway_principal_id || !*config->gateway_principal_id
        || !config->gateway_credential || !*config->gateway_credential) {
        return NULL;
    }
    if (strlen(config->bucket) > MAGRATHEA_VFS_MAX_BUCKET_LEN) {
        return NULL;
    }
    magrathea_vfs_client_t *client = (magrathea_vfs_client_t *)calloc(1, sizeof(*client));
    if (!client) {
        return NULL;
    }
    snprintf(client->host, sizeof(client->host), "%s",
             config->gateway_host ? config->gateway_host : "127.0.0.1");
    client->port = config->gateway_port;
    snprintf(client->bucket, sizeof(client->bucket), "%s", config->bucket);
    snprintf(client->gateway_principal_id, sizeof(client->gateway_principal_id),
             "%s", config->gateway_principal_id);
    snprintf(client->gateway_credential, sizeof(client->gateway_credential),
             "%s", config->gateway_credential);
    client->timeout_ms = config->timeout_ms > 0 ? config->timeout_ms : 5000U;
    client->max_chunk_bytes = (config->max_chunk_bytes > 0 && config->max_chunk_bytes <= MAGRATHEA_VFS_MAX_CHUNK_BYTES)
        ? config->max_chunk_bytes
        : MAGRATHEA_VFS_MAX_CHUNK_BYTES;
    return client;
}

void magrathea_vfs_client_destroy(magrathea_vfs_client_t *client) {
    if (!client) {
        return;
    }
    memset(client->gateway_credential, 0, sizeof(client->gateway_credential));
    free(client);
}

void magrathea_vfs_client_cancel(magrathea_vfs_client_t *client) {
    if (client) {
        client->cancelled = true;
    }
}

bool magrathea_vfs_client_is_cancelled(const magrathea_vfs_client_t *client) {
    return client ? client->cancelled : true;
}

void magrathea_vfs_client_set_transport(
    magrathea_vfs_client_t *client,
    magrathea_vfs_transport_fn fn,
    void *ctx) {
    if (!client) {
        return;
    }
    client->transport_fn = fn;
    client->transport_ctx = ctx;
}

static magrathea_vfs_status_t check_ready(
    const magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation) {
    if (!client || !delegation) {
        return MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    if (client->cancelled) {
        return MAGRATHEA_VFS_ERR_CANCELLED;
    }
    if (!client->transport_fn) {
        return MAGRATHEA_VFS_ERR_IO;
    }
    if (delegation->delegation_proof_hmac_hex[0] == '\0'
        || delegation->delegated_subject_id[0] == '\0') {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    return MAGRATHEA_VFS_OK;
}

magrathea_vfs_status_t magrathea_vfs_stat(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    magrathea_vfs_stat_t *stat_out) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !stat_out) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }
    return client->transport_fn(
        client->transport_ctx, "Stat", delegation, client->bucket, key, NULL,
        0, NULL, 0, NULL, NULL, stat_out, NULL, 0);
}

magrathea_vfs_status_t magrathea_vfs_pread(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    int64_t offset,
    uint8_t *buf,
    size_t *len_io) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !buf || !len_io || offset < 0) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    if (*len_io > client->max_chunk_bytes) {
        return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    return client->transport_fn(
        client->transport_ctx, "ReadRange", delegation, client->bucket, key, NULL,
        offset, NULL, 0, buf, len_io, NULL, NULL, 0);
}

magrathea_vfs_status_t magrathea_vfs_pwrite(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const uint8_t *buf,
    size_t len,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || (len > 0 && !buf)) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    if (len > client->max_chunk_bytes) {
        return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char token_buf[128] = {0};
    if (lock_token) {
        snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
    }
    return client->transport_fn(
        client->transport_ctx, "WriteObject", delegation, client->bucket, key, NULL,
        0, buf, len, NULL, NULL, NULL, token_buf, sizeof(token_buf));
}

magrathea_vfs_status_t magrathea_vfs_rename(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *src_path,
    const char *dst_path,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }
    char src_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    char dst_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(src_path, src_key, sizeof(src_key));
    if (st != MAGRATHEA_VFS_OK || src_key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    st = magrathea_vfs_normalize_key(dst_path, dst_key, sizeof(dst_key));
    if (st != MAGRATHEA_VFS_OK || dst_key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char token_buf[128] = {0};
    if (lock_token) {
        snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
    }
    return client->transport_fn(
        client->transport_ctx, "RenameObject", delegation, client->bucket, src_key, dst_key,
        0, NULL, 0, NULL, NULL, NULL, token_buf, sizeof(token_buf));
}

magrathea_vfs_status_t magrathea_vfs_unlink(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char token_buf[128] = {0};
    if (lock_token) {
        snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
    }
    return client->transport_fn(
        client->transport_ctx, "DeleteObject", delegation, client->bucket, key, NULL,
        0, NULL, 0, NULL, NULL, NULL, token_buf, sizeof(token_buf));
}

magrathea_vfs_status_t magrathea_vfs_acquire_lock(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    char *lock_token_out,
    size_t lock_token_size) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !lock_token_out || lock_token_size < 16) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    return client->transport_fn(
        client->transport_ctx, "AcquireLock", delegation, client->bucket, key, NULL,
        0, NULL, 0, NULL, NULL, NULL, lock_token_out, lock_token_size);
}

magrathea_vfs_status_t magrathea_vfs_release_lock(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !lock_token || !*lock_token) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char token_buf[128];
    snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
    return client->transport_fn(
        client->transport_ctx, "ReleaseLock", delegation, client->bucket, key, NULL,
        0, NULL, 0, NULL, NULL, NULL, token_buf, sizeof(token_buf));
}
