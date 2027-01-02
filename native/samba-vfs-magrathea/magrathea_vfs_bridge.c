#define _POSIX_C_SOURCE 200809L
#include "magrathea_vfs_bridge.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>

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

/* ── Client Struct & Built-in POSIX TCP MVFS1 Wire Transport ── */

struct magrathea_vfs_client {
    char host[128];
    uint16_t port;
    char bucket[MAGRATHEA_VFS_MAX_BUCKET_LEN + 1];
    char gateway_principal_id[128];
    char gateway_credential[256];
    uint32_t timeout_ms;
    size_t max_chunk_bytes;
    bool cancelled;
    int sock_fd;
    pthread_mutex_t io_lock;
    magrathea_vfs_transport_fn transport_fn;
    void *transport_ctx;
};

static void close_client_socket(magrathea_vfs_client_t *client) {
    if (client && client->sock_fd >= 0) {
        close(client->sock_fd);
        client->sock_fd = -1;
    }
}

static int ensure_connected(magrathea_vfs_client_t *client) {
    if (client->sock_fd >= 0) {
        return client->sock_fd;
    }
    if (client->port == 0) {
        return -1;
    }
    struct addrinfo hints;
    struct addrinfo *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    char port_str[16];
    snprintf(port_str, sizeof(port_str), "%u", (unsigned)client->port);
    if (getaddrinfo(client->host, port_str, &hints, &res) != 0 || !res) {
        return -1;
    }
    int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) {
        freeaddrinfo(res);
        return -1;
    }
    struct timeval tv;
    tv.tv_sec = (time_t)(client->timeout_ms / 1000U);
    tv.tv_usec = (suseconds_t)((client->timeout_ms % 1000U) * 1000U);
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    if (connect(fd, res->ai_addr, res->ai_addrlen) != 0) {
        close(fd);
        freeaddrinfo(res);
        return -1;
    }
    freeaddrinfo(res);
    client->sock_fd = fd;
    return fd;
}

static bool write_all(int fd, const uint8_t *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = send(fd, buf + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (n == 0) {
            return false;
        }
        sent += (size_t)n;
    }
    return true;
}

static bool read_all(int fd, uint8_t *buf, size_t len) {
    size_t got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, len - got, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (n == 0) {
            return false;
        }
        got += (size_t)n;
    }
    return true;
}

static bool write_u8(int fd, uint8_t v) {
    return write_all(fd, &v, 1);
}

static bool write_u16_be(int fd, uint16_t v) {
    uint8_t b[2] = { (uint8_t)(v >> 8), (uint8_t)(v & 0xffU) };
    return write_all(fd, b, 2);
}

static bool write_u32_be(int fd, uint32_t v) {
    uint8_t b[4] = {
        (uint8_t)(v >> 24), (uint8_t)(v >> 16), (uint8_t)(v >> 8), (uint8_t)(v & 0xffU)
    };
    return write_all(fd, b, 4);
}

static bool write_i64_be(int fd, int64_t val) {
    uint64_t v = (uint64_t)val;
    uint8_t b[8] = {
        (uint8_t)(v >> 56), (uint8_t)(v >> 48), (uint8_t)(v >> 40), (uint8_t)(v >> 32),
        (uint8_t)(v >> 24), (uint8_t)(v >> 16), (uint8_t)(v >> 8),  (uint8_t)(v & 0xffU)
    };
    return write_all(fd, b, 8);
}

static bool write_str(int fd, const char *s) {
    size_t len = s ? strlen(s) : 0;
    if (len > 65535U) {
        return false;
    }
    if (!write_u16_be(fd, (uint16_t)len)) {
        return false;
    }
    return len == 0 || write_all(fd, (const uint8_t *)s, len);
}

static bool read_u32_be(int fd, uint32_t *out) {
    uint8_t b[4];
    if (!read_all(fd, b, 4)) {
        return false;
    }
    *out = ((uint32_t)b[0] << 24) | ((uint32_t)b[1] << 16)
         | ((uint32_t)b[2] << 8)  | (uint32_t)b[3];
    return true;
}

static bool read_i64_be(int fd, int64_t *out) {
    uint8_t b[8];
    if (!read_all(fd, b, 8)) {
        return false;
    }
    uint64_t v = ((uint64_t)b[0] << 56) | ((uint64_t)b[1] << 48)
               | ((uint64_t)b[2] << 40) | ((uint64_t)b[3] << 32)
               | ((uint64_t)b[4] << 24) | ((uint64_t)b[5] << 16)
               | ((uint64_t)b[6] << 8)  | (uint64_t)b[7];
    *out = (int64_t)v;
    return true;
}

typedef struct {
    int32_t status;
    bool exists;
    bool is_dir;
    int64_t size_bytes;
    int64_t mtime_epoch_sec;
    char str_out[256];
    uint8_t *payload;
    size_t payload_len;
} wire_response_t;

static magrathea_vfs_status_t tcp_rpc_call(
    magrathea_vfs_client_t *client,
    const char *op,
    const magrathea_vfs_delegation_t *del,
    const char *key,
    const char *str2,
    const char *str3,
    int64_t arg1,
    int64_t arg2,
    uint8_t flags,
    const uint8_t *payload,
    size_t payload_len,
    wire_response_t *resp_out) {
    memset(resp_out, 0, sizeof(*resp_out));
    pthread_mutex_lock(&client->io_lock);

    for (int attempt = 0; attempt < 2; ++attempt) {
        if (client->cancelled) {
            pthread_mutex_unlock(&client->io_lock);
            return MAGRATHEA_VFS_ERR_CANCELLED;
        }
        int fd = ensure_connected(client);
        if (fd < 0) {
            pthread_mutex_unlock(&client->io_lock);
            return MAGRATHEA_VFS_ERR_IO;
        }
        bool ok = write_all(fd, (const uint8_t *)"MVFS1", 5)
            && write_str(fd, op)
            && write_str(fd, del->gateway_principal_id)
            && write_str(fd, del->gateway_credential)
            && write_str(fd, del->delegated_subject_id)
            && write_str(fd, del->delegation_proof_hmac_hex)
            && write_i64_be(fd, del->issued_at_epoch_sec)
            && write_i64_be(fd, del->expires_at_epoch_sec)
            && write_str(fd, del->nonce)
            && write_str(fd, client->bucket)
            && write_str(fd, key ? key : "")
            && write_str(fd, str2 ? str2 : "")
            && write_str(fd, str3 ? str3 : "")
            && write_i64_be(fd, arg1)
            && write_i64_be(fd, arg2)
            && write_u8(fd, flags)
            && write_u32_be(fd, (uint32_t)payload_len)
            && (payload_len == 0 || write_all(fd, payload, payload_len));
        if (!ok) {
            close_client_socket(client);
            continue;
        }

        uint8_t magic[5];
        uint32_t raw_status = 0;
        uint8_t ex_dir[2];
        uint8_t str_len_b[2];
        uint32_t body_len = 0;
        if (!read_all(fd, magic, 5) || memcmp(magic, "MVFS1", 5) != 0
            || !read_u32_be(fd, &raw_status)
            || !read_all(fd, ex_dir, 2)
            || !read_i64_be(fd, &resp_out->size_bytes)
            || !read_i64_be(fd, &resp_out->mtime_epoch_sec)
            || !read_all(fd, str_len_b, 2)) {
            close_client_socket(client);
            continue;
        }
        resp_out->status = (int32_t)raw_status;
        resp_out->exists = ex_dir[0] != 0;
        resp_out->is_dir = ex_dir[1] != 0;
        uint16_t slen = (uint16_t)(((uint16_t)str_len_b[0] << 8) | str_len_b[1]);
        if (slen > 0) {
            uint8_t *sbuf = (uint8_t *)malloc(slen + 1U);
            if (!sbuf || !read_all(fd, sbuf, slen)) {
                free(sbuf);
                close_client_socket(client);
                pthread_mutex_unlock(&client->io_lock);
                return MAGRATHEA_VFS_ERR_IO;
            }
            sbuf[slen] = '\0';
            snprintf(resp_out->str_out, sizeof(resp_out->str_out), "%s", (const char *)sbuf);
            free(sbuf);
        }
        if (!read_u32_be(fd, &body_len) || body_len > 16U * 1024U * 1024U) {
            close_client_socket(client);
            pthread_mutex_unlock(&client->io_lock);
            return MAGRATHEA_VFS_ERR_IO;
        }
        if (body_len > 0) {
            resp_out->payload = (uint8_t *)malloc(body_len);
            if (!resp_out->payload || !read_all(fd, resp_out->payload, body_len)) {
                free(resp_out->payload);
                resp_out->payload = NULL;
                close_client_socket(client);
                pthread_mutex_unlock(&client->io_lock);
                return MAGRATHEA_VFS_ERR_IO;
            }
            resp_out->payload_len = body_len;
        }
        pthread_mutex_unlock(&client->io_lock);
        return (magrathea_vfs_status_t)resp_out->status;
    }
    pthread_mutex_unlock(&client->io_lock);
    return MAGRATHEA_VFS_ERR_IO;
}

static void free_wire_response(wire_response_t *r) {
    if (r && r->payload) {
        free(r->payload);
        r->payload = NULL;
        r->payload_len = 0;
    }
}

/* ── Normalization & Delegation Proofs ── */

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
    client->timeout_ms = config->timeout_ms > 0 ? config->timeout_ms : 10000U;
    client->max_chunk_bytes = (config->max_chunk_bytes > 0 && config->max_chunk_bytes <= MAGRATHEA_VFS_MAX_CHUNK_BYTES)
        ? config->max_chunk_bytes
        : MAGRATHEA_VFS_MAX_CHUNK_BYTES;
    client->sock_fd = -1;
    pthread_mutex_init(&client->io_lock, NULL);
    return client;
}

void magrathea_vfs_client_destroy(magrathea_vfs_client_t *client) {
    if (!client) {
        return;
    }
    pthread_mutex_lock(&client->io_lock);
    close_client_socket(client);
    pthread_mutex_unlock(&client->io_lock);
    pthread_mutex_destroy(&client->io_lock);
    memset(client->gateway_credential, 0, sizeof(client->gateway_credential));
    free(client);
}

void magrathea_vfs_client_cancel(magrathea_vfs_client_t *client) {
    if (client) {
        pthread_mutex_lock(&client->io_lock);
        client->cancelled = true;
        close_client_socket(client);
        pthread_mutex_unlock(&client->io_lock);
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
    if (!client->transport_fn && client->port == 0) {
        return MAGRATHEA_VFS_ERR_IO;
    }
    if (delegation->delegation_proof_hmac_hex[0] == '\0'
        || delegation->delegated_subject_id[0] == '\0') {
        return MAGRATHEA_VFS_ERR_PERMISSION_DENIED;
    }
    return MAGRATHEA_VFS_OK;
}

/* ── Core S3-Counterpart Operations ── */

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
    if (client->transport_fn) {
        return client->transport_fn(
            client->transport_ctx, "Stat", delegation, client->bucket, key, NULL,
            0, NULL, 0, NULL, NULL, stat_out, NULL, 0);
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "Stat", delegation, key, NULL, NULL, 0, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        memset(stat_out, 0, sizeof(*stat_out));
        stat_out->exists = resp.exists;
        stat_out->is_directory = resp.is_dir;
        stat_out->size_bytes = resp.size_bytes;
        stat_out->mtime_epoch_sec = resp.mtime_epoch_sec;
        snprintf(stat_out->etag, sizeof(stat_out->etag), "%.127s", resp.str_out);
    }
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_mkdir(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "MakeDir", delegation, key, NULL, NULL, 0, 0, 0, NULL, 0, &resp);
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_listdir(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *dir_path,
    int32_t max_entries,
    const char *continuation_token,
    char *entries_buf_out,
    size_t *entries_len_io,
    char *next_token_out,
    size_t next_token_size) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !entries_buf_out || !entries_len_io || *entries_len_io < 2) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(dir_path ? dir_path : "/", key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "ListDir", delegation, key, continuation_token, NULL,
                      max_entries > 0 ? max_entries : 1000, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        size_t copy_len = resp.payload_len < (*entries_len_io - 1U)
            ? resp.payload_len
            : (*entries_len_io - 1U);
        if (copy_len > 0 && resp.payload) {
            memcpy(entries_buf_out, resp.payload, copy_len);
        }
        entries_buf_out[copy_len] = '\0';
        *entries_len_io = copy_len;
        if (next_token_out && next_token_size > 0) {
            snprintf(next_token_out, next_token_size, "%s", resp.str_out);
        }
    }
    free_wire_response(&resp);
    return st;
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
    if (client->transport_fn) {
        return client->transport_fn(
            client->transport_ctx, "ReadRange", delegation, client->bucket, key, NULL,
            offset, NULL, 0, buf, len_io, NULL, NULL, 0);
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "ReadRange", delegation, key, NULL, NULL,
                      offset, (int64_t)(*len_io), 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        size_t take = resp.payload_len <= *len_io ? resp.payload_len : *len_io;
        if (take > 0 && resp.payload) {
            memcpy(buf, resp.payload, take);
        }
        *len_io = take;
    }
    free_wire_response(&resp);
    return st;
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
    if (client->transport_fn) {
        char token_buf[128] = {0};
        if (lock_token) {
            snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
        }
        return client->transport_fn(
            client->transport_ctx, "WriteObject", delegation, client->bucket, key, NULL,
            0, buf, len, NULL, NULL, NULL, token_buf, sizeof(token_buf));
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "WriteObject", delegation, key, "STANDARD", lock_token,
                      0, 0, 0, buf, len, &resp);
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_pwrite_exclusive(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const uint8_t *buf,
    size_t len) {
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
    wire_response_t resp;
    st = tcp_rpc_call(client, "WriteExclusive", delegation, key, "STANDARD", NULL,
                      0, 0, 0x02U, buf, len, &resp);
    free_wire_response(&resp);
    return st;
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
    if (client->transport_fn) {
        char token_buf[128] = {0};
        if (lock_token) {
            snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
        }
        return client->transport_fn(
            client->transport_ctx, "RenameObject", delegation, client->bucket, src_key, dst_key,
            0, NULL, 0, NULL, NULL, NULL, token_buf, sizeof(token_buf));
    }
    wire_response_t resp;
    /* POSIX / Time Machine renameat overwrites target atomically (flags bit 0 = 1) */
    st = tcp_rpc_call(client, "RenameObject", delegation, src_key, dst_key, lock_token,
                      0, 0, 0x01U, NULL, 0, &resp);
    free_wire_response(&resp);
    return st;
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
    if (client->transport_fn) {
        char token_buf[128] = {0};
        if (lock_token) {
            snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
        }
        return client->transport_fn(
            client->transport_ctx, "DeleteObject", delegation, client->bucket, key, NULL,
            0, NULL, 0, NULL, NULL, NULL, token_buf, sizeof(token_buf));
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "DeleteObject", delegation, key, NULL, lock_token,
                      0, 0, 0, NULL, 0, &resp);
    free_wire_response(&resp);
    return st;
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
    if (client->transport_fn) {
        return client->transport_fn(
            client->transport_ctx, "AcquireLock", delegation, client->bucket, key, NULL,
            0, NULL, 0, NULL, NULL, NULL, lock_token_out, lock_token_size);
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "AcquireLock", delegation, key, NULL, NULL,
                      120, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        snprintf(lock_token_out, lock_token_size, "%s", resp.str_out);
    }
    free_wire_response(&resp);
    return st;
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
    if (client->transport_fn) {
        char token_buf[128];
        snprintf(token_buf, sizeof(token_buf), "%s", lock_token);
        return client->transport_fn(
            client->transport_ctx, "ReleaseLock", delegation, client->bucket, key, NULL,
            0, NULL, 0, NULL, NULL, NULL, token_buf, sizeof(token_buf));
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "ReleaseLock", delegation, key, NULL, lock_token,
                      0, 0, 0, NULL, 0, &resp);
    free_wire_response(&resp);
    return st;
}

/* ── Extended Attributes (S3 userMetadata) ── */

magrathea_vfs_status_t magrathea_vfs_setxattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *attr_name,
    const uint8_t *value,
    size_t value_len,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !attr_name || !*attr_name || (value_len > 0 && !value)) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "SetXattr", delegation, key, attr_name, lock_token,
                      0, 0, 0, value, value_len, &resp);
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_getxattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *attr_name,
    uint8_t *value_out,
    size_t *value_len_io) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !attr_name || !*attr_name || !value_out || !value_len_io) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "GetXattr", delegation, key, attr_name, NULL,
                      0, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        if (resp.payload_len > *value_len_io) {
            free_wire_response(&resp);
            return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
        }
        if (resp.payload_len > 0 && resp.payload) {
            memcpy(value_out, resp.payload, resp.payload_len);
        }
        *value_len_io = resp.payload_len;
    }
    free_wire_response(&resp);
    return st;
}

/* ── S3 Multipart Upload Operations ── */

magrathea_vfs_status_t magrathea_vfs_multipart_init(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *storage_class,
    const char *lock_token,
    char *upload_id_out,
    size_t upload_id_size) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !upload_id_out || upload_id_size < 16) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "MultipartInit", delegation, key,
                      storage_class ? storage_class : "PLAIN", lock_token,
                      0, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        snprintf(upload_id_out, upload_id_size, "%s", resp.str_out);
    }
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_multipart_upload_part(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id,
    int32_t part_number,
    const uint8_t *part_buf,
    size_t part_len,
    char *part_etag_out,
    size_t part_etag_size) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !upload_id || !*upload_id || part_number < 1
        || (part_len > 0 && !part_buf) || !part_etag_out || part_etag_size < 8) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    if (part_len > client->max_chunk_bytes) {
        return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "MultipartUploadPart", delegation, key, upload_id, NULL,
                      (int64_t)part_number, 0, 0, part_buf, part_len, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        snprintf(part_etag_out, part_etag_size, "%s", resp.str_out);
    }
    free_wire_response(&resp);
    return st;
}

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
    size_t part_etag_size) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !upload_id || !*upload_id || part_number < 1
        || start_offset_inclusive < 0 || end_offset_inclusive < start_offset_inclusive
        || !part_etag_out || part_etag_size < 8) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    char src_key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    st = magrathea_vfs_normalize_key(source_share_path ? source_share_path : share_path, src_key, sizeof(src_key));
    if (st != MAGRATHEA_VFS_OK || src_key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    uint64_t packed_arg2 = (((uint64_t)(uint32_t)part_number) << 32)
                         | ((uint64_t)end_offset_inclusive & 0xFFFFFFFFULL);
    wire_response_t resp;
    st = tcp_rpc_call(client, "MultipartCopyPartRange", delegation, key, upload_id, src_key,
                      start_offset_inclusive, (int64_t)packed_arg2, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        snprintf(part_etag_out, part_etag_size, "%s", resp.str_out);
    }
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_multipart_complete(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id,
    const char *parts_csv,
    const char *lock_token,
    char *final_etag_out,
    size_t final_etag_size) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !upload_id || !*upload_id || !parts_csv) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "MultipartComplete", delegation, key, upload_id, lock_token,
                      0, 0, 0, (const uint8_t *)parts_csv, strlen(parts_csv), &resp);
    if (st == MAGRATHEA_VFS_OK && final_etag_out && final_etag_size > 0) {
        snprintf(final_etag_out, final_etag_size, "%s", resp.str_out);
    }
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_multipart_abort(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *upload_id) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !upload_id || !*upload_id) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "MultipartAbort", delegation, key, upload_id, NULL,
                      0, 0, 0, NULL, 0, &resp);
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_removexattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    const char *attr_name,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !attr_name || !*attr_name) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "RemoveXattr", delegation, key, attr_name, lock_token,
                      0, 0, 0, NULL, 0, &resp);
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_listxattr(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    char *names_buf_out,
    size_t *names_len_io) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !names_len_io) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    char key[MAGRATHEA_VFS_MAX_KEY_LEN + 1];
    st = magrathea_vfs_normalize_key(share_path, key, sizeof(key));
    if (st != MAGRATHEA_VFS_OK || key[0] == '\0') {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "ListXattrs", delegation, key, NULL, NULL,
                      0, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        if (!names_buf_out || *names_len_io == 0) {
            *names_len_io = resp.payload_len;
        } else if (resp.payload_len >= *names_len_io) {
            *names_len_io = resp.payload_len;
            free_wire_response(&resp);
            return MAGRATHEA_VFS_ERR_LIMIT_EXCEEDED;
        } else {
            if (resp.payload_len > 0 && resp.payload) {
                memcpy(names_buf_out, resp.payload, resp.payload_len);
            }
            names_buf_out[resp.payload_len] = '\0';
            *names_len_io = resp.payload_len;
        }
    }
    free_wire_response(&resp);
    return st;
}

magrathea_vfs_status_t magrathea_vfs_statvfs(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    magrathea_vfs_statvfs_t *statvfs_out) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || !statvfs_out) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }
    wire_response_t resp;
    st = tcp_rpc_call(client, "StatVfs", delegation, "", NULL, NULL,
                      0, 0, 0, NULL, 0, &resp);
    if (st == MAGRATHEA_VFS_OK) {
        statvfs_out->total_bytes = resp.size_bytes;
        statvfs_out->free_bytes = resp.mtime_epoch_sec;
        statvfs_out->object_count = resp.str_out[0] != '\0' ? strtoll(resp.str_out, NULL, 10) : 0;
    }
    free_wire_response(&resp);
    return st;
}

static bool pread_exact(int fd, uint8_t *buf, size_t len, off_t offset) {
    size_t done = 0;
    while (done < len) {
        ssize_t n = pread(fd, buf + done, len - done, offset + (off_t)done);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (n == 0) {
            return false;
        }
        done += (size_t)n;
    }
    return true;
}

magrathea_vfs_status_t magrathea_vfs_commit_fd(
    magrathea_vfs_client_t *client,
    const magrathea_vfs_delegation_t *delegation,
    const char *share_path,
    int fd,
    int64_t file_size,
    bool exclusive,
    const char *lock_token) {
    magrathea_vfs_status_t st = check_ready(client, delegation);
    if (st != MAGRATHEA_VFS_OK || fd < 0 || file_size < 0) {
        return st != MAGRATHEA_VFS_OK ? st : MAGRATHEA_VFS_ERR_INVALID_ARG;
    }

    size_t chunk_cap = client->max_chunk_bytes;
    if ((uint64_t)file_size <= (uint64_t)chunk_cap) {
        size_t len = (size_t)file_size;
        uint8_t *buf = len > 0 ? (uint8_t *)malloc(len) : NULL;
        if (len > 0 && !buf) {
            return MAGRATHEA_VFS_ERR_IO;
        }
        if (len > 0 && !pread_exact(fd, buf, len, 0)) {
            free(buf);
            return MAGRATHEA_VFS_ERR_IO;
        }
        st = exclusive
            ? magrathea_vfs_pwrite_exclusive(client, delegation, share_path, buf, len)
            : magrathea_vfs_pwrite(client, delegation, share_path, buf, len, lock_token);
        free(buf);
        return st;
    }

    if (exclusive) {
        magrathea_vfs_stat_t existing;
        st = magrathea_vfs_stat(client, delegation, share_path, &existing);
        if (st != MAGRATHEA_VFS_OK) {
            return st;
        }
        if (existing.exists) {
            return MAGRATHEA_VFS_ERR_ALREADY_EXISTS;
        }
    }

    char upload_id[256] = {0};
    st = magrathea_vfs_multipart_init(
        client, delegation, share_path, "STANDARD", lock_token, upload_id, sizeof(upload_id));
    if (st != MAGRATHEA_VFS_OK) {
        return st;
    }

    uint8_t *chunk_buf = (uint8_t *)malloc(chunk_cap);
    size_t csv_cap = 4096;
    size_t csv_len = 0;
    char *parts_csv = (char *)malloc(csv_cap);
    if (!chunk_buf || !parts_csv) {
        free(chunk_buf);
        free(parts_csv);
        magrathea_vfs_multipart_abort(client, delegation, share_path, upload_id);
        return MAGRATHEA_VFS_ERR_IO;
    }
    parts_csv[0] = '\0';

    int64_t offset = 0;
    int32_t part_num = 1;
    while (offset < file_size) {
        size_t take = (file_size - offset) > (int64_t)chunk_cap
            ? chunk_cap
            : (size_t)(file_size - offset);
        if (!pread_exact(fd, chunk_buf, take, (off_t)offset)) {
            st = MAGRATHEA_VFS_ERR_IO;
            break;
        }
        char etag[256] = {0};
        st = magrathea_vfs_multipart_upload_part(
            client, delegation, share_path, upload_id, part_num, chunk_buf, take, etag, sizeof(etag));
        if (st != MAGRATHEA_VFS_OK) {
            break;
        }
        char entry[300];
        int n = snprintf(entry, sizeof(entry), "%s%d:%s",
                         part_num == 1 ? "" : ",", part_num, etag);
        if (n <= 0 || (size_t)n >= sizeof(entry)) {
            st = MAGRATHEA_VFS_ERR_IO;
            break;
        }
        if (csv_len + (size_t)n + 1 > csv_cap) {
            csv_cap *= 2;
            char *grown = (char *)realloc(parts_csv, csv_cap);
            if (!grown) {
                st = MAGRATHEA_VFS_ERR_IO;
                break;
            }
            parts_csv = grown;
        }
        memcpy(parts_csv + csv_len, entry, (size_t)n + 1);
        csv_len += (size_t)n;
        offset += (int64_t)take;
        part_num++;
    }

    free(chunk_buf);
    if (st != MAGRATHEA_VFS_OK) {
        free(parts_csv);
        magrathea_vfs_multipart_abort(client, delegation, share_path, upload_id);
        return st;
    }

    char final_etag[256] = {0};
    st = magrathea_vfs_multipart_complete(
        client, delegation, share_path, upload_id, parts_csv, lock_token, final_etag, sizeof(final_etag));
    free(parts_csv);
    if (st != MAGRATHEA_VFS_OK) {
        magrathea_vfs_multipart_abort(client, delegation, share_path, upload_id);
    }
    return st;
}
