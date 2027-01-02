package com.example.magrathea.s3api.adapter.web.headers;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Base64;
import java.util.Map;

/**
 * Builder for S3 HTTP responses.
 * <p>
 * All methods return {@link Mono Mono<ServerResponse>} directly.
 * Headers are applied to the builder BEFORE the body is attached, ensuring
 * the body {@link Flux Flux<DataBuffer>} is never consumed for header
 * computation.
 * All header names use the {@link S3Header} enum.
 * </p>
 */
public final class S3ResponseBuilder {

    private S3ResponseBuilder() {
    }

    // ─────────────────────────────────────────────────────
    //  Internal helpers (builder-level)
    // ─────────────────────────────────────────────────────

    private static void applyEtag(ServerResponse.HeadersBuilder<?> builder, S3Object obj) {
        // Prefer the pre-computed ETag stored on the aggregate; use the internal
        // checksum representation only for legacy aggregates without an ETag.
        var etag = obj.etag() != null ? obj.etag() : computeEtag(obj);
        builder.header("ETag", etag);
    }

    /**
     * Computes the ETag from the object's checksum.
     * Uses the MD5 checksum value (base64-encoded) and wraps it in quotes.
     * If no MD5 checksum exists, falls back to a quoted empty string.
     */
    private static String computeEtag(S3Object obj) {
        var checksum = obj.checksum();
        if (checksum != null) {
            var checksums = checksum.checksums();
            if (checksums != null && !checksums.isEmpty()) {
                for (var cv : checksums) {
                    if (cv.algorithm() == ChecksumAlgorithm.MD5) {
                        return "\"" + cv.base64Value() + "\"";
                    }
                }
            }
        }
        return "\"\"";
    }

    /**
     * Computes the ETag from a raw byte content (MD5 digest → base64 → quoted).
     */
    public static String computeEtagFromBytes(byte[] content) {
        try {
            var md = java.security.MessageDigest.getInstance("MD5");
            var digest = md.digest(content);
            var base64 = Base64.getEncoder().encodeToString(digest);
            return "\"" + base64 + "\"";
        } catch (java.security.NoSuchAlgorithmException e) {
            return "\"\"";
        }
    }

    /**
     * Computes the ETag from an ObjectChecksum.
     * Uses the MD5 checksum value (base64-encoded) and wraps it in quotes.
     */
    public static String computeEtagFromChecksum(ObjectChecksum checksum) {
        if (checksum == null) return "\"\"";
        var checksums = checksum.checksums();
        if (checksums != null && !checksums.isEmpty()) {
            for (var cv : checksums) {
                if (cv.algorithm() == ChecksumAlgorithm.MD5) {
                    return "\"" + cv.base64Value() + "\"";
                }
            }
        }
        return "\"\"";
    }

    /**
     * Applies all S3 object headers to a builder (ETag, encryption, checksums, user metadata).
     * Used by handlers that need full header set without predefined response methods.
     */
    public static void applyHeaders(ServerResponse.HeadersBuilder<?> builder, S3Object obj) {
        applyEtag(builder, obj);
        applyLastModified(builder, obj.createdAt());
        var enc = obj.encryption();
        if (enc != null) {
            applyEncryptionHeaders(builder, enc);
        }
        applyChecksumHeaders(builder, obj);
        applyUserMetadataHeaders(builder, obj);
    }

    private static void applyLastModified(ServerResponse.HeadersBuilder<?> builder, java.time.ZonedDateTime timestamp) {
        builder.headers(h -> h.setLastModified(timestamp != null ? timestamp.toInstant() : java.time.Instant.EPOCH));
    }

    private static void applyEncryptionHeaders(ServerResponse.HeadersBuilder<?> builder,
                                                EncryptionConfiguration encryption) {
        if (encryption == null) return;
        var algo = encryption.algorithm();
        // SSE header value: "AES256" for SSE-S3, "aws:kms" for SSE-KMS, "AES256" for SSE-C
        var sseValue = switch (algo) {
            case AWS_KMS -> "aws:kms";
            case SSE_C -> "AES256";
            default -> "AES256";
        };
        builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION.headerName(), sseValue);
        var keyRef = encryption.keyReference();
        if (keyRef != null) {
            builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID.headerName(), keyRef.keyId());
        }
        var context = encryption.encryptionContext();
        if (context != null && context.context() != null && !context.context().isEmpty()) {
            var ctxValue = context.context().entrySet().stream()
                .map(e -> e.getKey() + "=" + e.getValue())
                .reduce((a, b) -> a + ";" + b)
                .orElse("");
            builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CONTEXT.headerName(), ctxValue);
        }
        // SSE-C specific headers
        if (algo == com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.SSE_C) {
            builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM.headerName(), "AES256");
            // Echo back SSE-C key headers if present in the request (stored in encryption context)
            if (context != null && context.context() != null) {
                var customerKeyMd5 = context.context().get("x-amz-server-side-encryption-customer-key-MD5");
                if (customerKeyMd5 != null && !customerKeyMd5.isBlank()) {
                    builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5.headerName(), customerKeyMd5);
                }
                var customerKeySha256 = context.context().get("x-amz-server-side-encryption-customer-key-sha256");
                if (customerKeySha256 != null && !customerKeySha256.isBlank()) {
                    builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_SHA256.headerName(), customerKeySha256);
                }
            }
        }
    }

    private static void applyChecksumHeaders(ServerResponse.HeadersBuilder<?> builder, S3Object obj) {
        var checksum = obj.checksum();
        if (checksum == null) return;
        boolean explicitMd5Checksum = obj.userMetadata() != null
            && "1".equals(obj.userMetadata().get("x-magrathea-internal-explicit-checksum-md5"));
        var checksums = checksum.checksums();
        if (checksums != null && !checksums.isEmpty()) {
            for (var cv : checksums) {
                // Content-MD5 is a PutObject request-integrity header, not a
                // persisted response header, unless x-amz-checksum-md5 was explicitly used.
                if (cv.algorithm() != ChecksumAlgorithm.MD5 || explicitMd5Checksum) {
                    builder.header("x-amz-checksum-" + cv.algorithm().apiName(), cv.base64Value());
                }
            }
            if (obj.userMetadata() != null) {
                String csType = obj.userMetadata().get("x-magrathea-internal-checksum-type");
                if (csType != null && !csType.isBlank()) {
                    builder.header("x-amz-checksum-type", csType);
                }
            }
        }
        var sdkAlgo = checksum.sdkAlgorithm();
        if (sdkAlgo != null && !sdkAlgo.isBlank()) {
            builder.header(S3Header.X_AMZ_SDK_CHECKSUM_ALGORITHM.headerName(), sdkAlgo);
        }
    }

    private static final java.util.Set<String> ARCHIVAL_OR_TIERED_STORAGE_CLASSES = java.util.Set.of(
        "GLACIER", "DEEP_ARCHIVE", "GLACIER_IR", "STANDARD_IA",
        "ONEZONE_IA", "REDUCED_REDUNDANCY", "INTELLIGENT_TIERING", "EXPRESS_ONEZONE");

    public static void applyCustomerEncryptionHeadersIfPresent(
            ServerResponse.HeadersBuilder<?> builder, Map<String, String> userMetadata) {
        if (userMetadata != null && "1".equals(userMetadata.get("x-magrathea-internal-ssec"))) {
            builder.header(
                S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM.headerName(), "AES256");
            String ssecMd5 = userMetadata.get("x-magrathea-internal-ssec-key-md5");
            if (ssecMd5 != null && !ssecMd5.isBlank()) {
                builder.header(
                    S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5.headerName(), ssecMd5);
            }
        }
    }

    private static void applyStoredInternalEncryptionHeadersIfNeeded(
            ServerResponse.HeadersBuilder<?> builder,
            EncryptionConfiguration encryption,
            Map<String, String> userMetadata) {
        if (userMetadata != null && "1".equals(userMetadata.get("x-magrathea-internal-ssec"))) {
            applyCustomerEncryptionHeadersIfPresent(builder, userMetadata);
            return;
        }
        if (encryption != null) {
            applyEncryptionHeaders(builder, encryption);
            return;
        }
        if (userMetadata == null || userMetadata.isEmpty()) {
            return;
        }
        String algo = userMetadata.get("x-magrathea-internal-sse-algo");
        if (algo != null && !algo.isBlank()) {
            builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION.headerName(), algo);
            String kmsId = userMetadata.get("x-magrathea-internal-sse-kms-key-id");
            if (kmsId != null && !kmsId.isBlank()) {
                builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID.headerName(), kmsId);
            }
        }
    }
    private static void applyStorageClassHeader(ServerResponse.HeadersBuilder<?> builder, String storageClass) {
        if (storageClass != null && ARCHIVAL_OR_TIERED_STORAGE_CLASSES.contains(storageClass)) {
            builder.header("x-amz-storage-class", storageClass);
        }
    }

    private static void applyUserMetadataHeaders(ServerResponse.HeadersBuilder<?> builder, S3Object obj) {
        applyUserMetadataHeaders(builder, obj.userMetadata(), false);
    }

    private static void applyUserMetadataHeaders(ServerResponse.HeadersBuilder<?> builder,
                                                 Map<String, String> userMetadata,
                                                 boolean includeInternalSseMarker) {
        if (userMetadata != null && !userMetadata.isEmpty()) {
            for (var entry : userMetadata.entrySet()) {
                var key = entry.getKey();
                var value = entry.getValue();
                if (key == null || value == null) {
                    continue;
                }
                if (key.startsWith("x-magrathea-internal-")) {
                    if (includeInternalSseMarker && "x-magrathea-internal-sse".equals(key)) {
                        builder.header(key, value);
                    }
                    continue;
                }
                builder.header(key, encodeHeaderValueIfNonAscii(value));
            }
        }
    }

    private static String encodeHeaderValueIfNonAscii(String value) {
        if (value == null || value.isEmpty() || value.startsWith("=?")) {
            return value;
        }
        boolean hasAboveLatin1 = false;
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) > 0xFF) {
                hasAboveLatin1 = true;
                break;
            }
        }
        if (!hasAboveLatin1) {
            return value;
        }
        return "=?UTF-8?B?"
            + Base64.getEncoder().encodeToString(value.getBytes(java.nio.charset.StandardCharsets.UTF_8))
            + "?=";
    }

    private static void applyContentLength(ServerResponse.HeadersBuilder<?> builder, S3Object obj) {
        String coldLogicalSize = obj.userMetadata() != null
            ? obj.userMetadata().get("x-magrathea-internal-cold-logical-size") : null;
        if (coldLogicalSize != null && !coldLogicalSize.isBlank() && obj.size() == 0L) {
            builder.header("Content-Length", coldLogicalSize);
            return;
        }
        builder.header("Content-Length", String.valueOf(obj.size()));
    }

    private static void applySystemMetadataHeaders(ServerResponse.HeadersBuilder<?> builder,
                                                   Map<String, String> userMetadata) {
        if (userMetadata == null || userMetadata.isEmpty()) {
            return;
        }
        putIfPresent(builder, "Cache-Control", userMetadata.get("x-magrathea-internal-cache-control"));
        putIfPresent(builder, "Expires", userMetadata.get("x-magrathea-internal-expires"));
        putIfPresent(builder, "Content-Disposition", userMetadata.get("x-magrathea-internal-content-disposition"));
        putIfPresent(builder, "Content-Encoding", userMetadata.get("x-magrathea-internal-content-encoding"));
        putIfPresent(builder, "Content-Language", userMetadata.get("x-magrathea-internal-content-language"));
    }

    private static void putIfPresent(ServerResponse.HeadersBuilder<?> builder, String header, String value) {
        if (value != null && !value.isBlank()) {
            builder.header(header, value);
        }
    }

    private static void applyTaggingCountHeader(ServerResponse.HeadersBuilder<?> builder, Map<String, String> tags) {
        if (tags != null && !tags.isEmpty()) {
            builder.header("x-amz-tagging-count", String.valueOf(tags.size()));
        }
    }

    private static void applyContentType(ServerResponse.HeadersBuilder<?> builder, S3Object obj, String contentType) {
        String effective = contentType;
        if ((effective == null || effective.isBlank()) && obj != null && obj.userMetadata() != null) {
            effective = obj.userMetadata().get("x-magrathea-internal-content-type");
        }
        if (effective != null && !effective.isBlank()) {
            builder.header("Content-Type", effective);
        } else {
            builder.header("Content-Type", "application/octet-stream");
        }
    }

    private static void applyContentTypeFromMeta(ServerResponse.HeadersBuilder<?> builder, Map<String, String> userMetadata) {
        String stored = userMetadata != null ? userMetadata.get("x-magrathea-internal-content-type") : null;
        builder.header("Content-Type", (stored != null && !stored.isBlank()) ? stored : "application/octet-stream");
    }

    // ─────────────────────────────────────────────────────
    //  Public response builders
    // ─────────────────────────────────────────────────────

    /**
     * 200 OK with all S3 object headers (ETag, encryption, checksums, user metadata).
     * No body.
     */
    public static Mono<ServerResponse> ok(S3Object obj) {
        return ok(obj, null);
    }

    /**
     * 200 OK with all S3 object headers and optional x-amz-version-id.
     */
    public static Mono<ServerResponse> ok(S3Object obj, String versionId) {
        return ok(obj, versionId, Map.of());
    }

    public static Mono<ServerResponse> ok(S3Object obj, String versionId, Map<String, String> extraHeaders) {
        var builder = ServerResponse.ok();
        applyEtag(builder, obj);
        applyStoredInternalEncryptionHeadersIfNeeded(builder, obj.encryption(), obj.userMetadata());
        applyChecksumHeaders(builder, obj);
        applyUserMetadataHeaders(builder, obj);
        applyVersionId(builder, versionId);
        applyExtraHeaders(builder, extraHeaders);
        return builder.build();
    }

    /**
     * 200 OK for HeadObject with all S3 object headers and Content-Length.
     * No body is sent, but Content-Length describes the stored object's byte size.
     */
    public static Mono<ServerResponse> headObject(S3Object obj) {
        return headObject(obj, null);
    }

    /**
     * 200 OK for HeadObject with optional x-amz-version-id.
     */
    public static Mono<ServerResponse> headObject(S3Object obj, String versionId) {
        return headObject(obj, versionId, Map.of());
    }

    public static Mono<ServerResponse> headObject(S3Object obj, String versionId, Map<String, String> extraHeaders) {
        return headObject(obj, versionId, extraHeaders, true);
    }

    public static Mono<ServerResponse> headObject(S3Object obj, String versionId,
                                                  Map<String, String> extraHeaders, boolean includeChecksums) {
        var builder = ServerResponse.ok();
        applyEtag(builder, obj);
        applyLastModified(builder, obj.createdAt());
        applyStoredInternalEncryptionHeadersIfNeeded(builder, obj.encryption(), obj.userMetadata());
        if (includeChecksums) {
            applyChecksumHeaders(builder, obj);
        }
        applyUserMetadataHeaders(builder, obj);
        applySystemMetadataHeaders(builder, obj.userMetadata());
        applyTaggingCountHeader(builder, obj.objectTags());
        applyStorageClassHeader(builder, obj.storageClass());
        applyContentLength(builder, obj);
        applyContentType(builder, obj, null);
        applyVersionId(builder, versionId);
        applyExtraHeaders(builder, extraHeaders);
        return builder.build();
    }

    /**
     * 200 OK for version-targeted HeadObject (?versionId=...).
     */
    public static Mono<ServerResponse> headObjectVersion(ObjectVersionEntry entry) {
        return headObjectVersion(entry, Map.of());
    }

    public static Mono<ServerResponse> headObjectVersion(ObjectVersionEntry entry, Map<String, String> extraHeaders) {
        var builder = ServerResponse.ok();
        builder.header("ETag", entry.etag() != null ? entry.etag() : "\"\"");
        applyLastModified(builder, entry.lastModified());
        applyStoredInternalEncryptionHeadersIfNeeded(builder, null, entry.userMetadata());
        applyUserMetadataHeaders(builder, entry.userMetadata(), false);
        applySystemMetadataHeaders(builder, entry.userMetadata());
        applyTaggingCountHeader(builder, entry.objectTags());
        applyStorageClassHeader(builder, entry.storageClass());
        builder.header("Content-Length", String.valueOf(entry.size()));
        applyContentTypeFromMeta(builder, entry.userMetadata());
        applyVersionId(builder, entry.versionId());
        applyExtraHeaders(builder, extraHeaders);
        return builder.build();
    }

    /**
     * 200 OK with all S3 object headers and a streaming body.
     * Headers are applied to the builder BEFORE the body flux is attached —
     * the body flux is NEVER consumed for header computation.
     */
    public static Mono<ServerResponse> okWithBody(S3Object obj, Flux<DataBuffer> body) {
        return okWithBody(obj, body, null);
    }

    /**
     * 200 OK with all S3 object headers, optional x-amz-version-id, and streaming body.
     */
    public static Mono<ServerResponse> okWithBody(S3Object obj, Flux<DataBuffer> body, String versionId) {
        return okWithBody(obj, body, versionId, Map.of());
    }

    public static Mono<ServerResponse> okWithBody(S3Object obj, Flux<DataBuffer> body,
                                                  String versionId, Map<String, String> extraHeaders) {
        return okWithBody(obj, body, versionId, extraHeaders, true);
    }

    public static Mono<ServerResponse> okWithBody(S3Object obj, Flux<DataBuffer> body,
                                                  String versionId, Map<String, String> extraHeaders,
                                                  boolean includeChecksums) {
        var builder = ServerResponse.ok();
        applyEtag(builder, obj);
        applyLastModified(builder, obj.createdAt());
        applyStoredInternalEncryptionHeadersIfNeeded(builder, obj.encryption(), obj.userMetadata());
        if (includeChecksums) {
            applyChecksumHeaders(builder, obj);
        }
        applyUserMetadataHeaders(builder, obj.userMetadata(), true);
        applySystemMetadataHeaders(builder, obj.userMetadata());
        applyTaggingCountHeader(builder, obj.objectTags());
        applyStorageClassHeader(builder, obj.storageClass());
        applyContentLength(builder, obj);
        applyContentType(builder, obj, null);
        applyVersionId(builder, versionId);
        applyExtraHeaders(builder, extraHeaders);
        return builder.body(BodyInserters.fromDataBuffers(body));
    }

    /**
     * 200 OK for version-targeted GetObject (?versionId=...).
     */
    public static Mono<ServerResponse> okWithBodyVersion(ObjectVersionEntry entry, Flux<DataBuffer> body) {
        return okWithBodyVersion(entry, body, Map.of());
    }

    public static Mono<ServerResponse> okWithBodyVersion(ObjectVersionEntry entry, Flux<DataBuffer> body,
                                                         Map<String, String> extraHeaders) {
        var builder = ServerResponse.ok();
        builder.header("ETag", entry.etag() != null ? entry.etag() : "\"\"");
        applyLastModified(builder, entry.lastModified());
        applyStoredInternalEncryptionHeadersIfNeeded(builder, null, entry.userMetadata());
        applyUserMetadataHeaders(builder, entry.userMetadata(), true);
        applySystemMetadataHeaders(builder, entry.userMetadata());
        applyTaggingCountHeader(builder, entry.objectTags());
        applyStorageClassHeader(builder, entry.storageClass());
        builder.header("Content-Length", String.valueOf(entry.size()));
        applyContentTypeFromMeta(builder, entry.userMetadata());
        applyVersionId(builder, entry.versionId());
        applyExtraHeaders(builder, extraHeaders);
        return builder.body(BodyInserters.fromDataBuffers(body));
    }

    /**
     * 200 OK with all S3 object headers, Content-Type, and a streaming body.
     */
    public static Mono<ServerResponse> okWithBodyAndContentType(S3Object obj, Flux<DataBuffer> body, String contentType) {
        var builder = ServerResponse.ok();
        applyEtag(builder, obj);
        applyLastModified(builder, obj.createdAt());
        var enc = obj.encryption();
        if (enc != null) {
            applyEncryptionHeaders(builder, enc);
        }
        applyChecksumHeaders(builder, obj);
        applyUserMetadataHeaders(builder, obj);
        applyContentLength(builder, obj);
        applyContentType(builder, obj, contentType);
        return builder.body(BodyInserters.fromDataBuffers(body));
    }

    /**
     * 200 OK with XML content-type, ETag header, and an XML body value.
     */
    public static Mono<ServerResponse> okXml(String etag, Object bodyValue) {
        return okXml(etag, null, bodyValue);
    }

    /**
     * 200 OK with XML content-type, ETag header, optional x-amz-version-id, and an XML body value.
     */
    public static Mono<ServerResponse> okXml(String etag, String versionId, Object bodyValue) {
        var builder = ServerResponse.ok()
            .contentType(MediaType.APPLICATION_XML)
            .header("ETag", etag);
        applyVersionId(builder, versionId);
        return builder.bodyValue(bodyValue);
    }

    private static void applyExtraHeaders(ServerResponse.HeadersBuilder<?> builder,
                                          Map<String, String> extraHeaders) {
        if (extraHeaders != null && !extraHeaders.isEmpty()) {
            builder.headers(h -> extraHeaders.forEach((k, v) -> {
                if (k != null && v != null && !v.isBlank()) {
                    h.set(k, v);
                }
            }));
        }
    }

    private static void applyVersionId(ServerResponse.HeadersBuilder<?> builder, String versionId) {
        if (versionId != null && !versionId.isBlank()) {
            builder.header("x-amz-version-id", versionId);
        }
    }

    private static void applyUserMetadataEntries(
            ServerResponse.HeadersBuilder<?> builder, Map<String, String> userMetadata) {
        if (userMetadata != null && !userMetadata.isEmpty()) {
            for (var entry : userMetadata.entrySet()) {
                if (entry.getKey() != null && entry.getValue() != null) {
                    builder.header(entry.getKey(), entry.getValue());
                }
            }
        }
    }

    /**
     * 200 OK with plain ETag header and no body.
     */
    public static Mono<ServerResponse> okWithEtag(String etag) {
        return ServerResponse.ok().header("ETag", etag).build();
    }
}
