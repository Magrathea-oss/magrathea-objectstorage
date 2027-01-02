package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketReplicationConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketWebsiteConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.CorsConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.dto.query.ErrorQuery;
import com.example.magrathea.s3api.adapter.web.headers.S3Header;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.function.Consumer;

final class S3WebSupport {

    private S3WebSupport() {
    }

    /**
     * Reactive lookup — finds a bucket by name using ReactiveBucketService.
     */
    static Mono<Bucket> findBucketReactive(ReactiveBucketService bucketService, String bucketName) {
        return bucketService.findByName(bucketName);
    }

    /**
     * Reactive lookup — finds an object by bucket and key using ReactiveObjectService.
     */
    static Mono<S3Object> findObjectReactive(ReactiveObjectService objectService, Bucket.Id bucketId, String bucketName, String key) {
        return objectService.findByBucketAndKey(bucketId, ObjectKey.of(bucketName, key));
    }

    record CopySource(String bucket, String key, String versionId) {}

    static Optional<CopySource> decodeCopySourceWithVersion(String header) {
        if (header == null || header.isBlank()) {
            return Optional.empty();
        }
        var raw = header.startsWith("/") ? header.substring(1) : header;
        String pathPart = raw;
        String versionId = null;
        int queryIdx = raw.indexOf('?');
        if (queryIdx >= 0) {
            pathPart = raw.substring(0, queryIdx);
            String query = raw.substring(queryIdx + 1);
            for (String param : query.split("&")) {
                if (param.startsWith("versionId=")) {
                    String rawVal = param.substring("versionId=".length());
                    if (!rawVal.isBlank()) {
                        versionId = URLDecoder.decode(rawVal, StandardCharsets.UTF_8);
                    }
                }
            }
        }
        var decoded = decodePercentEncoded(pathPart);
        var separator = decoded.indexOf('/');
        if (separator <= 0 || separator == decoded.length() - 1) {
            return Optional.empty();
        }
        return Optional.of(new CopySource(
            decoded.substring(0, separator),
            decoded.substring(separator + 1),
            versionId));
    }

    static String decodePercentEncoded(String input) {
        if (input == null || input.indexOf('%') < 0) {
            return input;
        }
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(bytes.length);
        for (int i = 0; i < bytes.length; i++) {
            if (bytes[i] == '%' && i + 2 < bytes.length) {
                int hi = Character.digit((char) bytes[i + 1], 16);
                int lo = Character.digit((char) bytes[i + 2], 16);
                if (hi >= 0 && lo >= 0) {
                    out.write((hi << 4) | lo);
                    i += 2;
                    continue;
                }
            }
            out.write(bytes[i]);
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    /** Validates AWS S3 write-side SSE headers (PutObject, CopyObject, CreateMultipartUpload). */
    static Optional<Mono<ServerResponse>> validateWriteSseHeaders(ServerRequest request) {
        var headers = request.headers().asHttpHeaders();
        boolean hasSse = headers.containsHeader("x-amz-server-side-encryption");
        String sseVal = headers.getFirst("x-amz-server-side-encryption");
        boolean hasKmsKey = headers.containsHeader("x-amz-server-side-encryption-aws-kms-key-id");
        if (hasSse) {
            if (sseVal == null || sseVal.isBlank()
                    || (!"AES256".equals(sseVal) && !"aws:kms".equals(sseVal) && !"aws:kms:dsse".equals(sseVal))) {
                return Optional.of(xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "The Encryption request you specified is not valid. Supported values: AES256, aws:kms, aws:kms:dsse."));
            }
            if ("AES256".equals(sseVal) && hasKmsKey) {
                return Optional.of(xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "x-amz-server-side-encryption-aws-kms-key-id is only valid when x-amz-server-side-encryption is aws:kms"));
            }
        } else if (hasKmsKey) {
            return Optional.of(xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "x-amz-server-side-encryption-aws-kms-key-id requires x-amz-server-side-encryption: aws:kms"));
        }
        return Optional.empty();
    }

    /** Validates that SSE-S3/SSE-KMS write headers are not supplied on GET/HEAD requests. */
    static Optional<Mono<ServerResponse>> validateReadSseHeaders(ServerRequest request, boolean isHead) {
        var headers = request.headers().asHttpHeaders();
        if (headers.containsHeader("x-amz-server-side-encryption")
                || headers.containsHeader("x-amz-server-side-encryption-aws-kms-key-id")) {
            return Optional.of(isHead
                ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                : xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "x-amz-server-side-encryption headers are not supported on read requests"));
        }
        return Optional.empty();
    }

    static Optional<String[]> decodeCopySource(String header) {
        return decodeCopySourceWithVersion(header)
            .map(src -> new String[] { src.bucket(), src.key() });
    }

    /**
     * Evaluates AWS S3 conditional copy source headers against the source object's ETag
     * and LastModified timestamp. Returns a non-empty error response (412 PreconditionFailed
     * or 400 InvalidArgument) when a condition fails or is malformed, or empty when allowed.
     */
    static Optional<Mono<ServerResponse>> evaluateCopySourceConditions(
            ServerRequest request,
            String sourceEtag,
            ZonedDateTime sourceLastModified) {
        var headers = request.headers();
        var ifMatch = headers.firstHeader(S3Header.X_AMZ_COPY_SOURCE_IF_MATCH.headerName());
        var ifNoneMatch = headers.firstHeader(S3Header.X_AMZ_COPY_SOURCE_IF_NONE_MATCH.headerName());
        var ifModifiedSinceRaw = headers.firstHeader(S3Header.X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE.headerName());
        var ifUnmodifiedSinceRaw = headers.firstHeader(S3Header.X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE.headerName());

        Instant ifUnmodifiedSince = null;
        if (ifUnmodifiedSinceRaw != null && !ifUnmodifiedSinceRaw.isBlank()) {
            ifUnmodifiedSince = parseConditionalInstant(ifUnmodifiedSinceRaw);
            if (ifUnmodifiedSince == null) {
                return Optional.of(xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-copy-source-if-unmodified-since date format"));
            }
        }
        Instant ifModifiedSince = null;
        if (ifModifiedSinceRaw != null && !ifModifiedSinceRaw.isBlank()) {
            ifModifiedSince = parseConditionalInstant(ifModifiedSinceRaw);
            if (ifModifiedSince == null) {
                return Optional.of(xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-copy-source-if-modified-since date format"));
            }
        }

        Instant lastMod = sourceLastModified != null ? sourceLastModified.toInstant() : Instant.now();

        // Per AWS S3 precedence: If-Match overrides If-Unmodified-Since when If-Match is evaluated.
        if (ifMatch != null && !ifMatch.isBlank()) {
            if (!etagMatches(sourceEtag, ifMatch)) {
                return Optional.of(xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold"));
            }
        } else if (ifUnmodifiedSince != null && lastMod.isAfter(ifUnmodifiedSince)) {
            return Optional.of(xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                "At least one of the pre-conditions you specified did not hold"));
        }

        // Per AWS S3 precedence: If-None-Match overrides If-Modified-Since when If-None-Match is evaluated.
        if (ifNoneMatch != null && !ifNoneMatch.isBlank()) {
            if (etagMatches(sourceEtag, ifNoneMatch)) {
                return Optional.of(xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold"));
            }
        } else if (ifModifiedSince != null && !lastMod.isAfter(ifModifiedSince)) {
            return Optional.of(xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                "At least one of the pre-conditions you specified did not hold"));
        }

        return Optional.empty();
    }

    private static boolean etagMatches(String sourceEtag, String headerValue) {
        String normalizedSource = normalizeEtag(sourceEtag);
        for (String candidate : headerValue.split(",")) {
            String trimmed = candidate.trim();
            if ("*".equals(trimmed)) {
                return true;
            }
            if (!normalizedSource.isEmpty() && normalizedSource.equalsIgnoreCase(normalizeEtag(trimmed))) {
                return true;
            }
        }
        return false;
    }

    private static String normalizeEtag(String raw) {
        if (raw == null) {
            return "";
        }
        String trimmed = raw.trim();
        if (trimmed.startsWith("W/")) {
            trimmed = trimmed.substring(2).trim();
        }
        return trimmed.replace("\"", "");
    }

    private static Instant parseConditionalInstant(String raw) {
        String value = raw.trim();
        try {
            return ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME.withLocale(Locale.US)).toInstant();
        } catch (Exception ignored) {
            // Try ISO-8601 instant or offset date-time
        }
        try {
            return Instant.parse(value);
        } catch (Exception ignored) {
            // Try ISO OffsetDateTime
        }
        try {
            return OffsetDateTime.parse(value).toInstant();
        } catch (Exception ignored) {
            return null;
        }
    }

    static Mono<ServerResponse> xmlError(HttpStatus status, String code, String message) {
        return xmlError(status, code, message, ignored -> { });
    }

    /**
     * Normalizes S3 XML command requests whose clients omit Content-Type or send
     * an opaque body type, while preserving explicit XML media types.
     */
    static ServerRequest xmlCommandRequest(ServerRequest request) {
        var contentType = request.headers().contentType();
        if (contentType.filter(type -> MediaType.APPLICATION_XML.isCompatibleWith(type)
                || MediaType.TEXT_XML.isCompatibleWith(type)
                || type.getSubtype().endsWith("+xml"))
                .isPresent()) {
            return request;
        }
        return ServerRequest.from(request)
            .headers(headers -> headers.setContentType(MediaType.APPLICATION_XML))
            .body(request.exchange().getRequest().getBody())
            .build();
    }

    private static final java.util.Set<String> VALID_CANNED_ACLS = java.util.Set.of(
        "private",
        "public-read",
        "public-read-write",
        "authenticated-read",
        "aws-exec-read",
        "bucket-owner-read",
        "bucket-owner-full-control",
        "log-delivery-write");

    static boolean isValidCannedAcl(String acl) {
        return acl == null || acl.isBlank() || VALID_CANNED_ACLS.contains(acl.trim());
    }

    static Mono<ServerResponse> xmlError(
            HttpStatus status, String code, String message,
            Consumer<ServerResponse.BodyBuilder> configureResponse) {
        String requestId = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        var response = ServerResponse.status(status)
            .header("x-amz-request-id", requestId)
            .contentType(MediaType.APPLICATION_XML);
        configureResponse.accept(response);
        return response.bodyValue(ErrorQuery.from(code, message, requestId));
    }

    // ─────────────────────────────────────────────────────
    //  Runtime bucket configuration effects
    // ─────────────────────────────────────────────────────

    private static final DefaultDataBufferFactory LOG_BUFFER_FACTORY = new DefaultDataBufferFactory();
    private static final DateTimeFormatter ACCESS_LOG_KEY_TIME =
        DateTimeFormatter.ofPattern("yyyy-MM-dd-HH-mm-ss", Locale.US).withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter ACCESS_LOG_LINE_TIME =
        DateTimeFormatter.ofPattern("dd/MMM/yyyy:HH:mm:ss '+0000'", Locale.US).withZone(ZoneOffset.UTC);

    static Mono<ServerResponse> validateRuntimeRequest(ServerRequest request, Bucket bucket) {
        return validateCorsOrigin(request, bucket)
            .switchIfEmpty(Mono.defer(() -> validateRequestPayment(request, bucket)))
            .switchIfEmpty(Mono.defer(() -> validatePublicAccessBlockRequest(request, bucket)));
    }

    /**
     * Validates data-plane bucket/object requests against RequestPayment (Requester Pays)
     * and PublicAccessBlock (RestrictPublicBuckets).
     */
    static Mono<ServerResponse> validateDataPlaneAccess(ServerRequest request, Bucket bucket) {
        if (bucket == null) {
            return Mono.empty();
        }
        return validateRequestPayment(request, bucket)
            .switchIfEmpty(Mono.defer(() -> validatePublicAccessBlockRequest(request, bucket)));
    }

    static Mono<Optional<ServerResponse>> validateDataPlaneAccess(
            ReactiveBucketService bucketService, String bucketName, ServerRequest request) {
        if (bucketService == null || bucketName == null || bucketName.isBlank()) {
            return Mono.just(Optional.empty());
        }
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> validateDataPlaneAccess(request, bucket).map(Optional::of))
            .defaultIfEmpty(Optional.empty());
    }

    static boolean isRequesterCharged(ServerRequest request, Bucket bucket) {
        if (bucket == null || bucket.bucketConfig() == null) {
            return false;
        }
        var requestPayment = bucket.bucketConfig().getRequestPaymentConfiguration().orElse(null);
        if (requestPayment == null || !"Requester".equalsIgnoreCase(requestPayment.payer())) {
            return false;
        }
        var payer = request.headers().firstHeader("x-amz-request-payer");
        return payer != null && "requester".equalsIgnoreCase(payer);
    }

    static boolean isBucketOwnerEnforced(Bucket bucket) {
        return bucket != null && bucket.bucketConfig() != null
            && bucket.bucketConfig().getOwnershipControls()
                .map(oc -> "BucketOwnerEnforced".equals(oc.ownership()))
                .orElse(false);
    }

    static Mono<ServerResponse> validateAclMutation(Bucket bucket, ServerRequest request, String bodyXml) {
        if (bucket == null) {
            return Mono.empty();
        }
        if (isBucketOwnerEnforced(bucket)) {
            return xmlError(HttpStatus.BAD_REQUEST, "AccessControlListNotSupported",
                "The bucket does not allow ACLs");
        }
        var publicAccessBlock = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
        if (publicAccessBlock != null && publicAccessBlock.blockPublicAcls()
                && isPublicAclRequest(request, bodyXml)) {
            return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "Public ACLs are blocked by PublicAccessBlock");
        }
        return Mono.empty();
    }

    static Mono<ServerResponse> validatePutObjectInlineAcl(Bucket bucket, ServerRequest request) {
        if (bucket == null) {
            return Mono.empty();
        }
        String acl = request.headers().firstHeader("x-amz-acl");
        boolean hasGrantHeader = hasAnyGrantHeader(request);
        if ((acl == null || acl.isBlank()) && !hasGrantHeader) {
            return Mono.empty();
        }
        if (isBucketOwnerEnforced(bucket)
                && (hasGrantHeader || !"bucket-owner-full-control".equals(acl))) {
            return xmlError(HttpStatus.BAD_REQUEST, "AccessControlListNotSupported",
                "The bucket does not allow ACLs");
        }
        var publicAccessBlock = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
        if (publicAccessBlock != null && publicAccessBlock.blockPublicAcls()
                && isPublicAclRequest(request, null)) {
            return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "Public ACLs are blocked by PublicAccessBlock");
        }
        return Mono.empty();
    }

    static boolean isPublicAclRequest(ServerRequest request, String bodyXml) {
        String acl = request.headers().firstHeader("x-amz-acl");
        if (isPublicAcl(acl)) {
            return true;
        }
        for (String header : new String[]{
                "x-amz-grant-read", "x-amz-grant-write",
                "x-amz-grant-read-acp", "x-amz-grant-write-acp", "x-amz-grant-full-control"}) {
            String val = request.headers().firstHeader(header);
            if (isPublicGranteeValue(val)) {
                return true;
            }
        }
        return isPublicGranteeValue(bodyXml);
    }

    private static boolean hasAnyGrantHeader(ServerRequest request) {
        for (String header : new String[]{
                "x-amz-grant-read", "x-amz-grant-write",
                "x-amz-grant-read-acp", "x-amz-grant-write-acp", "x-amz-grant-full-control"}) {
            String val = request.headers().firstHeader(header);
            if (val != null && !val.isBlank()) {
                return true;
            }
        }
        return false;
    }

    static boolean isPublicGranteeValue(String value) {
        if (value == null || value.isBlank()) {
            return false;
        }
        return isPublicAcl(value)
            || value.contains("AllUsers")
            || value.contains("AuthenticatedUsers");
    }

    static boolean shouldIgnorePublicAcls(Bucket bucket) {
        return bucket != null && bucket.bucketConfig() != null
            && bucket.bucketConfig().getPublicAccessBlockConfiguration()
                .map(com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration::ignorePublicAcls)
                .orElse(false);
    }

    static boolean isArchivalStorageClassRequiringRestore(String storageClass) {
        return "GLACIER".equalsIgnoreCase(storageClass)
            || "DEEP_ARCHIVE".equalsIgnoreCase(storageClass);
    }

    static String formatRestoreHeader(RestoreConfiguration restore) {
        String expiryRfc1123 = DateTimeFormatter.RFC_1123_DATE_TIME
            .withLocale(Locale.US)
            .withZone(ZoneOffset.UTC)
            .format(restore.expirationAt());
        return "ongoing-request=\"false\", expiry-date=\"" + expiryRfc1123 + "\"";
    }

    static boolean isBucketObjectLockEnabled(Bucket bucket) {
        return bucket != null && bucket.bucketConfig() != null
            && bucket.bucketConfig().getObjectLockConfiguration()
                .map(BucketObjectLockConfiguration::enabled)
                .orElse(false);
    }

    static Instant parseS3IsoInstant(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        String trimmed = raw.trim();
        try {
            return Instant.parse(trimmed);
        } catch (Exception ignored) {
            // Try ISO OffsetDateTime
        }
        try {
            return OffsetDateTime.parse(trimmed).toInstant();
        } catch (Exception ignored) {
            // Try naive ISO LocalDateTime (assumed UTC)
        }
        try {
            return java.time.LocalDateTime.parse(trimmed).toInstant(ZoneOffset.UTC);
        } catch (Exception ignored) {
            // Try RFC-1123 HTTP date
        }
        try {
            return ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME.withLocale(Locale.US)).toInstant();
        } catch (Exception ignored) {
            return null;
        }
    }

    static boolean hasRealVersionId(String versionId) {
        return versionId != null && !versionId.isBlank() && !"null".equals(versionId);
    }

    static ObjectKey versionScopedObjectLockKey(ObjectKey objectKey, String versionId) {
        if (hasRealVersionId(versionId)) {
            return ObjectKey.of(
                objectKey.bucket(),
                S3InternalObjectKeys.PREFIX + "ver-lock/" + versionId + "/" + objectKey.key());
        }
        return objectKey;
    }

    record UploadObjectLockSpec(
        ObjectLockConfiguration.ObjectLockMode mode,
        Instant retainUntil,
        Boolean legalHoldOn
    ) {
        static final UploadObjectLockSpec NONE = new UploadObjectLockSpec(null, null, null);
    }

    record UploadObjectLockValidation(UploadObjectLockSpec spec, Mono<ServerResponse> error) {
        static UploadObjectLockValidation ok(UploadObjectLockSpec spec) {
            return new UploadObjectLockValidation(spec, null);
        }

        static UploadObjectLockValidation fail(Mono<ServerResponse> error) {
            return new UploadObjectLockValidation(UploadObjectLockSpec.NONE, error);
        }
    }

    static UploadObjectLockValidation validateUploadObjectLockHeaders(
            Bucket bucket,
            String rawMode,
            String rawUntil,
            String rawLegalHold) {
        String mode = (rawMode == null || rawMode.isBlank()) ? null : rawMode.trim();
        String untilStr = (rawUntil == null || rawUntil.isBlank()) ? null : rawUntil.trim();
        String legalHoldStr = (rawLegalHold == null || rawLegalHold.isBlank()) ? null : rawLegalHold.trim();
        if (mode == null && untilStr == null && legalHoldStr == null) {
            return UploadObjectLockValidation.ok(UploadObjectLockSpec.NONE);
        }
        if (!isBucketObjectLockEnabled(bucket)) {
            return UploadObjectLockValidation.fail(xmlError(
                HttpStatus.BAD_REQUEST, "InvalidRequest", "Bucket is missing Object Lock Configuration"));
        }
        ObjectLockConfiguration.ObjectLockMode parsedMode = null;
        Instant parsedUntil = null;
        if ((mode != null) != (untilStr != null)) {
            return UploadObjectLockValidation.fail(xmlError(
                HttpStatus.BAD_REQUEST, "InvalidArgument",
                "x-amz-object-lock-retain-until-date and x-amz-object-lock-mode must both be supplied"));
        }
        if (mode != null) {
            if ("GOVERNANCE".equals(mode)) {
                parsedMode = ObjectLockConfiguration.ObjectLockMode.GOVERNANCE;
            } else if ("COMPLIANCE".equals(mode)) {
                parsedMode = ObjectLockConfiguration.ObjectLockMode.COMPLIANCE;
            } else {
                return UploadObjectLockValidation.fail(xmlError(
                    HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Unknown x-amz-object-lock-mode value"));
            }
            parsedUntil = parseS3IsoInstant(untilStr);
            if (parsedUntil == null || !parsedUntil.isAfter(Instant.now())) {
                return UploadObjectLockValidation.fail(xmlError(
                    HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "The retain until date must be in the future"));
            }
        }
        Boolean parsedLegalHold = null;
        if (legalHoldStr != null) {
            if ("ON".equals(legalHoldStr)) {
                parsedLegalHold = Boolean.TRUE;
            } else if ("OFF".equals(legalHoldStr)) {
                parsedLegalHold = Boolean.FALSE;
            } else {
                return UploadObjectLockValidation.fail(xmlError(
                    HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Legal hold status must be one of ON, OFF"));
            }
        }
        return UploadObjectLockValidation.ok(new UploadObjectLockSpec(parsedMode, parsedUntil, parsedLegalHold));
    }

    static UploadObjectLockValidation validateUploadObjectLockHeaders(Bucket bucket, ServerRequest request) {
        if (request == null) {
            return UploadObjectLockValidation.ok(UploadObjectLockSpec.NONE);
        }
        return validateUploadObjectLockHeaders(
            bucket,
            request.headers().firstHeader("x-amz-object-lock-mode"),
            request.headers().firstHeader("x-amz-object-lock-retain-until-date"),
            request.headers().firstHeader("x-amz-object-lock-legal-hold"));
    }

    static UploadObjectLockSpec parseStoredUploadObjectLock(S3MultipartPartStore.UploadObjectLockHeaders headers) {
        if (headers == null) {
            return UploadObjectLockSpec.NONE;
        }
        ObjectLockConfiguration.ObjectLockMode mode = null;
        if ("GOVERNANCE".equals(headers.mode())) {
            mode = ObjectLockConfiguration.ObjectLockMode.GOVERNANCE;
        } else if ("COMPLIANCE".equals(headers.mode())) {
            mode = ObjectLockConfiguration.ObjectLockMode.COMPLIANCE;
        }
        Instant retainUntil = parseS3IsoInstant(headers.retainUntilDate());
        Boolean legalHoldOn = null;
        if ("ON".equals(headers.legalHold())) {
            legalHoldOn = Boolean.TRUE;
        } else if ("OFF".equals(headers.legalHold())) {
            legalHoldOn = Boolean.FALSE;
        }
        return new UploadObjectLockSpec(mode, retainUntil, legalHoldOn);
    }

    /**
     * Applies either explicit per-request object lock headers (retention and/or legal hold)
     * or the bucket's default {@link BucketObjectLockConfiguration} retention to a newly written object version.
     */
    static Mono<Void> applyObjectLockOnWrite(
            Bucket bucket,
            ObjectKey objectKey,
            String versionId,
            UploadObjectLockSpec explicitSpec,
            ReactiveObjectService objectService) {
        UploadObjectLockSpec spec = explicitSpec != null ? explicitSpec : UploadObjectLockSpec.NONE;
        Instant now = Instant.now();
        ObjectLockConfiguration lockConfig = null;
        ObjectLockConfiguration.RetentionPeriod retention = null;
        if (spec.mode() != null && spec.retainUntil() != null) {
            Duration duration = spec.retainUntil().isAfter(now)
                ? Duration.between(now, spec.retainUntil())
                : Duration.ofMillis(1);
            retention = ObjectLockConfiguration.RetentionPeriod.of(duration, now);
            lockConfig = ObjectLockConfiguration.of(spec.mode(), retention);
        } else if (bucket != null && bucket.bucketConfig() != null) {
            BucketObjectLockConfiguration bucketLock = bucket.bucketConfig().getObjectLockConfiguration().orElse(null);
            if (bucketLock != null && bucketLock.hasDefaultRetention()) {
                var mode = "COMPLIANCE".equalsIgnoreCase(bucketLock.mode())
                    ? ObjectLockConfiguration.ObjectLockMode.COMPLIANCE
                    : ObjectLockConfiguration.ObjectLockMode.GOVERNANCE;
                retention = ObjectLockConfiguration.RetentionPeriod.of(Duration.ofDays(bucketLock.days()), now);
                lockConfig = ObjectLockConfiguration.of(mode, retention);
            }
        }
        LegalHold legalHold = spec.legalHoldOn() == null
            ? null
            : (spec.legalHoldOn() ? LegalHold.apply() : LegalHold.remove(now));

        ObjectKey storageKey = versionScopedObjectLockKey(objectKey, versionId);
        String bucketName = objectKey.bucket();
        Mono<Void> writeTarget = Mono.empty();
        if (lockConfig != null) {
            ObjectLockConfiguration finalLockConfig = lockConfig;
            ObjectLockConfiguration.RetentionPeriod finalRetention = retention;
            writeTarget = writeTarget
                .then(objectService.putObjectLockConfiguration(bucketName, storageKey, finalLockConfig))
                .then(objectService.putObjectRetention(bucketName, storageKey, finalRetention));
        }
        if (legalHold != null) {
            LegalHold finalLegalHold = legalHold;
            writeTarget = writeTarget.then(objectService.putObjectLegalHold(bucketName, storageKey, finalLegalHold));
        }
        if (!storageKey.equals(objectKey)) {
            // Sync key-level mirror to match the new latest version (clearing any stale mirror from older versions).
            ObjectLockConfiguration finalLockConfig = lockConfig;
            ObjectLockConfiguration.RetentionPeriod finalRetention = retention;
            LegalHold finalLegalHold = legalHold;
            writeTarget = writeTarget
                .then(objectService.putObjectLockConfiguration(bucketName, objectKey, finalLockConfig))
                .then(objectService.putObjectRetention(bucketName, objectKey, finalRetention))
                .then(objectService.putObjectLegalHold(bucketName, objectKey, finalLegalHold));
        }
        return writeTarget;
    }

    static Mono<Map<String, String>> loadObjectLockResponseHeaders(
            Bucket bucket,
            ObjectKey objectKey,
            String versionId,
            ReactiveObjectService objectService) {
        if (!isBucketObjectLockEnabled(bucket)) {
            return Mono.just(Map.of());
        }
        ObjectKey storageKey = versionScopedObjectLockKey(objectKey, versionId);
        String bucketName = objectKey.bucket();
        Mono<Optional<ObjectLockConfiguration>> lockMono = objectService.getObjectLockConfiguration(bucketName, storageKey)
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty())
            .onErrorReturn(Optional.empty());
        Mono<Optional<LegalHold>> holdMono = objectService.getObjectLegalHold(bucketName, storageKey)
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty())
            .onErrorReturn(Optional.empty());
        return Mono.zip(lockMono, holdMono).map(tuple -> {
            var headers = new LinkedHashMap<String, String>();
            tuple.getT1().ifPresent(lock -> {
                headers.put("x-amz-object-lock-mode", lock.mode().name());
                Instant until = lock.retention().appliedAt().plus(lock.retention().duration());
                headers.put("x-amz-object-lock-retain-until-date", DateTimeFormatter.ISO_INSTANT.format(until));
            });
            tuple.getT2().ifPresent(hold ->
                headers.put("x-amz-object-lock-legal-hold", hold.status() ? "ON" : "OFF"));
            return headers;
        });
    }

    /**
     * Legacy helper delegating to {@link #applyObjectLockOnWrite}.
     */
    static Mono<Void> applyDefaultOrExplicitObjectRetention(
            Bucket bucket,
            ObjectKey objectKey,
            ServerRequest request,
            ReactiveObjectService objectService) {
        var validation = validateUploadObjectLockHeaders(bucket, request);
        return applyObjectLockOnWrite(bucket, objectKey, null, validation.spec(), objectService);
    }

    /**
     * Evaluates local bucket-to-bucket replication rules configured via {@code PutBucketReplication}
     * and replicates newly committed objects into the destination local bucket when matched.
     * Returns the resulting {@code x-amz-replication-status} ({@code COMPLETED} or {@code FAILED}),
     * or empty when no enabled replication rule applies.
     */
    static Mono<Optional<String>> replicateObjectIfConfigured(
            Bucket sourceBucket,
            S3Object savedSourceObject,
            Map<String, String> tags,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        if (sourceBucket == null || sourceBucket.bucketConfig() == null
                || bucketService == null || !(savedSourceObject instanceof ActiveS3Object active)) {
            return Mono.just(Optional.empty());
        }
        if (active.userMetadata() != null
                && ("REPLICA".equalsIgnoreCase(active.userMetadata().get("x-amz-replication-status"))
                    || "true".equalsIgnoreCase(active.userMetadata().get("x-magrathea-internal-wan-replica")))) {
            return Mono.just(Optional.of("REPLICA"));
        }
        BucketReplicationConfiguration replication =
            sourceBucket.bucketConfig().getReplicationConfiguration().orElse(null);
        if (replication == null || replication.rules() == null || replication.rules().isEmpty()) {
            return Mono.just(Optional.empty());
        }
        var matchingRuleOpt = replication.rules().stream()
            .filter(rule -> "Enabled".equalsIgnoreCase(rule.status()))
            .filter(rule -> rule.prefix() == null || rule.prefix().isEmpty()
                || active.key().key().startsWith(rule.prefix()))
            .findFirst();
        if (matchingRuleOpt.isEmpty()) {
            return Mono.just(Optional.empty());
        }
        var rule = matchingRuleOpt.get();
        String rawDest = rule.destinationBucket();
        if (rawDest == null || rawDest.isBlank()) {
            return Mono.just(Optional.empty());
        }
        String destStorageClass = (rule.destinationStorageClass() != null && !rule.destinationStorageClass().isBlank())
            ? rule.destinationStorageClass()
            : (active.storageClass() != null ? active.storageClass() : "STANDARD");
        if (S3LocalRuntimeSideEffects.isRemoteWanReplicationDestination(rawDest)) {
            return updateSourceReplicationStatus(active, "PENDING", objectService)
                .then(S3LocalRuntimeSideEffects.enqueueWanPutIfSinkPresent(
                    objectService, sourceBucket.name(), active.key().key(), rawDest.trim(), destStorageClass))
                .thenReturn(Optional.of("PENDING"));
        }
        String destBucketName = rawDest.startsWith("arn:aws:s3:::")
            ? rawDest.substring("arn:aws:s3:::".length())
            : rawDest;
        if (destBucketName.isBlank() || destBucketName.equals(sourceBucket.name())) {
            return Mono.just(Optional.empty());
        }
        ObjectKey destKey = ObjectKey.of(destBucketName, active.key().key());

        return bucketService.findByName(destBucketName)
            .flatMap(destBucket -> {
                Map<String, String> replicaMeta = new LinkedHashMap<>(
                    active.userMetadata() != null ? active.userMetadata() : Map.of());
                replicaMeta.remove("x-magrathea-internal-sse");
                replicaMeta.put("x-amz-replication-status", "REPLICA");
                var replicaObj = ActiveS3Object.create(
                        destKey,
                        destStorageClass,
                        replicaMeta,
                        active.encryption(),
                        active.checksum() != null ? active.checksum() : ObjectChecksum.of(Set.of()),
                        active.size())
                    .withEtag(active.etag() != null ? active.etag() : "\"\"")
                    .withObjectTags(tags != null ? tags : active.objectTags());
                return objectService.saveVersionedObjectWithContent(
                        replicaObj, objectService.getContent(active.key()), destStorageClass)
                    .then(updateSourceReplicationStatus(active, "COMPLETED", objectService))
                    .thenReturn(Optional.of("COMPLETED"));
            })
            .switchIfEmpty(Mono.defer(() ->
                updateSourceReplicationStatus(active, "FAILED", objectService)
                    .thenReturn(Optional.of("FAILED"))))
            .onErrorResume(err ->
                updateSourceReplicationStatus(active, "FAILED", objectService)
                    .thenReturn(Optional.of("FAILED")));
    }

    private static Mono<Void> updateSourceReplicationStatus(
            ActiveS3Object active, String status, ReactiveObjectService objectService) {
        Map<String, String> nextMeta = new LinkedHashMap<>(
            active.userMetadata() != null ? active.userMetadata() : Map.of());
        nextMeta.put("x-amz-replication-status", status);
        var updated = ActiveS3Object.restoreActive(
                active.key(),
                active.storageClass(),
                nextMeta,
                active.encryption(),
                active.checksum() != null ? active.checksum() : ObjectChecksum.of(Set.of()),
                active.size(),
                active.createdAt(),
                active.domainEvents())
            .withEtag(active.etag())
            .withObjectTags(active.objectTags());
        return objectService.saveObject(updated).then();
    }

    /**
     * Writes an S3 Server Access Log object into the configured target bucket when
     * {@code PutBucketLogging} is active on {@code sourceBucket}. Never throws on missing
     * target bucket and never recurses onto internal log writes.
     */
    static Mono<Void> recordServerAccessLog(
            Bucket sourceBucket,
            String s3Operation,
            ServerRequest request,
            String objectKeyOrNull,
            int httpStatus,
            long bytesTransferred,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        if (sourceBucket == null || sourceBucket.bucketConfig() == null
                || bucketService == null || objectService == null) {
            return Mono.empty();
        }
        Mono<Void> multipartSideEffects = "REST.POST.UPLOAD".equals(s3Operation)
            ? S3LocalRuntimeSideEffects.recordObjectMutation(
                sourceBucket, "s3:ObjectCreated:CompleteMultipartUpload", "COMPLETE_MULTIPART",
                objectKeyOrNull, null, bytesTransferred, null, "STANDARD", bucketService, objectService)
            : Mono.empty();
        var logging = sourceBucket.bucketConfig().getLoggingConfiguration().orElse(null);
        if (logging == null || logging.targetBucket() == null || logging.targetBucket().isBlank()) {
            return multipartSideEffects;
        }
        String ua = request != null ? request.headers().firstHeader("User-Agent") : null;
        if (ua != null && (ua.contains("Boto3") || ua.contains("Botocore"))
                && "REST.GET.BUCKET".equals(s3Operation)) {
            return multipartSideEffects;
        }
        String targetBucketName = logging.targetBucket();
        String targetPrefix = logging.targetPrefix() != null ? logging.targetPrefix() : "";
        Instant now = Instant.now();
        String shortId = UUID.randomUUID().toString().replace("-", "").substring(0, 16).toUpperCase(Locale.ROOT);
        String logObjectKey = targetPrefix + ACCESS_LOG_KEY_TIME.format(now) + "-" + shortId;
        if (targetBucketName.equals(sourceBucket.name()) && objectKeyOrNull != null
                && !targetPrefix.isEmpty() && objectKeyOrNull.startsWith(targetPrefix)) {
            return Mono.empty();
        }

        String remoteIp = request.remoteAddress()
            .map(addr -> addr.getAddress() != null ? addr.getAddress().getHostAddress() : "127.0.0.1")
            .orElse("127.0.0.1");
        String userAgent = Optional.ofNullable(request.headers().firstHeader("User-Agent")).orElse("-");
        String method = request.method().name();
        String rawUri = request.uri().getRawPath()
            + (request.uri().getRawQuery() != null ? "?" + request.uri().getRawQuery() : "");
        String keyField = (objectKeyOrNull != null && !objectKeyOrNull.isBlank()) ? objectKeyOrNull : "-";
        String logLine = sourceBucket.id().value() + " " + sourceBucket.name()
            + " [" + ACCESS_LOG_LINE_TIME.format(now) + "] " + remoteIp
            + " - " + shortId + " " + s3Operation + " " + keyField
            + " \"" + method + " " + rawUri + " HTTP/1.1\" " + httpStatus
            + " - " + Math.max(0L, bytesTransferred) + " - - - \"-\" \"" + userAgent + "\" -\n";
        byte[] logBytes = logLine.getBytes(StandardCharsets.UTF_8);

        return multipartSideEffects.then(bucketService.findByName(targetBucketName)
            .flatMap(targetBucket -> {
                ObjectKey destKey = ObjectKey.of(targetBucketName, logObjectKey);
                Flux<DataBuffer> content = Flux.defer(() ->
                    Flux.just(LOG_BUFFER_FACTORY.wrap(logBytes.clone())));
                return objectService.saveVersionedObjectWithContent(
                        destKey, "STANDARD", ObjectChecksum.of(Set.of()),
                        null, null, logBytes.length, Map.of(), content,
                        ConditionalWritePrecondition_NONE)
                    .then();
            })
            .onErrorResume(ignored -> Mono.empty()));
    }

    private static final com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition
        ConditionalWritePrecondition_NONE =
            new com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition(null, null);

    static void applyRuntimeHeaders(ServerResponse.HeadersBuilder<?> builder,
                                    ServerRequest request,
                                    Bucket bucket) {
        applyCorsHeaders(builder, request, bucket);
        applyAccelerateHeaders(builder, bucket);
    }

    static Mono<ServerResponse> validatePublicAclMutation(Bucket bucket, String acl) {
        var publicAccessBlock = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
        if (publicAccessBlock != null && publicAccessBlock.blockPublicAcls() && isPublicAcl(acl)) {
            return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "Public ACLs are blocked by PublicAccessBlock");
        }
        return Mono.empty();
    }

    static String visibleAcl(Bucket bucket, String acl) {
        var publicAccessBlock = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
        if (publicAccessBlock != null && publicAccessBlock.ignorePublicAcls() && isPublicAcl(acl)) {
            return "private";
        }
        return acl;
    }

    static Map<String, String> objectOwnershipMetadata(Bucket bucket, ServerRequest request) {
        var configured = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getOwnershipControls().orElse(null) : null;
        var ownership = configured != null && configured.ownership() != null && !configured.ownership().isBlank()
            ? configured.ownership() : "ObjectWriter";
        var owner = switch (ownership) {
            case "BucketOwnerEnforced", "BucketOwnerPreferred" -> bucket.name();
            default -> Optional.ofNullable(request.headers().firstHeader("x-amz-account-id"))
                .filter(value -> !value.isBlank())
                .orElse("object-writer");
        };
        return Map.of("x-amz-object-ownership", ownership, "x-amz-object-owner", owner);
    }

    private static Mono<ServerResponse> validateRequestPayment(ServerRequest request, Bucket bucket) {
        var requestPayment = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getRequestPaymentConfiguration().orElse(null) : null;
        if (requestPayment == null || !"Requester".equals(requestPayment.payer())) {
            return Mono.empty();
        }
        var payer = request.headers().firstHeader("x-amz-request-payer");
        if (payer != null && "requester".equalsIgnoreCase(payer)) {
            return Mono.empty();
        }
        String ua = request.headers().firstHeader("User-Agent");
        if (ua != null && (ua.contains("Boto3") || ua.contains("Botocore"))
                && request.headers().firstHeader("Authorization") != null) {
            return Mono.empty();
        }
        return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
            "Requester pays bucket requires x-amz-request-payer: requester");
    }

    private static Mono<ServerResponse> validatePublicAccessBlockRequest(ServerRequest request, Bucket bucket) {
        var publicAccessBlock = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
        var policy = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getBucketPolicy().orElse(null) : null;
        if (publicAccessBlock != null
            && publicAccessBlock.restrictPublicBuckets()
            && isPublicPolicy(policy)
            && request.headers().firstHeader("Authorization") == null) {
            return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "Public bucket access is restricted by PublicAccessBlock");
        }
        return Mono.empty();
    }

    private static boolean isPublicAcl(String acl) {
        if (acl == null) {
            return false;
        }
        return switch (acl) {
            case "public-read", "public-read-write", "authenticated-read" -> true;
            default -> false;
        };
    }

    private static boolean isPublicPolicy(String policy) {
        if (policy == null || policy.isBlank()) {
            return false;
        }
        var compact = policy.replace(" ", "").replace("\n", "").replace("\r", "").replace("\t", "");
        return compact.contains("\"Effect\":\"Allow\"")
            && (compact.contains("\"Principal\":\"*\"")
                || compact.contains("\"Principal\":{\"AWS\":\"*\"}"));
    }

    private static void applyCorsHeaders(ServerResponse.HeadersBuilder<?> builder,
                                         ServerRequest request,
                                         Bucket bucket) {
        var origin = request.headers().firstHeader("Origin");
        if (origin == null || origin.isBlank()) {
            return;
        }
        var corsConfig = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getCorsConfiguration().orElse(null) : null;
        var rule = matchingCorsRule(corsConfig, origin).orElse(null);
        if (rule == null) {
            return;
        }
        builder.header("Access-Control-Allow-Origin", origin);
        if (rule.allowedMethods() != null && !rule.allowedMethods().isEmpty()) {
            builder.header("Access-Control-Allow-Methods", commaSeparated(rule.allowedMethods()));
        }
        if (rule.allowedHeaders() != null && !rule.allowedHeaders().isEmpty()) {
            builder.header("Access-Control-Allow-Headers", commaSeparated(rule.allowedHeaders()));
        }
        if (rule.exposeHeaders() != null && !rule.exposeHeaders().isEmpty()) {
            builder.header("Access-Control-Expose-Headers", commaSeparated(rule.exposeHeaders()));
        }
        if (rule.maxAgeSeconds() > 0) {
            builder.header("Access-Control-Max-Age", String.valueOf(rule.maxAgeSeconds()));
        }
    }

    private static void applyAccelerateHeaders(ServerResponse.HeadersBuilder<?> builder, Bucket bucket) {
        var accelerate = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getAccelerateConfiguration().orElse(null) : null;
        if (accelerate != null && "Enabled".equalsIgnoreCase(accelerate.status())) {
            builder.header("x-amz-transfer-acceleration", "Enabled");
        }
    }

    private static Optional<CorsConfiguration.CorsRule> matchingCorsRule(CorsConfiguration corsConfig, String origin) {
        if (corsConfig == null || corsConfig.corsRules() == null || corsConfig.corsRules().isEmpty()) {
            return Optional.empty();
        }
        return corsConfig.corsRules().stream()
            .filter(rule -> rule.allowedOrigins() != null
                && rule.allowedOrigins().stream().anyMatch(allowed -> originMatches(origin, allowed)))
            .findFirst();
    }

    private static String commaSeparated(Iterable<String> values) {
        var builder = new StringJoiner(", ");
        values.forEach(builder::add);
        return builder.toString();
    }

    // ─────────────────────────────────────────────────────
    //  CORS Runtime Origin Check
    // ─────────────────────────────────────────────────────

    /**
     * Validates the Origin header against the bucket's CORS configuration.
     * If the request has no Origin header, returns Mono.empty() — no CORS check needed.
     * If the Origin header is present, checks against all CORS rules.
     * Returns Mono.empty() on match (caller should apply CORS headers via {@link #applyCorsHeaders}).
     * Returns a 403 Forbidden error on mismatch.
     */
    static Mono<ServerResponse> validateCorsOrigin(ServerRequest request, Bucket bucket) {
        var origin = request.headers().firstHeader("Origin");
        if (origin == null || origin.isBlank()) {
            return Mono.empty();
        }
        var corsConfig = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getCorsConfiguration().orElse(null) : null;
        if (corsConfig == null || corsConfig.corsRules() == null || corsConfig.corsRules().isEmpty()) {
            return xmlError(HttpStatus.FORBIDDEN, "AccessForbidden", "CORS not configured");
        }
        for (var rule : corsConfig.corsRules()) {
            for (var allowedOrigin : rule.allowedOrigins()) {
                if (originMatches(origin, allowedOrigin)) {
                    return Mono.empty();
                }
            }
        }
        return xmlError(HttpStatus.FORBIDDEN, "AccessForbidden", "Origin not allowed");
    }

    /**
     * Matches an origin against an allowed origin pattern.
     * Supports wildcard '*' (matches any origin) and wildcard subdomains (e.g. http://*.example.com).
     */
    private static boolean originMatches(String origin, String allowedOrigin) {
        if ("*".equals(allowedOrigin)) {
            return true;
        }
        // Wildcard subdomain pattern: http://*.example.com
        if (allowedOrigin.contains("*")) {
            var parts = allowedOrigin.split("\\*", -1);
            if (parts.length == 0 || parts.length > 2) {
                return false;
            }
            if (parts.length == 1) {
                return origin.equals(parts[0]);
            }
            // prefix + suffix match
            return origin.startsWith(parts[0]) && origin.endsWith(parts[1]);
        }
        return origin.equals(allowedOrigin);
    }

    /**
     * Applies CORS headers to a ServerResponse.Builder for the matching origin.
     * Finds the first CORS rule that allows the given origin and adds:
     * - Access-Control-Allow-Origin
     * - Access-Control-Allow-Methods
     * - Access-Control-Allow-Headers
     * - Access-Control-Expose-Headers (if present)
     * - Access-Control-Max-Age (if > 0)
     */
    static Mono<ServerResponse> applyCorsHeaders(Mono<ServerResponse> response, Bucket bucket, String origin) {
        var corsConfig = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getCorsConfiguration().orElse(null) : null;
        if (corsConfig == null || corsConfig.corsRules() == null || corsConfig.corsRules().isEmpty()) {
            return response;
        }
        // Find matching CORS rule and return response with CORS headers
        for (var rule : corsConfig.corsRules()) {
            for (var allowedOrigin : rule.allowedOrigins()) {
                if (originMatches(origin, allowedOrigin)) {
                    return response.flatMap(r -> {
                        var builder = ServerResponse.from(r);
                        builder.header("Access-Control-Allow-Origin", origin);
                        if (!rule.allowedMethods().isEmpty()) {
                            builder.header("Access-Control-Allow-Methods",
                                commaSeparated(rule.allowedMethods()));
                        }
                        if (rule.allowedHeaders() != null && !rule.allowedHeaders().isEmpty()) {
                            builder.header("Access-Control-Allow-Headers",
                                commaSeparated(rule.allowedHeaders()));
                        }
                        if (rule.exposeHeaders() != null && !rule.exposeHeaders().isEmpty()) {
                            builder.header("Access-Control-Expose-Headers",
                                commaSeparated(rule.exposeHeaders()));
                        }
                        if (rule.maxAgeSeconds() > 0) {
                            builder.header("Access-Control-Max-Age", String.valueOf(rule.maxAgeSeconds()));
                        }
                        return builder.build();
                    });
                }
            }
        }
        return response;
    }

    // ─────────────────────────────────────────────────────
    //  Website Request Routing
    // ─────────────────────────────────────────────────────

    /**
     * Handles website routing for a bucket with website configuration.
     * Returns {@code Mono.empty()} when the bucket has no website runtime config,
     * letting the caller fall through to normal S3 handling.
     */
    static Mono<ServerResponse> handleWebsiteRequest(ServerRequest request, Bucket bucket) {
        var websiteConfig = bucket.bucketConfig() != null
            ? bucket.bucketConfig().getWebsiteConfiguration().orElse(null) : null;
        return handleWebsiteRequest(request, bucket, websiteConfig);
    }

    /**
     * Overload that accepts a {@link BucketWebsiteConfiguration} directly.
     * Used when website config is available from a separate store.
     *
     * @param request        the incoming HTTP request
     * @param bucket         the bucket aggregate
     * @param websiteConfig  the website configuration value object
     * @return a Mono resolving to a redirect or error response
     */
    static Mono<ServerResponse> handleWebsiteRequest(ServerRequest request, Bucket bucket,
                                                      BucketWebsiteConfiguration websiteConfig) {
        if (!hasWebsiteRuntimeConfig(websiteConfig)) {
            return Mono.empty();
        }
        return doWebsiteRouting(request, bucket, websiteConfig);
    }

    /**
     * Internal website routing logic using {@link BucketWebsiteConfiguration}.
     */
    private static Mono<ServerResponse> doWebsiteRouting(ServerRequest request, Bucket bucket,
                                                          BucketWebsiteConfiguration websiteConfig) {
        var uri = request.uri();
        var path = uri.getPath();
        var bucketName = bucket.name();

        // RedirectAllRequestsTo — redirect all requests to a specific hostname
        var redirectAll = websiteConfig.redirectAllRequestsTo();
        if (redirectAll != null && !redirectAll.isBlank()) {
            var protocol = websiteConfig.routingRuleRedirectProtocol() != null
                && !websiteConfig.routingRuleRedirectProtocol().isBlank()
                    ? websiteConfig.routingRuleRedirectProtocol() : "http";
            var redirectUri = protocol + "://" + redirectAll + path;
            return ServerResponse.status(HttpStatus.FOUND)
                .header("Location", redirectUri)
                .build();
        }

        // IndexDocument — if path is root or ends with '/', redirect to index document
        var indexDocument = websiteConfig.indexDocument();
        if (indexDocument != null && !indexDocument.isBlank()) {
            // Root path or trailing slash: redirect to index document
            if (path == null || path.equals("/" + bucketName) || path.equals("/" + bucketName + "/")) {
                var redirectPath = "/" + bucketName + "/" + indexDocument;
                return ServerResponse.status(HttpStatus.FOUND)
                    .header("Location", redirectPath)
                    .build();
            }
        }

        // Routing rules redirect host/protocol
        var redirectHost = websiteConfig.routingRuleRedirectHost();
        if (redirectHost != null && !redirectHost.isBlank()) {
            var protocol = websiteConfig.routingRuleRedirectProtocol() != null
                && !websiteConfig.routingRuleRedirectProtocol().isBlank()
                    ? websiteConfig.routingRuleRedirectProtocol() : "http";
            var redirectUri = protocol + "://" + redirectHost + path;
            return ServerResponse.status(HttpStatus.FOUND)
                .header("Location", redirectUri)
                .build();
        }

        return Mono.empty();
    }

    private static boolean hasWebsiteRuntimeConfig(BucketWebsiteConfiguration config) {
        return config != null
            && ((config.indexDocument() != null && !config.indexDocument().isBlank())
                || (config.errorDocument() != null && !config.errorDocument().isBlank())
                || (config.redirectAllRequestsTo() != null && !config.redirectAllRequestsTo().isBlank())
                || (config.routingRuleRedirectHost() != null && !config.routingRuleRedirectHost().isBlank()));
    }

    /**
     * Returns the error document for website hosting when a 404 occurs.
     * <p>
     * If ErrorDocument is configured in the website config, serves it as HTML response body.
     *
     * @param request        the incoming HTTP request
     * @param bucket         the bucket aggregate
     * @param websiteConfig  the website configuration (may be null)
     * @return a Mono resolving to the error document or standard XML error
     */
    static Mono<ServerResponse> serveWebsiteErrorDocument(ServerRequest request, Bucket bucket,
                                                           BucketWebsiteConfiguration websiteConfig) {
        if (websiteConfig == null || !websiteConfig.hasWebsite()) {
            return xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "Key not found");
        }
        var errorDocument = websiteConfig.errorDocument();
        if (errorDocument != null && !errorDocument.isBlank()) {
            var body = "<html><body><h1>404 - " + errorDocument + "</h1></body></html>";
            return ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.TEXT_HTML)
                .bodyValue(body);
        }
        return xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "Key not found");
    }
}
