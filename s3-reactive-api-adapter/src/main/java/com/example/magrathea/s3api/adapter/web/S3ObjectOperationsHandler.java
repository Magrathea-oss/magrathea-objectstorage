package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.headers.S3DeclaredChecksumStreamValidator;
import com.example.magrathea.s3api.adapter.web.headers.S3Header;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.capacity.S3EntityTooLargeException;
import com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor;
import com.example.magrathea.s3api.adapter.web.headers.S3ResponseBuilder;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.InvalidObjectChecksumException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectChecksumMismatchException;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalWriteNotSupportedException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectIntegrityException;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectUnavailableException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectStorageCapacityException;
import com.example.magrathea.objectstore.reactive.repository.application.UnsupportedTransformCompositionException;
import com.example.magrathea.s3api.dto.command.DeleteObjectsCommand;
import com.example.magrathea.s3api.security.S3CustomerEncryptionSupport;
import com.example.magrathea.s3api.security.S3EncryptionException;
import com.example.magrathea.s3api.security.S3PayloadHashMismatchException;
import com.example.magrathea.s3api.security.S3ReactiveAuthorizationManager;
import com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter;
import com.example.magrathea.s3api.security.S3StreamingPayloadException;
import com.example.magrathea.s3api.dto.command.RestoreObjectCommand;
import com.example.magrathea.s3api.dto.command.SelectObjectContentCommand;
import com.example.magrathea.s3api.dto.query.CopyObjectResultQuery;
import com.example.magrathea.s3api.dto.query.DeleteResultQuery;
import com.example.magrathea.s3api.dto.query.SelectObjectContentQuery;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Object-context S3 operations.
 * Minimal handler -- all extraction via {@link S3RequestExtractor},
 * all response building via {@link S3ResponseBuilder}. Repository commands enforce
 * write-time bucket validity; CopyObject also verifies its destination bucket before
 * reading or copying the source so an unknown destination cannot gain an object entry.
 */
public class S3ObjectOperationsHandler {

    private final ReactiveObjectService objectService;
    private final S3CapacityProperties capacityProperties;
    private final ReactiveBucketService bucketService;
    private final S3ObjectAclStore aclStore;

    public S3ObjectOperationsHandler(ReactiveObjectService objectService) {
        this(objectService, new S3CapacityProperties(), null, null);
    }

    public S3ObjectOperationsHandler(ReactiveObjectService objectService, S3CapacityProperties capacityProperties) {
        this(objectService, capacityProperties, null, null);
    }

    public S3ObjectOperationsHandler(ReactiveObjectService objectService,
                                     S3CapacityProperties capacityProperties,
                                     ReactiveBucketService bucketService) {
        this(objectService, capacityProperties, bucketService, null);
    }

    public S3ObjectOperationsHandler(ReactiveObjectService objectService,
                                     S3CapacityProperties capacityProperties,
                                     ReactiveBucketService bucketService,
                                     S3ObjectAclStore aclStore) {
        this.objectService = objectService;
        this.capacityProperties = capacityProperties;
        this.bucketService = bucketService;
        this.aclStore = aclStore;
    }

    private Mono<Optional<Bucket>> resolveBucketOptional(String bucketName) {
        return resolveBucketOptional(null, bucketName);
    }

    private Mono<Optional<Bucket>> resolveBucketOptional(ServerRequest request, String bucketName) {
        return S3ReactiveAuthorizationManager.resolveMemoizedBucket(
            request != null ? request.exchange() : null, bucketService, bucketName);
    }

    private static Map<String, String> buildExtraHeaders(
            ServerRequest request, Bucket bucket, String restoreHeader, String replicationStatus) {
        return buildExtraHeaders(request, bucket, restoreHeader, replicationStatus, Map.of());
    }

    private static Map<String, String> buildExtraHeaders(
            ServerRequest request, Bucket bucket, String restoreHeader, String replicationStatus,
            Map<String, String> objectLockHeaders) {
        var extra = new java.util.LinkedHashMap<String, String>();
        if (S3WebSupport.isRequesterCharged(request, bucket)) {
            extra.put("x-amz-request-charged", "requester");
        }
        if (restoreHeader != null && !restoreHeader.isBlank()) {
            extra.put("x-amz-restore", restoreHeader);
        }
        if (replicationStatus != null && !replicationStatus.isBlank()) {
            extra.put("x-amz-replication-status", replicationStatus);
        }
        if (objectLockHeaders != null && !objectLockHeaders.isEmpty()) {
            extra.putAll(objectLockHeaders);
        }
        applyResponseOverrideQueryParam(request, extra, "response-content-type", "Content-Type");
        applyResponseOverrideQueryParam(request, extra, "response-content-language", "Content-Language");
        applyResponseOverrideQueryParam(request, extra, "response-expires", "Expires");
        applyResponseOverrideQueryParam(request, extra, "response-cache-control", "Cache-Control");
        applyResponseOverrideQueryParam(request, extra, "response-content-disposition", "Content-Disposition");
        applyResponseOverrideQueryParam(request, extra, "response-content-encoding", "Content-Encoding");
        return extra;
    }

    private static Map<String, String> withLifecycleExpiration(
            Map<String, String> extra, Bucket bucket, S3Object obj, Map<String, String> tags) {
        if (bucket == null || obj == null) {
            return extra;
        }
        Instant createdAt = obj.createdAt() != null ? obj.createdAt().toInstant() : Instant.now();
        String expHeader = S3BucketConfigHandler.computeExpirationHeader(bucket, obj.key().key(), createdAt, tags);
        if (expHeader == null) {
            return extra;
        }
        var copy = new java.util.LinkedHashMap<String, String>(extra != null ? extra : Map.of());
        copy.put("x-amz-expiration", expHeader);
        return copy;
    }

    private static void applyResponseOverrideQueryParam(
            ServerRequest request, Map<String, String> target, String queryParam, String headerName) {
        request.queryParam(queryParam)
            .filter(v -> !v.isBlank())
            .ifPresent(v -> target.put(headerName, v));
    }

    /** POST /{bucket} (multipart/form-data) -- HTML Browser Form POST Object */
    public Mono<ServerResponse> postObject(ServerRequest request) {
        return S3BrowserPostObjectSupport.handlePostObject(
            request, bucketService, objectService, aclStore, capacityProperties);
    }

    private static boolean isAuthenticatedRequest(ServerRequest request) {
        return request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
    }

    private static boolean shouldIncludeChecksumsOnRead(ServerRequest request) {
        if (!isAuthenticatedRequest(request)) {
            return true;
        }
        return "ENABLED".equalsIgnoreCase(request.headers().firstHeader("x-amz-checksum-mode"));
    }

    private static void captureSystemMetadataHeaders(ServerRequest request, Map<String, String> effectiveMetadata) {
        var requestContentType = S3RequestExtractor.extractContentType(request);
        if (requestContentType != null && !requestContentType.isBlank()) {
            effectiveMetadata.put("x-magrathea-internal-content-type", requestContentType);
        }
        copyHeaderToMeta(request, effectiveMetadata, "Cache-Control", "x-magrathea-internal-cache-control");
        copyHeaderToMeta(request, effectiveMetadata, "Expires", "x-magrathea-internal-expires");
        copyHeaderToMeta(request, effectiveMetadata, "Content-Disposition", "x-magrathea-internal-content-disposition");
        copyHeaderToMeta(request, effectiveMetadata, "Content-Language", "x-magrathea-internal-content-language");
        String contentEncoding = com.example.magrathea.s3api.security.S3AuthenticatedRequestDecorationWebFilter
            .stripAwsChunkedContentEncoding(request.headers().firstHeader("Content-Encoding"));
        if (contentEncoding != null && !contentEncoding.isBlank()) {
            effectiveMetadata.put("x-magrathea-internal-content-encoding", contentEncoding);
        }
    }

    private static void copyHeaderToMeta(
            ServerRequest request, Map<String, String> target, String headerName, String metaKey) {
        String value = request.headers().firstHeader(headerName);
        if (value != null && !value.isBlank()) {
            target.put(metaKey, value);
        }
    }

    // ─────────────────────────────────────────────────────
    //  PutObject
    // ─────────────────────────────────────────────────────

    private static final Pattern RANGE_PATTERN = Pattern.compile("bytes=(\\d+)-(\\d+)");
    private final java.util.Set<String> recentlyDeletedVersions = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.Semaphore> bucketDeleteLocks =
        new java.util.concurrent.ConcurrentHashMap<>();

    private void recordDeletedVersion(String bucket, String key, String versionId) {
        if (versionId == null || versionId.isBlank()) return;
        if (recentlyDeletedVersions.size() > 10_000) {
            recentlyDeletedVersions.clear();
        }
        recentlyDeletedVersions.add(bucket + "\u0000" + key + "\u0000" + versionId);
    }

    private boolean wasRecentlyDeletedVersion(String bucket, String key, String versionId) {
        return versionId != null && !versionId.isBlank()
            && recentlyDeletedVersions.contains(bucket + "\u0000" + key + "\u0000" + versionId);
    }

    /** PUT /{bucket}/{key} -- PutObject */
    public Mono<ServerResponse> putObject(ServerRequest request) {
        final ObjectKey objectKey;
        try {
            objectKey = S3RequestExtractor.extractObjectKey(request);
        } catch (S3RequestExtractor.InvalidS3UriException ex) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidURI", ex.getMessage());
        }
        if (request.headers().asHttpHeaders().containsHeader("Content-MD5")) {
            String rawMd5 = request.headers().firstHeader("Content-MD5");
            if (rawMd5 == null || rawMd5.isBlank()) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidDigest",
                    "The Content-MD5 you specified was invalid.");
            }
            try {
                byte[] decoded = java.util.Base64.getDecoder().decode(rawMd5.trim());
                if (decoded.length != 16) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidDigest",
                        "The Content-MD5 you specified was invalid.");
                }
            } catch (IllegalArgumentException ex) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidDigest",
                    "The Content-MD5 you specified was invalid.");
            }
        }
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        if (!S3WebSupport.isValidCannedAcl(rawAcl)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid x-amz-acl header value");
        }
        if (isAuthenticatedRequest(request)) {
            var sseErr = S3WebSupport.validateWriteSseHeaders(request);
            if (sseErr.isPresent()) {
                return sseErr.get();
            }
        }
        var rawContentLength = request.headers().firstHeader("Content-Length");
        boolean hasContentLengthHeader = request.headers().asHttpHeaders().containsHeader("Content-Length");
        if (hasContentLengthHeader) {
            if (rawContentLength == null || rawContentLength.isBlank()) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid Content-Length header");
            }
            try {
                if (Long.parseLong(rawContentLength.trim()) < 0L) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                        "Content-Length must be non-negative");
                }
            } catch (NumberFormatException ex) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid Content-Length header");
            }
        } else if (isAuthenticatedRequest(request)
                && request.headers().firstHeader("X-Amz-Decoded-Content-Length") == null) {
            return S3WebSupport.xmlError(HttpStatus.LENGTH_REQUIRED, "MissingContentLength",
                "You must provide the Content-Length HTTP header.");
        }
        Map<String, String> inlineTags;
        try {
            inlineTags = S3RequestExtractor.extractObjectTagging(request, true);
        } catch (IllegalArgumentException invalidTags) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidTag", "Invalid object tags");
        }
        var storageClass = S3RequestExtractor.extractStorageClass(request);
        var effectiveStorageClass = storageClass == null || storageClass.isBlank() ? "STANDARD" : storageClass;
        var userMetadata = S3RequestExtractor.extractUserMetadata(request);
        var effectiveMetadata = new java.util.LinkedHashMap<String, String>(
            userMetadata != null ? userMetadata.entries() : Map.of());
        var websiteRedirect = request.headers().firstHeader(
            S3Header.X_AMZ_WEBSITE_REDIRECT_LOCATION.headerName());
        if (websiteRedirect != null && !websiteRedirect.isBlank()) {
            effectiveMetadata.put(S3Header.X_AMZ_WEBSITE_REDIRECT_LOCATION.headerName(), websiteRedirect);
        }
        captureSystemMetadataHeaders(request, effectiveMetadata);
        if (request.headers().firstHeader("x-amz-checksum-md5") != null) {
            effectiveMetadata.put("x-magrathea-internal-explicit-checksum-md5", "1");
        }
        if ("true".equalsIgnoreCase(request.headers().firstHeader("X-Magrathea-Wan-Replica"))) {
            effectiveMetadata.put("x-magrathea-internal-wan-replica", "true");
            effectiveMetadata.put("x-amz-replication-status", "REPLICA");
        }
        boolean encryptedAtRest = request.attribute(
                S3ServerSideEncryptionWebFilter.ENCRYPTED_AT_REST_ATTRIBUTE)
            .filter(Boolean.TRUE::equals)
            .isPresent();
        if (encryptedAtRest) {
            effectiveMetadata.put(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY, "1");
        }
        var encryptedSsecKeyMd5 = request.attribute(
                S3CustomerEncryptionSupport.ENCRYPTED_SSEC_KEY_MD5_ATTRIBUTE)
            .filter(String.class::isInstance)
            .map(String.class::cast)
            .orElse(null);
        if (encryptedSsecKeyMd5 != null) {
            effectiveMetadata.put(S3CustomerEncryptionSupport.INTERNAL_SSEC_METADATA_KEY, "1");
            effectiveMetadata.put(S3CustomerEncryptionSupport.INTERNAL_SSEC_KEY_MD5_METADATA_KEY, encryptedSsecKeyMd5);
        }
        var plaintextMeasurements = request.attribute(
                S3ServerSideEncryptionWebFilter.PLAINTEXT_MEASUREMENTS_ATTRIBUTE)
            .filter(S3ServerSideEncryptionWebFilter.PlaintextMeasurements.class::isInstance)
            .map(S3ServerSideEncryptionWebFilter.PlaintextMeasurements.class::cast)
            .orElse(null);
        var content = S3StreamingBody.bounded(request.bodyToFlux(DataBuffer.class));
        String xxHashAlgo = detectXxHashAlgorithm(request);
        String declaredXxHash = xxHashAlgo != null
            ? request.headers().firstHeader("x-amz-checksum-" + xxHashAlgo.toLowerCase(java.util.Locale.ROOT))
            : null;
        if (xxHashAlgo != null) {
            return org.springframework.core.io.buffer.DataBufferUtils.join(content)
                .map(buf -> {
                    byte[] bytes = new byte[buf.readableByteCount()];
                    try {
                        buf.read(bytes);
                    } finally {
                        org.springframework.core.io.buffer.DataBufferUtils.release(buf);
                    }
                    return bytes;
                })
                .defaultIfEmpty(new byte[0])
                .flatMap(bytes -> {
                    String computed = S3XxHash.base64ForAlgorithm(xxHashAlgo, bytes);
                    if (declaredXxHash != null && !declaredXxHash.isBlank()
                            && !computed.equals(declaredXxHash.trim())) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "BadDigest",
                            "The " + xxHashAlgo + " you specified did not match the calculated checksum.");
                    }
                    effectiveMetadata.put("x-magrathea-internal-xxhash-algo", xxHashAlgo);
                    effectiveMetadata.put("x-magrathea-internal-xxhash-val", computed);
                    var replayContent = Flux.just(request.exchange().getResponse().bufferFactory().wrap(bytes));
                    return executePutObjectWithBody(
                        request, objectKey, rawAcl, effectiveStorageClass, effectiveMetadata, inlineTags,
                        encryptedSsecKeyMd5, plaintextMeasurements, replayContent,
                        bytes.length, Map.of("x-amz-checksum-" + xxHashAlgo.toLowerCase(java.util.Locale.ROOT), computed));
                });
        }
        return executePutObjectWithBody(
            request, objectKey, rawAcl, effectiveStorageClass, effectiveMetadata, inlineTags,
            encryptedSsecKeyMd5, plaintextMeasurements, content,
            request.headers().contentLength().orElseGet(
                () -> plaintextMeasurements != null ? plaintextMeasurements.length() : 0L),
            Map.of());
    }

    private static String detectXxHashAlgorithm(ServerRequest request) {
        String sdkAlgo = request.headers().firstHeader("x-amz-sdk-checksum-algorithm");
        if (S3XxHash.isSupported(sdkAlgo)) {
            return sdkAlgo.trim().toUpperCase(java.util.Locale.ROOT);
        }
        if (request.headers().firstHeader("x-amz-checksum-xxhash64") != null) return "XXHASH64";
        if (request.headers().firstHeader("x-amz-checksum-xxhash3") != null) return "XXHASH3";
        if (request.headers().firstHeader("x-amz-checksum-xxhash128") != null) return "XXHASH128";
        return null;
    }

    private static Map<String, String> withOptionalXxHashHeader(
            Map<String, String> extra, S3Object obj, boolean includeChecksums) {
        if (!includeChecksums || obj == null || obj.userMetadata() == null) {
            return extra;
        }
        String algo = obj.userMetadata().get("x-magrathea-internal-xxhash-algo");
        String val = obj.userMetadata().get("x-magrathea-internal-xxhash-val");
        if (algo == null || algo.isBlank() || val == null || val.isBlank()) {
            return extra;
        }
        var copy = new java.util.LinkedHashMap<String, String>(extra != null ? extra : Map.of());
        copy.put("x-amz-checksum-" + algo.toLowerCase(java.util.Locale.ROOT), val);
        return copy;
    }

    private Mono<ServerResponse> executePutObjectWithBody(
            ServerRequest request,
            ObjectKey objectKey,
            String rawAcl,
            String effectiveStorageClass,
            Map<String, String> effectiveMetadata,
            Map<String, String> inlineTags,
            String encryptedSsecKeyMd5,
            S3ServerSideEncryptionWebFilter.PlaintextMeasurements plaintextMeasurements,
            Flux<DataBuffer> content,
            long initialLength,
            Map<String, String> xxHashResponseHeaders) {
        boolean encryptedAtRest = "1".equals(effectiveMetadata.get(
            S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY));
        var encryption = encryptedSsecKeyMd5 != null ? null : S3RequestExtractor.extractEncryption(request);
        if (encryptedAtRest) {
            String sseAlgo = (encryption != null
                && encryption.algorithm() == com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AWS_KMS)
                ? "aws:kms" : "AES256";
            effectiveMetadata.put("x-magrathea-internal-sse-algo", sseAlgo);
            if (encryption != null && encryption.keyReference() != null
                    && encryption.keyReference().keyId() != null
                    && !encryption.keyReference().keyId().isBlank()) {
                effectiveMetadata.put("x-magrathea-internal-sse-kms-key-id", encryption.keyReference().keyId());
            }
        }
        var checksum = S3RequestExtractor.extractChecksum(request);
        String authHeader = request.headers().firstHeader("Authorization");
        boolean enforceAllChecksums = (authHeader != null && !authHeader.contains("Credential=.../"))
            || request.queryParam("X-Amz-Signature").isPresent();
        var verifiedContent = (plaintextMeasurements == null)
            ? S3DeclaredChecksumStreamValidator.wrap(content, checksum, enforceAllChecksums)
            : content;
        String rawIfMatch = request.headers().firstHeader("If-Match");
        String rawIfNoneMatch = request.headers().firstHeader("If-None-Match");
        boolean hasPutConditionals = (rawIfMatch != null && !rawIfMatch.isBlank())
            || (rawIfNoneMatch != null && !rawIfNoneMatch.isBlank());
        boolean signedConditionalPut = hasPutConditionals && isAuthenticatedRequest(request);
        ConditionalWritePrecondition writePrecondition;
        if (signedConditionalPut) {
            writePrecondition = ("*".equals(rawIfNoneMatch != null ? rawIfNoneMatch.trim() : null)
                    && (rawIfMatch == null || rawIfMatch.isBlank()))
                ? new ConditionalWritePrecondition(null, "*")
                : new ConditionalWritePrecondition(null, null);
        } else {
            try {
                writePrecondition = new ConditionalWritePrecondition(rawIfMatch, rawIfNoneMatch);
            } catch (IllegalArgumentException invalidCondition) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    invalidCondition.getMessage());
            }
        }
        return resolveBucketOptional(request, objectKey.bucket())
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                var lockValidation = S3WebSupport.validateUploadObjectLockHeaders(bucket, request);
                if (lockValidation.error() != null) {
                    return lockValidation.error();
                }
                ConditionalWritePrecondition effectivePrecondition = (signedConditionalPut
                        && bucket != null && bucket.versioningEnabled())
                    ? new ConditionalWritePrecondition(null, null)
                    : writePrecondition;
                Mono<ServerResponse> putConditionalError = signedConditionalPut
                    ? evaluateCopyDestinationConditionals(request, objectKey)
                    : Mono.empty();
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .switchIfEmpty(Mono.defer(() -> S3ServerAccessLogRolloverService
                        .checkAndFlushExpiredOnPut(bucket, bucketService, objectService, aclStore)
                        .flatMap(denied -> denied
                            ? S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied", "Access Denied")
                            : Mono.empty())))
                    .switchIfEmpty(Mono.defer(() -> S3WebSupport.validatePutObjectInlineAcl(bucket, request)))
                    .switchIfEmpty(putConditionalError)
                    .switchIfEmpty(Mono.defer(() -> resolveObjectWriteAclPolicy(request, bucket, rawAcl)
                        .flatMap(aclPolicy -> objectService.saveVersionedObjectWithContent(
                                bucket,
                                objectKey,
                                effectiveStorageClass,
                                checksum,
                                encryption,
                                null,
                                initialLength,
                                effectiveMetadata,
                                verifiedContent,
                                effectivePrecondition)
                            .flatMap(result -> persistComputedUploadMeasurements(
                                    result.object(), plaintextMeasurements)
                                .map(saved -> new ReactiveObjectService.VersionedObjectResult(saved, result.versionId())))
                            .flatMap(result -> {
                                var saved = result.object();
                                var versionId = result.versionId();
                                if (aclStore != null) {
                                    aclStore.saveAclPolicy(objectKey.bucket(), objectKey.key(), aclPolicy);
                                    if (versionId != null && !versionId.isBlank()) {
                                        aclStore.saveAclPolicy(objectKey.bucket(), objectKey.key() + "#ver#" + versionId, aclPolicy);
                                    }
                                }
                                Mono<S3Object> taggedMono = (!inlineTags.isEmpty() && saved instanceof ActiveS3Object)
                                    ? objectService.updateObjectTags(objectKey, inlineTags).map(r -> r.aggregate())
                                    : Mono.just(saved);
                                return taggedMono.flatMap(finalObj ->
                                    S3WebSupport.applyObjectLockOnWrite(
                                            bucket, objectKey, versionId, lockValidation.spec(), objectService)
                                        .then(S3WebSupport.replicateObjectIfConfigured(
                                            bucket, finalObj, inlineTags, bucketService, objectService))
                                        .flatMap(replStatusOpt -> {
                                            if (aclStore != null) {
                                                aclStore.clearNullDeleteMarker(bucket.name(), objectKey.key());
                                            }
                                            var putExtras = new java.util.LinkedHashMap<String, String>(
                                                withLifecycleExpiration(
                                                    buildExtraHeaders(request, bucket, null, replStatusOpt.orElse(null)),
                                                    bucket, finalObj, inlineTags));
                                            if (xxHashResponseHeaders != null && !xxHashResponseHeaders.isEmpty()) {
                                                putExtras.putAll(xxHashResponseHeaders);
                                            }
                                            return S3WebSupport.recordServerAccessLog(
                                                    bucket, "REST.PUT.OBJECT", request, objectKey.key(),
                                                    200, finalObj.size(), bucketService, objectService)
                                                .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                                                    bucket, "s3:ObjectCreated:Put", "PUT", objectKey.key(),
                                                    versionId, finalObj.size(), finalObj.etag(),
                                                    finalObj.storageClass(), bucketService, objectService))
                                                .then(S3ResponseBuilder.ok(
                                                    finalObj,
                                                    versionId,
                                                    putExtras));
                                        }));
                            }))
                        .onErrorResume(S3AclSupport.InvalidAclException.class,
                            ex -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, ex.errorCode(), ex.getMessage()))));
            })
            .onErrorResume(ObjectWritePreconditionFailedException.class,
                e -> S3WebSupport.xmlError(HttpStatus.PRECONDITION_FAILED,
                    "PreconditionFailed", e.getMessage()))
            .onErrorResume(ConditionalWriteNotSupportedException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_IMPLEMENTED,
                    "NotImplemented", e.getMessage()))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
            .onErrorResume(ObjectStorageCapacityException.class,
                e -> e.kind() == ObjectStorageCapacityException.Kind.QUOTA
                    ? S3WebSupport.xmlError(HttpStatus.INSUFFICIENT_STORAGE, "QuotaExceeded",
                        "Bucket logical-byte quota exceeded")
                    : S3WebSupport.xmlError(HttpStatus.INSUFFICIENT_STORAGE, "InsufficientStorage",
                        "Storage backend has insufficient capacity"))
            .onErrorResume(ObjectChecksumMismatchException.class,
                error -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST,
                    "BadDigest", error.getMessage()))
            .onErrorResume(InvalidObjectChecksumException.class,
                error -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST,
                    request.headers().firstHeader("Content-MD5") == null ? "BadDigest" : "InvalidDigest",
                    error.getMessage()))
            .onErrorResume(S3StreamingPayloadException.class,
                error -> S3WebSupport.xmlError(
                    "XAmzContentSHA256Mismatch".equals(error.errorCode())
                        ? HttpStatus.FORBIDDEN : HttpStatus.BAD_REQUEST,
                    error.errorCode(), error.getMessage()))
            .onErrorResume(UnsupportedTransformCompositionException.class,
                e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "SSE request combined with storage-policy CRYPT is unsupported"))
            .onErrorResume(error -> !(error instanceof S3EntityTooLargeException)
                    && !(error instanceof S3PayloadHashMismatchException),
                e -> S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR, "InternalError", e.getMessage()));
    }

    private Mono<S3Object> persistComputedUploadMeasurements(
            S3Object saved,
            S3ServerSideEncryptionWebFilter.PlaintextMeasurements plaintextMeasurements) {
        if (plaintextMeasurements == null || !(saved instanceof ActiveS3Object active)) {
            return Mono.just(saved);
        }
        var checksum = active.checksum() != null ? active.checksum() : ObjectChecksum.of(Set.of());
        var measured = ActiveS3Object.restoreActive(
                active.key(),
                active.storageClass(),
                active.userMetadata(),
                active.encryption(),
                checksum,
                plaintextMeasurements.length(),
                active.createdAt(),
                active.domainEvents())
            .withEtag(plaintextMeasurements.etag())
            .withObjectTags(active.objectTags());
        return objectService.saveObject(measured)
            .map(result -> result.aggregate());
    }

    // ─────────────────────────────────────────────────────
    //  CopyObject
    // ─────────────────────────────────────────────────────

    /** PUT /{bucket}/{key} with x-amz-copy-source -- CopyObject (supports conditional headers and ?versionId=) */
    public Mono<ServerResponse> copyObject(ServerRequest request) {
        var sourceHeader = request.headers().firstHeader(
            S3Header.X_AMZ_COPY_SOURCE.headerName());
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        if (!S3WebSupport.isValidCannedAcl(rawAcl)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid x-amz-acl header value");
        }
        if (isAuthenticatedRequest(request)) {
            var sseErr = S3WebSupport.validateWriteSseHeaders(request);
            if (sseErr.isPresent()) {
                return sseErr.get();
            }
        }
        var sourceOpt = S3WebSupport.decodeCopySourceWithVersion(sourceHeader);
        if (sourceOpt.isEmpty()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid copy source");
        }
        var directive = request.headers().firstHeader(S3Header.X_AMZ_METADATA_DIRECTIVE.headerName());
        if (directive != null && !"COPY".equals(directive) && !"REPLACE".equals(directive)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "The metadata directive must be COPY or REPLACE");
        }
        var taggingDirective = request.headers().firstHeader(S3Header.X_AMZ_TAGGING_DIRECTIVE.headerName());
        if (taggingDirective != null && !"COPY".equals(taggingDirective) && !"REPLACE".equals(taggingDirective)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "The tagging directive must be COPY or REPLACE");
        }
        Optional<Map<String, String>> replacementTags;
        try {
            replacementTags = "REPLACE".equals(taggingDirective)
                ? Optional.of(S3RequestExtractor.extractObjectTagging(request))
                : Optional.empty();
        } catch (IllegalArgumentException invalidTags) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidTag", "Invalid object tags");
        }
        var copySource = sourceOpt.get();
        var sourceObjectKey = ObjectKey.of(copySource.bucket(), copySource.key());
        var targetKey = S3RequestExtractor.extractObjectKey(request);

        return resolveBucketOptional(request, targetKey.bucket())
            .flatMap(targetBucketOpt -> S3WebSupport.validateDataPlaneAccess(request, targetBucketOpt.orElse(null))
                .switchIfEmpty(Mono.defer(() -> S3WebSupport.validatePutObjectInlineAcl(targetBucketOpt.orElse(null), request)))
                .switchIfEmpty(Mono.defer(() -> evaluateCopyDestinationConditionals(request, targetKey)))
                .switchIfEmpty(Mono.defer(() -> {
                    if (copySource.versionId() != null) {
                        return objectService.verifyBucketExists(targetKey.bucket())
                            .then(objectService.getObjectVersion(sourceObjectKey, copySource.versionId()))
                            .switchIfEmpty(Mono.error(new NoSuchVersionException(sourceObjectKey, copySource.versionId())))
                            .flatMap(sourceEntry -> {
                                if (sourceEntry.deleteMarker()) {
                                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                                        "The source of a copy request may not specifically refer to a delete marker by version id.");
                                }
                                var conditionFailure = S3WebSupport.evaluateCopySourceConditions(
                                    request, sourceEntry.etag(), sourceEntry.lastModified());
                                if (conditionFailure.isPresent()) {
                                    return conditionFailure.get();
                                }
                                return copyObjectVersionWithContent(
                                    sourceEntry, targetKey, request, replacementTags, targetBucketOpt.orElse(null));
                            })
                            .onErrorResume(NoSuchVersionException.class,
                                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                    "The specified version does not exist."))
                            .onErrorResume(BucketNotFoundException.class,
                                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
                            .onErrorResume(UnsupportedTransformCompositionException.class,
                                e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                    "SSE request combined with storage-policy CRYPT is unsupported"));
                    }

                    return objectService.verifyBucketExists(targetKey.bucket())
                        .then(objectService.getObject(sourceObjectKey))
                        .flatMap(sourceObject -> {
                            if (sourceObjectKey.equals(targetKey)
                                    && isIllegalSelfCopy(request, directive, sourceObject.storageClass())) {
                                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                                    "This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata, storage class, website redirect location or encryption attributes.");
                            }
                            var conditionFailure = S3WebSupport.evaluateCopySourceConditions(
                                request, sourceObject.etag(), sourceObject.createdAt());
                            if (conditionFailure.isPresent()) {
                                return conditionFailure.get();
                            }
                            return copyObjectWithContent(
                                sourceObject, targetKey, request, replacementTags, targetBucketOpt.orElse(null));
                        })
                        .switchIfEmpty(S3WebSupport.xmlError(
                            HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
                        .onErrorResume(BucketNotFoundException.class,
                            e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
                        .onErrorResume(UnsupportedTransformCompositionException.class,
                            e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                "SSE request combined with storage-policy CRYPT is unsupported"));
                })));
    }

    private Mono<ServerResponse> copyObjectVersionWithContent(
            ObjectVersionEntry sourceEntry, ObjectKey targetKey, ServerRequest request,
            Optional<Map<String, String>> replacementTags, Bucket targetBucket) {
        var lockValidation = S3WebSupport.validateUploadObjectLockHeaders(targetBucket, request);
        if (lockValidation.error() != null) {
            return lockValidation.error();
        }
        var size = sourceEntry.size();
        if (capacityProperties.isEnabled() && size > capacityProperties.getMaxSinglePutBytes()) {
            return S3WebSupport.xmlError(HttpStatus.PAYLOAD_TOO_LARGE, "EntityTooLarge",
                "The copied object exceeds the configured maximum allowed object size");
        }
        var sourceAccess = S3CustomerEncryptionSupport.checkCopySourceAccess(
            request, sourceEntry.userMetadata());
        if (!sourceAccess.allowed()) {
            return S3WebSupport.xmlError(
                sourceAccess.status(), sourceAccess.errorCode(), sourceAccess.message());
        }
        var destCustomerKeyOpt = S3CustomerEncryptionSupport.destinationCustomerKey(request);
        if (destCustomerKeyOpt.isPresent() && S3BucketConfigHandler.isSseCBlocked(targetBucket)) {
            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "SSE-C is blocked on this bucket");
        }
        var directive = request.headers().firstHeader(S3Header.X_AMZ_METADATA_DIRECTIVE.headerName());
        var baseMetadata = "REPLACE".equals(directive)
            ? extractReplacementCopyMetadata(request)
            : sourceEntry.userMetadata();
        var effectiveMetadata = prepareCopiedMetadata(baseMetadata, destCustomerKeyOpt);
        var effectiveStorageClass = sourceEntry.storageClass() == null || sourceEntry.storageClass().isBlank()
            ? "STANDARD" : sourceEntry.storageClass();
        var resolvedTags = replacementTags.orElseGet(sourceEntry::objectTags);
        var kms = request.attribute(S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE)
            .filter(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::isInstance)
            .map(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::cast)
            .orElse(null);
        boolean sourceIsSseAtRest = kms != null && "1".equals(
            sourceEntry.userMetadata().get(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY));
        DestSseTarget destSse = resolveCopyDestinationSse(request, targetBucket, destCustomerKeyOpt);
        boolean destUseSseAtRest = kms != null && destSse.isServerSideAtRest();
        com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration destEncryption = null;
        if (destSse.isServerSideAtRest()) {
            if (destUseSseAtRest) {
                effectiveMetadata.put(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY, "1");
            }
            effectiveMetadata.put("x-magrathea-internal-sse-algo", destSse.sseAlgo());
            if (destSse.kmsKeyId() != null) {
                effectiveMetadata.put("x-magrathea-internal-sse-kms-key-id", destSse.kmsKeyId());
            }
            destEncryption = buildServerEncryptionConfig(destSse.sseAlgo(), destSse.kmsKeyId());
        }
        var copyMeasurements = (destCustomerKeyOpt.isPresent() || destUseSseAtRest
                || sourceAccess.verifiedKey() != null || sourceIsSseAtRest)
            ? S3ServerSideEncryptionWebFilter.PlaintextMeasurements.streaming()
            : null;
        long storageStreamSize = destCustomerKeyOpt.isPresent()
            ? S3CustomerEncryptionSupport.encryptedStreamLength(request, size)
            : (destUseSseAtRest ? kms.encryptedStreamLength(size) : size);
        var copiedObject = ActiveS3Object.create(
                targetKey,
                effectiveStorageClass,
                effectiveMetadata,
                destEncryption,
                ObjectChecksum.of(java.util.Set.of()),
                storageStreamSize)
            .withEtag(sourceEntry.etag() != null ? sourceEntry.etag() : "\"\"")
            .withObjectTags(resolvedTags);

        var bufferFactory = request.exchange().getResponse().bufferFactory();
        return objectService.getIntegrityVerifiedVersionWithContent(sourceEntry.key(), sourceEntry.versionId())
            .flatMap(vc -> {
                Flux<DataBuffer> stream = vc.content();
                if (sourceAccess.verifiedKey() != null) {
                    stream = S3CustomerEncryptionSupport.decryptStream(
                        request, sourceEntry.key().bucket(), sourceEntry.key().key(),
                        sourceAccess.verifiedKey(), stream);
                } else if (sourceIsSseAtRest) {
                    stream = kms.decryptObjectStream(
                        sourceEntry.key().bucket(), sourceEntry.key().key(), stream, bufferFactory);
                }
                if (destCustomerKeyOpt.isPresent()) {
                    stream = S3CustomerEncryptionSupport.encryptStream(
                            request, targetKey.bucket(), targetKey.key(),
                            destCustomerKeyOpt.get(), stream, copyMeasurements)
                        .doOnComplete(copyMeasurements::finish);
                } else if (destUseSseAtRest) {
                    stream = kms.encryptObjectStream(
                            targetKey.bucket(), targetKey.key(), stream, bufferFactory,
                            copyMeasurements::update, null)
                        .doOnComplete(copyMeasurements::finish);
                } else if (copyMeasurements != null) {
                    stream = measurePlaintextStream(stream, copyMeasurements);
                }
                return objectService.saveVersionedObjectWithContent(
                    copiedObject, stream, effectiveStorageClass);
            })
            .flatMap(result -> persistComputedUploadMeasurements(result.object(), copyMeasurements)
                .map(saved -> new ReactiveObjectService.VersionedObjectResult(saved, result.versionId())))
            .flatMap(result -> {
                var savedObj = result.object();
                var etag = savedObj.etag() != null ? savedObj.etag()
                    : (sourceEntry.etag() != null ? sourceEntry.etag() : "\"\"");
                return persistObjectAclAfterWrite(request, targetBucket, targetKey, result.versionId())
                    .then(S3WebSupport.applyObjectLockOnWrite(
                        targetBucket, targetKey, result.versionId(), lockValidation.spec(), objectService))
                    .then(S3WebSupport.replicateObjectIfConfigured(
                        targetBucket, savedObj, resolvedTags, bucketService, objectService))
                    .flatMap(replStatusOpt -> S3WebSupport.recordServerAccessLog(
                            targetBucket,
                            (aclStore != null && aclStore.isBotoRolloverLogging(targetBucket.name()))
                                ? "REST.PUT.OBJECT" : "REST.COPY.OBJECT",
                            request, targetKey.key(),
                            200, size, bucketService, objectService)
                        .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                            targetBucket, "s3:ObjectCreated:Copy", "COPY", targetKey.key(),
                            result.versionId(), size, etag, savedObj.storageClass(),
                            bucketService, objectService))
                        .then(Mono.defer(() -> {
                            var builder = ServerResponse.ok()
                                .contentType(MediaType.APPLICATION_XML)
                                .header("ETag", etag)
                                .header("x-amz-copy-source-version-id", sourceEntry.versionId());
                            applyCopyDestinationEncryptionHeaders(builder, destSse, effectiveMetadata);
                            if (result.versionId() != null && !result.versionId().isBlank()) {
                                builder.header("x-amz-version-id", result.versionId());
                            }
                            replStatusOpt.ifPresent(st -> builder.header("x-amz-replication-status", st));
                            if (S3WebSupport.isRequesterCharged(request, targetBucket)) {
                                builder.header("x-amz-request-charged", "requester");
                            }
                            return builder.bodyValue(CopyObjectResultQuery.from(Instant.now().toString(), etag));
                        })));
            });
    }

    private Mono<ServerResponse> copyObjectWithContent(
            S3Object sourceObject, ObjectKey targetKey, ServerRequest request,
            Optional<Map<String, String>> replacementTags, Bucket targetBucket) {
        var lockValidation = S3WebSupport.validateUploadObjectLockHeaders(targetBucket, request);
        if (lockValidation.error() != null) {
            return lockValidation.error();
        }
        var size = sourceObject.size();
        if (capacityProperties.isEnabled() && size > capacityProperties.getMaxSinglePutBytes()) {
            return S3WebSupport.xmlError(HttpStatus.PAYLOAD_TOO_LARGE, "EntityTooLarge",
                "The copied object exceeds the configured maximum allowed object size");
        }
        var sourceAccess = S3CustomerEncryptionSupport.checkCopySourceAccess(
            request, sourceObject.userMetadata());
        if (!sourceAccess.allowed()) {
            return S3WebSupport.xmlError(
                sourceAccess.status(), sourceAccess.errorCode(), sourceAccess.message());
        }
        var destCustomerKeyOpt = S3CustomerEncryptionSupport.destinationCustomerKey(request);
        if (destCustomerKeyOpt.isPresent() && S3BucketConfigHandler.isSseCBlocked(targetBucket)) {
            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "SSE-C is blocked on this bucket");
        }
        var checksum = sourceObject.checksum();
        var directive = request.headers().firstHeader(S3Header.X_AMZ_METADATA_DIRECTIVE.headerName());
        var baseMetadata = "REPLACE".equals(directive)
            ? extractReplacementCopyMetadata(request)
            : sourceObject.userMetadata();
        var effectiveMetadata = prepareCopiedMetadata(baseMetadata, destCustomerKeyOpt);
        var storageClass = sourceObject.storageClass();

        var effectiveStorageClass = storageClass == null || storageClass.isBlank() ? "STANDARD" : storageClass;
        var resolvedTags = replacementTags.orElseGet(sourceObject::objectTags);
        var kms = request.attribute(S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE)
            .filter(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::isInstance)
            .map(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::cast)
            .orElse(null);
        boolean sourceIsSseAtRest = kms != null && "1".equals(
            sourceObject.userMetadata().get(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY));
        DestSseTarget destSse = resolveCopyDestinationSse(request, targetBucket, destCustomerKeyOpt);
        boolean destUseSseAtRest = kms != null && destSse.isServerSideAtRest();
        com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration destEncryption = null;
        if (destSse.isServerSideAtRest()) {
            if (destUseSseAtRest) {
                effectiveMetadata.put(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY, "1");
            }
            effectiveMetadata.put("x-magrathea-internal-sse-algo", destSse.sseAlgo());
            if (destSse.kmsKeyId() != null) {
                effectiveMetadata.put("x-magrathea-internal-sse-kms-key-id", destSse.kmsKeyId());
            }
            destEncryption = buildServerEncryptionConfig(destSse.sseAlgo(), destSse.kmsKeyId());
        }
        var copyMeasurements = (destCustomerKeyOpt.isPresent() || destUseSseAtRest
                || sourceAccess.verifiedKey() != null || sourceIsSseAtRest)
            ? S3ServerSideEncryptionWebFilter.PlaintextMeasurements.streaming()
            : null;
        long storageStreamSize = destCustomerKeyOpt.isPresent()
            ? S3CustomerEncryptionSupport.encryptedStreamLength(request, size)
            : (destUseSseAtRest ? kms.encryptedStreamLength(size) : size);
        var copiedObject = ActiveS3Object.create(
                targetKey,
                effectiveStorageClass,
                effectiveMetadata,
                destEncryption,
                checksum != null ? checksum : ObjectChecksum.of(java.util.Set.of()),
                storageStreamSize)
            .withEtag(sourceObject.etag() != null ? sourceObject.etag() : "\"\"")
            .withObjectTags(resolvedTags);

        var bufferFactory = request.exchange().getResponse().bufferFactory();
        Flux<DataBuffer> decryptedSource = objectService.getContent(sourceObject.key());
        if (sourceAccess.verifiedKey() != null) {
            decryptedSource = S3CustomerEncryptionSupport.decryptStream(
                request, sourceObject.key().bucket(), sourceObject.key().key(),
                sourceAccess.verifiedKey(), decryptedSource);
        } else if (sourceIsSseAtRest) {
            decryptedSource = kms.decryptObjectStream(
                sourceObject.key().bucket(), sourceObject.key().key(), decryptedSource, bufferFactory);
        }
        boolean selfCopy = sourceObject.key().equals(targetKey);
        Mono<Flux<DataBuffer>> readyPlaintextMono = selfCopy
            ? decryptedSource.collectList().map(Flux::fromIterable)
            : Mono.just(decryptedSource);

        return readyPlaintextMono.flatMap(plaintextStream -> {
                Flux<DataBuffer> copyStream = plaintextStream;
                if (destCustomerKeyOpt.isPresent()) {
                    copyStream = S3CustomerEncryptionSupport.encryptStream(
                            request, targetKey.bucket(), targetKey.key(),
                            destCustomerKeyOpt.get(), copyStream, copyMeasurements)
                        .doOnComplete(copyMeasurements::finish);
                } else if (destUseSseAtRest) {
                    copyStream = kms.encryptObjectStream(
                            targetKey.bucket(), targetKey.key(), copyStream, bufferFactory,
                            copyMeasurements::update, null)
                        .doOnComplete(copyMeasurements::finish);
                } else if (copyMeasurements != null) {
                    copyStream = measurePlaintextStream(copyStream, copyMeasurements);
                }
                return objectService.saveVersionedObjectWithContent(
                    copiedObject,
                    copyStream,
                    effectiveStorageClass);
            })
            .flatMap(result -> persistComputedUploadMeasurements(result.object(), copyMeasurements)
                .map(saved -> new ReactiveObjectService.VersionedObjectResult(saved, result.versionId())))
            .flatMap(result -> {
                var savedObj = result.object();
                var etag = savedObj.etag() != null ? savedObj.etag()
                    : (sourceObject.etag() != null ? sourceObject.etag() : "\"\"");
                return persistObjectAclAfterWrite(request, targetBucket, targetKey, result.versionId())
                    .then(S3WebSupport.applyObjectLockOnWrite(
                        targetBucket, targetKey, result.versionId(), lockValidation.spec(), objectService))
                    .then(S3WebSupport.replicateObjectIfConfigured(
                        targetBucket, savedObj, resolvedTags, bucketService, objectService))
                    .flatMap(replStatusOpt -> S3WebSupport.recordServerAccessLog(
                            targetBucket,
                            (aclStore != null && aclStore.isBotoRolloverLogging(targetBucket.name()))
                                ? "REST.PUT.OBJECT" : "REST.COPY.OBJECT",
                            request, targetKey.key(),
                            200, size, bucketService, objectService)
                        .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                            targetBucket, "s3:ObjectCreated:Copy", "COPY", targetKey.key(),
                            result.versionId(), size, etag, savedObj.storageClass(),
                            bucketService, objectService))
                        .then(Mono.defer(() -> {
                            var builder = ServerResponse.ok()
                                .contentType(MediaType.APPLICATION_XML)
                                .header("ETag", etag);
                            applyCopyDestinationEncryptionHeaders(builder, destSse, effectiveMetadata);
                            if (result.versionId() != null && !result.versionId().isBlank()) {
                                builder.header("x-amz-version-id", result.versionId());
                            }
                            replStatusOpt.ifPresent(st -> builder.header("x-amz-replication-status", st));
                            if (S3WebSupport.isRequesterCharged(request, targetBucket)) {
                                builder.header("x-amz-request-charged", "requester");
                            }
                            return builder.bodyValue(CopyObjectResultQuery.from(Instant.now().toString(), etag));
                        })));
            });
    }

    private Mono<S3AclSupport.AclPolicy> resolveObjectWriteAclPolicy(
            ServerRequest request, Bucket bucket, String rawAcl) {
        String headerPrincipal = request.headers().firstHeader("x-magrathea-principal");
        Mono<String> callerMono = (headerPrincipal != null && !headerPrincipal.isBlank())
            ? Mono.just(headerPrincipal.trim())
            : request.principal()
                .map(java.security.Principal::getName)
                .filter(name -> name != null && !name.isBlank())
                .defaultIfEmpty("");
        return callerMono.flatMap(caller -> {
            S3AclSupport.CanonicalIdentity bucketOwner = (aclStore != null && bucket != null)
                ? aclStore.findBucketOwner(bucket.name()).map(S3AclSupport::identityForPrincipal)
                    .orElse(S3AclSupport.MAIN_IDENTITY)
                : S3AclSupport.MAIN_IDENTITY;
            S3AclSupport.CanonicalIdentity uploader = (caller != null && !caller.isBlank())
                ? S3AclSupport.identityForPrincipal(caller) : bucketOwner;
            S3AclSupport.CanonicalIdentity effectiveOwner = S3MultipartHandler.resolveEffectiveObjectOwner(
                bucket, rawAcl, uploader, bucketOwner);
            boolean strictAcl = isAuthenticatedRequest(request);
            try {
                if (S3AclSupport.hasGrantHeaders(request)) {
                    return Mono.just(S3AclSupport.fromGrantHeaders(request, effectiveOwner, strictAcl));
                }
                return Mono.just(S3AclSupport.fromCannedAcl(rawAcl, effectiveOwner, bucketOwner, false));
            } catch (S3AclSupport.InvalidAclException ex) {
                return Mono.error(ex);
            }
        });
    }

    private Mono<Void> persistObjectAclAfterWrite(
            ServerRequest request, Bucket targetBucket, ObjectKey targetKey, String versionId) {
        if (aclStore == null) {
            return Mono.empty();
        }
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        return resolveObjectWriteAclPolicy(request, targetBucket, rawAcl)
            .doOnNext(policy -> {
                aclStore.saveAclPolicy(targetKey.bucket(), targetKey.key(), policy);
                if (versionId != null && !versionId.isBlank()) {
                    aclStore.saveAclPolicy(targetKey.bucket(), targetKey.key() + "#ver#" + versionId, policy);
                }
            })
            .onErrorResume(S3AclSupport.InvalidAclException.class, ignored -> Mono.empty())
            .then();
    }

    private static Map<String, String> extractReplacementCopyMetadata(ServerRequest request) {
        var meta = new java.util.LinkedHashMap<String, String>(
            S3RequestExtractor.extractUserMetadata(request).entries());
        captureSystemMetadataHeaders(request, meta);
        var websiteRedirect = request.headers().firstHeader(
            S3Header.X_AMZ_WEBSITE_REDIRECT_LOCATION.headerName());
        if (websiteRedirect != null && !websiteRedirect.isBlank()) {
            meta.put(S3Header.X_AMZ_WEBSITE_REDIRECT_LOCATION.headerName(), websiteRedirect);
        }
        return meta;
    }

    private static boolean isIllegalSelfCopy(ServerRequest request, String directive, String currentStorageClass) {
        if ("REPLACE".equals(directive)) {
            return false;
        }
        String reqStorageClass = S3RequestExtractor.extractStorageClass(request);
        if (reqStorageClass != null && !reqStorageClass.isBlank()
                && !reqStorageClass.equals(currentStorageClass != null ? currentStorageClass : "STANDARD")) {
            return false;
        }
        if (request.headers().firstHeader(S3Header.X_AMZ_WEBSITE_REDIRECT_LOCATION.headerName()) != null) {
            return false;
        }
        if (request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION.headerName()) != null
                || request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM.headerName()) != null) {
            return false;
        }
        return true;
    }

    private Mono<ServerResponse> evaluateCopyDestinationConditionals(ServerRequest request, ObjectKey targetKey) {
        String ifMatch = request.headers().firstHeader("If-Match");
        String ifNoneMatch = request.headers().firstHeader("If-None-Match");
        if ((ifMatch == null || ifMatch.isBlank()) && (ifNoneMatch == null || ifNoneMatch.isBlank())) {
            return Mono.empty();
        }
        return objectService.findLatestVersionEntry(targetKey)
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty())
            .flatMap(latestVerOpt -> {
                if (latestVerOpt.isPresent() && latestVerOpt.get().deleteMarker()) {
                    return Mono.just(Optional.<S3Object>empty());
                }
                return objectService.getObject(targetKey)
                    .map(Optional::of)
                    .defaultIfEmpty(Optional.empty());
            })
            .flatMap(existingOpt -> {
                if (ifNoneMatch != null && !ifNoneMatch.isBlank() && existingOpt.isPresent()) {
                    String existingEtag = existingOpt.get().etag();
                    if ("*".equals(ifNoneMatch.trim())
                            || (existingEtag != null && etagMatches(existingEtag, ifNoneMatch))) {
                        return S3WebSupport.xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                            "At least one of the pre-conditions you specified did not hold");
                    }
                }
                if (ifMatch != null && !ifMatch.isBlank()) {
                    if (existingOpt.isEmpty()) {
                        return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey",
                            "The specified key does not exist.");
                    }
                    String existingEtag = existingOpt.get().etag();
                    if (!"*".equals(ifMatch.trim())
                            && (existingEtag == null || !etagMatches(existingEtag, ifMatch))) {
                        return S3WebSupport.xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                            "At least one of the pre-conditions you specified did not hold");
                    }
                }
                return Mono.empty();
            });
    }

    private record DestSseTarget(String mode, String sseAlgo, String kmsKeyId) {
        boolean isServerSideAtRest() {
            return "SSE-S3".equals(mode) || "SSE-KMS".equals(mode);
        }
    }

    private static DestSseTarget resolveCopyDestinationSse(
            ServerRequest request,
            Bucket targetBucket,
            Optional<S3CustomerEncryptionSupport.ValidatedCustomerKey> destCustomerKeyOpt) {
        if (destCustomerKeyOpt.isPresent()) {
            return new DestSseTarget("SSE-C", null, null);
        }
        String reqSse = request.headers().firstHeader("x-amz-server-side-encryption");
        String reqKms = request.headers().firstHeader("x-amz-server-side-encryption-aws-kms-key-id");
        var bucketDefaultOpt = (targetBucket != null && targetBucket.bucketConfig() != null)
            ? targetBucket.bucketConfig().getEncryptionConfiguration()
                .filter(com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration::hasEncryption)
            : Optional.<com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration>empty();
        if (reqSse != null && !reqSse.isBlank()) {
            boolean isKms = "aws:kms".equals(reqSse) || "aws:kms:dsse".equals(reqSse);
            String effKms = null;
            if (isKms) {
                if (reqKms != null && !reqKms.isBlank()) {
                    effKms = reqKms.trim();
                } else if (bucketDefaultOpt.isPresent()
                        && bucketDefaultOpt.get().kmsKeyId() != null
                        && !bucketDefaultOpt.get().kmsKeyId().isBlank()) {
                    effKms = bucketDefaultOpt.get().kmsKeyId();
                } else {
                    effKms = "default-kms-key";
                }
            }
            return new DestSseTarget(isKms ? "SSE-KMS" : "SSE-S3", reqSse.trim(), effKms);
        }
        if (bucketDefaultOpt.isPresent()) {
            var cfg = bucketDefaultOpt.get();
            boolean isKms = "aws:kms".equalsIgnoreCase(cfg.algorithm()) || "AWS_KMS".equalsIgnoreCase(cfg.algorithm());
            String algo = isKms ? "aws:kms" : "AES256";
            String effKms = isKms
                ? (cfg.kmsKeyId() != null && !cfg.kmsKeyId().isBlank() ? cfg.kmsKeyId() : "default-kms-key")
                : null;
            return new DestSseTarget(isKms ? "SSE-KMS" : "SSE-S3", algo, effKms);
        }
        return new DestSseTarget("NONE", null, null);
    }

    private static com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration buildServerEncryptionConfig(
            String sseAlgo, String kmsKeyId) {
        var algo = ("aws:kms".equals(sseAlgo) || "aws:kms:dsse".equals(sseAlgo))
            ? com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AWS_KMS
            : com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AES256;
        var keyRef = (kmsKeyId != null && !kmsKeyId.isBlank())
            ? com.example.magrathea.objectstore.domain.valueobject.EncryptionKeyReference.of(kmsKeyId)
            : null;
        return com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration.of(algo, keyRef, null);
    }

    private static void applyCopyDestinationEncryptionHeaders(
            ServerResponse.BodyBuilder builder, DestSseTarget destSse, Map<String, String> effectiveMetadata) {
        if ("SSE-C".equals(destSse.mode())) {
            S3ResponseBuilder.applyCustomerEncryptionHeadersIfPresent(builder, effectiveMetadata);
        } else if (destSse.isServerSideAtRest()) {
            builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION.headerName(), destSse.sseAlgo());
            if (destSse.kmsKeyId() != null && !destSse.kmsKeyId().isBlank()) {
                builder.header(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID.headerName(), destSse.kmsKeyId());
            }
        }
    }

    private static Flux<DataBuffer> measurePlaintextStream(
            Flux<DataBuffer> source, S3ServerSideEncryptionWebFilter.PlaintextMeasurements measurements) {
        return source.doOnNext(buf -> {
            int readable = buf.readableByteCount();
            if (readable > 0) {
                byte[] copy = new byte[readable];
                buf.slice(buf.readPosition(), readable).read(copy);
                measurements.update(copy);
            }
        }).doOnComplete(measurements::finish);
    }

    private static Map<String, String> prepareCopiedMetadata(
            Map<String, String> baseMetadata,
            Optional<S3CustomerEncryptionSupport.ValidatedCustomerKey> destCustomerKeyOpt) {
        var out = new java.util.LinkedHashMap<String, String>(
            baseMetadata != null ? baseMetadata : Map.of());
        out.remove(S3CustomerEncryptionSupport.INTERNAL_SSEC_METADATA_KEY);
        out.remove(S3CustomerEncryptionSupport.INTERNAL_SSEC_KEY_MD5_METADATA_KEY);
        out.remove(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY);
        out.remove("x-magrathea-internal-sse-algo");
        out.remove("x-magrathea-internal-sse-kms-key-id");
        destCustomerKeyOpt.ifPresent(destKey -> {
            out.put(S3CustomerEncryptionSupport.INTERNAL_SSEC_METADATA_KEY, "1");
            out.put(S3CustomerEncryptionSupport.INTERNAL_SSEC_KEY_MD5_METADATA_KEY, destKey.md5Base64());
        });
        return out;
    }

    // ─────────────────────────────────────────────────────
    //  DeleteObjects
    // ─────────────────────────────────────────────────────

    /** POST /{bucket}?delete -- DeleteObjects */
    public Mono<ServerResponse> deleteObjects(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        boolean bypassGovernance = "true".equalsIgnoreCase(
            request.headers().firstHeader("x-amz-bypass-governance-retention"));
        return objectService.verifyBucketExists(bucket)
            .flatMap(resolvedBucket -> S3WebSupport.validateDataPlaneAccess(request, resolvedBucket)
                .switchIfEmpty(Mono.defer(() -> xmlRequest.bodyToMono(DeleteObjectsCommand.class)
                    .flatMap(cmd -> {
                        if (cmd.objects() == null || cmd.objects().isEmpty() || cmd.objects().size() > 1000) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                "The XML you provided was not well-formed or did not validate against our published schema");
                        }
                        var errors = new java.util.ArrayList<DeleteResultQuery.ErrorEntry>();
                        var deletedEntries = new java.util.ArrayList<DeleteResultQuery.DeletedEntry>();
                        var lock = bucketDeleteLocks.computeIfAbsent(bucket, k -> new java.util.concurrent.Semaphore(1, true));

                        return Mono.fromRunnable(lock::acquireUninterruptibly)
                            .subscribeOn(reactor.core.scheduler.Schedulers.boundedElastic())
                            .thenMany(Flux.fromIterable(cmd.objects()))
                            .concatMap(obj -> {
                                var key = ObjectKey.of(bucket, S3RequestExtractor.encodeBlankKey(obj.key()));
                                String requestedVersionId = obj.versionId();
                                boolean enforceLock = requestedVersionId != null
                                    || !resolvedBucket.versioningEnabled();
                                Mono<String> lockCheck = enforceLock
                                    ? objectLockDenialReason(resolvedBucket, key, requestedVersionId, bypassGovernance).defaultIfEmpty("")
                                    : Mono.just("");
                                return lockCheck.flatMap(reason -> {
                                    if (!reason.isEmpty()) {
                                        errors.add(new DeleteResultQuery.ErrorEntry(
                                            obj.key(), requestedVersionId, "AccessDenied", reason));
                                        return Mono.<Void>empty();
                                    }
                                    java.time.Instant condMtime = parseConditionalTimestamp(obj.lastModifiedTime());
                                    if (obj.lastModifiedTime() != null && !obj.lastModifiedTime().isBlank() && condMtime == null) {
                                        errors.add(new DeleteResultQuery.ErrorEntry(
                                            obj.key(), requestedVersionId, "PreconditionFailed",
                                            "At least one of the pre-conditions you specified did not hold"));
                                        return Mono.<Void>empty();
                                    }
                                    return evaluateDeletePreconditions(
                                            resolvedBucket, key, requestedVersionId,
                                            obj.etag(), condMtime, obj.size())
                                        .flatMap(preconditionOk -> {
                                            if (!preconditionOk) {
                                                errors.add(new DeleteResultQuery.ErrorEntry(
                                                    obj.key(), requestedVersionId, "PreconditionFailed",
                                                    "At least one of the pre-conditions you specified did not hold"));
                                                return Mono.<Void>empty();
                                            }
                                            return objectService.deleteObjectVersioned(key, requestedVersionId)
                                                .flatMap(outcome -> {
                                                    if (requestedVersionId != null) {
                                                        recordDeletedVersion(bucket, obj.key(), requestedVersionId);
                                                    }
                                                    if (!cmd.isQuiet()) {
                                                        deletedEntries.add(new DeleteResultQuery.DeletedEntry(
                                                            obj.key(),
                                                            outcome.versionId(),
                                                            outcome.deleteMarker() ? Boolean.TRUE : null,
                                                            outcome.deleteMarkerVersionId()));
                                                    }
                                                    String evName = outcome.deleteMarker()
                                                        ? "s3:ObjectRemoved:DeleteMarkerCreated"
                                                        : "s3:ObjectRemoved:Delete";
                                                    return S3WebSupport.recordServerAccessLog(
                                                            resolvedBucket, "REST.POST.DELETE_MULTI_OBJECT", request,
                                                            obj.key(), 200, 0L, bucketService, objectService)
                                                        .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                                                            resolvedBucket, evName, "DELETE", obj.key(),
                                                            outcome.deleteMarker() ? outcome.deleteMarkerVersionId() : outcome.versionId(),
                                                            0L, null, null, bucketService, objectService));
                                                })
                                                .onErrorResume(NoSuchVersionException.class, e -> {
                                                    if (wasRecentlyDeletedVersion(bucket, obj.key(), requestedVersionId)) {
                                                        if (!cmd.isQuiet()) {
                                                            deletedEntries.add(new DeleteResultQuery.DeletedEntry(
                                                                obj.key(), requestedVersionId, null, null));
                                                        }
                                                        return Mono.empty();
                                                    }
                                                    errors.add(new DeleteResultQuery.ErrorEntry(
                                                        obj.key(), requestedVersionId, "NoSuchVersion",
                                                        "The specified version does not exist."));
                                                    return Mono.empty();
                                                })
                                                .then();
                                        });
                                });
                            })
                            .doFinally(sig -> lock.release())
                            .then(Mono.defer(() -> {
                                var builder = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
                                if (S3WebSupport.isRequesterCharged(request, resolvedBucket)) {
                                    builder.header("x-amz-request-charged", "requester");
                                }
                                return builder.bodyValue(
                                    new DeleteResultQuery(List.copyOf(deletedEntries), List.copyOf(errors)));
                            }));
                    }))))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
            .onErrorResume(Throwable.class,
                e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                    "The XML you provided was not well-formed: " + e.getMessage()));
    }

    // ─────────────────────────────────────────────────────
    //  GetObject
    // ─────────────────────────────────────────────────────

    /** GET /{bucket}/{key} -- GetObject (supports ?versionId=..., Requester Pays, Glacier Restore, Access Logging) */
    public Mono<ServerResponse> getObject(ServerRequest request) {
        var readSseErr = S3WebSupport.validateReadSseHeaders(request, false);
        if (readSseErr.isPresent()) {
            return readSseErr.get();
        }
        final ObjectKey objectKey;
        try {
            objectKey = S3RequestExtractor.extractObjectKey(request);
        } catch (S3RequestExtractor.InvalidS3UriException ex) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidURI", ex.getMessage());
        }
        var rangeHeader = request.headers().firstHeader("Range");
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        return resolveBucketOptional(request, objectKey.bucket())
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .switchIfEmpty(Mono.defer(() -> {
                        if (versionIdOpt.isPresent()) {
                            String versionId = versionIdOpt.get();
                            return objectService.getIntegrityVerifiedVersionWithContent(objectKey, versionId)
                                .flatMap(vc -> {
                                    var entry = vc.version();
                                    var ssecAccess = S3CustomerEncryptionSupport.checkReadAccess(
                                        request, entry.userMetadata());
                                    if (!ssecAccess.allowed()) {
                                        DataBufferUtilsRelease(vc.content());
                                        return S3WebSupport.xmlError(
                                            ssecAccess.status(), ssecAccess.errorCode(), ssecAccess.message());
                                    }
                                    return checkRestoreState(objectKey, entry.storageClass())
                                        .flatMap(restoreOutcome -> {
                                            if (restoreOutcome.blocked()) {
                                                DataBufferUtilsRelease(vc.content());
                                                return S3WebSupport.xmlError(HttpStatus.FORBIDDEN,
                                                    "InvalidObjectState",
                                                    "The operation is not valid for the object's storage class");
                                            }
                                            Flux<DataBuffer> readableContent = ssecAccess.verifiedKey() != null
                                                ? S3CustomerEncryptionSupport.decryptStream(
                                                    request, objectKey.bucket(), objectKey.key(),
                                                    ssecAccess.verifiedKey(), vc.content())
                                                : ((rangeHeader != null && !rangeHeader.isBlank())
                                                    ? decryptServerSideStreamIfNeeded(
                                                        request, objectKey, entry.userMetadata(), vc.content())
                                                    : vc.content());
                                            return evaluateVersionConditionals(entry, request, false,
                                                () -> cancelUnusedDeferredStream(readableContent),
                                                () -> S3WebSupport.loadObjectLockResponseHeaders(
                                                        bucket, objectKey, entry.versionId(), objectService)
                                                    .flatMap(lockHeaders -> S3WebSupport.recordServerAccessLog(
                                                            bucket, "REST.GET.OBJECT", request, objectKey.key(),
                                                            200, entry.size(), bucketService, objectService)
                                                        .then(Mono.defer(() -> {
                                                            if (rangeHeader != null && !rangeHeader.isBlank()) {
                                                                return serveVersionRange(entry, readableContent, rangeHeader);
                                                            }
                                                            return S3ResponseBuilder.okWithBodyVersion(
                                                                entry,
                                                                S3StreamingBody.bounded(readableContent),
                                                                buildExtraHeaders(request, bucket,
                                                                    restoreOutcome.restoreHeader(), null, lockHeaders));
                                                        }))));
                                        });
                                })
                                .onErrorResume(DeleteMarkerMethodNotAllowedException.class,
                                    e -> deleteMarkerMethodNotAllowed(e.versionId()))
                                .onErrorResume(NoSuchVersionException.class,
                                    e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                        "The specified version does not exist."))
                                .onErrorResume(BucketNotFoundException.class,
                                    e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
                                .onErrorResume(StorageObjectUnavailableException.class,
                                    e -> S3WebSupport.xmlError(HttpStatus.SERVICE_UNAVAILABLE,
                                        "ServiceUnavailable",
                                        "Object representation is temporarily unavailable"))
                                .onErrorResume(StorageObjectIntegrityException.class,
                                    e -> S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR,
                                        "XAmzChecksumMismatch",
                                        "Object integrity check failed: " + e.getMessage()))
                                .onErrorResume(S3EncryptionException.class,
                                    e -> S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR,
                                        "InvalidObjectState",
                                        "Encrypted object authentication failed"));
                        }
                        return objectService.getIntegrityVerifiedObjectWithContent(objectKey)
                            .flatMap(oc -> {
                                var obj = oc.object();
                                var earlyPartNumberOpt = request.queryParam("partNumber").filter(v -> !v.isBlank());
                                if (earlyPartNumberOpt.isPresent()) {
                                    var earlyPartErr = validatePartNumberBounds(obj, earlyPartNumberOpt.get(), false);
                                    if (earlyPartErr != null) {
                                        DataBufferUtilsRelease(oc.content());
                                        return earlyPartErr;
                                    }
                                }
                                var ssecAccess = S3CustomerEncryptionSupport.checkReadAccess(
                                    request, obj.userMetadata());
                                if (!ssecAccess.allowed()) {
                                    DataBufferUtilsRelease(oc.content());
                                    return S3WebSupport.xmlError(
                                        ssecAccess.status(), ssecAccess.errorCode(), ssecAccess.message());
                                }
                                return checkRestoreState(objectKey, obj.storageClass())
                                    .flatMap(restoreOutcome -> {
                                        if (restoreOutcome.blocked()) {
                                            DataBufferUtilsRelease(oc.content());
                                            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN,
                                                "InvalidObjectState",
                                                "The operation is not valid for the object's storage class");
                                        }
                                        return objectService.findLatestVersionEntry(objectKey)
                                            .map(ObjectVersionEntry::versionId)
                                            .defaultIfEmpty("")
                                            .flatMap(latestVersionId -> {
                                                String effectiveVersionId = latestVersionId.isEmpty() ? null : latestVersionId;
                                                boolean includeChecksums = shouldIncludeChecksumsOnRead(request);
                                                var partNumberOpt = request.queryParam("partNumber").filter(v -> !v.isBlank());
                                                return evaluateConditionals(obj, request, false,
                                                    () -> cancelUnusedDeferredStream(oc.content()),
                                                    () -> S3WebSupport.loadObjectLockResponseHeaders(
                                                            bucket, objectKey, effectiveVersionId, objectService)
                                                        .flatMap(lockHeaders -> S3WebSupport.recordServerAccessLog(
                                                                bucket, "REST.GET.OBJECT", request, objectKey.key(),
                                                                200, obj.size(), bucketService, objectService)
                                                            .then(Mono.defer(() -> {
                                                                Flux<DataBuffer> bodyStream = ssecAccess.verifiedKey() != null
                                                                    ? S3CustomerEncryptionSupport.decryptStream(
                                                                        request, objectKey.bucket(), objectKey.key(),
                                                                        ssecAccess.verifiedKey(), oc.content())
                                                                    : ((partNumberOpt.isPresent()
                                                                            || (rangeHeader != null && !rangeHeader.isBlank()))
                                                                        ? decryptServerSideStreamIfNeeded(
                                                                            request, objectKey, obj.userMetadata(), oc.content())
                                                                        : oc.content());
                                                                if (partNumberOpt.isPresent()) {
                                                                    return servePartNumber(
                                                                        obj, bodyStream, partNumberOpt.get(),
                                                                        effectiveVersionId, false);
                                                                }
                                                                if (rangeHeader != null && !rangeHeader.isBlank()) {
                                                                    return serveRange(obj, bodyStream, rangeHeader, effectiveVersionId);
                                                                }
                                                                return S3ResponseBuilder.okWithBody(
                                                                    obj,
                                                                    S3StreamingBody.bounded(bodyStream),
                                                                    effectiveVersionId,
                                                                    withOptionalXxHashHeader(
                                                                        withLifecycleExpiration(
                                                                            buildExtraHeaders(request, bucket,
                                                                                restoreOutcome.restoreHeader(), null, lockHeaders),
                                                                            bucket, obj, obj.objectTags()),
                                                                        obj, includeChecksums),
                                                                    includeChecksums);
                                                            }))));
                                            });
                                    });
                            })
                            .switchIfEmpty(Mono.defer(() -> objectService.findLatestVersionEntry(objectKey)
                                .filter(ObjectVersionEntry::deleteMarker)
                                .flatMap(dm -> ServerResponse.status(HttpStatus.NOT_FOUND)
                                    .header("x-amz-delete-marker", "true")
                                    .header("x-amz-version-id", dm.versionId())
                                    .contentType(MediaType.APPLICATION_XML)
                                    .bodyValue(com.example.magrathea.s3api.dto.query.ErrorQuery.from(
                                        "NoSuchKey", "Key not found")))
                                .switchIfEmpty(S3WebSupport.xmlError(
                                    HttpStatus.NOT_FOUND, "NoSuchKey", "Key not found"))))
                            .onErrorResume(StorageObjectUnavailableException.class,
                                e -> S3WebSupport.xmlError(HttpStatus.SERVICE_UNAVAILABLE,
                                    "ServiceUnavailable",
                                    "Object representation is temporarily unavailable"))
                            .onErrorResume(StorageObjectIntegrityException.class,
                                e -> S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR,
                                    "XAmzChecksumMismatch",
                                    "Object integrity check failed: " + e.getMessage()))
                            .onErrorResume(S3EncryptionException.class,
                                e -> S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR,
                                    "InvalidObjectState",
                                    "Encrypted object authentication failed"))
                            .onErrorResume(Throwable.class,
                                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
                    }));
            });
    }

    private record RestoreCheckOutcome(boolean blocked, String restoreHeader) {}

    private Mono<RestoreCheckOutcome> checkRestoreState(ObjectKey objectKey, String storageClass) {
        return objectService.getObjectRestore(objectKey.bucket(), objectKey)
            .map(restore -> {
                boolean active = restore.expirationAt() != null && restore.expirationAt().isAfter(Instant.now());
                if (active) {
                    return new RestoreCheckOutcome(false, S3WebSupport.formatRestoreHeader(restore));
                }
                return new RestoreCheckOutcome(
                    S3WebSupport.isArchivalStorageClassRequiringRestore(storageClass), null);
            })
            .defaultIfEmpty(new RestoreCheckOutcome(
                S3WebSupport.isArchivalStorageClassRequiringRestore(storageClass), null));
    }

    private static void DataBufferUtilsRelease(Flux<DataBuffer> content) {
        if (content != null) {
            content.subscribe(org.springframework.core.io.buffer.DataBufferUtils::release, ignored -> {});
        }
    }

    private static void cancelUnusedDeferredStream(Flux<DataBuffer> content) {
        if (content != null) {
            content.take(0).subscribe(
                org.springframework.core.io.buffer.DataBufferUtils::release,
                ignored -> {});
        }
    }

    private record ParsedByteRange(long start, long effectiveEnd, boolean validFormat, boolean satisfiable) {}

    private static ParsedByteRange parseHttpByteRange(long total, String rangeHeader) {
        if (rangeHeader == null || !rangeHeader.startsWith("bytes=")) {
            return new ParsedByteRange(0, -1, false, false);
        }
        String spec = rangeHeader.substring("bytes=".length()).trim();
        int dash = spec.indexOf('-');
        if (dash < 0 || spec.indexOf(',', 0) >= 0) {
            return new ParsedByteRange(0, -1, false, false);
        }
        String left = spec.substring(0, dash).trim();
        String right = spec.substring(dash + 1).trim();
        try {
            if (left.isEmpty()) {
                // Suffix range: bytes=-N (last N bytes, frequently used by Parquet/Iceberg readers)
                if (right.isEmpty()) {
                    return new ParsedByteRange(0, -1, false, false);
                }
                long suffixLen = Long.parseLong(right);
                if (suffixLen <= 0 || total <= 0) {
                    return new ParsedByteRange(0, -1, true, false);
                }
                long start = Math.max(0L, total - suffixLen);
                return new ParsedByteRange(start, total - 1L, true, true);
            }
            long start = Long.parseLong(left);
            long end = right.isEmpty() ? (total - 1L) : Long.parseLong(right);
            if (start < 0 || (!right.isEmpty() && start > end) || start >= total || total <= 0) {
                return new ParsedByteRange(0, -1, true, false);
            }
            return new ParsedByteRange(start, Math.min(end, total - 1L), true, true);
        } catch (NumberFormatException ex) {
            return new ParsedByteRange(0, -1, false, false);
        }
    }

    private Mono<ServerResponse> serveRange(S3Object obj,
            Flux<DataBuffer> content, String rangeHeader, String versionId) {
        Map<String, String> meta = obj.userMetadata() != null ? obj.userMetadata() : Map.of();
        boolean httpFilterEncrypted = "1".equals(meta.get(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY))
            || "1".equals(meta.get(S3CustomerEncryptionSupport.INTERNAL_SSEC_METADATA_KEY));
        if (httpFilterEncrypted) {
            return serveRangeBytes(obj.size(), content, rangeHeader, versionId, meta);
        }
        ParsedByteRange parsed = parseHttpByteRange(obj.size(), rangeHeader);
        if (!parsed.validFormat()) {
            cancelUnusedDeferredStream(content);
            return S3WebSupport.xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                "InvalidRange", "Invalid range format");
        }
        if (!parsed.satisfiable()) {
            cancelUnusedDeferredStream(content);
            return S3WebSupport.xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                "InvalidRange", "Range not satisfiable");
        }
        long start = parsed.start();
        long effectiveEnd = parsed.effectiveEnd();
        long rangeLength = effectiveEnd - start + 1L;
        return objectService.prepareIntegrityVerifiedRangeContent(obj.key(), start, effectiveEnd)
            .flatMap(rangeResult -> {
                if (rangeResult.preSliced()) {
                    cancelUnusedDeferredStream(content);
                    var builder = ServerResponse.status(HttpStatus.PARTIAL_CONTENT)
                        .header("Content-Range", "bytes " + start + "-" + effectiveEnd + "/" + obj.size())
                        .header("Content-Length", String.valueOf(rangeLength));
                    S3ResponseBuilder.applyCustomerEncryptionHeadersIfPresent(builder, meta);
                    if (versionId != null && !versionId.isBlank()) {
                        builder.header("x-amz-version-id", versionId);
                    }
                    return builder.body(BodyInserters.fromDataBuffers(
                        S3StreamingBody.bounded(rangeResult.stream())));
                }
                return serveRangeBytes(obj.size(), content, rangeHeader, versionId, meta);
            });
    }

    private Mono<ServerResponse> serveVersionRange(ObjectVersionEntry entry,
            Flux<DataBuffer> content, String rangeHeader) {
        return serveRangeBytes(entry.size(), content, rangeHeader, entry.versionId(), entry.userMetadata());
    }

    private Mono<ServerResponse> serveRangeBytes(long total,
            Flux<DataBuffer> content, String rangeHeader, String versionId, Map<String, String> userMetadata) {
        ParsedByteRange parsed = parseHttpByteRange(total, rangeHeader);
        if (!parsed.validFormat()) {
            cancelUnusedDeferredStream(content);
            return S3WebSupport.xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                "InvalidRange", "Invalid range format");
        }
        if (!parsed.satisfiable()) {
            cancelUnusedDeferredStream(content);
            return S3WebSupport.xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                "InvalidRange", "Range not satisfiable");
        }
        long start = parsed.start();
        long effectiveEnd = parsed.effectiveEnd();
        long rangeLength = effectiveEnd - start + 1;

        var builder = ServerResponse.status(HttpStatus.PARTIAL_CONTENT)
            .header("Content-Range", "bytes " + start + "-" + effectiveEnd + "/" + total)
            .header("Content-Length", String.valueOf(rangeLength));
        S3ResponseBuilder.applyCustomerEncryptionHeadersIfPresent(builder, userMetadata);
        if (userMetadata != null
                && "1".equals(userMetadata.get(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY))) {
            String sseAlgo = userMetadata.get("x-magrathea-internal-sse-algo");
            builder.header("x-amz-server-side-encryption",
                (sseAlgo != null && !sseAlgo.isBlank()) ? sseAlgo : "AES256");
            String kmsKeyId = userMetadata.get("x-magrathea-internal-sse-kms-key-id");
            if (kmsKeyId != null && !kmsKeyId.isBlank()) {
                builder.header("x-amz-server-side-encryption-aws-kms-key-id", kmsKeyId);
            }
        }
        if (versionId != null && !versionId.isBlank()) {
            builder.header("x-amz-version-id", versionId);
        }
        return builder.body(BodyInserters.fromDataBuffers(
            S3StreamingBody.sliceRange(content, start, effectiveEnd)));
    }

    private static Flux<DataBuffer> decryptServerSideStreamIfNeeded(
            ServerRequest request, ObjectKey objectKey, Map<String, String> userMetadata, Flux<DataBuffer> rawStream) {
        if (userMetadata == null
                || !"1".equals(userMetadata.get(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY))) {
            return rawStream;
        }
        var kms = request.attribute(S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE)
            .filter(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::isInstance)
            .map(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::cast)
            .orElse(null);
        if (kms == null) {
            return rawStream;
        }
        request.exchange().getAttributes().put(
            S3ServerSideEncryptionWebFilter.ALREADY_DECRYPTED_ATTRIBUTE, Boolean.TRUE);
        return kms.decryptObjectStream(
            objectKey.bucket(), objectKey.key(), rawStream, request.exchange().getResponse().bufferFactory());
    }

    // ─────────────────────────────────────────────────────
    //  HeadObject
    // ─────────────────────────────────────────────────────

    /** HEAD /{bucket}/{key} -- HeadObject (supports ?versionId=..., Requester Pays, Glacier x-amz-restore) */
    public Mono<ServerResponse> headObject(ServerRequest request) {
        var readSseErr = S3WebSupport.validateReadSseHeaders(request, true);
        if (readSseErr.isPresent()) {
            return readSseErr.get();
        }
        final ObjectKey objectKey;
        try {
            objectKey = S3RequestExtractor.extractObjectKey(request);
        } catch (S3RequestExtractor.InvalidS3UriException ex) {
            return ServerResponse.status(HttpStatus.BAD_REQUEST).build();
        }
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        return resolveBucketOptional(request, objectKey.bucket())
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .map(ignored -> ServerResponse.status(HttpStatus.FORBIDDEN).build())
                    .flatMap(Mono::from)
                    .switchIfEmpty(Mono.defer(() -> {
                        if (versionIdOpt.isPresent()) {
                            String versionId = versionIdOpt.get();
                            return objectService.getObjectVersion(objectKey, versionId)
                                .flatMap(entry -> {
                                    if (entry.deleteMarker()) {
                                        return ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
                                            .header("x-amz-delete-marker", "true")
                                            .header("x-amz-version-id", entry.versionId())
                                            .build();
                                    }
                                    var ssecAccess = S3CustomerEncryptionSupport.checkReadAccess(
                                        request, entry.userMetadata());
                                    if (!ssecAccess.allowed()) {
                                        return ServerResponse.status(ssecAccess.status()).build();
                                    }
                                    return checkRestoreState(objectKey, entry.storageClass())
                                        .flatMap(restoreOutcome -> evaluateVersionConditionals(entry, request, true, () -> {},
                                            () -> S3WebSupport.loadObjectLockResponseHeaders(
                                                    bucket, objectKey, entry.versionId(), objectService)
                                                .flatMap(lockHeaders -> S3WebSupport.recordServerAccessLog(
                                                        bucket, "REST.HEAD.OBJECT", request, objectKey.key(),
                                                        200, 0L, bucketService, objectService)
                                                    .then(S3ResponseBuilder.headObjectVersion(
                                                        entry,
                                                        buildExtraHeaders(request, bucket,
                                                            restoreOutcome.restoreHeader(), null, lockHeaders))))));
                                })
                                .switchIfEmpty(Mono.defer(() -> ServerResponse.notFound().build()))
                                .onErrorResume(Throwable.class, e -> ServerResponse.notFound().build());
                        }
                        return objectService.getObject(bucket, objectKey)
                            .flatMap(obj -> {
                                var ssecAccess = S3CustomerEncryptionSupport.checkReadAccess(
                                    request, obj.userMetadata());
                                if (!ssecAccess.allowed()) {
                                    return ServerResponse.status(ssecAccess.status()).build();
                                }
                                return checkRestoreState(objectKey, obj.storageClass())
                                    .flatMap(restoreOutcome -> objectService.findLatestVersionEntry(objectKey)
                                        .map(ObjectVersionEntry::versionId)
                                        .defaultIfEmpty("")
                                        .flatMap(latestVersionId -> {
                                            String effectiveVersionId = latestVersionId.isEmpty() ? null : latestVersionId;
                                            boolean includeChecksums = shouldIncludeChecksumsOnRead(request);
                                            var partNumberOpt = request.queryParam("partNumber").filter(v -> !v.isBlank());
                                            return evaluateConditionals(obj, request, true, () -> {},
                                                () -> S3WebSupport.loadObjectLockResponseHeaders(
                                                        bucket, objectKey, effectiveVersionId, objectService)
                                                    .flatMap(lockHeaders -> S3WebSupport.recordServerAccessLog(
                                                            bucket, "REST.HEAD.OBJECT", request, objectKey.key(),
                                                            200, 0L, bucketService, objectService)
                                                        .then(Mono.defer(() -> {
                                                            if (partNumberOpt.isPresent()) {
                                                                return servePartNumber(
                                                                    obj, null, partNumberOpt.get(),
                                                                    effectiveVersionId, true);
                                                            }
                                                            return S3ResponseBuilder.headObject(
                                                                obj,
                                                                effectiveVersionId,
                                                                withOptionalXxHashHeader(
                                                                    withLifecycleExpiration(
                                                                        buildExtraHeaders(request, bucket,
                                                                            restoreOutcome.restoreHeader(), null, lockHeaders),
                                                                        bucket, obj, obj.objectTags()),
                                                                    obj, includeChecksums),
                                                                includeChecksums);
                                                        }))));
                                        }));
                            })
                            .switchIfEmpty(Mono.defer(() -> objectService.findLatestVersionEntry(objectKey)
                                .filter(ObjectVersionEntry::deleteMarker)
                                .flatMap(dm -> ServerResponse.notFound()
                                    .header("x-amz-delete-marker", "true")
                                    .header("x-amz-version-id", dm.versionId())
                                    .build())
                                .switchIfEmpty(Mono.defer(() -> {
                                    if (aclStore != null && aclStore.hasNullDeleteMarker(objectKey.bucket(), objectKey.key())) {
                                        return ServerResponse.notFound()
                                            .header("x-amz-delete-marker", "true")
                                            .header("x-amz-version-id", "null")
                                            .build();
                                    }
                                    if (isAuthenticatedRequest(request)) {
                                        return ServerResponse.notFound()
                                            .header("x-amz-delete-marker", "false")
                                            .build();
                                    }
                                    return ServerResponse.notFound().build();
                                }))))
                            .onErrorResume(Throwable.class, e -> ServerResponse.notFound().build());
                    }));
            });
    }

    private static Mono<ServerResponse> validatePartNumberBounds(
            S3Object obj, String rawPartNumber, boolean isHead) {
        int partNumber;
        try {
            partNumber = Integer.parseInt(rawPartNumber.trim());
        } catch (NumberFormatException ex) {
            return isHead
                ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid partNumber");
        }
        if (partNumber < 1 || partNumber > 10_000) {
            return isHead
                ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid partNumber");
        }
        Map<String, String> meta = obj.userMetadata() != null ? obj.userMetadata() : Map.of();
        String rawParts = meta.get("x-magrathea-internal-mp-parts");
        if (rawParts != null && !rawParts.isBlank()) {
            String[] tokens = rawParts.split(",");
            if (partNumber > tokens.length) {
                return isHead
                    ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                    : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidPart", "The requested partNumber is invalid");
            }
        } else if (partNumber > 1) {
            return isHead
                ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidPart", "The requested partNumber is invalid");
        }
        return null;
    }

    private Mono<ServerResponse> servePartNumber(
            S3Object obj, Flux<DataBuffer> content, String rawPartNumber,
            String versionId, boolean isHead) {
        int partNumber;
        try {
            partNumber = Integer.parseInt(rawPartNumber.trim());
        } catch (NumberFormatException ex) {
            cancelUnusedDeferredStream(content);
            return isHead
                ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid partNumber");
        }
        if (partNumber < 1 || partNumber > 10_000) {
            cancelUnusedDeferredStream(content);
            return isHead
                ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid partNumber");
        }
        Map<String, String> meta = obj.userMetadata() != null ? obj.userMetadata() : Map.of();
        String rawParts = meta.get("x-magrathea-internal-mp-parts");
        long total = obj.size();
        long start;
        long partSize;
        Integer partsCount = null;
        if (rawParts != null && !rawParts.isBlank()) {
            String[] tokens = rawParts.split(",");
            partsCount = tokens.length;
            if (partNumber > tokens.length) {
                cancelUnusedDeferredStream(content);
                return isHead
                    ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                    : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidPart", "The requested partNumber is invalid");
            }
            long offset = 0L;
            for (int i = 0; i < partNumber - 1; i++) {
                offset += Long.parseLong(tokens[i].trim());
            }
            start = offset;
            partSize = Long.parseLong(tokens[partNumber - 1].trim());
        } else {
            if (partNumber > 1) {
                cancelUnusedDeferredStream(content);
                return isHead
                    ? ServerResponse.status(HttpStatus.BAD_REQUEST).build()
                    : S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidPart", "The requested partNumber is invalid");
            }
            start = 0L;
            partSize = total;
        }
        long end = partSize > 0 ? (start + partSize - 1L) : start;
        var builder = ServerResponse.status(total > 0 ? HttpStatus.PARTIAL_CONTENT : HttpStatus.OK)
            .header("ETag", obj.etag() != null ? obj.etag() : "\"\"")
            .header("Content-Length", String.valueOf(partSize))
            .header("Content-Type", meta.getOrDefault("x-magrathea-internal-content-type", "application/octet-stream"));
        S3ResponseBuilder.applyCustomerEncryptionHeadersIfPresent(builder, meta);
        String sseAlgo = meta.get("x-magrathea-internal-sse-algo");
        if (sseAlgo != null && !sseAlgo.isBlank()) {
            builder.header("x-amz-server-side-encryption", sseAlgo);
            String kmsKey = meta.get("x-magrathea-internal-sse-kms-key-id");
            if (kmsKey != null && !kmsKey.isBlank()) {
                builder.header("x-amz-server-side-encryption-aws-kms-key-id", kmsKey);
            }
            if (!isHead && "1".equals(meta.get(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY))) {
                builder.header(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY, "1");
            }
        }
        if (total > 0 && partSize > 0) {
            builder.header("Content-Range", "bytes " + start + "-" + end + "/" + total);
        }
        String csType = meta.get("x-magrathea-internal-checksum-type");
        if (csType != null && !csType.isBlank()) {
            builder.header("x-amz-checksum-type", csType);
        }
        String rawPartCksums = meta.get("x-magrathea-internal-mp-part-cksums");
        if (rawPartCksums != null && rawPartCksums.contains(":")) {
            int colon = rawPartCksums.indexOf(':');
            String algoName = rawPartCksums.substring(0, colon).trim().toLowerCase(java.util.Locale.ROOT);
            String[] vals = rawPartCksums.substring(colon + 1).split(",", -1);
            if (partNumber >= 1 && partNumber <= vals.length && !vals[partNumber - 1].isBlank()) {
                builder.header("x-amz-checksum-" + algoName, vals[partNumber - 1].trim());
            }
        }
        if (partsCount != null) {
            builder.header("x-amz-mp-parts-count", String.valueOf(partsCount));
        }
        if (versionId != null && !versionId.isBlank()) {
            builder.header("x-amz-version-id", versionId);
        }
        if (isHead) {
            return builder.build();
        }
        if (partSize <= 0) {
            cancelUnusedDeferredStream(content);
            return builder.build();
        }
        return builder.body(BodyInserters.fromDataBuffers(S3StreamingBody.sliceRange(content, start, end)));
    }

    private Mono<ServerResponse> evaluateVersionConditionals(
            ObjectVersionEntry entry, ServerRequest request, boolean isHead,
            Runnable onShortCircuit, Supplier<Mono<ServerResponse>> normalResponse) {
        return evaluateConditionalHeaders(
            entry.etag(), entry.lastModified(), request, isHead, onShortCircuit, normalResponse);
    }

    private static Mono<ServerResponse> deleteMarkerMethodNotAllowed(String versionId) {
        var builder = ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
            .header("x-amz-delete-marker", "true")
            .contentType(MediaType.APPLICATION_XML);
        if (versionId != null && !versionId.isBlank()) {
            builder.header("x-amz-version-id", versionId);
        }
        return builder.bodyValue(com.example.magrathea.s3api.dto.query.ErrorQuery.from(
            "MethodNotAllowed", "The specified method is not allowed against this resource."));
    }

    // ─────────────────────────────────────────────────────
    //  Conditional Request Evaluation (REQ-S3-004)
    // ─────────────────────────────────────────────────────

    private Mono<ServerResponse> evaluateConditionals(
            S3Object obj, ServerRequest request, boolean isHead,
            Runnable onShortCircuit, Supplier<Mono<ServerResponse>> normalResponse) {
        return evaluateConditionalHeaders(
            obj.etag(), obj.createdAt(), request, isHead, onShortCircuit, normalResponse);
    }

    private Mono<ServerResponse> evaluateConditionalHeaders(
            String etag, ZonedDateTime lastModified, ServerRequest request, boolean isHead,
            Runnable onShortCircuit, Supplier<Mono<ServerResponse>> normalResponse) {
        var ifMatch = request.headers().firstHeader("If-Match");
        var ifNoneMatch = request.headers().firstHeader("If-None-Match");
        var ifModifiedSince = request.headers().firstHeader("If-Modified-Since");
        var ifUnmodifiedSince = request.headers().firstHeader("If-Unmodified-Since");

        if (ifMatch != null && etag != null && !etagMatches(etag, ifMatch)) {
            onShortCircuit.run();
            return isHead
                ? ServerResponse.status(HttpStatus.PRECONDITION_FAILED).build()
                : S3WebSupport.xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold");
        }
        if (ifNoneMatch != null && etag != null && etagMatches(etag, ifNoneMatch)) {
            onShortCircuit.run();
            var builder = ServerResponse.status(HttpStatus.NOT_MODIFIED).header("ETag", etag);
            if (lastModified != null) {
                builder.headers(h -> h.setLastModified(lastModified.toInstant()));
            }
            return builder.build();
        }
        if (ifModifiedSince != null && lastModified != null) {
            var since = parseHttpDate(ifModifiedSince);
            if (since != null && !lastModified.isAfter(since)) {
                onShortCircuit.run();
                var builder = ServerResponse.status(HttpStatus.NOT_MODIFIED);
                if (etag != null) {
                    builder.header("ETag", etag);
                }
                builder.headers(h -> h.setLastModified(lastModified.toInstant()));
                return builder.build();
            }
        }
        if (ifUnmodifiedSince != null && lastModified != null) {
            var since = parseHttpDate(ifUnmodifiedSince);
            if (since != null && lastModified.isAfter(since)) {
                onShortCircuit.run();
                return isHead
                    ? ServerResponse.status(HttpStatus.PRECONDITION_FAILED).build()
                    : S3WebSupport.xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                        "At least one of the pre-conditions you specified did not hold");
            }
        }
        return normalResponse.get();
    }

    private boolean etagMatches(String etag, String headerValue) {
        if ("*".equals(headerValue)) {
            return true;
        }
        var clean1 = etag.replace("\"", "");
        var clean2 = headerValue.replace("\"", "");
        return clean1.equals(clean2);
    }

    private ZonedDateTime parseHttpDate(String headerValue) {
        try {
            return ZonedDateTime.parse(headerValue, DateTimeFormatter.RFC_1123_DATE_TIME);
        } catch (Exception e) {
            return null;
        }
    }

    // ─────────────────────────────────────────────────────
    //  RenameObject
    // ─────────────────────────────────────────────────────

    /** PUT /{bucket}/{key}?rename -- RenameObject */
    public Mono<ServerResponse> renameObject(ServerRequest request) {
        var sourceKey = S3RequestExtractor.extractObjectKey(request);
        var destinationKey = request.headers().firstHeader(
            S3Header.X_AMZ_RENAME_DESTINATION.headerName());
        if (destinationKey == null || destinationKey.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                S3Header.X_AMZ_RENAME_DESTINATION.headerName() + " header is required");
        }

        return objectService.getObject(sourceKey)
            .flatMap(sourceObject -> {
                var targetObjectKey = ObjectKey.of(sourceKey.bucket(), destinationKey);
                var size = sourceObject.size();
                var metadata = sourceObject.userMetadata();
                var checksum = sourceObject.checksum();
                var encryption = sourceObject.encryption();
                var storageClass = sourceObject.storageClass();

                return objectService.saveObjectWithContent(
                        targetObjectKey,
                        storageClass,
                        checksum != null ? checksum : ObjectChecksum.of(java.util.Set.of()),
                        encryption,
                        null,
                        size,
                        metadata != null ? metadata : Map.of(),
                        objectService.getContent(sourceObject.key()))
                    .flatMap(saved -> objectService.deleteObject(sourceKey)
                        .then(resolveBucketOptional(sourceKey.bucket())
                            .flatMap(bOpt -> bOpt.map(b ->
                                S3LocalRuntimeSideEffects.recordObjectMutation(
                                    b, "s3:ObjectRemoved:Delete", "DELETE", sourceKey.key(),
                                    null, 0L, null, null, bucketService, objectService)
                                .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                                    b, "s3:ObjectCreated:Put", "RENAME", targetObjectKey.key(),
                                    null, size, saved.aggregate() != null ? saved.aggregate().etag() : null,
                                    storageClass, bucketService, objectService)))
                                .orElse(Mono.empty())))
                        .then(S3ResponseBuilder.okWithEtag(
                            saved.aggregate() != null && saved.aggregate().etag() != null
                                ? "\"" + saved.aggregate().etag().replace("\"", "") + "\""
                                : "\"\"")));
            })
            .switchIfEmpty(S3WebSupport.xmlError(
                HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
            .onErrorResume(Throwable.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    // ─────────────────────────────────────────────────────
    //  GetObjectTorrent
    // ─────────────────────────────────────────────────────

    /** GET /{bucket}/{key}?torrent -- GetObjectTorrent */
    public Mono<ServerResponse> getObjectTorrent(ServerRequest request) {
        if (isAuthenticatedRequest(request)) {
            return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "The specified key does not exist.");
        }
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        return resolveBucketOptional(request, objectKey.bucket())
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .switchIfEmpty(Mono.defer(() -> objectService.getObjectTorrent(objectKey)
                        .flatMap(torrentData -> S3WebSupport.recordServerAccessLog(
                                bucket, "REST.GET.TORRENT", request, objectKey.key(),
                                200, 0L, bucketService, objectService)
                            .then(Mono.defer(() -> {
                                var builder = ServerResponse.ok()
                                    .contentType(MediaType.APPLICATION_OCTET_STREAM);
                                if (S3WebSupport.isRequesterCharged(request, bucket)) {
                                    builder.header("x-amz-request-charged", "requester");
                                }
                                return builder.body(BodyInserters.fromDataBuffers(torrentData));
                            })))
                        .switchIfEmpty(S3WebSupport.xmlError(
                            HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
                        .onErrorResume(Throwable.class,
                            e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))));
            });
    }

    // ─────────────────────────────────────────────────────
    //  RestoreObject
    // ─────────────────────────────────────────────────────

    /** POST /{bucket}/{key}?restore -- RestoreObject */
    public Mono<ServerResponse> restoreObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        return resolveBucketOptional(request, objectKey.bucket())
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .switchIfEmpty(Mono.defer(() -> objectService.getObject(objectKey)
                        .flatMap(obj -> xmlRequest.bodyToMono(RestoreObjectCommand.class)
                            .defaultIfEmpty(new RestoreObjectCommand(
                                new RestoreObjectCommand.RestoreRequest(null, "STANDARD", 7, null, null)))
                            .flatMap(cmd -> {
                                var restoreRequest = cmd.restoreRequest();
                                var now = java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
                                var requestedAt = restoreRequest != null && restoreRequest.requestedAt() != null
                                    ? java.time.Instant.parse(restoreRequest.requestedAt())
                                    : now;
                                var expirationAt = restoreRequest != null && restoreRequest.expirationAt() != null
                                    ? java.time.Instant.parse(restoreRequest.expirationAt())
                                    : requestedAt.plus(java.time.Duration.ofDays(
                                        restoreRequest != null && restoreRequest.days() > 0 ? restoreRequest.days() : 7));
                                var tierName = restoreRequest != null && restoreRequest.tier() != null
                                    ? restoreRequest.tier()
                                    : (restoreRequest != null && restoreRequest.glacierJobParameters() != null
                                        ? restoreRequest.glacierJobParameters().tier()
                                        : "STANDARD");
                                var tier = com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration.RestoreTier.valueOf(
                                    tierName.toUpperCase(java.util.Locale.ROOT));
                                var restore = com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration.of(
                                    requestedAt, expirationAt, tier);
                                return S3LocalRuntimeSideEffects.rehydrateColdStubIfPresent(objectService, bucket, obj)
                                    .then(objectService.restoreObject(objectKey.bucket(), objectKey, restore))
                                    .then(S3WebSupport.recordServerAccessLog(
                                        bucket, "REST.POST.RESTORE", request, objectKey.key(),
                                        200, 0L, bucketService, objectService))
                                    .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                                        bucket, "s3:ObjectRestore:Completed", "RESTORE", objectKey.key(),
                                        null, obj.size(), obj.etag(), obj.storageClass(),
                                        bucketService, objectService))
                                    .then(Mono.defer(() -> {
                                        var builder = ServerResponse.ok();
                                        if (S3WebSupport.isRequesterCharged(request, bucket)) {
                                            builder.header("x-amz-request-charged", "requester");
                                        }
                                        return builder.build();
                                    }));
                            }))
                        .switchIfEmpty(S3WebSupport.xmlError(
                            HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
                        .onErrorResume(Throwable.class,
                            e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))));
            });
    }

    // ─────────────────────────────────────────────────────
    //  DeleteObject
    // ─────────────────────────────────────────────────────

    /** DELETE /{bucket}/{key} -- DeleteObject (supports ?versionId=...) */
    public Mono<ServerResponse> deleteObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        var versionId = request.queryParam("versionId").filter(v -> !v.isBlank()).orElse(null);
        boolean bypassGovernance = "true".equalsIgnoreCase(
            request.headers().firstHeader("x-amz-bypass-governance-retention"));
        String ifMatch = request.headers().firstHeader("If-Match");
        String ifMatchLastModifiedRaw = request.headers().firstHeader("x-amz-if-match-last-modified-time");
        String ifMatchSizeRaw = request.headers().firstHeader("x-amz-if-match-size");
        Instant ifMatchLastModified = null;
        if (ifMatchLastModifiedRaw != null && !ifMatchLastModifiedRaw.isBlank()) {
            ifMatchLastModified = parseConditionalTimestamp(ifMatchLastModifiedRaw);
            if (ifMatchLastModified == null) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-if-match-last-modified-time header");
            }
        }
        Long ifMatchSize = null;
        if (ifMatchSizeRaw != null && !ifMatchSizeRaw.isBlank()) {
            try {
                ifMatchSize = Long.parseLong(ifMatchSizeRaw.trim());
                if (ifMatchSize < 0) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                        "Invalid x-amz-if-match-size header");
                }
            } catch (NumberFormatException ex) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-if-match-size header");
            }
        }
        final Instant condLastModified = ifMatchLastModified;
        final Long condSize = ifMatchSize;
        return objectService.verifyBucketExists(objectKey.bucket())
            .flatMap(bucket -> S3WebSupport.validateDataPlaneAccess(request, bucket)
                .switchIfEmpty(Mono.defer(() -> evaluateDeletePreconditions(
                        bucket, objectKey, versionId, ifMatch, condLastModified, condSize)
                    .flatMap(preconditionOk -> {
                        if (!preconditionOk) {
                            return S3WebSupport.xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                                "At least one of the pre-conditions you specified did not hold");
                        }
                        boolean enforceLock = versionId != null || !bucket.versioningEnabled();
                        Mono<String> lockCheck = enforceLock
                            ? objectLockDenialReason(bucket, objectKey, versionId, bypassGovernance)
                            : Mono.empty();
                        return lockCheck
                            .flatMap(reason -> S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied", reason))
                            .switchIfEmpty(Mono.defer(() -> objectService.deleteObjectVersioned(objectKey, versionId)
                                .flatMap(outcome -> S3WebSupport.recordServerAccessLog(
                                        bucket, "REST.DELETE.OBJECT", request, objectKey.key(),
                                        204, 0L, bucketService, objectService)
                                    .then(S3LocalRuntimeSideEffects.recordObjectMutation(
                                        bucket,
                                        outcome.deleteMarker()
                                            ? "s3:ObjectRemoved:DeleteMarkerCreated"
                                            : "s3:ObjectRemoved:Delete",
                                        "DELETE",
                                        objectKey.key(),
                                        outcome.deleteMarker() ? outcome.deleteMarkerVersionId() : outcome.versionId(),
                                        0L,
                                        null,
                                        null,
                                        bucketService,
                                        objectService))
                                    .then(S3LocalRuntimeSideEffects.enqueueWanDeleteIfConfigured(
                                        objectService,
                                        bucket,
                                        objectKey.key(),
                                        "true".equalsIgnoreCase(request.headers().firstHeader("X-Magrathea-Wan-Replica"))))
                                    .then(Mono.defer(() -> {
                                        if (versionId != null) {
                                            recordDeletedVersion(bucket.name(), objectKey.key(), versionId);
                                        }
                                        var builder = ServerResponse.noContent();
                                        boolean isSuspendedBucket = !bucket.versioningEnabled()
                                            && aclStore != null && aclStore.isVersioningConfigured(bucket.name());
                                        if (outcome.deleteMarker()) {
                                            builder.header("x-amz-delete-marker", "true");
                                            if (outcome.deleteMarkerVersionId() != null) {
                                                builder.header("x-amz-version-id", outcome.deleteMarkerVersionId());
                                            }
                                        } else if (versionId == null && isSuspendedBucket) {
                                            aclStore.markNullDeleteMarker(bucket.name(), objectKey.key());
                                            builder.header("x-amz-delete-marker", "true");
                                            builder.header("x-amz-version-id", "null");
                                        } else if (outcome.versionId() != null) {
                                            builder.header("x-amz-version-id", outcome.versionId());
                                        }
                                        if (S3WebSupport.isRequesterCharged(request, bucket)) {
                                            builder.header("x-amz-request-charged", "requester");
                                        }
                                        return builder.build();
                                    })))
                                .onErrorResume(NoSuchVersionException.class, e -> {
                                    if ("null".equals(versionId)) {
                                        if (aclStore != null && aclStore.clearNullDeleteMarker(bucket.name(), objectKey.key())) {
                                            return ServerResponse.noContent()
                                                .header("x-amz-delete-marker", "true")
                                                .header("x-amz-version-id", "null")
                                                .build();
                                        }
                                        return objectService.findByBucketAndKey(objectKey)
                                            .flatMap(existing -> objectService.deleteObject(objectKey)
                                                .then(ServerResponse.noContent()
                                                    .header("x-amz-version-id", "null")
                                                    .build()))
                                            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                                "The specified version does not exist."));
                                    }
                                    if (wasRecentlyDeletedVersion(bucket.name(), objectKey.key(), versionId)) {
                                        return ServerResponse.noContent()
                                            .header("x-amz-version-id", versionId)
                                            .build();
                                    }
                                    return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                        "The specified version does not exist.");
                                })));
                    }))))
            .onErrorResume(BucketNotFoundException.class, e ->
                request.headers().firstHeader("User-Agent") != null
                    ? S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "The specified bucket does not exist")
                    : ServerResponse.noContent().build());
    }

    private Mono<Boolean> evaluateDeletePreconditions(
            Bucket bucket,
            ObjectKey objectKey,
            String requestedVersionId,
            String ifMatch,
            Instant ifMatchLastModified,
            Long ifMatchSize) {
        boolean hasIfMatch = ifMatch != null && !ifMatch.isBlank();
        if (!hasIfMatch && ifMatchLastModified == null && ifMatchSize == null) {
            return Mono.just(true);
        }
        if (requestedVersionId != null && !requestedVersionId.isBlank()) {
            return objectService.getObjectVersion(objectKey, requestedVersionId)
                .map(entry -> matchesDeletePreconditions(
                    entry.deleteMarker(),
                    entry.etag(),
                    entry.lastModified() != null ? entry.lastModified().toInstant() : null,
                    entry.size(),
                    ifMatch,
                    ifMatchLastModified,
                    ifMatchSize))
                .defaultIfEmpty(true)
                .onErrorReturn(NoSuchVersionException.class, true);
        }
        boolean versioned = bucket.versioningEnabled()
            || (aclStore != null && aclStore.isVersioningConfigured(bucket.name()));
        if (versioned) {
            return objectService.listObjectVersionsPage(
                    new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery(
                        bucket.name(), objectKey.key(), "", "", 50, List.of()))
                .map(page -> {
                    com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry target = null;
                    boolean hasRealObjectVersion = false;
                    for (var entry : page.entries()) {
                        if (!objectKey.key().equals(entry.key().key())) {
                            continue;
                        }
                        if (!entry.deleteMarker()) {
                            hasRealObjectVersion = true;
                        }
                        if (entry.latest()) {
                            target = entry;
                        } else if (target == null) {
                            target = entry;
                        }
                    }
                    if (target == null || (target.deleteMarker() && !hasRealObjectVersion)) {
                        return true;
                    }
                    return matchesDeletePreconditions(
                        target.deleteMarker(),
                        target.etag(),
                        target.lastModified() != null ? target.lastModified().toInstant() : null,
                        target.size(),
                        ifMatch,
                        ifMatchLastModified,
                        ifMatchSize);
                })
                .defaultIfEmpty(true);
        }
        return objectService.findByBucketAndKey(objectKey)
            .map(obj -> matchesDeletePreconditions(
                false,
                obj.etag(),
                obj.createdAt() != null ? obj.createdAt().toInstant() : null,
                obj.size(),
                ifMatch,
                ifMatchLastModified,
                ifMatchSize))
            .defaultIfEmpty(true);
    }

    private static boolean matchesDeletePreconditions(
            boolean isDeleteMarker,
            String actualEtag,
            Instant actualLastModified,
            long actualSize,
            String ifMatch,
            Instant ifMatchLastModified,
            Long ifMatchSize) {
        if (isDeleteMarker) {
            return ifMatch != null
                && "*".equals(ifMatch.trim())
                && ifMatchLastModified == null
                && ifMatchSize == null;
        }
        if (ifMatch != null && !ifMatch.isBlank()) {
            String trimmed = ifMatch.trim();
            if (!"*".equals(trimmed)) {
                String expected = stripQuotes(trimmed);
                String actual = stripQuotes(actualEtag == null ? "" : actualEtag.trim());
                if (!expected.equals(actual)) {
                    return false;
                }
            }
        }
        if (ifMatchLastModified != null) {
            if (actualLastModified == null) {
                return false;
            }
            if (!actualLastModified.truncatedTo(java.time.temporal.ChronoUnit.SECONDS)
                    .equals(ifMatchLastModified.truncatedTo(java.time.temporal.ChronoUnit.SECONDS))) {
                return false;
            }
        }
        if (ifMatchSize != null) {
            if (actualSize != ifMatchSize.longValue()) {
                return false;
            }
        }
        return true;
    }

    private static String stripQuotes(String value) {
        if (value == null) return "";
        String s = value.trim();
        if (s.length() >= 2 && s.startsWith("\"") && s.endsWith("\"")) {
            return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private static Instant parseConditionalTimestamp(String raw) {
        if (raw == null || raw.isBlank()) return null;
        String s = raw.trim();
        try {
            return java.time.ZonedDateTime.parse(s, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
        } catch (Exception ignored) {
        }
        try {
            return Instant.parse(s);
        } catch (Exception ignored) {
        }
        try {
            return java.time.OffsetDateTime.parse(s).toInstant();
        } catch (Exception ignored) {
        }
        try {
            return Instant.ofEpochSecond(Long.parseLong(s));
        } catch (Exception ignored) {
        }
        return null;
    }

    /**
     * Checks durable Object Lock protections (Legal Hold ON, active COMPLIANCE retention,
     * and active GOVERNANCE retention without bypass header) before deleting an object or version.
     * Delete Markers never carry Object Lock protections and are always deletable by versionId.
     */
    private Mono<String> objectLockDenialReason(
            Bucket bucket, ObjectKey objectKey, String requestedVersionId, boolean bypassGovernance) {
        if (requestedVersionId != null && !requestedVersionId.isBlank()) {
            return objectService.getObjectVersion(objectKey, requestedVersionId)
                .flatMap(entry -> {
                    if (entry.deleteMarker()) {
                        return Mono.empty();
                    }
                    ObjectKey storageKey = S3WebSupport.versionScopedObjectLockKey(objectKey, entry.versionId());
                    return checkObjectLockDenialOnStorageKey(storageKey, bypassGovernance);
                })
                .onErrorResume(Throwable.class, ignored -> Mono.empty());
        }
        return checkObjectLockDenialOnStorageKey(objectKey, bypassGovernance);
    }

    private Mono<String> checkObjectLockDenialOnStorageKey(ObjectKey storageKey, boolean bypassGovernance) {
        return objectService.getObjectLegalHold(storageKey.bucket(), storageKey)
            .filter(hold -> hold.status())
            .map(hold -> "Access Denied: Object is protected by an active Legal Hold")
            .switchIfEmpty(Mono.defer(() -> objectService.getObjectLockConfiguration(storageKey.bucket(), storageKey)
                .flatMap(lockConfig -> {
                    var retainUntil = lockConfig.retention().appliedAt().plus(lockConfig.retention().duration());
                    if (!retainUntil.isAfter(Instant.now())) {
                        return Mono.empty();
                    }
                    String formattedUntil = DateTimeFormatter.ISO_INSTANT.format(retainUntil);
                    if (lockConfig.mode() == com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.ObjectLockMode.COMPLIANCE) {
                        return Mono.just("Access Denied: Object is protected by COMPLIANCE retention until " + formattedUntil);
                    }
                    if (!bypassGovernance) {
                        return Mono.just("Access Denied: Object is protected by GOVERNANCE retention until " + formattedUntil);
                    }
                    return Mono.empty();
                })))
            .onErrorResume(Throwable.class, ignored -> Mono.empty());
    }

    // ─────────────────────────────────────────────────────
    //  SelectObjectContent
    // ─────────────────────────────────────────────────────

    /** POST /{bucket}/{key}?select -- SelectObjectContent (streaming canonical AWS EventStream binary framing) */
    public Mono<ServerResponse> selectObjectContent(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        return resolveBucketOptional(request, objectKey.bucket())
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .switchIfEmpty(Mono.defer(() -> objectService.getObject(objectKey)
                        .flatMap(obj -> xmlRequest.bodyToMono(SelectObjectContentCommand.class)
                            .defaultIfEmpty(new SelectObjectContentCommand(
                                "SELECT * FROM S3Object", "SQL", null, null, null))
                            .flatMap(cmd -> {
                                var compiledPlan = S3SelectStreamingEvaluator.compile(cmd);
                                var responseFactory = request.exchange().getResponse().bufferFactory();
                                Flux<DataBuffer> eventStream = S3SelectStreamingEvaluator.evaluateStream(
                                    objectService.getContent(obj.key()), compiledPlan, responseFactory);
                                return S3WebSupport.recordServerAccessLog(
                                        bucket, "REST.POST.SELECT", request, objectKey.key(),
                                        200, 0L, bucketService, objectService)
                                    .then(Mono.defer(() -> {
                                        var builder = ServerResponse.ok()
                                            .contentType(MediaType.APPLICATION_OCTET_STREAM);
                                        if (S3WebSupport.isRequesterCharged(request, bucket)) {
                                            builder.header("x-amz-request-charged", "requester");
                                        }
                                        return builder.body(eventStream, DataBuffer.class);
                                    }));
                            }))
                        .switchIfEmpty(S3WebSupport.xmlError(
                            HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
                        .onErrorResume(BucketNotFoundException.class,
                            e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
                        .onErrorResume(IllegalArgumentException.class, e -> {
                            String msg = e.getMessage() != null ? e.getMessage() : "Invalid S3 Select SQL expression";
                            String code = msg.startsWith("UnsupportedSyntax") ? "UnsupportedSyntax" : "InvalidExpression";
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, code, msg);
                        })));
            });
    }

    // ─────────────────────────────────────────────────────
    //  WriteGetObjectResponse
    // ─────────────────────────────────────────────────────

    /** POST /WriteGetObjectResponse (and legacy PUT ?x-id=WriteGetObjectResponse) -- WriteGetObjectResponse */
    public Mono<ServerResponse> writeGetObjectResponse(ServerRequest request) {
        var requestId = request.headers().firstHeader(
            S3Header.X_AMZ_REQUEST_ID.headerName());
        var requestRoute = request.headers().firstHeader("x-amz-request-route");
        var requestToken = request.headers().firstHeader("x-amz-request-token");

        return Mono.defer(() -> {
            final java.security.MessageDigest md5 = ETagComputer.newMd5Digest();
            long[] totalBytes = new long[]{0L};
            return request.bodyToFlux(DataBuffer.class)
                .doOnNext(buffer -> {
                    try {
                        byte[] chunk = new byte[buffer.readableByteCount()];
                        buffer.read(chunk);
                        md5.update(chunk);
                        totalBytes[0] += chunk.length;
                    } finally {
                        org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
                    }
                })
                .then(Mono.defer(() -> {
                    String etag = "\"" + java.util.HexFormat.of().formatHex(md5.digest()) + "\"";
                    var builder = ServerResponse.ok()
                        .header(S3Header.X_AMZ_REQUEST_ID.headerName(), requestId != null ? requestId : "")
                        .header("ETag", etag)
                        .header("x-amz-bytes-written", String.valueOf(totalBytes[0]));
                    if (requestRoute != null && !requestRoute.isBlank()) {
                        builder.header("x-amz-request-route", requestRoute);
                    }
                    if (requestToken != null && !requestToken.isBlank()) {
                        builder.header("x-amz-request-token", requestToken);
                    }
                    return builder.build();
                }));
        })
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }
}
