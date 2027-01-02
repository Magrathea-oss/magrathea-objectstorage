package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.objectstore.reactive.repository.application.InvalidObjectChecksumException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectChecksumMismatchException;
import com.example.magrathea.s3api.adapter.web.headers.S3DeclaredChecksumStreamValidator;
import com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.dto.query.ErrorQuery;
import com.example.magrathea.s3api.dto.query.InitiateMultipartUploadQuery;
import com.example.magrathea.s3api.dto.query.UploadPartResultQuery;
import com.example.magrathea.s3api.dto.query.UploadPartCopyResultQuery;
import com.example.magrathea.s3api.dto.query.CompleteMultipartUploadQuery;
import com.example.magrathea.s3api.dto.query.ListMultipartUploadsQuery;
import com.example.magrathea.s3api.dto.query.ListPartsQuery;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.xml.parsers.DocumentBuilderFactory;

/**
 * Multipart upload S3 operations handler.
 * Minimal handler — extracts HTTP headers, delegates to service, converts response.
 * No bucket check, no ETag computation.
 * POST /{bucket}/{key}?uploads — CreateMultipartUpload
 * PUT /{bucket}/{key}?uploadId=...&partNumber=... — UploadPart
 * PUT /{bucket}/{key}?uploadId=...&partNumber=...&x-amz-copy-source — UploadPartCopy
 * POST /{bucket}/{key}?uploadId=... — CompleteMultipartUpload
 * DELETE /{bucket}/{key}?uploadId=... — AbortMultipartUpload
 * GET /{bucket}?uploads — ListMultipartUploads
 * GET /{bucket}/{key}?uploadId=... — ListParts
 */
public class S3MultipartHandler {

    private static final java.util.regex.Pattern COPY_SOURCE_RANGE =
        java.util.regex.Pattern.compile("bytes=([0-9]+)-([0-9]+)");
    private static final long MIN_RANGED_COPY_SOURCE_BYTES = 5L * 1024 * 1024;

    private final ReactiveMultipartUploadService multipartUploadService;
    private final ReactiveObjectService objectService;
    private final S3MultipartPartStore partStore;
    private final S3CapacityProperties capacityProperties;
    private final MultipartUploadAccessFence accessFence;
    private final ReactiveBucketService bucketService;
    private final S3ObjectAclStore aclStore;

    public S3MultipartHandler(ReactiveMultipartUploadService multipartUploadService,
                              ReactiveObjectService objectService,
                              S3MultipartPartStore partStore) {
        this(multipartUploadService, objectService, partStore,
                new S3CapacityProperties(), new MultipartUploadAccessFence(), null, null);
    }

    public S3MultipartHandler(ReactiveMultipartUploadService multipartUploadService,
                              ReactiveObjectService objectService,
                              S3MultipartPartStore partStore,
                              S3CapacityProperties capacityProperties) {
        this(multipartUploadService, objectService, partStore,
                capacityProperties, new MultipartUploadAccessFence(), null, null);
    }

    public S3MultipartHandler(ReactiveMultipartUploadService multipartUploadService,
                              ReactiveObjectService objectService,
                              S3MultipartPartStore partStore,
                              S3CapacityProperties capacityProperties,
                              MultipartUploadAccessFence accessFence) {
        this(multipartUploadService, objectService, partStore,
                capacityProperties, accessFence, null, null);
    }

    public S3MultipartHandler(ReactiveMultipartUploadService multipartUploadService,
                              ReactiveObjectService objectService,
                              S3MultipartPartStore partStore,
                              S3CapacityProperties capacityProperties,
                              MultipartUploadAccessFence accessFence,
                              ReactiveBucketService bucketService) {
        this(multipartUploadService, objectService, partStore,
                capacityProperties, accessFence, bucketService, null);
    }

    public S3MultipartHandler(ReactiveMultipartUploadService multipartUploadService,
                              ReactiveObjectService objectService,
                              S3MultipartPartStore partStore,
                              S3CapacityProperties capacityProperties,
                              MultipartUploadAccessFence accessFence,
                              ReactiveBucketService bucketService,
                              S3ObjectAclStore aclStore) {
        this.multipartUploadService = multipartUploadService;
        this.objectService = objectService;
        this.partStore = partStore;
        this.capacityProperties = capacityProperties;
        this.accessFence = accessFence;
        this.bucketService = bucketService;
        this.aclStore = aclStore;
    }

    /** POST /{bucket}/{key}?uploads — Initiate multipart upload */
    public Mono<ServerResponse> initiateMultipartUpload(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        if (!S3WebSupport.isValidCannedAcl(rawAcl)) {
            return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid x-amz-acl header value");
        }
        boolean isAuthenticatedInit = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        if (isAuthenticatedInit) {
            var sseErr = S3WebSupport.validateWriteSseHeaders(request);
            if (sseErr.isPresent()) {
                return sseErr.get();
            }
        }
        var destSseCOpt = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
            .destinationCustomerKey(request);
        Map<String, String> inlineTags;
        try {
            inlineTags = S3RequestExtractor.extractObjectTagging(request, true);
        } catch (IllegalArgumentException invalidTags) {
            return xmlError(HttpStatus.BAD_REQUEST, "InvalidTag", "Invalid object tags");
        }
        var initMetadata = new java.util.LinkedHashMap<String, String>(
            S3RequestExtractor.extractUserMetadata(request).entries());
        String contentType = S3RequestExtractor.extractContentType(request);
        if (contentType != null && !contentType.isBlank()) {
            initMetadata.put("x-magrathea-internal-content-type", contentType);
        }
        putHeaderIfPresent(request, initMetadata, "Cache-Control", "x-magrathea-internal-cache-control");
        putHeaderIfPresent(request, initMetadata, "Expires", "x-magrathea-internal-expires");
        putHeaderIfPresent(request, initMetadata, "Content-Disposition", "x-magrathea-internal-content-disposition");
        putHeaderIfPresent(request, initMetadata, "Content-Language", "x-magrathea-internal-content-language");
        String contentEncoding = com.example.magrathea.s3api.security.S3AuthenticatedRequestDecorationWebFilter
            .stripAwsChunkedContentEncoding(request.headers().firstHeader("Content-Encoding"));
        if (contentEncoding != null && !contentEncoding.isBlank()) {
            initMetadata.put("x-magrathea-internal-content-encoding", contentEncoding);
        }
        String checksumAlgo = request.headers().firstHeader("x-amz-checksum-algorithm");
        var uploadId = UploadId.generate();
        var requestedStorageClass = S3RequestExtractor.extractStorageClass(request);
        String rawMode = request.headers().firstHeader("x-amz-object-lock-mode");
        String rawUntil = request.headers().firstHeader("x-amz-object-lock-retain-until-date");
        String rawHold = request.headers().firstHeader("x-amz-object-lock-legal-hold");
        boolean hasLockHeaders = (rawMode != null && !rawMode.isBlank())
            || (rawUntil != null && !rawUntil.isBlank())
            || (rawHold != null && !rawHold.isBlank());
        Supplier<Mono<ServerResponse>> proceed = () -> {
            var upload = MultipartUpload.create(
                MultipartUpload.Id.generate(), Bucket.Id.of(bucket), ObjectKey.of(bucket, key), uploadId
            );
            return withForegroundFence(uploadId, () -> {
                if (requestedStorageClass != null && !requestedStorageClass.isBlank()) {
                    partStore.recordUploadStorageClass(uploadId, requestedStorageClass);
                }
                if (!initMetadata.isEmpty()) {
                    partStore.recordUploadMetadata(uploadId, initMetadata);
                }
                if (!inlineTags.isEmpty()) {
                    partStore.recordUploadTags(uploadId, inlineTags);
                }
                if (checksumAlgo != null && !checksumAlgo.isBlank()) {
                    partStore.recordUploadChecksumAlgorithm(uploadId, checksumAlgo);
                }
                if (hasLockHeaders) {
                    partStore.recordUploadObjectLock(uploadId, new S3MultipartPartStore.UploadObjectLockHeaders(
                        rawMode != null ? rawMode.trim() : null,
                        rawUntil != null ? rawUntil.trim() : null,
                        rawHold != null ? rawHold.trim() : null));
                }
                return multipartUploadService.saveUpload(upload)
                    .then(Mono.defer(() -> {
                        var resp = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
                        if (checksumAlgo != null && !checksumAlgo.isBlank()) {
                            resp.header("x-amz-checksum-algorithm", checksumAlgo.trim());
                        }
                        return resp.bodyValue(InitiateMultipartUploadQuery.from(
                            bucket, key, upload.uploadId().value()));
                    }));
            });
        };
        return resolveCallerPrincipal(request)
            .flatMap(callerPrincipal -> {
                Mono<java.util.Optional<Bucket>> bucketMono = bucketService != null
                    ? bucketService.findByName(bucket).map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty())
                    : Mono.just(java.util.Optional.empty());
                return bucketMono.flatMap(bucketOpt -> {
                    Bucket foundBucket = bucketOpt.orElse(null);
                    if (hasLockHeaders && bucketService != null && foundBucket == null) {
                        return xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found");
                    }
                    if (destSseCOpt.isPresent() && S3BucketConfigHandler.isSseCBlocked(foundBucket)) {
                        return xmlError(HttpStatus.FORBIDDEN, "AccessDenied", "SSE-C is blocked on this bucket");
                    }
                    S3MultipartPartStore.UploadEncryptionSpec encSpec = resolveMultipartEncryptionSpec(
                        request, foundBucket, destSseCOpt);
                    if ("SSE-C".equals(encSpec.mode())) {
                        initMetadata.put(
                            com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.INTERNAL_SSEC_METADATA_KEY,
                            "1");
                        initMetadata.put(
                            com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.INTERNAL_SSEC_KEY_MD5_METADATA_KEY,
                            encSpec.ssecKeyMd5B64());
                    } else if ("SSE-S3".equals(encSpec.mode()) || "SSE-KMS".equals(encSpec.mode())) {
                        initMetadata.put(
                            com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY,
                            "1");
                        initMetadata.put("x-magrathea-internal-sse-algo", encSpec.sseAlgo());
                        if (encSpec.kmsKeyId() != null && !encSpec.kmsKeyId().isBlank()) {
                            initMetadata.put("x-magrathea-internal-sse-kms-key-id", encSpec.kmsKeyId());
                        }
                    }
                    if (hasLockHeaders && foundBucket != null) {
                        var validation = S3WebSupport.validateUploadObjectLockHeaders(
                            foundBucket, rawMode, rawUntil, rawHold);
                        if (validation.error() != null) {
                            return validation.error();
                        }
                    }
                    return S3WebSupport.validatePutObjectInlineAcl(foundBucket, request)
                        .switchIfEmpty(Mono.defer(() -> {
                            boolean strictAcl = request.headers().firstHeader("Authorization") != null
                                || request.queryParam("X-Amz-Signature").isPresent();
                            S3AclSupport.CanonicalIdentity bucketOwner = resolveBucketOwnerIdentity(bucket);
                            S3AclSupport.CanonicalIdentity initiator = callerPrincipal != null
                                ? S3AclSupport.identityForPrincipal(callerPrincipal) : bucketOwner;
                            S3AclSupport.CanonicalIdentity effectiveOwner = resolveEffectiveObjectOwner(
                                foundBucket, rawAcl, initiator, bucketOwner);
                            S3AclSupport.AclPolicy aclPolicy;
                            try {
                                if (S3AclSupport.hasGrantHeaders(request)) {
                                    aclPolicy = S3AclSupport.fromGrantHeaders(request, effectiveOwner, strictAcl);
                                } else {
                                    aclPolicy = S3AclSupport.fromCannedAcl(rawAcl, effectiveOwner, bucketOwner, false);
                                }
                            } catch (S3AclSupport.InvalidAclException ex) {
                                return xmlError(HttpStatus.BAD_REQUEST, ex.errorCode(), ex.getMessage());
                            }
                            partStore.recordUploadOwnershipAcl(uploadId,
                                new S3MultipartPartStore.UploadOwnershipAcl(initiator, effectiveOwner, aclPolicy));
                            partStore.recordUploadEncryption(uploadId, encSpec);
                            Mono<Void> logInit = (foundBucket != null && bucketService != null && objectService != null)
                                ? S3WebSupport.recordServerAccessLog(
                                    foundBucket, "REST.POST.UPLOAD", request, key, 200, 0L, bucketService, objectService)
                                : Mono.empty();
                            return proceed.get().flatMap(resp -> logInit.then(Mono.defer(() -> {
                                // proceed already returned response; wrap with SSE headers when encrypted
                                if ("NONE".equals(encSpec.mode())) {
                                    return Mono.just(resp);
                                }
                                var builder = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
                                if (checksumAlgo != null && !checksumAlgo.isBlank()) {
                                    builder.header("x-amz-checksum-algorithm", checksumAlgo.trim());
                                }
                                applyMultipartEncryptionHeaders(builder, encSpec);
                                return builder.bodyValue(InitiateMultipartUploadQuery.from(
                                    bucket, key, uploadId.value()));
                            })));
                        }));
                });
            });
    }

    private static Mono<String> resolveCallerPrincipal(ServerRequest request) {
        String headerPrincipal = request.headers().firstHeader("x-magrathea-principal");
        if (headerPrincipal != null && !headerPrincipal.isBlank()) {
            return Mono.just(headerPrincipal.trim());
        }
        return request.principal()
            .map(java.security.Principal::getName)
            .filter(name -> name != null && !name.isBlank())
            .defaultIfEmpty("");
    }

    private S3AclSupport.CanonicalIdentity resolveBucketOwnerIdentity(String bucket) {
        if (aclStore == null) {
            return S3AclSupport.MAIN_IDENTITY;
        }
        return aclStore.findBucketOwner(bucket)
            .map(S3AclSupport::identityForPrincipal)
            .orElse(S3AclSupport.MAIN_IDENTITY);
    }

    static S3AclSupport.CanonicalIdentity resolveEffectiveObjectOwner(
            Bucket bucket, String rawAcl,
            S3AclSupport.CanonicalIdentity uploader,
            S3AclSupport.CanonicalIdentity bucketOwner) {
        String ownership = (bucket != null && bucket.bucketConfig() != null)
            ? bucket.bucketConfig().getOwnershipControls().map(oc -> oc.ownership()).orElse("ObjectWriter")
            : "ObjectWriter";
        if ("BucketOwnerEnforced".equals(ownership)) {
            return bucketOwner;
        }
        if ("BucketOwnerPreferred".equals(ownership) && "bucket-owner-full-control".equals(rawAcl)) {
            return bucketOwner;
        }
        return uploader != null ? uploader : bucketOwner;
    }

    private static void putHeaderIfPresent(
            ServerRequest request, Map<String, String> target, String headerName, String metaKey) {
        String val = request.headers().firstHeader(headerName);
        if (val != null && !val.isBlank()) {
            target.put(metaKey, val);
        }
    }

    /** PUT /{bucket}/{key}?uploadId=...&partNumber=... + x-amz-copy-source — UploadPartCopy */
    public Mono<ServerResponse> uploadPartCopy(ServerRequest request) {
        var uploadIdStr = request.queryParam("uploadId").orElse("");
        var partNumberStr = request.queryParam("partNumber").orElse("");
        var uploadId = UploadId.of(uploadIdStr);
        int partNumber = Integer.parseInt(partNumberStr);
        var copySource = request.headers().firstHeader("x-amz-copy-source");
        if (copySource == null) {
            return ServerResponse.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("InvalidArgument", "x-amz-copy-source header required"));
        }
        var sourceOpt = S3WebSupport.decodeCopySourceWithVersion(copySource);
        if (sourceOpt.isEmpty()) {
            return ServerResponse.status(HttpStatus.BAD_REQUEST)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("InvalidArgument", "Invalid x-amz-copy-source header"));
        }
        var decodedSource = sourceOpt.get();
        var sourceObjectKey = ObjectKey.of(decodedSource.bucket(),
            S3RequestExtractor.encodeBlankKey(decodedSource.key()));
        var targetPartNumber = PartNumber.of(partNumber);
        var rangeHeader = request.headers().firstHeader("x-amz-copy-source-range");
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();

        return withForegroundFence(uploadId, () ->
            multipartUploadService.findById(uploadId)
                .flatMap(upload -> {
                    if (!upload.isActive()) {
                        return xmlError(HttpStatus.NOT_FOUND, "NoSuchUpload", "UploadId not found");
                    }
                    var encSpec = partStore.resolveUploadEncryption(uploadId)
                        .orElse(S3MultipartPartStore.UploadEncryptionSpec.NONE);
                    var destSseCOpt = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                        .destinationCustomerKey(request);
                    Mono<java.util.Optional<Bucket>> destBucketMono = bucketService != null
                        ? bucketService.findByName(upload.key().bucket())
                            .map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty())
                        : Mono.just(java.util.Optional.empty());
                    return destBucketMono.flatMap(destBucketOpt -> {
                        if (("SSE-C".equals(encSpec.mode()) || destSseCOpt.isPresent())
                                && S3BucketConfigHandler.isSseCBlocked(destBucketOpt.orElse(null))) {
                            return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                "SSE-C is blocked on this bucket");
                        }
                        if ("SSE-C".equals(encSpec.mode())) {
                            if (destSseCOpt.isEmpty()
                                    || !encSpec.ssecKeyMd5B64().equals(destSseCOpt.get().md5Base64())) {
                                return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                    "UploadPartCopy on an SSE-C multipart upload must provide the matching customer encryption key");
                            }
                        } else if (destSseCOpt.isPresent()) {
                            return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                "SSE-C headers are not valid for a non-SSE-C multipart upload");
                        }
                        if (decodedSource.versionId() != null) {
                            return objectService.getObjectVersion(sourceObjectKey, decodedSource.versionId())
                                .flatMap(sourceEntry -> {
                                    if (sourceEntry.deleteMarker()) {
                                        return xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                                            "The source of a copy request may not specifically refer to a delete marker by version id.");
                                    }
                                    var srcAccess = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                                        .checkCopySourceAccess(request, sourceEntry.userMetadata());
                                    if (!srcAccess.allowed()) {
                                        return xmlError(srcAccess.status(), srcAccess.errorCode(), srcAccess.message());
                                    }
                                    var conditionFailure = S3WebSupport.evaluateCopySourceConditions(
                                        request, sourceEntry.etag(), sourceEntry.lastModified());
                                    if (conditionFailure.isPresent()) {
                                        return conditionFailure.get();
                                    }
                                    return copyPartFromResolvedSource(
                                        request, upload, targetPartNumber, rangeHeader, sourceEntry.size(),
                                        sourceObjectKey, sourceEntry.userMetadata(), srcAccess,
                                        encSpec, destSseCOpt.orElse(null),
                                        () -> objectService.getIntegrityVerifiedVersionWithContent(
                                                sourceObjectKey, decodedSource.versionId())
                                            .flatMapMany(ReactiveObjectService.VersionedObjectWithContent::content),
                                        decodedSource.versionId(), isAuthenticated);
                                })
                                .switchIfEmpty(xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                    "The specified version does not exist."));
                        }
                        return objectService.getObject(sourceObjectKey)
                            .flatMap(sourceObject -> {
                                var srcAccess = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                                    .checkCopySourceAccess(request, sourceObject.userMetadata());
                                if (!srcAccess.allowed()) {
                                    return xmlError(srcAccess.status(), srcAccess.errorCode(), srcAccess.message());
                                }
                                var conditionFailure = S3WebSupport.evaluateCopySourceConditions(
                                    request, sourceObject.etag(), sourceObject.createdAt());
                                if (conditionFailure.isPresent()) {
                                    return conditionFailure.get();
                                }
                                return copyPartFromResolvedSource(
                                    request, upload, targetPartNumber, rangeHeader, sourceObject.size(),
                                    sourceObjectKey, sourceObject.userMetadata(), srcAccess,
                                    encSpec, destSseCOpt.orElse(null),
                                    () -> objectService.getContent(sourceObjectKey),
                                    null, isAuthenticated);
                            })
                            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                                .contentType(MediaType.APPLICATION_XML)
                                .bodyValue(ErrorQuery.from("NoSuchKey", "Copy source not found")));
                    });
                })
                .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ErrorQuery.from("NoSuchUpload", "UploadId not found"))));
    }

    private Mono<ServerResponse> copyPartFromResolvedSource(
            ServerRequest request,
            MultipartUpload upload,
            PartNumber targetPartNumber,
            String rangeHeader,
            long sourceSize,
            ObjectKey sourceObjectKey,
            Map<String, String> sourceMetadata,
            com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.ReadAccessDecision srcAccess,
            S3MultipartPartStore.UploadEncryptionSpec destEncSpec,
            com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.ValidatedCustomerKey destSseCKey,
            Supplier<Flux<DataBuffer>> contentSupplier,
            String sourceVersionId,
            boolean isAuthenticated) {
        CopySourceRange range = null;
        if (rangeHeader != null) {
            var matcher = COPY_SOURCE_RANGE.matcher(rangeHeader);
            if (!matcher.matches()) {
                return isAuthenticated
                    ? xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                        "The x-amz-copy-source-range value must be of the form bytes=first-last where first and last are the zero-based offsets of the first and last bytes to copy")
                    : xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE, "InvalidRange",
                        "The copy source range is invalid or unsatisfiable");
            }
            try {
                range = parseCopySourceRange(rangeHeader, sourceSize);
            } catch (IllegalArgumentException invalidRange) {
                return xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE, "InvalidRange",
                    "The copy source range is invalid or unsatisfiable");
            }
            if (!isAuthenticated && sourceSize <= 5L * 1024 * 1024) {
                return xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                    "The specified copy source is not supported as a byte-range copy source");
            }
        }
        long copiedBytes = range == null ? sourceSize : range.length();
        if (capacityProperties.isEnabled()
            && copiedBytes > capacityProperties.getMaxMultipartPartBytes()) {
            return xmlError(HttpStatus.PAYLOAD_TOO_LARGE, "EntityTooLarge",
                "The copied part exceeds the configured maximum allowed part size");
        }
        var kms = request.attribute(com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE)
            .filter(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::isInstance)
            .map(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::cast)
            .orElse(null);
        var bufferFactory = request.exchange().getResponse().bufferFactory();
        Flux<DataBuffer> content = contentSupplier.get();
        if (srcAccess != null && srcAccess.verifiedKey() != null) {
            content = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.decryptStream(
                request, sourceObjectKey.bucket(), sourceObjectKey.key(), srcAccess.verifiedKey(), content);
        } else if (kms != null && sourceMetadata != null
                && "1".equals(sourceMetadata.get(
                    com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY))) {
            content = kms.decryptObjectStream(
                sourceObjectKey.bucket(), sourceObjectKey.key(), content, bufferFactory);
        }
        if (range != null) {
            content = S3StreamingBody.sliceRange(content, range.start(), range.end());
        }
        boolean encryptDest = !"NONE".equals(destEncSpec.mode());
        var measurements = encryptDest
            ? com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter.PlaintextMeasurements.streaming()
            : null;
        if ("SSE-C".equals(destEncSpec.mode()) && destSseCKey != null) {
            content = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.encryptStream(
                    request, upload.key().bucket(), upload.key().key(), destSseCKey, content, measurements)
                .doOnComplete(measurements::finish);
        } else if (("SSE-S3".equals(destEncSpec.mode()) || "SSE-KMS".equals(destEncSpec.mode())) && kms != null) {
            content = kms.encryptObjectStream(
                    upload.key().bucket(), upload.key().key(), content, bufferFactory,
                    measurements::update, null)
                .doOnComplete(measurements::finish);
        }
        return partStore.savePart(upload, targetPartNumber, content)
            .flatMap(storedPart -> {
                String effectiveEtag = measurements != null ? measurements.etag() : storedPart.etag();
                long effectiveSize = measurements != null ? measurements.length() : storedPart.size();
                var part = com.example.magrathea.objectstore.domain.valueobject.UploadPart.create(
                    targetPartNumber, effectiveEtag, effectiveSize);
                return recordUploadedPartSerialized(upload.uploadId(), part)
                    .then(Mono.defer(() -> {
                        var builder = ServerResponse.ok()
                            .header("ETag", effectiveEtag)
                            .contentType(MediaType.APPLICATION_XML);
                        if (sourceVersionId != null && !sourceVersionId.isBlank()) {
                            builder.header("x-amz-copy-source-version-id", sourceVersionId);
                        }
                        applyMultipartEncryptionHeaders(builder, destEncSpec);
                        return builder.bodyValue(UploadPartCopyResultQuery.from(effectiveEtag));
                    }));
            });
    }

    private static CopySourceRange parseCopySourceRange(String header, long sourceSize) {
        var matcher = COPY_SOURCE_RANGE.matcher(header);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("invalid copy source range");
        }
        try {
            long start = Long.parseLong(matcher.group(1));
            long end = Long.parseLong(matcher.group(2));
            if (start > end || end >= sourceSize) {
                throw new IllegalArgumentException("unsatisfiable copy source range");
            }
            return new CopySourceRange(start, end);
        } catch (NumberFormatException invalidNumber) {
            throw new IllegalArgumentException("invalid copy source range", invalidNumber);
        }
    }

    private record CopySourceRange(long start, long end) {
        long length() { return end - start + 1; }
    }

    /** PUT /{bucket}/{key}?uploadId=...&partNumber=... — Upload a part */
    public Mono<ServerResponse> uploadPart(ServerRequest request) {
        var uploadIdStr = request.queryParam("uploadId").orElse("");
        var partNumberStr = request.queryParam("partNumber").orElse("");
        var uploadId = UploadId.of(uploadIdStr);
        int partNumber = Integer.parseInt(partNumberStr);

        return withForegroundFence(uploadId, () ->
            multipartUploadService.findById(uploadId)
                .flatMap(upload -> {
                    if (!upload.isActive()) {
                        return xmlError(HttpStatus.NOT_FOUND, "NoSuchUpload", "UploadId not found");
                    }
                    var encSpec = partStore.resolveUploadEncryption(uploadId)
                        .orElse(S3MultipartPartStore.UploadEncryptionSpec.NONE);
                    var destSseCOpt = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                        .destinationCustomerKey(request);
                    Mono<java.util.Optional<Bucket>> destBucketMono = bucketService != null
                        ? bucketService.findByName(upload.key().bucket())
                            .map(java.util.Optional::of).defaultIfEmpty(java.util.Optional.empty())
                        : Mono.just(java.util.Optional.empty());
                    return destBucketMono.flatMap(destBucketOpt -> {
                        if (("SSE-C".equals(encSpec.mode()) || destSseCOpt.isPresent())
                                && S3BucketConfigHandler.isSseCBlocked(destBucketOpt.orElse(null))) {
                            return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                "SSE-C is blocked on this bucket");
                        }
                        if ("SSE-C".equals(encSpec.mode())) {
                            if (destSseCOpt.isEmpty()
                                    || !encSpec.ssecKeyMd5B64().equals(destSseCOpt.get().md5Base64())) {
                                return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                    "UploadPart on an SSE-C multipart upload must provide the matching customer encryption key");
                            }
                        } else if (destSseCOpt.isPresent()) {
                            return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                "SSE-C headers are not valid for a non-SSE-C multipart upload");
                        }
                        var declaredChecksum = S3RequestExtractor.extractChecksum(request);
                        boolean enforceAllChecksums = request.headers().firstHeader("Authorization") != null
                            || request.queryParam("X-Amz-Signature").isPresent();
                        Flux<DataBuffer> bodyStream = S3DeclaredChecksumStreamValidator.wrap(
                            request.bodyToFlux(DataBuffer.class), declaredChecksum, enforceAllChecksums);
                        var kms = request.attribute(
                                com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE)
                            .filter(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::isInstance)
                            .map(com.example.magrathea.s3api.security.LocalS3KeyManagementService.class::cast)
                            .orElse(null);
                        boolean encryptPart = !"NONE".equals(encSpec.mode());
                        var measurements = encryptPart
                            ? com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter.PlaintextMeasurements.streaming()
                            : null;
                        if ("SSE-C".equals(encSpec.mode()) && destSseCOpt.isPresent()) {
                            bodyStream = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.encryptStream(
                                    request, upload.key().bucket(), upload.key().key(),
                                    destSseCOpt.get(), bodyStream, measurements)
                                .doOnComplete(measurements::finish);
                        } else if (("SSE-S3".equals(encSpec.mode()) || "SSE-KMS".equals(encSpec.mode())) && kms != null) {
                            bodyStream = kms.encryptObjectStream(
                                    upload.key().bucket(), upload.key().key(), bodyStream,
                                    request.exchange().getResponse().bufferFactory(),
                                    measurements::update, null)
                                .doOnComplete(measurements::finish);
                        }
                        return partStore.savePart(upload, PartNumber.of(partNumber), bodyStream)
                            .flatMap(storedPart -> {
                                String effectiveEtag = measurements != null ? measurements.etag() : storedPart.etag();
                                long effectiveSize = measurements != null ? measurements.length() : storedPart.size();
                                if (declaredChecksum != null && declaredChecksum.checksums() != null) {
                                    var csMap = new java.util.LinkedHashMap<com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm, String>();
                                    for (var cv : declaredChecksum.checksums()) {
                                        if (cv.algorithm() != com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.MD5) {
                                            csMap.put(cv.algorithm(), cv.base64Value());
                                        }
                                    }
                                    partStore.recordPartChecksums(uploadId, PartNumber.of(partNumber), csMap);
                                }
                                var part = com.example.magrathea.objectstore.domain.valueobject.UploadPart.create(
                                    PartNumber.of(partNumber), effectiveEtag, effectiveSize
                                );
                                return recordUploadedPartSerialized(uploadId, part)
                                    .then(Mono.defer(() -> destBucketOpt.isPresent() && bucketService != null && objectService != null
                                        ? S3WebSupport.recordServerAccessLog(
                                            destBucketOpt.get(), "REST.PUT.PART", request, upload.key().key(),
                                            200, null, 0L, effectiveSize, null, bucketService, objectService)
                                        : Mono.empty()))
                                    .then(Mono.defer(() -> {
                                        var respBuilder = ServerResponse.ok()
                                            .header("ETag", effectiveEtag)
                                            .contentType(MediaType.APPLICATION_XML);
                                        if (declaredChecksum != null && declaredChecksum.checksums() != null) {
                                            for (var cv : declaredChecksum.checksums()) {
                                                if (cv.algorithm() != com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.MD5) {
                                                    respBuilder.header(
                                                        "x-amz-checksum-" + cv.algorithm().apiName(),
                                                        cv.base64Value());
                                                }
                                            }
                                        }
                                        applyMultipartEncryptionHeaders(respBuilder, encSpec);
                                        return respBuilder.bodyValue(UploadPartResultQuery.from(effectiveEtag));
                                    }));
                            });
                    });
                })
                .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ErrorQuery.from("NoSuchUpload", "UploadId not found")))
                .onErrorResume(ObjectChecksumMismatchException.class,
                    error -> xmlError(HttpStatus.BAD_REQUEST, "BadDigest", error.getMessage()))
                .onErrorResume(InvalidObjectChecksumException.class,
                    error -> xmlError(HttpStatus.BAD_REQUEST,
                        request.headers().firstHeader("Content-MD5") == null ? "BadDigest" : "InvalidDigest",
                        error.getMessage())));
    }

    /** POST /{bucket}/{key}?uploadId=... — Complete multipart upload */
    public Mono<ServerResponse> completeMultipartUpload(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var uploadIdStr = request.queryParam("uploadId").orElse("");
        var uploadId = UploadId.of(uploadIdStr);

        return withForegroundFence(uploadId, () ->
            request.bodyToMono(String.class)
                .defaultIfEmpty("")
                .flatMap(body -> {
                    List<CompletePartSpec> requestedParts;
                    try {
                        requestedParts = parseCompleteMultipartUploadParts(body);
                    } catch (IllegalArgumentException ex) {
                        return xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                            "The XML you provided was not well-formed or did not validate against our published schema");
                    }
                    var cachedCompleted = partStore.resolveCompletedUpload(uploadId);
                    if (cachedCompleted.isPresent()
                            && bucket.equals(cachedCompleted.get().bucket())
                            && key.equals(cachedCompleted.get().key())) {
                        var rec = cachedCompleted.get();
                        var resp = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
                        if (rec.versionId() != null && !rec.versionId().isBlank()) {
                            resp.header("x-amz-version-id", rec.versionId());
                        }
                        if (rec.checksumValue() != null) {
                            resp.header(
                                "x-amz-checksum-" + rec.checksumValue().algorithm().apiName(),
                                rec.checksumValue().base64Value());
                            if (rec.checksumType() != null && !rec.checksumType().isBlank()) {
                                resp.header("x-amz-checksum-type", rec.checksumType());
                            }
                        }
                        return resp.bodyValue(buildCompleteMultipartQuery(
                            bucket, key, rec.etag(), rec.checksumValue(), rec.checksumType()));
                    }
                    String destIfMatch = request.headers().firstHeader("If-Match");
                    String destIfNoneMatch = request.headers().firstHeader("If-None-Match");
                    return multipartUploadService.findById(uploadId)
                        .flatMap(upload -> {
                            if (!upload.isActive()) {
                                return xmlError(HttpStatus.NOT_FOUND, "NoSuchUpload", "UploadId not found");
                            }
                            var sortedParts = resolveCompleteParts(upload, requestedParts);
                            if (sortedParts == null) {
                                return xmlError(HttpStatus.BAD_REQUEST, "InvalidPart", "One or more of the specified parts could not be found or had an invalid ETag");
                            }
                            if (sortedParts.isEmpty()) {
                                return xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                    "The XML you provided was not well-formed or did not validate against our published schema");
                            }
                            boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
                                || request.queryParam("X-Amz-Signature").isPresent()
                                || request.queryParam("Signature").isPresent();
                            if (isAuthenticated && sortedParts.size() > 1) {
                                for (int i = 0; i < sortedParts.size() - 1; i++) {
                                    if (sortedParts.get(i).size() < MIN_RANGED_COPY_SOURCE_BYTES) {
                                        return xmlError(HttpStatus.BAD_REQUEST, "EntityTooSmall",
                                            "Your proposed upload is smaller than the minimum allowed object size.");
                                    }
                                }
                            }
                            var partEtags = sortedParts.stream()
                                .map(com.example.magrathea.objectstore.domain.valueobject.UploadPart::etag)
                                .collect(Collectors.toList());
                            String finalEtag = ETagComputer.computeMultipartETag(partEtags);

                            var objectKey = ObjectKey.of(bucket, key);
                            Mono<ServerResponse> destConditionError = evaluateDestinationConditionals(
                                objectKey, destIfMatch, destIfNoneMatch);
                            long totalSize;
                            try {
                                totalSize = sortedParts.stream().mapToLong(part -> part.size()).reduce(0L, Math::addExact);
                            } catch (ArithmeticException overflow) {
                                totalSize = Long.MAX_VALUE;
                            }
                            if (capacityProperties.isEnabled()
                                && totalSize > capacityProperties.getMaxAssembledMultipartBytes()) {
                                var aborted = upload.withAborted();
                                return multipartUploadService.saveUpload(aborted)
                                    .then(partStore.deleteUpload(upload))
                                    .then(xmlError(HttpStatus.PAYLOAD_TOO_LARGE, "EntityTooLarge",
                                        "The assembled object exceeds the configured maximum allowed object size"));
                            }
                            var effectiveStorageClass = partStore.resolveUploadStorageClass(uploadId)
                                .orElse("STANDARD");
                            var objectMetadata = new java.util.LinkedHashMap<String, String>(
                                partStore.resolveUploadMetadata(uploadId));
                            String partSizesCsv = sortedParts.stream()
                                .map(p -> String.valueOf(p.size()))
                                .collect(Collectors.joining(","));
                            objectMetadata.put("x-magrathea-internal-mp-parts", partSizesCsv);
                            var recordedTags = partStore.resolveUploadTags(uploadId);
                            var encSpec = partStore.resolveUploadEncryption(uploadId)
                                .orElse(S3MultipartPartStore.UploadEncryptionSpec.NONE);
                            var destSseCOpt = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                                .destinationCustomerKey(request);
                            var uploadChecksumAlgoOpt = partStore.resolveUploadChecksumAlgorithm(uploadId);
                            var csResult = computeAndValidateMultipartChecksum(
                                request, uploadId, sortedParts, requestedParts, uploadChecksumAlgoOpt.orElse(null));
                            if (csResult.error() != null) {
                                return csResult.error();
                            }
                            var compositeChecksum = csResult.checksumValue();
                            String checksumType = csResult.checksumType();
                            if (checksumType != null && !checksumType.isBlank()) {
                                objectMetadata.put("x-magrathea-internal-checksum-type", checksumType);
                            }
                            if (csResult.partChecksumsEncoded() != null && !csResult.partChecksumsEncoded().isBlank()) {
                                objectMetadata.put("x-magrathea-internal-mp-part-cksums", csResult.partChecksumsEncoded());
                            }
                            var objectChecksum = compositeChecksum != null
                                ? ObjectChecksum.of(Set.of(compositeChecksum), uploadChecksumAlgoOpt.orElse(null))
                                : ObjectChecksum.of(Set.of());
                            var serverEncConfig = ("SSE-S3".equals(encSpec.mode()) || "SSE-KMS".equals(encSpec.mode()))
                                ? buildMultipartServerEncryptionConfig(encSpec)
                                : null;
                            var completedObject = ActiveS3Object.create(
                                    objectKey,
                                    effectiveStorageClass,
                                    objectMetadata,
                                    serverEncConfig,
                                    objectChecksum,
                                    totalSize)
                                .withEtag(finalEtag)
                                .withObjectTags(recordedTags);
                            Supplier<Flux<DataBuffer>> lazyFallbackStream = () -> Flux.fromIterable(sortedParts)
                                .concatMap(part -> partStore.readPart(upload, part.partNumber()), 1);
                            var completed = upload.withCompleted();
                            var result = buildCompleteMultipartQuery(bucket, key, finalEtag, compositeChecksum, checksumType);

                            final long finalTotalSize = totalSize;
                            var recordedLock = partStore.resolveUploadObjectLock(uploadId);
                            return destConditionError.switchIfEmpty(Mono.defer(() -> (bucketService != null
                                    ? bucketService.findByName(bucket).map(java.util.Optional::of)
                                        .defaultIfEmpty(java.util.Optional.empty())
                                    : Mono.just(java.util.Optional.<Bucket>empty()))
                                .flatMap(bucketOpt -> {
                                    Bucket resolvedBucket = bucketOpt.orElse(null);
                                    if ("SSE-C".equals(encSpec.mode())
                                            && S3BucketConfigHandler.isSseCBlocked(resolvedBucket)) {
                                        return xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                            "SSE-C is blocked on this bucket");
                                    }
                                    if ("SSE-C".equals(encSpec.mode())) {
                                        if (destSseCOpt.isPresent()
                                                && !encSpec.ssecKeyMd5B64().equals(destSseCOpt.get().md5Base64())) {
                                            return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                                "CompleteMultipartUpload customer encryption key does not match upload key");
                                        }
                                        if (destSseCOpt.isEmpty() && uploadChecksumAlgoOpt.isPresent()) {
                                            return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                                "SSE-C headers are required to complete a checksummed SSE-C multipart upload");
                                        }
                                    } else if (destSseCOpt.isPresent()) {
                                        return xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                            "SSE-C headers are not valid for a non-SSE-C multipart upload");
                                    }
                                    S3WebSupport.UploadObjectLockSpec lockSpec = recordedLock
                                        .map(S3WebSupport::parseStoredUploadObjectLock)
                                        .orElseGet(() -> S3WebSupport.validateUploadObjectLockHeaders(
                                            resolvedBucket, request).spec());
                                    return partStore.resolveStitchedParts(upload.uploadId(), sortedParts)
                                        .flatMap(stitchedParts -> {
                                            long physicalStitchedSize = stitchedParts.stream()
                                                .mapToLong(p -> p.size())
                                                .sum();
                                            ActiveS3Object objectForComplete =
                                                (!"NONE".equals(encSpec.mode()) && physicalStitchedSize != finalTotalSize)
                                                    ? ActiveS3Object.create(
                                                            objectKey,
                                                            effectiveStorageClass,
                                                            objectMetadata,
                                                            serverEncConfig,
                                                            objectChecksum,
                                                            physicalStitchedSize)
                                                        .withEtag(finalEtag)
                                                        .withObjectTags(recordedTags)
                                                    : completedObject;
                                            return objectService.completeMultipartObject(
                                                objectForComplete, stitchedParts, lazyFallbackStream, effectiveStorageClass);
                                        })
                                        .flatMap(saved -> {
                                            Mono<ReactiveObjectService.VersionedObjectResult> normalizedMono;
                                            if (!"NONE".equals(encSpec.mode()) && saved.object() instanceof ActiveS3Object active) {
                                                var measured = ActiveS3Object.restoreActive(
                                                        active.key(),
                                                        active.storageClass(),
                                                        active.userMetadata(),
                                                        serverEncConfig != null ? serverEncConfig : active.encryption(),
                                                        objectChecksum,
                                                        finalTotalSize,
                                                        active.createdAt(),
                                                        active.domainEvents())
                                                    .withEtag(finalEtag)
                                                    .withObjectTags(active.objectTags());
                                                normalizedMono = objectService.saveObject(measured)
                                                    .map(r -> new ReactiveObjectService.VersionedObjectResult(
                                                        r.aggregate(), saved.versionId()));
                                            } else {
                                                normalizedMono = Mono.just(saved);
                                            }
                                            return normalizedMono;
                                        })
                                        .flatMap(saved -> {
                                            Mono<Void> applyTags = !recordedTags.isEmpty()
                                                ? objectService.updateObjectTags(objectKey, recordedTags).then()
                                                : Mono.empty();
                                            return applyTags
                                                .then(S3WebSupport.applyObjectLockOnWrite(
                                                    resolvedBucket, objectKey, saved.versionId(), lockSpec, objectService))
                                                .then(S3WebSupport.replicateObjectIfConfigured(
                                                    resolvedBucket, saved.object(), recordedTags,
                                                    bucketService, objectService))
                                                .flatMap(replStatusOpt -> S3WebSupport.recordServerAccessLog(
                                                        resolvedBucket, "REST.POST.UPLOAD", request,
                                                        key, 200, finalTotalSize, bucketService, objectService)
                                                    .then(Mono.fromRunnable(() -> {
                                                        if (aclStore != null) {
                                                            var recorded = partStore.resolveUploadOwnershipAcl(uploadId).orElse(null);
                                                            S3AclSupport.AclPolicy finalAcl = recorded != null && recorded.aclPolicy() != null
                                                                ? recorded.aclPolicy()
                                                                : S3AclSupport.defaultPrivate(resolveBucketOwnerIdentity(bucket));
                                                            aclStore.saveAclPolicy(bucket, key, finalAcl);
                                                            if (saved.versionId() != null && !saved.versionId().isBlank() && !"null".equals(saved.versionId())) {
                                                                aclStore.saveAclPolicy(bucket, key + "#ver#" + saved.versionId(), finalAcl);
                                                            }
                                                        }
                                                    }))
                                                    .then(multipartUploadService.saveUpload(completed))
                                                    .then(Mono.fromRunnable(() -> partStore.recordCompletedUpload(
                                                        uploadId, new S3MultipartPartStore.CompletedUploadRecord(
                                                            bucket, key, finalEtag, saved.versionId(),
                                                            compositeChecksum, checksumType))))
                                                    .then(partStore.deleteUpload(upload))
                                                    .then(Mono.defer(() -> {
                                                        var response = ServerResponse.ok()
                                                            .contentType(MediaType.APPLICATION_XML);
                                                        if (saved.versionId() != null && !saved.versionId().isBlank()) {
                                                            response.header("x-amz-version-id", saved.versionId());
                                                        }
                                                        replStatusOpt.ifPresent(st ->
                                                            response.header("x-amz-replication-status", st));
                                                        if (S3WebSupport.isRequesterCharged(request, resolvedBucket)) {
                                                            response.header("x-amz-request-charged", "requester");
                                                        }
                                                        applyMultipartEncryptionHeaders(response, encSpec);
                                                        if (compositeChecksum != null) {
                                                            response.header(
                                                                "x-amz-checksum-" + compositeChecksum.algorithm().apiName(),
                                                                compositeChecksum.base64Value());
                                                            if (checksumType != null && !checksumType.isBlank()) {
                                                                response.header("x-amz-checksum-type", checksumType);
                                                            }
                                                        }
                                                        return response.bodyValue(result);
                                                    })));
                                        });
                                })));
                        })
                        .switchIfEmpty(xmlError(HttpStatus.NOT_FOUND, "NoSuchUpload", "UploadId not found"));
                }));
    }

    /** DELETE /{bucket}/{key}?uploadId=... — Abort multipart upload */
    public Mono<ServerResponse> abortMultipartUpload(ServerRequest request) {
        var uploadIdStr = request.queryParam("uploadId").orElse("");
        var uploadId = UploadId.of(uploadIdStr);

        return withForegroundFence(uploadId, () ->
            multipartUploadService.findById(uploadId)
                .flatMap(upload -> {
                    if (!upload.isActive()) {
                        return xmlError(HttpStatus.NOT_FOUND,
                                "NoSuchUpload", "UploadId not found");
                    }
                    var aborted = upload.withAborted();
                    return multipartUploadService.saveUpload(aborted)
                        .then(partStore.deleteUpload(upload))
                        .then(ServerResponse.noContent().build());
                })
                .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ErrorQuery.from("NoSuchUpload", "UploadId not found"))));
    }

    /** GET /{bucket}?uploads — List multipart uploads */
    public Mono<ServerResponse> listMultipartUploads(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        S3AclSupport.CanonicalIdentity bucketOwner = resolveBucketOwnerIdentity(bucket);
        Flux<ListMultipartUploadsQuery.UploadEntry> entries = multipartUploadService.findByBucket(Bucket.Id.of(bucket))
            .filter(MultipartUpload::isActive)
            .sort(java.util.Comparator.comparing((MultipartUpload u) -> u.key().key())
                .thenComparing(MultipartUpload::initiated))
            .map(u -> {
                var own = partStore.resolveUploadOwnershipAcl(u.uploadId()).orElse(null);
                var initId = own != null && own.initiator() != null ? own.initiator() : bucketOwner;
                var ownerId = own != null && own.owner() != null ? own.owner() : bucketOwner;
                return ListMultipartUploadsQuery.UploadEntry.from(
                    u.key().key(), u.uploadId().value(),
                    new ListMultipartUploadsQuery.IdentityEntry(initId.id(), initId.displayName()),
                    new ListMultipartUploadsQuery.IdentityEntry(ownerId.id(), ownerId.displayName()),
                    partStore.resolveUploadStorageClass(u.uploadId()).orElse("STANDARD"),
                    u.initiated()
                );
            });
        return ListMultipartUploadsQuery.from(bucket, entries)
            .flatMap(result -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(result));
    }

    /** GET /{bucket}/{key}?uploadId=... — List parts */
    public Mono<ServerResponse> listParts(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var uploadIdStr = request.queryParam("uploadId").orElse("");
        var uploadId = UploadId.of(uploadIdStr);
        S3AclSupport.CanonicalIdentity bucketOwner = resolveBucketOwnerIdentity(bucket);

        return multipartUploadService.findById(uploadId)
            .flatMap(upload -> {
                if (!upload.isActive()) {
                    return xmlError(HttpStatus.NOT_FOUND,
                            "NoSuchUpload", "UploadId not found");
                }
                var own = partStore.resolveUploadOwnershipAcl(upload.uploadId()).orElse(null);
                var initId = own != null && own.initiator() != null ? own.initiator() : bucketOwner;
                var ownerId = own != null && own.owner() != null ? own.owner() : bucketOwner;
                Flux<ListPartsQuery.PartEntry> partEntries = Flux.fromIterable(upload.parts())
                    .map(p -> ListPartsQuery.PartEntry.from(p.partNumber().value(), p.etag(),
                        p.size(), p.lastModified()));
                return ListPartsQuery.from(
                    bucket, key, upload.uploadId().value(),
                    new ListPartsQuery.IdentityEntry(initId.id(), initId.displayName()),
                    new ListPartsQuery.IdentityEntry(ownerId.id(), ownerId.displayName()),
                    partStore.resolveUploadStorageClass(upload.uploadId()).orElse("STANDARD"),
                    partEntries
                )
                .flatMap(result -> ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(result));
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchUpload", "UploadId not found")));
    }

    private Mono<ServerResponse> withForegroundFence(
            UploadId uploadId,
            Supplier<Mono<ServerResponse>> operation) {
        return Mono.defer(() -> accessFence.tryAcquireForeground(uploadId)
                .<Mono<ServerResponse>>map(lease -> Mono.using(
                        () -> lease,
                        ignored -> operation.get(),
                        MultipartUploadAccessFence.ForegroundLease::close))
                .orElseGet(() -> xmlError(
                        HttpStatus.NOT_FOUND,
                        "NoSuchUpload",
                        "UploadId not found")));
    }

    private Mono<ServerResponse> evaluateDestinationConditionals(
            ObjectKey targetKey, String ifMatch, String ifNoneMatch) {
        if ((ifMatch == null || ifMatch.isBlank()) && (ifNoneMatch == null || ifNoneMatch.isBlank())) {
            return Mono.empty();
        }
        return objectService.findLatestVersionEntry(targetKey)
            .map(java.util.Optional::of)
            .defaultIfEmpty(java.util.Optional.empty())
            .flatMap(latestVerOpt -> {
                if (latestVerOpt.isPresent() && latestVerOpt.get().deleteMarker()) {
                    return Mono.just(java.util.Optional.<com.example.magrathea.objectstore.domain.aggregate.S3Object>empty());
                }
                return objectService.getObject(targetKey)
                    .map(java.util.Optional::of)
                    .defaultIfEmpty(java.util.Optional.empty());
            })
            .flatMap(existingOpt -> {
                if (ifNoneMatch != null && !ifNoneMatch.isBlank() && existingOpt.isPresent()) {
                    String existingEtag = existingOpt.get().etag();
                    if ("*".equals(ifNoneMatch.trim())
                            || normalizeEtag(ifNoneMatch).equals(normalizeEtag(existingEtag))) {
                        return xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                            "At least one of the pre-conditions you specified did not hold");
                    }
                }
                if (ifMatch != null && !ifMatch.isBlank()) {
                    if (existingOpt.isEmpty()) {
                        return xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "The specified key does not exist.");
                    }
                    String existingEtag = existingOpt.get().etag();
                    if (!"*".equals(ifMatch.trim())
                            && !normalizeEtag(ifMatch).equals(normalizeEtag(existingEtag))) {
                        return xmlError(HttpStatus.PRECONDITION_FAILED, "PreconditionFailed",
                            "At least one of the pre-conditions you specified did not hold");
                    }
                }
                return Mono.empty();
            });
    }

    private static Mono<ServerResponse> xmlError(HttpStatus status, String code, String message) {
        return S3WebSupport.xmlError(status, code, message);
    }

    private static List<CompletePartSpec> parseCompleteMultipartUploadParts(String body) {
        if (body == null || body.isBlank()) {
            return List.of();
        }
        var trimmed = body.trim();
        if (!trimmed.startsWith("<")) {
            throw new IllegalArgumentException("CompleteMultipartUpload body is not XML");
        }
        try {
            var factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setExpandEntityReferences(false);
            var document = factory.newDocumentBuilder()
                .parse(new ByteArrayInputStream(trimmed.getBytes(StandardCharsets.UTF_8)));
            var root = document.getDocumentElement();
            String rootName = root == null ? null : (root.getLocalName() != null ? root.getLocalName() : root.getNodeName());
            if (!"CompleteMultipartUpload".equals(rootName)) {
                throw new IllegalArgumentException("Unexpected root element");
            }
            var nodes = root.getElementsByTagNameNS("*", "Part");
            var parts = new ArrayList<CompletePartSpec>();
            for (int i = 0; i < nodes.getLength(); i++) {
                var children = nodes.item(i).getChildNodes();
                String partNumber = null;
                String etag = null;
                var partChecksums = new java.util.LinkedHashMap<com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm, String>();
                for (int j = 0; j < children.getLength(); j++) {
                    var child = children.item(j);
                    String childName = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                    if ("PartNumber".equals(childName)) {
                        partNumber = child.getTextContent();
                    } else if ("ETag".equals(childName)) {
                        etag = child.getTextContent();
                    } else if ("ChecksumCRC32".equals(childName)) {
                        partChecksums.put(com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32, child.getTextContent().trim());
                    } else if ("ChecksumCRC32C".equals(childName)) {
                        partChecksums.put(com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32C, child.getTextContent().trim());
                    } else if ("ChecksumCRC64NVME".equals(childName)) {
                        partChecksums.put(com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC64NVME, child.getTextContent().trim());
                    } else if ("ChecksumSHA1".equals(childName)) {
                        partChecksums.put(com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA1, child.getTextContent().trim());
                    } else if ("ChecksumSHA256".equals(childName)) {
                        partChecksums.put(com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA256, child.getTextContent().trim());
                    }
                }
                if (partNumber == null || partNumber.isBlank()) {
                    throw new IllegalArgumentException("PartNumber is required");
                }
                parts.add(new CompletePartSpec(Integer.parseInt(partNumber.trim()), etag, Map.copyOf(partChecksums)));
            }
            return parts;
        } catch (IllegalArgumentException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalArgumentException("Malformed CompleteMultipartUpload XML", ex);
        }
    }

    private static List<com.example.magrathea.objectstore.domain.valueobject.UploadPart> resolveCompleteParts(
        MultipartUpload upload,
        List<CompletePartSpec> requestedParts
    ) {
        var availableByNumber = upload.parts().stream()
            .collect(Collectors.toMap(part -> part.partNumber().value(), part -> part, (left, right) -> right));
        if (requestedParts == null || requestedParts.isEmpty()) {
            return upload.parts().stream()
                .sorted(Comparator.comparingInt(part -> part.partNumber().value()))
                .collect(Collectors.toList());
        }
        // Collapse consecutive duplicate PartNumber entries keeping the last entry per PartNumber
        // (supports concurrent part resend where first finishes last).
        var deduped = new java.util.LinkedHashMap<Integer, CompletePartSpec>();
        for (var requested : requestedParts) {
            deduped.put(requested.partNumber(), requested);
        }
        var resolved = new ArrayList<com.example.magrathea.objectstore.domain.valueobject.UploadPart>();
        for (var requested : deduped.values()) {
            var actual = availableByNumber.get(requested.partNumber());
            if (actual == null) {
                return null;
            }
            if (requested.etag() != null && !requested.etag().isBlank()
                && !normalizeEtag(requested.etag()).equals(normalizeEtag(actual.etag()))) {
                return null;
            }
            resolved.add(actual);
        }
        return resolved;
    }

    private final java.util.concurrent.ConcurrentHashMap<String, java.util.concurrent.atomic.AtomicReference<Mono<Void>>> partUpdateChains =
            new java.util.concurrent.ConcurrentHashMap<>();

    private Mono<Void> recordUploadedPartSerialized(
            UploadId uploadId,
            com.example.magrathea.objectstore.domain.valueobject.UploadPart part) {
        var chainRef = partUpdateChains.computeIfAbsent(
                uploadId.value(),
                ignored -> new java.util.concurrent.atomic.AtomicReference<>(Mono.empty()));
        return Mono.defer(() -> {
            reactor.core.publisher.Sinks.Empty<Void> resultSink = reactor.core.publisher.Sinks.empty();
            Mono<Void> step = Mono.<Void>defer(() -> multipartUploadService.findById(uploadId)
                    .switchIfEmpty(Mono.error(new IllegalStateException("UploadId no longer active")))
                    .flatMap(latest -> {
                        if (!latest.isActive()) {
                            return Mono.error(new IllegalStateException("UploadId no longer active"));
                        }
                        return multipartUploadService.saveUpload(latest.withPart(part)).then();
                    })
                    .doOnSuccess(ignored -> resultSink.tryEmitEmpty())
                    .doOnError(resultSink::tryEmitError))
                    .cache();
            Mono<Void> prev = chainRef.getAndUpdate(c -> c.onErrorResume(e -> Mono.empty()).then(step));
            return prev.onErrorResume(e -> Mono.empty()).then(step).then(resultSink.asMono());
        });
    }

    private static String normalizeEtag(String etag) {
        if (etag == null) {
            return "";
        }
        String norm = etag.trim().replace("&quot;", "\"");
        if (norm.length() >= 2 && norm.startsWith("\"") && norm.endsWith("\"")) {
            norm = norm.substring(1, norm.length() - 1);
        }
        return norm;
    }

    private static S3MultipartPartStore.UploadEncryptionSpec resolveMultipartEncryptionSpec(
            ServerRequest request,
            Bucket bucket,
            java.util.Optional<com.example.magrathea.s3api.security.S3CustomerEncryptionSupport.ValidatedCustomerKey> destSseCOpt) {
        if (destSseCOpt.isPresent()) {
            return new S3MultipartPartStore.UploadEncryptionSpec(
                "SSE-C", null, null, destSseCOpt.get().md5Base64());
        }
        String reqSse = request.headers().firstHeader("x-amz-server-side-encryption");
        String reqKms = request.headers().firstHeader("x-amz-server-side-encryption-aws-kms-key-id");
        var bucketDefaultOpt = (bucket != null && bucket.bucketConfig() != null)
            ? bucket.bucketConfig().getEncryptionConfiguration()
                .filter(com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration::hasEncryption)
            : java.util.Optional.<com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration>empty();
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
            return new S3MultipartPartStore.UploadEncryptionSpec(
                isKms ? "SSE-KMS" : "SSE-S3", reqSse.trim(), effKms, null);
        }
        if (bucketDefaultOpt.isPresent()) {
            var cfg = bucketDefaultOpt.get();
            boolean isKms = "aws:kms".equalsIgnoreCase(cfg.algorithm()) || "AWS_KMS".equalsIgnoreCase(cfg.algorithm());
            String algo = isKms ? "aws:kms" : "AES256";
            String effKms = isKms
                ? (cfg.kmsKeyId() != null && !cfg.kmsKeyId().isBlank() ? cfg.kmsKeyId() : "default-kms-key")
                : null;
            return new S3MultipartPartStore.UploadEncryptionSpec(
                isKms ? "SSE-KMS" : "SSE-S3", algo, effKms, null);
        }
        return S3MultipartPartStore.UploadEncryptionSpec.NONE;
    }

    private static com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration buildMultipartServerEncryptionConfig(
            S3MultipartPartStore.UploadEncryptionSpec spec) {
        var algo = "SSE-KMS".equals(spec.mode())
            ? com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AWS_KMS
            : com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AES256;
        var keyRef = (spec.kmsKeyId() != null && !spec.kmsKeyId().isBlank())
            ? com.example.magrathea.objectstore.domain.valueobject.EncryptionKeyReference.of(spec.kmsKeyId())
            : null;
        return com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration.of(algo, keyRef, null);
    }

    private static void applyMultipartEncryptionHeaders(
            ServerResponse.BodyBuilder builder, S3MultipartPartStore.UploadEncryptionSpec spec) {
        if (spec == null || "NONE".equals(spec.mode())) {
            return;
        }
        if ("SSE-C".equals(spec.mode())) {
            builder.header("x-amz-server-side-encryption-customer-algorithm", "AES256");
            if (spec.ssecKeyMd5B64() != null && !spec.ssecKeyMd5B64().isBlank()) {
                builder.header("x-amz-server-side-encryption-customer-key-MD5", spec.ssecKeyMd5B64());
            }
        } else {
            builder.header("x-amz-server-side-encryption", spec.sseAlgo());
            if (spec.kmsKeyId() != null && !spec.kmsKeyId().isBlank()) {
                builder.header("x-amz-server-side-encryption-aws-kms-key-id", spec.kmsKeyId());
            }
        }
    }

    private record MultipartChecksumOutcome(
        com.example.magrathea.objectstore.domain.valueobject.ChecksumValue checksumValue,
        String checksumType,
        String partChecksumsEncoded,
        Mono<ServerResponse> error
    ) {}

    private MultipartChecksumOutcome computeAndValidateMultipartChecksum(
            ServerRequest request,
            UploadId uploadId,
            List<com.example.magrathea.objectstore.domain.valueobject.UploadPart> sortedParts,
            List<CompletePartSpec> requestedParts,
            String rawAlgorithm) {
        if (rawAlgorithm == null || rawAlgorithm.isBlank() || sortedParts == null || sortedParts.isEmpty()) {
            return new MultipartChecksumOutcome(null, null, null, null);
        }
        com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm algo =
            switch (rawAlgorithm.trim().toUpperCase(java.util.Locale.ROOT)) {
                case "CRC32" -> com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32;
                case "CRC32C" -> com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32C;
                case "CRC64NVME" -> com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC64NVME;
                case "SHA1" -> com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA1;
                case "SHA256" -> com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA256;
                default -> null;
            };
        if (algo == null) {
            return new MultipartChecksumOutcome(null, null, null, null);
        }
        Map<Integer, CompletePartSpec> reqByPart = new java.util.HashMap<>();
        if (requestedParts != null) {
            for (var rp : requestedParts) {
                reqByPart.put(rp.partNumber(), rp);
            }
        }
        String declaredCompleteHeader = request.headers().firstHeader("x-amz-checksum-" + algo.apiName());
        List<String> partB64s = new ArrayList<>();
        java.io.ByteArrayOutputStream concat = new java.io.ByteArrayOutputStream();
        boolean allPartsRecorded = true;
        for (var p : sortedParts) {
            var partMap = partStore.resolvePartChecksums(uploadId, p.partNumber());
            String recorded = partMap.get(algo);
            var reqSpec = reqByPart.get(p.partNumber().value());
            String submitted = reqSpec != null ? reqSpec.checksums().get(algo) : null;
            if (recorded == null || recorded.isBlank()) {
                allPartsRecorded = false;
                break;
            }
            if (submitted != null && !submitted.isBlank()) {
                if (!recorded.equals(submitted)) {
                    return new MultipartChecksumOutcome(null, null, null,
                        xmlError(HttpStatus.BAD_REQUEST, "BadDigest",
                            "Part " + p.partNumber().value() + " checksum does not match uploaded part"));
                }
            } else if (declaredCompleteHeader != null && !declaredCompleteHeader.isBlank()) {
                return new MultipartChecksumOutcome(null, null, null,
                    xmlError(HttpStatus.BAD_REQUEST, "BadDigest",
                        "Part " + p.partNumber().value() + " checksum missing"));
            }
            partB64s.add(recorded);
            concat.writeBytes(java.util.Base64.getDecoder().decode(recorded.trim()));
        }
        if (!allPartsRecorded) {
            return new MultipartChecksumOutcome(null, null, null, null);
        }
        String reqChecksumType = request.headers().firstHeader("x-amz-checksum-type");
        boolean isCrcAlgo = algo == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32
            || algo == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32C
            || algo == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC64NVME;
        String checksumType;
        if (reqChecksumType != null && !reqChecksumType.isBlank()) {
            checksumType = reqChecksumType.trim().toUpperCase(java.util.Locale.ROOT);
        } else if (isCrcAlgo && (declaredCompleteHeader == null || !declaredCompleteHeader.contains("-"))) {
            checksumType = "FULL_OBJECT";
        } else {
            checksumType = "COMPOSITE";
        }

        String finalChecksumB64;
        if ("FULL_OBJECT".equals(checksumType) && isCrcAlgo) {
            finalChecksumB64 = computeFullObjectCrcBase64(algo, sortedParts, partB64s);
        } else {
            checksumType = "COMPOSITE";
            finalChecksumB64 = S3DeclaredChecksumStreamValidator.computeBase64(algo, concat.toByteArray())
                + "-" + sortedParts.size();
        }

        if (declaredCompleteHeader != null && !declaredCompleteHeader.isBlank()
                && !finalChecksumB64.equals(declaredCompleteHeader.trim())) {
            return new MultipartChecksumOutcome(null, null, null,
                xmlError(HttpStatus.BAD_REQUEST, "BadDigest",
                    "The " + algo.name() + " checksum you specified did not match the computed multipart checksum."));
        }
        String encodedParts = algo.name() + ":" + String.join(",", partB64s);
        return new MultipartChecksumOutcome(
            new com.example.magrathea.objectstore.domain.valueobject.ChecksumValue(algo, finalChecksumB64),
            checksumType,
            encodedParts,
            null);
    }

    private static String computeFullObjectCrcBase64(
            com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm algo,
            List<com.example.magrathea.objectstore.domain.valueobject.UploadPart> sortedParts,
            List<String> partB64s) {
        if (algo == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC64NVME) {
            long combined = bytesToLongBE(java.util.Base64.getDecoder().decode(partB64s.get(0)));
            for (int i = 1; i < sortedParts.size(); i++) {
                long partCrc = bytesToLongBE(java.util.Base64.getDecoder().decode(partB64s.get(i)));
                combined = S3CrcCombine.crc64NvmeCombine(combined, partCrc, sortedParts.get(i).size());
            }
            return java.util.Base64.getEncoder().encodeToString(longToBytesBE(combined));
        }
        int combined = bytesToIntBE(java.util.Base64.getDecoder().decode(partB64s.get(0)));
        for (int i = 1; i < sortedParts.size(); i++) {
            int partCrc = bytesToIntBE(java.util.Base64.getDecoder().decode(partB64s.get(i)));
            combined = (algo == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32)
                ? S3CrcCombine.crc32Combine(combined, partCrc, sortedParts.get(i).size())
                : S3CrcCombine.crc32cCombine(combined, partCrc, sortedParts.get(i).size());
        }
        return java.util.Base64.getEncoder().encodeToString(intToBytesBE(combined));
    }

    private static int bytesToIntBE(byte[] b) {
        return ((b[0] & 0xFF) << 24) | ((b[1] & 0xFF) << 16) | ((b[2] & 0xFF) << 8) | (b[3] & 0xFF);
    }

    private static byte[] intToBytesBE(int v) {
        return new byte[]{(byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v};
    }

    private static long bytesToLongBE(byte[] b) {
        long r = 0L;
        for (int i = 0; i < 8; i++) {
            r = (r << 8) | (b[i] & 0xFFL);
        }
        return r;
    }

    private static byte[] longToBytesBE(long v) {
        return new byte[]{
            (byte) (v >>> 56), (byte) (v >>> 48), (byte) (v >>> 40), (byte) (v >>> 32),
            (byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v
        };
    }

    private static CompleteMultipartUploadQuery buildCompleteMultipartQuery(
            String bucket, String key, String etag,
            com.example.magrathea.objectstore.domain.valueobject.ChecksumValue composite,
            String checksumType) {
        if (composite == null) {
            return CompleteMultipartUploadQuery.from(bucket, key, etag);
        }
        return new CompleteMultipartUploadQuery(
            bucket, key, etag,
            composite.algorithm() == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32 ? composite.base64Value() : null,
            composite.algorithm() == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC32C ? composite.base64Value() : null,
            composite.algorithm() == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC64NVME ? composite.base64Value() : null,
            composite.algorithm() == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA1 ? composite.base64Value() : null,
            composite.algorithm() == com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.SHA256 ? composite.base64Value() : null,
            checksumType
        );
    }

    private record CompletePartSpec(
        int partNumber,
        String etag,
        Map<com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm, String> checksums
    ) {}
}
