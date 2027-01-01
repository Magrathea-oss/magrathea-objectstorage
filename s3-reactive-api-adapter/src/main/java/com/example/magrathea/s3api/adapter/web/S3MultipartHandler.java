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
        String contentEncoding = request.headers().firstHeader("Content-Encoding");
        if (contentEncoding != null && !contentEncoding.isBlank() && !"aws-chunked".equalsIgnoreCase(contentEncoding.trim())) {
            initMetadata.put("x-magrathea-internal-content-encoding", contentEncoding.trim());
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
                            return proceed.get();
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
        var sourceObjectKey = ObjectKey.of(decodedSource.bucket(), decodedSource.key());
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
                    if (decodedSource.versionId() != null) {
                        return objectService.getObjectVersion(sourceObjectKey, decodedSource.versionId())
                            .flatMap(sourceEntry -> {
                                if (sourceEntry.deleteMarker()) {
                                    return xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                                        "The source of a copy request may not specifically refer to a delete marker by version id.");
                                }
                                var conditionFailure = S3WebSupport.evaluateCopySourceConditions(
                                    request, sourceEntry.etag(), sourceEntry.lastModified());
                                if (conditionFailure.isPresent()) {
                                    return conditionFailure.get();
                                }
                                return copyPartFromResolvedSource(
                                    upload, targetPartNumber, rangeHeader, sourceEntry.size(),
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
                            var conditionFailure = S3WebSupport.evaluateCopySourceConditions(
                                request, sourceObject.etag(), sourceObject.createdAt());
                            if (conditionFailure.isPresent()) {
                                return conditionFailure.get();
                            }
                            return copyPartFromResolvedSource(
                                upload, targetPartNumber, rangeHeader, sourceObject.size(),
                                () -> objectService.getContent(sourceObjectKey),
                                null, isAuthenticated);
                        })
                        .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                            .contentType(MediaType.APPLICATION_XML)
                            .bodyValue(ErrorQuery.from("NoSuchKey", "Copy source not found")));
                })
                .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ErrorQuery.from("NoSuchUpload", "UploadId not found"))));
    }

    private Mono<ServerResponse> copyPartFromResolvedSource(
            MultipartUpload upload,
            PartNumber targetPartNumber,
            String rangeHeader,
            long sourceSize,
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
        Flux<DataBuffer> content = contentSupplier.get();
        if (range != null) {
            content = S3StreamingBody.sliceRange(content, range.start(), range.end());
        }
        return partStore.savePart(upload, targetPartNumber, content)
            .flatMap(storedPart -> {
                var part = com.example.magrathea.objectstore.domain.valueobject.UploadPart.create(
                    targetPartNumber, storedPart.etag(), storedPart.size());
                var updated = upload.withPart(part);
                return multipartUploadService.saveUpload(updated)
                    .then(Mono.defer(() -> {
                        var builder = ServerResponse.ok()
                            .header("ETag", storedPart.etag())
                            .contentType(MediaType.APPLICATION_XML);
                        if (sourceVersionId != null && !sourceVersionId.isBlank()) {
                            builder.header("x-amz-copy-source-version-id", sourceVersionId);
                        }
                        return builder.bodyValue(UploadPartCopyResultQuery.from(storedPart.etag()));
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
                    var declaredChecksum = S3RequestExtractor.extractChecksum(request);
                    boolean enforceAllChecksums = request.headers().firstHeader("Authorization") != null
                        || request.queryParam("X-Amz-Signature").isPresent();
                    var verifiedPartBody = S3DeclaredChecksumStreamValidator.wrap(
                        request.bodyToFlux(DataBuffer.class), declaredChecksum, enforceAllChecksums);
                    return partStore.savePart(upload, PartNumber.of(partNumber), verifiedPartBody)
                        .flatMap(storedPart -> {
                            var part = com.example.magrathea.objectstore.domain.valueobject.UploadPart.create(
                                PartNumber.of(partNumber), storedPart.etag(), storedPart.size()
                            );
                            return recordUploadedPartSerialized(uploadId, part)
                                .then(Mono.defer(() -> {
                                    var respBuilder = ServerResponse.ok()
                                        .header("ETag", storedPart.etag())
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
                                    return respBuilder.bodyValue(UploadPartResultQuery.from(storedPart.etag()));
                                }));
                        });
                })
                .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ErrorQuery.from("NoSuchUpload", "UploadId not found")))
                .onErrorResume(ObjectChecksumMismatchException.class,
                    error -> xmlError(HttpStatus.BAD_REQUEST, "BadDigest", error.getMessage()))
                .onErrorResume(InvalidObjectChecksumException.class,
                    error -> xmlError(HttpStatus.BAD_REQUEST, "InvalidDigest", error.getMessage())));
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
                        return resp.bodyValue(CompleteMultipartUploadQuery.from(bucket, key, rec.etag()));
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
                            var completedObject = ActiveS3Object.create(
                                    objectKey,
                                    effectiveStorageClass,
                                    objectMetadata,
                                    null,
                                    ObjectChecksum.of(Set.of()),
                                    totalSize)
                                .withEtag(finalEtag)
                                .withObjectTags(recordedTags);
                            Supplier<Flux<DataBuffer>> lazyFallbackStream = () -> Flux.fromIterable(sortedParts)
                                .concatMap(part -> partStore.readPart(upload, part.partNumber()), 1);
                            var completed = upload.withCompleted();
                            var result = CompleteMultipartUploadQuery.from(bucket, key, finalEtag);

                            final long finalTotalSize = totalSize;
                            var recordedLock = partStore.resolveUploadObjectLock(uploadId);
                            return destConditionError.switchIfEmpty(Mono.defer(() -> (bucketService != null
                                    ? bucketService.findByName(bucket).map(java.util.Optional::of)
                                        .defaultIfEmpty(java.util.Optional.empty())
                                    : Mono.just(java.util.Optional.<Bucket>empty()))
                                .flatMap(bucketOpt -> {
                                    Bucket resolvedBucket = bucketOpt.orElse(null);
                                    S3WebSupport.UploadObjectLockSpec lockSpec = recordedLock
                                        .map(S3WebSupport::parseStoredUploadObjectLock)
                                        .orElseGet(() -> S3WebSupport.validateUploadObjectLockHeaders(
                                            resolvedBucket, request).spec());
                                    return partStore.resolveStitchedParts(upload.uploadId(), sortedParts)
                                        .flatMap(stitchedParts -> objectService.completeMultipartObject(
                                            completedObject, stitchedParts, lazyFallbackStream, effectiveStorageClass))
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
                                                            bucket, key, finalEtag, saved.versionId()))))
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
        return objectService.getObject(targetKey)
            .map(java.util.Optional::of)
            .defaultIfEmpty(java.util.Optional.empty())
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
                for (int j = 0; j < children.getLength(); j++) {
                    var child = children.item(j);
                    String childName = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                    if ("PartNumber".equals(childName)) {
                        partNumber = child.getTextContent();
                    } else if ("ETag".equals(childName)) {
                        etag = child.getTextContent();
                    }
                }
                if (partNumber == null || partNumber.isBlank()) {
                    throw new IllegalArgumentException("PartNumber is required");
                }
                parts.add(new CompletePartSpec(Integer.parseInt(partNumber.trim()), etag));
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
        var resolved = new ArrayList<com.example.magrathea.objectstore.domain.valueobject.UploadPart>();
        for (var requested : requestedParts) {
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

    private record CompletePartSpec(int partNumber, String etag) {
    }
}
