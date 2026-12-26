package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.headers.S3Header;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.capacity.S3EntityTooLargeException;
import com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor;
import com.example.magrathea.s3api.adapter.web.headers.S3ResponseBuilder;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.InvalidObjectChecksumException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectChecksumMismatchException;
import com.example.magrathea.objectstore.reactive.repository.application.ConditionalWriteNotSupportedException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectIntegrityException;
import com.example.magrathea.objectstore.reactive.repository.application.StorageObjectUnavailableException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectStorageCapacityException;
import com.example.magrathea.objectstore.reactive.repository.application.UnsupportedTransformCompositionException;
import com.example.magrathea.s3api.dto.command.DeleteObjectsCommand;
import com.example.magrathea.s3api.security.S3PayloadHashMismatchException;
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

    public S3ObjectOperationsHandler(ReactiveObjectService objectService) {
        this(objectService, new S3CapacityProperties());
    }

    public S3ObjectOperationsHandler(ReactiveObjectService objectService, S3CapacityProperties capacityProperties) {
        this.objectService = objectService;
        this.capacityProperties = capacityProperties;
    }

    // ─────────────────────────────────────────────────────
    //  PutObject
    // ─────────────────────────────────────────────────────

    private static final Pattern RANGE_PATTERN = Pattern.compile("bytes=(\\d+)-(\\d+)");

    /** PUT /{bucket}/{key} -- PutObject */
    public Mono<ServerResponse> putObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        Map<String, String> inlineTags;
        try {
            inlineTags = S3RequestExtractor.extractObjectTagging(request);
        } catch (IllegalArgumentException invalidTags) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidTag", "Invalid object tags");
        }
        var storageClass = S3RequestExtractor.extractStorageClass(request);
        var effectiveStorageClass = storageClass == null || storageClass.isBlank() ? "STANDARD" : storageClass;
        var userMetadata = S3RequestExtractor.extractUserMetadata(request);
        var plaintextMeasurements = request.attribute(
                S3ServerSideEncryptionWebFilter.PLAINTEXT_MEASUREMENTS_ATTRIBUTE)
            .filter(S3ServerSideEncryptionWebFilter.PlaintextMeasurements.class::isInstance)
            .map(S3ServerSideEncryptionWebFilter.PlaintextMeasurements.class::cast)
            .orElse(null);
        var content = S3StreamingBody.bounded(request.bodyToFlux(DataBuffer.class));
        var initialLength = plaintextMeasurements != null
            ? plaintextMeasurements.length()
            : request.headers().contentLength().orElse(0L);
        var encryption = S3RequestExtractor.extractEncryption(request);
        var checksum = S3RequestExtractor.extractChecksum(request);
        ConditionalWritePrecondition writePrecondition;
        try {
            writePrecondition = new ConditionalWritePrecondition(
                request.headers().firstHeader("If-Match"),
                request.headers().firstHeader("If-None-Match"));
        } catch (IllegalArgumentException invalidCondition) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                invalidCondition.getMessage());
        }
        return objectService.saveObjectWithContent(
                objectKey,
                effectiveStorageClass,
                checksum,
                encryption,
                null,
                initialLength,
                userMetadata != null ? userMetadata.entries() : Map.of(),
                content,
                writePrecondition)
            .flatMap(result -> persistComputedUploadMeasurements(
                result.aggregate(), plaintextMeasurements))
            .flatMap(saved -> {
                if (!inlineTags.isEmpty() && saved instanceof ActiveS3Object) {
                    // Persist inline tags from x-amz-tagging header
                    return objectService.updateObjectTags(objectKey, inlineTags)
                        .flatMap(r -> S3ResponseBuilder.ok(r.aggregate()));
                }
                return S3ResponseBuilder.ok(saved);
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
                    "InvalidDigest", error.getMessage()))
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

    /** PUT /{bucket}/{key} with x-amz-copy-source -- CopyObject */
    public Mono<ServerResponse> copyObject(ServerRequest request) {
        var sourceHeader = request.headers().firstHeader(
            S3Header.X_AMZ_COPY_SOURCE.headerName());
        var source = S3WebSupport.decodeCopySource(sourceHeader);
        if (source.isEmpty()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid copy source");
        }
        if (S3WebSupport.hasUnsupportedCopySourceConditions(request)) {
            return S3WebSupport.xmlError(HttpStatus.NOT_IMPLEMENTED, "NotImplemented",
                "Conditional CopyObject is not implemented");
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
        var sourceObjectKey = ObjectKey.of(source.get()[0], source.get()[1]);
        var targetKey = S3RequestExtractor.extractObjectKey(request);

        return objectService.verifyBucketExists(targetKey.bucket())
            .then(objectService.getObject(sourceObjectKey))
            .flatMap(sourceObject -> copyObjectWithContent(
                sourceObject, targetKey, request, replacementTags))
            .switchIfEmpty(S3WebSupport.xmlError(
                HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
            .onErrorResume(UnsupportedTransformCompositionException.class,
                e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "SSE request combined with storage-policy CRYPT is unsupported"));
    }

    private Mono<ServerResponse> copyObjectWithContent(
            S3Object sourceObject, ObjectKey targetKey, ServerRequest request,
            Optional<Map<String, String>> replacementTags) {
        var size = sourceObject.size();
        if (capacityProperties.isEnabled() && size > capacityProperties.getMaxSinglePutBytes()) {
            return S3WebSupport.xmlError(HttpStatus.PAYLOAD_TOO_LARGE, "EntityTooLarge",
                "The copied object exceeds the configured maximum allowed object size");
        }
        var checksum = sourceObject.checksum();
        var encryption = sourceObject.encryption();
        var directive = request.headers().firstHeader(S3Header.X_AMZ_METADATA_DIRECTIVE.headerName());
        var metadata = "REPLACE".equals(directive)
            ? S3RequestExtractor.extractUserMetadata(request).entries()
            : sourceObject.userMetadata();
        var storageClass = sourceObject.storageClass();

        var effectiveStorageClass = storageClass == null || storageClass.isBlank() ? "STANDARD" : storageClass;
        var copiedObject = ActiveS3Object.create(
                targetKey,
                effectiveStorageClass,
                metadata != null ? metadata : Map.of(),
                encryption,
                checksum != null ? checksum : ObjectChecksum.of(java.util.Set.of()),
                size)
            .withEtag(sourceObject.etag() != null ? sourceObject.etag() : "\"\"")
            .withObjectTags(replacementTags.orElseGet(sourceObject::objectTags));

        return objectService.saveObjectWithContent(
                copiedObject,
                objectService.getContent(sourceObject.key()),
                effectiveStorageClass)
            .flatMap(result -> {
                var savedObj = result.aggregate();
                // Use the ETag computed by the repository; fall back to source ETag or empty
                var etag = savedObj.etag() != null ? savedObj.etag()
                    : (sourceObject.etag() != null ? sourceObject.etag() : "\"\"");
                return S3ResponseBuilder.okXml(etag,
                    CopyObjectResultQuery.from(Instant.now().toString(), etag));
            });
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
        return xmlRequest.bodyToMono(DeleteObjectsCommand.class)
            .flatMap(cmd -> {
                var versionlessObjects = cmd.objects().stream()
                    .filter(obj -> obj.versionId() == null)
                    .toList();
                var selectedVersions = cmd.objects().stream()
                    .filter(obj -> obj.versionId() != null)
                    .toList();
                var initialErrors = new java.util.ArrayList<DeleteResultQuery.ErrorEntry>(selectedVersions.stream()
                    .map(obj -> new DeleteResultQuery.ErrorEntry(
                        obj.key(), obj.versionId(), "NoSuchVersion",
                        "The specified version does not exist."))
                    .toList());
                var deletedEntries = new java.util.ArrayList<DeleteResultQuery.DeletedEntry>();

                return Flux.fromIterable(versionlessObjects)
                    .concatMap(obj -> {
                        var key = ObjectKey.of(bucket, obj.key());
                        return objectLockDenialReason(key, bypassGovernance)
                            .defaultIfEmpty("")
                            .flatMap(reason -> {
                                if (!reason.isEmpty()) {
                                    initialErrors.add(new DeleteResultQuery.ErrorEntry(
                                        obj.key(), null, "AccessDenied", reason));
                                    return Mono.<Void>empty();
                                }
                                return objectService.deleteObject(key)
                                    .doOnSuccess(ignored -> {
                                        if (!cmd.isQuiet()) {
                                            deletedEntries.add(new DeleteResultQuery.DeletedEntry(obj.key()));
                                        }
                                    });
                            });
                    })
                    .then(Mono.defer(() -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(new DeleteResultQuery(List.copyOf(deletedEntries), List.copyOf(initialErrors)))));
            })
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
            .onErrorResume(Throwable.class,
                e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                    "The XML you provided was not well-formed: " + e.getMessage()));
    }

    // ─────────────────────────────────────────────────────
    //  GetObject
    // ─────────────────────────────────────────────────────

    /** GET /{bucket}/{key} -- GetObject */
    public Mono<ServerResponse> getObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        var rangeHeader = request.headers().firstHeader("Range");
        return objectService.getIntegrityVerifiedObjectWithContent(objectKey)
            .flatMap(oc -> {
                var obj = oc.object();
                // Evaluate conditional headers first
                return evaluateConditionals(obj, request, () -> {
                    if (rangeHeader != null && !rangeHeader.isBlank()) {
                        return serveRange(obj, oc.content(), rangeHeader);
                    }
                    return S3ResponseBuilder.okWithBody(obj, S3StreamingBody.bounded(oc.content()));
                });
            })
            .switchIfEmpty(S3WebSupport.xmlError(
                HttpStatus.NOT_FOUND, "NoSuchKey", "Key not found"))
            .onErrorResume(StorageObjectUnavailableException.class,
                e -> S3WebSupport.xmlError(HttpStatus.SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Object representation is temporarily unavailable"))
            .onErrorResume(StorageObjectIntegrityException.class,
                e -> S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR,
                    "XAmzChecksumMismatch",
                    "Object integrity check failed: " + e.getMessage()))
            .onErrorResume(Throwable.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    private Mono<ServerResponse> serveRange(S3Object obj,
            Flux<DataBuffer> content, String rangeHeader) {
        var matcher = RANGE_PATTERN.matcher(rangeHeader);
        if (!matcher.matches()) {
            return S3WebSupport.xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                "InvalidRange", "Invalid range format");
        }
        long start = Long.parseLong(matcher.group(1));
        long end = Long.parseLong(matcher.group(2));
        long total = obj.size();

        if (start > end || start >= total) {
            return S3WebSupport.xmlError(HttpStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                "InvalidRange", "Range not satisfiable");
        }
        long effectiveEnd = Math.min(end, total - 1);
        long rangeLength = effectiveEnd - start + 1;

        return ServerResponse.status(HttpStatus.PARTIAL_CONTENT)
            .header("Content-Range", "bytes " + start + "-" + effectiveEnd + "/" + total)
            .header("Content-Length", String.valueOf(rangeLength))
            .body(BodyInserters.fromDataBuffers(
                S3StreamingBody.sliceRange(content, start, effectiveEnd)));
    }

    // ─────────────────────────────────────────────────────
    //  HeadObject
    // ─────────────────────────────────────────────────────

    /** HEAD /{bucket}/{key} -- HeadObject */
    public Mono<ServerResponse> headObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        return objectService.getObject(objectKey)
            .flatMap(obj -> evaluateConditionals(obj, request, () -> S3ResponseBuilder.headObject(obj)))
            .switchIfEmpty(Mono.defer(() -> ServerResponse.notFound().build()))
            .onErrorResume(Throwable.class, e -> ServerResponse.notFound().build());
    }

    // ─────────────────────────────────────────────────────
    //  Conditional Request Evaluation (REQ-S3-004)
    // ─────────────────────────────────────────────────────

    /**
     * Evaluates S3 conditional request headers (If-Match, If-None-Match, If-Modified-Since,
     * If-Unmodified-Since) against the stored object. If no condition fails, delegates to
     * {@code normalResponse}.
     */
    private Mono<ServerResponse> evaluateConditionals(S3Object obj, ServerRequest request,
            Supplier<Mono<ServerResponse>> normalResponse) {
        var ifMatch = request.headers().firstHeader("If-Match");
        var ifNoneMatch = request.headers().firstHeader("If-None-Match");
        var ifModifiedSince = request.headers().firstHeader("If-Modified-Since");
        var ifUnmodifiedSince = request.headers().firstHeader("If-Unmodified-Since");

        // Use the stored ETag (hex MD5 or checksum-derived) for comparison
        var etag = obj.etag() != null ? obj.etag() : null;
        var lastModified = obj.createdAt(); // createdAt serves as last-modified

        // If-Match: condition succeeds only if ETag matches
        if (ifMatch != null && etag != null && !etagMatches(etag, ifMatch)) {
            return ServerResponse.status(HttpStatus.PRECONDITION_FAILED).build();
        }
        // If-None-Match: condition fails (→ 304) if ETag matches
        if (ifNoneMatch != null && etag != null && etagMatches(etag, ifNoneMatch)) {
            return ServerResponse.status(HttpStatus.NOT_MODIFIED).build();
        }
        // If-Modified-Since: return 304 if the object was NOT modified after the given date
        if (ifModifiedSince != null && lastModified != null) {
            var since = parseHttpDate(ifModifiedSince);
            if (since != null && !lastModified.isAfter(since)) {
                return ServerResponse.status(HttpStatus.NOT_MODIFIED).build();
            }
        }
        // If-Unmodified-Since: return 412 if the object WAS modified after the given date
        if (ifUnmodifiedSince != null && lastModified != null) {
            var since = parseHttpDate(ifUnmodifiedSince);
            if (since != null && lastModified.isAfter(since)) {
                return ServerResponse.status(HttpStatus.PRECONDITION_FAILED).build();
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
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        return objectService.getObjectTorrent(objectKey)
            .flatMap(torrentData -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(BodyInserters.fromDataBuffers(torrentData)))
            .switchIfEmpty(S3WebSupport.xmlError(
                HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
            .onErrorResume(Throwable.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    // ─────────────────────────────────────────────────────
    //  RestoreObject
    // ─────────────────────────────────────────────────────

    /** POST /{bucket}/{key}?restore -- RestoreObject */
    public Mono<ServerResponse> restoreObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        return objectService.getObject(objectKey)
            .flatMap(obj -> request.bodyToMono(RestoreObjectCommand.class)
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
                    return objectService.restoreObject(objectKey.bucket(), objectKey, restore)
                        .then(ServerResponse.ok().build());
                }))
            .switchIfEmpty(S3WebSupport.xmlError(
                HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
            .onErrorResume(Throwable.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    // ─────────────────────────────────────────────────────
    //  DeleteObject
    // ─────────────────────────────────────────────────────

    /** DELETE /{bucket}/{key} -- DeleteObject */
    public Mono<ServerResponse> deleteObject(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        boolean bypassGovernance = "true".equalsIgnoreCase(
            request.headers().firstHeader("x-amz-bypass-governance-retention"));
        return objectLockDenialReason(objectKey, bypassGovernance)
            .flatMap(reason -> S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied", reason))
            .switchIfEmpty(Mono.defer(() -> objectService.deleteObject(objectKey)
                .then(ServerResponse.noContent().build())
                .onErrorResume(Throwable.class, e -> ServerResponse.noContent().build())));
    }

    /**
     * Checks durable Object Lock protections (Legal Hold ON, active COMPLIANCE retention,
     * and active GOVERNANCE retention without bypass header) before deleting an object.
     */
    private Mono<String> objectLockDenialReason(ObjectKey objectKey, boolean bypassGovernance) {
        return objectService.getObjectLegalHold(objectKey.bucket(), objectKey)
            .filter(hold -> hold.status())
            .map(hold -> "Access Denied: Object is protected by an active Legal Hold")
            .switchIfEmpty(Mono.defer(() -> objectService.getObjectLockConfiguration(objectKey.bucket(), objectKey)
                .flatMap(lockConfig -> {
                    var retainUntil = lockConfig.retention().appliedAt().plus(lockConfig.retention().duration());
                    if (!retainUntil.isAfter(Instant.now())) {
                        return Mono.empty();
                    }
                    if (lockConfig.mode() == com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.ObjectLockMode.COMPLIANCE) {
                        return Mono.just("Access Denied: Object is protected by COMPLIANCE retention until " + retainUntil);
                    }
                    if (!bypassGovernance) {
                        return Mono.just("Access Denied: Object is protected by GOVERNANCE retention until " + retainUntil);
                    }
                    return Mono.empty();
                })))
            .onErrorResume(Throwable.class, ignored -> Mono.empty());
    }

    // ─────────────────────────────────────────────────────
    //  SelectObjectContent
    // ─────────────────────────────────────────────────────

    /** POST /{bucket}/{key}?select -- SelectObjectContent */
    public Mono<ServerResponse> selectObjectContent(ServerRequest request) {
        var objectKey = S3RequestExtractor.extractObjectKey(request);
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        return objectService.getObject(objectKey)
            .flatMap(obj -> xmlRequest.bodyToMono(SelectObjectContentCommand.class)
                .defaultIfEmpty(new SelectObjectContentCommand("SELECT * FROM S3Object", "SQL", null, null, null))
                .flatMap(cmd -> org.springframework.core.io.buffer.DataBufferUtils.join(
                        objectService.getContent(obj.key()), 16 * 1024 * 1024)
                    .map(buffer -> {
                        byte[] raw = new byte[buffer.readableByteCount()];
                        try {
                            buffer.read(raw);
                        } finally {
                            org.springframework.core.io.buffer.DataBufferUtils.release(buffer);
                        }
                        return evaluateSelect(raw, cmd);
                    })
                    .defaultIfEmpty(SelectObjectContentQuery.of("", 0L, 0L))
                    .flatMap(result -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(result))))
            .switchIfEmpty(S3WebSupport.xmlError(
                HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))
            .onErrorResume(IllegalArgumentException.class,
                e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidExpression", e.getMessage()));
    }

    private static SelectObjectContentQuery evaluateSelect(byte[] raw, SelectObjectContentCommand cmd) {
        String expression = cmd.expression() == null || cmd.expression().isBlank()
            ? "SELECT * FROM S3Object"
            : cmd.expression().trim();
        String text = new String(raw, java.nio.charset.StandardCharsets.UTF_8);
        String delimiter = cmd.inputSerialization() != null && cmd.inputSerialization().csv() != null
                && cmd.inputSerialization().csv().fieldDelimiter() != null
                && !cmd.inputSerialization().csv().fieldDelimiter().isEmpty()
            ? cmd.inputSerialization().csv().fieldDelimiter()
            : ",";
        boolean skipHeader = cmd.inputSerialization() != null && cmd.inputSerialization().csv() != null
            && "USE".equalsIgnoreCase(cmd.inputSerialization().csv().fileHeaderInfo());

        String[] rawLines = text.split("\\r?\\n");
        var lines = new java.util.ArrayList<String>();
        for (int i = 0; i < rawLines.length; i++) {
            if (i == 0 && skipHeader) {
                continue;
            }
            if (!rawLines[i].isEmpty()) {
                lines.add(rawLines[i]);
            }
        }

        int limit = Integer.MAX_VALUE;
        var limitMatcher = Pattern.compile("(?i)\\bLIMIT\\s+(\\d+)\\b").matcher(expression);
        if (limitMatcher.find()) {
            limit = Integer.parseInt(limitMatcher.group(1));
        }

        var colMatcher = Pattern.compile("(?i)^SELECT\\s+(.+?)\\s+FROM\\s+S3Object").matcher(expression);
        List<Integer> columnIndices = null;
        if (colMatcher.find()) {
            String projection = colMatcher.group(1).trim();
            if (!"*".equals(projection)) {
                columnIndices = new java.util.ArrayList<>();
                for (String part : projection.split(",")) {
                    var idxMatcher = Pattern.compile("(?i)(?:[a-z]+\\.)?_(\\d+)").matcher(part.trim());
                    if (idxMatcher.find()) {
                        columnIndices.add(Integer.parseInt(idxMatcher.group(1)) - 1);
                    }
                }
                if (columnIndices.isEmpty()) {
                    columnIndices = null;
                }
            }
        }

        StringBuilder out = new StringBuilder();
        int emitted = 0;
        for (String line : lines) {
            if (emitted >= limit) {
                break;
            }
            if (columnIndices == null) {
                out.append(line).append('\n');
            } else {
                String[] fields = line.split(Pattern.quote(delimiter), -1);
                for (int i = 0; i < columnIndices.size(); i++) {
                    if (i > 0) {
                        out.append(delimiter);
                    }
                    int col = columnIndices.get(i);
                    if (col >= 0 && col < fields.length) {
                        out.append(fields[col]);
                    }
                }
                out.append('\n');
            }
            emitted++;
        }
        String resultText = out.toString();
        long returnedBytes = resultText.getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        return SelectObjectContentQuery.of(resultText, raw.length, returnedBytes);
    }

    // ─────────────────────────────────────────────────────
    //  WriteGetObjectResponse
    // ─────────────────────────────────────────────────────

    /** PUT /{bucket}/{key}?x-id=WriteGetObjectResponse -- WriteGetObjectResponse */
    public Mono<ServerResponse> writeGetObjectResponse(ServerRequest request) {
        var requestId = request.headers().firstHeader(
            S3Header.X_AMZ_REQUEST_ID.headerName());
        var requestRoute = request.headers().firstHeader("x-amz-request-route");

        return Mono.defer(() -> {
            final java.security.MessageDigest md5;
            try {
                md5 = java.security.MessageDigest.getInstance("MD5");
            } catch (Exception ex) {
                return Mono.error(new IllegalStateException("MD5 unavailable", ex));
            }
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
                    return builder.build();
                }));
        })
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }
}
