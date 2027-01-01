package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.BucketObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.dto.command.VersioningConfigurationCommand;
import com.example.magrathea.s3api.dto.query.ErrorQuery;
import com.example.magrathea.s3api.dto.query.ListAllMyBucketsResultQuery;
import com.example.magrathea.s3api.dto.query.ListDirectoryBucketsQuery;
import com.example.magrathea.s3api.dto.query.LocationConstraintQuery;
import com.example.magrathea.s3api.dto.query.VersioningConfigurationQuery;
import com.example.magrathea.s3api.dto.query.ListObjectsQuery;
import com.example.magrathea.s3api.dto.query.ListObjectsV2ContinuationToken;
import com.example.magrathea.s3api.dto.query.ListObjectsV2Query;
import com.example.magrathea.s3api.dto.query.ListVersionsQuery;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Bucket-context S3 operations.
 * Owns bucket lifecycle, bucket discovery/configuration, and bucket-level object listings.
 * Uses reactive services natively — no blocking, no CompletableFuture bridging.
 * The handler composes bucket/object state queries with lifecycle outcomes; CORS and website
 * configuration logic remains in separate handlers.
 */
public class S3BucketOperationsHandler {

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final ListObjectsV2ContinuationToken continuationTokenCodec;

    public S3BucketOperationsHandler(ReactiveBucketService bucketService,
                                      ReactiveObjectService objectService,
                                      ListObjectsV2ContinuationToken continuationTokenCodec) {
        this.bucketService = bucketService;
        this.objectService = objectService;
        this.continuationTokenCodec = continuationTokenCodec;
    }

    private static final Pattern LOCATION_CONSTRAINT_PATTERN =
        Pattern.compile("<LocationConstraint>\\s*([^<\\s]+)\\s*</LocationConstraint>");

    /** GET / — ListBuckets (XML, general-purpose buckets) */
    public Mono<ServerResponse> listBucketsXml(ServerRequest request) {
        return ListAllMyBucketsResultQuery.from(
                bucketService.findAllBuckets().filter(b -> !b.directoryBucket()))
            .flatMap(result -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(result));
    }

    /** GET / — ListBuckets (JSON, test convenience only) */
    public Mono<ServerResponse> listBucketsJson(ServerRequest request) {
        return ListAllMyBucketsResultQuery.from(
                bucketService.findAllBuckets().filter(b -> !b.directoryBucket()))
            .flatMap(result -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(result));
    }

    /** PUT /{bucket} — CreateBucket (supports general-purpose and S3 Express directory buckets) */
    public Mono<ServerResponse> createBucket(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        String lockHeader = request.headers().firstHeader("x-amz-bucket-object-lock-enabled");
        boolean objectLockEnabled = false;
        if (lockHeader != null && !lockHeader.isBlank()) {
            String trimmed = lockHeader.trim();
            if ("true".equalsIgnoreCase(trimmed)) {
                objectLockEnabled = true;
            } else if (!"false".equalsIgnoreCase(trimmed)) {
                return ServerResponse.status(HttpStatus.BAD_REQUEST)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ErrorQuery.from("InvalidArgument",
                        "Invalid x-amz-bucket-object-lock-enabled header value"));
            }
        }
        final boolean enableObjectLock = objectLockEnabled;
        return bucketService.findByName(bucketName)
            .flatMap(existing -> ServerResponse.status(HttpStatus.CONFLICT)
                .bodyValue(ErrorQuery.from("BucketAlreadyExists", bucketName)))
            .switchIfEmpty(Mono.defer(() -> readCreateBucketXml(request)
                .flatMap(xml -> {
                    boolean directoryBucket = bucketName.endsWith("--x-s3")
                        || xml.contains("<Type>Directory</Type>");
                    Region region = parseRegionFromXml(xml);
                    var bucketId = Bucket.Id.generate();
                    BucketConfig initialConfig = enableObjectLock
                        ? BucketConfig.EMPTY.withObjectLockConfiguration(
                            BucketObjectLockConfiguration.enabledWithoutRule())
                        : BucketConfig.EMPTY;
                    var bucket = Bucket.create(
                        bucketId, bucketName, region, StorageClass.STANDARD,
                        directoryBucket, initialConfig);
                    if (enableObjectLock) {
                        bucket = bucket.withVersioningEnabled();
                    }
                    return bucketService.createBucket(bucket)
                        .then(ServerResponse.ok()
                            .header("Location", "/" + bucketName)
                            .build());
                })));
    }

    private static Mono<String> readCreateBucketXml(ServerRequest request) {
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), 64 * 1024)
            .map(buffer -> {
                byte[] bytes = new byte[buffer.readableByteCount()];
                try {
                    buffer.read(bytes);
                } finally {
                    DataBufferUtils.release(buffer);
                }
                return new String(bytes, StandardCharsets.UTF_8);
            })
            .defaultIfEmpty("");
    }

    private static Region parseRegionFromXml(String xml) {
        if (xml == null || xml.isBlank()) {
            return Region.US_EAST_1;
        }
        var matcher = LOCATION_CONSTRAINT_PATTERN.matcher(xml);
        if (!matcher.find()) {
            return Region.US_EAST_1;
        }
        String raw = matcher.group(1).trim().toLowerCase();
        return switch (raw) {
            case "eu-west-1" -> Region.EU_WEST_1;
            case "eu-central-1" -> Region.EU_CENTRAL_1;
            case "us-west-2" -> Region.US_WEST_2;
            case "us-east-1" -> Region.US_EAST_1;
            default -> new Region(raw, raw, true);
        };
    }

    /** HEAD /{bucket} — HeadBucket */
    public Mono<ServerResponse> headBucket(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(found -> ServerResponse.ok().build())
            .switchIfEmpty(ServerResponse.notFound().build());
    }

    /** GET /{bucket}?location — GetBucketLocation */
    public Mono<ServerResponse> getBucketLocation(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(LocationConstraintQuery.from(bucket.region())))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket}?versioning — GetBucketVersioning */
    public Mono<ServerResponse> getBucketVersioning(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(VersioningConfigurationQuery.from(bucket.versioningEnabled())))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** PUT /{bucket}?versioning — PutBucketVersioning */
    public Mono<ServerResponse> putBucketVersioning(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        return bucketService.findByName(bucket)
            .flatMap(b -> xmlRequest.bodyToMono(VersioningConfigurationCommand.class)
                .flatMap(cmd -> {
                    var enabled = "Enabled".equals(cmd.status());
                    boolean hasObjectLock = b.bucketConfig() != null
                        && b.bucketConfig().getObjectLockConfiguration()
                            .map(BucketObjectLockConfiguration::enabled)
                            .orElse(false);
                    if (!enabled && hasObjectLock) {
                        return ServerResponse.status(HttpStatus.CONFLICT)
                            .contentType(MediaType.APPLICATION_XML)
                            .bodyValue(ErrorQuery.from("InvalidBucketState",
                                "An Object Lock configuration is present on this bucket, so the versioning state cannot be changed."));
                    }
                    var updated = enabled ? b.withVersioningEnabled() : b.withVersioningSuspended();
                    return bucketService.updateBucket(updated)
                        .then(ServerResponse.ok().build());
                }))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket} — ListObjects (XML, bounded cursor pagination) */
    public Mono<ServerResponse> listObjectsXml(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var prefix = request.queryParam("prefix").orElse("");
        var marker = request.queryParam("marker").orElse("");
        var delimiter = request.queryParam("delimiter").orElse(null);
        var encodingType = request.queryParam("encoding-type").orElse(null);
        if (encodingType != null && !"url".equals(encodingType)) {
            return listObjectsV2Error("InvalidArgument", "Invalid Encoding Method specified in Request");
        }
        int maxKeys;
        try {
            maxKeys = Integer.parseInt(request.queryParam("max-keys").orElse("1000"));
        } catch (NumberFormatException invalidMaxKeys) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be an integer between 0 and 1000");
        }
        if (maxKeys < 0 || maxKeys > 1_000) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be between 0 and 1000");
        }

        return bucketService.findByName(bucket)
            .flatMap(b -> S3WebSupport.validateDataPlaneAccess(request, b)
                .switchIfEmpty(Mono.defer(() -> {
                    Mono<ListObjectsQuery> queryMono;
                    if (delimiter != null && !delimiter.isEmpty()) {
                        Flux<S3Object> allObjects = maxKeys == 0
                            ? Flux.empty()
                            : objectService.findByBucket(bucket)
                                .filter(o -> !o.key().key().startsWith(S3InternalObjectKeys.PREFIX));
                        queryMono = ListObjectsQuery.pageWithDelimiter(
                            bucket, allObjects, prefix, delimiter, marker, maxKeys, encodingType);
                    } else {
                        Flux<S3Object> candidates = maxKeys == 0
                            ? Flux.empty()
                            : objectService.findByBucketPage(new S3ObjectListingPageQuery(
                                bucket, prefix, marker, maxKeys + 1,
                                List.of(S3InternalObjectKeys.PREFIX)));
                        queryMono = ListObjectsQuery.page(bucket, candidates, prefix, marker, maxKeys, encodingType);
                    }
                    return queryMono
                        .flatMap(result -> S3WebSupport.recordServerAccessLog(
                                b, "REST.GET.BUCKET", request, null, 200, 0L, bucketService, objectService)
                            .then(Mono.defer(() -> {
                                var builder = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
                                if (S3WebSupport.isRequesterCharged(request, b)) {
                                    builder.header("x-amz-request-charged", "requester");
                                }
                                return builder.bodyValue(result);
                            })));
                })))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket}?list-type=2 — ListObjectsV2 */
    public Mono<ServerResponse> listObjectsV2Xml(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var prefix = request.queryParam("prefix").orElse("");
        var delimiter = request.queryParam("delimiter").orElse(null);
        var encodingType = request.queryParam("encoding-type").orElse(null);
        if (encodingType != null && !"url".equals(encodingType)) {
            return listObjectsV2Error("InvalidArgument", "Invalid Encoding Method specified in Request");
        }
        var startAfter = request.queryParam("start-after").orElse(null);
        var continuationToken = request.queryParam("continuation-token").orElse(null);
        int maxKeys;
        try {
            maxKeys = Integer.parseInt(request.queryParam("max-keys").orElse("1000"));
        } catch (NumberFormatException invalidMaxKeys) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be an integer between 0 and 1000");
        }
        if (maxKeys < 0 || maxKeys > 1_000) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be between 0 and 1000");
        }

        String afterKey = startAfter == null ? "" : startAfter;
        if (continuationToken != null) {
            try {
                var cursor = continuationTokenCodec.decode(continuationToken);
                if (!bucket.equals(cursor.bucket()) || !prefix.equals(cursor.prefix())) {
                    return listObjectsV2Error("InvalidToken",
                        "The continuation token does not belong to this bucket and prefix");
                }
                afterKey = cursor.lastKey();
            } catch (IllegalArgumentException invalidToken) {
                return listObjectsV2Error("InvalidToken", "The continuation token provided is incorrect");
            }
        }
        final String pageAfterKey = afterKey;

        return bucketService.findByName(bucket)
            .flatMap(b -> S3WebSupport.validateDataPlaneAccess(request, b)
                .switchIfEmpty(Mono.defer(() -> {
                    Mono<ListObjectsV2Query> queryMono = (delimiter == null || delimiter.isEmpty())
                        ? ListObjectsV2Query.page(bucket,
                            objectService.findByBucketPage(new S3ObjectListingPageQuery(
                                    bucket, prefix, pageAfterKey, maxKeys + 1,
                                    List.of(S3InternalObjectKeys.PREFIX))),
                            prefix, maxKeys, pageAfterKey, continuationToken, startAfter,
                            continuationTokenCodec, encodingType)
                        : ListObjectsV2Query.pageWithDelimiter(bucket,
                            objectService.findByBucket(bucket)
                                .filter(o -> !o.key().key().startsWith(S3InternalObjectKeys.PREFIX)),
                            prefix, delimiter, maxKeys, pageAfterKey, continuationToken, startAfter,
                            continuationTokenCodec, encodingType);
                    return queryMono
                        .flatMap(result -> S3WebSupport.recordServerAccessLog(
                                b, "REST.GET.BUCKET", request, null, 200, 0L, bucketService, objectService)
                            .then(Mono.defer(() -> {
                                var builder = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
                                if (S3WebSupport.isRequesterCharged(request, b)) {
                                    builder.header("x-amz-request-charged", "requester");
                                }
                                return builder.bodyValue(result);
                            })));
                })))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    private Mono<ServerResponse> listObjectsV2Error(String code, String message) {
        return ServerResponse.status(HttpStatus.BAD_REQUEST)
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(ErrorQuery.from(code, message));
    }

    /** GET /{bucket}?versions — ListObjectVersions (bounded cursor pagination) */
    public Mono<ServerResponse> listObjectVersions(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var prefix = request.queryParam("prefix").orElse("");
        var keyMarker = request.queryParam("key-marker").orElse("");
        var versionIdMarker = request.queryParam("version-id-marker").orElse("");
        if (!versionIdMarker.isEmpty() && keyMarker.isEmpty()) {
            return listObjectsV2Error("InvalidArgument",
                "A version-id marker cannot be specified without a key marker.");
        }
        int maxKeys;
        try {
            maxKeys = Integer.parseInt(request.queryParam("max-keys").orElse("1000"));
        } catch (NumberFormatException invalidMaxKeys) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be an integer between 0 and 1000");
        }
        if (maxKeys < 0 || maxKeys > 1_000) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be between 0 and 1000");
        }

        return bucketService.findByName(bucket)
            .flatMap(b -> S3WebSupport.validateDataPlaneAccess(request, b)
                .switchIfEmpty(Mono.defer(() -> objectService.listObjectVersionsPage(
                        new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery(
                            bucket, prefix, keyMarker, versionIdMarker, maxKeys,
                            List.of(S3InternalObjectKeys.PREFIX)))
                    .map(page -> ListVersionsQuery.fromPage(
                        bucket, prefix, keyMarker, versionIdMarker, maxKeys, page))
                    .flatMap(result -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(result)))))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /?directory-buckets — ListDirectoryBuckets (returns only S3 Express directory buckets) */
    public Mono<ServerResponse> listDirectoryBuckets(ServerRequest request) {
        return bucketService.findAllBuckets()
            .filter(Bucket::directoryBucket)
            .map(b -> new ListDirectoryBucketsQuery.BucketEntry(
                b.name(), b.id().value(), java.time.Instant.now().toString()))
            .collectList()
            .flatMap(entries -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new ListDirectoryBucketsQuery(entries)));
    }

    private Flux<S3Object> visibleObjects(String bucket) {
        return objectService.findByBucket(bucket)
            .filter(object -> !S3InternalObjectKeys.isInternal(object.key()));
    }

    /** DELETE /{bucket} — DeleteBucket; S3 permits deletion only when no object references remain. */
    public Mono<ServerResponse> deleteBucket(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(b -> objectService.hasObjectsInBucket(bucket)
                .flatMap(nonEmpty -> nonEmpty
                    ? ServerResponse.status(HttpStatus.CONFLICT)
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(ErrorQuery.from("BucketNotEmpty", "The bucket you tried to delete is not empty"))
                    : bucketService.deleteBucket(b)
                        .then(ServerResponse.noContent().build())))
            .switchIfEmpty(ServerResponse.notFound().build());
    }

    /**
     * GET /{bucket}?search — Indexed secondary metadata search over object tags, content-type,
     * storage-class, size range, and modified timestamp without full ListObjectsV2 scanning.
     */
    public Mono<ServerResponse> searchObjectsMetadata(ServerRequest request) {
        String bucket = request.pathVariable("bucket");
        int maxKeys;
        try {
            maxKeys = Integer.parseInt(request.queryParam("max-keys").orElse("100"));
        } catch (NumberFormatException ex) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be an integer between 1 and 1000");
        }
        if (maxKeys < 1 || maxKeys > 1000) {
            return listObjectsV2Error("InvalidArgument", "max-keys must be between 1 and 1000");
        }
        java.util.OptionalLong minSize;
        java.util.OptionalLong maxSize;
        java.util.OptionalLong modifiedAfter;
        java.util.OptionalLong modifiedBefore;
        try {
            minSize = parseOptionalLong(request, "min-size");
            maxSize = parseOptionalLong(request, "max-size");
            modifiedAfter = parseOptionalLong(request, "modified-after");
            modifiedBefore = parseOptionalLong(request, "modified-before");
        } catch (NumberFormatException ex) {
            return listObjectsV2Error("InvalidArgument", "Numeric search bounds must be valid integers");
        }
        var searchQuery = new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchQuery(
            bucket,
            request.queryParam("prefix"),
            request.queryParam("tag-key"),
            request.queryParam("tag-value"),
            request.queryParam("content-type"),
            request.queryParam("storage-class"),
            minSize,
            maxSize,
            modifiedAfter,
            modifiedBefore,
            maxKeys);

        return bucketService.findByName(bucket)
            .flatMap(b -> S3WebSupport.validateDataPlaneAccess(request, b)
                .switchIfEmpty(Mono.defer(() -> objectService.searchObjects(searchQuery)
                    .flatMap(result -> {
                        var items = result.objects().stream()
                            .map(obj -> {
                                var item = new java.util.LinkedHashMap<String, Object>();
                                item.put("key", obj.key().key());
                                item.put("size", obj.size());
                                item.put("etag", obj.etag());
                                item.put("storageClass", obj.storageClass() == null ? "STANDARD" : obj.storageClass());
                                item.put("lastModified", obj.createdAt() == null ? "" : obj.createdAt().toInstant().toString());
                                item.put("contentType", obj.userMetadata().getOrDefault(
                                    "x-magrathea-internal-content-type",
                                    obj.userMetadata().getOrDefault(
                                        "content-type",
                                        obj.userMetadata().getOrDefault("Content-Type", "application/octet-stream"))));
                                item.put("tags", obj.objectTags());
                                return item;
                            })
                            .toList();
                        var payload = new java.util.LinkedHashMap<String, Object>();
                        payload.put("bucket", bucket);
                        payload.put("count", items.size());
                        payload.put("truncated", result.truncated());
                        payload.put("drivingIndex", result.drivingIndex());
                        payload.put("indexEntriesExamined", result.indexEntriesExamined());
                        payload.put("durationMicros", result.durationMicros());
                        payload.put("items", items);
                        return ServerResponse.ok()
                            .contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(payload);
                    }))))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    private static java.util.OptionalLong parseOptionalLong(ServerRequest request, String param) {
        var opt = request.queryParam(param).map(String::trim).filter(s -> !s.isEmpty());
        return opt.map(s -> java.util.OptionalLong.of(Long.parseLong(s)))
            .orElseGet(java.util.OptionalLong::empty);
    }
}
