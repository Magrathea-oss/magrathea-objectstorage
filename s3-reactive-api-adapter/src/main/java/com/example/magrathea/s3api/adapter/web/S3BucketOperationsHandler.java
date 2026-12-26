package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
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
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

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

    /** GET / — ListBuckets (XML) */
    public Mono<ServerResponse> listBucketsXml(ServerRequest request) {
        return ListAllMyBucketsResultQuery.from(bucketService.findAllBuckets())
            .flatMap(result -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(result));
    }

    /** GET / — ListBuckets (JSON, test convenience only) */
    public Mono<ServerResponse> listBucketsJson(ServerRequest request) {
        return ListAllMyBucketsResultQuery.from(bucketService.findAllBuckets())
            .flatMap(result -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(result));
    }

    /** PUT /{bucket} — CreateBucket */
    public Mono<ServerResponse> createBucket(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        return bucketService.findByName(bucketName)
            .flatMap(existing -> ServerResponse.status(HttpStatus.CONFLICT)
                .bodyValue(ErrorQuery.from("BucketAlreadyExists", bucketName)))
            .switchIfEmpty(Mono.defer(() -> {
                // TODO: bucket name validation postponed
                var bucketId = Bucket.Id.generate();
                var bucket = Bucket.create(bucketId, bucketName, Region.US_EAST_1, StorageClass.STANDARD);
                return bucketService.createBucket(bucket)
                    .then(ServerResponse.ok()
                        .header("Location", "/" + bucketName)
                        .build());
            }));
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
                    var updated = enabled ? b.withVersioningEnabled() : b.withVersioningSuspended();
                    return bucketService.updateBucket(updated)
                        .then(ServerResponse.ok().build());
                }))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket} — ListObjects (XML) */
    public Mono<ServerResponse> listObjectsXml(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(b -> {
                // TODO: runtime validation (CORS, request payment, public access block) postponed
                return ListObjectsQuery.from(bucket, visibleObjects(bucket))
                    .flatMap(result -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(result));
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket}?list-type=2 — ListObjectsV2 */
    public Mono<ServerResponse> listObjectsV2Xml(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var prefix = request.queryParam("prefix").orElse("");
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
            .flatMap(b -> ListObjectsV2Query.page(bucket,
                    objectService.findByBucketPage(new S3ObjectListingPageQuery(
                            bucket, prefix, pageAfterKey, maxKeys + 1,
                            List.of(S3InternalObjectKeys.PREFIX))),
                    prefix, maxKeys, pageAfterKey, continuationToken, startAfter,
                    continuationTokenCodec)
                .flatMap(result -> ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(result)))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    private Mono<ServerResponse> listObjectsV2Error(String code, String message) {
        return ServerResponse.status(HttpStatus.BAD_REQUEST)
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(ErrorQuery.from(code, message));
    }

    /** GET /{bucket}?versions — ListObjectVersions */
    public Mono<ServerResponse> listObjectVersions(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var prefix = request.queryParam("prefix").orElse("");
        return bucketService.findByName(bucket)
            .flatMap(b -> ListVersionsQuery.fromEntries(
                    bucket,
                    prefix,
                    objectService.listObjectVersions(bucket, prefix)
                        .filter(entry -> !S3InternalObjectKeys.isInternal(entry.key())))
                .flatMap(result -> ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(result)))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /?directory-buckets — ListDirectoryBuckets */
    public Mono<ServerResponse> listDirectoryBuckets(ServerRequest request) {
        return bucketService.findAllBuckets()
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
}
