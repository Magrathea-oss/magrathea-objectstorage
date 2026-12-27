package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.valueobject.BucketTaggingConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.s3api.dto.command.TaggingCommand;
import com.example.magrathea.s3api.dto.query.AccessControlPolicyQuery;
import com.example.magrathea.s3api.dto.query.ErrorQuery;
import com.example.magrathea.s3api.dto.query.TaggingQuery;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Bucket metadata-context S3 operations: ACL and tagging.
 * Minimal handler — extracts HTTP headers, delegates to service, converts response.
 * Handler-local state removed (postponed → repository).
 * Uses Jackson XML codec for request body deserialization.
 */
public class S3BucketMetadataHandler {

    private static final String BUCKET_ACL_SENTINEL_KEY = "__magrathea_bucket_acl__";

    private final ReactiveBucketService bucketService;
    private final S3ObjectAclStore aclStore;

    public S3BucketMetadataHandler(ReactiveBucketService bucketService) {
        this(bucketService, null);
    }

    public S3BucketMetadataHandler(ReactiveBucketService bucketService, S3ObjectAclStore aclStore) {
        this.bucketService = bucketService;
        this.aclStore = aclStore;
    }

    /** GET /{bucket}?acl — GetBucketAcl */
    public Mono<ServerResponse> getBucketAcl(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(b -> {
                if (aclStore == null || S3WebSupport.isBucketOwnerEnforced(b)) {
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(AccessControlPolicyQuery.canned("private"));
                }
                var storedOpt = aclStore.find(bucket, BUCKET_ACL_SENTINEL_KEY);
                if (storedOpt.isEmpty()) {
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(AccessControlPolicyQuery.canned("private"));
                }
                var stored = storedOpt.get();
                if (S3WebSupport.shouldIgnorePublicAcls(b)
                        && S3WebSupport.isPublicGranteeValue(stored.grantee())) {
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(AccessControlPolicyQuery.canned("private"));
                }
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(AccessControlPolicyQuery.grant(stored.permission(), stored.grantee()));
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** PUT /{bucket}?acl — PutBucketAcl */
    public Mono<ServerResponse> putBucketAcl(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(b -> request.bodyToMono(String.class)
                .defaultIfEmpty("")
                .flatMap(bodyXml -> S3WebSupport.validateAclMutation(b, request, bodyXml)
                    .switchIfEmpty(Mono.defer(() -> {
                        if (aclStore != null) {
                            var acl = request.headers().firstHeader("x-amz-acl");
                            var grantFull = request.headers().firstHeader("x-amz-grant-full-control");
                            var grantRead = request.headers().firstHeader("x-amz-grant-read");
                            String permission = grantFull != null && !grantFull.isBlank() ? "FULL_CONTROL"
                                : (grantRead != null && !grantRead.isBlank() ? "READ"
                                : ("public-read".equals(acl) || "authenticated-read".equals(acl) ? "READ" : "FULL_CONTROL"));
                            String grantee = grantFull != null && !grantFull.isBlank() ? grantFull
                                : (grantRead != null && !grantRead.isBlank() ? grantRead
                                : (acl != null && !acl.isBlank() ? acl : "owner"));
                            aclStore.save(bucket, BUCKET_ACL_SENTINEL_KEY, permission, grantee);
                        }
                        return ServerResponse.ok().build();
                    }))))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket}?tagging — GetBucketTagging */
    public Mono<ServerResponse> getBucketTagging(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(b -> {
                var tagging = b.bucketConfig() == null
                    ? null : b.bucketConfig().getBucketTaggingConfiguration().orElse(null);
                var tags = tagging == null ? Map.<String, String>of() : tagging.tags();
                if (tags.isEmpty()) {
                    return S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                        "NoSuchTagSet", "The TagSet does not exist");
                }
                var tagEntries = tags.entrySet().stream()
                    .map(entry -> new TaggingQuery.TagEntry(entry.getKey(), entry.getValue()))
                    .toList();
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(new TaggingQuery(new TaggingQuery.TagSet(tagEntries)));
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** PUT /{bucket}?tagging — PutBucketTagging */
    public Mono<ServerResponse> putBucketTagging(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(existing -> readBucketTagging(request)
                .flatMap(tagging -> bucketService.updateBucket(existing.withBucketTaggingConfiguration(tagging)))
                .then(ServerResponse.ok().build())
                .onErrorResume(InvalidBucketTaggingRequestException.class, error ->
                    ServerResponse.badRequest()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(ErrorQuery.from("InvalidTag", "The bucket tagging XML is invalid"))))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** DELETE /{bucket}?tagging — DeleteBucketTagging */
    public Mono<ServerResponse> deleteBucketTagging(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        return bucketService.findByName(bucket)
            .flatMap(existing -> bucketService.updateBucket(existing.withBucketTaggingConfigurationDeleted())
                .then(ServerResponse.noContent().build()))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    private static Mono<BucketTaggingConfiguration> readBucketTagging(ServerRequest request) {
        return asXmlRequest(request).bodyToMono(TaggingCommand.class)
            .defaultIfEmpty(new TaggingCommand(new TaggingCommand.TagSet(List.of())))
            .map(S3BucketMetadataHandler::toBucketTaggingConfiguration)
            .onErrorMap(error -> new InvalidBucketTaggingRequestException(error));
    }

    private static BucketTaggingConfiguration toBucketTaggingConfiguration(TaggingCommand command) {
        Map<String, String> tags = new LinkedHashMap<>();
        if (command.tagSet() != null && command.tagSet().tags() != null) {
            for (var tag : command.tagSet().tags()) {
                if (tag == null || tag.key() == null || tag.value() == null || tag.key().isBlank()) {
                    throw new IllegalArgumentException("Bucket tag keys and values must be present");
                }
                if (tags.putIfAbsent(tag.key(), tag.value()) != null) {
                    throw new IllegalArgumentException("Bucket tag keys must be unique");
                }
            }
        }
        return new BucketTaggingConfiguration(tags);
    }

    private static ServerRequest asXmlRequest(ServerRequest request) {
        var contentType = request.headers().contentType();
        if (contentType.isEmpty()
                || contentType.filter(MediaType.APPLICATION_XML::isCompatibleWith).isEmpty()) {
            return ServerRequest.from(request)
                .headers(headers -> headers.setContentType(MediaType.APPLICATION_XML))
                .body(request.exchange().getRequest().getBody())
                .build();
        }
        return request;
    }

    private static final class InvalidBucketTaggingRequestException extends RuntimeException {
        private InvalidBucketTaggingRequestException(Throwable cause) {
            super(cause);
        }
    }
}
