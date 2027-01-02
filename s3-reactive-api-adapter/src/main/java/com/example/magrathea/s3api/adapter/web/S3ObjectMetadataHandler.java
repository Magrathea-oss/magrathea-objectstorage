package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectTaggingConfiguration;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.NoSuchVersionException;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor;
import com.example.magrathea.s3api.dto.command.LegalHoldCommand;
import com.example.magrathea.s3api.dto.command.RetentionCommand;
import com.example.magrathea.s3api.dto.command.TaggingCommand;
import com.example.magrathea.s3api.dto.query.AccessControlPolicyQuery;
import com.example.magrathea.s3api.dto.query.BucketEncryptionQuery;
import com.example.magrathea.s3api.dto.query.ErrorQuery;
import com.example.magrathea.s3api.dto.query.GetObjectAttributesQuery;
import com.example.magrathea.s3api.dto.query.LegalHoldQuery;
import com.example.magrathea.s3api.dto.query.ObjectLockConfigurationQuery;
import com.example.magrathea.s3api.dto.query.ObjectRestoreQuery;
import com.example.magrathea.s3api.dto.query.RetentionQuery;
import com.example.magrathea.s3api.dto.query.TaggingQuery;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Object metadata-context S3 operations: ACL, tagging, object attributes, and encryption.
 * Minimal handler — extracts HTTP headers, delegates to service, converts response.
 * Handler-local state removed (postponed → repository).
 * Uses Jackson XML codec for request body deserialization.
 */
public class S3ObjectMetadataHandler {

    private final ReactiveObjectService objectService;
    private final S3ObjectAclStore objectAclStore;
    private final ReactiveBucketService bucketService;

    public S3ObjectMetadataHandler(ReactiveObjectService objectService, S3ObjectAclStore objectAclStore) {
        this(objectService, objectAclStore, null);
    }

    public S3ObjectMetadataHandler(ReactiveObjectService objectService,
                                   S3ObjectAclStore objectAclStore,
                                   ReactiveBucketService bucketService) {
        this.objectService = objectService;
        this.objectAclStore = objectAclStore;
        this.bucketService = bucketService;
    }

    private Mono<java.util.Optional<Bucket>> findBucketOptional(String bucketName) {
        if (bucketService == null) {
            return Mono.just(java.util.Optional.empty());
        }
        return bucketService.findByName(bucketName)
            .map(java.util.Optional::of)
            .defaultIfEmpty(java.util.Optional.empty());
    }

    /** GET /{bucket}/{key}?acl — GetObjectAcl */
    public Mono<ServerResponse> getObjectAcl(ServerRequest request) {
        var bucketName = S3AclSupport.normalizeTenantedBucketName(request.pathVariable("bucket"));
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        return findBucketOptional(bucketName)
            .flatMap(bucketOpt -> {
                var bucket = bucketOpt.orElse(null);
                S3AclSupport.CanonicalIdentity bucketOwner = resolveBucketOwnerIdentity(bucketName);
                if (versionIdOpt.isPresent()) {
                    String versionId = versionIdOpt.get();
                    return objectService.getObjectVersion(ObjectKey.of(bucketName, key), versionId)
                        .flatMap(ver -> {
                            if (ver.deleteMarker()) {
                                return deleteMarkerMethodNotAllowed(ver.versionId());
                            }
                            S3AclSupport.AclPolicy policy = S3WebSupport.isBucketOwnerEnforced(bucket)
                                ? S3AclSupport.defaultPrivate(bucketOwner)
                                : objectAclStore.findAclPolicy(bucketName, key + "#ver#" + versionId)
                                    .or(() -> objectAclStore.findAclPolicy(bucketName, key))
                                    .orElseGet(() -> S3AclSupport.defaultPrivate(bucketOwner));
                            return ServerResponse.ok()
                                .header("x-amz-version-id", versionId)
                                .contentType(MediaType.APPLICATION_XML)
                                .bodyValue(S3AclSupport.toXml(policy, S3WebSupport.shouldIgnorePublicAcls(bucket)));
                        })
                        .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                            "The specified version does not exist."));
                }
                return objectService.getObject(ObjectKey.of(bucketName, key))
                    .flatMap(obj -> {
                        S3AclSupport.AclPolicy policy = S3WebSupport.isBucketOwnerEnforced(bucket)
                            ? S3AclSupport.defaultPrivate(bucketOwner)
                            : objectAclStore.findAclPolicy(bucketName, key)
                                .orElseGet(() -> S3AclSupport.defaultPrivate(bucketOwner));
                        return ServerResponse.ok()
                            .contentType(MediaType.APPLICATION_XML)
                            .bodyValue(S3AclSupport.toXml(policy, S3WebSupport.shouldIgnorePublicAcls(bucket)));
                    })
                    .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"));
            });
    }

    /** PUT /{bucket}/{key}?acl — PutObjectAcl */
    public Mono<ServerResponse> putObjectAcl(ServerRequest request) {
        var bucketName = S3AclSupport.normalizeTenantedBucketName(request.pathVariable("bucket"));
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        if (!S3WebSupport.isValidCannedAcl(rawAcl)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid x-amz-acl header value");
        }
        boolean strict = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        return findBucketOptional(bucketName)
            .flatMap(bucketOpt -> request.bodyToMono(String.class)
                .defaultIfEmpty("")
                .flatMap(bodyXml -> S3WebSupport.validateAclMutation(bucketOpt.orElse(null), request, bodyXml)
                    .switchIfEmpty(Mono.defer(() -> {
                        var bucket = bucketOpt.orElse(null);
                        S3AclSupport.CanonicalIdentity bucketOwner = resolveBucketOwnerIdentity(bucketName);
                        if (versionIdOpt.isPresent()) {
                            String versionId = versionIdOpt.get();
                            return objectService.getObjectVersion(ObjectKey.of(bucketName, key), versionId)
                                .flatMap(ver -> {
                                    if (ver.deleteMarker()) {
                                        return deleteMarkerMethodNotAllowed(ver.versionId());
                                    }
                                    return saveParsedObjectAcl(bucket, bucketName, key, versionId,
                                        ver.latest(), bucketOwner, request, rawAcl, bodyXml, strict);
                                })
                                .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                    "The specified version does not exist."));
                        }
                        return objectService.getObject(ObjectKey.of(bucketName, key))
                            .flatMap(obj -> objectService.listObjectVersions(bucketName, key)
                                .filter(v -> v.key().key().equals(key) && v.latest() && !v.deleteMarker())
                                .next()
                                .map(com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry::versionId)
                                .defaultIfEmpty("")
                                .flatMap(latestVerId -> saveParsedObjectAcl(bucket, bucketName, key,
                                    latestVerId.isEmpty() ? null : latestVerId,
                                    true, bucketOwner, request, rawAcl, bodyXml, strict)))
                            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"));
                    }))));
    }

    private Mono<ServerResponse> saveParsedObjectAcl(
            Bucket bucket, String bucketName, String key, String versionId, boolean isLatest,
            S3AclSupport.CanonicalIdentity bucketOwner, ServerRequest request,
            String rawAcl, String bodyXml, boolean strict) {
        String storageKey = (versionId != null && !versionId.isBlank() && !"null".equals(versionId))
            ? key + "#ver#" + versionId : key;
        S3AclSupport.CanonicalIdentity existingOwner = objectAclStore.findAclPolicy(bucketName, storageKey)
            .or(() -> objectAclStore.findAclPolicy(bucketName, key))
            .map(S3AclSupport.AclPolicy::owner)
            .orElse(bucketOwner);
        S3AclSupport.AclPolicy policy;
        try {
            if (bodyXml != null && !bodyXml.isBlank()) {
                policy = S3AclSupport.fromXml(bodyXml, existingOwner, strict);
            } else if (S3AclSupport.hasGrantHeaders(request)) {
                policy = S3AclSupport.fromGrantHeaders(request, existingOwner, strict);
            } else {
                policy = S3AclSupport.fromCannedAcl(rawAcl, existingOwner, bucketOwner, false);
            }
        } catch (S3AclSupport.InvalidAclException ex) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, ex.errorCode(), ex.getMessage());
        }
        var pab = bucket != null && bucket.bucketConfig() != null
            ? bucket.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
        if (pab != null && pab.blockPublicAcls() && S3AclSupport.hasPublicGrant(policy)) {
            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "Public ACLs are blocked by PublicAccessBlock");
        }
        if (versionId != null && !versionId.isBlank() && !"null".equals(versionId)) {
            objectAclStore.saveAclPolicy(bucketName, key + "#ver#" + versionId, policy);
        }
        if (isLatest) {
            objectAclStore.saveAclPolicy(bucketName, key, policy);
        }
        var resp = ServerResponse.ok();
        if (versionId != null && !versionId.isBlank() && !"null".equals(versionId)) {
            resp.header("x-amz-version-id", versionId);
        }
        return resp.build();
    }

    private S3AclSupport.CanonicalIdentity resolveBucketOwnerIdentity(String bucketName) {
        if (objectAclStore == null) {
            return S3AclSupport.MAIN_IDENTITY;
        }
        return objectAclStore.findBucketOwner(bucketName)
            .map(S3AclSupport::identityForPrincipal)
            .orElse(S3AclSupport.MAIN_IDENTITY);
    }

    private static String permissionForCannedAcl(String acl) {
        return switch (acl == null ? "private" : acl) {
            case "public-read" -> "READ";
            case "public-write" -> "WRITE";
            case "public-read-write" -> "FULL_CONTROL";
            case "authenticated-read" -> "READ";
            default -> "READ";
        };
    }

    /** GET /{bucket}/{key}?tagging — GetObjectTagging */
    public Mono<ServerResponse> getObjectTagging(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        if (versionIdOpt.isPresent()) {
            String versionId = versionIdOpt.get();
            return objectService.getObjectVersionTags(objectKey, versionId)
                .flatMap(existingTags -> {
                    var tagEntries = existingTags.entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .map(e -> new TaggingQuery.TagEntry(e.getKey(), e.getValue()))
                        .toList();
                    return ServerResponse.ok()
                        .header("x-amz-version-id", versionId)
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(new TaggingQuery(new TaggingQuery.TagSet(tagEntries)));
                })
                .onErrorResume(DeleteMarkerMethodNotAllowedException.class, e ->
                    deleteMarkerMethodNotAllowed(e.versionId()))
                .onErrorResume(NoSuchVersionException.class, e ->
                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                        "The specified version does not exist."))
                .onErrorResume(BucketNotFoundException.class, e ->
                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
        }
        return objectService.getObject(objectKey)
            .flatMap(obj -> {
                var existingTags = obj.objectTags();
                var tagEntries = existingTags.entrySet().stream()
                    .sorted(Map.Entry.comparingByKey())
                    .map(e -> new TaggingQuery.TagEntry(e.getKey(), e.getValue()))
                    .toList();
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(new TaggingQuery(new TaggingQuery.TagSet(tagEntries)));
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchKey", "Object not found")))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    /** PUT /{bucket}/{key}?tagging — PutObjectTagging */
    public Mono<ServerResponse> putObjectTagging(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        if (versionIdOpt.isPresent()) {
            String versionId = versionIdOpt.get();
            return readObjectTagging(xmlRequest)
                .flatMap(configuration -> objectService.updateObjectVersionTags(
                        objectKey, versionId, configuration.tags())
                    .flatMap(resolvedVersionId -> ServerResponse.ok()
                        .header("x-amz-version-id", resolvedVersionId)
                        .build()))
                .onErrorResume(InvalidObjectTaggingRequestException.class, error ->
                    S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidTag",
                        "The object tagging request is invalid"))
                .onErrorResume(MalformedObjectTaggingXmlException.class, error ->
                    S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                        "The XML you provided was not well-formed or did not validate against our published schema"))
                .onErrorResume(DeleteMarkerMethodNotAllowedException.class, e ->
                    deleteMarkerMethodNotAllowed(e.versionId()))
                .onErrorResume(NoSuchVersionException.class, e ->
                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                        "The specified version does not exist."))
                .onErrorResume(BucketNotFoundException.class, e ->
                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
        }
        return objectService.getObject(objectKey)
            .flatMap(obj -> {
                if (!(obj instanceof ActiveS3Object)) {
                    return ServerResponse.status(HttpStatus.CONFLICT)
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(ErrorQuery.from("InvalidObjectState",
                            "Object is not in an active state"));
                }
                return readObjectTagging(xmlRequest)
                    .flatMap(configuration -> objectService.updateObjectTags(
                            objectKey, configuration.tags())
                        .then(bucketService != null
                            ? bucketService.findByName(bucketName)
                                .flatMap(b -> S3LocalRuntimeSideEffects.recordObjectMutation(
                                    b, "s3:ObjectTagging:Put", "TAGGING_PUT", key, null,
                                    obj.size(), obj.etag(), obj.storageClass(), bucketService, objectService))
                            : Mono.empty())
                        .then(ServerResponse.ok().build()))
                    .onErrorResume(InvalidObjectTaggingRequestException.class, error ->
                        S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidTag",
                            "The object tagging request is invalid"))
                    .onErrorResume(MalformedObjectTaggingXmlException.class, error ->
                        S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                            "The XML you provided was not well-formed or did not validate against our published schema"));
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchKey", "Object not found")))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    /** DELETE /{bucket}/{key}?tagging — DeleteObjectTagging */
    public Mono<ServerResponse> deleteObjectTagging(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        if (versionIdOpt.isPresent()) {
            String versionId = versionIdOpt.get();
            return objectService.updateObjectVersionTags(objectKey, versionId, Map.of())
                .flatMap(resolvedVersionId -> ServerResponse.noContent()
                    .header("x-amz-version-id", resolvedVersionId)
                    .build())
                .onErrorResume(DeleteMarkerMethodNotAllowedException.class, e ->
                    deleteMarkerMethodNotAllowed(e.versionId()))
                .onErrorResume(NoSuchVersionException.class, e ->
                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                        "The specified version does not exist."))
                .onErrorResume(BucketNotFoundException.class, e ->
                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
        }
        return objectService.getObject(objectKey)
            .flatMap(obj -> objectService.updateObjectTags(objectKey, Map.of())
                .then(bucketService != null
                    ? bucketService.findByName(bucketName)
                        .flatMap(b -> S3LocalRuntimeSideEffects.recordObjectMutation(
                            b, "s3:ObjectTagging:Delete", "TAGGING_DELETE", key, null,
                            obj.size(), obj.etag(), obj.storageClass(), bucketService, objectService))
                    : Mono.empty())
                .then(ServerResponse.noContent().build()))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchKey", "Object not found")))
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    private static Mono<ServerResponse> deleteMarkerMethodNotAllowed(String versionId) {
        var builder = ServerResponse.status(HttpStatus.METHOD_NOT_ALLOWED)
            .header("x-amz-delete-marker", "true")
            .contentType(MediaType.APPLICATION_XML);
        if (versionId != null && !versionId.isBlank()) {
            builder.header("x-amz-version-id", versionId);
        }
        return builder.bodyValue(ErrorQuery.from("MethodNotAllowed",
            "The specified method is not allowed against this resource."));
    }

    private static Mono<ObjectTaggingConfiguration> readObjectTagging(ServerRequest request) {
        return request.bodyToMono(String.class)
            .switchIfEmpty(Mono.error(new MalformedObjectTaggingXmlException(
                new IllegalArgumentException("Object tagging XML is required"))))
            .map(xml -> {
                if (xml.isBlank()) {
                    throw new MalformedObjectTaggingXmlException(
                        new IllegalArgumentException("Object tagging XML is required"));
                }
                Map<String, String> tags;
                try {
                    tags = S3BucketMetadataHandler.parseStrictTaggingXml(xml);
                } catch (RuntimeException ex) {
                    if (ex.getClass().getSimpleName().contains("Invalid")) {
                        throw new InvalidObjectTaggingRequestException(ex.getMessage(), ex);
                    }
                    throw new MalformedObjectTaggingXmlException(ex);
                }
                try {
                    return new ObjectTaggingConfiguration(tags);
                } catch (IllegalArgumentException invalidTags) {
                    throw new InvalidObjectTaggingRequestException(invalidTags.getMessage(), invalidTags);
                }
            });
    }

    private static ObjectTaggingConfiguration toObjectTaggingConfiguration(TaggingCommand command) {
        if (command == null || command.tagSet() == null) {
            throw new MalformedObjectTaggingXmlException(
                new IllegalArgumentException("Object tagging XML must contain a TagSet"));
        }
        var tags = new LinkedHashMap<String, String>();
        if (command.tagSet().tags() != null) {
            var submittedTags = command.tagSet().tags();
            for (var tag : submittedTags) {
                if (tag == null || tag.key() == null || tag.value() == null || tag.key().isBlank()) {
                    throw new InvalidObjectTaggingRequestException("Object tag keys and values must be present");
                }
                if (tags.putIfAbsent(tag.key(), tag.value()) != null) {
                    throw new InvalidObjectTaggingRequestException("Object tag keys must be unique");
                }
            }
        }
        try {
            return new ObjectTaggingConfiguration(tags);
        } catch (IllegalArgumentException invalidTags) {
            throw new InvalidObjectTaggingRequestException(invalidTags.getMessage(), invalidTags);
        }
    }

    private static final class MalformedObjectTaggingXmlException extends RuntimeException {
        private MalformedObjectTaggingXmlException(Throwable cause) {
            super(cause);
        }
    }

    private static final class InvalidObjectTaggingRequestException extends RuntimeException {
        private InvalidObjectTaggingRequestException(String message) {
            super(message);
        }

        private InvalidObjectTaggingRequestException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** GET /{bucket}/{key}?attributes — GetObjectAttributes */
    public Mono<ServerResponse> getObjectAttributes(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        String attrsHeader = request.headers().firstHeader("x-amz-object-attributes");
        java.util.Set<String> requestedAttrs = new java.util.LinkedHashSet<>();
        if (attrsHeader != null && !attrsHeader.isBlank()) {
            for (String token : attrsHeader.split(",")) {
                String trimmed = token.trim();
                if (!trimmed.isEmpty()) {
                    requestedAttrs.add(trimmed);
                }
            }
        }
        int maxParts = 1000;
        String maxPartsRaw = request.headers().firstHeader("x-amz-max-parts");
        if (maxPartsRaw != null && !maxPartsRaw.isBlank()) {
            try {
                maxParts = Integer.parseInt(maxPartsRaw.trim());
            } catch (NumberFormatException ex) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid x-amz-max-parts");
            }
        }
        int partNumberMarker = 0;
        String markerRaw = request.headers().firstHeader("x-amz-part-number-marker");
        if (markerRaw != null && !markerRaw.isBlank()) {
            try {
                partNumberMarker = Integer.parseInt(markerRaw.trim());
            } catch (NumberFormatException ex) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid x-amz-part-number-marker");
            }
        }
        final int finalMaxParts = maxParts;
        final int finalMarker = partNumberMarker;
        boolean unquoteEtag = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        if (versionIdOpt.isPresent()) {
            String reqVersionId = versionIdOpt.get();
            return objectService.getObjectVersion(ObjectKey.of(bucketName, key), reqVersionId)
                .flatMap(ver -> {
                    if (ver.deleteMarker()) {
                        return deleteMarkerMethodNotAllowed(ver.versionId());
                    }
                    var ssecAccess = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                        .checkReadAccess(request, ver.userMetadata());
                    if (!ssecAccess.allowed()) {
                        return S3WebSupport.xmlError(ssecAccess.status(), ssecAccess.errorCode(), ssecAccess.message());
                    }
                    var syntheticObj = com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object.restoreActive(
                            ver.key(),
                            ver.storageClass() != null ? ver.storageClass() : "STANDARD",
                            ver.userMetadata(),
                            null,
                            com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum.of(java.util.Set.of()),
                            ver.size(),
                            ver.lastModified(),
                            java.util.List.of())
                        .withEtag(ver.etag())
                        .withObjectTags(ver.objectTags());
                    return ServerResponse.ok()
                        .header("x-amz-version-id", ver.versionId())
                        .headers(h -> h.setLastModified(ver.lastModified() != null ? ver.lastModified().toInstant() : java.time.Instant.EPOCH))
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(GetObjectAttributesQuery.from(syntheticObj, requestedAttrs, finalMaxParts, finalMarker, unquoteEtag));
                })
                .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                    "The specified version does not exist."))
                .onErrorResume(BucketNotFoundException.class,
                    e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
        }
        return findBucketOptional(bucketName)
            .flatMap(bucketOpt -> objectService.getObject(ObjectKey.of(bucketName, key))
                .flatMap(obj -> {
                    var ssecAccess = com.example.magrathea.s3api.security.S3CustomerEncryptionSupport
                        .checkReadAccess(request, obj.userMetadata());
                    if (!ssecAccess.allowed()) {
                        return S3WebSupport.xmlError(ssecAccess.status(), ssecAccess.errorCode(), ssecAccess.message());
                    }
                    var bucket = bucketOpt.orElse(null);
                    boolean versionedBucket = bucket != null && (bucket.versioningEnabled()
                        || (objectAclStore != null && objectAclStore.isVersioningConfigured(bucketName)));
                    Mono<String> verIdMono = versionedBucket
                        ? objectService.listObjectVersions(bucketName, key)
                            .filter(v -> v.key().key().equals(key) && v.latest() && !v.deleteMarker())
                            .next()
                            .map(com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry::versionId)
                            .defaultIfEmpty("")
                        : Mono.just("");
                    return verIdMono.flatMap(resolvedVerId -> {
                        var builder = ServerResponse.ok()
                            .headers(h -> h.setLastModified(obj.createdAt() != null ? obj.createdAt().toInstant() : java.time.Instant.EPOCH))
                            .contentType(MediaType.APPLICATION_XML);
                        if (!resolvedVerId.isEmpty()) {
                            builder.header("x-amz-version-id", resolvedVerId);
                        }
                        return builder.bodyValue(GetObjectAttributesQuery.from(obj, requestedAttrs, finalMaxParts, finalMarker, unquoteEtag));
                    });
                })
                .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found"))
                .onErrorResume(BucketNotFoundException.class,
                    e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket}/{key}?encryption — GetObjectEncryption */
    public Mono<ServerResponse> getObjectEncryption(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        return objectService.getObjectEncryption(bucketName, ObjectKey.of(bucketName, key))
            .flatMap(encryption -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new BucketEncryptionQuery("object-encryption", encryption.algorithm().name(),
                    encryption.keyReference() != null ? encryption.keyReference().keyId() : null)))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchEncryptionConfiguration",
                    "The encryption configuration does not exist")));
    }

    /** GET /{bucket}/{key}?restore — GetObjectRestoreState */
    public Mono<ServerResponse> getObjectRestore(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        return objectService.getObjectRestore(bucketName, ObjectKey.of(bucketName, key))
            .flatMap(restore -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ObjectRestoreQuery.from(restore)))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchRestoreState",
                    "The restore state does not exist")));
    }

    /** PUT /{bucket}/{key}?encryption — UpdateObjectEncryption */
    public Mono<ServerResponse> updateObjectEncryption(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        return objectService.getObject(ObjectKey.of(bucketName, key))
            .flatMap(obj -> {
                var sse = request.headers().firstHeader("x-amz-server-side-encryption");
                var kmsKeyId = request.headers().firstHeader("x-amz-server-side-encryption-aws-kms-key-id");
                var customerAlgorithm = request.headers().firstHeader("x-amz-server-side-encryption-customer-algorithm");
                var customerKeyMd5 = request.headers().firstHeader("x-amz-server-side-encryption-customer-key-MD5");
                var ssekmsKeyId = request.headers().firstHeader("x-amz-ssekms-key-id");
                var sseContext = request.headers().firstHeader("x-amz-server-side-encryption-context");
                var customerKeySha256 = request.headers().firstHeader("x-amz-server-side-encryption-customer-key-sha256");

                var algorithm = com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AES256;
                if (sse != null) {
                    if ("aws:kms".equals(sse) || "AWS_KMS".equals(sse)) {
                        algorithm = com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm.AWS_KMS;
                    }
                }
                var keyRef = kmsKeyId != null
                    ? com.example.magrathea.objectstore.domain.valueobject.EncryptionKeyReference.of(kmsKeyId)
                    : (ssekmsKeyId != null
                        ? com.example.magrathea.objectstore.domain.valueobject.EncryptionKeyReference.of(ssekmsKeyId)
                        : null);
                var context = sseContext != null
                    ? com.example.magrathea.objectstore.domain.valueobject.EncryptionContext.of(Map.of("context", sseContext))
                    : null;
                var encryption = com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration.of(algorithm, keyRef, context);

                return objectService.updateObjectEncryption(bucketName, ObjectKey.of(bucketName, key), encryption)
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchKey", "Object not found")));
    }

    // ─────────────────────────────────────────────────────
    //  Object Lock Target Resolution (per-version & bucket precondition)
    // ─────────────────────────────────────────────────────

    private record ResolvedLockTarget(
        Bucket bucket,
        ObjectKey storageKey,
        boolean mirrorToBaseKey,
        String responseVersionId
    ) {}

    private record LockTargetOutcome(
        ResolvedLockTarget target,
        Mono<ServerResponse> errorResponse
    ) {
        static LockTargetOutcome ok(ResolvedLockTarget target) {
            return new LockTargetOutcome(target, null);
        }

        static LockTargetOutcome fail(Mono<ServerResponse> errorResponse) {
            return new LockTargetOutcome(null, errorResponse);
        }
    }

    private Mono<LockTargetOutcome> resolveObjectLockTarget(
            ServerRequest request, String bucketName, ObjectKey objectKey) {
        var versionIdOpt = request.queryParam("versionId").filter(v -> !v.isBlank());
        return findBucketOptional(bucketName)
            .flatMap(bucketOpt -> {
                if (bucketService != null && bucketOpt.isEmpty()) {
                    return Mono.just(LockTargetOutcome.fail(
                        S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found")));
                }
                var bucket = bucketOpt.orElse(null);
                return S3WebSupport.validateDataPlaneAccess(request, bucket)
                    .map(resp -> LockTargetOutcome.fail(Mono.just(resp)))
                    .switchIfEmpty(Mono.defer(() -> {
                        if (bucket != null && !S3WebSupport.isBucketObjectLockEnabled(bucket)) {
                            return Mono.just(LockTargetOutcome.fail(S3WebSupport.xmlError(
                                HttpStatus.BAD_REQUEST, "InvalidRequest",
                                "Bucket is missing Object Lock Configuration")));
                        }
                        if (versionIdOpt.isPresent()) {
                            String vid = versionIdOpt.get();
                            return objectService.getObjectVersion(objectKey, vid)
                                .flatMap(entry -> {
                                    if (entry.deleteMarker()) {
                                        return Mono.just(LockTargetOutcome.fail(
                                            deleteMarkerMethodNotAllowed(entry.versionId())));
                                    }
                                    return objectService.findLatestVersionEntry(objectKey)
                                        .map(latest -> entry.versionId().equals(latest.versionId()))
                                        .defaultIfEmpty(false)
                                        .map(isLatest -> {
                                            ObjectKey storageKey = S3WebSupport.versionScopedObjectLockKey(
                                                objectKey, entry.versionId());
                                            boolean mirror = isLatest && !storageKey.equals(objectKey);
                                            return LockTargetOutcome.ok(new ResolvedLockTarget(
                                                bucket, storageKey, mirror, entry.versionId()));
                                        });
                                })
                                .switchIfEmpty(Mono.just(LockTargetOutcome.fail(S3WebSupport.xmlError(
                                    HttpStatus.NOT_FOUND, "NoSuchVersion",
                                    "The specified version does not exist."))))
                                .onErrorResume(NoSuchVersionException.class, e -> Mono.just(LockTargetOutcome.fail(
                                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchVersion",
                                        "The specified version does not exist."))))
                                .onErrorResume(BucketNotFoundException.class, e -> Mono.just(LockTargetOutcome.fail(
                                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))));
                        }
                        return objectService.getObject(objectKey)
                            .flatMap(obj -> objectService.findLatestVersionEntry(objectKey)
                                .filter(entry -> !entry.deleteMarker())
                                .map(com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry::versionId)
                                .defaultIfEmpty("")
                                .map(latestVid -> {
                                    String effectiveVid = latestVid.isEmpty() ? null : latestVid;
                                    ObjectKey storageKey = S3WebSupport.versionScopedObjectLockKey(
                                        objectKey, effectiveVid);
                                    boolean mirror = !storageKey.equals(objectKey);
                                    return LockTargetOutcome.ok(new ResolvedLockTarget(
                                        bucket, storageKey, mirror, effectiveVid));
                                }))
                            .switchIfEmpty(Mono.defer(() -> objectService.findLatestVersionEntry(objectKey)
                                .filter(com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry::deleteMarker)
                                .map(dm -> LockTargetOutcome.fail(ServerResponse.status(HttpStatus.NOT_FOUND)
                                    .header("x-amz-delete-marker", "true")
                                    .header("x-amz-version-id", dm.versionId())
                                    .contentType(MediaType.APPLICATION_XML)
                                    .bodyValue(ErrorQuery.from("NoSuchKey", "Object not found"))))
                                .defaultIfEmpty(LockTargetOutcome.fail(
                                    S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey", "Object not found")))))
                            .onErrorResume(BucketNotFoundException.class, e -> Mono.just(LockTargetOutcome.fail(
                                S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"))));
                    }));
            });
    }

    // ─────────────────────────────────────────────────────
    //  Legal Hold (delegated to service)
    // ─────────────────────────────────────────────────────

    /** GET /{bucket}/{key}?legal-hold — GetObjectLegalHold */
    public Mono<ServerResponse> getObjectLegalHold(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        return resolveObjectLockTarget(request, bucketName, objectKey)
            .flatMap(outcome -> {
                if (outcome.errorResponse() != null) {
                    return outcome.errorResponse();
                }
                var target = outcome.target();
                return objectService.getObjectLegalHold(bucketName, target.storageKey())
                    .flatMap(hold -> ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(LegalHoldQuery.from(hold.status())))
                    .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                        "NoSuchObjectLockConfiguration",
                        "The specified object does not have a ObjectLock configuration"));
            });
    }

    /** PUT /{bucket}/{key}?legal-hold — PutObjectLegalHold */
    public Mono<ServerResponse> putObjectLegalHold(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        return resolveObjectLockTarget(request, bucketName, objectKey)
            .flatMap(outcome -> {
                if (outcome.errorResponse() != null) {
                    return outcome.errorResponse();
                }
                var target = outcome.target();
                return xmlRequest.bodyToMono(LegalHoldCommand.class)
                    .switchIfEmpty(Mono.error(new IllegalArgumentException("LegalHold XML body is required")))
                    .flatMap(cmd -> {
                        if (cmd == null || !cmd.isValid()) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                "The XML you provided was not well-formed or did not validate against our published schema: Status must be ON or OFF");
                        }
                        var hold = cmd.isActive()
                            ? com.example.magrathea.objectstore.domain.valueobject.LegalHold.apply()
                            : com.example.magrathea.objectstore.domain.valueobject.LegalHold.remove(java.time.Instant.now());
                        Mono<Void> save = objectService.putObjectLegalHold(bucketName, target.storageKey(), hold);
                        if (target.mirrorToBaseKey()) {
                            save = save.then(objectService.putObjectLegalHold(bucketName, objectKey, hold));
                        }
                        return save.then(ServerResponse.ok().build());
                    })
                    .onErrorResume(Throwable.class,
                        e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                            "The XML you provided was not well-formed or did not validate against our published schema"));
            })
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    // ─────────────────────────────────────────────────────
    //  Retention (delegated to service)
    // ─────────────────────────────────────────────────────

    /** GET /{bucket}/{key}?object-lock — GetObjectLockConfiguration for object metadata */
    public Mono<ServerResponse> getObjectLockConfiguration(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        return objectService.findLatestVersionEntry(objectKey)
            .filter(entry -> !entry.deleteMarker())
            .map(com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry::versionId)
            .defaultIfEmpty("")
            .flatMap(latestVid -> {
                ObjectKey storageKey = S3WebSupport.versionScopedObjectLockKey(
                    objectKey, latestVid.isEmpty() ? null : latestVid);
                return objectService.getObjectLockConfiguration(bucketName, storageKey)
                    .switchIfEmpty(Mono.defer(() -> storageKey.equals(objectKey)
                        ? Mono.empty()
                        : objectService.getObjectLockConfiguration(bucketName, objectKey)));
            })
            .flatMap(lockConfig -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ObjectLockConfigurationQuery.from(
                    lockConfig.mode().name(),
                    Math.toIntExact(Math.max(1, lockConfig.retention().duration().toDays())))))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchObjectLockConfiguration",
                    "The object lock configuration does not exist")));
    }

    /** GET /{bucket}/{key}?retention — GetObjectRetention */
    public Mono<ServerResponse> getObjectRetention(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        return resolveObjectLockTarget(request, bucketName, objectKey)
            .flatMap(outcome -> {
                if (outcome.errorResponse() != null) {
                    return outcome.errorResponse();
                }
                var target = outcome.target();
                return objectService.getObjectLockConfiguration(bucketName, target.storageKey())
                    .flatMap(lockConfig -> {
                        var mode = lockConfig.mode().name();
                        var untilDate = java.time.format.DateTimeFormatter.ISO_INSTANT.format(
                            lockConfig.retention().appliedAt().plus(lockConfig.retention().duration()));
                        return ServerResponse.ok()
                            .contentType(MediaType.APPLICATION_XML)
                            .bodyValue(RetentionQuery.from(mode, untilDate));
                    })
                    .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                        "NoSuchObjectLockConfiguration",
                        "The specified object does not have a ObjectLock configuration"));
            });
    }

    /** PUT /{bucket}/{key}?retention — PutObjectRetention */
    public Mono<ServerResponse> putObjectRetention(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var key = S3RequestExtractor.extractObjectKeyValue(request);
        var objectKey = ObjectKey.of(bucketName, key);
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        boolean bypassGovernance = "true".equalsIgnoreCase(
            request.headers().firstHeader("x-amz-bypass-governance-retention"));
        return resolveObjectLockTarget(request, bucketName, objectKey)
            .flatMap(outcome -> {
                if (outcome.errorResponse() != null) {
                    return outcome.errorResponse();
                }
                var target = outcome.target();
                return xmlRequest.bodyToMono(RetentionCommand.class)
                    .switchIfEmpty(Mono.error(new IllegalArgumentException("Retention XML body is required")))
                    .flatMap(cmd -> {
                        if (cmd == null || cmd.mode() == null
                                || (!"GOVERNANCE".equals(cmd.mode()) && !"COMPLIANCE".equals(cmd.mode()))) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                "Retention Mode must be GOVERNANCE or COMPLIANCE");
                        }
                        if (cmd.retainUntilDate() == null || cmd.retainUntilDate().isBlank()) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                "RetainUntilDate is required");
                        }
                        var now = java.time.Instant.now();
                        java.time.Instant retainUntil = S3WebSupport.parseS3IsoInstant(cmd.retainUntilDate());
                        if (retainUntil == null) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                "RetainUntilDate must be a valid ISO-8601 instant");
                        }
                        if (!retainUntil.isAfter(now)) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                                "The retain until date must be in the future");
                        }
                        var nextMode = "COMPLIANCE".equals(cmd.mode())
                            ? com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.ObjectLockMode.COMPLIANCE
                            : com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.ObjectLockMode.GOVERNANCE;
                        return objectService.getObjectLockConfiguration(bucketName, target.storageKey())
                            .flatMap(existing -> {
                                var existingUntil = existing.retention().appliedAt().plus(existing.retention().duration());
                                if (existingUntil.isAfter(now)) {
                                    if (existing.mode() == com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.ObjectLockMode.COMPLIANCE
                                            && (nextMode != existing.mode() || retainUntil.isBefore(existingUntil))) {
                                        return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                            "COMPLIANCE retention cannot be shortened or downgraded");
                                    }
                                    if (existing.mode() == com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.ObjectLockMode.GOVERNANCE
                                            && !bypassGovernance
                                            && (nextMode != existing.mode() || retainUntil.isBefore(existingUntil))) {
                                        return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                            "GOVERNANCE retention cannot be shortened or changed without bypass header");
                                    }
                                }
                                return Mono.<ServerResponse>empty();
                            })
                            .switchIfEmpty(Mono.defer(() -> {
                                var duration = java.time.Duration.between(now, retainUntil);
                                var retention = com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.RetentionPeriod.of(duration, now);
                                var lockConfig = com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration.of(nextMode, retention);
                                Mono<Void> save = objectService.putObjectLockConfiguration(bucketName, target.storageKey(), lockConfig)
                                    .then(objectService.putObjectRetention(bucketName, target.storageKey(), retention));
                                if (target.mirrorToBaseKey()) {
                                    save = save
                                        .then(objectService.putObjectLockConfiguration(bucketName, objectKey, lockConfig))
                                        .then(objectService.putObjectRetention(bucketName, objectKey, retention));
                                }
                                return save.then(ServerResponse.ok().build());
                            }));
                    })
                    .onErrorResume(Throwable.class,
                        e -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                            "The XML you provided was not well-formed or did not validate against our published schema"));
            })
            .onErrorResume(BucketNotFoundException.class,
                e -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }
}
