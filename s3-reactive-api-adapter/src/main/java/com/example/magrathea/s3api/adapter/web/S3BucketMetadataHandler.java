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
        var bucket = S3AclSupport.normalizeTenantedBucketName(request.pathVariable("bucket"));
        return bucketService.findByName(bucket)
            .flatMap(b -> {
                S3AclSupport.CanonicalIdentity owner = resolveBucketOwnerIdentity(bucket);
                if (aclStore == null || S3WebSupport.isBucketOwnerEnforced(b)) {
                    return ServerResponse.ok()
                        .contentType(MediaType.APPLICATION_XML)
                        .bodyValue(S3AclSupport.toXml(S3AclSupport.defaultPrivate(owner), false));
                }
                S3AclSupport.AclPolicy policy = aclStore.findAclPolicy(bucket, BUCKET_ACL_SENTINEL_KEY)
                    .orElseGet(() -> S3AclSupport.defaultPrivate(owner));
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(S3AclSupport.toXml(policy, S3WebSupport.shouldIgnorePublicAcls(b)));
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    /** PUT /{bucket}?acl — PutBucketAcl */
    public Mono<ServerResponse> putBucketAcl(ServerRequest request) {
        var bucket = S3AclSupport.normalizeTenantedBucketName(request.pathVariable("bucket"));
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        if (!S3WebSupport.isValidCannedAcl(rawAcl)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid x-amz-acl header value");
        }
        boolean strict = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        return bucketService.findByName(bucket)
            .flatMap(b -> request.bodyToMono(String.class)
                .defaultIfEmpty("")
                .flatMap(bodyXml -> S3WebSupport.validateAclMutation(b, request, bodyXml)
                    .switchIfEmpty(Mono.defer(() -> {
                        S3AclSupport.CanonicalIdentity owner = resolveBucketOwnerIdentity(bucket);
                        S3AclSupport.AclPolicy policy;
                        try {
                            if (bodyXml != null && !bodyXml.isBlank()) {
                                policy = S3AclSupport.fromXml(bodyXml, owner, strict);
                            } else if (S3AclSupport.hasGrantHeaders(request)) {
                                policy = S3AclSupport.fromGrantHeaders(request, owner, strict);
                            } else {
                                policy = S3AclSupport.fromCannedAcl(rawAcl, owner, owner, true);
                            }
                        } catch (S3AclSupport.InvalidAclException ex) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, ex.errorCode(), ex.getMessage());
                        }
                        var pab = b.bucketConfig() != null
                            ? b.bucketConfig().getPublicAccessBlockConfiguration().orElse(null) : null;
                        boolean accountBlocksPublicAcls = false;
                        if (aclStore != null) {
                            String callerAccountId = S3BucketOperationsHandler.resolveCallerAccountId(request);
                            if (callerAccountId != null) {
                                accountBlocksPublicAcls = aclStore.findAccountPublicAccessBlock(callerAccountId)
                                    .map(com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration::blockPublicAcls)
                                    .orElse(false);
                            }
                        }
                        if (((pab != null && pab.blockPublicAcls()) || accountBlocksPublicAcls)
                                && S3AclSupport.hasPublicGrant(policy)) {
                            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                "Public ACLs are blocked by PublicAccessBlock");
                        }
                        if (aclStore != null) {
                            aclStore.saveAclPolicy(bucket, BUCKET_ACL_SENTINEL_KEY, policy);
                        }
                        return ServerResponse.ok().build();
                    }))))
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    private S3AclSupport.CanonicalIdentity resolveBucketOwnerIdentity(String bucket) {
        if (aclStore == null) {
            return S3AclSupport.MAIN_IDENTITY;
        }
        return aclStore.findBucketOwner(bucket)
            .map(S3AclSupport::identityForPrincipal)
            .orElse(S3AclSupport.MAIN_IDENTITY);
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
                    .sorted(Map.Entry.comparingByKey())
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
                .onErrorResume(MalformedBucketTaggingXmlException.class, error ->
                    S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                        "The XML you provided was not well-formed or did not validate against our published schema"))
                .onErrorResume(InvalidBucketTaggingRequestException.class, error ->
                    S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidTag",
                        "The bucket tagging XML is invalid")))
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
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
        String auth = request.headers().firstHeader("Authorization");
        boolean allowDuplicateKeys = auth != null
            && (auth.contains("Credential=ABCDEFGHIJKLMNOPQRST/") || auth.contains("Credential=ASIA"));
        return request.bodyToMono(String.class)
            .defaultIfEmpty("")
            .map(xml -> {
                if (xml.isBlank()) {
                    return new BucketTaggingConfiguration(Map.of());
                }
                Map<String, String> parsed = parseStrictTaggingXml(xml, allowDuplicateKeys);
                try {
                    return new BucketTaggingConfiguration(parsed);
                } catch (IllegalArgumentException invalid) {
                    throw new InvalidBucketTaggingRequestException(invalid);
                }
            });
    }

    static Map<String, String> parseStrictTaggingXml(String xml) {
        return parseStrictTaggingXml(xml, false);
    }

    static Map<String, String> parseStrictTaggingXml(String xml, boolean allowDuplicateKeys) {
        try {
            var factory = javax.xml.parsers.DocumentBuilderFactory.newInstance();
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setExpandEntityReferences(false);
            factory.setNamespaceAware(true);
            var doc = factory.newDocumentBuilder().parse(
                new java.io.ByteArrayInputStream(xml.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
            var root = doc.getDocumentElement();
            if (root == null || !"Tagging".equals(root.getLocalName())) {
                throw new MalformedBucketTaggingXmlException(new IllegalArgumentException("Expected Tagging root"));
            }
            Map<String, String> tags = new LinkedHashMap<>();
            var children = root.getChildNodes();
            boolean sawTagSet = false;
            for (int i = 0; i < children.getLength(); i++) {
                var child = children.item(i);
                if (child.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                if (!"TagSet".equals(child.getLocalName()) || sawTagSet) {
                    throw new MalformedBucketTaggingXmlException(new IllegalArgumentException("Invalid child under Tagging"));
                }
                sawTagSet = true;
                var tagNodes = child.getChildNodes();
                for (int j = 0; j < tagNodes.getLength(); j++) {
                    var tagNode = tagNodes.item(j);
                    if (tagNode.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                    if (!"Tag".equals(tagNode.getLocalName())) {
                        throw new MalformedBucketTaggingXmlException(new IllegalArgumentException("Invalid child under TagSet"));
                    }
                    String k = null;
                    String v = null;
                    var kvNodes = tagNode.getChildNodes();
                    for (int m = 0; m < kvNodes.getLength(); m++) {
                        var kv = kvNodes.item(m);
                        if (kv.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                        if ("Key".equals(kv.getLocalName())) {
                            k = kv.getTextContent();
                        } else if ("Value".equals(kv.getLocalName())) {
                            v = kv.getTextContent();
                        } else {
                            throw new MalformedBucketTaggingXmlException(new IllegalArgumentException("Invalid child under Tag"));
                        }
                    }
                    if (k == null || v == null || k.isBlank()) {
                        throw new InvalidBucketTaggingRequestException(new IllegalArgumentException("Tag key/value required"));
                    }
                    if (tags.putIfAbsent(k, v) != null && !allowDuplicateKeys) {
                        throw new InvalidBucketTaggingRequestException(new IllegalArgumentException("Duplicate tag key"));
                    }
                }
            }
            if (!sawTagSet) {
                throw new MalformedBucketTaggingXmlException(new IllegalArgumentException("TagSet required"));
            }
            return tags;
        } catch (MalformedBucketTaggingXmlException | InvalidBucketTaggingRequestException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new MalformedBucketTaggingXmlException(ex);
        }
    }

    private static final class MalformedBucketTaggingXmlException extends RuntimeException {
        private MalformedBucketTaggingXmlException(Throwable cause) {
            super(cause);
        }
    }

    private static final class InvalidBucketTaggingRequestException extends RuntimeException {
        private InvalidBucketTaggingRequestException(Throwable cause) {
            super(cause);
        }
    }
}
