package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionKeyReference;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import com.example.magrathea.s3api.security.S3CredentialStore;
import com.example.magrathea.s3api.security.S3CustomerEncryptionSupport;
import com.example.magrathea.s3api.security.S3IamPolicyEngine;
import com.example.magrathea.s3api.security.S3SecurityAuthorizer;
import com.example.magrathea.s3api.security.S3SecurityProperties;
import com.example.magrathea.s3api.security.S3ServerSideEncryptionWebFilter;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import javax.xml.parsers.DocumentBuilderFactory;
import java.io.ByteArrayInputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;
import java.util.zip.CRC32C;

/**
 * Canonical AWS S3 HTML Browser Form POST ({@code POST /{bucket}} with {@code multipart/form-data}).
 * Supports anonymous uploads, SigV2 ({@code AWSAccessKeyId}/{@code signature}) and SigV4
 * ({@code x-amz-credential}/{@code x-amz-signature}) Base64 JSON policies, {@code ${filename}}
 * substitution, {@code content-length-range}, {@code PublicAccessBlock}, inline XML {@code tagging},
 * flexible checksums, {@code SSE-S3}/{@code SSE-KMS}/{@code SSE-C}, WORM Object Lock fields,
 * and {@code success_action_redirect} / {@code success_action_status} responses.
 */
final class S3BrowserPostObjectSupport {

    static final String CREDENTIAL_STORE_ATTRIBUTE = "magrathea.s3.post.credentialStore";
    static final String SECURITY_PROPERTIES_ATTRIBUTE = "magrathea.s3.post.securityProperties";
    static final String SECURITY_AUTHORIZER_ATTRIBUTE = "magrathea.s3.post.securityAuthorizer";

    private static final int MAX_POST_BODY_BYTES = 64 * 1024 * 1024;
    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();
    private static final Pattern STRICT_ISO_UTC =
        Pattern.compile("^\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(?:\\.\\d+)?Z$");
    private static final Pattern CONTENT_DISP_NAME =
        Pattern.compile("(?i)(?:^|;)\\s*name=\"((?:[^\"\\\\]|\\\\.)*)\"");
    private static final Pattern CONTENT_DISP_FILENAME =
        Pattern.compile("(?i)(?:^|;)\\s*filename=\"((?:[^\"\\\\]|\\\\.)*)\"");
    private static final Set<String> AUTH_EXEMPT_POLICY_FIELDS = Set.of(
        "policy", "awsaccesskeyid", "signature", "x-amz-algorithm", "x-amz-credential",
        "x-amz-date", "x-amz-signature", "x-amz-security-token", "file", "submit"
    );

    private S3BrowserPostObjectSupport() {
    }

    static Mono<ServerResponse> handlePostObject(
            ServerRequest request,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            S3ObjectAclStore aclStore,
            S3CapacityProperties capacityProperties) {
        String rawBucket = request.pathVariable("bucket");
        String bucketName = S3AclSupport.normalizeTenantedBucketName(rawBucket);
        String contentType = request.headers().firstHeader("Content-Type");
        String boundary = extractBoundary(contentType);
        if (boundary == null || boundary.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPOSTRequest",
                "The body of your POST request is not well-formed multipart/form-data.");
        }
        if (bucketService == null) {
            return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found");
        }
        return bucketService.findByName(bucketName)
            .switchIfEmpty(Mono.error(new PostErrorException(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found")))
            .flatMap(bucket -> DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_POST_BODY_BYTES)
                .defaultIfEmpty(request.exchange().getResponse().bufferFactory().wrap(new byte[0]))
                .flatMap(buf -> {
                    byte[] rawBody = new byte[buf.readableByteCount()];
                    try {
                        buf.read(rawBody);
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                    return processParsedPost(request, bucket, bucketName, boundary, rawBody,
                        bucketService, objectService, aclStore, capacityProperties);
                }))
            .onErrorResume(PostErrorException.class, ex ->
                S3WebSupport.xmlError(ex.status, ex.code, ex.message));
    }

    private static Mono<ServerResponse> processParsedPost(
            ServerRequest request,
            Bucket bucket,
            String bucketName,
            String boundary,
            byte[] rawBody,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            S3ObjectAclStore aclStore,
            S3CapacityProperties capacityProperties) {
        ParsedMultipart parsed;
        try {
            parsed = parseMultipart(rawBody, boundary);
        } catch (IllegalArgumentException bad) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPOSTRequest", bad.getMessage());
        }
        if (parsed.fileBytes == null) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "POST requires a file field");
        }

        String rawKey = parsed.firstValue("key");
        if (rawKey == null || rawKey.isEmpty()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Bucket POST must contain a field named 'key'. If it is specified, please check the order of the fields.");
        }
        String fileName = parsed.fileName != null ? parsed.fileName : "";
        String resolvedKey = rawKey.replace("${filename}", fileName);
        if (resolvedKey.isEmpty()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Object key must not be empty");
        }

        S3CredentialStore credentialStore = request.exchange().getAttribute(CREDENTIAL_STORE_ATTRIBUTE);
        S3SecurityProperties secProps = request.exchange().getAttribute(SECURITY_PROPERTIES_ATTRIBUTE);
        S3SecurityAuthorizer authorizer = request.exchange().getAttribute(SECURITY_AUTHORIZER_ATTRIBUTE);

        // 1. Authenticate & validate POST Policy
        AuthOutcome authOutcome;
        try {
            authOutcome = authenticateAndValidatePolicy(parsed, bucketName, resolvedKey, credentialStore, secProps);
        } catch (PostErrorException err) {
            return S3WebSupport.xmlError(err.status, err.code, err.message);
        }

        // 2. Validate ACL & PublicAccessBlock
        String rawAcl = parsed.firstValue("acl");
        if (rawAcl != null && !rawAcl.isBlank() && !S3WebSupport.isValidCannedAcl(rawAcl)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid acl form field value");
        }
        if (rawAcl != null && !rawAcl.isBlank()) {
            if (S3WebSupport.isBucketOwnerEnforced(bucket)
                    && !"bucket-owner-full-control".equals(rawAcl)) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "AccessControlListNotSupported",
                    "The bucket does not allow ACLs");
            }
            if (("public-read".equals(rawAcl) || "public-read-write".equals(rawAcl) || "authenticated-read".equals(rawAcl))
                    && isBlockPublicAclsEnabled(bucket)) {
                return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                    "Public ACLs are blocked by PublicAccessBlock");
            }
        }

        // 3. Parse optional inline XML tagging
        Map<String, String> inlineTags = Map.of();
        String rawTagging = parsed.firstValue("tagging");
        if (rawTagging != null && !rawTagging.isBlank()) {
            try {
                inlineTags = parseStrictPostTaggingXml(rawTagging);
            } catch (PostErrorException err) {
                return S3WebSupport.xmlError(err.status, err.code, err.message);
            }
        }

        // 4. Authorize against Bucket Policy / Bucket ACL / IAM
        if (secProps != null && secProps.isEnabled()) {
            PostErrorException authzErr = authorizePostObject(
                request, bucket, bucketName, resolvedKey, rawAcl, parsed, inlineTags,
                authOutcome.credential, secProps, authorizer, aclStore);
            if (authzErr != null) {
                return S3WebSupport.xmlError(authzErr.status, authzErr.code, authzErr.message);
            }
        }

        // 5. Verify optional flexible checksum form fields
        ObjectChecksum objectChecksum;
        try {
            objectChecksum = verifyPostChecksums(parsed);
        } catch (PostErrorException err) {
            return S3WebSupport.xmlError(err.status, err.code, err.message);
        }

        // 6. Validate optional Object Lock fields ONLY when bucket has Object Lock enabled
        S3WebSupport.UploadObjectLockSpec lockSpec = S3WebSupport.UploadObjectLockSpec.NONE;
        if (S3WebSupport.isBucketObjectLockEnabled(bucket)) {
            var lockVal = S3WebSupport.validateUploadObjectLockHeaders(
                bucket,
                parsed.firstValue("x-amz-object-lock-mode"),
                parsed.firstValue("x-amz-object-lock-retain-until-date"),
                parsed.firstValue("x-amz-object-lock-legal-hold"));
            if (lockVal.error() != null) {
                return lockVal.error();
            }
            lockSpec = lockVal.spec();
        }

        // 7. Resolve encryption (SSE-C, explicit SSE-S3/SSE-KMS, or bucket default encryption)
        PostEncryptionPlan encPlan;
        try {
            encPlan = resolvePostEncryption(bucket, parsed);
        } catch (PostErrorException err) {
            return S3WebSupport.xmlError(err.status, err.code, err.message);
        }

        // 8. Assemble metadata & encrypt bytes if needed
        Map<String, String> metadata = new LinkedHashMap<>();
        String effectiveContentType = firstNonBlank(parsed.firstValue("content-type"), parsed.fileContentType);
        if (effectiveContentType != null && !effectiveContentType.isBlank()) {
            metadata.put("x-magrathea-internal-content-type", effectiveContentType);
        }
        putIfPresent(metadata, "x-magrathea-internal-cache-control", parsed.firstValue("cache-control"));
        putIfPresent(metadata, "x-magrathea-internal-content-disposition", parsed.firstValue("content-disposition"));
        putIfPresent(metadata, "x-magrathea-internal-content-encoding", parsed.firstValue("content-encoding"));
        putIfPresent(metadata, "x-magrathea-internal-expires", parsed.firstValue("expires"));
        for (FormField ff : parsed.fields) {
            String lower = ff.name.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-meta-")) {
                metadata.put(lower, ff.value);
            }
        }

        String storageClass = firstNonBlank(parsed.firstValue("x-amz-storage-class"), "STANDARD");
        byte[] plaintextBytes = parsed.fileBytes;
        String plaintextEtag = "\"" + md5Hex(plaintextBytes) + "\"";
        long plaintextLength = plaintextBytes.length;

        var kms = request.attribute(S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE)
            .filter(LocalS3KeyManagementService.class::isInstance)
            .map(LocalS3KeyManagementService.class::cast)
            .orElse(null);
        var bufferFactory = request.exchange().getResponse().bufferFactory();

        Flux<DataBuffer> contentToStore = Flux.just(bufferFactory.wrap(plaintextBytes));
        EncryptionConfiguration domainEncryption = null;
        long storedLength = plaintextLength;

        if ("SSE-C".equals(encPlan.mode)) {
            metadata.put(S3CustomerEncryptionSupport.INTERNAL_SSEC_METADATA_KEY, "1");
            metadata.put(S3CustomerEncryptionSupport.INTERNAL_SSEC_KEY_MD5_METADATA_KEY, encPlan.ssecKey.md5Base64());
            if (kms != null) {
                storedLength = kms.encryptedCustomerStreamLength(plaintextLength);
                contentToStore = kms.encryptCustomerObjectStream(
                    bucketName, resolvedKey, encPlan.ssecKey.secretKey(), encPlan.ssecKey.md5Bytes(),
                    contentToStore, bufferFactory, null, null);
            }
        } else if ("SSE-S3".equals(encPlan.mode) || "SSE-KMS".equals(encPlan.mode)) {
            metadata.put(S3ServerSideEncryptionWebFilter.INTERNAL_SSE_METADATA_KEY, "1");
            metadata.put("x-magrathea-internal-sse-algo", encPlan.sseAlgo);
            if (encPlan.kmsKeyId != null && !encPlan.kmsKeyId.isBlank()) {
                metadata.put("x-magrathea-internal-sse-kms-key-id", encPlan.kmsKeyId);
            }
            EncryptionAlgorithm domAlgo = "aws:kms".equals(encPlan.sseAlgo) || "aws:kms:dsse".equals(encPlan.sseAlgo)
                ? EncryptionAlgorithm.AWS_KMS : EncryptionAlgorithm.AES256;
            EncryptionKeyReference keyRef = (encPlan.kmsKeyId != null && !encPlan.kmsKeyId.isBlank())
                ? EncryptionKeyReference.of(encPlan.kmsKeyId) : null;
            domainEncryption = EncryptionConfiguration.of(domAlgo, keyRef, null);
            if (kms != null) {
                storedLength = kms.encryptedStreamLength(plaintextLength);
                contentToStore = kms.encryptObjectStream(
                    bucketName, resolvedKey, contentToStore, bufferFactory, null, null);
            }
        }

        ObjectKey objectKey = ObjectKey.of(bucketName, resolvedKey);
        final Map<String, String> finalTags = inlineTags;
        final S3WebSupport.UploadObjectLockSpec finalLockSpec = lockSpec;
        final EncryptionConfiguration finalDomainEncryption = domainEncryption;
        final S3AclSupport.CanonicalIdentity bucketOwner = resolveOwnerIdentity(aclStore, bucketName);
        final S3AclSupport.CanonicalIdentity callerIdentity = authOutcome.credential != null
            ? S3AclSupport.identityForPrincipal(authOutcome.credential.principal())
            : bucketOwner;
        final S3AclSupport.AclPolicy objectAclPolicy = S3WebSupport.isBucketOwnerEnforced(bucket)
            ? S3AclSupport.defaultPrivate(bucketOwner)
            : S3AclSupport.fromCannedAcl(rawAcl, callerIdentity, bucketOwner, false);

        return objectService.saveVersionedObjectWithContent(
                bucket,
                objectKey,
                storageClass,
                objectChecksum,
                finalDomainEncryption,
                null,
                storedLength,
                metadata,
                contentToStore,
                new ConditionalWritePrecondition(null, null))
            .flatMap(result -> {
                S3Object savedObj = result.object();
                if (!"NONE".equals(encPlan.mode) && savedObj instanceof ActiveS3Object active) {
                    ActiveS3Object normalized = ActiveS3Object.restoreActive(
                            active.key(),
                            active.storageClass(),
                            active.userMetadata(),
                            finalDomainEncryption != null ? finalDomainEncryption : active.encryption(),
                            objectChecksum,
                            plaintextLength,
                            active.createdAt(),
                            active.domainEvents())
                        .withEtag(plaintextEtag)
                        .withObjectTags(active.objectTags());
                    return objectService.saveObject(normalized)
                        .map(r -> new ReactiveObjectService.VersionedObjectResult(r.aggregate(), result.versionId()));
                }
                return Mono.just(result);
            })
            .flatMap(result -> {
                var saved = result.object();
                var versionId = result.versionId();
                if (aclStore != null) {
                    aclStore.saveAclPolicy(bucketName, resolvedKey, objectAclPolicy);
                    if (versionId != null && !versionId.isBlank()) {
                        aclStore.saveAclPolicy(bucketName, resolvedKey + "#ver#" + versionId, objectAclPolicy);
                    }
                }
                Mono<S3Object> taggedMono = (!finalTags.isEmpty() && saved instanceof ActiveS3Object)
                    ? objectService.updateObjectTags(objectKey, finalTags).map(r -> r.aggregate())
                    : Mono.just(saved);
                return taggedMono.flatMap(finalObj ->
                    S3WebSupport.applyObjectLockOnWrite(bucket, objectKey, versionId, finalLockSpec, objectService)
                        .then(Mono.defer(() -> buildPostSuccessResponse(
                            request, bucketName, resolvedKey, plaintextEtag, versionId, encPlan, parsed))));
            });
    }

    private static Mono<ServerResponse> buildPostSuccessResponse(
            ServerRequest request,
            String bucketName,
            String key,
            String quotedEtag,
            String versionId,
            PostEncryptionPlan encPlan,
            ParsedMultipart parsed) {
        String rawHexEtag = quotedEtag.replace("\"", "");
        String location = buildObjectLocation(request, bucketName, key);

        String redirect = firstNonBlank(parsed.firstValue("success_action_redirect"), parsed.firstValue("redirect"));
        if (redirect != null && !redirect.isBlank()) {
            String sep = redirect.contains("?") ? "&" : "?";
            String redirectLoc = redirect + sep
                + "bucket=" + urlEncode(bucketName)
                + "&key=" + urlEncode(key)
                + "&etag=%22" + urlEncode(rawHexEtag) + "%22";
            var builder = ServerResponse.status(HttpStatus.SEE_OTHER)
                .header("Location", redirectLoc)
                .header("ETag", quotedEtag);
            applyPostCommonHeaders(builder, versionId, encPlan);
            return builder.build();
        }

        String statusRaw = parsed.firstValue("success_action_status");
        if ("200".equals(statusRaw)) {
            var builder = ServerResponse.ok()
                .header("Location", location)
                .header("ETag", quotedEtag);
            applyPostCommonHeaders(builder, versionId, encPlan);
            return builder.build();
        }
        if ("201".equals(statusRaw)) {
            String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                + "<PostResponse>"
                + "<Location>" + escapeXml(location) + "</Location>"
                + "<Bucket>" + escapeXml(bucketName) + "</Bucket>"
                + "<Key>" + escapeXml(key) + "</Key>"
                + "<ETag>" + escapeXml(quotedEtag) + "</ETag>"
                + "</PostResponse>";
            var builder = ServerResponse.status(HttpStatus.CREATED)
                .contentType(MediaType.APPLICATION_XML)
                .header("Location", location)
                .header("ETag", quotedEtag);
            applyPostCommonHeaders(builder, versionId, encPlan);
            return builder.bodyValue(xml);
        }
        var builder = ServerResponse.noContent()
            .header("Location", location)
            .header("ETag", quotedEtag);
        applyPostCommonHeaders(builder, versionId, encPlan);
        return builder.build();
    }

    private static void applyPostCommonHeaders(
            ServerResponse.HeadersBuilder<?> builder, String versionId, PostEncryptionPlan encPlan) {
        if (versionId != null && !versionId.isBlank()) {
            builder.header("x-amz-version-id", versionId);
        }
        if ("SSE-C".equals(encPlan.mode) && encPlan.ssecKey != null) {
            builder.header("x-amz-server-side-encryption-customer-algorithm", "AES256");
            builder.header("x-amz-server-side-encryption-customer-key-MD5", encPlan.ssecKey.md5Base64());
        } else if ("SSE-S3".equals(encPlan.mode) || "SSE-KMS".equals(encPlan.mode)) {
            builder.header("x-amz-server-side-encryption", encPlan.sseAlgo);
            if (encPlan.kmsKeyId != null && !encPlan.kmsKeyId.isBlank()) {
                builder.header("x-amz-server-side-encryption-aws-kms-key-id", encPlan.kmsKeyId);
            }
        }
    }

    // ─────────────────────────────────────────────────────
    //  Authentication & Policy evaluation
    // ─────────────────────────────────────────────────────

    private record AuthOutcome(S3CredentialStore.Credential credential) {}

    private static AuthOutcome authenticateAndValidatePolicy(
            ParsedMultipart parsed,
            String bucketName,
            String resolvedKey,
            S3CredentialStore credentialStore,
            S3SecurityProperties secProps) {
        String policyB64 = parsed.firstValue("policy");
        String awsAccessKeyId = parsed.firstValue("awsaccesskeyid");
        String sigV2 = parsed.firstValue("signature");
        String amzAlgo = parsed.firstValue("x-amz-algorithm");
        String amzCred = parsed.firstValue("x-amz-credential");
        String amzDate = parsed.firstValue("x-amz-date");
        String amzSig = parsed.firstValue("x-amz-signature");

        boolean anyAuthField = policyB64 != null || awsAccessKeyId != null || sigV2 != null
            || amzAlgo != null || amzCred != null || amzDate != null || amzSig != null;
        if (!anyAuthField) {
            return new AuthOutcome(null);
        }
        if (policyB64 == null || policyB64.isBlank()) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Bucket POST requires a policy when authentication fields are provided");
        }

        boolean isSigV4 = amzAlgo != null || amzCred != null || amzSig != null;
        S3CredentialStore.Credential matchedCred = null;

        if (isSigV4) {
            if (isBlank(amzAlgo) || isBlank(amzCred) || isBlank(amzDate) || isBlank(amzSig)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Missing required SigV4 POST authentication fields");
            }
            if (!"AWS4-HMAC-SHA256".equals(amzAlgo.trim())) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Unsupported X-Amz-Algorithm for POST");
            }
            String[] scopeParts = amzCred.trim().split("/");
            if (scopeParts.length != 5 || !"s3".equals(scopeParts[3]) || !"aws4_request".equals(scopeParts[4])) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid X-Amz-Credential scope");
            }
            String accessKey = scopeParts[0];
            String dateStamp = scopeParts[1];
            String region = scopeParts[2];
            if (credentialStore != null) {
                matchedCred = credentialStore.findByAccessKey(accessKey)
                    .orElseThrow(() -> new PostErrorException(HttpStatus.FORBIDDEN, "InvalidAccessKeyId",
                        "The AWS Access Key Id you provided does not exist in our records."));
                byte[] signingKey = deriveSigV4SigningKey(matchedCred.secretKey(), dateStamp, region, "s3");
                String expectedSig = hmacSha256Hex(signingKey, policyB64);
                if (!constantTimeEquals(expectedSig, amzSig.trim().toLowerCase(Locale.ROOT))) {
                    throw new PostErrorException(HttpStatus.FORBIDDEN, "SignatureDoesNotMatch",
                        "The request signature we calculated does not match the signature you provided.");
                }
            }
        } else {
            if (isBlank(awsAccessKeyId) || isBlank(sigV2)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Bucket POST requires both AWSAccessKeyId and signature");
            }
            if (credentialStore != null) {
                matchedCred = credentialStore.findByAccessKey(awsAccessKeyId.trim())
                    .orElseThrow(() -> new PostErrorException(HttpStatus.FORBIDDEN, "InvalidAccessKeyId",
                        "The AWS Access Key Id you provided does not exist in our records."));
                String expectedSig = hmacSha1Base64(matchedCred.secretKey(), policyB64);
                if (!constantTimeEquals(expectedSig, sigV2.trim())) {
                    throw new PostErrorException(HttpStatus.FORBIDDEN, "SignatureDoesNotMatch",
                        "The request signature we calculated does not match the signature you provided.");
                }
            }
        }

        // Decode & validate policy JSON
        String policyJson;
        try {
            byte[] decoded = Base64.getMimeDecoder().decode(policyB64.trim());
            policyJson = new String(decoded, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException badB64) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Invalid Base64 policy document");
        }
        JsonNode root;
        try {
            root = JSON_MAPPER.readTree(policyJson);
        } catch (Exception badJson) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Invalid JSON policy document");
        }
        if (root == null || !root.isObject()) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Policy document must be a JSON object");
        }

        // Strict case-sensitive "expiration"
        JsonNode expNode = root.get("expiration");
        if (expNode == null || !expNode.isString()) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Invalid Policy: Policy missing expiration");
        }
        String expStr = expNode.asString();
        if (!STRICT_ISO_UTC.matcher(expStr).matches()) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Invalid Policy: Invalid expiration date format");
        }
        Instant expiration;
        try {
            expiration = Instant.parse(expStr);
        } catch (Exception ex) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Invalid Policy: Invalid expiration timestamp");
        }
        if (expiration.isBefore(Instant.now())) {
            throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied",
                "Invalid according to Policy: Policy expired.");
        }

        // Strict case-sensitive "conditions"
        JsonNode condsNode = root.get("conditions");
        if (condsNode == null || !condsNode.isArray()) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                "Invalid Policy: Policy missing conditions");
        }

        Set<String> coveredFields = new LinkedHashSet<>(AUTH_EXEMPT_POLICY_FIELDS);
        for (JsonNode cond : condsNode) {
            if (cond.isObject()) {
                if (cond.size() != 1) {
                    throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                        "Policy object condition must contain exactly one field");
                }
                var entry = cond.properties().iterator().next();
                if (!entry.getValue().isString()) {
                    throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                        "Policy object condition value must be a string");
                }
                String fieldLower = entry.getKey().toLowerCase(Locale.ROOT);
                coveredFields.add(fieldLower);
                String expected = unescapePolicyValue(entry.getValue().asString());
                String actual = resolvePolicyFieldValue(fieldLower, bucketName, resolvedKey, parsed);
                if (actual == null || !actual.equals(expected)) {
                    throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied",
                        "Invalid according to Policy: Policy Condition failed: " + fieldLower);
                }
            } else if (cond.isArray()) {
                if (cond.size() != 3 || !cond.get(0).isString()) {
                    throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                        "Policy array condition must have 3 elements");
                }
                String op = cond.get(0).asString().toLowerCase(Locale.ROOT);
                if ("content-length-range".equals(op)) {
                    long min = parseNonNegativeLong(cond.get(1));
                    long max = parseNonNegativeLong(cond.get(2));
                    if (min < 0 || max < 0 || min > max) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                            "Invalid content-length-range bounds");
                    }
                    long actualLen = parsed.fileBytes.length;
                    if (actualLen < min) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "EntityTooSmall",
                            "Your proposed upload is smaller than the minimum allowed size");
                    }
                    if (actualLen > max) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "EntityTooLarge",
                            "Your proposed upload exceeds the maximum allowed size");
                    }
                } else if ("eq".equals(op) || "starts-with".equals(op)) {
                    if (!cond.get(1).isString() || !cond.get(2).isString()) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                            "Policy condition operands must be strings");
                    }
                    String fieldToken = cond.get(1).asString();
                    if (!fieldToken.startsWith("$") || fieldToken.length() < 2) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                            "Policy condition field must start with $");
                    }
                    String fieldLower = fieldToken.substring(1).toLowerCase(Locale.ROOT);
                    coveredFields.add(fieldLower);
                    String expected = unescapePolicyValue(cond.get(2).asString());
                    String actual = resolvePolicyFieldValue(fieldLower, bucketName, resolvedKey, parsed);
                    if ("eq".equals(op)) {
                        boolean ok = actual == null ? expected.isEmpty() : actual.equals(expected);
                        if (!ok) {
                            throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied",
                                "Invalid according to Policy: Policy Condition failed: eq $" + fieldLower);
                        }
                    } else {
                        boolean ok = actual == null ? expected.isEmpty() : actual.startsWith(expected);
                        if (!ok) {
                            throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied",
                                "Invalid according to Policy: Policy Condition failed: starts-with $" + fieldLower);
                        }
                    }
                } else {
                    throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                        "Unsupported policy condition operator: " + op);
                }
            } else {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidPolicyDocument",
                    "Invalid policy condition entry");
            }
        }

        if (!coveredFields.contains("bucket")) {
            throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied",
                "Invalid according to Policy: Extra input fields: bucket");
        }
        for (FormField ff : parsed.fields) {
            String lower = ff.name.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-ignore-") || lower.startsWith("x-amz-checksum-")) {
                continue;
            }
            if (!coveredFields.contains(lower)) {
                throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied",
                    "Invalid according to Policy: Extra input fields: " + ff.name);
            }
        }

        return new AuthOutcome(matchedCred);
    }

    private static PostErrorException authorizePostObject(
            ServerRequest request,
            Bucket bucket,
            String bucketName,
            String resolvedKey,
            String rawAcl,
            ParsedMultipart parsed,
            Map<String, String> inlineTags,
            S3CredentialStore.Credential credential,
            S3SecurityProperties secProps,
            S3SecurityAuthorizer authorizer,
            S3ObjectAclStore aclStore) {
        BucketConfig cfg = bucket.bucketConfig();
        String bucketPolicy = cfg != null ? cfg.getBucketPolicy().orElse(null) : null;
        PublicAccessBlockConfiguration pab = cfg != null ? cfg.getPublicAccessBlockConfiguration().orElse(null) : null;
        boolean ignorePublicAcls = pab != null && pab.ignorePublicAcls();
        boolean restrictPublicBuckets = pab != null && pab.restrictPublicBuckets();

        Map<String, List<String>> condValues = new LinkedHashMap<>();
        if (rawAcl != null && !rawAcl.isBlank()) {
            condValues.put("s3:x-amz-acl", List.of(rawAcl));
        }
        for (String h : List.of(
                "x-amz-server-side-encryption",
                "x-amz-server-side-encryption-aws-kms-key-id",
                "x-amz-server-side-encryption-customer-algorithm",
                "x-amz-server-side-encryption-customer-key-md5")) {
            String v = parsed.firstValue(h);
            if (v != null && !v.isBlank()) {
                condValues.put("s3:" + h, List.of(v));
            }
        }
        if (inlineTags != null && !inlineTags.isEmpty()) {
            List<String> tagKeys = new ArrayList<>();
            inlineTags.forEach((k, v) -> {
                tagKeys.add(k);
                condValues.put("s3:requestobjecttag/" + k.toLowerCase(Locale.ROOT), List.of(v));
            });
            condValues.put("s3:requestobjecttagkeys", tagKeys);
        }

        boolean authenticated = credential != null;
        String principal = authenticated ? credential.principal() : "anonymous";
        String accessKey = authenticated ? credential.accessKey() : null;
        String principalArn = authenticated ? credential.principalArn() : null;
        String accountId = authenticated ? credential.accountId() : null;
        S3SecurityProperties.BucketRule bucketRule = secProps.bucketRule(bucketName);
        String ownerAccount = bucketRule != null ? bucketRule.getOwner() : null;

        S3IamPolicyEngine.PolicyEvalContext evalCtx = new S3IamPolicyEngine.PolicyEvalContext(
            principal, accessKey, principalArn, accountId, authenticated,
            "s3:PutObject", bucketName, resolvedKey, ownerAccount, restrictPublicBuckets, condValues);

        S3IamPolicyEngine.PolicyDecision bpDecision = S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
        if (bucketPolicy != null && !bucketPolicy.isBlank()) {
            bpDecision = S3IamPolicyEngine.evaluateBucketPolicy(bucketPolicy, evalCtx);
            if (bpDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                return new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied", "Access Denied");
            }
        }

        if (!authenticated) {
            if (bpDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                return null;
            }
            if (aclStore != null && !ignorePublicAcls) {
                var bAcl = aclStore.findAclPolicy(bucketName, "__magrathea_bucket_acl__").orElse(null);
                if (S3AclSupport.grantsPermission(bAcl, null, false, false, "WRITE", "FULL_CONTROL")) {
                    return null;
                }
            }
            return new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied", "Access Denied");
        }

        // Signed principal
        if (bpDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
            return null;
        }
        String recOwner = aclStore != null ? aclStore.findBucketOwner(bucketName).orElse(null) : null;
        boolean isBucketOwner = (recOwner != null && recOwner.equals(principal))
            || (ownerAccount != null && ownerAccount.equals(accountId));
        if (isBucketOwner) {
            return null;
        }
        if (authorizer != null && authorizer.authorize(evalCtx, null).allowed()) {
            return null;
        }
        if (aclStore != null) {
            var bAcl = aclStore.findAclPolicy(bucketName, "__magrathea_bucket_acl__").orElse(null);
            if (S3AclSupport.grantsPermission(bAcl, principal, true, ignorePublicAcls, "WRITE", "FULL_CONTROL")) {
                return null;
            }
        }
        return new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied", "Access Denied");
    }

    // ─────────────────────────────────────────────────────
    //  Checksums, Tagging & Encryption helpers
    // ─────────────────────────────────────────────────────

    private static ObjectChecksum verifyPostChecksums(ParsedMultipart parsed) {
        Set<ChecksumValue> values = new LinkedHashSet<>();
        ChecksumAlgorithm primary = null;
        for (ChecksumAlgorithm algo : ChecksumAlgorithm.values()) {
            String headerName = "x-amz-checksum-" + algo.apiName();
            String declared = parsed.firstValue(headerName);
            if (declared == null || declared.isBlank()) {
                continue;
            }
            String actual = computeChecksumBase64(algo, parsed.fileBytes);
            if (!actual.equals(declared.trim())) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "BadDigest",
                    "The " + algo.name() + " checksum you specified did not match what we received.");
            }
            values.add(new ChecksumValue(algo, actual));
            if (primary == null) {
                primary = algo;
            }
        }
        return values.isEmpty() ? ObjectChecksum.of(Set.of()) : ObjectChecksum.of(values, primary.name());
    }

    static String computeChecksumBase64(ChecksumAlgorithm algo, byte[] data) {
        return com.example.magrathea.s3api.adapter.web.headers.S3DeclaredChecksumStreamValidator
            .computeBase64(algo, data);
    }

    private static Map<String, String> parseStrictPostTaggingXml(String xml) {
        try {
            var factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setExpandEntityReferences(false);
            var doc = factory.newDocumentBuilder().parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
            var root = doc.getDocumentElement();
            String rootName = root == null ? null : (root.getLocalName() != null ? root.getLocalName() : root.getNodeName());
            if (!"Tagging".equals(rootName)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "MalformedXML",
                    "The XML you provided was not well-formed or did not validate against our published schema");
            }
            Map<String, String> tags = new LinkedHashMap<>();
            var children = root.getChildNodes();
            boolean sawTagSet = false;
            for (int i = 0; i < children.getLength(); i++) {
                var child = children.item(i);
                if (child.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                String name = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                if (!"TagSet".equals(name)) {
                    throw new PostErrorException(HttpStatus.BAD_REQUEST, "MalformedXML", "Unexpected element: " + name);
                }
                sawTagSet = true;
                var tagNodes = child.getChildNodes();
                for (int j = 0; j < tagNodes.getLength(); j++) {
                    var tn = tagNodes.item(j);
                    if (tn.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                    String tName = tn.getLocalName() != null ? tn.getLocalName() : tn.getNodeName();
                    if (!"Tag".equals(tName)) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "MalformedXML", "Unexpected element: " + tName);
                    }
                    String k = null;
                    String v = null;
                    var kvNodes = tn.getChildNodes();
                    for (int m = 0; m < kvNodes.getLength(); m++) {
                        var kv = kvNodes.item(m);
                        if (kv.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                        String kvName = kv.getLocalName() != null ? kv.getLocalName() : kv.getNodeName();
                        if ("Key".equals(kvName)) k = kv.getTextContent();
                        else if ("Value".equals(kvName)) v = kv.getTextContent();
                        else throw new PostErrorException(HttpStatus.BAD_REQUEST, "MalformedXML", "Unexpected element: " + kvName);
                    }
                    if (k == null || k.isEmpty() || v == null || k.length() > 128 || v.length() > 256 || tags.containsKey(k)) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidTag", "Invalid object tag");
                    }
                    tags.put(k, v);
                    if (tags.size() > 10) {
                        throw new PostErrorException(HttpStatus.BAD_REQUEST, "BadRequest", "Object tags cannot be greater than 10");
                    }
                }
            }
            if (!sawTagSet) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "MalformedXML", "Missing TagSet element");
            }
            return tags;
        } catch (PostErrorException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema");
        }
    }

    private record PostEncryptionPlan(
        String mode,
        String sseAlgo,
        String kmsKeyId,
        S3CustomerEncryptionSupport.ValidatedCustomerKey ssecKey
    ) {}

    private static PostEncryptionPlan resolvePostEncryption(Bucket bucket, ParsedMultipart parsed) {
        String cAlgo = parsed.firstValue("x-amz-server-side-encryption-customer-algorithm");
        String cKey = parsed.firstValue("x-amz-server-side-encryption-customer-key");
        String cMd5 = parsed.firstValue("x-amz-server-side-encryption-customer-key-md5");
        boolean anySseC = cAlgo != null || cKey != null || cMd5 != null;
        if (anySseC) {
            if (S3BucketConfigHandler.isSseCBlocked(bucket)) {
                throw new PostErrorException(HttpStatus.FORBIDDEN, "AccessDenied", "SSE-C is blocked on this bucket");
            }
            if (!"AES256".equals(cAlgo) || isBlank(cKey) || isBlank(cMd5)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid SSE-C encryption fields");
            }
            byte[] keyBytes;
            byte[] md5Bytes;
            try {
                keyBytes = Base64.getDecoder().decode(cKey.trim());
                md5Bytes = Base64.getDecoder().decode(cMd5.trim());
            } catch (IllegalArgumentException bad) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid Base64 SSE-C key");
            }
            if (keyBytes.length != 32 || md5Bytes.length != 16) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument", "Invalid SSE-C key length");
            }
            byte[] actualMd5;
            try {
                actualMd5 = MessageDigest.getInstance("MD5").digest(keyBytes);
            } catch (Exception ex) {
                throw new IllegalStateException(ex);
            }
            if (!MessageDigest.isEqual(actualMd5, md5Bytes)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument", "SSE-C key MD5 mismatch");
            }
            var validated = new S3CustomerEncryptionSupport.ValidatedCustomerKey(
                new SecretKeySpec(keyBytes, "AES"), md5Bytes, Base64.getEncoder().encodeToString(md5Bytes));
            return new PostEncryptionPlan("SSE-C", null, null, validated);
        }

        String sse = parsed.firstValue("x-amz-server-side-encryption");
        String kmsKeyId = parsed.firstValue("x-amz-server-side-encryption-aws-kms-key-id");
        if (!isBlank(sse)) {
            if (!"AES256".equals(sse) && !"aws:kms".equals(sse) && !"aws:kms:dsse".equals(sse)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-server-side-encryption value");
            }
            if ("AES256".equals(sse) && !isBlank(kmsKeyId)) {
                throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "KMS key id is not valid with AES256");
            }
            String mode = "AES256".equals(sse) ? "SSE-S3" : "SSE-KMS";
            return new PostEncryptionPlan(mode, sse, isBlank(kmsKeyId) ? null : kmsKeyId.trim(), null);
        }
        if (!isBlank(kmsKeyId)) {
            throw new PostErrorException(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "x-amz-server-side-encryption-aws-kms-key-id requires aws:kms");
        }
        if (bucket.bucketConfig() != null) {
            Optional<BucketEncryptionConfiguration> defEnc = bucket.bucketConfig()
                .getEncryptionConfiguration().filter(BucketEncryptionConfiguration::hasEncryption);
            if (defEnc.isPresent()) {
                var cfg = defEnc.get();
                String algo = ("aws:kms".equalsIgnoreCase(cfg.algorithm()) || "AWS_KMS".equalsIgnoreCase(cfg.algorithm()))
                    ? "aws:kms" : "AES256";
                String mode = "AES256".equals(algo) ? "SSE-S3" : "SSE-KMS";
                return new PostEncryptionPlan(mode, algo, isBlank(cfg.kmsKeyId()) ? null : cfg.kmsKeyId(), null);
            }
        }
        return new PostEncryptionPlan("NONE", null, null, null);
    }

    // ─────────────────────────────────────────────────────
    //  Low-level RFC-7578 multipart/form-data parser
    // ─────────────────────────────────────────────────────

    private record FormField(String name, String value) {}

    private static final class ParsedMultipart {
        final List<FormField> fields = new ArrayList<>();
        final Map<String, String> byLowerName = new LinkedHashMap<>();
        byte[] fileBytes;
        String fileName;
        String fileContentType;

        String firstValue(String name) {
            return byLowerName.get(name.toLowerCase(Locale.ROOT));
        }
    }

    private static String extractBoundary(String contentType) {
        if (contentType == null) return null;
        for (String param : contentType.split(";")) {
            String trimmed = param.trim();
            if (trimmed.toLowerCase(Locale.ROOT).startsWith("boundary=")) {
                String val = trimmed.substring("boundary=".length()).trim();
                if (val.length() >= 2 && val.startsWith("\"") && val.endsWith("\"")) {
                    val = val.substring(1, val.length() - 1);
                }
                return val;
            }
        }
        return null;
    }

    private static ParsedMultipart parseMultipart(byte[] body, String boundary) {
        byte[] delim = ("--" + boundary).getBytes(StandardCharsets.ISO_8859_1);
        int pos = indexOfBytes(body, delim, 0);
        if (pos < 0) {
            throw new IllegalArgumentException("Missing multipart boundary");
        }
        ParsedMultipart parsed = new ParsedMultipart();
        while (pos >= 0) {
            int afterDelim = pos + delim.length;
            if (afterDelim + 1 < body.length && body[afterDelim] == '-' && body[afterDelim + 1] == '-') {
                break; // closing boundary
            }
            if (afterDelim + 1 < body.length && body[afterDelim] == '\r' && body[afterDelim + 1] == '\n') {
                afterDelim += 2;
            } else if (afterDelim < body.length && body[afterDelim] == '\n') {
                afterDelim += 1;
            }
            int nextDelim = indexOfBytes(body, delim, afterDelim);
            if (nextDelim < 0) {
                throw new IllegalArgumentException("Unterminated multipart section");
            }
            int partEnd = nextDelim;
            if (partEnd >= afterDelim + 2 && body[partEnd - 2] == '\r' && body[partEnd - 1] == '\n') {
                partEnd -= 2;
            } else if (partEnd >= afterDelim + 1 && body[partEnd - 1] == '\n') {
                partEnd -= 1;
            }

            int headerSep = indexOfBytes(body, new byte[]{'\r', '\n', '\r', '\n'}, afterDelim);
            int headerSepLen = 4;
            if (headerSep < 0 || headerSep > partEnd) {
                headerSep = indexOfBytes(body, new byte[]{'\n', '\n'}, afterDelim);
                headerSepLen = 2;
            }
            if (headerSep < 0 || headerSep > partEnd) {
                throw new IllegalArgumentException("Malformed multipart headers");
            }
            String headerBlock = new String(body, afterDelim, headerSep - afterDelim, StandardCharsets.UTF_8);
            int dataStart = headerSep + headerSepLen;
            int dataLen = Math.max(0, partEnd - dataStart);

            String contentDisposition = null;
            String partContentType = null;
            for (String hLine : headerBlock.split("\\r?\\n")) {
                int colon = hLine.indexOf(':');
                if (colon <= 0) continue;
                String hName = hLine.substring(0, colon).trim().toLowerCase(Locale.ROOT);
                String hVal = hLine.substring(colon + 1).trim();
                if ("content-disposition".equals(hName)) {
                    contentDisposition = hVal;
                } else if ("content-type".equals(hName)) {
                    partContentType = hVal;
                }
            }
            if (contentDisposition == null) {
                throw new IllegalArgumentException("Missing Content-Disposition header in multipart part");
            }
            Matcher nameMatcher = CONTENT_DISP_NAME.matcher(contentDisposition);
            if (!nameMatcher.find()) {
                throw new IllegalArgumentException("Missing field name in Content-Disposition");
            }
            String fieldName = nameMatcher.group(1).replace("\\\"", "\"");
            if ("file".equalsIgnoreCase(fieldName)) {
                Matcher fnMatcher = CONTENT_DISP_FILENAME.matcher(contentDisposition);
                if (fnMatcher.find()) {
                    parsed.fileName = fnMatcher.group(1).replace("\\\"", "\"");
                }
                parsed.fileContentType = partContentType;
                parsed.fileBytes = new byte[dataLen];
                System.arraycopy(body, dataStart, parsed.fileBytes, 0, dataLen);
                // AWS S3 POST spec: ignore all fields appearing after 'file'
                break;
            }
            String val = new String(body, dataStart, dataLen, StandardCharsets.UTF_8);
            parsed.fields.add(new FormField(fieldName, val));
            parsed.byLowerName.putIfAbsent(fieldName.toLowerCase(Locale.ROOT), val);
            pos = nextDelim;
        }
        return parsed;
    }

    private static int indexOfBytes(byte[] haystack, byte[] needle, int from) {
        outer:
        for (int i = from; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    // ─────────────────────────────────────────────────────
    //  Small utilities
    // ─────────────────────────────────────────────────────

    private static String resolvePolicyFieldValue(
            String fieldLower, String bucketName, String resolvedKey, ParsedMultipart parsed) {
        if ("bucket".equals(fieldLower)) {
            return bucketName;
        }
        if ("key".equals(fieldLower)) {
            return resolvedKey;
        }
        return parsed.firstValue(fieldLower);
    }

    private static String unescapePolicyValue(String raw) {
        return raw == null ? "" : raw;
    }

    private static long parseNonNegativeLong(JsonNode node) {
        if (node == null) return -1L;
        if (node.isIntegralNumber()) {
            return node.asLong(-1L);
        }
        if (node.isString()) {
            try {
                return Long.parseLong(node.asString().trim());
            } catch (NumberFormatException ex) {
                return -1L;
            }
        }
        return -1L;
    }

    private static boolean isBlockPublicAclsEnabled(Bucket bucket) {
        return bucket != null && bucket.bucketConfig() != null
            && bucket.bucketConfig().getPublicAccessBlockConfiguration()
                .map(PublicAccessBlockConfiguration::blockPublicAcls)
                .orElse(false);
    }

    private static S3AclSupport.CanonicalIdentity resolveOwnerIdentity(S3ObjectAclStore aclStore, String bucketName) {
        String owner = aclStore != null ? aclStore.findBucketOwner(bucketName).orElse(null) : null;
        return S3AclSupport.identityForPrincipal(owner);
    }

    private static String buildObjectLocation(ServerRequest request, String bucket, String key) {
        var uri = request.uri();
        String scheme = uri.getScheme() != null ? uri.getScheme() : "http";
        String host = request.headers().firstHeader("Host");
        if (host == null || host.isBlank()) {
            host = uri.getHost() + (uri.getPort() > 0 ? ":" + uri.getPort() : "");
        }
        return scheme + "://" + host + "/" + bucket + "/" + key;
    }

    private static String hmacSha1Base64(String secretKey, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA1");
            mac.init(new SecretKeySpec(secretKey.getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
            return Base64.getEncoder().encodeToString(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception ex) {
            throw new IllegalStateException("HmacSHA1 unavailable", ex);
        }
    }

    private static byte[] deriveSigV4SigningKey(String secretKey, String dateStamp, String region, String service) {
        byte[] kDate = hmacSha256(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), dateStamp);
        byte[] kRegion = hmacSha256(kDate, region);
        byte[] kService = hmacSha256(kRegion, service);
        return hmacSha256(kService, "aws4_request");
    }

    private static byte[] hmacSha256(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception ex) {
            throw new IllegalStateException("HmacSHA256 unavailable", ex);
        }
    }

    private static String hmacSha256Hex(byte[] key, String data) {
        return HexFormat.of().formatHex(hmacSha256(key, data));
    }

    private static String md5Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(data));
        } catch (Exception ex) {
            throw new IllegalStateException("MD5 unavailable", ex);
        }
    }

    private static boolean constantTimeEquals(String a, String b) {
        if (a == null || b == null) return false;
        return MessageDigest.isEqual(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] intToBigEndian(int v) {
        return new byte[]{(byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v};
    }

    private static byte[] longToBigEndian(long v) {
        return new byte[]{
            (byte) (v >>> 56), (byte) (v >>> 48), (byte) (v >>> 40), (byte) (v >>> 32),
            (byte) (v >>> 24), (byte) (v >>> 16), (byte) (v >>> 8), (byte) v
        };
    }

    private static void putIfPresent(Map<String, String> target, String key, String value) {
        if (value != null && !value.isBlank()) {
            target.put(key, value);
        }
    }

    private static String firstNonBlank(String a, String b) {
        if (a != null && !a.isBlank()) return a;
        if (b != null && !b.isBlank()) return b;
        return null;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String urlEncode(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String escapeXml(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace("\"", "&quot;").replace("'", "&apos;");
    }

    private static final class PostErrorException extends RuntimeException {
        final HttpStatus status;
        final String code;
        final String message;

        PostErrorException(HttpStatus status, String code, String message) {
            super(message);
            this.status = status;
            this.code = code;
            this.message = message;
        }
    }
}
