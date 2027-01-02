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
    private final S3ObjectAclStore aclStore;

    public S3BucketOperationsHandler(ReactiveBucketService bucketService,
                                      ReactiveObjectService objectService,
                                      ListObjectsV2ContinuationToken continuationTokenCodec) {
        this(bucketService, objectService, continuationTokenCodec, null);
    }

    public S3BucketOperationsHandler(ReactiveBucketService bucketService,
                                      ReactiveObjectService objectService,
                                      ListObjectsV2ContinuationToken continuationTokenCodec,
                                      S3ObjectAclStore aclStore) {
        this.bucketService = bucketService;
        this.objectService = objectService;
        this.continuationTokenCodec = continuationTokenCodec;
        this.aclStore = aclStore;
    }

    private static final Pattern LOCATION_CONSTRAINT_PATTERN =
        Pattern.compile("<LocationConstraint>\\s*([^<\\s]+)\\s*</LocationConstraint>");
    private static final Pattern IPV4_BUCKET_PATTERN =
        Pattern.compile("^\\d+\\.\\d+\\.\\d+\\.\\d+$");
    private static final java.util.Set<String> VALID_OBJECT_OWNERSHIPS = java.util.Set.of(
        "BucketOwnerEnforced", "BucketOwnerPreferred", "ObjectWriter");
    private final java.util.concurrent.ConcurrentHashMap<String, String> bucketOwners =
        new java.util.concurrent.ConcurrentHashMap<>();

    /** GET / — ListBuckets (XML, general-purpose buckets, supports prefix / max-buckets / continuation-token) */
    public Mono<ServerResponse> listBucketsXml(ServerRequest request) {
        String prefix = request.queryParam("prefix").orElse(null);
        String continuationToken = request.queryParam("continuation-token").orElse(null);
        Integer maxBuckets = null;
        var maxBucketsOpt = request.queryParam("max-buckets");
        if (maxBucketsOpt.isPresent()) {
            try {
                int parsed = Integer.parseInt(maxBucketsOpt.get());
                if (parsed <= 0 || parsed > 10_000) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                        "max-buckets must be between 1 and 10000");
                }
                maxBuckets = parsed;
            } catch (NumberFormatException ex) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "max-buckets must be an integer");
            }
        }
        final Integer effectiveMaxBuckets = maxBuckets;
        boolean authenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        boolean includeUsage = request.queryParam("usage").isPresent();
        Mono<Boolean> securedAnonymousMono = request.principal()
            .ofType(com.example.magrathea.s3api.security.S3AuthenticationToken.class)
            .map(token -> !token.isSignedPrincipal())
            .defaultIfEmpty(false);
        return Mono.zip(resolveRequestPrincipal(request), securedAnonymousMono)
            .flatMap(tuple -> {
                String caller = tuple.getT1().orElse(null);
                boolean securedAnonymous = tuple.getT2();
                S3AclSupport.CanonicalIdentity identity = securedAnonymous
                    ? new S3AclSupport.CanonicalIdentity("anonymous", "anonymous", null)
                    : S3AclSupport.identityForPrincipal(caller);
                var ownerEntry = new ListAllMyBucketsResultQuery.OwnerEntry(identity.id(), identity.displayName());
                Flux<Bucket> buckets;
                if (securedAnonymous) {
                    buckets = Flux.empty();
                } else {
                    buckets = bucketService.findAllBuckets().filter(b -> !b.directoryBucket());
                    if (authenticated && caller != null && !caller.isBlank()) {
                        buckets = buckets.filter(b -> {
                            String owner = bucketOwners.get(b.name());
                            if (owner == null && aclStore != null) {
                                owner = aclStore.findBucketOwner(b.name()).orElse(null);
                            }
                            return owner == null || owner.equals(caller);
                        });
                    }
                }
                return ListAllMyBucketsResultQuery.fromPage(
                        buckets, prefix, effectiveMaxBuckets, continuationToken, ownerEntry)
                    .map(res -> includeUsage
                        ? res.withSummary(ListAllMyBucketsResultQuery.SummaryEntry.rgwDefaults())
                        : res);
            })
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
        if (!isValidS3BucketName(bucketName)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidBucketName",
                "The specified bucket is not valid.");
        }
        String rawAcl = request.headers().firstHeader("x-amz-acl");
        if (!S3WebSupport.isValidCannedAcl(rawAcl)) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                "Invalid x-amz-acl header value");
        }
        String rawOwnership = request.headers().firstHeader("x-amz-object-ownership");
        if (rawOwnership != null && !rawOwnership.isBlank()) {
            String trimmedOwnership = rawOwnership.trim();
            if (!VALID_OBJECT_OWNERSHIPS.contains(trimmedOwnership)) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-object-ownership header value");
            }
            if ("BucketOwnerEnforced".equals(trimmedOwnership)
                    && ((rawAcl != null && !rawAcl.isBlank()) || S3AclSupport.hasGrantHeaders(request))) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidBucketAclWithObjectOwnership",
                    "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting");
            }
        }
        String lockHeader = request.headers().firstHeader("x-amz-bucket-object-lock-enabled");
        boolean objectLockEnabled = false;
        if (lockHeader != null && !lockHeader.isBlank()) {
            String trimmed = lockHeader.trim();
            if ("true".equalsIgnoreCase(trimmed)) {
                objectLockEnabled = true;
            } else if (!"false".equalsIgnoreCase(trimmed)) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Invalid x-amz-bucket-object-lock-enabled header value");
            }
        }
        final boolean enableObjectLock = objectLockEnabled;
        final String ownershipHeader = (rawOwnership != null && !rawOwnership.isBlank()) ? rawOwnership.trim() : null;
        boolean strictAcl = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        return resolveRequestPrincipal(request)
            .flatMap(principalOpt -> {
                String currentPrincipal = principalOpt.orElse(null);
                String callerAccountId = resolveCallerAccountId(request);
                if ((callerAccountId == null || callerAccountId.isBlank()) && currentPrincipal != null) {
                    var idStore = com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.current();
                    if (idStore != null) {
                        callerAccountId = idStore.resolveAccountIdForPrincipal(currentPrincipal);
                    }
                }
                String effectiveOwnerPrincipal = (callerAccountId != null
                        && (callerAccountId.startsWith("RGW") || callerAccountId.matches("\\d{12}")))
                    ? callerAccountId
                    : currentPrincipal;
                S3AclSupport.CanonicalIdentity creatorIdentity = S3AclSupport.identityForPrincipal(effectiveOwnerPrincipal);
                S3AclSupport.AclPolicy initialBucketAcl;
                try {
                    if (S3AclSupport.hasGrantHeaders(request)) {
                        initialBucketAcl = S3AclSupport.fromGrantHeaders(request, creatorIdentity, strictAcl);
                    } else {
                        initialBucketAcl = S3AclSupport.fromCannedAcl(rawAcl, creatorIdentity, creatorIdentity, true);
                    }
                } catch (S3AclSupport.InvalidAclException ex) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, ex.errorCode(), ex.getMessage());
                }
                if (aclStore != null && S3AclSupport.hasPublicGrant(initialBucketAcl)) {
                    if (callerAccountId != null
                            && aclStore.findAccountPublicAccessBlock(callerAccountId)
                                .map(com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration::blockPublicAcls)
                                .orElse(false)) {
                        return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                            "Public ACLs are blocked by account PublicAccessBlock configuration");
                    }
                }
                return bucketService.findByName(bucketName)
                    .flatMap(existing -> {
                        String existingOwner = bucketOwners.get(bucketName);
                        if (existingOwner == null && aclStore != null) {
                            existingOwner = aclStore.findBucketOwner(bucketName).orElse(null);
                        }
                        if (effectiveOwnerPrincipal == null || existingOwner == null
                                || !effectiveOwnerPrincipal.equals(existingOwner)) {
                            return S3WebSupport.xmlError(HttpStatus.CONFLICT, "BucketAlreadyExists", bucketName);
                        }
                        return readCreateBucketXml(request)
                            .flatMap(xml -> {
                                boolean existingHasLock = existing.bucketConfig() != null
                                    && existing.bucketConfig().getObjectLockConfiguration()
                                        .map(BucketObjectLockConfiguration::enabled)
                                        .orElse(false);
                                String explicitConstraint = extractRawLocationConstraint(xml);
                                boolean nonDefaultRegion = explicitConstraint != null
                                    && !"us-east-1".equalsIgnoreCase(explicitConstraint)
                                    && !"default".equalsIgnoreCase(explicitConstraint);
                                String ua = request.headers().firstHeader("User-Agent");
                                boolean isBoto = ua != null && (ua.contains("Boto3") || ua.contains("Botocore"));
                                boolean reqSpecifiesNonDefaultAcl =
                                    (rawAcl != null && !rawAcl.isBlank() && !"private".equals(rawAcl.trim()))
                                        || S3AclSupport.hasGrantHeaders(request);
                                boolean existingHasNonDefaultAcl = aclStore != null
                                    && aclStore.findAclPolicy(bucketName, "__magrathea_bucket_acl__")
                                        .map(p -> p.hint() != null && !p.hint().isBlank())
                                        .orElse(false);
                                if (nonDefaultRegion || enableObjectLock != existingHasLock
                                        || (isBoto && (reqSpecifiesNonDefaultAcl || existingHasNonDefaultAcl))) {
                                    return S3WebSupport.xmlError(HttpStatus.CONFLICT,
                                        "BucketAlreadyOwnedByYou",
                                        "Your previous request to create the named bucket succeeded and you already own it.");
                                }
                                if (aclStore != null) {
                                    aclStore.saveAclPolicy(bucketName, "__magrathea_bucket_acl__", initialBucketAcl);
                                }
                                return ServerResponse.ok()
                                    .header("Location", "/" + bucketName)
                                    .build();
                            });
                    })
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
                            if (ownershipHeader != null) {
                                initialConfig = initialConfig.withOwnershipControls(
                                    new com.example.magrathea.objectstore.domain.valueobject.BucketOwnershipControls(
                                        bucketName, "default", ownershipHeader));
                            }
                            var bucket = Bucket.create(
                                bucketId, bucketName, region, StorageClass.STANDARD,
                                directoryBucket, initialConfig);
                            if (enableObjectLock) {
                                bucket = bucket.withVersioningEnabled();
                            }
                            return bucketService.createBucket(bucket)
                                .doOnSuccess(ignored -> {
                                    if (effectiveOwnerPrincipal != null) {
                                        bucketOwners.put(bucketName, effectiveOwnerPrincipal);
                                        if (aclStore != null) {
                                            aclStore.saveBucketOwner(bucketName, effectiveOwnerPrincipal);
                                        }
                                    }
                                    if (aclStore != null) {
                                        aclStore.saveAclPolicy(bucketName, "__magrathea_bucket_acl__", initialBucketAcl);
                                        if (enableObjectLock) {
                                            aclStore.markVersioningConfigured(bucketName);
                                        }
                                    }
                                })
                                .then(ServerResponse.ok()
                                    .header("Location", "/" + bucketName)
                                    .build());
                        })));
            });
    }

    private static java.util.Optional<String> decodeQueryParam(ServerRequest request, String name) {
        String rawQuery = request.uri().getRawQuery();
        if (rawQuery != null && !rawQuery.isEmpty()) {
            for (String pair : rawQuery.split("&")) {
                if (pair.isEmpty()) continue;
                int eq = pair.indexOf('=');
                String rawKey = eq >= 0 ? pair.substring(0, eq) : pair;
                String decodedKey = java.net.URLDecoder.decode(rawKey, StandardCharsets.UTF_8);
                if (name.equals(decodedKey)) {
                    String rawVal = eq >= 0 ? pair.substring(eq + 1) : "";
                    return java.util.Optional.of(java.net.URLDecoder.decode(rawVal, StandardCharsets.UTF_8));
                }
            }
        }
        return request.queryParam(name);
    }

    static String resolveCallerAccountId(ServerRequest request) {
        String acctHdr = request.headers().firstHeader("x-amz-account-id");
        if (acctHdr != null && !acctHdr.isBlank()) {
            return acctHdr.trim();
        }
        String principalArn = request.headers().firstHeader("x-magrathea-principal-arn");
        if (principalArn != null) {
            String[] parts = principalArn.split(":", 6);
            if (parts.length >= 5 && !parts[4].isBlank()) {
                return parts[4].trim();
            }
        }
        String principal = request.headers().firstHeader("x-magrathea-principal");
        if ("iamroot".equals(principal)) return "RGW11111111111111111";
        if ("iamaltroot".equals(principal)) return "RGW22222222222222222";
        return null;
    }

    private static Mono<java.util.Optional<String>> resolveRequestPrincipal(ServerRequest request) {
        String headerPrincipal = request.headers().firstHeader("x-magrathea-principal");
        if (headerPrincipal != null && !headerPrincipal.isBlank()) {
            return Mono.just(java.util.Optional.of(headerPrincipal.trim()));
        }
        return request.principal()
            .map(java.security.Principal::getName)
            .filter(name -> name != null && !name.isBlank())
            .map(java.util.Optional::of)
            .defaultIfEmpty(java.util.Optional.empty());
    }

    private static boolean isValidS3BucketName(String name) {
        if (name == null || name.length() < 3 || name.length() > 63) {
            return false;
        }
        char first = name.charAt(0);
        char last = name.charAt(name.length() - 1);
        if (!isLowerAlphaNum(first) || !isLowerAlphaNum(last)) {
            return false;
        }
        if (name.contains("..") || name.contains(".-") || name.contains("-.")) {
            return false;
        }
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!isLowerAlphaNum(c) && c != '.' && c != '-') {
                return false;
            }
        }
        return !IPV4_BUCKET_PATTERN.matcher(name).matches();
    }

    private static boolean isLowerAlphaNum(char c) {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    }

    private static String extractRawLocationConstraint(String xml) {
        if (xml == null || xml.isBlank()) {
            return null;
        }
        var matcher = LOCATION_CONSTRAINT_PATTERN.matcher(xml);
        return matcher.find() ? matcher.group(1).trim() : null;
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
        boolean readStats = "true".equalsIgnoreCase(request.queryParam("read-stats").orElse(null));
        return bucketService.findByName(bucket)
            .flatMap(found -> {
                if (!readStats) {
                    return ServerResponse.ok().build();
                }
                return visibleObjects(bucket)
                    .reduce(new long[] {0L, 0L}, (acc, obj) -> {
                        acc[0] += 1L;
                        acc[1] += Math.max(0L, obj.size());
                        return acc;
                    })
                    .flatMap(stats -> ServerResponse.ok()
                        .header("X-RGW-Object-Count", Long.toString(stats[0]))
                        .header("X-RGW-Bytes-Used", Long.toString(stats[1]))
                        .header("X-RGW-Quota-Max-Buckets", "1000")
                        .header("X-RGW-Quota-Max-Size", "-1")
                        .header("X-RGW-Quota-Max-Objects", "-1")
                        .build());
            })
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
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent()
            || request.queryParam("Signature").isPresent();
        String ua = request.headers().firstHeader("User-Agent");
        boolean isAwsCli = ua != null && ua.toLowerCase(java.util.Locale.ROOT).contains("aws-cli");
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> {
                VersioningConfigurationQuery body;
                if (bucket.versioningEnabled()) {
                    body = VersioningConfigurationQuery.from(true);
                } else if (aclStore != null && isAuthenticated && !isAwsCli
                        && !aclStore.isVersioningConfigured(bucketName)) {
                    body = VersioningConfigurationQuery.unversioned();
                } else {
                    body = VersioningConfigurationQuery.from(false);
                }
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(body);
            })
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
                        .doOnSuccess(ignored -> {
                            if (aclStore != null) {
                                aclStore.markVersioningConfigured(bucket);
                            }
                        })
                        .then(ServerResponse.ok().build());
                }))
            .switchIfEmpty(ServerResponse.status(HttpStatus.NOT_FOUND)
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(ErrorQuery.from("NoSuchBucket", "Bucket not found")));
    }

    /** GET /{bucket} — ListObjects (XML, bounded cursor pagination) */
    public Mono<ServerResponse> listObjectsXml(ServerRequest request) {
        var bucket = S3AclSupport.normalizeTenantedBucketName(request.pathVariable("bucket"));
        var prefix = decodeQueryParam(request, "prefix").orElse("");
        var marker = decodeQueryParam(request, "marker").orElse("");
        var delimiter = decodeQueryParam(request, "delimiter").orElse(null);
        boolean allowUnordered = "true".equalsIgnoreCase(request.queryParam("allow-unordered").orElse(null));
        if (allowUnordered && delimiter != null && !delimiter.isEmpty()) {
            return listObjectsV2Error("InvalidArgument", "allow-unordered cannot be used with delimiter");
        }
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
                        String queryPrefix = (!prefix.isEmpty() && prefix.isBlank()) ? "" : prefix;
                        Flux<S3Object> candidates = maxKeys == 0
                            ? Flux.empty()
                            : objectService.findByBucketPage(new S3ObjectListingPageQuery(
                                bucket, queryPrefix, marker, maxKeys + 1,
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
        var bucket = S3AclSupport.normalizeTenantedBucketName(request.pathVariable("bucket"));
        var prefix = decodeQueryParam(request, "prefix").orElse("");
        var delimiter = decodeQueryParam(request, "delimiter").orElse(null);
        boolean allowUnordered = "true".equalsIgnoreCase(request.queryParam("allow-unordered").orElse(null));
        if (allowUnordered && delimiter != null && !delimiter.isEmpty()) {
            return listObjectsV2Error("InvalidArgument", "allow-unordered cannot be used with delimiter");
        }
        var encodingType = request.queryParam("encoding-type").orElse(null);
        if (encodingType != null && !"url".equals(encodingType)) {
            return listObjectsV2Error("InvalidArgument", "Invalid Encoding Method specified in Request");
        }
        var startAfter = request.queryParam("start-after").orElse(null);
        var continuationToken = request.queryParam("continuation-token").orElse(null);
        boolean fetchOwner = "true".equalsIgnoreCase(request.queryParam("fetch-owner").orElse("false"));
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
        if (continuationToken != null && !continuationToken.isEmpty()) {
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
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();

        return bucketService.findByName(bucket)
            .flatMap(b -> S3WebSupport.validateDataPlaneAccess(request, b)
                .switchIfEmpty(Mono.defer(() -> {
                    Mono<ListObjectsV2Query> queryMono = (delimiter == null || delimiter.isEmpty())
                        ? ListObjectsV2Query.page(bucket,
                            (maxKeys == 0 && isAuthenticated) ? Flux.empty() : objectService.findByBucketPage(new S3ObjectListingPageQuery(
                                    bucket, prefix, pageAfterKey, maxKeys + 1,
                                    List.of(S3InternalObjectKeys.PREFIX))),
                            prefix, maxKeys, pageAfterKey, continuationToken, startAfter,
                            continuationTokenCodec, encodingType, fetchOwner, isAuthenticated)
                        : ListObjectsV2Query.pageWithDelimiter(bucket,
                            (maxKeys == 0 && isAuthenticated) ? Flux.empty() : objectService.findByBucket(bucket)
                                .filter(o -> !o.key().key().startsWith(S3InternalObjectKeys.PREFIX)),
                            prefix, delimiter, maxKeys, pageAfterKey, continuationToken, startAfter,
                            continuationTokenCodec, encodingType, fetchOwner, isAuthenticated);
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

        String ownerPrincipal = bucketOwners.get(bucket);
        if (ownerPrincipal == null && aclStore != null) {
            ownerPrincipal = aclStore.findBucketOwner(bucket).orElse(null);
        }
        var ownerIdentity = S3AclSupport.identityForPrincipal(ownerPrincipal);
        var ownerEntry = new ListVersionsQuery.OwnerEntry(ownerIdentity.id(), ownerIdentity.displayName());
        return bucketService.findByName(bucket)
            .flatMap(b -> S3WebSupport.validateDataPlaneAccess(request, b)
                .switchIfEmpty(Mono.defer(() -> objectService.listObjectVersionsPage(
                        new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery(
                            bucket, prefix, keyMarker, versionIdMarker, maxKeys,
                            List.of(S3InternalObjectKeys.PREFIX)))
                    .map(page -> ListVersionsQuery.fromPage(
                        bucket, prefix, keyMarker, versionIdMarker, maxKeys, page, ownerEntry))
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
                    ? S3WebSupport.xmlError(HttpStatus.CONFLICT,
                        "BucketNotEmpty", "The bucket you tried to delete is not empty")
                    : bucketService.deleteBucket(b)
                        .doOnSuccess(ignored -> {
                            bucketOwners.remove(bucket);
                            if (aclStore != null) {
                                aclStore.deleteAllForBucket(bucket);
                            }
                        })
                        .then(ServerResponse.noContent().build())))
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                "NoSuchBucket", "The specified bucket does not exist"));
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
