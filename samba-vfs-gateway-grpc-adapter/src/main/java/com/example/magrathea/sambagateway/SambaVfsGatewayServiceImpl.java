package com.example.magrathea.sambagateway;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectNotFoundException;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.sambagateway.protocol.v1.*;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.ports.AuthorizationDecisionPort;

/**
 * Pure peer Samba VFS gateway inbound adapter (G11, D07, ADR 0124 &amp; ADR 0136).
 *
 * <p>Points exclusively to {@link ReactiveBucketService}, {@link ReactiveObjectService},
 * {@link ReactiveMultipartUploadService}, and {@link ObjectStoreAuthorizerPort} from
 * {@code object-store-reactive-application}, with zero compile or runtime dependency on
 * {@code s3-reactive-api-adapter} or {@code webdav-reactive-api-adapter}. Every RPC maps
 * strictly 1-to-1 to an AWS S3 application counterpart.</p>
 */
public final class SambaVfsGatewayServiceImpl extends SambaVfsGatewayServiceGrpc.SambaVfsGatewayServiceImplBase {

    public static final String INGRESS_CHANNEL = "samba-vfs-gateway";
    public static final String XATTR_META_PREFIX = "x-amz-meta-xattr-";
    private static final String LOCK_TOKEN_META = "x-amz-meta-magrathea-lock-token";
    private static final String LOCK_OWNER_META = "x-amz-meta-magrathea-lock-owner";
    private static final String LOCK_EXPIRES_META = "x-amz-meta-magrathea-lock-expires-at";

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final SambaMultipartStagingSupport multipartStaging;
    private final AuthorizationDecisionPort<Map<String, String>, String> authorizer;
    private final HmacDelegatedContextVerifier delegationVerifier;
    private final SambaGatewayProperties properties;

    public SambaVfsGatewayServiceImpl(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartService,
            AuthorizationDecisionPort<Map<String, String>, String> authorizer,
            HmacDelegatedContextVerifier delegationVerifier,
            SambaGatewayProperties properties,
            Path stagingRoot) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.multipartStaging = new SambaMultipartStagingSupport(
                Objects.requireNonNull(multipartService, "multipartService must not be null"),
                objectService,
                Objects.requireNonNull(stagingRoot, "stagingRoot must not be null"));
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer must not be null");
        this.delegationVerifier = Objects.requireNonNull(delegationVerifier, "delegationVerifier must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    SambaGatewayProperties properties() {
        return properties;
    }

    // ── Reactive Core Operations (shared identically by gRPC and Binary TCP VFS Server) ──

    public Mono<StatResponse> statReactive(StatRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String action = key.isEmpty() ? "s3:ListBucket" : "s3:GetObject";
        return runGuarded(request.getDelegation(), bucket, key, action, identity -> {
            if (bucket.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket is required").asRuntimeException());
            }
            if (key.isEmpty()) {
                return bucketService.findByName(bucket)
                        .map(b -> StatResponse.newBuilder()
                                .setExists(true)
                                .setKind(EntryKind.ENTRY_KIND_DIRECTORY)
                                .setSizeBytes(0L)
                                .setMtimeEpochSec(0L)
                                .build())
                        .switchIfEmpty(Mono.just(StatResponse.newBuilder().setExists(false).build()));
            }
            ObjectKey objKey = ObjectKey.of(bucket, key);
            return objectService.findByBucketAndKey(objKey)
                    .map(obj -> {
                        boolean dirMarker = key.endsWith("/") && obj.size() == 0L;
                        Map<String, String> cleanMeta = new LinkedHashMap<>();
                        obj.userMetadata().forEach((mk, mv) -> {
                            if (!mk.toLowerCase(Locale.ROOT).startsWith("x-amz-meta-magrathea-lock-")) {
                                cleanMeta.put(mk, mv);
                            }
                        });
                        return StatResponse.newBuilder()
                                .setExists(true)
                                .setKind(dirMarker ? EntryKind.ENTRY_KIND_DIRECTORY : EntryKind.ENTRY_KIND_FILE)
                                .setSizeBytes(obj.size())
                                .setMtimeEpochSec(obj.createdAt().toEpochSecond())
                                .setEtag(obj.etag() == null ? "" : obj.etag())
                                .putAllUserMetadata(cleanMeta)
                                .build();
                    })
                    .switchIfEmpty(Mono.defer(() -> {
                        String dirPrefix = key.endsWith("/") ? key : key + "/";
                        return objectService.findByBucketPage(
                                        new S3ObjectListingPageQuery(
                                                bucket, dirPrefix, "", 1, List.of(".magrathea-internal/")))
                                .hasElements()
                                .map(isDir -> Boolean.TRUE.equals(isDir)
                                        ? StatResponse.newBuilder()
                                                .setExists(true)
                                                .setKind(EntryKind.ENTRY_KIND_DIRECTORY)
                                                .build()
                                        : StatResponse.newBuilder().setExists(false).build());
                    }));
        });
    }

    public Mono<MakeDirResponse> makeDirReactive(MakeDirRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        if (bucket.isEmpty()) {
            return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket is required").asRuntimeException());
        }
        if (key.isEmpty()) {
            return runGuarded(request.getDelegation(), bucket, "", "s3:CreateBucket", identity ->
                    bucketService.findByName(bucket)
                            .flatMap(existing -> Mono.just(MakeDirResponse.newBuilder().setCreated(false).build()))
                            .switchIfEmpty(Mono.defer(() -> bucketService.createBucket(
                                            Bucket.create(Bucket.Id.generate(), bucket, Region.US_EAST_1, StorageClass.STANDARD))
                                    .thenReturn(MakeDirResponse.newBuilder().setCreated(true).build()))));
        }
        String dirKey = key.endsWith("/") ? key : key + "/";
        return runGuarded(request.getDelegation(), bucket, dirKey, "s3:PutObject", identity ->
                objectService.verifyBucketExists(bucket)
                        .then(objectService.findByBucketAndKey(ObjectKey.of(bucket, dirKey)))
                        .flatMap(existing -> Mono.just(MakeDirResponse.newBuilder().setCreated(false).build()))
                        .switchIfEmpty(Mono.defer(() -> objectService.saveVersionedObjectWithContent(
                                        ObjectKey.of(bucket, dirKey),
                                        StorageClass.STANDARD.name(),
                                        ObjectChecksum.of(Set.of()),
                                        null,
                                        "application/x-directory",
                                        0L,
                                        Map.of("x-amz-meta-directory-marker", "true"),
                                        Flux.empty(),
                                        ConditionalWritePrecondition.unconditional())
                                .thenReturn(MakeDirResponse.newBuilder().setCreated(true).build()))));
    }

    public Mono<ListDirResponse> listDirReactive(ListDirRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String prefix = normalizePrefix(request.getPrefix());
        String afterToken = request.getContinuationToken() == null ? "" : request.getContinuationToken().trim();
        int limit = request.getMaxEntries() <= 0
                ? properties.getMaxListEntries()
                : Math.min(request.getMaxEntries(), properties.getMaxListEntries());

        return runGuarded(request.getDelegation(), bucket, prefix, "s3:ListBucket", identity ->
                bucketService.findByName(bucket)
                        .switchIfEmpty(Mono.error(new BucketNotFoundException(bucket)))
                        .flatMap(b -> scanDirectDirectoryChildrenPaged(bucket, prefix, afterToken, limit)));
    }

    /**
     * S3 {@code GetObject(Range)} in {@code O(1)} offset seek via
     * {@link ReactiveObjectService#getIntegrityVerifiedObjectRange}.
     */
    public Mono<ReadRangeResponse> readRangeReactive(ReadRangeRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        long offset = request.getOffset();
        int requestedLength = request.getLength();
        if (offset < 0 || requestedLength < 0 || requestedLength > properties.getMaxReadLengthBytes()) {
            return Mono.error(Status.INVALID_ARGUMENT
                    .withDescription("Invalid read offset/length bounds")
                    .asRuntimeException());
        }
        int effectiveLength = requestedLength == 0 ? properties.getMaxReadLengthBytes() : requestedLength;

        return runGuarded(request.getDelegation(), bucket, key, "s3:GetObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            ObjectKey targetKey = ObjectKey.of(bucket, key);
            return objectService.getObject(targetKey)
                    .switchIfEmpty(Mono.error(Status.NOT_FOUND.withDescription("Object not found").asRuntimeException()))
                    .flatMap(obj -> {
                        long total = obj.size();
                        if (offset >= total || effectiveLength == 0) {
                            return Mono.just(ReadRangeResponse.newBuilder()
                                    .setData(ByteString.EMPTY)
                                    .setTotalSizeBytes(total)
                                    .setEof(offset >= total)
                                    .setEtag(obj.etag() == null ? "" : obj.etag())
                                    .build());
                        }
                        long endInclusive = Math.min(total - 1L, offset + effectiveLength - 1L);
                        int wantedBytes = Math.toIntExact(endInclusive - offset + 1L);
                        return objectService.prepareIntegrityVerifiedRangeContent(targetKey, offset, endInclusive)
                                .flatMap(rangeResult -> {
                                    Flux<DataBuffer> ranged = rangeResult.preSliced()
                                            ? rangeResult.stream()
                                            : SambaMultipartStagingSupport.sliceRange(
                                                    rangeResult.stream(), offset, wantedBytes);
                                    return collectBoundedStream(ranged, wantedBytes)
                                            .map(slice -> {
                                                boolean eof = offset + slice.length >= total;
                                                return ReadRangeResponse.newBuilder()
                                                        .setData(ByteString.copyFrom(slice))
                                                        .setTotalSizeBytes(total)
                                                        .setEof(eof)
                                                        .setEtag(obj.etag() == null ? "" : obj.etag())
                                                        .build();
                                            });
                                });
                    });
        });
    }

    public Mono<WriteObjectResponse> writeObjectReactive(WriteObjectRequest request) {
        byte[] payload = request.getData().toByteArray();
        Flux<DataBuffer> content = payload.length == 0
                ? Flux.empty()
                : Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(payload));
        return writeStreamInternal(
                request.getDelegation(),
                request.getBucket(),
                request.getKey(),
                payload.length,
                request.getUserMetadataMap(),
                request.getLockToken(),
                request.getIfNoneMatchAny(),
                request.getIfMatchEtag(),
                request.getStorageClass(),
                content);
    }

    private Mono<WriteObjectResponse> writeStreamInternal(
            GatewayDelegationEnvelope delegation,
            String rawBucket,
            String rawKey,
            long declaredLength,
            Map<String, String> rawMetadata,
            String lockToken,
            boolean ifNoneMatchAny,
            String ifMatchEtag,
            String storageClass,
            Flux<DataBuffer> content) {
        String bucket = normalizeBucket(rawBucket);
        String key = normalizeKey(rawKey);
        return runGuarded(delegation, bucket, key, "s3:PutObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            ObjectKey objKey = ObjectKey.of(bucket, key);
            ConditionalWritePrecondition precondition;
            try {
                precondition = new ConditionalWritePrecondition(
                        (ifMatchEtag == null || ifMatchEtag.isBlank()) ? null : ifMatchEtag,
                        ifNoneMatchAny ? "*" : null);
            } catch (IllegalArgumentException badCond) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription(badCond.getMessage()).asRuntimeException());
            }
            String effectiveClass = (storageClass == null || storageClass.isBlank())
                    ? StorageClass.STANDARD.name()
                    : storageClass.trim();

            return checkObjectAndParentLocks(objKey, lockToken)
                    .flatMap(allowed -> {
                        if (!allowed) {
                            return Mono.error(Status.FAILED_PRECONDITION
                                    .withDescription("Object is locked; matching lock_token required")
                                    .asRuntimeException());
                        }
                        Map<String, String> normalizedMeta = new LinkedHashMap<>();
                        if (rawMetadata != null) {
                            rawMetadata.forEach((k, v) -> {
                                String lower = k.toLowerCase(Locale.ROOT);
                                if (!lower.startsWith("x-amz-meta-magrathea-lock-")) {
                                    normalizedMeta.put(lower.startsWith("x-amz-meta-") ? lower : "x-amz-meta-" + lower, v);
                                }
                            });
                        }
                        AtomicLong measuredBytes = new AtomicLong();
                        Flux<DataBuffer> counted = content.doOnNext(
                                buf -> measuredBytes.addAndGet(buf.readableByteCount()));
                        return mergeActiveLockLeaseMetadata(objKey, normalizedMeta, lockToken)
                                .flatMap(mergedMeta -> objectService.saveStreamWithAutoMultipart(
                                        objKey,
                                        effectiveClass,
                                        ObjectChecksum.of(Set.of()),
                                        null,
                                        "application/octet-stream",
                                        declaredLength,
                                        mergedMeta,
                                        counted,
                                        precondition))
                                .onErrorMap(ObjectWritePreconditionFailedException.class, owp ->
                                        (ifNoneMatchAny ? Status.ALREADY_EXISTS : Status.FAILED_PRECONDITION)
                                                .withDescription(owp.getMessage())
                                                .asRuntimeException())
                                .map(saved -> WriteObjectResponse.newBuilder()
                                        .setBytesWritten(saved.object() != null && saved.object().size() > 0
                                                ? saved.object().size()
                                                : measuredBytes.get())
                                        .setEtag(saved.object() != null && saved.object().etag() != null
                                                ? saved.object().etag()
                                                : "")
                                        .build());
                    });
        });
    }

    public Mono<RenameObjectResponse> renameObjectReactive(RenameObjectRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String srcKey = normalizeKey(request.getSourceKey());
        String dstKey = normalizeKey(request.getDestinationKey());
        String lockToken = request.getLockToken();

        return runGuarded(request.getDelegation(), bucket, srcKey, "s3:GetObject", identity -> {
            if (bucket.isEmpty() || srcKey.isEmpty() || dstKey.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT
                        .withDescription("bucket, source_key, and destination_key are required")
                        .asRuntimeException());
            }
            return guardIdentity(
                    identity,
                    bucket,
                    srcKey,
                    "s3:DeleteObject",
                    () -> guardIdentity(
                            identity,
                            bucket,
                            dstKey,
                            "s3:PutObject",
                            () -> {
                                ObjectKey src = ObjectKey.of(bucket, srcKey);
                                ObjectKey dst = ObjectKey.of(bucket, dstKey);
                                return checkObjectAndParentLocks(src, lockToken)
                                        .zipWith(checkObjectAndParentLocks(dst, lockToken))
                                        .flatMap(locks -> {
                                            if (!locks.getT1() || !locks.getT2()) {
                                                return Mono.error(Status.FAILED_PRECONDITION
                                                        .withDescription("Source or destination object is locked")
                                                        .asRuntimeException());
                                            }
                                            return objectService.findByBucketAndKey(src)
                                                    .flatMap(found -> moveSingleS3Object(src, dst, request.getOverwrite())
                                                            .onErrorMap(ObjectWritePreconditionFailedException.class, owp ->
                                                                    Status.ALREADY_EXISTS
                                                                            .withDescription("Destination already exists and overwrite=false")
                                                                            .asRuntimeException())
                                                            .map(overwritten -> RenameObjectResponse.newBuilder()
                                                                    .setOverwritten(overwritten)
                                                                    .build()))
                                                    .switchIfEmpty(Mono.defer(() -> {
                                                        String srcPrefix = srcKey.endsWith("/") ? srcKey : srcKey + "/";
                                                        String dstPrefix = dstKey.endsWith("/") ? dstKey : dstKey + "/";
                                                        return movePrefixPaged(
                                                                        bucket,
                                                                        srcPrefix,
                                                                        dstPrefix,
                                                                        request.getOverwrite(),
                                                                        properties.getMaxPrefixMutationObjects(),
                                                                        lockToken)
                                                                .flatMap(summary -> {
                                                                    if (summary.limitExceeded()) {
                                                                        return Mono.error(Status.RESOURCE_EXHAUSTED
                                                                                .withDescription("Directory rename exceeds prefix object limit")
                                                                                .asRuntimeException());
                                                                    }
                                                                    if (summary.affectedObjects() == 0) {
                                                                        return Mono.error(Status.NOT_FOUND
                                                                                .withDescription("Source object or directory not found")
                                                                                .asRuntimeException());
                                                                    }
                                                                    return Mono.just(RenameObjectResponse.newBuilder()
                                                                            .setOverwritten(false)
                                                                            .build());
                                                                });
                                                    }));
                                        });
                            }));
        });
    }

    public Mono<DeleteObjectResponse> deleteObjectReactive(DeleteObjectRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String lockToken = request.getLockToken();
        return runGuarded(request.getDelegation(), bucket, key, "s3:DeleteObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            ObjectKey objKey = ObjectKey.of(bucket, key);
            return checkObjectAndParentLocks(objKey, lockToken)
                    .flatMap(allowed -> {
                        if (!allowed) {
                            return Mono.error(Status.FAILED_PRECONDITION
                                    .withDescription("Object is locked; matching lock_token required")
                                    .asRuntimeException());
                        }
                        return objectService.findByBucketAndKey(objKey)
                                .flatMap(existing -> objectService.deleteObject(existing)
                                        .thenReturn(DeleteObjectResponse.newBuilder().setDeleted(true).build()))
                                .switchIfEmpty(Mono.defer(() -> {
                                    String dirMarker = key.endsWith("/") ? key : key + "/";
                                    return objectService.findByBucketAndKey(ObjectKey.of(bucket, dirMarker))
                                            .flatMap(marker -> objectService.deleteObject(marker)
                                                    .thenReturn(DeleteObjectResponse.newBuilder().setDeleted(true).build()))
                                            .defaultIfEmpty(DeleteObjectResponse.newBuilder().setDeleted(false).build());
                                }));
                    });
        });
    }

    public Mono<AcquireLockResponse> acquireLockReactive(AcquireLockRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        return runGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            Duration ttl = request.getTtlSeconds() > 0
                    ? Duration.ofSeconds(request.getTtlSeconds())
                    : Duration.ofSeconds(120);
            return acquireS3ObjectLockLease(
                            ObjectKey.of(bucket, key),
                            identity.principalId().value(),
                            ttl)
                    .flatMap(outcome -> switch (outcome.status()) {
                        case ACQUIRED -> Mono.just(AcquireLockResponse.newBuilder()
                                .setLockToken(outcome.token())
                                .setExpiresAtEpochSec(outcome.expiresAt().getEpochSecond())
                                .build());
                        case CONFLICT -> Mono.error(Status.FAILED_PRECONDITION
                                .withDescription("Resource is already locked")
                                .asRuntimeException());
                    });
        });
    }

    public Mono<ReleaseLockResponse> releaseLockReactive(ReleaseLockRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        return runGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity ->
                releaseS3ObjectLockLease(ObjectKey.of(bucket, key), request.getLockToken())
                        .flatMap(status -> switch (status) {
                            case RELEASED -> Mono.just(ReleaseLockResponse.newBuilder().setReleased(true).build());
                            case NOT_LOCKED, TOKEN_MISMATCH -> Mono.error(Status.FAILED_PRECONDITION
                                    .withDescription("Lock token does not match an active lock")
                                    .asRuntimeException());
                        }));
    }

    public Mono<SetXattrResponse> setXattrReactive(SetXattrRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String attrName = validateXattrName(request.getAttrName());
        String encodedVal = Base64.getEncoder().encodeToString(request.getAttrValue().toByteArray());
        String metaKey = XATTR_META_PREFIX + encodeXattrNameKey(attrName);

        return runGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            ObjectKey objKey = resolveObjectOrDirKey(bucket, key);
            return checkObjectAndParentLocks(objKey, request.getLockToken())
                    .flatMap(allowed -> {
                        if (!allowed) {
                            return Mono.error(Status.FAILED_PRECONDITION.withDescription("Object is locked").asRuntimeException());
                        }
                        return findFileOrDirectoryMarker(bucket, key)
                                .switchIfEmpty(Mono.error(Status.NOT_FOUND.withDescription("Object not found").asRuntimeException()))
                                .flatMap(existing -> {
                                    Map<String, String> updated = new LinkedHashMap<>(existing.userMetadata());
                                    updated.put(metaKey, encodedVal);
                                    return replaceObjectUserMetadata(existing, updated)
                                            .thenReturn(SetXattrResponse.newBuilder().setUpdated(true).build());
                                });
                    });
        });
    }

    public Mono<GetXattrResponse> getXattrReactive(GetXattrRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String attrName = validateXattrName(request.getAttrName());
        String metaKey = XATTR_META_PREFIX + encodeXattrNameKey(attrName);

        return runGuarded(request.getDelegation(), bucket, key, "s3:GetObject", identity ->
                findFileOrDirectoryMarker(bucket, key)
                        .switchIfEmpty(Mono.error(Status.NOT_FOUND.withDescription("Object not found").asRuntimeException()))
                        .map(existing -> {
                            String raw = existing.userMetadata().get(metaKey);
                            if (raw == null) {
                                return GetXattrResponse.newBuilder().setFound(false).build();
                            }
                            byte[] decoded = Base64.getDecoder().decode(raw);
                            return GetXattrResponse.newBuilder()
                                    .setFound(true)
                                    .setAttrValue(ByteString.copyFrom(decoded))
                                    .build();
                        }));
    }

    public Mono<RemoveXattrResponse> removeXattrReactive(RemoveXattrRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String attrName = validateXattrName(request.getAttrName());
        String metaKey = XATTR_META_PREFIX + encodeXattrNameKey(attrName);

        return runGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            ObjectKey objKey = resolveObjectOrDirKey(bucket, key);
            return checkObjectAndParentLocks(objKey, request.getLockToken())
                    .flatMap(allowed -> {
                        if (!allowed) {
                            return Mono.error(Status.FAILED_PRECONDITION.withDescription("Object is locked").asRuntimeException());
                        }
                        return findFileOrDirectoryMarker(bucket, key)
                                .switchIfEmpty(Mono.error(Status.NOT_FOUND.withDescription("Object not found").asRuntimeException()))
                                .flatMap(existing -> {
                                    if (!existing.userMetadata().containsKey(metaKey)) {
                                        return Mono.just(RemoveXattrResponse.newBuilder().setRemoved(false).build());
                                    }
                                    Map<String, String> updated = new LinkedHashMap<>(existing.userMetadata());
                                    updated.remove(metaKey);
                                    return replaceObjectUserMetadata(existing, updated)
                                            .thenReturn(RemoveXattrResponse.newBuilder().setRemoved(true).build());
                                });
                    });
        });
    }

    public Mono<ListXattrsResponse> listXattrsReactive(ListXattrsRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        return runGuarded(request.getDelegation(), bucket, key, "s3:GetObject", identity ->
                findFileOrDirectoryMarker(bucket, key)
                        .switchIfEmpty(Mono.error(Status.NOT_FOUND.withDescription("Object not found").asRuntimeException()))
                        .map(existing -> {
                            ListXattrsResponse.Builder b = ListXattrsResponse.newBuilder();
                            if (existing.userMetadata() != null) {
                                existing.userMetadata().keySet().forEach(mk -> {
                                    String lower = mk.toLowerCase(Locale.ROOT);
                                    if (lower.startsWith(XATTR_META_PREFIX)) {
                                        String hex = lower.substring(XATTR_META_PREFIX.length());
                                        try {
                                            byte[] decoded = HexFormat.of().parseHex(hex);
                                            b.addAttrNames(new String(decoded, StandardCharsets.UTF_8));
                                        } catch (IllegalArgumentException ignored) {
                                        }
                                    }
                                });
                            }
                            return b.build();
                        }));
    }

    public Mono<StatVfsResponse> statVfsReactive(StatVfsRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        return runGuarded(request.getDelegation(), bucket, "", "s3:ListBucket", identity ->
                bucketService.findByName(bucket)
                        .switchIfEmpty(Mono.error(new BucketNotFoundException(bucket)))
                        .flatMap(b -> objectService.findByBucket(bucket)
                                .filter(obj -> !obj.key().key().startsWith(".magrathea-internal/"))
                                .reduce(new long[] {0L, 0L}, (acc, obj) -> {
                                    acc[0] += 1L;
                                    acc[1] += Math.max(0L, obj.size());
                                    return acc;
                                })
                                .map(stats -> {
                                    long objectCount = stats[0];
                                    long usedBytes = stats[1];
                                    long totalBytes = Math.max(1024L * 1024L * 1024L * 1024L, usedBytes + (64L * 1024L * 1024L * 1024L));
                                    long freeBytes = Math.max(0L, totalBytes - usedBytes);
                                    return StatVfsResponse.newBuilder()
                                            .setTotalBytes(totalBytes)
                                            .setFreeBytes(freeBytes)
                                            .setUsedBytes(usedBytes)
                                            .setObjectCount(objectCount)
                                            .build();
                                })));
    }

    // ── S3 Multipart Upload Counterparts ──

    public Mono<InitiateMultipartResponse> initiateMultipartReactive(InitiateMultipartRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        return runGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            ObjectKey objKey = ObjectKey.of(bucket, key);
            return checkObjectAndParentLocks(objKey, request.getLockToken())
                    .flatMap(allowed -> {
                        if (!allowed) {
                            return Mono.error(Status.FAILED_PRECONDITION.withDescription("Object is locked").asRuntimeException());
                        }
                        String storageClass = request.getStorageClass().isBlank()
                                ? StorageClass.STANDARD.name()
                                : request.getStorageClass().trim();
                        return multipartStaging.initiate(objKey, storageClass)
                                .map(up -> InitiateMultipartResponse.newBuilder()
                                        .setUploadId(up.uploadId().value())
                                        .build());
                    });
        });
    }

    public Mono<UploadMultipartPartResponse> uploadMultipartPartSingleReactive(
            GatewayDelegationEnvelope delegation,
            String rawBucket,
            String rawKey,
            String uploadId,
            int partNumber,
            Flux<DataBuffer> content) {
        String bucket = normalizeBucket(rawBucket);
        String key = normalizeKey(rawKey);
        return runGuarded(delegation, bucket, key, "s3:PutObject", identity ->
                multipartStaging.uploadPart(UploadId.of(uploadId), partNumber, content)
                        .map(out -> UploadMultipartPartResponse.newBuilder()
                                .setPartNumber(out.partNumber())
                                .setEtag(out.etag())
                                .setSizeBytes(out.sizeBytes())
                                .build()));
    }

    public Mono<UploadMultipartPartResponse> copyMultipartPartRangeReactive(CopyMultipartPartRangeRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String srcKey = normalizeKey(request.getSourceKey().isBlank() ? key : request.getSourceKey());
        return runGuarded(request.getDelegation(), bucket, srcKey, "s3:GetObject", identity ->
                guardIdentity(
                        identity,
                        bucket,
                        key,
                        "s3:PutObject",
                        () -> multipartStaging.uploadPartCopy(
                                        UploadId.of(request.getUploadId()),
                                        request.getPartNumber(),
                                        ObjectKey.of(bucket, srcKey),
                                        request.getStartOffsetInclusive(),
                                        request.getEndOffsetInclusive())
                                .map(out -> UploadMultipartPartResponse.newBuilder()
                                        .setPartNumber(out.partNumber())
                                        .setEtag(out.etag())
                                        .setSizeBytes(out.sizeBytes())
                                        .build())));
    }

    public Mono<CompleteMultipartResponse> completeMultipartReactive(CompleteMultipartRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        return runGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            ObjectKey objKey = ObjectKey.of(bucket, key);
            return checkObjectAndParentLocks(objKey, request.getLockToken())
                    .flatMap(allowed -> {
                        if (!allowed) {
                            return Mono.error(Status.FAILED_PRECONDITION.withDescription("Object is locked").asRuntimeException());
                        }
                        List<SambaMultipartStagingSupport.CompletedPartSpec> specs = request.getPartsList().stream()
                                .map(p -> new SambaMultipartStagingSupport.CompletedPartSpec(p.getPartNumber(), p.getEtag()))
                                .toList();
                        return mergeActiveLockLeaseMetadata(
                                        objKey, request.getUserMetadataMap(), request.getLockToken())
                                .flatMap(mergedMeta -> multipartStaging.complete(
                                        UploadId.of(request.getUploadId()), specs, mergedMeta))
                                .map(done -> CompleteMultipartResponse.newBuilder()
                                        .setEtag(done.etag())
                                        .setTotalSizeBytes(done.totalSizeBytes())
                                        .setVersionId(done.versionId() == null ? "" : done.versionId())
                                        .build());
                    });
        });
    }

    public Mono<AbortMultipartResponse> abortMultipartReactive(AbortMultipartRequest request) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        return runGuarded(request.getDelegation(), bucket, key, "s3:AbortMultipartUpload", identity ->
                multipartStaging.abort(UploadId.of(request.getUploadId()))
                        .thenReturn(AbortMultipartResponse.newBuilder().setAborted(true).build()));
    }

    // ── gRPC Overrides ──

    @Override
    public void stat(StatRequest request, StreamObserver<StatResponse> responseObserver) {
        subscribeGrpc(statReactive(request), responseObserver);
    }

    @Override
    public void makeDir(MakeDirRequest request, StreamObserver<MakeDirResponse> responseObserver) {
        subscribeGrpc(makeDirReactive(request), responseObserver);
    }

    @Override
    public void listDir(ListDirRequest request, StreamObserver<ListDirResponse> responseObserver) {
        subscribeGrpc(listDirReactive(request), responseObserver);
    }

    @Override
    public void readRange(ReadRangeRequest request, StreamObserver<ReadRangeResponse> responseObserver) {
        subscribeGrpc(readRangeReactive(request), responseObserver);
    }

    @Override
    public void writeObject(WriteObjectRequest request, StreamObserver<WriteObjectResponse> responseObserver) {
        subscribeGrpc(writeObjectReactive(request), responseObserver);
    }

    @Override
    public StreamObserver<WriteObjectStreamChunk> writeObjectStream(
            StreamObserver<WriteObjectResponse> responseObserver) {
        AtomicReference<WriteObjectStreamHeader> headerRef = new AtomicReference<>();
        Sinks.Many<DataBuffer> bodySink = Sinks.many().unicast().onBackpressureBuffer();
        AtomicReference<Mono<WriteObjectResponse>> pipelineRef = new AtomicReference<>();

        return new StreamObserver<>() {
            @Override
            public void onNext(WriteObjectStreamChunk chunk) {
                if (chunk.hasHeader() && headerRef.compareAndSet(null, chunk.getHeader())) {
                    WriteObjectStreamHeader h = chunk.getHeader();
                    Mono<WriteObjectResponse> pipeline = writeStreamInternal(
                            h.getDelegation(),
                            h.getBucket(),
                            h.getKey(),
                            h.getDeclaredLength() > 0L ? h.getDeclaredLength() : -1L,
                            h.getUserMetadataMap(),
                            h.getLockToken(),
                            h.getIfNoneMatchAny(),
                            h.getIfMatchEtag(),
                            h.getStorageClass(),
                            bodySink.asFlux());
                    pipelineRef.set(pipeline);
                    subscribeGrpc(pipeline, responseObserver);
                }
                if (!chunk.getChunkData().isEmpty()) {
                    if (headerRef.get() == null) {
                        bodySink.tryEmitError(Status.INVALID_ARGUMENT
                                .withDescription("First WriteObjectStreamChunk must carry WriteObjectStreamHeader")
                                .asRuntimeException());
                        return;
                    }
                    bodySink.tryEmitNext(DefaultDataBufferFactory.sharedInstance.wrap(
                            chunk.getChunkData().toByteArray()));
                }
            }

            @Override
            public void onError(Throwable t) {
                bodySink.tryEmitError(t);
            }

            @Override
            public void onCompleted() {
                if (headerRef.get() == null) {
                    responseObserver.onError(Status.INVALID_ARGUMENT
                            .withDescription("Missing WriteObjectStreamHeader")
                            .asRuntimeException());
                    return;
                }
                bodySink.tryEmitComplete();
            }
        };
    }

    @Override
    public void renameObject(RenameObjectRequest request, StreamObserver<RenameObjectResponse> responseObserver) {
        subscribeGrpc(renameObjectReactive(request), responseObserver);
    }

    @Override
    public void deleteObject(DeleteObjectRequest request, StreamObserver<DeleteObjectResponse> responseObserver) {
        subscribeGrpc(deleteObjectReactive(request), responseObserver);
    }

    @Override
    public void acquireLock(AcquireLockRequest request, StreamObserver<AcquireLockResponse> responseObserver) {
        subscribeGrpc(acquireLockReactive(request), responseObserver);
    }

    @Override
    public void releaseLock(ReleaseLockRequest request, StreamObserver<ReleaseLockResponse> responseObserver) {
        subscribeGrpc(releaseLockReactive(request), responseObserver);
    }

    @Override
    public void setXattr(SetXattrRequest request, StreamObserver<SetXattrResponse> responseObserver) {
        subscribeGrpc(setXattrReactive(request), responseObserver);
    }

    @Override
    public void getXattr(GetXattrRequest request, StreamObserver<GetXattrResponse> responseObserver) {
        subscribeGrpc(getXattrReactive(request), responseObserver);
    }

    @Override
    public void removeXattr(RemoveXattrRequest request, StreamObserver<RemoveXattrResponse> responseObserver) {
        subscribeGrpc(removeXattrReactive(request), responseObserver);
    }

    @Override
    public void listXattrs(ListXattrsRequest request, StreamObserver<ListXattrsResponse> responseObserver) {
        subscribeGrpc(listXattrsReactive(request), responseObserver);
    }

    @Override
    public void statVfs(StatVfsRequest request, StreamObserver<StatVfsResponse> responseObserver) {
        subscribeGrpc(statVfsReactive(request), responseObserver);
    }

    @Override
    public void initiateMultipartUpload(
            InitiateMultipartRequest request, StreamObserver<InitiateMultipartResponse> responseObserver) {
        subscribeGrpc(initiateMultipartReactive(request), responseObserver);
    }

    @Override
    public StreamObserver<UploadMultipartPartChunk> uploadMultipartPart(
            StreamObserver<UploadMultipartPartResponse> responseObserver) {
        AtomicReference<UploadMultipartPartHeader> headerRef = new AtomicReference<>();
        Sinks.Many<DataBuffer> partSink = Sinks.many().unicast().onBackpressureBuffer();

        return new StreamObserver<>() {
            @Override
            public void onNext(UploadMultipartPartChunk chunk) {
                if (chunk.hasHeader() && headerRef.compareAndSet(null, chunk.getHeader())) {
                    UploadMultipartPartHeader h = chunk.getHeader();
                    subscribeGrpc(uploadMultipartPartSingleReactive(
                            h.getDelegation(),
                            h.getBucket(),
                            h.getKey(),
                            h.getUploadId(),
                            h.getPartNumber(),
                            partSink.asFlux()), responseObserver);
                }
                if (!chunk.getChunkData().isEmpty()) {
                    if (headerRef.get() == null) {
                        partSink.tryEmitError(Status.INVALID_ARGUMENT
                                .withDescription("First UploadMultipartPartChunk must carry header")
                                .asRuntimeException());
                        return;
                    }
                    partSink.tryEmitNext(DefaultDataBufferFactory.sharedInstance.wrap(
                            chunk.getChunkData().toByteArray()));
                }
            }

            @Override
            public void onError(Throwable t) {
                partSink.tryEmitError(t);
            }

            @Override
            public void onCompleted() {
                if (headerRef.get() == null) {
                    responseObserver.onError(Status.INVALID_ARGUMENT
                            .withDescription("Missing UploadMultipartPartHeader")
                            .asRuntimeException());
                    return;
                }
                partSink.tryEmitComplete();
            }
        };
    }

    @Override
    public void copyMultipartPartRange(
            CopyMultipartPartRangeRequest request, StreamObserver<UploadMultipartPartResponse> responseObserver) {
        subscribeGrpc(copyMultipartPartRangeReactive(request), responseObserver);
    }

    @Override
    public void completeMultipartUpload(
            CompleteMultipartRequest request, StreamObserver<CompleteMultipartResponse> responseObserver) {
        subscribeGrpc(completeMultipartReactive(request), responseObserver);
    }

    @Override
    public void abortMultipartUpload(
            AbortMultipartRequest request, StreamObserver<AbortMultipartResponse> responseObserver) {
        subscribeGrpc(abortMultipartReactive(request), responseObserver);
    }

    // ── Internal Helpers ──

    private <T> Mono<T> guardIdentity(
            AuthenticatedIdentity identity,
            String bucket,
            String key,
            String action,
            Supplier<Mono<T>> supplier) {
        Map<String, String> resource = Map.of(
                "bucket", bucket == null ? "" : bucket,
                "key", key == null ? "" : key,
                "ingressChannel", INGRESS_CHANNEL);
        return authorizer.evaluate(identity, resource, action)
                .flatMap(decision -> decision.isAllowed()
                        ? supplier.get()
                        : Mono.error(new SambaAuthorizationDeniedException(decision.reasonCode())));
    }

    private <T> Mono<T> runGuarded(
            GatewayDelegationEnvelope envelope,
            String bucket,
            String key,
            String action,
            Function<AuthenticatedIdentity, Mono<T>> operation) {
        return delegationVerifier.verifyEnvelope(envelope)
                .flatMap(identity -> guardIdentity(identity, bucket, key, action, () -> operation.apply(identity)))
                .timeout(Duration.ofMillis(properties.getOperationTimeoutMillis()))
                .onErrorMap(SambaVfsGatewayServiceImpl::mapError);
    }

    private <T> void subscribeGrpc(Mono<T> pipeline, StreamObserver<T> responseObserver) {
        pipeline.subscribe(
                result -> {
                    responseObserver.onNext(result);
                    responseObserver.onCompleted();
                },
                error -> responseObserver.onError(mapError(error)));
    }

    static StatusRuntimeException mapError(Throwable error) {
        if (error instanceof StatusRuntimeException sre) {
            return sre;
        }
        if (error instanceof HmacDelegatedContextVerifier.GatewayAuthenticationException) {
            return Status.UNAUTHENTICATED.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof HmacDelegatedContextVerifier.DelegationVerificationException) {
            return Status.PERMISSION_DENIED.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof SambaAuthorizationDeniedException) {
            return Status.PERMISSION_DENIED.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof BucketNotFoundException
                || error instanceof S3ObjectNotFoundException
                || error instanceof MultipartUploadNotFoundException) {
            return Status.NOT_FOUND.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof ObjectWritePreconditionFailedException owp) {
            return Status.FAILED_PRECONDITION
                    .withDescription(owp.getMessage())
                    .asRuntimeException();
        }
        if (error instanceof IllegalArgumentException iae) {
            return Status.INVALID_ARGUMENT.withDescription(iae.getMessage()).asRuntimeException();
        }
        if (error instanceof IllegalStateException ise && ise.getMessage() != null
                && ise.getMessage().startsWith("LOCKED:")) {
            return Status.FAILED_PRECONDITION.withDescription(ise.getMessage()).asRuntimeException();
        }
        if (error instanceof java.util.concurrent.TimeoutException) {
            return Status.DEADLINE_EXCEEDED.withDescription("Samba gateway operation timed out").asRuntimeException();
        }
        return Status.INTERNAL
                .withDescription(error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage())
                .asRuntimeException();
    }

    private Mono<Boolean> checkObjectAndParentLocks(ObjectKey objKey, String lockToken) {
        List<ObjectKey> keys = new ArrayList<>();
        keys.add(objKey);
        String k = objKey.key();
        int idx = 0;
        while ((idx = k.indexOf('/', idx)) >= 0) {
            String dirMarker = k.substring(0, idx + 1);
            if (!dirMarker.equals(k)) {
                keys.add(ObjectKey.of(objKey.bucket(), dirMarker));
            }
            idx++;
        }
        return Flux.fromIterable(keys)
                .concatMap(candidate -> checkS3ObjectLockAllowance(candidate, lockToken))
                .all(Boolean::booleanValue);
    }

    // ── Pure S3 Application Counterpart Compositions ──

    private enum LockAcquireStatus { ACQUIRED, CONFLICT }
    private enum LockReleaseStatus { RELEASED, NOT_LOCKED, TOKEN_MISMATCH }
    private record LockAcquireOutcome(LockAcquireStatus status, String token, Instant expiresAt) {}
    private record PrefixMutationSummary(int affectedObjects, boolean limitExceeded) {}

    private Mono<S3Object> replaceObjectUserMetadata(S3Object existing, Map<String, String> updatedMetadata) {
        var checksum = existing.checksum() != null ? existing.checksum() : ObjectChecksum.of(Set.of());
        var replaced = ActiveS3Object.restoreActive(
                        existing.key(),
                        existing.storageClass(),
                        updatedMetadata,
                        existing.encryption(),
                        checksum,
                        existing.size(),
                        existing.createdAt(),
                        List.of())
                .withEtag(existing.etag())
                .withObjectTags(existing.objectTags())
                .clearEvents();
        return objectService.saveObject(replaced).map(r -> r.aggregate());
    }

    private Mono<Boolean> moveSingleS3Object(ObjectKey srcKey, ObjectKey dstKey, boolean overwrite) {
        return objectService.findByBucketAndKey(dstKey)
                .map(existing -> true)
                .defaultIfEmpty(false)
                .flatMap(destExists -> {
                    if (destExists && !overwrite) {
                        return Mono.error(new ObjectWritePreconditionFailedException());
                    }
                    return objectService.renameObject(srcKey.bucket(), srcKey, dstKey)
                            .thenReturn(destExists);
                });
    }

    private Mono<PrefixMutationSummary> movePrefixPaged(
            String bucket,
            String srcPrefix,
            String dstPrefix,
            boolean overwrite,
            int maxObjects,
            String lockToken) {
        return collectPrefixObjectsBounded(bucket, srcPrefix, maxObjects)
                .flatMap(collected -> {
                    if (collected.limitExceeded()) {
                        return Mono.just(new PrefixMutationSummary(0, true));
                    }
                    if (collected.objects().isEmpty()) {
                        return Mono.just(new PrefixMutationSummary(0, false));
                    }
                    return Flux.fromIterable(collected.objects())
                            .concatMap(obj -> {
                                ObjectKey src = obj.key();
                                String suffix = src.key().substring(srcPrefix.length());
                                ObjectKey dst = ObjectKey.of(bucket, dstPrefix + suffix);
                                return checkObjectAndParentLocks(src, lockToken)
                                        .zipWith(checkObjectAndParentLocks(dst, lockToken))
                                        .flatMap(locks -> {
                                            if (!locks.getT1() || !locks.getT2()) {
                                                return Mono.error(new IllegalStateException("LOCKED: " + src.key()));
                                            }
                                            if (!overwrite) {
                                                return objectService.findByBucketAndKey(dst)
                                                        .flatMap(existing -> Mono.<Void>error(
                                                                new ObjectWritePreconditionFailedException()))
                                                        .switchIfEmpty(Mono.empty());
                                            }
                                            return Mono.empty();
                                        });
                            })
                            .then(Flux.fromIterable(collected.objects())
                                    .concatMap(obj -> {
                                        ObjectKey src = obj.key();
                                        String suffix = src.key().substring(srcPrefix.length());
                                        ObjectKey dst = ObjectKey.of(bucket, dstPrefix + suffix);
                                        return moveSingleS3Object(src, dst, overwrite);
                                    })
                                    .count())
                            .map(cnt -> new PrefixMutationSummary(cnt.intValue(), false));
                });
    }

    private record BoundedPrefixBatch(List<S3Object> objects, boolean limitExceeded) {}

    private Mono<BoundedPrefixBatch> collectPrefixObjectsBounded(String bucket, String prefix, int maxObjects) {
        return Mono.defer(() -> {
            List<S3Object> acc = new ArrayList<>();
            int pageSize = Math.min(Math.max(maxObjects + 1, 64), 512);
            return fetchPrefixBatch(bucket, prefix, "", pageSize, maxObjects, acc)
                    .map(exceeded -> new BoundedPrefixBatch(acc, exceeded));
        });
    }

    private Mono<Boolean> fetchPrefixBatch(
            String bucket, String prefix, String afterKey, int pageSize, int maxObjects, List<S3Object> acc) {
        return objectService.findByBucketPage(
                        new S3ObjectListingPageQuery(bucket, prefix, afterKey, pageSize, List.of(".magrathea-internal/")))
                .collectList()
                .flatMap(page -> {
                    if (page.isEmpty()) {
                        return Mono.just(false);
                    }
                    String lastKey = afterKey;
                    for (S3Object obj : page) {
                        lastKey = obj.key().key();
                        if (lastKey.startsWith(prefix)) {
                            acc.add(obj);
                            if (acc.size() > maxObjects) {
                                return Mono.just(true);
                            }
                        }
                    }
                    if (page.size() < pageSize) {
                        return Mono.just(false);
                    }
                    return fetchPrefixBatch(bucket, prefix, lastKey, pageSize, maxObjects, acc);
                });
    }

    private Mono<LockAcquireOutcome> acquireS3ObjectLockLease(ObjectKey key, String owner, Duration ttl) {
        Instant now = Instant.now();
        Instant expiresAt = now.plus(ttl);
        String token = "opaquelocktoken:" + UUID.randomUUID();
        return objectService.verifyBucketExists(key.bucket())
                .then(objectService.findByBucketAndKey(key))
                .flatMap(existing -> isCurrentlyLocked(existing, key, now)
                        .flatMap(locked -> {
                            if (locked) {
                                return Mono.just(new LockAcquireOutcome(LockAcquireStatus.CONFLICT, null, null));
                            }
                            Map<String, String> updated = new LinkedHashMap<>(existing.userMetadata());
                            updated.put(LOCK_TOKEN_META, token);
                            updated.put(LOCK_OWNER_META, owner);
                            updated.put(LOCK_EXPIRES_META, Long.toString(expiresAt.getEpochSecond()));
                            return replaceObjectUserMetadata(existing, updated)
                                    .thenReturn(new LockAcquireOutcome(LockAcquireStatus.ACQUIRED, token, expiresAt));
                        }))
                .switchIfEmpty(Mono.defer(() -> {
                    Map<String, String> meta = new LinkedHashMap<>();
                    meta.put(LOCK_TOKEN_META, token);
                    meta.put(LOCK_OWNER_META, owner);
                    meta.put(LOCK_EXPIRES_META, Long.toString(expiresAt.getEpochSecond()));
                    return objectService.saveVersionedObjectWithContent(
                                    key,
                                    StorageClass.STANDARD.name(),
                                    ObjectChecksum.of(Set.of()),
                                    null,
                                    "application/octet-stream",
                                    0L,
                                    meta,
                                    Flux.empty(),
                                    new ConditionalWritePrecondition(null, "*"))
                            .thenReturn(new LockAcquireOutcome(LockAcquireStatus.ACQUIRED, token, expiresAt))
                            .onErrorResume(ObjectWritePreconditionFailedException.class,
                                    e -> Mono.just(new LockAcquireOutcome(LockAcquireStatus.CONFLICT, null, null)));
                }));
    }

    private Mono<LockReleaseStatus> releaseS3ObjectLockLease(ObjectKey key, String presentedToken) {
        if (presentedToken == null || presentedToken.isBlank()) {
            return Mono.just(LockReleaseStatus.TOKEN_MISMATCH);
        }
        Instant now = Instant.now();
        return objectService.findByBucketAndKey(key)
                .flatMap(existing -> {
                    String activeToken = activeLockToken(existing.userMetadata(), now);
                    if (activeToken == null) {
                        return Mono.just(LockReleaseStatus.NOT_LOCKED);
                    }
                    if (!presentedToken.contains(activeToken)) {
                        return Mono.just(LockReleaseStatus.TOKEN_MISMATCH);
                    }
                    Map<String, String> cleaned = new LinkedHashMap<>(existing.userMetadata());
                    cleaned.remove(LOCK_TOKEN_META);
                    cleaned.remove(LOCK_OWNER_META);
                    cleaned.remove(LOCK_EXPIRES_META);
                    return replaceObjectUserMetadata(existing, cleaned)
                            .thenReturn(LockReleaseStatus.RELEASED);
                })
                .defaultIfEmpty(LockReleaseStatus.NOT_LOCKED);
    }

    private Mono<Boolean> checkS3ObjectLockAllowance(ObjectKey key, String presentedToken) {
        Instant now = Instant.now();
        return objectService.findByBucketAndKey(key)
                .flatMap(existing -> isProtectedByRegulatoryWorm(key, now)
                        .flatMap(wormProtected -> {
                            if (wormProtected) {
                                return Mono.just(false);
                            }
                            String activeToken = activeLockToken(existing.userMetadata(), now);
                            if (activeToken != null) {
                                return Mono.just(presentedToken != null
                                        && presentedToken.contains(activeToken));
                            }
                            return Mono.just(true);
                        }))
                .defaultIfEmpty(true);
    }

    private Mono<Boolean> isProtectedByRegulatoryWorm(ObjectKey key, Instant now) {
        return objectService.getObjectLegalHold(key.bucket(), key)
                .filter(LegalHold::status)
                .map(ignored -> true)
                .switchIfEmpty(Mono.defer(() -> objectService.getObjectLockConfiguration(key.bucket(), key)
                        .map(cfg -> cfg.retention().appliedAt().plus(cfg.retention().duration()).isAfter(now))
                        .defaultIfEmpty(false)))
                .onErrorResume(Throwable.class, ignored -> Mono.just(false));
    }

    private Mono<Map<String, String>> mergeActiveLockLeaseMetadata(
            ObjectKey key, Map<String, String> incoming, String presentedToken) {
        Map<String, String> base = new LinkedHashMap<>(incoming == null ? Map.of() : incoming);
        Instant now = Instant.now();
        return objectService.findByBucketAndKey(key)
                .map(existing -> {
                    String activeToken = activeLockToken(existing.userMetadata(), now);
                    if (activeToken != null && presentedToken != null && presentedToken.contains(activeToken)) {
                        base.put(LOCK_TOKEN_META, activeToken);
                        String owner = existing.userMetadata().get(LOCK_OWNER_META);
                        String exp = existing.userMetadata().get(LOCK_EXPIRES_META);
                        if (owner != null) {
                            base.put(LOCK_OWNER_META, owner);
                        }
                        if (exp != null) {
                            base.put(LOCK_EXPIRES_META, exp);
                        }
                    }
                    return base;
                })
                .defaultIfEmpty(base);
    }

    private Mono<Boolean> isCurrentlyLocked(S3Object existing, ObjectKey key, Instant now) {
        if (activeLockToken(existing.userMetadata(), now) != null) {
            return Mono.just(true);
        }
        return isProtectedByRegulatoryWorm(key, now);
    }

    private static String activeLockToken(Map<String, String> userMetadata, Instant now) {
        if (userMetadata == null || userMetadata.isEmpty()) {
            return null;
        }
        String token = null;
        String expiresStr = null;
        for (Map.Entry<String, String> e : userMetadata.entrySet()) {
            String k = e.getKey().toLowerCase(Locale.ROOT);
            if (LOCK_TOKEN_META.equals(k)) {
                token = e.getValue();
            } else if (LOCK_EXPIRES_META.equals(k)) {
                expiresStr = e.getValue();
            }
        }
        if (token == null || token.isBlank()) {
            return null;
        }
        if (expiresStr != null && !expiresStr.isBlank()) {
            try {
                long expEpoch = Long.parseLong(expiresStr.trim());
                if (now.getEpochSecond() >= expEpoch) {
                    return null;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        return token;
    }

    private static final class SambaAuthorizationDeniedException extends RuntimeException {
        SambaAuthorizationDeniedException(String reason) {
            super("Object Store operation denied: " + reason);
        }
    }

    private Mono<S3Object> findFileOrDirectoryMarker(String bucket, String key) {
        return objectService.findByBucketAndKey(ObjectKey.of(bucket, key))
                .switchIfEmpty(Mono.defer(() -> key.endsWith("/")
                        ? Mono.empty()
                        : objectService.findByBucketAndKey(ObjectKey.of(bucket, key + "/"))));
    }

    private static ObjectKey resolveObjectOrDirKey(String bucket, String key) {
        return ObjectKey.of(bucket, key);
    }

    private static String validateXattrName(String raw) {
        if (raw == null || raw.isBlank() || raw.length() > 128) {
            throw Status.INVALID_ARGUMENT.withDescription("Invalid xattr name").asRuntimeException();
        }
        return raw.trim();
    }

    private static String encodeXattrNameKey(String attrName) {
        return HexFormat.of().formatHex(attrName.getBytes(StandardCharsets.UTF_8));
    }

    private Mono<ListDirResponse> scanDirectDirectoryChildrenPaged(
            String bucket, String prefix, String initialAfterKey, int limit) {
        return Mono.defer(() -> {
            Set<String> dirs = new TreeSet<>();
            Map<String, S3Object> files = new TreeMap<>();
            List<String> excludedPrefixes = new ArrayList<>();
            excludedPrefixes.add(".magrathea-internal/");
            int pageSize = Math.min(Math.max(limit + 1, 64), 512);
            return collectDirectoryPage(bucket, prefix, initialAfterKey, pageSize, limit, excludedPrefixes, dirs, files)
                    .then(Mono.fromSupplier(() -> formatListDirResponse(prefix, dirs, files, limit)));
        });
    }

    private Mono<Void> collectDirectoryPage(
            String bucket,
            String prefix,
            String afterKey,
            int pageSize,
            int limit,
            List<String> excludedPrefixes,
            Set<String> dirs,
            Map<String, S3Object> files) {
        return objectService.findByBucketPage(
                        new S3ObjectListingPageQuery(bucket, prefix, afterKey, pageSize, excludedPrefixes))
                .collectList()
                .flatMap(batch -> {
                    if (batch.isEmpty()) {
                        return Mono.empty();
                    }
                    String lastKey = afterKey;
                    boolean newDirAdded = false;
                    for (S3Object obj : batch) {
                        String key = obj.key().key();
                        lastKey = key;
                        if (!prefix.isEmpty() && !key.startsWith(prefix)) {
                            continue;
                        }
                        String rel = key.substring(prefix.length());
                        if (rel.isEmpty()) {
                            continue;
                        }
                        int slash = rel.indexOf('/');
                        if (slash >= 0) {
                            String dirName = rel.substring(0, slash);
                            if (!dirName.isEmpty() && dirs.add(dirName)) {
                                excludedPrefixes.add(prefix + dirName + "/");
                                newDirAdded = true;
                            }
                        } else {
                            files.put(rel, obj);
                        }
                        if (dirs.size() + files.size() > limit && !newDirAdded) {
                            return Mono.empty();
                        }
                    }
                    if (dirs.size() + files.size() > limit || (batch.size() < pageSize && !newDirAdded)) {
                        return Mono.empty();
                    }
                    return collectDirectoryPage(
                            bucket, prefix, lastKey, pageSize, limit, excludedPrefixes, dirs, files);
                });
    }

    private static ListDirResponse formatListDirResponse(
            String prefix, Set<String> dirs, Map<String, S3Object> files, int limit) {
        List<DirEntry> entries = new ArrayList<>();
        boolean truncated = false;
        String nextToken = "";
        for (String dir : dirs) {
            if (entries.size() >= limit) {
                truncated = true;
                break;
            }
            entries.add(DirEntry.newBuilder()
                    .setName(dir)
                    .setKind(EntryKind.ENTRY_KIND_DIRECTORY)
                    .build());
            nextToken = prefix + dir + "/";
        }
        if (!truncated) {
            for (Map.Entry<String, S3Object> e : files.entrySet()) {
                if (entries.size() >= limit) {
                    truncated = true;
                    break;
                }
                S3Object obj = e.getValue();
                entries.add(DirEntry.newBuilder()
                        .setName(e.getKey())
                        .setKind(EntryKind.ENTRY_KIND_FILE)
                        .setSizeBytes(obj.size())
                        .setMtimeEpochSec(obj.createdAt().toEpochSecond())
                        .setEtag(obj.etag() == null ? "" : obj.etag())
                        .build());
                nextToken = prefix + e.getKey();
            }
        }
        return ListDirResponse.newBuilder()
                .addAllEntries(entries)
                .setTruncated(truncated)
                .setNextContinuationToken(truncated ? nextToken : "")
                .build();
    }

    private static Mono<byte[]> collectBoundedStream(Flux<DataBuffer> content, int maxBytes) {
        return Mono.defer(() -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(maxBytes, 65536));
            return content
                    .doOnNext(buffer -> {
                        try {
                            int len = buffer.readableByteCount();
                            byte[] tmp = new byte[len];
                            buffer.read(tmp);
                            out.write(tmp, 0, len);
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                    })
                    .then(Mono.fromSupplier(out::toByteArray));
        });
    }

    static String normalizeBucket(String bucket) {
        return bucket == null ? "" : bucket.trim();
    }

    static String normalizeKey(String key) {
        if (key == null) {
            return "";
        }
        String trimmed = key.trim();
        while (trimmed.startsWith("/")) {
            trimmed = trimmed.substring(1);
        }
        if (trimmed.contains("..") || trimmed.indexOf('\0') >= 0 || trimmed.indexOf('\\') >= 0) {
            throw Status.INVALID_ARGUMENT.withDescription("Illegal path traversal or separator in key").asRuntimeException();
        }
        return trimmed;
    }

    static String normalizePrefix(String prefix) {
        String key = normalizeKey(prefix);
        if (!key.isEmpty() && !key.endsWith("/")) {
            return key + "/";
        }
        return key;
    }
}
