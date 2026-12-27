package com.example.magrathea.sambagateway;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.security.ObjectStoreApplicationAuthorizer;
import com.example.magrathea.sambagateway.protocol.v1.AcquireLockRequest;
import com.example.magrathea.sambagateway.protocol.v1.AcquireLockResponse;
import com.example.magrathea.sambagateway.protocol.v1.DeleteObjectRequest;
import com.example.magrathea.sambagateway.protocol.v1.DeleteObjectResponse;
import com.example.magrathea.sambagateway.protocol.v1.DirEntry;
import com.example.magrathea.sambagateway.protocol.v1.EntryKind;
import com.example.magrathea.sambagateway.protocol.v1.GatewayDelegationEnvelope;
import com.example.magrathea.sambagateway.protocol.v1.ListDirRequest;
import com.example.magrathea.sambagateway.protocol.v1.ListDirResponse;
import com.example.magrathea.sambagateway.protocol.v1.ReadRangeRequest;
import com.example.magrathea.sambagateway.protocol.v1.ReadRangeResponse;
import com.example.magrathea.sambagateway.protocol.v1.ReleaseLockRequest;
import com.example.magrathea.sambagateway.protocol.v1.ReleaseLockResponse;
import com.example.magrathea.sambagateway.protocol.v1.RenameObjectRequest;
import com.example.magrathea.sambagateway.protocol.v1.RenameObjectResponse;
import com.example.magrathea.sambagateway.protocol.v1.SambaVfsGatewayServiceGrpc;
import com.example.magrathea.sambagateway.protocol.v1.StatRequest;
import com.example.magrathea.sambagateway.protocol.v1.StatResponse;
import com.example.magrathea.sambagateway.protocol.v1.WriteObjectRequest;
import com.example.magrathea.sambagateway.protocol.v1.WriteObjectResponse;
import com.example.magrathea.webdav.WebDavLockRegistry;
import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.MediaType;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;

/**
 * gRPC service implementation for the dedicated Samba VFS gateway (G11, D07, ADR 0124).
 *
 * <p>Every RPC independently authenticates the gateway actor, cryptographically verifies
 * the delegated user context via {@link HmacDelegatedContextVerifier}, authorizes the
 * operation through the shared {@link ObjectStoreApplicationAuthorizer}
 * ({@code ingressChannel="samba-vfs-gateway"}), and executes directly against
 * {@link ReactiveBucketService}, {@link ReactiveObjectService}, and {@link WebDavLockRegistry}
 * so no parallel storage authority exists.</p>
 */
public final class SambaVfsGatewayServiceImpl extends SambaVfsGatewayServiceGrpc.SambaVfsGatewayServiceImplBase {

    public static final String INGRESS_CHANNEL = "samba-vfs-gateway";

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final ObjectStoreApplicationAuthorizer authorizer;
    private final HmacDelegatedContextVerifier delegationVerifier;
    private final WebDavLockRegistry lockRegistry;
    private final SambaGatewayProperties properties;

    public SambaVfsGatewayServiceImpl(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ObjectStoreApplicationAuthorizer authorizer,
            HmacDelegatedContextVerifier delegationVerifier,
            WebDavLockRegistry lockRegistry,
            SambaGatewayProperties properties) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer must not be null");
        this.delegationVerifier = Objects.requireNonNull(delegationVerifier, "delegationVerifier must not be null");
        this.lockRegistry = Objects.requireNonNull(lockRegistry, "lockRegistry must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
    }

    @Override
    public void stat(StatRequest request, StreamObserver<StatResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        String action = key.isEmpty() ? "s3:ListBucket" : "s3:GetObject";
        executeGuarded(request.getDelegation(), bucket, key, action, identity -> {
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
                    .map(obj -> StatResponse.newBuilder()
                            .setExists(true)
                            .setKind(EntryKind.ENTRY_KIND_FILE)
                            .setSizeBytes(obj.size())
                            .setMtimeEpochSec(obj.createdAt().toEpochSecond())
                            .setEtag(obj.etag() == null ? "" : obj.etag())
                            .putAllUserMetadata(obj.userMetadata())
                            .build())
                    .switchIfEmpty(Mono.defer(() -> {
                        String dirPrefix = key.endsWith("/") ? key : key + "/";
                        return objectService.findByBucketPage(
                                new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery(
                                    bucket, dirPrefix, "", 1, List.of(".magrathea-internal/")))
                            .hasElements()
                            .map(isDir -> Boolean.TRUE.equals(isDir)
                                ? StatResponse.newBuilder()
                                    .setExists(true)
                                    .setKind(EntryKind.ENTRY_KIND_DIRECTORY)
                                    .build()
                                : StatResponse.newBuilder().setExists(false).build());
                    }));
        }, responseObserver);
    }

    @Override
    public void listDir(ListDirRequest request, StreamObserver<ListDirResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String prefix = normalizePrefix(request.getPrefix());
        int limit = request.getMaxEntries() <= 0
                ? properties.getMaxListEntries()
                : Math.min(request.getMaxEntries(), properties.getMaxListEntries());

        executeGuarded(request.getDelegation(), bucket, prefix, "s3:ListBucket", identity ->
                bucketService.findByName(bucket)
                        .switchIfEmpty(Mono.error(new BucketNotFoundException(bucket)))
                        .flatMap(b -> scanDirectDirectoryChildrenPaged(bucket, prefix, limit)),
                responseObserver);
    }

    private Mono<ListDirResponse> scanDirectDirectoryChildrenPaged(String bucket, String prefix, int limit) {
        return Mono.defer(() -> {
            Set<String> dirs = new TreeSet<>();
            Map<String, S3Object> files = new TreeMap<>();
            List<String> excludedPrefixes = new ArrayList<>();
            excludedPrefixes.add(".magrathea-internal/");
            int pageSize = Math.min(Math.max(limit + 1, 64), 512);
            return collectDirectoryPage(bucket, prefix, "", pageSize, limit, excludedPrefixes, dirs, files)
                .then(Mono.fromSupplier(() -> formatListDirResponse(dirs, files, limit)));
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
                new com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery(
                    bucket, prefix, afterKey, pageSize, excludedPrefixes))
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
                            // Exclude the entire discovered subdirectory prefix on subsequent pages
                            // so million-key subdirectories are skipped in O(log N) via prefixSuccessor.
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

    @Override
    public void readRange(ReadRangeRequest request, StreamObserver<ReadRangeResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        long offset = request.getOffset();
        int requestedLength = request.getLength();
        if (offset < 0 || requestedLength < 0 || requestedLength > properties.getMaxReadLengthBytes()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("Invalid read offset/length bounds")
                    .asRuntimeException());
            return;
        }
        int effectiveLength = requestedLength == 0 ? properties.getMaxReadLengthBytes() : requestedLength;

        executeGuarded(request.getDelegation(), bucket, key, "s3:GetObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            return objectService.getIntegrityVerifiedObjectWithContent(ObjectKey.of(bucket, key))
                    .switchIfEmpty(Mono.error(Status.NOT_FOUND.withDescription("Object not found").asRuntimeException()))
                    .flatMap(owc -> collectRange(owc.content(), offset, effectiveLength)
                            .map(slice -> {
                                long total = owc.object().size();
                                boolean eof = offset + slice.length >= total;
                                return ReadRangeResponse.newBuilder()
                                        .setData(ByteString.copyFrom(slice))
                                        .setTotalSizeBytes(total)
                                        .setEof(eof)
                                        .setEtag(owc.object().etag() == null ? "" : owc.object().etag())
                                        .build();
                            }));
        }, responseObserver);
    }

    @Override
    public void writeObject(WriteObjectRequest request, StreamObserver<WriteObjectResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        byte[] payload = request.getData().toByteArray();

        executeGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            if (!lockRegistry.isWriteAllowed(bucket, key, request.getLockToken())) {
                return Mono.error(Status.FAILED_PRECONDITION
                        .withDescription("Object is locked; matching lock_token required")
                        .asRuntimeException());
            }
            return bucketService.findByName(bucket)
                    .switchIfEmpty(Mono.error(new BucketNotFoundException(bucket)))
                    .flatMap(b -> {
                        Flux<DataBuffer> content = payload.length == 0
                                ? Flux.empty()
                                : Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(payload));
                        Map<String, String> normalizedMeta = new java.util.LinkedHashMap<>();
                        request.getUserMetadataMap().forEach((k, v) -> {
                            String lower = k.toLowerCase(java.util.Locale.ROOT);
                            normalizedMeta.put(lower.startsWith("x-amz-meta-") ? lower : "x-amz-meta-" + lower, v);
                        });
                        return objectService.saveObjectWithContent(
                                        ObjectKey.of(bucket, key),
                                        StorageClass.STANDARD.name(),
                                        ObjectChecksum.of(Set.of()),
                                        null,
                                        MediaType.APPLICATION_OCTET_STREAM_VALUE,
                                        payload.length,
                                        normalizedMeta,
                                        content)
                                .map(result -> WriteObjectResponse.newBuilder()
                                        .setBytesWritten(payload.length)
                                        .setEtag(result.aggregate() != null && result.aggregate().etag() != null
                                                ? result.aggregate().etag()
                                                : "")
                                        .build());
                    });
        }, responseObserver);
    }

    @Override
    public void renameObject(RenameObjectRequest request, StreamObserver<RenameObjectResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String srcKey = normalizeKey(request.getSourceKey());
        String dstKey = normalizeKey(request.getDestinationKey());

        executeGuarded(request.getDelegation(), bucket, srcKey, "s3:GetObject", identity -> {
            if (bucket.isEmpty() || srcKey.isEmpty() || dstKey.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT
                        .withDescription("bucket, source_key, and destination_key are required")
                        .asRuntimeException());
            }
            return authorizer.guardOperation(
                    identity,
                    new ObjectStoreApplicationAuthorizer.Target(bucket, srcKey, null, INGRESS_CHANNEL),
                    "s3:DeleteObject",
                    () -> authorizer.guardOperation(
                            identity,
                            new ObjectStoreApplicationAuthorizer.Target(bucket, dstKey, null, INGRESS_CHANNEL),
                            "s3:PutObject",
                            () -> {
                                if (!lockRegistry.isWriteAllowed(bucket, srcKey, request.getLockToken())
                                        || !lockRegistry.isWriteAllowed(bucket, dstKey, request.getLockToken())) {
                                    return Mono.error(Status.FAILED_PRECONDITION
                                            .withDescription("Source or destination object is locked")
                                            .asRuntimeException());
                                }
                                ObjectKey source = ObjectKey.of(bucket, srcKey);
                                ObjectKey destination = ObjectKey.of(bucket, dstKey);
                                return objectService.findByBucketAndKey(source)
                                        .switchIfEmpty(Mono.error(Status.NOT_FOUND
                                                .withDescription("Source object not found")
                                                .asRuntimeException()))
                                        .flatMap(srcObj -> objectService.findByBucketAndKey(destination)
                                                .map(existing -> true)
                                                .defaultIfEmpty(false)
                                                .flatMap(destExists -> {
                                                    if (destExists && !request.getOverwrite()) {
                                                        return Mono.error(Status.ALREADY_EXISTS
                                                                .withDescription("Destination already exists and overwrite=false")
                                                                .asRuntimeException());
                                                    }
                                                    return objectService.saveObjectWithContent(
                                                                    destination,
                                                                    srcObj.storageClass() == null
                                                                            ? StorageClass.STANDARD.name()
                                                                            : srcObj.storageClass(),
                                                                    ObjectChecksum.of(Set.of()),
                                                                    null,
                                                                    MediaType.APPLICATION_OCTET_STREAM_VALUE,
                                                                    srcObj.size(),
                                                                    srcObj.userMetadata(),
                                                                    objectService.getContent(source))
                                                            .then(objectService.deleteObject(srcObj))
                                                            .thenReturn(RenameObjectResponse.newBuilder()
                                                                    .setOverwritten(destExists)
                                                                    .build());
                                                }));
                            }));
        }, responseObserver);
    }

    @Override
    public void deleteObject(DeleteObjectRequest request, StreamObserver<DeleteObjectResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        executeGuarded(request.getDelegation(), bucket, key, "s3:DeleteObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            if (!lockRegistry.isWriteAllowed(bucket, key, request.getLockToken())) {
                return Mono.error(Status.FAILED_PRECONDITION
                        .withDescription("Object is locked; matching lock_token required")
                        .asRuntimeException());
            }
            return objectService.findByBucketAndKey(ObjectKey.of(bucket, key))
                    .flatMap(existing -> objectService.deleteObject(existing)
                            .thenReturn(DeleteObjectResponse.newBuilder().setDeleted(true).build()))
                    .switchIfEmpty(Mono.just(DeleteObjectResponse.newBuilder().setDeleted(false).build()));
        }, responseObserver);
    }

    @Override
    public void acquireLock(AcquireLockRequest request, StreamObserver<AcquireLockResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        executeGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            if (bucket.isEmpty() || key.isEmpty()) {
                return Mono.error(Status.INVALID_ARGUMENT.withDescription("bucket and key are required").asRuntimeException());
            }
            Duration ttl = request.getTtlSeconds() > 0 ? Duration.ofSeconds(request.getTtlSeconds()) : null;
            WebDavLockRegistry.LockAcquireResult result = lockRegistry.acquire(
                    bucket, key, identity.principalId().value(), ttl);
            return switch (result.status()) {
                case ACQUIRED -> Mono.just(AcquireLockResponse.newBuilder()
                        .setLockToken(result.entry().token())
                        .setExpiresAtEpochSec(result.entry().expiresAt().getEpochSecond())
                        .build());
                case CONFLICT -> Mono.error(Status.FAILED_PRECONDITION
                        .withDescription("Resource is already locked")
                        .asRuntimeException());
                case CAPACITY_EXCEEDED -> Mono.error(Status.RESOURCE_EXHAUSTED
                        .withDescription("Lock registry capacity exceeded")
                        .asRuntimeException());
            };
        }, responseObserver);
    }

    @Override
    public void releaseLock(ReleaseLockRequest request, StreamObserver<ReleaseLockResponse> responseObserver) {
        String bucket = normalizeBucket(request.getBucket());
        String key = normalizeKey(request.getKey());
        executeGuarded(request.getDelegation(), bucket, key, "s3:PutObject", identity -> {
            WebDavLockRegistry.ReleaseResult release = lockRegistry.release(bucket, key, request.getLockToken());
            return switch (release) {
                case RELEASED -> Mono.just(ReleaseLockResponse.newBuilder().setReleased(true).build());
                case NOT_LOCKED, TOKEN_MISMATCH -> Mono.error(Status.FAILED_PRECONDITION
                        .withDescription("Lock token does not match an active lock")
                        .asRuntimeException());
            };
        }, responseObserver);
    }

    private <T> void executeGuarded(
            GatewayDelegationEnvelope envelope,
            String bucket,
            String key,
            String action,
            Function<AuthenticatedIdentity, Mono<T>> operation,
            StreamObserver<T> responseObserver) {
        delegationVerifier.verifyEnvelope(envelope)
                .flatMap(identity -> authorizer.guardOperation(
                        identity,
                        new ObjectStoreApplicationAuthorizer.Target(bucket, key, null, INGRESS_CHANNEL),
                        action,
                        () -> operation.apply(identity)))
                .timeout(Duration.ofMillis(properties.getOperationTimeoutMillis()))
                .subscribe(
                        result -> {
                            responseObserver.onNext(result);
                            responseObserver.onCompleted();
                        },
                        error -> responseObserver.onError(mapError(error)));
    }

    private static StatusRuntimeException mapError(Throwable error) {
        if (error instanceof StatusRuntimeException sre) {
            return sre;
        }
        if (error instanceof HmacDelegatedContextVerifier.GatewayAuthenticationException) {
            return Status.UNAUTHENTICATED.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof HmacDelegatedContextVerifier.DelegationVerificationException) {
            return Status.PERMISSION_DENIED.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof ObjectStoreApplicationAuthorizer.ObjectStoreAuthorizationDeniedException) {
            return Status.PERMISSION_DENIED.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof BucketNotFoundException) {
            return Status.NOT_FOUND.withDescription(error.getMessage()).asRuntimeException();
        }
        if (error instanceof java.util.concurrent.TimeoutException) {
            return Status.DEADLINE_EXCEEDED.withDescription("Samba gateway operation timed out").asRuntimeException();
        }
        return Status.INTERNAL.withDescription(error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage())
                .asRuntimeException();
    }

    private static ListDirResponse buildListDirResponse(String prefix, List<S3Object> objects, int limit) {
        Set<String> dirs = new TreeSet<>();
        Map<String, S3Object> files = new TreeMap<>();
        for (S3Object obj : objects) {
            String key = obj.key().key();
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
                if (!dirName.isEmpty()) {
                    dirs.add(dirName);
                }
            } else {
                files.put(rel, obj);
            }
        }
        return formatListDirResponse(dirs, files, limit);
    }

    private static ListDirResponse formatListDirResponse(
            Set<String> dirs, Map<String, S3Object> files, int limit) {
        List<DirEntry> entries = new ArrayList<>();
        boolean truncated = false;
        for (String dir : dirs) {
            if (entries.size() >= limit) {
                truncated = true;
                break;
            }
            entries.add(DirEntry.newBuilder()
                    .setName(dir)
                    .setKind(EntryKind.ENTRY_KIND_DIRECTORY)
                    .build());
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
            }
        }
        return ListDirResponse.newBuilder()
                .addAllEntries(entries)
                .setTruncated(truncated)
                .build();
    }

    private static Mono<byte[]> collectRange(Flux<DataBuffer> content, long offset, int length) {
        return Mono.defer(() -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(length, 65536));
            long[] pos = new long[]{0L};
            return content
                    .doOnNext(buffer -> {
                        int readable = buffer.readableByteCount();
                        long bufStart = pos[0];
                        long bufEnd = bufStart + readable;
                        pos[0] = bufEnd;
                        long sliceStart = Math.max(offset, bufStart);
                        long sliceEnd = Math.min(offset + length, bufEnd);
                        try {
                            if (sliceStart < sliceEnd) {
                                int rel = (int) (sliceStart - bufStart);
                                int len = (int) (sliceEnd - sliceStart);
                                byte[] tmp = new byte[len];
                                buffer.readPosition(buffer.readPosition() + rel);
                                buffer.read(tmp);
                                out.write(tmp, 0, len);
                            }
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                    })
                    .then(Mono.fromSupplier(out::toByteArray));
        });
    }

    private static String normalizeBucket(String bucket) {
        return bucket == null ? "" : bucket.trim();
    }

    private static String normalizeKey(String key) {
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

    private static String normalizePrefix(String prefix) {
        String key = normalizeKey(prefix);
        if (!key.isEmpty() && !key.endsWith("/")) {
            return key + "/";
        }
        return key;
    }
}
