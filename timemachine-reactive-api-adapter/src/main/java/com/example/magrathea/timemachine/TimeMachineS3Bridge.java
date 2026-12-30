package com.example.magrathea.timemachine;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectListingPageQuery;
import com.example.magrathea.objectstore.reactive.repository.application.StitchedMultipartPart;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.ports.AuthorizationDecisionPort;

/**
 * Translates Apple Time Machine SMB2/SMB3 operations strictly 1-to-1 onto the existing
 * untouched S3 application layer ({@link ReactiveBucketService}, {@link ReactiveObjectService},
 * {@link ReactiveMultipartUploadService}).
 *
 * <p>Zero parallel storage state exists: every file, band, directory marker, extended attribute
 * stream, lock, and rename commits directly as a standard S3 object/multipart operation.</p>
 */
final class TimeMachineS3Bridge {

    static final String INGRESS_CHANNEL = "timemachine-smb";
    static final String XATTR_META_PREFIX = "x-amz-meta-xattr-";
    static final Scheduler STAGE_SCHEDULER = createPrewarmedStageScheduler();
    private static final String LOCK_TOKEN_META = "x-amz-meta-magrathea-lock-token";
    private static final String LOCK_EXPIRES_META = "x-amz-meta-magrathea-lock-expires-at";
    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();

    private static Scheduler createPrewarmedStageScheduler() {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                4,
                4,
                0L,
                TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                runnable -> {
                    Thread t = Thread.ofPlatform().daemon().unstarted(runnable);
                    t.setName("timemachine-stage-io");
                    return t;
                });
        executor.prestartAllCoreThreads();
        return Schedulers.fromExecutorService(executor, "timemachine-stage-io");
    }

    static final class AccessDeniedException extends RuntimeException {
        AccessDeniedException(String reason) {
            super(reason);
        }
    }

    static final class ObjectLockedException extends RuntimeException {
        ObjectLockedException(String key) {
            super("S3 object is locked: " + key);
        }
    }

    record StatEntry(boolean exists, boolean directory, long sizeBytes, Instant mtime, String etag,
                     Map<String, String> userMetadata) {}

    record ChildEntry(String name, boolean directory, long sizeBytes, Instant mtime) {}

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final ReactiveMultipartUploadService multipartService;
    private final AuthorizationDecisionPort<Map<String, String>, String> authorizer;
    private final TimeMachineProperties properties;
    private final Path stagingRoot;

    TimeMachineS3Bridge(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartService,
            AuthorizationDecisionPort<Map<String, String>, String> authorizer,
            TimeMachineProperties properties,
            Path stagingRoot) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.multipartService = Objects.requireNonNull(multipartService, "multipartService must not be null");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer must not be null");
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.stagingRoot = Objects.requireNonNull(stagingRoot, "stagingRoot must not be null");
    }

    Mono<Bucket> authorizeAndFindBucket(AuthenticatedIdentity identity, String bucketName) {
        return guard(identity, bucketName, "", "s3:ListBucket",
                () -> bucketService.findByName(bucketName));
    }

    Mono<List<String>> listBucketNames() {
        return bucketService.findAllBuckets().map(Bucket::name).collectList();
    }

    Mono<StatEntry> stat(AuthenticatedIdentity identity, String bucket, String relativeKey) {
        if (relativeKey == null || relativeKey.isEmpty()) {
            return guard(identity, bucket, "", "s3:ListBucket", () ->
                    bucketService.findByName(bucket)
                            .map(b -> new StatEntry(true, true, 0L, Instant.now(), "", Map.of()))
                            .defaultIfEmpty(new StatEntry(false, false, 0L, Instant.EPOCH, "", Map.of())));
        }
        String clean = stripSlashes(relativeKey);
        return guard(identity, bucket, clean, "s3:GetObject", () ->
                objectService.findByBucketAndKey(ObjectKey.of(bucket, clean))
                        .map(obj -> new StatEntry(
                                true,
                                false,
                                obj.size(),
                                obj.createdAt().toInstant(),
                                obj.etag() == null ? "" : obj.etag(),
                                obj.userMetadata()))
                        .switchIfEmpty(Mono.defer(() -> {
                            String dirKey = clean + "/";
                            return objectService.findByBucketAndKey(ObjectKey.of(bucket, dirKey))
                                    .map(marker -> new StatEntry(
                                            true,
                                            true,
                                            0L,
                                            marker.createdAt().toInstant(),
                                            "",
                                            marker.userMetadata()))
                                    .switchIfEmpty(Mono.defer(() -> objectService.findByBucketPage(
                                                    new S3ObjectListingPageQuery(
                                                            bucket, dirKey, "", 1, List.of(".magrathea-internal/")))
                                            .hasElements()
                                            .map(has -> has
                                                    ? new StatEntry(true, true, 0L, Instant.now(), "", Map.of())
                                                    : new StatEntry(false, false, 0L, Instant.EPOCH, "", Map.of()))));
                        })));
    }

    Mono<Void> createDirectoryMarker(AuthenticatedIdentity identity, String bucket, String relativeDir) {
        String dirKey = stripSlashes(relativeDir) + "/";
        return guard(identity, bucket, dirKey, "s3:PutObject", () ->
                checkNotLocked(ObjectKey.of(bucket, dirKey))
                        .then(objectService.saveVersionedObjectWithContent(
                                ObjectKey.of(bucket, dirKey),
                                StorageClass.STANDARD.name(),
                                ObjectChecksum.of(Set.of()),
                                null,
                                "application/x-directory",
                                0L,
                                Map.of("x-amz-meta-timemachine-directory", "true"),
                                Flux.empty(),
                                ConditionalWritePrecondition.unconditional()))
                        .then());
    }

    Mono<Void> createExclusiveEmptyObject(AuthenticatedIdentity identity, String bucket, String relativeKey) {
        String clean = stripSlashes(relativeKey);
        ObjectKey objKey = ObjectKey.of(bucket, clean);
        return guard(identity, bucket, clean, "s3:PutObject", () ->
                checkNotLocked(objKey)
                        .then(objectService.saveVersionedObjectWithContent(
                                objKey,
                                StorageClass.STANDARD.name(),
                                ObjectChecksum.of(Set.of()),
                                null,
                                "application/octet-stream",
                                0L,
                                Map.of("x-amz-meta-ingress", INGRESS_CHANNEL),
                                Flux.empty(),
                                new ConditionalWritePrecondition(null, "*")))
                        .then());
    }

    /**
     * Commits a staged file through {@link ReactiveObjectService#saveStreamWithAutoMultipart},
     * delegating automatic single-PUT vs S3 Multipart Upload switching strictly to
     * {@code object-store-reactive-application}.
     */
    Mono<S3Object> commitStagedFile(
            AuthenticatedIdentity identity,
            String bucket,
            String relativeKey,
            Path stagedFile,
            long fileSize,
            boolean exclusiveCreate,
            Map<String, String> preservedUserMetadata) {
        String clean = stripSlashes(relativeKey);
        ObjectKey objKey = ObjectKey.of(bucket, clean);
        Map<String, String> meta = new LinkedHashMap<>(preservedUserMetadata == null ? Map.of() : preservedUserMetadata);
        meta.putIfAbsent("x-amz-meta-ingress", INGRESS_CHANNEL);

        return guard(identity, bucket, clean, "s3:PutObject", () ->
                checkNotLocked(objKey).then(Mono.defer(() -> {
                    ConditionalWritePrecondition cond = exclusiveCreate
                            ? new ConditionalWritePrecondition(null, "*")
                            : ConditionalWritePrecondition.unconditional();
                    Flux<DataBuffer> stream = fileSize == 0L
                            ? Flux.empty()
                            : DataBufferUtils.read(stagedFile, BUFFER_FACTORY, 65536);
                    return objectService.saveStreamWithAutoMultipart(
                                    objKey,
                                    StorageClass.STANDARD.name(),
                                    ObjectChecksum.of(Set.of()),
                                    null,
                                    "application/octet-stream",
                                    fileSize,
                                    meta,
                                    stream,
                                    cond)
                            .map(ReactiveObjectService.VersionedObjectResult::object);
                })));
    }

    Mono<Path> materializeExistingToStagingFile(String bucket, String relativeKey, Path targetStagingFile) {
        String clean = stripSlashes(relativeKey);
        return objectService.getIntegrityVerifiedObjectWithContent(ObjectKey.of(bucket, clean))
                .flatMap(owc -> Mono.using(
                        () -> {
                            Files.createDirectories(targetStagingFile.getParent());
                            return FileChannel.open(
                                    targetStagingFile,
                                    StandardOpenOption.CREATE,
                                    StandardOpenOption.TRUNCATE_EXISTING,
                                    StandardOpenOption.WRITE);
                        },
                        ch -> owc.content()
                                .publishOn(STAGE_SCHEDULER)
                                .doOnNext(buf -> {
                                    try {
                                        int n = buf.readableByteCount();
                                        byte[] b = new byte[n];
                                        buf.read(b);
                                        ByteBuffer bb = ByteBuffer.wrap(b);
                                        while (bb.hasRemaining()) {
                                            ch.write(bb);
                                        }
                                    } catch (IOException e) {
                                        throw new UncheckedIOException(e);
                                    } finally {
                                        DataBufferUtils.release(buf);
                                    }
                                })
                                .then(Mono.just(targetStagingFile)),
                        ch -> {
                            try {
                                ch.close();
                            } catch (IOException ignored) {
                            }
                        }));
    }

    Mono<byte[]> readRange(AuthenticatedIdentity identity, String bucket, String relativeKey, long offset, int length) {
        String clean = stripSlashes(relativeKey);
        return guard(identity, bucket, clean, "s3:GetObject", () ->
                objectService.getIntegrityVerifiedObjectWithContent(ObjectKey.of(bucket, clean))
                        .flatMap(owc -> {
                            long total = owc.object().size();
                            if (offset >= total) {
                                owc.content().subscribe(DataBufferUtils::release);
                                return Mono.empty();
                            }
                            int effLen = (int) Math.min(length, total - offset);
                            return collectStream(sliceRange(owc.content(), offset, effLen), effLen);
                        }));
    }

    Mono<Void> writeStreamXattr(
            AuthenticatedIdentity identity,
            String bucket,
            String baseRelativeKey,
            String streamName,
            byte[] data) {
        String clean = stripSlashes(baseRelativeKey);
        String metaKey = XATTR_META_PREFIX + HexFormat.of().formatHex(streamName.getBytes(StandardCharsets.UTF_8));
        String encoded = Base64.getEncoder().encodeToString(data);
        return guard(identity, bucket, clean, "s3:PutObject", () ->
                findObjectOrDirMarker(bucket, clean)
                        .flatMap(existing -> checkNotLocked(existing.key()).then(Mono.defer(() -> {
                            Map<String, String> updated = new LinkedHashMap<>(existing.userMetadata());
                            updated.put(metaKey, encoded);
                            var checksum = existing.checksum() != null
                                    ? existing.checksum()
                                    : ObjectChecksum.of(Set.of());
                            var replaced = ActiveS3Object.restoreActive(
                                            existing.key(),
                                            existing.storageClass(),
                                            updated,
                                            existing.encryption(),
                                            checksum,
                                            existing.size(),
                                            existing.createdAt(),
                                            List.of())
                                    .withEtag(existing.etag())
                                    .withObjectTags(existing.objectTags())
                                    .clearEvents();
                            return objectService.saveObject(replaced).then();
                        }))));
    }

    Mono<byte[]> readStreamXattr(
            AuthenticatedIdentity identity, String bucket, String baseRelativeKey, String streamName) {
        String clean = stripSlashes(baseRelativeKey);
        String metaKey = XATTR_META_PREFIX + HexFormat.of().formatHex(streamName.getBytes(StandardCharsets.UTF_8));
        return guard(identity, bucket, clean, "s3:GetObject", () ->
                findObjectOrDirMarker(bucket, clean)
                        .flatMap(existing -> {
                            String val = existing.userMetadata().get(metaKey);
                            return val == null ? Mono.empty() : Mono.just(Base64.getDecoder().decode(val));
                        }));
    }

    Mono<Void> rename(
            AuthenticatedIdentity identity,
            String bucket,
            String srcRelative,
            String dstRelative,
            boolean replaceIfExists) {
        String srcClean = stripSlashes(srcRelative);
        String dstClean = stripSlashes(dstRelative);
        if (srcClean.equals(dstClean)) {
            return Mono.empty();
        }
        return guard(identity, bucket, srcClean, "s3:GetObject", () ->
                guard(identity, bucket, srcClean, "s3:DeleteObject", () ->
                        guard(identity, bucket, dstClean, "s3:PutObject", () -> {
                            ObjectKey srcKey = ObjectKey.of(bucket, srcClean);
                            ObjectKey dstKey = ObjectKey.of(bucket, dstClean);
                            return checkNotLocked(srcKey)
                                    .then(checkNotLocked(dstKey))
                                    .then(objectService.findByBucketAndKey(srcKey)
                                            .flatMap(found -> objectService.findByBucketAndKey(dstKey)
                                                    .hasElement()
                                                    .flatMap(dstExists -> {
                                                        if (dstExists && !replaceIfExists) {
                                                            return Mono.error(new ObjectWritePreconditionFailedException());
                                                        }
                                                        return objectService.renameObject(bucket, srcKey, dstKey);
                                                    })
                                                    .thenReturn(Boolean.TRUE))
                                            .switchIfEmpty(Mono.defer(() -> renamePrefix(
                                                    bucket, srcClean + "/", dstClean + "/", replaceIfExists)))
                                            .then());
                        })));
    }

    private Mono<Boolean> renamePrefix(String bucket, String srcPrefix, String dstPrefix, boolean replaceIfExists) {
        return objectService.findByBucketPage(
                        new S3ObjectListingPageQuery(bucket, srcPrefix, "", 1024, List.of(".magrathea-internal/")))
                .collectList()
                .flatMap(objs -> {
                    List<S3Object> matching = objs.stream()
                            .filter(o -> o.key().key().startsWith(srcPrefix))
                            .toList();
                    if (matching.isEmpty()) {
                        return Mono.error(new IllegalArgumentException("Source not found: " + srcPrefix));
                    }
                    return Flux.fromIterable(matching)
                            .concatMap(o -> {
                                String suffix = o.key().key().substring(srcPrefix.length());
                                ObjectKey dst = ObjectKey.of(bucket, dstPrefix + suffix);
                                return checkNotLocked(o.key())
                                        .then(checkNotLocked(dst))
                                        .then(replaceIfExists
                                                ? Mono.empty()
                                                : objectService.findByBucketAndKey(dst)
                                                        .flatMap(e -> Mono.<Void>error(
                                                                new ObjectWritePreconditionFailedException())))
                                        .then(objectService.renameObject(bucket, o.key(), dst));
                            })
                            .then(Mono.just(Boolean.TRUE));
                });
    }

    Mono<Void> delete(AuthenticatedIdentity identity, String bucket, String relativeKey) {
        String clean = stripSlashes(relativeKey);
        ObjectKey fileKey = ObjectKey.of(bucket, clean);
        ObjectKey dirKey = ObjectKey.of(bucket, clean + "/");
        return guard(identity, bucket, clean, "s3:DeleteObject", () ->
                checkNotLocked(fileKey)
                        .then(objectService.findByBucketAndKey(fileKey)
                                .flatMap(obj -> objectService.deleteObject(obj).thenReturn(Boolean.TRUE))
                                .switchIfEmpty(Mono.defer(() -> checkNotLocked(dirKey)
                                        .then(objectService.findByBucketAndKey(dirKey))
                                        .flatMap(marker -> objectService.deleteObject(marker).thenReturn(Boolean.TRUE))
                                        .defaultIfEmpty(Boolean.FALSE)))
                                .then()));
    }

    Mono<List<ChildEntry>> listDirectChildren(
            AuthenticatedIdentity identity, String bucket, String relativeDir) {
        String prefix = (relativeDir == null || relativeDir.isBlank()) ? "" : stripSlashes(relativeDir) + "/";
        return guard(identity, bucket, prefix, "s3:ListBucket", () -> Mono.defer(() -> {
            Set<String> dirs = new TreeSet<>();
            Map<String, S3Object> files = new TreeMap<>();
            List<String> excluded = new ArrayList<>();
            excluded.add(".magrathea-internal/");
            return collectDirPage(bucket, prefix, "", excluded, dirs, files)
                    .then(Mono.fromSupplier(() -> {
                        List<ChildEntry> result = new ArrayList<>(dirs.size() + files.size());
                        for (String d : dirs) {
                            result.add(new ChildEntry(d, true, 0L, Instant.now()));
                        }
                        for (Map.Entry<String, S3Object> e : files.entrySet()) {
                            result.add(new ChildEntry(
                                    e.getKey(),
                                    false,
                                    e.getValue().size(),
                                    e.getValue().createdAt().toInstant()));
                        }
                        return result;
                    }));
        }));
    }

    private Mono<Void> collectDirPage(
            String bucket,
            String prefix,
            String afterKey,
            List<String> excluded,
            Set<String> dirs,
            Map<String, S3Object> files) {
        return objectService.findByBucketPage(
                        new S3ObjectListingPageQuery(bucket, prefix, afterKey, 512, excluded))
                .collectList()
                .flatMap(batch -> {
                    if (batch.isEmpty()) {
                        return Mono.empty();
                    }
                    String lastKey = afterKey;
                    boolean newDir = false;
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
                            String dn = rel.substring(0, slash);
                            if (!dn.isEmpty() && dirs.add(dn)) {
                                excluded.add(prefix + dn + "/");
                                newDir = true;
                            }
                        } else {
                            files.put(rel, obj);
                        }
                    }
                    if (batch.size() < 512 && !newDir) {
                        return Mono.empty();
                    }
                    return collectDirPage(bucket, prefix, lastKey, excluded, dirs, files);
                });
    }

    Mono<Long> computeBucketUsedBytes(String bucket) {
        return sumBucketBytesPage(bucket, "", 0L);
    }

    private Mono<Long> sumBucketBytesPage(String bucket, String afterKey, long acc) {
        return objectService.findByBucketPage(
                        new S3ObjectListingPageQuery(bucket, "", afterKey, 512, List.of(".magrathea-internal/")))
                .collectList()
                .flatMap(batch -> {
                    if (batch.isEmpty()) {
                        return Mono.just(acc);
                    }
                    long sum = acc;
                    String last = afterKey;
                    for (S3Object o : batch) {
                        sum += o.size();
                        last = o.key().key();
                    }
                    if (batch.size() < 512) {
                        return Mono.just(sum);
                    }
                    return sumBucketBytesPage(bucket, last, sum);
                });
    }

    Path newHandleTempFile(long volatileFileId) throws IOException {
        Path handlesDir = stagingRoot.resolve("open-handles");
        Files.createDirectories(handlesDir);
        return handlesDir.resolve("fh-" + volatileFileId + ".tmp");
    }

    private Mono<S3Object> findObjectOrDirMarker(String bucket, String cleanKey) {
        return objectService.findByBucketAndKey(ObjectKey.of(bucket, cleanKey))
                .switchIfEmpty(Mono.defer(() ->
                        objectService.findByBucketAndKey(ObjectKey.of(bucket, cleanKey + "/"))));
    }

    private Mono<Void> checkNotLocked(ObjectKey key) {
        List<ObjectKey> chain = new ArrayList<>();
        chain.add(key);
        String k = key.key();
        int idx = 0;
        while ((idx = k.indexOf('/', idx)) >= 0) {
            String dir = k.substring(0, idx + 1);
            if (!dir.equals(k)) {
                chain.add(ObjectKey.of(key.bucket(), dir));
            }
            idx++;
        }
        Instant now = Instant.now();
        return Flux.fromIterable(chain)
                .concatMap(candidate -> objectService.findByBucketAndKey(candidate)
                        .flatMap(obj -> {
                            if (hasActiveMetadataLock(obj.userMetadata(), now)) {
                                return Mono.error(new ObjectLockedException(candidate.key()));
                            }
                            return objectService.getObjectLegalHold(candidate.bucket(), candidate)
                                    .flatMap(lh -> lh.status()
                                            ? Mono.error(new ObjectLockedException(candidate.key()))
                                            : Mono.empty());
                        }))
                .then();
    }

    private static boolean hasActiveMetadataLock(Map<String, String> meta, Instant now) {
        if (meta == null || meta.isEmpty()) {
            return false;
        }
        String token = null;
        String exp = null;
        for (Map.Entry<String, String> e : meta.entrySet()) {
            String lower = e.getKey().toLowerCase(Locale.ROOT);
            if (LOCK_TOKEN_META.equals(lower)) {
                token = e.getValue();
            } else if (LOCK_EXPIRES_META.equals(lower)) {
                exp = e.getValue();
            }
        }
        if (token == null || token.isBlank()) {
            return false;
        }
        if (exp != null && !exp.isBlank()) {
            try {
                if (now.getEpochSecond() >= Long.parseLong(exp.trim())) {
                    return false;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        return true;
    }

    private <T> Mono<T> guard(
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
                        : Mono.error(new AccessDeniedException(decision.reasonCode())));
    }

    private static Mono<byte[]> collectStream(Flux<DataBuffer> stream, int expectedMax) {
        return Mono.defer(() -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(256, Math.min(expectedMax, 65536)));
            return stream.doOnNext(buf -> {
                try {
                    int n = buf.readableByteCount();
                    byte[] b = new byte[n];
                    buf.read(b);
                    out.write(b, 0, n);
                } finally {
                    DataBufferUtils.release(buf);
                }
            }).then(Mono.fromSupplier(out::toByteArray));
        });
    }

    private static Flux<DataBuffer> sliceRange(Flux<DataBuffer> source, long offset, long length) {
        if (length <= 0) {
            return source.doOnNext(DataBufferUtils::release).thenMany(Flux.empty());
        }
        return Flux.defer(() -> {
            AtomicLong pos = new AtomicLong(0L);
            AtomicBoolean finished = new AtomicBoolean(false);
            long endExclusive = offset + length;
            return source
                    .takeUntil(buf -> pos.get() >= endExclusive)
                    .concatMap(buffer -> {
                        if (finished.get()) {
                            DataBufferUtils.release(buffer);
                            return Mono.empty();
                        }
                        int readable = buffer.readableByteCount();
                        long chunkStart = pos.getAndAdd(readable);
                        long chunkEnd = chunkStart + readable;
                        if (chunkEnd <= offset || chunkStart >= endExclusive) {
                            DataBufferUtils.release(buffer);
                            if (chunkStart >= endExclusive) {
                                finished.set(true);
                            }
                            return Mono.empty();
                        }
                        int sliceStart = (int) Math.max(0L, offset - chunkStart);
                        int sliceEnd = (int) Math.min((long) readable, endExclusive - chunkStart);
                        int sliceLen = sliceEnd - sliceStart;
                        if (chunkStart + sliceEnd >= endExclusive) {
                            finished.set(true);
                        }
                        if (sliceStart == 0 && sliceLen == readable) {
                            return Mono.just(buffer);
                        }
                        try {
                            byte[] bytes = new byte[sliceLen];
                            buffer.readPosition(buffer.readPosition() + sliceStart);
                            buffer.read(bytes);
                            return Mono.just(buffer.factory().wrap(bytes));
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                    });
        });
    }

    private static Mono<Void> cleanupDirAsync(Path dir) {
        return Mono.fromRunnable(() -> {
            if (Files.exists(dir)) {
                try (var walk = Files.walk(dir)) {
                    for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(p);
                    }
                } catch (IOException ignored) {
                }
            }
        }).subscribeOn(STAGE_SCHEDULER).then();
    }

    static String stripSlashes(String raw) {
        if (raw == null) {
            return "";
        }
        String s = raw.replace('\\', '/').trim();
        while (s.startsWith("/")) {
            s = s.substring(1);
        }
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        if (s.contains("..") || s.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Illegal path traversal: " + raw);
        }
        return s;
    }

    private static MessageDigest newDigest(String alg) {
        try {
            return MessageDigest.getInstance(alg);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(alg, e);
        }
    }
}
