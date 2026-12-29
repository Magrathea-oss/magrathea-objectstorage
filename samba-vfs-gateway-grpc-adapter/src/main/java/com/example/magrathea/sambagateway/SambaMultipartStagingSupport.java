package com.example.magrathea.sambagateway;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.StitchedMultipartPart;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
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
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/**
 * Adapter-local multipart part staging coordinator for {@code samba-vfs-gateway-grpc-adapter}.
 *
 * <p>Uses exclusively the untouched {@link ReactiveMultipartUploadService} and
 * {@link ReactiveObjectService#completeMultipartObject} S3 application operations, staging
 * transient part bodies on the same filesystem as {@code storage.engine.filesystem.root} so
 * {@link StitchedMultipartPart} performs zero-copy {@code PartUnit} manifest stitching.</p>
 */
final class SambaMultipartStagingSupport {

    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();

    record PartUploadResult(int partNumber, String etag, long sizeBytes) {}
    record CompletedPartSpec(int partNumber, String etag) {}
    record CompletedUploadResult(String etag, long totalSizeBytes, String versionId) {}

    private record StagedPartInfo(Path file, long size, String etag, String sha256Hex) {}

    private final ReactiveMultipartUploadService multipartService;
    private final ReactiveObjectService objectService;
    private final Path stagingRoot;
    private final ConcurrentHashMap<String, String> storageClassByUpload = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, StagedPartInfo> partInfoByUploadAndNumber = new ConcurrentHashMap<>();

    SambaMultipartStagingSupport(
            ReactiveMultipartUploadService multipartService,
            ReactiveObjectService objectService,
            Path stagingRoot) {
        this.multipartService = Objects.requireNonNull(multipartService, "multipartService must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.stagingRoot = Objects.requireNonNull(stagingRoot, "stagingRoot must not be null");
    }

    Mono<MultipartUpload> initiate(ObjectKey key, String storageClass) {
        String effectiveClass = (storageClass == null || storageClass.isBlank())
                ? StorageClass.STANDARD.name()
                : storageClass.trim();
        return objectService.verifyBucketExists(key.bucket())
                .flatMap(bucket -> {
                    UploadId uploadId = UploadId.generate();
                    MultipartUpload upload = MultipartUpload.create(
                            MultipartUpload.Id.generate(),
                            Bucket.Id.of(key.bucket()),
                            key,
                            uploadId);
                    storageClassByUpload.put(uploadId.value(), effectiveClass);
                    return multipartService.saveUpload(upload.clearEvents())
                            .thenReturn(upload);
                });
    }

    Mono<PartUploadResult> uploadPart(UploadId uploadId, int partNumber, Flux<DataBuffer> content) {
        PartNumber pn = PartNumber.of(partNumber);
        return multipartService.findById(uploadId)
                .switchIfEmpty(Mono.error(new MultipartUploadNotFoundException(uploadId)))
                .flatMap(upload -> {
                    if (!upload.isActive()) {
                        return Mono.error(new MultipartUploadNotFoundException(uploadId));
                    }
                    return stageStreamToPartFile(uploadId, pn.value(), content)
                            .flatMap(staged -> {
                                UploadPart domainPart = UploadPart.of(
                                        pn, staged.etag(), staged.size(), Instant.now());
                                MultipartUpload updated = replaceOrAppendPart(upload, domainPart);
                                partInfoByUploadAndNumber.put(partKey(uploadId, pn.value()), staged);
                                return multipartService.saveUpload(updated.clearEvents())
                                        .thenReturn(new PartUploadResult(pn.value(), staged.etag(), staged.size()));
                            });
                });
    }

    Mono<PartUploadResult> uploadPartCopy(
            UploadId uploadId,
            int partNumber,
            ObjectKey sourceKey,
            long startInclusive,
            long endInclusive) {
        if (startInclusive < 0 || endInclusive < startInclusive) {
            return Mono.error(new IllegalArgumentException("Invalid UploadPartCopy byte range"));
        }
        long length = endInclusive - startInclusive + 1L;
        return objectService.getIntegrityVerifiedObjectWithContent(sourceKey)
                .switchIfEmpty(Mono.error(new IllegalArgumentException("Copy source not found: " + sourceKey)))
                .flatMap(owc -> {
                    if (endInclusive >= owc.object().size()) {
                        owc.content().subscribe(DataBufferUtils::release);
                        return Mono.error(new IllegalArgumentException("Copy range exceeds object size"));
                    }
                    Flux<DataBuffer> sliced = sliceRange(owc.content(), startInclusive, length);
                    return uploadPart(uploadId, partNumber, sliced);
                });
    }

    Mono<CompletedUploadResult> complete(
            UploadId uploadId,
            List<CompletedPartSpec> specs,
            Map<String, String> userMetadata) {
        if (specs == null || specs.isEmpty()) {
            return Mono.error(new IllegalArgumentException("CompleteMultipartUpload requires at least one part"));
        }
        return multipartService.findById(uploadId)
                .switchIfEmpty(Mono.error(new MultipartUploadNotFoundException(uploadId)))
                .flatMap(upload -> {
                    if (!upload.isActive()) {
                        return Mono.error(new MultipartUploadNotFoundException(uploadId));
                    }
                    List<StitchedMultipartPart> stitchedParts = new ArrayList<>(specs.size());
                    MessageDigest compositeMd5 = newDigest("MD5");
                    long totalBytes = 0L;
                    int prevPart = 0;
                    for (CompletedPartSpec spec : specs) {
                        if (spec.partNumber() <= prevPart) {
                            return Mono.error(new IllegalArgumentException("Multipart parts must be in ascending order"));
                        }
                        prevPart = spec.partNumber();
                        StagedPartInfo info = partInfoByUploadAndNumber.get(partKey(uploadId, spec.partNumber()));
                        if (info == null || !Files.exists(info.file())) {
                            return Mono.error(new IllegalArgumentException(
                                    "Missing staged part " + spec.partNumber() + " for upload " + uploadId.value()));
                        }
                        String cleanSpecEtag = stripQuotes(spec.etag());
                        if (!cleanSpecEtag.isEmpty() && !cleanSpecEtag.equalsIgnoreCase(info.etag())) {
                            return Mono.error(new IllegalArgumentException(
                                    "Part ETag mismatch on part " + spec.partNumber()));
                        }
                        compositeMd5.update(HexFormat.of().parseHex(info.etag()));
                        totalBytes += info.size();
                        stitchedParts.add(new StitchedMultipartPart(
                                spec.partNumber(),
                                info.file(),
                                info.size(),
                                info.etag(),
                                info.sha256Hex()));
                    }
                    String compositeEtag = "\"" + HexFormat.of().formatHex(compositeMd5.digest()) + "-" + specs.size() + "\"";
                    String storageClass = storageClassByUpload.getOrDefault(
                            uploadId.value(), StorageClass.STANDARD.name());
                    ActiveS3Object targetObject = ActiveS3Object.create(
                                    upload.key(),
                                    storageClass,
                                    userMetadata == null ? Map.of() : userMetadata,
                                    null,
                                    ObjectChecksum.of(Set.of()),
                                    totalBytes,
                                    ZonedDateTime.now(ZoneOffset.UTC))
                            .withEtag(compositeEtag);

                    List<Path> partFiles = stitchedParts.stream().map(StitchedMultipartPart::sourceFile).toList();
                    long finalTotal = totalBytes;
                    return objectService.completeMultipartObject(
                                    targetObject,
                                    stitchedParts,
                                    () -> Flux.fromIterable(partFiles)
                                            .concatMap(file -> DataBufferUtils.read(file, BUFFER_FACTORY, 65536)),
                                    storageClass)
                            .flatMap(res -> multipartService.saveUpload(upload.withCompleted().clearEvents())
                                    .then(cleanupUploadStagingAsync(uploadId, specs.size()))
                                    .thenReturn(new CompletedUploadResult(
                                            res.object() != null && res.object().etag() != null
                                                    ? res.object().etag()
                                                    : compositeEtag,
                                            finalTotal,
                                            res.versionId())));
                });
    }

    Mono<Void> abort(UploadId uploadId) {
        return multipartService.findById(uploadId)
                .flatMap(upload -> multipartService.deleteUpload(upload.withAborted().clearEvents())
                        .then(cleanupUploadStagingAsync(uploadId, 10_000)))
                .then();
    }

    private Mono<StagedPartInfo> stageStreamToPartFile(UploadId uploadId, int partNumber, Flux<DataBuffer> content) {
        return Mono.fromCallable(() -> {
                    Path dir = uploadDir(uploadId);
                    Files.createDirectories(dir);
                    return dir.resolve("part-" + partNumber + ".bin");
                })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(target -> {
                    Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
                    MessageDigest md5 = newDigest("MD5");
                    MessageDigest sha256 = newDigest("SHA-256");
                    AtomicLong size = new AtomicLong();
                    return Mono.using(
                                    () -> FileChannel.open(
                                            tmp,
                                            StandardOpenOption.CREATE,
                                            StandardOpenOption.TRUNCATE_EXISTING,
                                            StandardOpenOption.WRITE),
                                    channel -> content
                                            .publishOn(Schedulers.boundedElastic())
                                            .doOnNext(buf -> {
                                                try {
                                                    int len = buf.readableByteCount();
                                                    byte[] bytes = new byte[len];
                                                    buf.read(bytes);
                                                    md5.update(bytes);
                                                    sha256.update(bytes);
                                                    size.addAndGet(len);
                                                    ByteBuffer bb = ByteBuffer.wrap(bytes);
                                                    while (bb.hasRemaining()) {
                                                        channel.write(bb);
                                                    }
                                                } catch (IOException ioe) {
                                                    throw new UncheckedIOException(ioe);
                                                } finally {
                                                    DataBufferUtils.release(buf);
                                                }
                                            })
                                            .then(Mono.fromCallable(() -> {
                                                channel.force(true);
                                                return Boolean.TRUE;
                                            }).subscribeOn(Schedulers.boundedElastic())),
                                    channel -> {
                                        try {
                                            channel.close();
                                        } catch (IOException ignored) {
                                        }
                                    })
                            .flatMap(done -> Mono.fromCallable(() -> {
                                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                                String md5Hex = HexFormat.of().formatHex(md5.digest());
                                String sha256Hex = HexFormat.of().formatHex(sha256.digest());
                                return new StagedPartInfo(target, size.get(), md5Hex, sha256Hex);
                            }).subscribeOn(Schedulers.boundedElastic()))
                            .doOnError(err -> {
                                try {
                                    Files.deleteIfExists(tmp);
                                } catch (IOException ignored) {
                                }
                            });
                });
    }

    private Mono<Void> cleanupUploadStagingAsync(UploadId uploadId, int maxPartHint) {
        return Mono.fromRunnable(() -> {
            storageClassByUpload.remove(uploadId.value());
            String prefix = uploadId.value() + ":";
            partInfoByUploadAndNumber.keySet().removeIf(k -> k.startsWith(prefix));
            Path dir = uploadDir(uploadId);
            if (Files.exists(dir)) {
                try (var walk = Files.walk(dir)) {
                    for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(p);
                    }
                } catch (IOException ignored) {
                }
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    private Path uploadDir(UploadId uploadId) {
        String safe = uploadId.value().replaceAll("[^A-Za-z0-9._-]", "_");
        return stagingRoot.resolve(safe);
    }

    private static MultipartUpload replaceOrAppendPart(MultipartUpload upload, UploadPart newPart) {
        List<UploadPart> retained = upload.parts().stream()
                .filter(p -> p.partNumber().value() != newPart.partNumber().value())
                .toList();
        MultipartUpload rebuilt = MultipartUpload.restore(
                upload.id(),
                upload.bucketId(),
                upload.key(),
                upload.uploadId(),
                upload.initiated(),
                retained,
                upload.completed(),
                upload.aborted());
        return rebuilt.withPart(newPart);
    }

    private static String partKey(UploadId uploadId, int partNumber) {
        return uploadId.value() + ":" + partNumber;
    }

    private static String stripQuotes(String etag) {
        if (etag == null) {
            return "";
        }
        String t = etag.trim();
        if (t.length() >= 2 && t.startsWith("\"") && t.endsWith("\"")) {
            return t.substring(1, t.length() - 1);
        }
        return t;
    }

    static Flux<DataBuffer> sliceRange(Flux<DataBuffer> source, long offset, long length) {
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

    private static MessageDigest newDigest(String algorithm) {
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(algorithm + " unavailable", e);
        }
    }
}
