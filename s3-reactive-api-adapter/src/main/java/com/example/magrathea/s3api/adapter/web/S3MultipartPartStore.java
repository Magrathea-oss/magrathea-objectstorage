package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.objectstore.reactive.repository.application.StitchedMultipartPart;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * Filesystem-backed store for uploaded multipart part bodies.
 *
 * <p>The multipart aggregate tracks S3-visible part metadata (part number, ETag,
 * size, last-modified). This adapter-local store keeps the corresponding part
 * bytes under the configured storage root so CompleteMultipartUpload can assemble
 * and persist the final S3 object through the normal object service.</p>
 */
public class S3MultipartPartStore {

    private static final DefaultDataBufferFactory DATA_BUFFER_FACTORY = new DefaultDataBufferFactory();
    private static final int READ_BUFFER_SIZE = 64 * 1024;
    private static final String PROVENANCE_VERSION = "1";
    private static final String PROVENANCE_SUFFIX = ".properties";

    private final Path root;
    private final Path provenanceRoot;
    private final Clock provenanceClock;
    private final String processSession;
    private final ConcurrentSkipListMap<String, OrphanProvenance> provenances =
            new ConcurrentSkipListMap<>();
    private final ConcurrentHashMap<String, String> partSha256ByKey =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> uploadStorageClasses =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, UploadObjectLockHeaders> uploadObjectLockHeaders =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, java.util.Map<String, String>> uploadMetadataById =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, java.util.Map<String, String>> uploadTagsById =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, String> uploadChecksumAlgorithmById =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CompletedUploadRecord> completedUploadsById =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, UploadOwnershipAcl> uploadOwnershipAclById =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, UploadEncryptionSpec> uploadEncryptionById =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, java.util.Map<com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm, String>> partChecksumsByKey =
            new ConcurrentHashMap<>();

    public record CompletedUploadRecord(
            String bucket,
            String key,
            String etag,
            String versionId,
            com.example.magrathea.objectstore.domain.valueobject.ChecksumValue checksumValue,
            String checksumType) {
        public CompletedUploadRecord(String bucket, String key, String etag, String versionId) {
            this(bucket, key, etag, versionId, null, null);
        }
    }

    public record UploadEncryptionSpec(String mode, String sseAlgo, String kmsKeyId, String ssecKeyMd5B64) {
        public static final UploadEncryptionSpec NONE = new UploadEncryptionSpec("NONE", null, null, null);
    }

    public record UploadOwnershipAcl(
            S3AclSupport.CanonicalIdentity initiator,
            S3AclSupport.CanonicalIdentity owner,
            S3AclSupport.AclPolicy aclPolicy) {}

    protected S3MultipartPartStore() {
        this.root = null;
        this.provenanceRoot = null;
        this.provenanceClock = Clock.systemUTC();
        this.processSession = "cluster";
    }

    public S3MultipartPartStore(Path root) {
        this(root,
                Objects.requireNonNull(root, "root must not be null")
                        .resolveSibling("s3-multipart-part-provenance"),
                Clock.systemUTC(),
                UUID.randomUUID().toString().replace("-", ""));
    }

    public S3MultipartPartStore(
            Path root,
            Path provenanceRoot,
            Clock provenanceClock,
            String processSession) {
        this.root = Objects.requireNonNull(root, "root must not be null");
        this.provenanceRoot = Objects.requireNonNull(
                provenanceRoot, "provenanceRoot must not be null");
        this.provenanceClock = Objects.requireNonNull(
                provenanceClock, "provenanceClock must not be null");
        if (!safeProvenanceToken(processSession)) {
            throw new IllegalArgumentException(
                    "multipart part-store process session must be alphanumeric");
        }
        this.processSession = processSession;
        loadProvenance();
    }

    public Mono<StoredPart> savePart(UploadId uploadId, PartNumber partNumber, Flux<DataBuffer> content) {
        return Mono.defer(() -> {
            var digest = md5();
            var sha256 = sha256();
            var size = new AtomicLong();
            Path uploadDir = uploadDirectory(uploadId);
            Path target = partPath(uploadId, partNumber);
            Path tmp = target.resolveSibling(target.getFileName() + "." + UUID.randomUUID() + ".tmp");
            var measuredContent = S3StreamingBody.bounded(content).doOnNext(buffer -> {
                size.addAndGet(buffer.readableByteCount());
                digest.update(buffer.toByteBuffer().asReadOnlyBuffer());
                sha256.update(buffer.toByteBuffer().asReadOnlyBuffer());
            });

            return Mono.fromRunnable(() -> {
                    publishProvenance(uploadId);
                    prepareTarget(uploadDir, tmp);
                })
                .subscribeOn(Schedulers.boundedElastic())
                .then(DataBufferUtils.write(measuredContent, tmp,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
                .then(Mono.fromCallable(() -> {
                    forceFile(tmp);
                    moveAtomically(tmp, target);
                    String shaHex = HexFormat.of().formatHex(sha256.digest());
                    partSha256ByKey.put(partCacheKey(uploadId, partNumber), shaHex);
                    return new StoredPart("\"" + ETagComputer.toHex(digest.digest()) + "\"", size.get());
                }).subscribeOn(Schedulers.boundedElastic()))
                .doOnError(error -> deleteIfExists(tmp))
                .doFinally(signal -> {
                    if (signal == SignalType.CANCEL) {
                        deleteIfExists(tmp);
                    }
                });
        });
    }

    public Mono<StoredPart> savePart(MultipartUpload upload, PartNumber partNumber,
                                     Flux<DataBuffer> content) {
        return savePart(upload.uploadId(), partNumber, content);
    }

    public Flux<DataBuffer> readPart(UploadId uploadId, PartNumber partNumber) {
        return S3StreamingBody.bounded(
            DataBufferUtils.read(partPath(uploadId, partNumber), DATA_BUFFER_FACTORY, READ_BUFFER_SIZE));
    }

    public Flux<DataBuffer> readPart(MultipartUpload upload, PartNumber partNumber) {
        return readPart(upload.uploadId(), partNumber);
    }

    public Mono<Void> deleteUpload(MultipartUpload upload) {
        return deleteUpload(upload.uploadId());
    }

    public Mono<Void> deleteUpload(UploadId uploadId) {
        return Mono.fromRunnable(() -> {
                deleteRecursively(uploadDirectory(uploadId));
                deleteProvenance(uploadId, Optional.empty());
                clearUploadCaches(uploadId);
            })
            .subscribeOn(Schedulers.boundedElastic())
            .then();
    }

    public void recordUploadStorageClass(UploadId uploadId, String storageClass) {
        if (uploadId != null && storageClass != null && !storageClass.isBlank()) {
            uploadStorageClasses.put(uploadId.value(), storageClass.trim());
        }
    }

    public Optional<String> resolveUploadStorageClass(UploadId uploadId) {
        return uploadId == null
            ? Optional.empty()
            : Optional.ofNullable(uploadStorageClasses.get(uploadId.value()));
    }

    public record UploadObjectLockHeaders(String mode, String retainUntilDate, String legalHold) {}

    public void recordUploadObjectLock(UploadId uploadId, UploadObjectLockHeaders headers) {
        if (uploadId != null && headers != null) {
            uploadObjectLockHeaders.put(uploadId.value(), headers);
        }
    }

    public Optional<UploadObjectLockHeaders> resolveUploadObjectLock(UploadId uploadId) {
        return uploadId == null
            ? Optional.empty()
            : Optional.ofNullable(uploadObjectLockHeaders.get(uploadId.value()));
    }

    public void recordUploadMetadata(UploadId uploadId, java.util.Map<String, String> metadata) {
        if (uploadId != null && metadata != null && !metadata.isEmpty()) {
            uploadMetadataById.put(uploadId.value(), java.util.Map.copyOf(metadata));
        }
    }

    public java.util.Map<String, String> resolveUploadMetadata(UploadId uploadId) {
        if (uploadId == null) return java.util.Map.of();
        return uploadMetadataById.getOrDefault(uploadId.value(), java.util.Map.of());
    }

    public void recordUploadTags(UploadId uploadId, java.util.Map<String, String> tags) {
        if (uploadId != null && tags != null && !tags.isEmpty()) {
            uploadTagsById.put(uploadId.value(), new java.util.LinkedHashMap<>(tags));
        }
    }

    public java.util.Map<String, String> resolveUploadTags(UploadId uploadId) {
        if (uploadId == null) return java.util.Map.of();
        return uploadTagsById.getOrDefault(uploadId.value(), java.util.Map.of());
    }

    public void recordUploadChecksumAlgorithm(UploadId uploadId, String algorithm) {
        if (uploadId != null && algorithm != null && !algorithm.isBlank()) {
            uploadChecksumAlgorithmById.put(uploadId.value(), algorithm.trim());
        }
    }

    public Optional<String> resolveUploadChecksumAlgorithm(UploadId uploadId) {
        return uploadId == null
            ? Optional.empty()
            : Optional.ofNullable(uploadChecksumAlgorithmById.get(uploadId.value()));
    }

    public void recordCompletedUpload(UploadId uploadId, CompletedUploadRecord record) {
        if (uploadId != null && record != null) {
            if (completedUploadsById.size() > 4096) {
                completedUploadsById.clear();
            }
            completedUploadsById.put(uploadId.value(), record);
        }
    }

    public Optional<CompletedUploadRecord> resolveCompletedUpload(UploadId uploadId) {
        return uploadId == null
            ? Optional.empty()
            : Optional.ofNullable(completedUploadsById.get(uploadId.value()));
    }

    public void recordUploadOwnershipAcl(UploadId uploadId, UploadOwnershipAcl record) {
        if (uploadId != null && record != null) {
            uploadOwnershipAclById.put(uploadId.value(), record);
        }
    }

    public Optional<UploadOwnershipAcl> resolveUploadOwnershipAcl(UploadId uploadId) {
        return uploadId == null
            ? Optional.empty()
            : Optional.ofNullable(uploadOwnershipAclById.get(uploadId.value()));
    }

    public void recordUploadEncryption(UploadId uploadId, UploadEncryptionSpec spec) {
        if (uploadId != null && spec != null) {
            uploadEncryptionById.put(uploadId.value(), spec);
        }
    }

    public Optional<UploadEncryptionSpec> resolveUploadEncryption(UploadId uploadId) {
        return uploadId == null
            ? Optional.empty()
            : Optional.ofNullable(uploadEncryptionById.get(uploadId.value()));
    }

    public void recordPartChecksums(
            UploadId uploadId,
            PartNumber partNumber,
            java.util.Map<com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm, String> checksums) {
        if (uploadId != null && partNumber != null && checksums != null && !checksums.isEmpty()) {
            partChecksumsByKey.put(partCacheKey(uploadId, partNumber), java.util.Map.copyOf(checksums));
        }
    }

    public java.util.Map<com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm, String> resolvePartChecksums(
            UploadId uploadId, PartNumber partNumber) {
        if (uploadId == null || partNumber == null) {
            return java.util.Map.of();
        }
        return partChecksumsByKey.getOrDefault(partCacheKey(uploadId, partNumber), java.util.Map.of());
    }

    /**
     * Resolves locally persisted part files and their SHA-256 digests for zero-copy manifest
     * stitching. Returns an empty list for non-local/cluster subclasses where {@code root == null}.
     */
    public Mono<List<StitchedMultipartPart>> resolveStitchedParts(
            UploadId uploadId, List<UploadPart> sortedParts) {
        if (root == null || sortedParts == null || sortedParts.isEmpty()) {
            return Mono.just(List.of());
        }
        return Mono.fromCallable(() -> {
            List<StitchedMultipartPart> resolved = new ArrayList<>(sortedParts.size());
            for (UploadPart part : sortedParts) {
                Path file = partPath(uploadId, part.partNumber());
                if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
                    return List.<StitchedMultipartPart>of();
                }
                String shaHex = partSha256ByKey.get(partCacheKey(uploadId, part.partNumber()));
                if (shaHex == null) {
                    shaHex = computeBoundedSha256Hex(file);
                    partSha256ByKey.put(partCacheKey(uploadId, part.partNumber()), shaHex);
                }
                resolved.add(new StitchedMultipartPart(
                    part.partNumber().value(),
                    file,
                    Files.size(file),
                    part.etag(),
                    shaHex));
            }
            return List.copyOf(resolved);
        }).subscribeOn(Schedulers.boundedElastic());
    }

    private static String partCacheKey(UploadId uploadId, PartNumber partNumber) {
        return uploadId.value() + ":" + partNumber.value();
    }

    private void clearUploadCaches(UploadId uploadId) {
        String prefix = uploadId.value() + ":";
        partSha256ByKey.keySet().removeIf(k -> k.startsWith(prefix));
        partChecksumsByKey.keySet().removeIf(k -> k.startsWith(prefix));
        uploadStorageClasses.remove(uploadId.value());
        uploadObjectLockHeaders.remove(uploadId.value());
        uploadMetadataById.remove(uploadId.value());
        uploadTagsById.remove(uploadId.value());
        uploadChecksumAlgorithmById.remove(uploadId.value());
        uploadEncryptionById.remove(uploadId.value());
        uploadOwnershipAclById.remove(uploadId.value());
    }

    private static String computeBoundedSha256Hex(Path file) throws IOException {
        MessageDigest digest = sha256();
        ByteBuffer block = ByteBuffer.allocate(READ_BUFFER_SIZE);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
            while (channel.read(block) > 0) {
                block.flip();
                digest.update(block);
                block.clear();
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Deletes one finite page of regular part or temporary files for terminal multipart authority.
     *
     * <p>This maintenance entry point intentionally has no scheduler. It executes on the subscribing
     * lifecycle-owned worker, checks foreground/deadline admission before every artifact, charges one
     * deletion per successfully removed regular file, and leaves any remaining directory as its own
     * restart-discoverable retry state. Removing an empty directory is not a charged artifact.</p>
     */
    public Mono<CleanupPage> cleanupUploadPage(
            UploadId uploadId,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        Objects.requireNonNull(uploadId, "uploadId must not be null");
        if (maximumDeletions <= 0) {
            throw new IllegalArgumentException(
                    "multipart cleanup maximum deletions must be positive");
        }
        Objects.requireNonNull(cycleDeadline,
                "cycleDeadline must not be null");
        Objects.requireNonNull(foregroundPressure,
                "foregroundPressure must not be null");
        return Mono.fromCallable(() -> cleanupUploadPageNow(
                uploadId, maximumDeletions, cycleDeadline, foregroundPressure));
    }

    private CleanupPage cleanupUploadPageNow(
            UploadId uploadId,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        return cleanupPageNow(uploadId, Optional.empty(), maximumDeletions,
                cycleDeadline, foregroundPressure);
    }

    /**
     * Deletes one finite page only when the exact durable provenance snapshot remains current.
     * The caller must already hold the upload's exclusive cleanup fence and prove state absence.
     */
    public Mono<CleanupPage> cleanupOrphanPage(
            OrphanProvenance expected,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        Objects.requireNonNull(expected, "expected must not be null");
        if (maximumDeletions <= 0) {
            throw new IllegalArgumentException(
                    "multipart orphan cleanup maximum deletions must be positive");
        }
        Objects.requireNonNull(cycleDeadline,
                "cycleDeadline must not be null");
        Objects.requireNonNull(foregroundPressure,
                "foregroundPressure must not be null");
        return Mono.fromCallable(() -> cleanupPageNow(
                expected.uploadId(), Optional.of(expected), maximumDeletions,
                cycleDeadline, foregroundPressure));
    }

    private CleanupPage cleanupPageNow(
            UploadId uploadId,
            Optional<OrphanProvenance> expected,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        if (expected.isPresent()
                && !currentProvenance(uploadId).equals(expected)) {
            return new CleanupPage(0, 0, true, "PROVENANCE_CHANGED");
        }
        Path directory = uploadDirectory(uploadId);
        long deleted = 0;
        long failed = 0;
        String stopReason = "NONE";
        if (Files.exists(directory, LinkOption.NOFOLLOW_LINKS)
                && !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            return new CleanupPage(0, 1, true, "UNSAFE_UPLOAD_PATH");
        }
        if (Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
          try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
            var iterator = entries.iterator();
            while (iterator.hasNext()) {
                if (foregroundPressure.getAsBoolean()) {
                    stopReason = "FOREGROUND_PRESSURE";
                    break;
                }
                if (!Instant.now().isBefore(cycleDeadline)) {
                    stopReason = "CYCLE_DEADLINE";
                    break;
                }
                if (deleted >= maximumDeletions) {
                    stopReason = "DELETION_LIMIT";
                    break;
                }
                Path artifact = iterator.next();
                if (!Files.isRegularFile(artifact, LinkOption.NOFOLLOW_LINKS)) {
                    failed++;
                    stopReason = "UNSAFE_PART_ARTIFACT";
                    break;
                }
                if (deleteAndForceParent(artifact)) {
                    deleted++;
                }
            }
          } catch (IOException failure) {
              throw new UncheckedIOException(
                      "Failed to page multipart part cleanup " + directory, failure);
          }
        }

        if ("NONE".equals(stopReason)
                && Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            try {
                if (Files.deleteIfExists(directory)) {
                    forceDirectory(root);
                }
            } catch (IOException failure) {
                throw new UncheckedIOException(
                        "Failed to remove empty multipart upload directory " + directory,
                        failure);
            }
        }

        if ("NONE".equals(stopReason)) {
            Optional<OrphanProvenance> marker = currentProvenance(uploadId);
            if (marker.isPresent()) {
                if (foregroundPressure.getAsBoolean()) {
                    stopReason = "FOREGROUND_PRESSURE";
                } else if (!Instant.now().isBefore(cycleDeadline)) {
                    stopReason = "CYCLE_DEADLINE";
                } else if (deleted >= maximumDeletions) {
                    stopReason = "DELETION_LIMIT";
                } else if (expected.isPresent() && !marker.equals(expected)) {
                    stopReason = "PROVENANCE_CHANGED";
                } else if (deleteProvenance(uploadId, expected)) {
                    deleted++;
                }
            }
        }
        return new CleanupPage(
                deleted, failed, !"NONE".equals(stopReason), stopReason);
    }

    /** Returns this process-local part-store session for internal fencing only. */
    public String processSession() {
        return processSession;
    }

    /** Reads and verifies the current durable provenance record for one upload. */
    public Optional<OrphanProvenance> currentProvenance(UploadId uploadId) {
        Objects.requireNonNull(uploadId, "uploadId must not be null");
        Path path = provenancePath(uploadId);
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            provenances.remove(uploadId.value());
            return Optional.empty();
        }
        OrphanProvenance parsed = readProvenance(path, uploadId);
        provenances.put(uploadId.value(), parsed);
        return Optional.of(parsed);
    }

    /** Returns at most {@code limit} immutable provenance records in upload-ID order. */
    public List<OrphanProvenance> findProvenancePageAfter(
            Optional<UploadId> afterExclusive, long limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException(
                    "multipart provenance page limit must be positive");
        }
        var source = afterExclusive
                .map(after -> provenances.tailMap(after.value(), false))
                .orElse(provenances);
        var page = new ArrayList<OrphanProvenance>(
                (int) Math.min(limit, 256L));
        var iterator = source.values().iterator();
        while (iterator.hasNext() && page.size() < limit) {
            OrphanProvenance indexed = iterator.next();
            currentProvenance(indexed.uploadId()).ifPresent(page::add);
        }
        return List.copyOf(page);
    }

    public void reset() {
        deleteRecursively(root);
        deleteRecursively(provenanceRoot);
        provenances.clear();
        partSha256ByKey.clear();
        uploadStorageClasses.clear();
        uploadObjectLockHeaders.clear();
    }

    private Path uploadDirectory(UploadId uploadId) {
        return root.resolve(safe(uploadId.value()));
    }

    private Path partPath(UploadId uploadId, PartNumber partNumber) {
        return uploadDirectory(uploadId).resolve("part-" + partNumber.value() + ".bin");
    }

    private Path provenancePath(UploadId uploadId) {
        return provenanceRoot.resolve(uploadId.value() + PROVENANCE_SUFFIX);
    }

    private void loadProvenance() {
        if (!Files.isDirectory(provenanceRoot, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (var paths = Files.list(provenanceRoot)) {
            paths.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                    .filter(path -> path.getFileName().toString()
                            .endsWith(PROVENANCE_SUFFIX))
                    .forEach(path -> {
                        String fileName = path.getFileName().toString();
                        String id = fileName.substring(
                                0, fileName.length() - PROVENANCE_SUFFIX.length());
                        UploadId uploadId = UploadId.of(id);
                        OrphanProvenance provenance = readProvenance(path, uploadId);
                        provenances.put(uploadId.value(), provenance);
                    });
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to load multipart-part-provenance catalog "
                            + provenanceRoot,
                    failure);
        }
    }

    private void publishProvenance(UploadId uploadId) {
        OrphanProvenance provenance = new OrphanProvenance(
                uploadId,
                processSession,
                provenanceClock.instant(),
                UUID.randomUUID().toString().replace("-", ""));
        Path target = provenancePath(uploadId);
        Path temporary = provenanceRoot.resolve(
                target.getFileName() + ".tmp." + UUID.randomUUID());
        byte[] body = ("version=" + PROVENANCE_VERSION + "\n"
                + "uploadId=" + uploadId.value() + "\n"
                + "processSession=" + processSession + "\n"
                + "activity=" + provenance.activity() + "\n"
                + "mutationToken=" + provenance.mutationToken() + "\n")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        try {
            createDirectoriesDurably(provenanceRoot);
            writeAndForceNew(temporary, body);
            Files.move(temporary, target,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            forceDirectory(provenanceRoot);
            provenances.put(uploadId.value(), provenance);
        } catch (IOException failure) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // A later bounded storage-root task may report the unpublished temporary.
            }
            throw new UncheckedIOException(
                    "Failed to publish multipart part provenance", failure);
        }
    }

    private OrphanProvenance readProvenance(Path path, UploadId expectedUploadId) {
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(path)));
            if (!PROVENANCE_VERSION.equals(required(properties, "version"))) {
                throw new IllegalStateException(
                        "Unsupported multipart part provenance version");
            }
            UploadId recordedUploadId = UploadId.of(
                    required(properties, "uploadId"));
            if (!recordedUploadId.equals(expectedUploadId)) {
                throw new IllegalStateException(
                        "Multipart part provenance identity does not match its path");
            }
            return new OrphanProvenance(
                    recordedUploadId,
                    required(properties, "processSession"),
                    Instant.parse(required(properties, "activity")),
                    required(properties, "mutationToken"));
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to read multipart part provenance", failure);
        } catch (RuntimeException malformed) {
            throw new IllegalStateException(
                    "Malformed multipart part provenance", malformed);
        }
    }

    private boolean deleteProvenance(
            UploadId uploadId,
            Optional<OrphanProvenance> expected) {
        Optional<OrphanProvenance> current = currentProvenance(uploadId);
        if (current.isEmpty()) {
            return false;
        }
        if (expected.isPresent() && !current.equals(expected)) {
            return false;
        }
        Path path = provenancePath(uploadId);
        try {
            if (!Files.deleteIfExists(path)) {
                provenances.remove(uploadId.value());
                return false;
            }
            forceDirectory(provenanceRoot);
            provenances.remove(uploadId.value());
            return true;
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to delete multipart part provenance", failure);
        }
    }

    private static void writeAndForceNew(Path path, byte[] content)
            throws IOException {
        try (FileChannel channel = FileChannel.open(
                path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer remaining = ByteBuffer.wrap(content);
            while (remaining.hasRemaining()) {
                channel.write(remaining);
            }
            channel.force(true);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Multipart part provenance field is missing: " + name);
        }
        return value;
    }

    private static MessageDigest md5() {
        try {
            return MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 algorithm unavailable", e);
        }
    }

    private static void prepareTarget(Path uploadDir, Path tmp) {
        try {
            createDirectoriesDurably(uploadDir);
            forceDirectory(uploadDir);
            Files.deleteIfExists(tmp);
            Files.createFile(tmp);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to prepare multipart part body target", e);
        }
    }

    private static void moveAtomically(Path tmp, Path target) {
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            forceDirectory(target.toAbsolutePath().normalize().getParent());
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to commit multipart part body", e);
        }
    }

    private static void forceFile(Path file) throws IOException {
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (UnsupportedOperationException unsupported) {
            throw new IOException("Filesystem provider cannot force multipart directory " + directory,
                unsupported);
        }
    }

    private static void createDirectoriesDurably(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (Files.isDirectory(absolute)) {
            return;
        }
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("Multipart directory has no parent: " + directory);
        }
        createDirectoriesDurably(parent);
        try {
            Files.createDirectory(absolute);
        } catch (FileAlreadyExistsException concurrentCreation) {
            if (!Files.isDirectory(absolute)) {
                throw concurrentCreation;
            }
            return;
        }
        forceDirectory(absolute);
        forceDirectory(parent);
    }

    private static void deleteIfExists(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
            // Best-effort cleanup for a failed write.
        }
    }

    private static boolean deleteAndForceParent(Path path) throws IOException {
        Path parent = path.toAbsolutePath().normalize().getParent();
        if (!Files.deleteIfExists(path)) {
            return false;
        }
        forceDirectory(parent);
        return true;
    }

    private static String safe(String value) {
        return value.replaceAll("[^A-Za-z0-9._-]", "_");
    }

    private static boolean safeProvenanceToken(String value) {
        return value != null && value.matches("^[A-Za-z0-9]+$");
    }

    private static void deleteRecursively(Path path) {
        try {
            if (!Files.exists(path)) {
                return;
            }
            try (var walk = Files.walk(path)) {
                for (Path current : walk.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(current);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to delete multipart part store " + path, e);
        }
    }

    public record StoredPart(String etag, long size) {
    }

    public record OrphanProvenance(
            UploadId uploadId,
            String processSession,
            Instant activity,
            String mutationToken) {
        public OrphanProvenance {
            Objects.requireNonNull(uploadId, "uploadId must not be null");
            if (!safeProvenanceToken(processSession)) {
                throw new IllegalArgumentException(
                        "multipart provenance process session must be alphanumeric");
            }
            Objects.requireNonNull(activity, "activity must not be null");
            if (!safeProvenanceToken(mutationToken)) {
                throw new IllegalArgumentException(
                        "multipart provenance mutation token must be alphanumeric");
            }
        }
    }

    public record CleanupPage(
            long examined,
            long deleted,
            long failed,
            boolean incomplete,
            String stopReason) {
        public CleanupPage(
                long deleted, long failed, boolean incomplete, String stopReason) {
            this(deleted + failed, deleted, failed, incomplete, stopReason);
        }

        public CleanupPage {
            stopReason = Objects.requireNonNull(
                    stopReason, "stopReason must not be null");
            if (examined < 0 || deleted < 0 || failed < 0) {
                throw new IllegalArgumentException(
                        "multipart cleanup counters must be non-negative");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "multipart cleanup state and stop reason must agree");
            }
        }
    }
}
