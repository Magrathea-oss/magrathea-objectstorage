package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.UncheckedIOException;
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
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;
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

    private final Path root;

    protected S3MultipartPartStore() {
        this.root = null;
    }

    public S3MultipartPartStore(Path root) {
        this.root = root;
    }

    public Mono<StoredPart> savePart(UploadId uploadId, PartNumber partNumber, Flux<DataBuffer> content) {
        return Mono.defer(() -> {
            var digest = md5();
            var size = new AtomicLong();
            Path uploadDir = uploadDirectory(uploadId);
            Path target = partPath(uploadId, partNumber);
            Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
            var measuredContent = S3StreamingBody.bounded(content).doOnNext(buffer -> {
                size.addAndGet(buffer.readableByteCount());
                digest.update(buffer.toByteBuffer().asReadOnlyBuffer());
            });

            return Mono.fromRunnable(() -> prepareTarget(uploadDir, tmp))
                .subscribeOn(Schedulers.boundedElastic())
                .then(DataBufferUtils.write(measuredContent, tmp,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE))
                .then(Mono.fromCallable(() -> {
                    forceFile(tmp);
                    moveAtomically(tmp, target);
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
        return Mono.fromRunnable(() -> deleteRecursively(uploadDirectory(uploadId)))
            .subscribeOn(Schedulers.boundedElastic())
            .then();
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
        Path directory = uploadDirectory(uploadId);
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            return new CleanupPage(0, 0, false, "NONE");
        }
        long deleted = 0;
        long failed = 0;
        String stopReason = "NONE";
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

        if ("NONE".equals(stopReason)) {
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
        return new CleanupPage(
                deleted, failed, !"NONE".equals(stopReason), stopReason);
    }

    /**
     * Idempotently reclaims upload directories whose latest filesystem activity is older
     * than the supplied cutoff. Active uploads newer than the cutoff are left untouched.
     */
    public Mono<Integer> reclaimExpired(Instant cutoff) {
        return Mono.fromCallable(() -> {
                if (!Files.isDirectory(root)) {
                    return 0;
                }
                int reclaimed = 0;
                try (var uploads = Files.list(root)) {
                    for (Path upload : uploads.filter(Files::isDirectory).toList()) {
                        if (Files.getLastModifiedTime(upload).toInstant().isBefore(cutoff)) {
                            deleteRecursively(upload);
                            reclaimed++;
                        }
                    }
                }
                return reclaimed;
            })
            .subscribeOn(Schedulers.boundedElastic());
    }

    public void reset() {
        deleteRecursively(root);
    }

    private Path uploadDirectory(UploadId uploadId) {
        return root.resolve(safe(uploadId.value()));
    }

    private Path partPath(UploadId uploadId, PartNumber partNumber) {
        return uploadDirectory(uploadId).resolve("part-" + partNumber.value() + ".bin");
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

    public record CleanupPage(
            long deleted,
            long failed,
            boolean incomplete,
            String stopReason) {
        public CleanupPage {
            stopReason = Objects.requireNonNull(
                    stopReason, "stopReason must not be null");
            if (deleted < 0 || failed < 0) {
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
