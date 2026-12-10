package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadSummary;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MultipartUploadPage;
import com.example.magrathea.storageengine.cluster.application.MultipartPartPage;
import com.example.magrathea.storageengine.cluster.application.MultipartPartPageQuery;
import com.example.magrathea.storageengine.cluster.application.MultipartUploadPageQuery;
import com.example.magrathea.storageengine.cluster.application.ObjectDeletionTombstone;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Node-local physical retirement of multipart part artifacts after consensus has committed
 * their object tombstones. Logical retirement and per-node unlink accounting are deliberately
 * separate: every node observes the same tombstone but charges only files it actually removes
 * from its own immutable-artifact root.
 */
public final class ClusterMultipartArtifactCleanupTask {
    private final ClusterControlPlanePort controlPlane;
    private final LocalArtifactPort localArtifacts;
    private final FileMultipartArtifactCleanupCheckpointStore checkpointStore;
    private final Object localIoLock;
    private final AtomicBoolean pageActive = new AtomicBoolean();
    private final AtomicBoolean continuationRestored = new AtomicBoolean();
    private final AtomicReference<String> uploadCursor = new AtomicReference<>();
    private final AtomicReference<PartCursor> partCursor = new AtomicReference<>();
    private final AtomicLong pages = new AtomicLong();
    private final AtomicLong totalTombstones = new AtomicLong();
    private final AtomicLong totalDeletedArtifacts = new AtomicLong();
    private final AtomicLong totalAlreadyMissing = new AtomicLong();
    private final AtomicLong totalSkipped = new AtomicLong();
    private final AtomicLong totalFailed = new AtomicLong();
    private final AtomicLong maximumPageDeletedArtifacts = new AtomicLong();
    private final AtomicReference<Page> lastPage = new AtomicReference<>(Page.pending());

    public ClusterMultipartArtifactCleanupTask(
            ClusterControlPlanePort controlPlane,
            LocalArtifactPort localArtifacts,
            FileMultipartArtifactCleanupCheckpointStore checkpointStore) {
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.localArtifacts = Objects.requireNonNull(localArtifacts, "localArtifacts");
        this.checkpointStore = Objects.requireNonNull(checkpointStore, "checkpointStore");
        this.localIoLock = checkpointStore.taskLocalIoLock();
        try {
            synchronized (localIoLock) {
                var restored = checkpointStore.load();
                applyCheckpoint(restored.orElse(null));
                continuationRestored.set(restored.isPresent());
            }
        } catch (IOException failure) {
            throw new IllegalStateException(
                    "could not restore multipart artifact cleanup continuation", failure);
        }
    }

    public Mono<Page> runPage(
            int maximumRecords,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        if (maximumRecords < 2 || maximumDeletions <= 0) {
            throw new IllegalArgumentException(
                    "multipart artifact page needs at least two records and one deletion unit");
        }
        Objects.requireNonNull(cycleDeadline, "cycleDeadline");
        Objects.requireNonNull(foregroundPressure, "foregroundPressure");
        return Mono.defer(() -> {
            if (!pageActive.compareAndSet(false, true)) {
                Page overlap = new Page(0, 0, 0, 0, 1, 0,
                        true, false, "OVERLAP", "NONE");
                lastPage.set(overlap);
                return Mono.just(overlap);
            }
            pages.incrementAndGet();
            PageAccumulator result = new PageAccumulator(
                    maximumRecords, maximumDeletions, cycleDeadline, foregroundPressure);
            AtomicBoolean recorded = new AtomicBoolean();
            return refreshCheckpoint()
                    .then(scanNextUpload(result))
                    .then(Mono.fromSupplier(result::snapshot))
                    .onErrorResume(failure -> {
                        result.fail(failure instanceof CheckpointPersistenceException
                                ? "CHECKPOINT_IO_FAILURE" : "CONTROL_PLANE_FAILURE");
                        return Mono.just(result.snapshot());
                    })
                    .doOnNext(page -> recordPage(page, recorded))
                    .doFinally(signal -> {
                        if (signal == SignalType.CANCEL) {
                            result.cancel();
                            recordPage(result.snapshot(), recorded);
                        }
                        pageActive.set(false);
                    });
        });
    }

    private Mono<Void> scanNextUpload(PageAccumulator result) {
        if (!result.admitPageRead()) return Mono.empty();
        PartCursor resume = partCursor.get();
        if (resume != null) {
            return controlPlane.multipartSummary(resume.uploadId())
                    .flatMap(upload -> processUpload(upload, result)
                            .then(Mono.defer(() -> result.stopped()
                                    ? Mono.empty()
                                    : continueAfterCompletedUpload(upload.uploadId(), result))));
        }
        String cursor = uploadCursor.get();
        return controlPlane.multipartUploadPage(
                        new MultipartUploadPageQuery(cursor, 1))
                .flatMap(page -> processPage(page, result));
    }

    private Mono<Void> processPage(MultipartUploadPage page, PageAccumulator result) {
        if (page.uploads().isEmpty()) {
            return page.terminal() ? clearCheckpoint() : Mono.empty();
        }
        ClusterMultipartUploadSummary upload = page.uploads().get(0);
        return processUpload(upload, result).then(Mono.defer(() -> {
            if (result.stopped()) return Mono.empty();
            if (page.terminal()) return clearCheckpoint();
            return persistCompletedUpload(upload.uploadId()).then(Mono.defer(() -> {
                if (result.recordsExhausted()) {
                    result.stop("RECORD_LIMIT");
                    return Mono.empty();
                }
                if (result.deletionsExhausted()) {
                    result.stop("DELETION_LIMIT");
                    return Mono.empty();
                }
                return scanNextUpload(result);
            }));
        }));
    }

    private Mono<Void> processUpload(
            ClusterMultipartUploadSummary upload,
            PageAccumulator result) {
        if (result.stopped()) return Mono.empty();
        if (!result.admitRecord()) return Mono.empty();
        if (upload.active()) {
            result.skip();
            PartCursor currentPartCursor = partCursor.get();
            if (currentPartCursor != null
                    && currentPartCursor.uploadId().equals(upload.uploadId())) {
                partCursor.set(null);
            }
            return Mono.empty();
        }
        PartCursor resume = partCursor.get();
        if (resume == null || !resume.uploadId().equals(upload.uploadId())) {
            partCursor.set(new PartCursor(upload.uploadId(), 0));
        }
        return scanNextPartPage(upload, result);
    }

    private Mono<Void> scanNextPartPage(
            ClusterMultipartUploadSummary upload,
            PageAccumulator result) {
        if (result.stopped()) return Mono.empty();
        int remainingRecords = result.remainingRecords();
        if (remainingRecords <= 0) {
            result.stop("RECORD_LIMIT");
            return Mono.empty();
        }
        PartCursor cursor = partCursor.get();
        Integer afterPart = cursor != null
                        && cursor.uploadId().equals(upload.uploadId())
                && cursor.lastPartNumber() > 0 ? cursor.lastPartNumber() : null;
        int limit = Math.min(MultipartPartPageQuery.MAXIMUM_LIMIT, remainingRecords);
        return controlPlane.multipartPartPage(new MultipartPartPageQuery(
                        upload.uploadId(), afterPart, limit))
                .flatMap(page -> processPartPage(upload, page, result));
    }

    private Mono<Void> processPartPage(
            ClusterMultipartUploadSummary upload,
            MultipartPartPage page,
            PageAccumulator result) {
        return Flux.fromIterable(page.parts())
                .concatMap(part -> Mono.defer(() -> result.stopped()
                                ? Mono.empty()
                                : persistPartRetryPoint(
                                        upload.uploadId(), part.partNumber()))
                        .then(Mono.defer(() -> processPart(upload, part, result)))
                        .then(Mono.defer(() -> result.stopped()
                                ? Mono.empty()
                                : persistPartProgress(upload.uploadId(), part.partNumber()))), 1)
                .then(Mono.defer(() -> {
                    if (result.stopped()) return Mono.empty();
                    if (page.terminal()) return Mono.empty();
                    if (result.recordsExhausted()) {
                        result.stop("RECORD_LIMIT");
                        return Mono.empty();
                    }
                    if (result.deletionsExhausted()) {
                        result.stop("DELETION_LIMIT");
                        return Mono.empty();
                    }
                    return scanNextPartPage(upload, result);
                }));
    }

    private Mono<Void> processPart(
            ClusterMultipartUploadSummary upload,
            ClusterMultipartPart part,
            PageAccumulator result) {
        if (result.stopped()) return Mono.empty();
        if (!result.admitRecord()) return Mono.empty();
        if (!result.admitEffect()) return Mono.empty();
        String objectKey = ".magrathea-internal/multipart/"
                + upload.uploadId() + "/part-" + part.partNumber();
        return controlPlane.objectReference(upload.bucket(), objectKey)
                .map(reference -> false)
                .onErrorResume(ClusterMultipartArtifactCleanupTask::notFound,
                        ignored -> Mono.just(true))
                .flatMap(referenceAbsent -> referenceAbsent
                        ? committedTombstone(upload, objectKey)
                                .doOnNext(ignored -> result.tombstone())
                        : Mono.fromRunnable(result::skip).then(Mono.empty()))
                .flatMap(tombstone -> Mono.fromCallable(() -> {
                            synchronized (localIoLock) {
                                return localArtifacts.deleteRetiredObject(tombstone);
                            }
                        })
                        .subscribeOn(Schedulers.boundedElastic()))
                .doOnNext(deletion -> {
                    if (deletion.alreadyMissing()) result.alreadyMissing();
                    else result.deleted();
                    if (!deletion.parentDirectorySyncConfirmed()) {
                        result.fail("DIRECTORY_SYNC_FAILURE");
                    }
                })
                .onErrorResume(failure -> {
                    result.fail("ARTIFACT_RETIREMENT_FAILURE");
                    return Mono.empty();
                })
                .then();
    }

    private Mono<ObjectDeletionTombstone> committedTombstone(
            ClusterMultipartUploadSummary upload,
            String objectKey) {
        return controlPlane.objectTombstone(upload.bucket(), objectKey)
                .switchIfEmpty(Mono.error(new IllegalStateException(
                        "committed part has neither a live reference nor a retirement tombstone")))
                .flatMap(observed -> controlPlane.objectTombstone(upload.bucket(), objectKey)
                        .switchIfEmpty(Mono.error(new IllegalStateException(
                                "part retirement tombstone disappeared during revalidation")))
                        .flatMap(revalidated -> {
                            if (!observed.equals(revalidated)
                                    || !upload.bucket().equals(revalidated.bucket())
                                    || !objectKey.equals(revalidated.objectKey())) {
                                return Mono.error(new IllegalStateException(
                                        "part retirement tombstone changed during revalidation"));
                            }
                            return controlPlane.objectReference(upload.bucket(), objectKey)
                                    .map(reference -> {
                                        if (reference.artifactId().equals(
                                                revalidated.deletedArtifactId())) {
                                            throw new IllegalStateException(
                                                    "retired artifact is still current");
                                        }
                                        return revalidated;
                                    })
                                    .onErrorResume(ClusterMultipartArtifactCleanupTask::notFound,
                                            ignored -> Mono.just(revalidated));
                        }));
    }

    private Mono<Void> refreshCheckpoint() {
        return Mono.fromCallable(() -> {
                    synchronized (localIoLock) {
                        return checkpointStore.load();
                    }
                })
                .subscribeOn(Schedulers.boundedElastic())
                .onErrorMap(IOException.class, CheckpointPersistenceException::new)
                .doOnNext(restored -> applyCheckpoint(restored.orElse(null)))
                .then();
    }

    private void applyCheckpoint(
            FileMultipartArtifactCleanupCheckpointStore.Checkpoint checkpoint) {
        if (checkpoint == null) {
            uploadCursor.set(null);
            partCursor.set(null);
            return;
        }
        uploadCursor.set(checkpoint.uploadCursor());
        partCursor.set(checkpoint.partUploadId() == null ? null
                : new PartCursor(checkpoint.partUploadId(), checkpoint.afterPartNumber()));
    }

    private Mono<Void> continueAfterCompletedUpload(
            String uploadId, PageAccumulator result) {
        return persistCompletedUpload(uploadId).then(Mono.defer(() -> {
            if (result.stopped()) return Mono.empty();
            if (result.recordsExhausted() || result.deletionsExhausted()) {
                return controlPlane.multipartUploadPage(
                                new MultipartUploadPageQuery(uploadId, 1))
                        .flatMap(page -> {
                            if (page.uploads().isEmpty() && page.terminal()) {
                                return clearCheckpoint();
                            }
                            result.stop(result.recordsExhausted()
                                    ? "RECORD_LIMIT" : "DELETION_LIMIT");
                            return Mono.empty();
                        });
            }
            return scanNextUpload(result);
        }));
    }

    private Mono<Void> persistPartRetryPoint(String uploadId, int partNumber) {
        String completedUploadCursor = uploadCursor.get();
        int previousPart = partNumber - 1;
        var checkpoint = new FileMultipartArtifactCleanupCheckpointStore.Checkpoint(
                completedUploadCursor, uploadId, previousPart);
        return writeCheckpoint(() -> {
            checkpointStore.save(checkpoint);
            partCursor.set(new PartCursor(uploadId, previousPart));
        });
    }

    private Mono<Void> persistPartProgress(String uploadId, int partNumber) {
        String completedUploadCursor = uploadCursor.get();
        var checkpoint = new FileMultipartArtifactCleanupCheckpointStore.Checkpoint(
                completedUploadCursor, uploadId, partNumber);
        return writeCheckpoint(() -> {
            checkpointStore.save(checkpoint);
            partCursor.set(new PartCursor(uploadId, partNumber));
        });
    }

    private Mono<Void> persistCompletedUpload(String uploadId) {
        var checkpoint = new FileMultipartArtifactCleanupCheckpointStore.Checkpoint(
                uploadId, null, null);
        return writeCheckpoint(() -> {
            checkpointStore.save(checkpoint);
            uploadCursor.set(uploadId);
            partCursor.set(null);
        });
    }

    private Mono<Void> clearCheckpoint() {
        return writeCheckpoint(() -> {
            checkpointStore.clear();
            applyCheckpoint(null);
        });
    }

    private Mono<Void> writeCheckpoint(CheckpointIo operation) {
        return Mono.<Void>fromRunnable(() -> {
                    synchronized (localIoLock) {
                        try {
                            operation.run();
                        } catch (IOException failure) {
                            throw new CheckpointPersistenceException(failure);
                        }
                    }
                })
                .subscribeOn(Schedulers.boundedElastic());
    }

    private void recordPage(Page page, AtomicBoolean recorded) {
        if (!recorded.compareAndSet(false, true)) return;
        totalTombstones.addAndGet(page.tombstones());
        totalDeletedArtifacts.addAndGet(page.deletedArtifacts());
        totalAlreadyMissing.addAndGet(page.alreadyMissing());
        totalSkipped.addAndGet(page.skipped());
        totalFailed.addAndGet(page.failed());
        maximumPageDeletedArtifacts.accumulateAndGet(
                page.deletedArtifacts(), Math::max);
        lastPage.set(page);
    }

    private static boolean notFound(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.NOT_FOUND;
    }

    public Status status() {
        return new Status(pages.get(), pageActive.get(),
                uploadCursor.get() != null || partCursor.get() != null,
                continuationRestored.get(), totalTombstones.get(),
                totalDeletedArtifacts.get(), totalAlreadyMissing.get(),
                totalSkipped.get(), totalFailed.get(),
                maximumPageDeletedArtifacts.get(), lastPage.get());
    }

    @FunctionalInterface
    private interface CheckpointIo {
        void run() throws IOException;
    }

    private static final class CheckpointPersistenceException extends RuntimeException {
        private CheckpointPersistenceException(IOException cause) {
            super("multipart artifact cleanup checkpoint I/O failed", cause);
        }
    }

    public record Status(
            long pages,
            boolean pageActive,
            boolean continuationPresent,
            boolean continuationRestored,
            long totalTombstones,
            long totalDeletedArtifacts,
            long totalAlreadyMissing,
            long totalSkipped,
            long totalFailed,
            long maximumPageDeletedArtifacts,
            Page lastPage) {
        public Status {
            if (pages < 0 || totalTombstones < 0 || totalDeletedArtifacts < 0
                    || totalAlreadyMissing < 0 || totalSkipped < 0 || totalFailed < 0
                    || maximumPageDeletedArtifacts < 0 || lastPage == null) {
                throw new IllegalArgumentException("multipart artifact cleanup status is invalid");
            }
        }
    }

    private record PartCursor(String uploadId, int lastPartNumber) {
        private PartCursor {
            Objects.requireNonNull(uploadId, "uploadId");
            if (uploadId.isBlank() || lastPartNumber < 0 || lastPartNumber > 10_000) {
                throw new IllegalArgumentException("multipart artifact part cursor is invalid");
            }
        }
    }

    public record Page(
            long examinedRecords,
            long tombstones,
            long deletedArtifacts,
            long alreadyMissing,
            long skipped,
            long failed,
            boolean incomplete,
            boolean cancelled,
            String stopReason,
            String failureCategory) {
        public Page {
            if (examinedRecords < 0 || tombstones < 0 || deletedArtifacts < 0
                    || alreadyMissing < 0 || skipped < 0 || failed < 0) {
                throw new IllegalArgumentException("multipart artifact page counters are invalid");
            }
            Objects.requireNonNull(stopReason, "stopReason");
            Objects.requireNonNull(failureCategory, "failureCategory");
            if (incomplete == "NONE".equals(stopReason) || cancelled && !incomplete) {
                throw new IllegalArgumentException("page completion and stop reason disagree");
            }
        }

        static Page pending() {
            return new Page(0, 0, 0, 0, 0, 0, false, false, "NONE", "NONE");
        }
    }

    private static final class PageAccumulator {
        private final int maximumRecords;
        private final int maximumDeletions;
        private final Instant deadline;
        private final BooleanSupplier foregroundPressure;
        private final AtomicLong examined = new AtomicLong();
        private final AtomicLong tombstones = new AtomicLong();
        private final AtomicLong deleted = new AtomicLong();
        private final AtomicLong absent = new AtomicLong();
        private final AtomicLong skipped = new AtomicLong();
        private final AtomicLong failed = new AtomicLong();
        private final AtomicReference<String> stopReason = new AtomicReference<>("NONE");
        private final AtomicReference<String> failureCategory = new AtomicReference<>("NONE");
        private final AtomicBoolean cancelled = new AtomicBoolean();

        private PageAccumulator(
                int maximumRecords,
                int maximumDeletions,
                Instant deadline,
                BooleanSupplier foregroundPressure) {
            this.maximumRecords = maximumRecords;
            this.maximumDeletions = maximumDeletions;
            this.deadline = deadline;
            this.foregroundPressure = foregroundPressure;
        }

        boolean stopped() {
            return !"NONE".equals(stopReason.get());
        }

        boolean admitPageRead() {
            if (stopped()) return false;
            if (foregroundPressure.getAsBoolean()) {
                stop("FOREGROUND_PRESSURE");
                return false;
            }
            if (!Instant.now().isBefore(deadline)) {
                stop("CYCLE_DEADLINE");
                return false;
            }
            return true;
        }

        boolean recordsExhausted() {
            return examined.get() >= maximumRecords;
        }

        boolean deletionsExhausted() {
            return deleted.get() >= maximumDeletions;
        }

        int remainingRecords() {
            return maximumRecords - Math.toIntExact(examined.get());
        }

        boolean admitRecord() {
            if (stopped()) return false;
            if (foregroundPressure.getAsBoolean()) {
                stop("FOREGROUND_PRESSURE");
                return false;
            }
            if (!Instant.now().isBefore(deadline)) {
                stop("CYCLE_DEADLINE");
                return false;
            }
            if (examined.get() >= maximumRecords) {
                stop("RECORD_LIMIT");
                return false;
            }
            examined.incrementAndGet();
            return true;
        }

        boolean admitEffect() {
            if (stopped()) return false;
            if (deleted.get() >= maximumDeletions) {
                stop("DELETION_LIMIT");
                return false;
            }
            return true;
        }

        void tombstone() { tombstones.incrementAndGet(); }
        void deleted() { deleted.incrementAndGet(); }
        void alreadyMissing() { absent.incrementAndGet(); }
        void skip() { skipped.incrementAndGet(); }

        void fail(String category) {
            failed.incrementAndGet();
            failureCategory.compareAndSet("NONE", category);
            stop("RECLAIM_FAILURE");
        }

        private void stop(String reason) {
            stopReason.compareAndSet("NONE", reason);
        }

        void cancel() {
            cancelled.set(true);
            stop("CANCELLED");
        }

        Page snapshot() {
            String reason = stopReason.get();
            return new Page(examined.get(), tombstones.get(), deleted.get(),
                    absent.get(), skipped.get(), failed.get(),
                    !"NONE".equals(reason), cancelled.get(), reason, failureCategory.get());
        }
    }
}
