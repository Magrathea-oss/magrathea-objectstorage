package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.ClusterS3MultipartPartStore;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadSummary;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.MultipartPartPage;
import com.example.magrathea.storageengine.cluster.application.MultipartPartPageQuery;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Reclaims one finite page of part objects for an already consensus-aborted cluster multipart
 * upload. The control-plane read contains only a bounded page of part metadata; an in-memory
 * per-upload cursor lets later calendar cycles continue after the last confirmed logical
 * retirement without advancing past a failed part.
 *
 * <p>Cluster composition wires this adapter-side subclass so the S3 adapter never depends on the
 * cluster application module. The caller must already hold the upload's cleanup fence and must
 * have durably aborted the upload in consensus before reclaim. Logical reference retirement is
 * not a physical deletion-budget charge. A live upload that is not yet aborted fails closed with
 * {@code NOT_ABORTED} so no part payload is reclaimed without durable consensus authority.</p>
 */
public final class ClusterMultipartPartReclaimStore extends ClusterS3MultipartPartStore {

    private static final String MULTIPART_KEY_PREFIX = ".magrathea-internal/multipart/";

    private final ReactiveObjectService objectService;
    private final ClusterControlPlanePort controlPlane;
    private final ConcurrentHashMap<String, Integer> partCursors = new ConcurrentHashMap<>();

    public ClusterMultipartPartReclaimStore(
            ReactiveObjectService objectService,
            ClusterControlPlanePort controlPlane) {
        super(objectService);
        this.objectService = objectService;
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
    }

    @Override
    public Mono<CleanupPage> cleanupUploadPage(
            UploadId uploadId,
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        Objects.requireNonNull(uploadId, "uploadId must not be null");
        if (maximumRecords <= 0) {
            throw new IllegalArgumentException(
                    "multipart cleanup maximum records must be positive");
        }
        Objects.requireNonNull(cycleDeadline,
                "cycleDeadline must not be null");
        Objects.requireNonNull(foregroundPressure,
                "foregroundPressure must not be null");
        return Mono.defer(() -> {
            if (foregroundPressure.getAsBoolean()) {
                return Mono.just(new CleanupPage(0, 0, true, "FOREGROUND_PRESSURE"));
            }
            if (!Instant.now().isBefore(cycleDeadline)) {
                return Mono.just(new CleanupPage(0, 0, true, "CYCLE_DEADLINE"));
            }
            return controlPlane.multipartSummary(uploadId.value())
                    .flatMap(summary -> reclaimPage(
                            uploadId, summary, maximumRecords, cycleDeadline,
                            foregroundPressure))
                    .onErrorResume(ClusterMultipartPartReclaimStore::notFound,
                            ignored -> Mono.just(new CleanupPage(0, 0, false, "NONE")));
        });
    }

    private Mono<CleanupPage> reclaimPage(
            UploadId uploadId,
            ClusterMultipartUploadSummary summary,
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        if (!summary.aborted()) {
            return Mono.just(new CleanupPage(0, 0, true, "NOT_ABORTED"));
        }
        AtomicLong examined = new AtomicLong();
        AtomicLong deleted = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        AtomicReference<String> stopReason = new AtomicReference<>("NONE");
        return reclaimPartPage(uploadId, summary, maximumRecords, cycleDeadline,
                        foregroundPressure, examined, deleted, failed, stopReason)
                .then(Mono.fromSupplier(() -> new CleanupPage(
                        examined.get(), deleted.get(), failed.get(),
                        !"NONE".equals(stopReason.get()), stopReason.get())));
    }

    private Mono<Void> reclaimPartPage(
            UploadId uploadId,
            ClusterMultipartUploadSummary summary,
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure,
            AtomicLong examined,
            AtomicLong deleted,
            AtomicLong failed,
            AtomicReference<String> stopReason) {
        if (!"NONE".equals(stopReason.get())) return Mono.empty();
        if (foregroundPressure.getAsBoolean()) {
            stopReason.set("FOREGROUND_PRESSURE");
            return Mono.empty();
        }
        if (!Instant.now().isBefore(cycleDeadline)) {
            stopReason.set("CYCLE_DEADLINE");
            return Mono.empty();
        }
        int remaining = maximumRecords - Math.toIntExact(examined.get());
        if (remaining <= 0) {
            stopReason.set("RECORD_LIMIT");
            return Mono.empty();
        }
        Integer cursor = partCursors.get(uploadId.value());
        int limit = Math.min(MultipartPartPageQuery.MAXIMUM_LIMIT, remaining);
        return controlPlane.multipartPartPage(new MultipartPartPageQuery(
                        uploadId.value(), cursor, limit))
                .flatMap(page -> processPartPage(
                        uploadId, summary, page, maximumRecords, cycleDeadline,
                        foregroundPressure, examined, deleted, failed, stopReason));
    }

    private Mono<Void> processPartPage(
            UploadId uploadId,
            ClusterMultipartUploadSummary summary,
            MultipartPartPage page,
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure,
            AtomicLong examined,
            AtomicLong deleted,
            AtomicLong failed,
            AtomicReference<String> stopReason) {
        return Flux.fromIterable(page.parts())
                .concatMap(part -> {
                    if (!"NONE".equals(stopReason.get())) return Mono.empty();
                    if (foregroundPressure.getAsBoolean()) {
                        stopReason.set("FOREGROUND_PRESSURE");
                        return Mono.empty();
                    }
                    if (!Instant.now().isBefore(cycleDeadline)) {
                        stopReason.set("CYCLE_DEADLINE");
                        return Mono.empty();
                    }
                    if (examined.get() >= maximumRecords) {
                        stopReason.set("RECORD_LIMIT");
                        return Mono.empty();
                    }
                    examined.incrementAndGet();
                    return deletePartCharged(summary, part.partNumber())
                            .doOnNext(removed -> {
                                if (removed) deleted.incrementAndGet();
                                partCursors.put(uploadId.value(), part.partNumber());
                            })
                            .onErrorResume(ignored -> {
                                failed.incrementAndGet();
                                stopReason.set("RECLAIM_FAILURE");
                                return Mono.empty();
                            });
                }, 1)
                .then(Mono.defer(() -> {
                    if (!"NONE".equals(stopReason.get())) return Mono.empty();
                    if (page.terminal()) {
                        partCursors.remove(uploadId.value());
                        return Mono.empty();
                    }
                    if (examined.get() >= maximumRecords) {
                        stopReason.set("RECORD_LIMIT");
                        return Mono.empty();
                    }
                    return reclaimPartPage(uploadId, summary, maximumRecords,
                            cycleDeadline, foregroundPressure, examined, deleted,
                            failed, stopReason);
                }));
    }

    private Mono<Boolean> deletePartCharged(
            ClusterMultipartUploadSummary upload, int partNumber) {
        ObjectKey key = partKey(upload, partNumber);
        return objectService.findByBucketAndKey(key)
                .flatMap(object -> objectService.deleteObject(object)
                        .thenReturn(true))
                .defaultIfEmpty(false);
    }

    private static ObjectKey partKey(
            ClusterMultipartUploadSummary upload, int partNumber) {
        return ObjectKey.of(upload.bucket(),
                MULTIPART_KEY_PREFIX + upload.uploadId() + "/part-" + partNumber);
    }

    private static boolean notFound(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.NOT_FOUND;
    }
}
