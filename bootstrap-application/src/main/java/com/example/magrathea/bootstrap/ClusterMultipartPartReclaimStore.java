package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.ClusterS3MultipartPartStore;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Reclaims one finite page of part objects for an already consensus-aborted cluster multipart
 * upload.
 *
 * <p>Cluster composition wires this adapter-side subclass so the S3 adapter never depends on the
 * cluster application module. The caller must already hold the upload's cleanup fence and must
 * have durably aborted the upload in consensus before reclaim. This page checks foreground
 * pressure and the cycle deadline before every charged replica-path deletion, stops at
 * {@code maximumDeletions} ({@code DELETION_LIMIT}), and never advances a cursor past a stopped
 * upload. A live upload that is not yet aborted fails closed with {@code NOT_ABORTED} so no part
 * payload is ever reclaimed without durable consensus authority.</p>
 */
public final class ClusterMultipartPartReclaimStore extends ClusterS3MultipartPartStore {

    private static final String MULTIPART_KEY_PREFIX = ".magrathea-internal/multipart/";

    private final ReactiveObjectService objectService;
    private final ClusterControlPlanePort controlPlane;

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
        return Mono.defer(() -> {
            if (foregroundPressure.getAsBoolean()) {
                return Mono.just(new CleanupPage(0, 0, true, "FOREGROUND_PRESSURE"));
            }
            if (!Instant.now().isBefore(cycleDeadline)) {
                return Mono.just(new CleanupPage(0, 0, true, "CYCLE_DEADLINE"));
            }
            return controlPlane.multipart(uploadId.value())
                    .flatMap(state -> reclaimPage(
                            state, maximumDeletions, cycleDeadline, foregroundPressure))
                    .onErrorResume(ClusterMultipartPartReclaimStore::notFound,
                            ignored -> Mono.just(new CleanupPage(0, 0, false, "NONE")));
        });
    }

    private Mono<CleanupPage> reclaimPage(
            ClusterMultipartUploadState state,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        if (!state.aborted()) {
            return Mono.just(new CleanupPage(0, 0, true, "NOT_ABORTED"));
        }
        AtomicLong deleted = new AtomicLong();
        AtomicLong failed = new AtomicLong();
        AtomicReference<String> stopReason = new AtomicReference<>("NONE");
        return Flux.fromIterable(state.parts())
                .concatMap(part -> {
                    if (foregroundPressure.getAsBoolean()) {
                        stopReason.set("FOREGROUND_PRESSURE");
                        return Mono.empty();
                    }
                    if (!Instant.now().isBefore(cycleDeadline)) {
                        stopReason.set("CYCLE_DEADLINE");
                        return Mono.empty();
                    }
                    if (deleted.get() >= maximumDeletions) {
                        stopReason.set("DELETION_LIMIT");
                        return Mono.empty();
                    }
                    return deletePartCharged(state, part.partNumber())
                            .doOnNext(removed -> {
                                if (removed) {
                                    deleted.incrementAndGet();
                                }
                            })
                            .onErrorResume(ignored -> {
                                failed.incrementAndGet();
                                stopReason.set("RECLAIM_FAILURE");
                                return Mono.empty();
                            });
                })
                .then()
                .map(ignored -> new CleanupPage(
                        deleted.get(), failed.get(),
                        !"NONE".equals(stopReason.get()), stopReason.get()));
    }

    private Mono<Boolean> deletePartCharged(
            ClusterMultipartUploadState state, int partNumber) {
        ObjectKey key = partKey(state, partNumber);
        return objectService.findByBucketAndKey(key)
                .flatMap(object -> objectService.deleteObject(object)
                        .thenReturn(true))
                .defaultIfEmpty(false)
                .onErrorResume(ignored -> Mono.just(false));
    }

    private static ObjectKey partKey(
            ClusterMultipartUploadState state, int partNumber) {
        return ObjectKey.of(state.bucket(),
                MULTIPART_KEY_PREFIX + state.uploadId() + "/part-" + partNumber);
    }

    private static boolean notFound(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.NOT_FOUND;
    }
}
