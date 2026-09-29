package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofSource;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommandResult;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommands;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicy;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * Timer-free leader-side dispatcher for consensus cluster multipart expiry.
 *
 * <p>On each independently scheduled calendar cycle the leader first reads the
 * consensus-committed idle-age policy. With no committed policy the task performs no expiry
 * proposal of any version and never touches the shared cleanup fence, because version-1 claims
 * have no idle-age guarantee (ADR 0107). With a committed policy the task recomputes the latest
 * committed activity for every candidate and filters out uploads that are not strictly older than
 * the agreed idle age before acquiring the cleanup fence, so a young upload never acquires
 * disruptive cleanup admission. For each idle candidate the task acquires the shared non-waiting
 * cleanup fence, collects a fresh signed fixed-voter version-2 {@code EXPIRE} proof, and proposes
 * a deterministic {@code ExpireV2} command carrying the committed policy version and digest that
 * durably aborts the upload in consensus. Only an accepted abort is followed by a bounded reclaim
 * page that charges each replica-path part-object deletion against the cycle deletion budget and
 * stops at {@code DELETION_LIMIT}. Already-aborted uploads with remaining parts are revisited in
 * later cycles so no part payload is stranded. No S3 or Admin request signals attestation, expiry,
 * or reclaim dispatch. Followers skip the whole cycle ({@code SKIPPED_NOT_LEADER}).</p>
 */
public final class ClusterMultipartExpiryTask implements AutoCloseable {
    private final NodeIdentity localNode;
    private final String processSession;
    private final String taskId;
    private final ClusterControlPlanePort controlPlane;
    private final MaintenanceTimeProofSource timeProofSource;
    private final Clock clock;
    private final MultipartUploadAccessFence fence;
    private final ClusterMultipartPartReclaimStore partStore;
    private final AtomicBoolean scanActive = new AtomicBoolean();
    private final AtomicLong scans = new AtomicLong();
    private final AtomicLong overlapSkips = new AtomicLong();
    private final AtomicLong aborted = new AtomicLong();
    private final AtomicLong reclaimed = new AtomicLong();
    private final AtomicLong skipped = new AtomicLong();
    private final AtomicLong blocked = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile boolean closed;

    public ClusterMultipartExpiryTask(
            NodeIdentity localNode,
            String processSession,
            String taskId,
            ClusterControlPlanePort controlPlane,
            MaintenanceTimeProofSource timeProofSource,
            Clock clock,
            MultipartUploadAccessFence fence,
            ClusterMultipartPartReclaimStore partStore) {
        this.localNode = Objects.requireNonNull(localNode, "localNode");
        this.processSession = requireText(processSession, "process session");
        this.taskId = requireText(taskId, "task ID");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
        this.timeProofSource = Objects.requireNonNull(
                timeProofSource, "timeProofSource");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.fence = Objects.requireNonNull(fence, "fence");
        this.partStore = Objects.requireNonNull(partStore, "partStore");
    }

    public Mono<Void> runCycle(
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            int maximumDeletions,
            BooleanSupplier foregroundPressure) {
        Objects.requireNonNull(cycleDue, "cycleDue");
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(foregroundPressure, "foregroundPressure");
        if (maximumDeletions <= 0) {
            throw new IllegalArgumentException(
                    "cluster multipart expiry deletion budget must be positive");
        }
        return Mono.defer(() -> {
            if (closed) {
                return Mono.error(new IllegalStateException(
                        "cluster multipart expiry task is closed"));
            }
            if (!scanActive.compareAndSet(false, true)) {
                overlapSkips.incrementAndGet();
                return Mono.empty();
            }
            scans.incrementAndGet();
            return Mono.<Void, Boolean>using(
                    () -> Boolean.TRUE,
                    ignored -> controlPlane.committedMultipartExpiryPolicy()
                    .flatMap(policy -> policy
                            .map(committed -> controlPlane.multipartUploads()
                                    .concatMap(upload -> processUpload(
                                            upload, committed, leaderTerm, cycleDue,
                                            deadline, maximumDeletions,
                                            foregroundPressure), 1)
                                    .then())
                            .orElse(Mono.empty()))
                    .doOnError(failure -> failures.incrementAndGet()),
                    ignored -> scanActive.set(false),
                    true);
        });
    }

    private Mono<Void> processUpload(
            ClusterMultipartUploadState upload,
            MultipartExpiryPolicy policy,
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            int maximumDeletions,
            BooleanSupplier foregroundPressure) {
        if (upload.completed()) {
            skipped.incrementAndGet();
            return Mono.empty();
        }
        // ADR 0107: the young-upload idle filter runs before the shared cleanup
        // fence so a filtered upload is never reported as blocked by the fence.
        if (!isIdle(upload, policy)) {
            skipped.incrementAndGet();
            return Mono.empty();
        }
        if (foregroundPressure.getAsBoolean()) {
            blocked.incrementAndGet();
            return Mono.empty();
        }
        if (!clock.instant().isBefore(deadline)) {
            skipped.incrementAndGet();
            return Mono.empty();
        }
        Optional<MultipartUploadAccessFence.CleanupLease> acquired =
                fence.tryAcquireCleanup(UploadId.of(upload.uploadId()));
        if (acquired.isEmpty()) {
            blocked.incrementAndGet();
            return Mono.empty();
        }
        return Mono.using(
                acquired::orElseThrow,
                ignored -> upload.aborted()
                        ? reclaim(upload, deadline, maximumDeletions,
                                foregroundPressure)
                        : proposeExpiryV2(
                                upload, policy, leaderTerm, cycleDue, deadline,
                                maximumDeletions, foregroundPressure),
                MultipartUploadAccessFence.CleanupLease::close);
    }

    private Mono<Void> proposeExpiryV2(
            ClusterMultipartUploadState upload,
            MultipartExpiryPolicy policy,
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            int maximumDeletions,
            BooleanSupplier foregroundPressure) {
        String commandId = "multipart-expiry-" + UUID.randomUUID();
        MaintenanceTimeChallengeV2 challenge = new MaintenanceTimeChallengeV2(
                commandId, taskId, upload.uploadId(), localNode,
                processSession, leaderTerm, 0, cycleDue, deadline,
                upload.revision(), policy.policyVersion(), policy.digest());
        return timeProofSource.proveV2(challenge)
                .flatMap(proof -> {
                    MultipartExpiryCommands.ExpireV2 command =
                            new MultipartExpiryCommands.ExpireV2(
                                    commandId, upload.uploadId(), taskId,
                                    localNode, processSession, leaderTerm,
                                    cycleDue, deadline, 0, upload.revision(),
                                    policy.policyVersion(), policy.digest(), proof);
                    return controlPlane.expireMultipartV2(command);
                })
                .flatMap(result -> accepted(result)
                        ? reclaim(upload, deadline, maximumDeletions,
                                foregroundPressure)
                        : Mono.empty())
                .onErrorResume(ignored -> {
                    failures.incrementAndGet();
                    return Mono.empty();
                });
    }

    /**
     * Proposer-side pre-filter (ADR 0107): the candidate is idle only when its
     * latest committed activity is strictly older than the committed idle age.
     * The consensus apply re-validates idle age against the signed-voter
     * authoritative time and remains the fail-closed authority.
     */
    private boolean isIdle(
            ClusterMultipartUploadState upload,
            MultipartExpiryPolicy policy) {
        return latestActivity(upload)
                .isBefore(clock.instant().minusSeconds(policy.idleAgeSeconds()));
    }

    private Mono<Void> reclaim(
            ClusterMultipartUploadState upload,
            Instant deadline,
            int maximumDeletions,
            BooleanSupplier foregroundPressure) {
        aborted.incrementAndGet();
        return partStore.cleanupUploadPage(
                        UploadId.of(upload.uploadId()),
                        maximumDeletions, deadline, foregroundPressure)
                .doOnNext(cleanup -> {
                    reclaimed.addAndGet(cleanup.deleted());
                    if (cleanup.failed() > 0) {
                        failures.incrementAndGet();
                    }
                })
                .then();
    }

    private static boolean accepted(MultipartExpiryCommandResult result) {
        return result != null && result.accepted()
                && result.code() == MultipartExpiryCommandResult.Code.APPLIED;
    }

    private static Instant latestActivity(ClusterMultipartUploadState state) {
        Instant latest = state.initiated();
        for (var part : state.parts()) {
            if (part.lastModified().isAfter(latest)) {
                latest = part.lastModified();
            }
        }
        return latest;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    public Status status() {
        return new Status(scanActive.get(), scans.get(), overlapSkips.get(),
                aborted.get(), reclaimed.get(), skipped.get(), blocked.get(),
                failures.get(), closed);
    }

    @Override public void close() { closed = true; }

    public record Status(
            boolean scanActive,
            long scans,
            long overlapSkips,
            long aborted,
            long reclaimed,
            long skipped,
            long blocked,
            long failures,
            boolean closed) {
    }
}
