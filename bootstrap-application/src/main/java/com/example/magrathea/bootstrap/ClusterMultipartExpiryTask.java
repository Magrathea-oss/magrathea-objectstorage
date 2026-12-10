package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadSummary;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofSource;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommandResult;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommands;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicy;
import com.example.magrathea.storageengine.cluster.application.MultipartUploadPage;
import com.example.magrathea.storageengine.cluster.application.MultipartUploadPageQuery;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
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
 * durably aborts the upload in consensus. Accepted aborts and already-aborted uploads are followed
 * by bounded logical reference-retirement work charged to the cycle record budget. A separate
 * node-local task revalidates consensus tombstones and charges only exact local artifact unlinks to
 * the shared physical-deletion budget. Already-aborted uploads with remaining references are
 * revisited in later cycles so no part payload is stranded. No S3 or Admin request signals attestation, expiry,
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
    private final AtomicReference<String> uploadCursor = new AtomicReference<>();
    private final AtomicLong scans = new AtomicLong();
    private final AtomicLong overlapSkips = new AtomicLong();
    private final AtomicLong aborted = new AtomicLong();
    private final AtomicLong reclaimed = new AtomicLong();
    private final AtomicLong recordsExamined = new AtomicLong();
    private final AtomicLong skipped = new AtomicLong();
    private final AtomicLong blocked = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private final AtomicReference<MultipartExpiryCommandResult> lastResult =
            new AtomicReference<>();
    private volatile boolean closed;
    private volatile boolean lastCycleIncomplete;
    private volatile String lastStopReason = "NONE";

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
            int maximumRecords,
            BooleanSupplier foregroundPressure) {
        Objects.requireNonNull(cycleDue, "cycleDue");
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(foregroundPressure, "foregroundPressure");
        if (maximumRecords <= 0) {
            throw new IllegalArgumentException(
                    "cluster multipart expiry record budget must be positive");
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
            CycleRecordBudget budget = new CycleRecordBudget(
                    maximumRecords, deadline, foregroundPressure);
            String cycleStartCursor = uploadCursor.get();
            return Mono.<Void, Boolean>using(
                    () -> Boolean.TRUE,
                    ignored -> controlPlane.committedMultipartExpiryPolicy()
                    .flatMap(policy -> policy
                            .map(committed -> scanNextUpload(
                                    committed, leaderTerm, cycleDue, deadline,
                                    budget, foregroundPressure,
                                    cycleStartCursor, false))
                            .orElse(Mono.empty()))
                    .doOnError(failure -> {
                        failures.incrementAndGet();
                        budget.stop("CONTROL_PLANE_FAILURE");
                    }),
                    ignored -> {
                        lastCycleIncomplete = budget.incomplete();
                        lastStopReason = budget.stopReason();
                        scanActive.set(false);
                    },
                    true);
        });
    }

    private Mono<Void> scanNextUpload(
            MultipartExpiryPolicy policy,
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            CycleRecordBudget budget,
            BooleanSupplier foregroundPressure,
            String cycleStartCursor,
            boolean wrapped) {
        if (!budget.admitPageRead()) return Mono.empty();
        return controlPlane.multipartUploadPage(new MultipartUploadPageQuery(
                        uploadCursor.get(), 1))
                .flatMap(page -> processUploadPage(page, policy, leaderTerm,
                        cycleDue, deadline, budget, foregroundPressure,
                        cycleStartCursor, wrapped));
    }

    private Mono<Void> processUploadPage(
            MultipartUploadPage page,
            MultipartExpiryPolicy policy,
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            CycleRecordBudget budget,
            BooleanSupplier foregroundPressure,
            String cycleStartCursor,
            boolean wrapped) {
        if (page.uploads().isEmpty()) {
            if (page.terminal() && cycleStartCursor != null && !wrapped) {
                uploadCursor.set(null);
                return scanNextUpload(policy, leaderTerm, cycleDue, deadline,
                        budget, foregroundPressure, cycleStartCursor, true);
            }
            if (page.terminal()) uploadCursor.set(null);
            return Mono.empty();
        }
        ClusterMultipartUploadSummary upload = page.uploads().get(0);
        if (!budget.admitUpload()) return Mono.empty();
        recordsExamined.incrementAndGet();
        return processUpload(upload, policy, leaderTerm, cycleDue, deadline,
                budget, foregroundPressure).then(Mono.defer(() -> {
            if (budget.incomplete()) return Mono.empty();
            uploadCursor.set(upload.uploadId());
            if (wrapped && cycleStartCursor != null
                    && upload.uploadId().compareTo(cycleStartCursor) >= 0) {
                return Mono.empty();
            }
            if (page.terminal()) {
                if (cycleStartCursor != null && !wrapped) {
                    uploadCursor.set(null);
                    return scanNextUpload(policy, leaderTerm, cycleDue, deadline,
                            budget, foregroundPressure, cycleStartCursor, true);
                }
                uploadCursor.set(null);
                return Mono.empty();
            }
            if (budget.remainingRecords() <= 0) {
                budget.stop("RECORD_LIMIT");
                return Mono.empty();
            }
            return scanNextUpload(policy, leaderTerm, cycleDue, deadline,
                    budget, foregroundPressure, cycleStartCursor, wrapped);
        }));
    }

    private Mono<Void> processUpload(
            ClusterMultipartUploadSummary upload,
            MultipartExpiryPolicy policy,
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            CycleRecordBudget budget,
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
            budget.stop("FOREGROUND_PRESSURE");
            return Mono.empty();
        }
        if (!clock.instant().isBefore(deadline)) {
            skipped.incrementAndGet();
            budget.stop("CYCLE_DEADLINE");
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
                        ? reclaim(upload, deadline, budget, foregroundPressure)
                        : proposeExpiryV2(
                                upload, policy, leaderTerm, cycleDue, deadline,
                                budget, foregroundPressure),
                MultipartUploadAccessFence.CleanupLease::close);
    }

    private Mono<Void> proposeExpiryV2(
            ClusterMultipartUploadSummary upload,
            MultipartExpiryPolicy policy,
            long leaderTerm,
            Instant cycleDue,
            Instant deadline,
            CycleRecordBudget budget,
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
                .flatMap(result -> {
                    lastResult.set(result);
                    return accepted(result)
                            ? reclaim(upload, deadline, budget,
                                    foregroundPressure)
                            : Mono.empty();
                })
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
            ClusterMultipartUploadSummary upload,
            MultipartExpiryPolicy policy) {
        return upload.latestCommittedActivity()
                .isBefore(clock.instant().minusSeconds(policy.idleAgeSeconds()));
    }

    private Mono<Void> reclaim(
            ClusterMultipartUploadSummary upload,
            Instant deadline,
            CycleRecordBudget budget,
            BooleanSupplier foregroundPressure) {
        aborted.incrementAndGet();
        int remainingRecords = budget.remainingRecords();
        if (remainingRecords <= 0) {
            budget.stop("RECORD_LIMIT");
            return Mono.empty();
        }
        return partStore.cleanupUploadPage(
                        UploadId.of(upload.uploadId()),
                        remainingRecords, deadline, foregroundPressure)
                .doOnNext(cleanup -> {
                    budget.consumePartRecords(cleanup.examined());
                    recordsExamined.addAndGet(cleanup.examined());
                    reclaimed.addAndGet(cleanup.deleted());
                    if (cleanup.failed() > 0) {
                        failures.addAndGet(cleanup.failed());
                    }
                    if (cleanup.incomplete()) {
                        if ("NOT_ABORTED".equals(cleanup.stopReason())) {
                            failures.incrementAndGet();
                        }
                        budget.stop(cleanup.stopReason());
                    }
                })
                .then();
    }

    private static boolean accepted(MultipartExpiryCommandResult result) {
        return result != null && result.accepted()
                && result.code() == MultipartExpiryCommandResult.Code.APPLIED;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    public Status status() {
        return new Status(scanActive.get(), scans.get(), overlapSkips.get(),
                aborted.get(), reclaimed.get(), recordsExamined.get(),
                skipped.get(), blocked.get(), failures.get(), lastCycleIncomplete,
                lastStopReason, closed);
    }

    /** Last exact consensus result, kept internal so Admin can expose only its sanitized evidence. */
    public Optional<MultipartExpiryCommandResult> lastResult() {
        return Optional.ofNullable(lastResult.get());
    }

    @Override public void close() { closed = true; }

    public record Status(
            boolean scanActive,
            long scans,
            long overlapSkips,
            long aborted,
            long reclaimed,
            long recordsExamined,
            long skipped,
            long blocked,
            long failures,
            boolean lastCycleIncomplete,
            String lastStopReason,
            boolean closed) {
        public Status {
            if (scans < 0 || overlapSkips < 0 || aborted < 0 || reclaimed < 0
                    || recordsExamined < 0 || skipped < 0 || blocked < 0 || failures < 0
                    || lastStopReason == null || lastStopReason.isBlank()) {
                throw new IllegalArgumentException("multipart expiry status is invalid");
            }
        }
    }

    private static final class CycleRecordBudget {
        private final int maximumRecords;
        private final Instant deadline;
        private final BooleanSupplier foregroundPressure;
        private int consumedRecords;
        private String stopReason = "NONE";

        private CycleRecordBudget(
                int maximumRecords,
                Instant deadline,
                BooleanSupplier foregroundPressure) {
            this.maximumRecords = maximumRecords;
            this.deadline = deadline;
            this.foregroundPressure = foregroundPressure;
        }

        boolean admitPageRead() {
            if (!"NONE".equals(stopReason)) return false;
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

        boolean admitUpload() {
            if (!"NONE".equals(stopReason)) return false;
            if (foregroundPressure.getAsBoolean()) {
                stop("FOREGROUND_PRESSURE");
                return false;
            }
            if (!Instant.now().isBefore(deadline)) {
                stop("CYCLE_DEADLINE");
                return false;
            }
            if (consumedRecords >= maximumRecords) {
                stop("RECORD_LIMIT");
                return false;
            }
            consumedRecords++;
            return true;
        }

        int remainingRecords() {
            return maximumRecords - consumedRecords;
        }

        void consumePartRecords(long count) {
            if (count < 0 || count > remainingRecords()) {
                throw new IllegalArgumentException(
                        "multipart expiry exceeded the cycle record budget");
            }
            consumedRecords += Math.toIntExact(count);
        }

        void stop(String reason) {
            if ("NONE".equals(stopReason)) stopReason = reason;
        }

        boolean incomplete() {
            return !"NONE".equals(stopReason);
        }

        String stopReason() {
            return stopReason;
        }
    }
}
