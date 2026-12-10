package com.example.magrathea.bootstrap.ep10;

import com.example.magrathea.bootstrap.ClusterMultipartExpiryTask;
import com.example.magrathea.bootstrap.ClusterMultipartPartReclaimStore;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveBucketRepository;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveS3ObjectRepository;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryProtocolV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofSource;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofV2;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommandResult;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommands;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicy;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommit;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommitResult;
import com.example.magrathea.storageengine.cluster.application.MultipartStateProposal;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Component-spec glue for the S3-side cluster multipart expiry page reclaim (REQ-CLUSTER-057). */
public final class ClusterMultipartExpiryPageSteps {
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final Path ROOT = Path.of("target/ep10/multipart-expiry-page");
    private static final String BUCKET = "bucket-expiry-057-page";
    private static final String OBJECT_KEY = "exports/2026/expired-ledger.bin";
    private static final String TASK_ID = "cluster-multipart-expiry-page";
    private static final String SESSION = "multipart-expiry-page-session";
    private static final Duration WAIT = Duration.ofSeconds(12);
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort port;
    private MaintenanceTimeProofSource proofSource;
    private MultipartUploadAccessFence fence;
    private ClusterMultipartPartReclaimStore partStore;
    private ClusterMultipartExpiryTask task;
    private ReactiveObjectService objectService;
    private NodeIdentity leader;
    private long committedTerm;
    private final List<String> uploads = new ArrayList<>();
    private final Map<String, Integer> partCounts = new LinkedHashMap<>();
    private final Map<String, S3MultipartPartStore.CleanupPage> pages = new LinkedHashMap<>();
    private ClusterMultipartExpiryTask.Status beforeStatus;
    private ClusterMultipartExpiryTask.Status afterStatus;
    private Optional<MultipartUploadAccessFence.ForegroundLease> heldForeground =
            Optional.empty();
    private Instant cycleDue;
    private Instant cycleDeadline;
    private long chargedTotal;
    private ObjectKey failingDeleteKey;
    private String failureAuditUploadId;

    @Before
    public void reset() {
        uploads.clear();
        partCounts.clear();
        pages.clear();
        heldForeground = Optional.empty();
        chargedTotal = 0;
        failingDeleteKey = null;
        failureAuditUploadId = null;
        cluster = null;
        task = null;
        deleteRoot();
    }

    @After
    public void close() {
        if (task != null) {
            task.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        heldForeground.ifPresent(lease -> lease.close());
        heldForeground = Optional.empty();
    }

    @Given("validation mode {string} is selected for the S3-side multipart expiry page slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        boolean pageFailureAudit = mode.contains("failure-injected deletion");
        require(mode.contains("real three-voter consensus multipart state")
                        && mode.contains("real cluster part-store key derivation")
                        && mode.contains("real object service over in-memory repositories")
                        && (pageFailureAudit
                                || mode.contains("real process-local CAS cleanup fence"))
                        && mode.contains("bounded page admission")
                        && mode.contains("object inspection"),
                "validation mode must declare the real consensus, key derivation, object service, "
                        + "required fence scope, page admission, and inspection");
        require(requirement.equals("REQ-CLUSTER-057"),
                "S3-side multipart expiry page slice belongs to REQ-CLUSTER-057");
    }

    @Given("a fixed A\\/B\\/C Ratis quorum and active multipart uploads whose latest committed activity is one hour before the signed-voter cutoff:")
    public void activeMultipartUploads(DataTable table) throws Exception {
        startCluster();
        Instant activity = Instant.now().minusSeconds(3600);
        for (Map<String, String> row : table.asMaps(String.class, String.class)) {
            String uploadId = required(row.get("upload id"), "upload id");
            int partCount = Integer.parseInt(required(
                    row.get("internal part objects"), "internal part objects"));
            seedUpload(uploadId, partCount, activity);
        }
    }

    @Given("a fixed A\\/B\\/C Ratis quorum is running for multipart expiry page cleanup")
    public void multipartExpiryQuorumRunning() throws Exception {
        startCluster();
    }

    @Given("the leader-side expiry task enumerates committed multipart state through the control plane and acquires the shared non-waiting cleanup fence before branching to abort or reclaim")
    public void taskEnumeratesAndFences() {
        task = new ClusterMultipartExpiryTask(
                leader, SESSION, TASK_ID, port, proofSource, Clock.systemUTC(), fence, partStore);
        beforeStatus = task.status();
        List<ClusterMultipartUploadState> enumerated =
                port.multipartUploads().collectList().block(WAIT);
        require(enumerated != null && enumerated.size() == uploads.size()
                        && enumerated.stream().allMatch(ClusterMultipartUploadState::active),
                "control plane enumeration must return every seeded active multipart state");
        require(fence.activeForegroundOperations(UploadId.of(uploads.get(0))) == 0,
                "cleanup fence must be free before the task branches");
    }

    @When("a foreground multipart lease holds the shared cleanup fence for {string} before the first due instant")
    public void holdForegroundLease(String uploadId) {
        heldForeground = fence.tryAcquireForeground(UploadId.of(uploadId));
        require(heldForeground.isPresent(), "foreground lease was not acquired");
        require(fence.tryAcquireCleanup(UploadId.of(uploadId)).isEmpty(),
                "cleanup must be deferred while the foreground lease is held");
    }

    @When("the operator commits idle-age policy version {int} with exactly {int} seconds before any due cycle")
    public void commitIdleAgePolicyBeforeAnyCycle(Integer version, Integer idleAgeSeconds) {
        require(version != null && version == 1
                        && idleAgeSeconds != null && idleAgeSeconds == 10,
                "the page slice is bound to idle-age policy version 1 with exactly 10 seconds");
        MultipartExpiryPolicy policy = new MultipartExpiryPolicy(
                1, 10, MultipartExpiryProtocolV2.policyDigest(1, 10));
        MultipartExpiryPolicyCommit commit = new MultipartExpiryPolicyCommit(
                "idle-policy-commit-057-page", leader, SESSION, committedTerm, policy);
        MultipartExpiryPolicyCommitResult result =
                port.commitMultipartExpiryPolicy(commit).block(WAIT);
        require(result != null && result.applied()
                        && result.policyVersion() == 1
                        && result.idleAgeSeconds() == 10,
                "consensus control plane must apply idle-age policy version 1 "
                        + "with exactly 10 seconds");
    }

    @When("the first due cycle runs with per-cycle record limit {int}")
    public void runFirstCycle(Integer maximumRecords) {
        runCycle(maximumRecords);
    }

    @When("the next due cycle runs with per-cycle record limit {int}")
    public void runNextCycle(Integer maximumRecords) {
        runCycle(maximumRecords);
    }

    @Then("consensus durably aborts {string} at revision {int} before any logical part-reference retirement")
    public void consensusAborts(String uploadId, Integer revision) {
        require(revision != null && revision == 3,
                "consensus must commit revision-3 aborted state");
        ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
        require(state != null && state.aborted() && !state.completed()
                        && state.revision() == 3,
                "consensus did not commit terminal aborted state for " + uploadId);
        require(remainingParts(uploadId) == partCounts.get(uploadId) - 1,
                "abort must precede logical retirement of exactly one part reference");
    }

    @Then("the first page for {string} stops with stop reason {string} and one logical reference retirement")
    public void firstPageStops(String uploadId, String stopReason) {
        require(stopReason.equals("RECORD_LIMIT")
                        && afterStatus != null && afterStatus.lastCycleIncomplete()
                        && stopReason.equals(afterStatus.lastStopReason())
                        && afterStatus.reclaimed() - beforeStatus.reclaimed() == 1,
                "first page must stop at its shared record bound after one logical retirement");
        require(remainingParts(uploadId) == partCounts.get(uploadId) - 1,
                "first page must leave exactly one remaining part object");
    }

    @Then("the task reports {string} as blocked, performs no expiry or reclaim for it, and leaves its authority and part object unchanged")
    public void taskReportsBlocked(String uploadId) {
        require(afterStatus != null
                        && afterStatus.blocked() - beforeStatus.blocked() >= 1,
                "task must report the fenced upload as blocked");
        ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
        require(state != null && state.active() && state.revision() == 2,
                "blocked upload must retain its active authority");
        require(remainingParts(uploadId) == partCounts.get(uploadId),
                "blocked upload must retain its part object");
    }

    @When("the foreground lease is released without signalling maintenance")
    public void releaseForegroundLease() {
        heldForeground.ifPresent(MultipartUploadAccessFence.ForegroundLease::close);
        heldForeground = Optional.empty();
    }

    @Then("the next page for {string} reclaims its remaining part with one charged logical retirement and completes")
    public void nextPageReclaims(String uploadId) {
        require(remainingParts(uploadId) == 0,
                "next page must reclaim the remaining part object");
        require(afterStatus != null
                        && afterStatus.reclaimed() - beforeStatus.reclaimed() == 2,
                "next cycle must charge one reclaimed deletion for each processed upload: before="
                        + beforeStatus.reclaimed() + " after=" + afterStatus.reclaimed()
                        + " stop=" + afterStatus.lastStopReason());
    }

    @Then("the next cycle durably aborts {string} at revision {int} and reclaims its part object with one charged logical retirement")
    public void nextCycleAborts(String uploadId, Integer revision) {
        require(revision != null && revision == 3,
                "next cycle must commit revision-3 aborted state");
        ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
        require(state != null && state.aborted() && !state.completed()
                        && state.revision() == 3,
                "next cycle did not abort " + uploadId);
        require(remainingParts(uploadId) == 0,
                "next cycle did not reclaim the part object");
    }

    @Then("{string} and {string} report only the terminal aborted state with no readable part payloads")
    public void terminalAbortedState(String uploadIdA, String uploadIdB) {
        for (String uploadId : List.of(uploadIdA, uploadIdB)) {
            ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
            require(state != null && state.aborted() && !state.completed(),
                    uploadId + " must report only the terminal aborted state");
            require(remainingParts(uploadId) == 0,
                    uploadId + " must have no readable part payloads");
        }
    }

    @Then("the component accounts for exactly the removed logical part objects without claiming physical replica deletion")
    public void budgetChargesExactly() {
        chargedTotal = afterStatus == null ? 0 : afterStatus.reclaimed();
        require(chargedTotal == 3,
                "logical accounting must count exactly the three removed in-memory part objects");
    }

    @When("a separate expired upload {string} with {int} internal part objects is durably aborted by consensus outside the task cycles")
    public void seedAndAbortSeparate(String uploadId, Integer partCount) {
        Instant activity = Instant.now().minusSeconds(3600);
        seedUpload(uploadId, partCount, activity);
        ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
        require(state != null && state.active() && state.revision() == 2,
                "separate upload must be active at revision 2");
        String commandId = "multipart-expiry-page-direct-" + uploadId;
        Instant due = Instant.now();
        Instant deadline = due.plusSeconds(30);
        MultipartExpiryPolicy policy = new MultipartExpiryPolicy(
                1, 10, MultipartExpiryProtocolV2.policyDigest(1, 10));
        MaintenanceTimeChallengeV2 challenge = new MaintenanceTimeChallengeV2(
                commandId, TASK_ID, uploadId, leader, SESSION, committedTerm,
                0, due, deadline, state.revision(),
                policy.policyVersion(), policy.digest());
        MaintenanceTimeProofV2 proof = proofSource.proveV2(challenge).block(WAIT);
        MultipartExpiryCommands.ExpireV2 command = new MultipartExpiryCommands.ExpireV2(
                commandId, uploadId, TASK_ID, leader, SESSION, committedTerm,
                due, deadline, 0, state.revision(),
                policy.policyVersion(), policy.digest(), proof);
        MultipartExpiryCommandResult result =
                port.expireMultipartV2(command).block(WAIT);
        require(result != null && result.accepted()
                        && result.code() == MultipartExpiryCommandResult.Code.APPLIED,
                "separate upload was not durably aborted by consensus");
        failureAuditUploadId = uploadId;
    }

    @When("part {int} payload for {string} is already absent")
    public void partPayloadAlreadyAbsent(Integer partNumber, String uploadId) {
        require(partNumber != null && partNumber > 0,
                "part number must be positive");
        ObjectKey key = partKey(uploadId, partNumber);
        S3Object object = objectService.findByBucketAndKey(key).block(WAIT);
        require(object != null, "part payload must exist before making it absent");
        objectService.deleteObject(object).block(WAIT);
        require(objectService.findByBucketAndKey(key).block(WAIT) == null,
                "the selected part payload was not made absent");
    }

    @When("deleting part {int} payload for {string} is configured to fail with a storage I\\/O error")
    public void configurePartDeleteFailure(Integer partNumber, String uploadId) {
        require(partNumber != null && partNumber > 0,
                "part number must be positive");
        ObjectKey key = partKey(uploadId, partNumber);
        require(objectService.findByBucketAndKey(key).block(WAIT) != null,
                "the selected part payload must be present before failure injection");
        failingDeleteKey = key;
    }

    @When("its reclaim page runs with a per-cycle record limit of {int}")
    public void runFailureAuditPage(Integer maximumRecords) {
        require(failureAuditUploadId != null,
                "the failure audit upload must first be durably aborted");
        S3MultipartPartStore.CleanupPage page = partStore.cleanupUploadPage(
                UploadId.of(failureAuditUploadId), maximumRecords,
                Instant.now().plusSeconds(30), () -> false).block(WAIT);
        pages.put(failureAuditUploadId + ":failure-audit", page);
    }

    @Then("the page reports zero deletions, one failure, and stop reason {string}")
    public void failureAuditPage(String stopReason) {
        S3MultipartPartStore.CleanupPage page = pages.get(
                failureAuditUploadId + ":failure-audit");
        require(page != null && page.deleted() == 0 && page.failed() == 1
                        && page.incomplete() && stopReason.equals(page.stopReason()),
                "a failed deletion must be distinct from absence and stop with " + stopReason);
    }

    @Then("the already-absent part remains absent without increasing the failure count")
    public void absenceDoesNotCountAsFailure() {
        S3MultipartPartStore.CleanupPage page = pages.get(
                failureAuditUploadId + ":failure-audit");
        require(page != null && page.failed() == 1
                        && objectService.findByBucketAndKey(
                                partKey(failureAuditUploadId, 1)).block(WAIT) == null,
                "an already-absent part must remain absence, not become a cleanup failure");
    }

    @Then("the failed part remains present, later parts are untouched, and the same aborted authority remains retryable")
    public void failedPartRemainsRetryable() {
        ClusterMultipartUploadState state = port.multipart(failureAuditUploadId).block(WAIT);
        require(state != null && state.aborted() && state.revision() == 3
                        && objectService.findByBucketAndKey(
                                partKey(failureAuditUploadId, 2)).block(WAIT) != null
                        && objectService.findByBucketAndKey(
                                partKey(failureAuditUploadId, 3)).block(WAIT) != null,
                "the failed part, later part, and terminal consensus authority must remain retryable");
    }

    @When("the storage I\\/O failure is removed and the reclaim page is retried with a per-cycle record limit of {int}")
    public void retryFailureAuditPage(Integer maximumRecords) {
        failingDeleteKey = null;
        runFailureAuditPage(maximumRecords);
        pages.put(failureAuditUploadId + ":retry", pages.remove(
                failureAuditUploadId + ":failure-audit"));
    }

    @Then("the page reports two charged deletions, zero failures, and completion")
    public void failureAuditRetrySucceeded() {
        S3MultipartPartStore.CleanupPage page = pages.get(failureAuditUploadId + ":retry");
        require(page != null && page.deleted() == 2 && page.failed() == 0
                        && !page.incomplete() && "NONE".equals(page.stopReason()),
                "the retry must charge both confirmed deletions and complete");
    }

    @Then("both part payloads are absent while consensus retains the terminal aborted state")
    public void failureAuditTerminalState() {
        ClusterMultipartUploadState state = port.multipart(failureAuditUploadId).block(WAIT);
        require(state != null && state.aborted() && state.revision() == 3
                        && remainingParts(failureAuditUploadId) == 0,
                "successful retry must remove both payloads without changing aborted authority");
    }

    @When("its first reclaim page is attempted with per-cycle record limit one")
    public void attemptFirstPage() {
        String uploadId = "uploadexpiry057paged";
        S3MultipartPartStore.CleanupPage page = partStore.cleanupUploadPage(
                UploadId.of(uploadId), 1, Instant.now().plusSeconds(30), () -> false)
                .block(WAIT);
        pages.put(uploadId + ":first", page);
    }

    @Then("the page logically retires one part reference and stops with stop reason {string}")
    public void pageDeletesOne(String stopReason) {
        String uploadId = "uploadexpiry057paged";
        S3MultipartPartStore.CleanupPage page = pages.get(uploadId + ":first");
        require(page != null && page.examined() == 1 && page.deleted() == 1
                        && page.failed() == 0 && page.incomplete()
                        && stopReason.equals(page.stopReason()),
                "page must logically retire one part reference and stop at " + stopReason);
        require(remainingParts(uploadId) == partCounts.get(uploadId) - 1,
                "page must leave one remaining part object");
    }

    @When("its reclaim page is attempted after the cycle deadline has passed")
    public void attemptDeadlinePage() {
        String uploadId = "uploadexpiry057paged";
        S3MultipartPartStore.CleanupPage page = partStore.cleanupUploadPage(
                UploadId.of(uploadId), 2, Instant.now().minusSeconds(1), () -> false)
                .block(WAIT);
        pages.put(uploadId + ":deadline", page);
    }

    @Then("the page fails closed with stop reason {string} and retains its remaining part object for a later cycle")
    public void pageFailsClosed(String stopReason) {
        String uploadId = "uploadexpiry057paged";
        S3MultipartPartStore.CleanupPage page = pages.get(uploadId + ":deadline");
        require(page != null && page.deleted() == 0 && page.failed() == 0
                        && page.incomplete() && stopReason.equals(page.stopReason()),
                "page must fail closed at " + stopReason);
        require(remainingParts(uploadId) == partCounts.get(uploadId) - 1,
                "page must retain the remaining part object for a later cycle");
    }

    @When("the next page with an open deadline reclaims that remaining part object with one charged deletion")
    public void nextPageOpenDeadline() {
        String uploadId = "uploadexpiry057paged";
        S3MultipartPartStore.CleanupPage page = partStore.cleanupUploadPage(
                UploadId.of(uploadId), 2, Instant.now().plusSeconds(30), () -> false)
                .block(WAIT);
        require(page != null && page.deleted() == 1 && page.failed() == 0
                        && !page.incomplete() && "NONE".equals(page.stopReason()),
                "next page must reclaim the remaining part object");
        require(remainingParts(uploadId) == 0,
                "next page must delete the remaining part object");
    }

    @When("a fresh active upload {string} with one internal part object is presented to the reclaim store while still active")
    public void seedActiveUpload(String uploadId) {
        seedUpload(uploadId, 1, Instant.now());
        ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
        require(state != null && state.active() && state.revision() == 2,
                "fresh upload must be active at revision 2");
    }

    @Then("it fails closed with {string} and deletes nothing")
    public void failsClosed(String stopReason) {
        String uploadId = "uploadexpiry057pagec";
        S3MultipartPartStore.CleanupPage page = partStore.cleanupUploadPage(
                UploadId.of(uploadId), 2, Instant.now().plusSeconds(30), () -> false)
                .block(WAIT);
        require(page != null && page.deleted() == 0 && page.failed() == 0
                        && page.incomplete() && stopReason.equals(page.stopReason()),
                "store must fail closed at " + stopReason);
        require(remainingParts(uploadId) == partCounts.get(uploadId),
                "store must delete nothing from the active upload");
    }

    private void startCluster() throws Exception {
        if (cluster != null) {
            throw new IllegalStateException("multipart expiry test quorum is already running");
        }
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        TestCertificateAuthority.Material a = authority.create("A", A);
        TestCertificateAuthority.Material b = authority.create("B", B);
        TestCertificateAuthority.Material c = authority.create("C", C);
        Map<NodeIdentity, TestCertificateAuthority.Material> materials = Map.of(A, a, B, b, C, c);
        Map<NodeIdentity, RatisTlsConfig> tls = Map.of(
                A, tls(a, A), B, tls(b, B), C, tls(c, C));
        cluster = new FixedThreeNodeRatisCluster(
                membership(), roots("identity"), roots("ratis"), tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(WAIT);
        NodeIdentity initialLeader = awaitAnyLeader();
        if (!initialLeader.equals(A)) {
            cluster.transferLeadership(initialLeader, A);
            awaitLeader(A);
        }
        leader = A;
        committedTerm = cluster.currentTerm(A);
        port = cluster.controlPlane();
        proofSource = proofSource(materials);
        InMemoryReactiveS3ObjectRepository objectRepo =
                new InMemoryReactiveS3ObjectRepository();
        objectService = new ReactiveObjectService(
                objectRepo, objectRepo, new InMemoryReactiveBucketRepository()) {
            @Override
            public Mono<CommandResult<S3Object>> deleteObject(S3Object object) {
                if (object.key().equals(ClusterMultipartExpiryPageSteps.this.failingDeleteKey)) {
                    return Mono.error(new java.io.IOException(
                            "injected multipart part deletion failure"));
                }
                return super.deleteObject(object);
            }
        };
        fence = new MultipartUploadAccessFence();
        partStore = new ClusterMultipartPartReclaimStore(objectService, port);
    }

    private void runCycle(Integer maximumRecords) {
        cycleDue = Instant.now();
        cycleDeadline = cycleDue.plusSeconds(30);
        beforeStatus = task.status();
        task.runCycle(committedTerm, cycleDue, cycleDeadline,
                        maximumRecords, () -> false)
                .block(WAIT);
        afterStatus = task.status();
        require(afterStatus != null && !afterStatus.scanActive(),
                "cycle must complete without an active scan");
    }

    private void seedUpload(String uploadId, int partCount, Instant activity) {
        MultipartUpload keyHolder = MultipartUpload.restore(
                MultipartUpload.Id.of("aggregate-" + uploadId),
                Bucket.Id.of(BUCKET),
                ObjectKey.of(BUCKET, OBJECT_KEY),
                UploadId.of(uploadId),
                activity,
                List.of(), false, false);
        List<ClusterMultipartPart> parts = new ArrayList<>();
        for (int part = 1; part <= partCount; part++) {
            S3MultipartPartStore.StoredPart stored = partStore.savePart(
                    keyHolder, PartNumber.of(part),
                    Flux.just(BUFFERS.wrap(("part-" + part + "-payload")
                            .getBytes(StandardCharsets.UTF_8))))
                    .block(WAIT);
            require(stored != null && stored.etag() != null && !stored.etag().isBlank()
                            && stored.size() > 0,
                    "part object must be stored with an ETag and a positive size");
            parts.add(new ClusterMultipartPart(part, stored.etag(), stored.size(), activity));
        }
        ClusterMultipartUploadState initial = new ClusterMultipartUploadState(
                "aggregate-" + uploadId, BUCKET, BUCKET, OBJECT_KEY, uploadId,
                activity, List.of(), false, false, 1);
        ClusterMultipartUploadState initiated = port.saveMultipart(
                new MultipartStateProposal(0,
                        "multipart-expiry-page-init-" + uploadId, initial))
                .block(WAIT);
        require(initiated != null && initiated.revision() == 1 && initiated.active(),
                "multipart upload was not initiated at revision 1");
        ClusterMultipartUploadState withParts = new ClusterMultipartUploadState(
                "aggregate-" + uploadId, BUCKET, BUCKET, OBJECT_KEY, uploadId,
                activity, parts, false, false, 2);
        ClusterMultipartUploadState committed = port.saveMultipart(
                new MultipartStateProposal(1,
                        "multipart-expiry-page-parts-" + uploadId, withParts))
                .block(WAIT);
        require(committed != null && committed.revision() == 2 && committed.active()
                        && committed.parts().size() == partCount,
                "multipart upload with parts was not committed at revision 2");
        uploads.add(uploadId);
        partCounts.put(uploadId, partCount);
    }

    private long remainingParts(String uploadId) {
        long count = 0;
        for (int part = 1; part <= partCounts.get(uploadId); part++) {
            if (objectService.findByBucketAndKey(partKey(uploadId, part))
                    .block(WAIT) != null) {
                count++;
            }
        }
        return count;
    }

    private static ObjectKey partKey(String uploadId, int partNumber) {
        // Mirrors the adapter's S3InternalObjectKeys.multipartPart derivation.
        return ObjectKey.of(BUCKET,
                ".magrathea-internal/multipart/" + uploadId + "/part-" + partNumber);
    }

    private static void deleteRoot() {
        if (!java.nio.file.Files.exists(ROOT)) {
            return;
        }
        try (var paths = java.nio.file.Files.walk(ROOT)) {
            paths.sorted(Comparator.reverseOrder())
                    .forEach(path -> path.toFile().delete());
        } catch (java.io.IOException ignored) {
            // best effort: the fresh PKI and Ratis roots tolerate a stale tree
        }
    }

    private MaintenanceTimeProofSource proofSource(
            Map<NodeIdentity, TestCertificateAuthority.Material> materials) {
        return new MaintenanceTimeProofSource() {
            @Override
            public Mono<MaintenanceTimeProof> prove(
                    MaintenanceTimeChallenge challenge) {
                return Flux.merge(
                                Mono.fromCallable(() -> sign(B, challenge, materials)),
                                Mono.fromCallable(() -> sign(C, challenge, materials)))
                        .collectList()
                        .flatMap(list -> Mono.just(new MaintenanceTimeProof(challenge, list)));
            }

            @Override
            public Mono<MaintenanceTimeProofV2> proveV2(
                    MaintenanceTimeChallengeV2 challenge) {
                return Flux.merge(
                                Mono.fromCallable(() -> sign(B, challenge, materials)),
                                Mono.fromCallable(() -> sign(C, challenge, materials)))
                        .collectList()
                        .flatMap(list -> Mono.just(new MaintenanceTimeProofV2(challenge, list)));
            }
        };
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            MaintenanceTimeChallenge challenge,
            Map<NodeIdentity, TestCertificateAuthority.Material> materials) {
        TestCertificateAuthority.Material material = materials.get(identity);
        return new X509MaintenanceTimeAttestationSigner(
                identity, material.certificate(), material.key(),
                Clock.fixed(Clock.systemUTC().instant(), ZoneOffset.UTC))
                .attest(challenge);
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            MaintenanceTimeChallengeV2 challenge,
            Map<NodeIdentity, TestCertificateAuthority.Material> materials) {
        TestCertificateAuthority.Material material = materials.get(identity);
        return new X509MaintenanceTimeAttestationSigner(
                identity, material.certificate(), material.key(),
                Clock.fixed(Clock.systemUTC().instant(), ZoneOffset.UTC))
                .attest(challenge);
    }

    private MembershipSnapshot membership() {
        return new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", 20801),
                new ClusterMember("B", B, "127.0.0.1", 20802),
                new ClusterMember("C", C, "127.0.0.1", 20803)),
                "topology-multipart-expiry-page-1", "policy-multipart-expiry-page-1");
    }

    private Map<NodeIdentity, Path> roots(String child) {
        return Map.of(
                A, ROOT.resolve("node-a").resolve(child),
                B, ROOT.resolve("node-b").resolve(child),
                C, ROOT.resolve("node-c").resolve(child));
    }

    private static RatisTlsConfig tls(
            TestCertificateAuthority.Material material, NodeIdentity identity) {
        return new RatisTlsConfig(material.certificate(), material.key(),
                material.ca(), identity, Set.of(A, B, C));
    }

    private NodeIdentity awaitAnyLeader() throws Exception {
        for (int index = 0; index < 200; index++) {
            var observed = cluster.leaderIdentity();
            if (observed.isPresent()) {
                return observed.orElseThrow();
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Ratis leader did not become ready");
    }

    private void awaitLeader(NodeIdentity expected) throws Exception {
        for (int index = 0; index < 200; index++) {
            if (cluster.leaderIdentity().filter(expected::equals).isPresent()) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Ratis leader did not become " + expected);
    }

    private static String required(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
