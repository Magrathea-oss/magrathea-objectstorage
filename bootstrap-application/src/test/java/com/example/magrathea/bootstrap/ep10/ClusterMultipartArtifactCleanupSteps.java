package com.example.magrathea.bootstrap.ep10;

import com.example.magrathea.bootstrap.ClusterMultipartArtifactCleanupTask;
import com.example.magrathea.bootstrap.FileMultipartArtifactCleanupCheckpointStore;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.MultipartPartPage;
import com.example.magrathea.storageengine.cluster.application.MultipartPartPageQuery;
import com.example.magrathea.storageengine.cluster.application.MultipartStateProposal;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectDeleteProposal;
import com.example.magrathea.storageengine.cluster.application.ObjectDeletionTombstone;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import reactor.core.Disposable;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Component-spec glue for restart-safe exact local multipart artifact retirement. */
public final class ClusterMultipartArtifactCleanupSteps {

    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final Path ROOT = Path.of("target/ep10/multipart-artifact-cleanup-checkpoint");
    private static final String BUCKET = "ep10-multipart-cleanup-cursor-057";
    private static final String UPLOAD = "upload-cleanup-cursor-057";
    private static final String OBJECT_KEY = "exports/2026/checkpoint-evidence.bin";
    private static final String TOPOLOGY = "topology-multipart-cleanup-cursor-057";
    private static final String POLICY = "policy-multipart-cleanup-cursor-057";
    private static final Duration WAIT = Duration.ofSeconds(15);

    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort controlPlane;
    private FileLocalArtifactStore fileArtifacts;
    private LocalArtifactPort injectedArtifacts;
    private FileMultipartArtifactCleanupCheckpointStore checkpointStore;
    private ClusterMultipartArtifactCleanupTask task;
    private final AtomicReference<String> failingArtifactId = new AtomicReference<>();
    private final AtomicReference<String> unconfirmedDirectorySyncArtifactId = new AtomicReference<>();
    private final AtomicReference<String> blockedReceiptArtifactId = new AtomicReference<>();
    private final AtomicReference<CountDownLatch> physicalUnlinkCompleted = new AtomicReference<>();
    private final AtomicReference<CountDownLatch> releaseDeletionReceipt = new AtomicReference<>();
    private final AtomicReference<Disposable> activeSubscription = new AtomicReference<>();
    private final AtomicReference<String> lastDeleteArtifactId = new AtomicReference<>();
    private final AtomicReference<LocalArtifactPort.CleanupDeleteResult> lastDeleteResult =
            new AtomicReference<>();
    private final AtomicReference<MultipartPartPageQuery> lastPartQuery = new AtomicReference<>();
    private final AtomicReference<MultipartPartPage> lastPartResponse = new AtomicReference<>();
    private final java.util.List<String> queryTrace = new java.util.concurrent.CopyOnWriteArrayList<>();
    private final java.util.Map<Integer, Artifact> parts = new java.util.LinkedHashMap<>();
    private final java.util.Map<Integer, ObjectDeletionTombstone> tombstones =
            new java.util.LinkedHashMap<>();
    private Artifact unrelatedArtifact;
    private ClusterMultipartArtifactCleanupTask.Page firstPage;
    private ClusterMultipartArtifactCleanupTask.Page failedPage;
    private ClusterMultipartArtifactCleanupTask.Page retryPage;

    @Before
    public void reset() throws IOException {
        closeCluster();
        deleteRoot();
        parts.clear();
        tombstones.clear();
        failingArtifactId.set(null);
        unconfirmedDirectorySyncArtifactId.set(null);
        blockedReceiptArtifactId.set(null);
        physicalUnlinkCompleted.set(null);
        releaseDeletionReceipt.set(null);
        activeSubscription.set(null);
        lastDeleteArtifactId.set(null);
        lastDeleteResult.set(null);
        lastPartQuery.set(null);
        lastPartResponse.set(null);
        queryTrace.clear();
        fileArtifacts = null;
        injectedArtifacts = null;
        checkpointStore = null;
        task = null;
        unrelatedArtifact = null;
        firstPage = null;
        failedPage = null;
        retryPage = null;
    }

    @After
    public void close() throws IOException {
        Disposable subscription = activeSubscription.getAndSet(null);
        if (subscription != null) subscription.dispose();
        CountDownLatch release = releaseDeletionReceipt.get();
        if (release != null) release.countDown();
        closeCluster();
    }

    @Given("validation mode {string} is selected for the node-local artifact-cleanup continuation ability under requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        require(mode.contains("real three-voter Ratis multipart terminal state")
                        && mode.contains("exact object tombstones")
                        && mode.contains("node-local durable artifact files")
                        && mode.contains("persistent continuation checkpoint")
                        && (mode.contains("failure-injected retirement")
                                || mode.contains("cancellation after unlink before receipt"))
                        && mode.contains("filesystem inspection"),
                "validation mode must bind real consensus, exact tombstones, local files, checkpointing, failure injection, and inspection");
        require("REQ-CLUSTER-057".equals(requirement),
                "node-local multipart cleanup continuation belongs to REQ-CLUSTER-057");
    }

    @Given("node A's persistent object root contains exact part-1 and part-2 artifacts for consensus-aborted upload {string}")
    public void prepareAbortedUpload(String uploadId) throws Exception {
        require(UPLOAD.equals(uploadId), "the fixture upload ID must be stable and explicit");
        startCluster();
        Files.createDirectories(ROOT.resolve("node-a/runtime"));
        fileArtifacts = new FileLocalArtifactStore(
                ROOT.resolve("node-a/objects"), ROOT.resolve("node-a/temporary"), A);
        injectedArtifacts = failureInjecting(fileArtifacts);
        checkpointStore = checkpointStore();
        controlPlane.createBucket(BUCKET).block(WAIT);

        Instant activity = Instant.now().minusSeconds(3600);
        for (int partNumber = 1; partNumber <= 2; partNumber++) {
            byte[] payload = ("multipart-cleanup-cursor-057-part-" + partNumber)
                    .getBytes(StandardCharsets.UTF_8);
            String artifactId = "artifact-cleanup-cursor-057-part-" + partNumber;
            Artifact artifact = publishLocalArtifact(artifactId, payload, partNumber);
            parts.put(partNumber, artifact);
            publishPartReference(artifact, partNumber);
        }
        byte[] unrelated = "not-authorized-for-multipart-retirement"
                .getBytes(StandardCharsets.UTF_8);
        unrelatedArtifact = publishLocalArtifact(
                "artifact-cleanup-cursor-057-unrelated", unrelated, 99);

        ClusterMultipartUploadState initial = state(activity, List.of(), false, 1);
        ClusterMultipartUploadState initiated = controlPlane.saveMultipart(
                new MultipartStateProposal(0, "cleanup-cursor-init-057", initial)).block(WAIT);
        require(initiated != null && initiated.active() && initiated.revision() == 1,
                "multipart upload was not committed at revision 1");
        List<ClusterMultipartPart> committedParts = parts.values().stream()
                .map(artifact -> new ClusterMultipartPart(artifact.partNumber(),
                        artifact.etag(), artifact.payload().length, activity))
                .toList();
        ClusterMultipartUploadState withParts = state(activity, committedParts, false, 2);
        ClusterMultipartUploadState committed = controlPlane.saveMultipart(
                new MultipartStateProposal(1, "cleanup-cursor-parts-057", withParts)).block(WAIT);
        require(committed != null && committed.active() && committed.revision() == 2
                        && committed.parts().size() == 2,
                "two committed multipart part records were not installed");
        ClusterMultipartUploadState aborted = state(activity, committedParts, true, 3);
        ClusterMultipartUploadState terminal = controlPlane.saveMultipart(
                new MultipartStateProposal(2, "cleanup-cursor-abort-057", aborted)).block(WAIT);
        require(terminal != null && terminal.aborted() && terminal.revision() == 3,
                "multipart upload was not consensus-aborted before reference retirement");
        task = newTask();
    }

    @Given("committed tombstones bind both internal multipart part keys to their exact artifact identities, lengths, and SHA-256 values")
    public void commitExactPartTombstones() {
        for (int partNumber = 1; partNumber <= 2; partNumber++) {
            Artifact artifact = parts.get(partNumber);
            String key = partKey(partNumber);
            ObjectDeletionTombstone tombstone = controlPlane.deleteObject(
                    new ObjectDeleteProposal(BUCKET, key, 1,
                            "cleanup-cursor-delete-057-part-" + partNumber, Instant.now()))
                    .block(WAIT);
            require(tombstone != null
                            && tombstone.deletedArtifactId().equals(artifact.artifactId())
                            && tombstone.deletedLength() == artifact.payload().length
                            && tombstone.deletedSha256().equals(artifact.sha256()),
                    "consensus tombstone must bind exact part " + partNumber + " identity and bytes");
            tombstones.put(partNumber, tombstone);
        }
    }

    @When("node A's artifact cleanup task processes one bounded page with a maximum of one confirmed deletion")
    public void runFirstBoundedPage() {
        firstPage = task.runPage(16, 1, Instant.now().plusSeconds(30), () -> false).block(WAIT);
        require(firstPage != null, "first bounded cleanup page did not complete");
    }

    @Then("part 1 is absent, part 2 remains byte-exact, the page reports one confirmed unlink, and its continuation is durably checkpointed after part 1")
    public void firstPageCheckpointed() throws Exception {
        require(!fileArtifacts.publishedExists(parts.get(1).artifactId()),
                "part 1 local artifact must be physically absent");
        require(fileArtifacts.probePublished(parts.get(2).artifactId(),
                        parts.get(2).payload().length, parts.get(2).sha256()).exact(),
                "part 2 must remain byte-exact after the first bounded page");
        require(firstPage.deletedArtifacts() == 1 && firstPage.alreadyMissing() == 0
                        && firstPage.incomplete()
                        && "DELETION_LIMIT".equals(firstPage.stopReason()),
                "first page must report exactly one confirmed unlink and stop at the deletion limit");
        var cursor = checkpointStore.load().orElseThrow(
                () -> new AssertionError("durable cleanup continuation was not written"));
        require(cursor.uploadCursor() == null && UPLOAD.equals(cursor.partUploadId())
                        && cursor.afterPartNumber() == 1,
                "checkpoint must resume strictly after part 1");
        require(task.status().continuationPresent(),
                "cleanup status must report a persisted continuation");
    }

    @When("the task closes and a new task opens with the same node UUID, control-plane state, persistent object root, and runtime root")
    public void reconstructTask() {
        task = null;
        task = newTask();
    }

    @Then("the task restores the committed continuation without exposing upload identifiers or payload metadata in sanitized status")
    public void continuationIsRestoredWithoutDisclosure() {
        require(task.status().continuationRestored()
                        && task.status().continuationPresent(),
                "new task must restore its node-local durable continuation");
        String sanitized = task.status().toString();
        require(!sanitized.contains(UPLOAD)
                        && parts.values().stream().noneMatch(
                                artifact -> sanitized.contains(artifact.artifactId())
                                        || sanitized.contains(artifact.sha256())),
                "cleanup status must not expose upload identifiers or artifact metadata");
    }

    @Given("an injected local artifact port will report part {int} unlinked with parent-directory sync unconfirmed once")
    public void injectUnconfirmedDirectorySync(Integer partNumber) {
        require(partNumber != null && partNumber == 2,
                "the directory-sync uncertainty fixture is bound to part 2");
        unconfirmedDirectorySyncArtifactId.set(parts.get(partNumber).artifactId());
    }

    @When("node A's cleanup page processes the pending part-{int} tombstone")
    public void processPendingPartTombstone(Integer partNumber) {
        require(partNumber != null && partNumber == 2,
                "the pending directory-sync uncertainty is bound to part 2");
        lastDeleteArtifactId.set(null);
        lastDeleteResult.set(null);
        failedPage = task.runPage(16, 1, Instant.now().plusSeconds(30), () -> false).block(WAIT);
        require(failedPage != null, "directory-sync failure page did not complete");
    }

    @When("directory syncing recovers and a new task resumes from the same node and runtime roots")
    public void retryAfterDirectorySyncRecovers() {
        unconfirmedDirectorySyncArtifactId.set(null);
        lastDeleteResult.set(null);
        task = newTask();
        retryPage = task.runPage(16, 1, Instant.now().plusSeconds(30), () -> false).block(WAIT);
        require(retryPage != null, "directory-sync retry page did not complete");
    }

    @Then("the page reports one confirmed unlink and one directory-sync failure, stops the page, and retains continuation after part 1")
    public void directorySyncFailureChargesUnlinkAndRetainsCursor() throws IOException {
        require(failedPage.deletedArtifacts() == 1 && failedPage.failed() == 1
                        && failedPage.alreadyMissing() == 0 && failedPage.incomplete()
                        && "RECLAIM_FAILURE".equals(failedPage.stopReason())
                        && "DIRECTORY_SYNC_FAILURE".equals(failedPage.failureCategory()),
                "post-unlink directory-sync failure must charge the unlink and stop: " + failedPage
                        + ", artifact=" + lastDeleteArtifactId.get()
                        + ", outcome=" + lastDeleteResult.get()
                        + ", pendingFsync=" + unconfirmedDirectorySyncArtifactId.get()
                        + ", query=" + lastPartQuery.get()
                        + ", trace=" + queryTrace);
        var cursor = checkpointStore.load().orElseThrow(
                () -> new AssertionError("uncertain directory-sync deletion lost its retry cursor"));
        require(UPLOAD.equals(cursor.partUploadId()) && cursor.afterPartNumber() == 1,
                "unconfirmed directory sync must retain the cursor before part 2");
    }

    @Then("filesystem inspection finds part 2 currently absent while the durable checkpoint still points before part 2")
    public void inspectAbsentPartWithRetainedCursor() throws IOException {
        require(!fileArtifacts.publishedExists(parts.get(2).artifactId()),
                "part 2 unlink must be visible while directory durability is uncertain");
        var cursor = checkpointStore.load().orElseThrow(
                () -> new AssertionError("uncertain unlink must retain its durable cursor"));
        require(UPLOAD.equals(cursor.partUploadId()) && cursor.afterPartNumber() == 1,
                "persisted cursor must still precede the uncertain part-2 retirement");
    }

    @Then("part 2 is confirmed already missing with a successful parent-directory sync and zero additional deletion charge")
    public void retryConfirmsMissingAfterDirectorySync() throws IOException {
        require(retryPage.alreadyMissing() == 1 && retryPage.deletedArtifacts() == 0
                        && retryPage.failed() == 0 && !retryPage.incomplete()
                        && "NONE".equals(retryPage.stopReason()),
                "retry must sync and confirm absence without charging another unlink: " + retryPage);
        LocalArtifactPort.CleanupDeleteResult deletion = lastDeleteResult.get();
        require(deletion != null && deletion.alreadyMissing()
                        && deletion.parentDirectorySyncConfirmed(),
                "missing-file retry must confirm parent-directory sync before cursor advancement");
    }

    @Then("the terminal continuation checkpoint is durably cleared without changing consensus abort authority or tombstones")
    public void directorySyncRetryClearsCursorAndPreservesAuthority() throws Exception {
        require(checkpointStore.load().isEmpty() && !task.status().continuationPresent(),
                "durably synced absence must allow terminal continuation removal");
        restartPreservesAuthorityAndUnrelatedArtifacts();
    }

    @When("the reconstructed task's next bounded page encounters an injected part-{int} storage I\\/O error before confirmed unlink")
    public void injectPartFailureAndRunPage(Integer partNumber) {
        require(partNumber != null && partNumber == 2,
                "the fixture injects failure only for part 2");
        failingArtifactId.set(parts.get(partNumber).artifactId());
        failedPage = task.runPage(16, 1, Instant.now().plusSeconds(30), () -> false).block(WAIT);
        require(failedPage != null, "failure-injected page did not complete");
    }

    @Then("the page reports one failure, zero confirmed deletions, and continuation remains after part 1")
    public void failureLeavesCursorAndArtifact() throws Exception {
        require(failedPage.failed() == 1 && failedPage.deletedArtifacts() == 0
                        && failedPage.alreadyMissing() == 0 && failedPage.incomplete()
                        && "RECLAIM_FAILURE".equals(failedPage.stopReason())
                        && "ARTIFACT_RETIREMENT_FAILURE".equals(failedPage.failureCategory()),
                "failed local retirement must not be charged as a confirmed deletion: page="
                        + failedPage + ", pendingFailure=" + failingArtifactId.get()
                        + ", lastDelete=" + lastDeleteArtifactId.get()
                        + ", status=" + task.status());
        require(fileArtifacts.probePublished(parts.get(2).artifactId(),
                        parts.get(2).payload().length, parts.get(2).sha256()).exact(),
                "failed part-2 artifact must remain byte-exact");
        var cursor = checkpointStore.load().orElseThrow(
                () -> new AssertionError("failed part must retain its retry checkpoint"));
        require(UPLOAD.equals(cursor.partUploadId()) && cursor.afterPartNumber() == 1,
                "failure must not advance the continuation past part 1");
    }

    @When("the storage I\\/O failure is removed, another task is reconstructed from the same roots, and its bounded page resumes after part {int} to retire part {int} using its exact tombstone")
    public void retryAfterTaskReconstruction(Integer afterPart, Integer partNumber) {
        require(afterPart != null && afterPart == 1 && partNumber != null && partNumber == 2,
                "retry must continue strictly after part 1 and process part 2");
        failingArtifactId.set(null);
        task = null;
        task = newTask();
        try {
            var checkpoint = checkpointStore.load().orElseThrow(
                    () -> new AssertionError("retry checkpoint is missing before reconstruction"));
            require(UPLOAD.equals(checkpoint.partUploadId())
                            && checkpoint.afterPartNumber() == 1
                            && task.status().continuationRestored(),
                    "retry task must start from the persisted part-1 continuation");
        } catch (IOException failure) {
            throw new AssertionError("could not read retry checkpoint", failure);
        }
        lastPartQuery.set(null);
        lastPartResponse.set(null);
        queryTrace.clear();
        retryPage = task.runPage(16, 1, Instant.now().plusSeconds(30), () -> false).block(WAIT);
        require(retryPage != null, "retry page did not complete");
    }

    @When("node A's cleanup page confirms part 1, unlinks part 2, and blocks its local deletion receipt before the page subscriber cancels")
    public void cancelAfterUnlinkBeforeReceipt() throws Exception {
        blockedReceiptArtifactId.set(parts.get(2).artifactId());
        CountDownLatch unlinked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        physicalUnlinkCompleted.set(unlinked);
        releaseDeletionReceipt.set(release);
        Disposable subscription = task.runPage(
                16, 2, Instant.now().plusSeconds(30), () -> false).subscribe();
        activeSubscription.set(subscription);
        require(unlinked.await(WAIT.toMillis(), TimeUnit.MILLISECONDS),
                "part 2 physical unlink did not reach the blocked receipt boundary");
        require(!fileArtifacts.publishedExists(parts.get(2).artifactId()),
                "part 2 must be physically absent before its receipt is released");
        subscription.dispose();
        require(!task.status().pageActive(),
                "cancelled cleanup page must release its active-page state");
        release.countDown();
    }

    @Then("the cancelled page reports only the one confirmed part-1 unlink, no unconfirmed part-2 success, and the continuation remains after part 1")
    public void cancelledPageDoesNotOverreport() throws Exception {
        var page = task.status().lastPage();
        require(page.cancelled() && page.incomplete()
                        && "CANCELLED".equals(page.stopReason())
                        && page.deletedArtifacts() == 1 && page.alreadyMissing() == 0
                        && page.failed() == 0,
                "cancelled page must report only its confirmed part-1 unlink: " + page);
        var checkpoint = checkpointStore.load().orElseThrow(
                () -> new AssertionError("cancellation must retain the last durable continuation"));
        require(UPLOAD.equals(checkpoint.partUploadId()) && checkpoint.afterPartNumber() == 1,
                "unconfirmed part-2 receipt must not advance the durable cursor");
    }

    @Then("filesystem inspection finds both exact tombstoned part artifacts absent while the unrelated artifact remains present")
    public void cancelledUnlinkFilesAndSentinel() {
        require(!fileArtifacts.publishedExists(parts.get(1).artifactId())
                        && !fileArtifacts.publishedExists(parts.get(2).artifactId())
                        && fileArtifacts.publishedExists(unrelatedArtifact.artifactId()),
                "cancellation boundary must leave both tombstoned parts absent and preserve the sentinel");
    }

    @When("node A releases the blocked receipt and a new task resumes from the same node and runtime roots")
    public void resumeAfterCancelledReceipt() {
        CountDownLatch release = releaseDeletionReceipt.get();
        if (release != null) release.countDown();
        blockedReceiptArtifactId.set(null);
        activeSubscription.set(null);
        task = newTask();
        retryPage = task.runPage(16, 1, Instant.now().plusSeconds(30), () -> false).block(WAIT);
        require(retryPage != null, "restart after cancelled receipt did not finish");
    }

    @Then("part 2 is recognized as already missing with zero new deletion charge, the continuation is durably cleared, and consensus authority and tombstones are unchanged")
    public void cancelledReceiptRetryIsIdempotent() throws Exception {
        require(retryPage.alreadyMissing() == 1 && retryPage.deletedArtifacts() == 0
                        && retryPage.failed() == 0 && !retryPage.incomplete()
                        && "NONE".equals(retryPage.stopReason()),
                "restart must count the unreceipted unlink only as already missing: " + retryPage);
        require(checkpointStore.load().isEmpty() && !task.status().continuationPresent(),
                "restart must durably clear the completed continuation");
        restartPreservesAuthorityAndUnrelatedArtifacts();
    }

    @Then("part 2 is absent with exact-byte inspection, no already-missing result was charged for part 1, and the terminal continuation checkpoint is durably cleared")
    public void retryCompletesAndClearsCheckpoint() throws Exception {
        require(!fileArtifacts.publishedExists(parts.get(2).artifactId()),
                "part 2 local artifact must be absent after retry");
        require(retryPage.deletedArtifacts() == 1 && retryPage.alreadyMissing() == 0
                        && retryPage.failed() == 0 && !retryPage.incomplete()
                        && "NONE".equals(retryPage.stopReason()),
                "retry must delete part 2 without replaying part 1 or reporting a failure: page="
                        + retryPage + ", query=" + lastPartQuery.get()
                        + ", response=" + lastPartResponse.get()
                        + ", trace=" + queryTrace
                        + ", status=" + task.status());
        require(checkpointStore.load().isEmpty() && !task.status().continuationPresent(),
                "terminal page must durably clear the continuation checkpoint");
        require(fileArtifacts.publishedExists(unrelatedArtifact.artifactId()),
                "artifact without an exact committed tombstone must remain untouched");
        ClusterMultipartUploadState terminal = controlPlane.multipart(UPLOAD).block(WAIT);
        require(terminal != null && terminal.aborted() && terminal.revision() == 3,
                "cleanup must not alter consensus-aborted multipart authority");
        for (int partNumber = 1; partNumber <= 2; partNumber++) {
            require(tombstones.get(partNumber).equals(
                            controlPlane.objectTombstone(BUCKET, partKey(partNumber)).block(WAIT)),
                    "cleanup must preserve the exact consensus tombstone for part " + partNumber);
        }
    }

    @Then("neither task reconstruction nor page continuation changes consensus abort authority, tombstones, or unrelated artifacts")
    public void restartPreservesAuthorityAndUnrelatedArtifacts() {
        ClusterMultipartUploadState terminal = controlPlane.multipart(UPLOAD).block(WAIT);
        require(terminal != null && terminal.aborted() && terminal.revision() == 3,
                "task reconstruction must not change consensus abort authority");
        require(fileArtifacts.publishedExists(unrelatedArtifact.artifactId()),
                "page continuation must not delete an unrelated artifact");
        for (int partNumber = 1; partNumber <= 2; partNumber++) {
            require(tombstones.get(partNumber).equals(
                            controlPlane.objectTombstone(BUCKET, partKey(partNumber)).block(WAIT)),
                    "task reconstruction must not change the tombstone for part " + partNumber);
        }
    }

    private ClusterMultipartArtifactCleanupTask newTask() {
        ClusterControlPlanePort observedControlPlane = (ClusterControlPlanePort)
                Proxy.newProxyInstance(ClusterControlPlanePort.class.getClassLoader(),
                        new Class<?>[] {ClusterControlPlanePort.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("multipartUploadPage")) {
                                queryTrace.add("upload:" + arguments[0]);
                            }
                            if (method.getName().equals("multipartSummary")) {
                                queryTrace.add("summary:" + arguments[0]);
                            }
                            if (method.getName().equals("multipartPartPage")) {
                                lastPartQuery.set((MultipartPartPageQuery) arguments[0]);
                                queryTrace.add("parts:" + arguments[0]);
                                try {
                                    @SuppressWarnings("unchecked")
                                    var response = (reactor.core.publisher.Mono<MultipartPartPage>)
                                            method.invoke(controlPlane, arguments);
                                    return response.doOnNext(lastPartResponse::set);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            }
                            try {
                                return method.invoke(controlPlane, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
        return new ClusterMultipartArtifactCleanupTask(
                observedControlPlane, injectedArtifacts, checkpointStore);
    }

    private ClusterMultipartUploadState state(
            Instant activity, List<ClusterMultipartPart> committedParts,
            boolean aborted, long revision) {
        return new ClusterMultipartUploadState("aggregate-" + UPLOAD,
                BUCKET, BUCKET, OBJECT_KEY, UPLOAD, activity,
                committedParts, false, aborted, revision);
    }

    private Artifact publishLocalArtifact(String artifactId, byte[] payload, int partNumber)
            throws Exception {
        byte[] digest = sha256(payload);
        String sha = HexFormat.of().formatHex(digest);
        String operation = "cleanup-cursor-seed-" + partNumber + "-" + artifactId;
        TransferRequest request = new TransferRequest(operation, artifactId, A,
                payload.length, digest, TOPOLOGY, POLICY, Duration.ofSeconds(20));
        try (LocalArtifactPort.Sink sink = fileArtifacts.beginUnpublished(request)) {
            sink.accept(0, ByteBuffer.wrap(payload));
            var result = sink.publish();
            require(result.durableLength() == payload.length
                            && MessageDigest.isEqual(result.durableSha256(), digest),
                    "local artifact fixture was not durably published exactly");
        }
        return new Artifact(partNumber, artifactId, payload, sha,
                "etag-cleanup-cursor-" + partNumber);
    }

    private void publishPartReference(Artifact artifact, int partNumber) {
        String key = partKey(partNumber);
        String operation = "cleanup-cursor-publish-057-part-" + partNumber;
        List<ReplicaAcknowledgement> acknowledgements = List.of(A, B, C).stream()
                .map(node -> new ReplicaAcknowledgement(operation,
                        artifact.artifactId(), node, artifact.payload().length,
                        artifact.sha256(), TOPOLOGY, POLICY, true))
                .toList();
        var reference = controlPlane.compareAndPublish(new PublicationProposal(
                BUCKET, key, 0, operation, artifact.artifactId(),
                artifact.payload().length, artifact.sha256(), TOPOLOGY, POLICY,
                Set.of(A, B, C), acknowledgements)).block(WAIT);
        require(reference != null && reference.generation() == 1,
                "part reference was not committed at generation 1");
    }

    private LocalArtifactPort failureInjecting(FileLocalArtifactStore delegate) {
        return (LocalArtifactPort) Proxy.newProxyInstance(
                LocalArtifactPort.class.getClassLoader(),
                new Class<?>[] {LocalArtifactPort.class},
                (proxy, method, arguments) -> {
                    ObjectDeletionTombstone deletionTombstone = null;
                    if (method.getName().equals("deleteRetiredObject")
                            && arguments != null && arguments.length == 1) {
                        deletionTombstone = (ObjectDeletionTombstone) arguments[0];
                        lastDeleteArtifactId.set(deletionTombstone.deletedArtifactId());
                        String expectedFailure = failingArtifactId.get();
                        if (expectedFailure != null
                                && expectedFailure.equals(deletionTombstone.deletedArtifactId())
                                && failingArtifactId.compareAndSet(expectedFailure, null)) {
                            throw new IOException("injected admitted multipart artifact unlink failure");
                        }
                    }
                    Object result;
                    try {
                        result = method.invoke(delegate, arguments);
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                    if (deletionTombstone != null
                            && result instanceof LocalArtifactPort.CleanupDeleteResult deletion) {
                        String uncertainArtifact = unconfirmedDirectorySyncArtifactId.get();
                        if (!deletion.alreadyMissing() && uncertainArtifact != null
                                && uncertainArtifact.equals(deletionTombstone.deletedArtifactId())
                                && unconfirmedDirectorySyncArtifactId.compareAndSet(
                                        uncertainArtifact, null)) {
                            result = new LocalArtifactPort.CleanupDeleteResult(
                                    false, deletion.deletedLength(), deletion.deletedSha256(), false);
                        }
                        lastDeleteResult.set((LocalArtifactPort.CleanupDeleteResult) result);
                    }
                    if (deletionTombstone != null) {
                        String blockedArtifact = blockedReceiptArtifactId.get();
                        if (blockedArtifact != null
                                && blockedArtifact.equals(deletionTombstone.deletedArtifactId())
                                && blockedReceiptArtifactId.compareAndSet(blockedArtifact, null)) {
                            CountDownLatch unlinked = physicalUnlinkCompleted.get();
                            if (unlinked != null) unlinked.countDown();
                            CountDownLatch release = releaseDeletionReceipt.get();
                            if (release != null
                                    && !release.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                                throw new IOException("timed out waiting to release the local deletion receipt");
                            }
                        }
                    }
                    return result;
                });
    }

    private FileMultipartArtifactCleanupCheckpointStore checkpointStore() {
        return new FileMultipartArtifactCleanupCheckpointStore(
                ROOT.resolve("node-a/runtime/multipart-artifact-cleanup-v1.cursor"), A.value());
    }

    private void startCluster() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        TestCertificateAuthority.Material materialA = authority.create("A", A);
        TestCertificateAuthority.Material materialB = authority.create("B", B);
        TestCertificateAuthority.Material materialC = authority.create("C", C);
        Map<NodeIdentity, TestCertificateAuthority.Material> materials = Map.of(
                A, materialA, B, materialB, C, materialC);
        Map<NodeIdentity, RatisTlsConfig> tls = Map.of(
                A, tls(materialA, A), B, tls(materialB, B), C, tls(materialC, C));
        cluster = new FixedThreeNodeRatisCluster(
                membership(), roots("identity"), roots("ratis"), tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(WAIT);
        NodeIdentity electedLeader = awaitAnyLeader();
        if (!electedLeader.equals(A)) {
            cluster.transferLeadership(electedLeader, A);
            awaitLeader(A);
        }
        controlPlane = cluster.controlPlane();
    }

    private MembershipSnapshot membership() {
        return new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", 20821),
                new ClusterMember("B", B, "127.0.0.1", 20822),
                new ClusterMember("C", C, "127.0.0.1", 20823)),
                TOPOLOGY, POLICY);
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
            if (observed.isPresent()) return observed.orElseThrow();
            Thread.sleep(50);
        }
        throw new AssertionError("Ratis leader did not become ready");
    }

    private void awaitLeader(NodeIdentity expected) throws Exception {
        for (int index = 0; index < 200; index++) {
            if (cluster.leaderIdentity().filter(expected::equals).isPresent()) return;
            Thread.sleep(50);
        }
        throw new AssertionError("Ratis leader did not become " + expected);
    }

    private void closeCluster() {
        if (cluster != null) {
            cluster.close();
            cluster = null;
        }
    }

    private static void deleteRoot() throws IOException {
        if (!Files.exists(ROOT)) return;
        try (var paths = Files.walk(ROOT)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static String partKey(int partNumber) {
        return ".magrathea-internal/multipart/" + UPLOAD + "/part-" + partNumber;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private record Artifact(
            int partNumber, String artifactId, byte[] payload, String sha256, String etag) { }
}
