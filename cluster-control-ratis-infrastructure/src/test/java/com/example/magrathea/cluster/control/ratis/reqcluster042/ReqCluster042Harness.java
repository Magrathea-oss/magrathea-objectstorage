package com.example.magrathea.cluster.control.ratis.reqcluster042;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferFaultPlan;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferLimits;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.storageengine.cluster.application.BucketNamespace;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferError;
import com.example.magrathea.storageengine.cluster.application.TransferException;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/** Scenario-owned real Ratis, filesystem, grpc-java mTLS, coordinator, and receiver seam harness. */
final class ReqCluster042Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final int LENGTH = 1_048_593;
    static final int FRAME = 65_536;
    static final int FRAME_COUNT = 17;
    static final long SELECTED_OFFSET = 65_536;
    static final String SHA = "198fe22858bf90dd34cba065bf3e3d4680918f930e94ce51807b9b3055f2eb1e";
    static final String TOPOLOGY = "topology-1";
    static final String POLICY = "policy-1";
    static final Path ROOT = Path.of("target/ep10/three-node");
    static final Path PKI = Path.of("target/ep10/pki");
    static final Path FIXTURE = Path.of("target/ep10/fixtures/replica-fault-one-mib-plus-tail.bin");
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);
    private static final Duration ONE_HUNDRED_MILLIS = Duration.ofMillis(100);
    private static final ReplicaTransferLimits LIMITS = new ReplicaTransferLimits(
            1, 1, FRAME, 1_048_576, 1, FIVE_SECONDS, FIVE_SECONDS);

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801, "127.0.0.1", 19901, "rack-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802, "127.0.0.1", 19902, "rack-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803, "127.0.0.1", 19903, "rack-c")),
            TOPOLOGY, POLICY);
    private final Map<NodeIdentity, TestCertificateAuthority.Material> materials = new LinkedHashMap<>();
    private final Map<NodeIdentity, RatisTlsConfig> ratisTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, ReplicaTlsConfig> replicaTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, FileLocalArtifactStore> files = new LinkedHashMap<>();
    private final Map<NodeIdentity, ObservedStore> stores = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaServer> servers = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaClient> clients = new LinkedHashMap<>();
    private final Map<NodeIdentity, ReplicaTransferMetrics> metrics = new LinkedHashMap<>();
    private final Map<NodeIdentity, MutableDeliveryPlan> plans = new LinkedHashMap<>();
    private final Counters counters = new Counters();

    private FixedThreeNodeRatisCluster ratis;
    private ObservedControl control;
    private byte[] fixture;
    private String operation;
    private String artifact;
    private String bucket;
    private String key;
    private Duration directDeadline = FIVE_SECONDS;
    private TransferResult directResult;
    private Throwable directFailure;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private ObjectReferenceGeneration readback;
    private Throwable publicationFailure;
    private Set<NodeIdentity> accepted = Set.of();
    private Set<NodeIdentity> rejected = Set.of();
    private boolean replayVerified;

    void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        counters.clear();
        materials.clear();
        ratisTls.clear();
        replicaTls.clear();
        files.clear();
        stores.clear();
        servers.clear();
        clients.clear();
        metrics.clear();
        plans.clear();
        fixture = generatedFixture();
        Path fixturePath = resolve(FIXTURE);
        Files.createDirectories(fixturePath.getParent());
        Files.write(fixturePath, fixture);
        operation = null;
        artifact = null;
        bucket = "ep10-receiver-delivery";
        key = null;
        directDeadline = FIVE_SECONDS;
        directResult = null;
        directFailure = null;
        prepared = null;
        published = null;
        readback = null;
        publicationFailure = null;
        accepted = Set.of();
        rejected = Set.of();
        replayVerified = false;
        startRealCluster();
    }

    void assertValidationMode(String mode, String requirement) {
        require(mode.equals("real fixed A/B/C Ratis, real filesystem sinks, grpc-java UUID-bound mTLS, ClusterWriteCoordinator publication, deterministic receiver-delivery seam, manual-demand inspection, deadline control, payload-free counters, and committed-state inspection"),
                "unexpected validation mode");
        require(requirement.equals("REQ-CLUSTER-042"), "unexpected requirement");
    }

    void assertFixedConfiguration(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "unexpected fixed configuration source");
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "real three-voter Ratis is not active");
        require(servers.keySet().equals(Set.of(A, B, C)), "real replica-data servers are not active");
        require(await(control.membership()).equals(membership), "committed membership differs");
        for (NodeIdentity node : List.of(A, B, C)) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"), StandardCharsets.US_ASCII)
                    .trim().equals(node.toString()), "stable UUID file differs");
        }
    }

    void assertFixture(String path, int length, int prefixStart, int prefixEnd, int prefixLength,
                       int tailStart, int tailEnd, int shaBits, String sha) throws Exception {
        require(path.equals(FIXTURE.toString()) && length == LENGTH && prefixStart == 0
                        && prefixEnd == 255 && prefixLength == 1_048_576 && tailStart == 0
                        && tailEnd == 16 && shaBits == 256 && sha.equals(SHA),
                "fixture declaration differs");
        require(Files.size(resolve(FIXTURE)) == LENGTH && Arrays.equals(fixture, Files.readAllBytes(resolve(FIXTURE)))
                        && sha256(fixture).equals(SHA), "generated fixture differs");
    }

    void assertFrames(int completeFrames, int frameBytes, int tailBytes, int maximum) {
        require(completeFrames == 16 && frameBytes == FRAME && tailBytes == 17 && maximum == FRAME,
                "frame declaration differs");
    }

    void assertCoordinate(int occurrence, int index, int offset, int maximumFires) {
        require(occurrence == 2 && index == 2 && offset == SELECTED_OFFSET && maximumFires == 1,
                "receiver coordinate differs");
    }

    void assertManualDemandContract(int maximum) {
        require(maximum == 1 && LIMITS.inFlightFrames() == 1,
                "manual demand bound differs");
    }

    void assertPolicy(String topology, String policy, int n, int w) {
        require(topology.equals(TOPOLOGY) && policy.equals(POLICY) && n == 3 && w == 2,
                "policy or epoch differs");
    }

    void assertFiniteDefaultSeam() throws Exception {
        TransferRequest probe = new TransferRequest("default-probe", "default-probe-artifact", B,
                LENGTH, HexFormat.of().parseHex(SHA), TOPOLOGY, POLICY, FIVE_SECONDS);
        ReplicaTransferFaultPlan none = ReplicaTransferFaultPlan.none();
        long started = System.nanoTime();
        none.beforePayload(probe, SELECTED_OFFSET, FRAME);
        require(none.deliveredOffset(probe, SELECTED_OFFSET, FRAME) == SELECTED_OFFSET
                        && none.deliveryCount(probe, SELECTED_OFFSET, FRAME) == 1
                        && System.nanoTime() - started < ONE_HUNDRED_MILLIS.toNanos(),
                "production default receiver seam is not an exact finite no-op");
    }

    void assertCountersStartAtZero() {
        require(counters.allZero() && plans.values().stream().allMatch(MutableDeliveryPlan::allZero)
                        && stores.values().stream().allMatch(ObservedStore::allZero),
                "payload-free counters did not begin at zero");
    }

    void configureDefault(String operation, String artifact) throws Exception {
        configure(operation, artifact);
        require(plans.isEmpty(), "a receiver plan was unexpectedly installed");
    }

    void installDelay(String operation, NodeIdentity target, long millis) throws Exception {
        configure(operation, artifactFor(operation));
        install(target, MutableDeliveryPlan.delay(operation, target, Duration.ofMillis(millis), false));
    }

    void installDeadlineDelay(String operation, NodeIdentity target, long millis) throws Exception {
        configure(operation, artifactFor(operation));
        install(target, MutableDeliveryPlan.delay(operation, target, Duration.ofMillis(millis), true));
    }

    void installOffset(String operation, NodeIdentity target) throws Exception {
        configure(operation, artifactFor(operation));
        install(target, MutableDeliveryPlan.offset(operation, target, 131_072));
    }

    void installDuplicate(String operation, NodeIdentity target) throws Exception {
        configure(operation, artifactFor(operation));
        install(target, MutableDeliveryPlan.duplicate(operation, target));
    }

    void installDuplicates(String operation, String artifact, String targets) throws Exception {
        configure(operation, artifact);
        for (NodeIdentity target : parseNodes(targets)) {
            install(target, MutableDeliveryPlan.duplicate(operation, target));
        }
    }

    void setDirectDeadline(long amount, TimeUnit unit) {
        directDeadline = Duration.ofNanos(unit.toNanos(amount));
        require(!directDeadline.isZero() && directDeadline.compareTo(FIVE_SECONDS) <= 0,
                "direct deadline is outside the finite bound");
    }

    void warmReplicaChannel(NodeIdentity target) throws Exception {
        boolean serving = clients.get(target).health(FIVE_SECONDS).toCompletableFuture()
                .get(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS);
        require(serving, "UUID-bound mTLS replica health exchange did not reach " + target);
    }

    void runDefaultCoordinator() throws Exception {
        seedLocal();
        prepareCoordinator();
        publishCoordinator();
        readBack();
    }

    void runDirect(NodeIdentity target) throws Exception {
        seedLocal();
        directResult = null;
        directFailure = null;
        long started = System.nanoTime();
        try (LocalArtifactPort.Source source = stores.get(A).openPublished(artifact)) {
            directResult = clients.get(target).stage(request(target, directDeadline), source)
                    .toCompletableFuture().get(FIVE_SECONDS.toMillis() + 1_000, TimeUnit.MILLISECONDS);
            counters.acknowledged.incrementAndGet();
        } catch (ExecutionException failure) {
            directFailure = root(failure);
            if (io.grpc.Status.fromThrowable(failure).getCode() == io.grpc.Status.Code.DEADLINE_EXCEEDED) {
                counters.deadlineCancelled.incrementAndGet();
            }
        }
        counters.lastOperationNanos.set(System.nanoTime() - started);
    }

    void runCoordinatorTransfers() throws Exception {
        seedLocal();
        prepareCoordinator();
    }

    void publishCoordinator() throws Exception {
        publicationFailure = null;
        try {
            published = await(new ClusterWriteCoordinator(A, control, stores.get(A), transferPort(), FIVE_SECONDS)
                    .publish(prepared));
        } catch (ExecutionException failure) {
            publicationFailure = root(failure);
            if (publicationFailure instanceof ControlPlaneException controlFailure
                    && controlFailure.code() == ControlPlaneException.Code.INSUFFICIENT_DURABLE_ACKNOWLEDGEMENTS) {
                counters.belowW2.incrementAndGet();
            }
        }
    }

    void readBack() throws Exception {
        if (published != null) readback = await(control.objectReference(bucket, key));
    }

    void releaseLateCallback() throws Exception {
        MutableDeliveryPlan plan = plan(B);
        plan.releaseDelayedCallback();
        require(plan.awaitCallbackReturn(), "delayed receiver callback did not return within its finite bound");
        require(stores.get(B).awaitAbort(FIVE_SECONDS),
                "server-side cancellation did not complete sink abort within its finite bound");
        counters.lateSuppressed.incrementAndGet();
    }

    void assertDelayPending(NodeIdentity target) throws Exception {
        MutableDeliveryPlan plan = plan(target);
        require(plan.awaitEntered() && plan.maximumOwnedFrames.get() == 1,
                "selected delayed callback did not own exactly one bounded frame");
    }

    void assertDeadlineBarrierConfigured() {
        MutableDeliveryPlan plan = plan(B);
        require(plan.barrier && plan.kind == DeliveryKind.DELAY
                        && plan.delay.equals(Duration.ofMillis(500)),
                "deterministic bounded deadline barrier is not configured");
    }

    void assertNoDemandBeyondOne(NodeIdentity target) {
        require(metrics.get(target).maximumInboundOutstanding() <= 1,
                "receiver demand exceeded one message");
    }

    void assertDirectSuccess(NodeIdentity target) throws Exception {
        require(directFailure == null && directResult != null && directResult.node().equals(target),
                "direct transfer did not return one exact durable acknowledgement");
        assertExact(target);
    }

    void assertDirectAcknowledgementBound(NodeIdentity target) {
        require(directResult != null && directResult.operationId().equals(operation)
                        && directResult.artifactId().equals(artifact) && directResult.node().equals(target)
                        && directResult.durableLength() == LENGTH
                        && MessageDigest.isEqual(directResult.durableSha256(), HexFormat.of().parseHex(SHA))
                        && directResult.topologyEpoch().equals(TOPOLOGY)
                        && directResult.policyEpoch().equals(POLICY),
                "durable acknowledgement is not bound to the exact transfer identity");
    }

    void assertDelayReleased(long millis, long deadlineSeconds) {
        MutableDeliveryPlan plan = plan(B);
        require(millis == 100 && deadlineSeconds == 5
                        && plan.elapsedNanos.get() >= Duration.ofMillis(millis).toNanos()
                        && plan.elapsedNanos.get() < Duration.ofSeconds(deadlineSeconds).toNanos(),
                "selected receiver delay did not release within its finite deadline");
    }

    void assertDelaySuccessCounters() {
        MutableDeliveryPlan plan = plan(B);
        ObservedStore store = stores.get(B);
        require(plan.selected.get() == 1 && plan.fired.get() == 1 && plan.delayed.get() == 1
                        && plan.callbacks.get() == 1 && store.accepted.get() == FRAME_COUNT
                        && metrics.get(B).maximumInboundOutstanding() == 1
                        && counters.acknowledged.get() == 1 && store.sequencingRejected.get() == 0
                        && counters.deadlineCancelled.get() == 0 && counters.lateSuppressed.get() == 0,
                "successful delay counters differ");
        require(plan.callbackThread.get().startsWith("replica-data-io-")
                        && plan.elapsedNanos.get() >= Duration.ofMillis(100).toNanos()
                        && plan.elapsedNanos.get() < FIVE_SECONDS.toNanos(),
                "delay did not run for a bounded duration on the dedicated server callback executor");
    }

    void assertReceivedSelectedFrame(NodeIdentity target, int length, int frameIndex, int offset) {
        MutableDeliveryPlan plan = plan(target);
        require(length == FRAME && frameIndex == 2 && offset == SELECTED_OFFSET
                        && plan.selected.get() == 1, "selected received frame differs");
    }

    void assertMappedOffset(NodeIdentity target, int offset) {
        require(offset == 131_072 && stores.get(target).attemptedOffsets.contains(131_072L),
                "mapped sink offset was not presented");
    }

    void assertOffsetRejected(int expected, int actual) {
        ObservedStore store = stores.get(B);
        require(expected == SELECTED_OFFSET && actual == 131_072
                        && store.sequencingRejected.get() == 1 && store.accepted.get() == 1,
                "ordinary filesystem sink did not reject the non-contiguous mapped offset");
    }

    void assertDuplicatePresented(NodeIdentity target) {
        ObservedStore store = stores.get(target);
        long selectedAttempts = store.attemptedOffsets.stream().filter(offset -> offset == SELECTED_OFFSET).count();
        require(selectedAttempts == 2 && store.acceptedOffsets.stream()
                        .filter(offset -> offset == SELECTED_OFFSET).count() == 1,
                "selected frame was not presented once and duplicated once");
    }

    void assertDuplicateRejected(int expected, int duplicate) {
        ObservedStore store = stores.get(B);
        require(expected == 131_072 && duplicate == SELECTED_OFFSET
                        && store.sequencingRejected.get() == 1,
                "ordinary filesystem sink did not reject duplicate delivery sequencing");
    }

    void assertRejectedTransfer(NodeIdentity target) throws Exception {
        require(directResult == null && directFailure != null, "receiver anomaly returned an acknowledgement");
        require(!files.get(target).publishedExists(artifact), "rejected receiver published an artifact");
        require(files.get(target).temporaryFileCount() == 0 && stores.get(target).activeSinks.get() == 0,
                "rejected receiver retained temporary state or a sink");
    }

    void assertNoLaterFrames(NodeIdentity target) {
        ObservedStore store = stores.get(target);
        require(store.accepted.get() == 1 && store.attemptedOffsets.size() == 2
                        && metrics.get(target).maximumInboundOutstanding() == 1,
                "a later frame was demanded or accepted after sequencing rejection");
    }

    void assertOffsetCounters() {
        MutableDeliveryPlan plan = plan(B);
        ObservedStore store = stores.get(B);
        require(plan.selected.get() == 1 && plan.fired.get() == 1
                        && store.sequencingRejected.get() == 1 && store.aborted.get() == 1
                        && counters.acknowledged.get() == 0 && store.accepted.get() == 1
                        && metrics.get(B).maximumInboundOutstanding() == 1,
                "offset substitution counters differ");
    }

    void assertDuplicateOwnership() {
        require(stores.get(B).aborted.get() == 1 && stores.get(B).activeSinks.get() == 0,
                "duplicate presentation ownership was not released exactly once");
    }

    void assertDuplicateCounters() {
        MutableDeliveryPlan plan = plan(B);
        ObservedStore store = stores.get(B);
        require(plan.selected.get() == 1 && plan.fired.get() == 1
                        && store.attemptedOffsets.stream().filter(value -> value == SELECTED_OFFSET).count() == 2
                        && store.sequencingRejected.get() == 1 && store.aborted.get() == 1
                        && counters.acknowledged.get() == 0
                        && metrics.get(B).maximumInboundOutstanding() == 1,
                "duplicate delivery counters differ");
    }

    void assertDeadlineOutcome() throws Exception {
        MutableDeliveryPlan plan = plan(B);
        ObservedStore store = stores.get(B);
        boolean published = files.get(B).publishedExists(artifact);
        String status = directFailure == null ? "NONE"
                : io.grpc.Status.fromThrowable(directFailure).getCode().name();
        boolean fenced = directFailure != null && counters.deadlineCancelled.get() == 1
                && plan.selected.get() == 1 && plan.fired.get() == 1 && plan.delayed.get() == 1
                && store.accepted.get() == 1 && !published;
        require(fenced, "deadline did not cancel and fence the delayed receiver callback: status=" + status
                + ", deadlineCancellations=" + counters.deadlineCancelled.get()
                + ", selected=" + plan.selected.get() + ", fired=" + plan.fired.get()
                + ", delayed=" + plan.delayed.get() + ", accepted=" + store.accepted.get()
                + ", published=" + published + ", elapsedNanos=" + counters.lastOperationNanos.get());
    }

    void assertLateCallbackSuppressed() throws Exception {
        require(plan(B).elapsedNanos.get() >= Duration.ofMillis(500).toNanos()
                        && counters.lateSuppressed.get() == 1 && stores.get(B).accepted.get() == 1
                        && stores.get(B).attemptedOffsets.size() == 1
                        && files.get(B).temporaryFileCount() == 0
                        && stores.get(B).activeSinks.get() == 0
                        && metrics.get(B).maximumInboundOutstanding() == 1,
                "late callback touched the sink, demand, or temporary state");
    }

    void assertDeadlineCounters() {
        MutableDeliveryPlan plan = plan(B);
        require(plan.selected.get() == 1 && plan.fired.get() == 1 && plan.delayed.get() == 1
                        && counters.deadlineCancelled.get() == 1 && counters.lateSuppressed.get() == 1
                        && stores.get(B).accepted.get() == 1 && counters.acknowledged.get() == 0
                        && counters.proposed.get() == 0
                        && metrics.get(B).maximumInboundOutstanding() == 1,
                "deadline cancellation counters differ");
    }

    void assertRepeatedTerminalStable() throws Exception {
        int acceptedBefore = stores.get(B).accepted.get();
        int lateBefore = counters.lateSuppressed.get();
        plan(B).releaseDelayedCallback();
        TimeUnit.MILLISECONDS.sleep(20);
        require(stores.get(B).accepted.get() == acceptedBefore
                        && counters.lateSuppressed.get() == lateBefore,
                "repeated terminal callback resurrected transfer authority");
    }

    void captureAcceptedAndRejected() {
        Set<NodeIdentity> acceptedNodes = new LinkedHashSet<>();
        acceptedNodes.add(A);
        prepared.proposal().acknowledgements().stream().map(ack -> ack.node()).forEach(acceptedNodes::add);
        accepted = Set.copyOf(acceptedNodes);
        Set<NodeIdentity> remote = new LinkedHashSet<>(Set.of(B, C));
        remote.removeAll(accepted);
        rejected = Set.copyOf(remote);
        counters.acknowledged.set(accepted.size());
    }

    void assertAcceptedRejected(String acceptedText, String rejectedText) {
        require(accepted.equals(parseNodes(acceptedText)) && rejected.equals(parseNodes(rejectedText)),
                "accepted or rejected receiver set differs");
    }

    void assertRejectedRemotesClean() throws Exception {
        for (NodeIdentity node : rejected) {
            require(!files.get(node).publishedExists(artifact) && files.get(node).temporaryFileCount() == 0
                            && stores.get(node).activeSinks.get() == 0,
                    "rejected remote retained or published an artifact");
        }
    }

    void assertPreparationOutcome(String outcome, int proposals, int submissions, int commits) {
        boolean exactW2 = accepted.size() == 2 && outcome.equals("PREPARED_AT_EXACT_W2");
        boolean belowW2 = accepted.size() == 1 && outcome.equals("REFUSED_BELOW_W2_BEFORE_PROPOSAL");
        require((exactW2 || belowW2) && counters.proposed.get() == proposals
                        && counters.submitted.get() == submissions && counters.committed.get() == commits,
                "preparation/publication outcome differs");
    }

    void assertLocations(String expected) {
        if (expected.equals("none")) {
            require(published == null, "below-W2 operation produced a committed reference");
            return;
        }
        require(published != null && readback != null && published.equals(readback)
                        && new LinkedHashSet<>(published.replicas()).equals(parseNodes(expected)),
                "committed reference locations differ");
    }

    void assertNoFallback() {
        require(prepared.proposal().plannedNodes().equals(Set.of(A, B, C)),
                "reduced durability, fallback, or replacement target was used");
    }

    void assertQuorumCounters(int attempts, int successes, int rejections, int acknowledgements,
                              int belowW, int proposals, int submissions, int commits) {
        require(counters.transferAttempts.get() == attempts && counters.transferSuccesses.get() == successes
                        && counters.transferFailures.get() == rejections && accepted.size() == acknowledgements
                        && counters.belowW2.get() == belowW && counters.proposed.get() == proposals
                        && counters.submitted.get() == submissions && counters.committed.get() == commits,
                "coordinator receiver-anomaly counters differ");
    }

    void verifyReplayContract(int occurrence, int index, int offset, int maxBytes) throws Exception {
        require(occurrence == 2 && index == 2 && offset == SELECTED_OFFSET && maxBytes == FRAME,
                "replay coordinate differs");
        StableDecisionPlan first = new StableDecisionPlan("put-replay-042", B, "delay", 100);
        StableDecisionPlan second = new StableDecisionPlan("put-replay-042", B, "delay", 100);
        List<StableEvent> events = List.of(
                new StableEvent("event-selected", "put-replay-042", 1, B, 2, 2, SELECTED_OFFSET, "delay", 100),
                new StableEvent("event-absent", "put-replay-042", 1, B, 3, 3, 131_072, "delay", 100),
                new StableEvent("event-retry", "put-replay-042", 2, B, 2, 2, SELECTED_OFFSET, "delay", 100));
        List<String> forward = events.stream().map(first::evaluate).toList();
        List<String> reverse = events.reversed().stream().map(second::evaluate).toList().reversed();
        String replay = first.evaluate(events.getFirst());
        StableDecisionPlan parallel = new StableDecisionPlan("put-replay-042", B, "delay", 100);
        List<StableEvent> parallelOrder = List.of(
                events.get(2), events.getFirst(), events.get(1), events.getFirst());
        List<CompletableFuture<String>> callbacks = parallelOrder.stream()
                .map(event -> CompletableFuture.supplyAsync(() -> parallel.evaluate(event))).toList();
        List<String> parallelResults = callbacks.stream().map(CompletableFuture::join).toList();
        require(forward.equals(reverse) && replay.equals(forward.getFirst())
                        && parallelResults.get(1).equals(parallelResults.get(3))
                        && Set.copyOf(parallel.decisions.values()).equals(Set.copyOf(forward))
                        && first.fires.get() == 1 && parallel.fires.get() == 1,
                "stable receiver decision replay differs by forward, reverse, retry, duplicate, or parallel order");
        try {
            first.evaluate(new StableEvent("event-selected", "different", 1, B, 2, 2,
                    SELECTED_OFFSET, "delay", 100));
            throw new AssertionError("event-ID coordinate reuse did not fail closed");
        } catch (IllegalArgumentException expected) {
            // Closed event-ID binding rejected the mismatched coordinate.
        }
        require(first.fires.get() == 1 && first.skips.get() == 2
                        && parallel.fires.get() == 1 && parallel.skips.get() == 2,
                "replay consumed a fire budget");
        replayVerified = true;
    }

    void assertReplayVerified() {
        require(replayVerified, "deterministic matching and replay were not exercised");
    }

    void assertPayloadFreeCounters() {
        require(counters.payloadFree() && plans.values().stream().allMatch(MutableDeliveryPlan::payloadFree),
                "receiver evidence retained payload or free-form request material");
    }

    void assertDefaultCompatibility() throws Exception {
        ReplicaTransferFaultPlan none = ReplicaTransferFaultPlan.none();
        TransferRequest probe = new TransferRequest("compatibility", "whole-compatibility", B,
                LENGTH, HexFormat.of().parseHex(SHA), TOPOLOGY, POLICY, FIVE_SECONDS);
        require(none.deliveredOffset(probe, SELECTED_OFFSET, FRAME) == SELECTED_OFFSET
                        && none.deliveryCount(probe, SELECTED_OFFSET, FRAME) == 1,
                "production no-op seam changed offset or presentation count");
    }

    void assertReq040Compatibility() throws Exception {
        Class<?> adapter = Class.forName("com.example.magrathea.cluster.data.grpc.ReplicaFrameFaultAdapter");
        require((int) adapter.getField("MAX_FRAME_BYTES").get(null) == FRAME,
                "REQ-CLUSTER-040 frame boundary changed");
    }

    void assertReq041Compatibility() {
        require(ratis.runningVoters().equals(Set.of(A, B, C)) && servers.size() == 3,
                "REQ-CLUSTER-041 split-role lifecycle changed");
    }

    void assertInternalBoundary() {
        require(ReplicaTransferFaultPlan.class.getPackageName().contains("cluster.data.grpc")
                        && Arrays.stream(ReplicaTransferFaultPlan.class.getMethods()).noneMatch(method -> {
                            String name = method.getName().toLowerCase();
                            return name.contains("packet") || name.contains("partition")
                                    || name.contains("s3") || name.contains("admin");
                        }), "receiver delivery seam escaped its internal non-network boundary");
    }

    void assertNoBroadClaim(int requirement, String status, int broad, int ep) {
        require(requirement == 42 && status.equals("implemented and validated") && broad == 17 && ep == 10,
                "bounded receiver requirement status boundary differs");
    }

    void assertReq018Boundary(int requirement, String status) {
        require(requirement == 18 && status.equals("not implemented"),
                "broad packet and partition backlog boundary differs");
    }

    void assertExactAll() throws Exception {
        assertExact(A);
        assertExact(B);
        assertExact(C);
    }

    void assertOffsetsAll() {
        List<Long> expected = expectedOffsets();
        require(stores.get(B).acceptedOffsets.equals(expected) && stores.get(C).acceptedOffsets.equals(expected),
                "ordinary receiver offsets were not contiguous and exactly once");
    }

    void assertThreeAcknowledgements() {
        require(prepared != null && prepared.proposal().acknowledgements().stream()
                        .map(ack -> ack.node()).collect(java.util.stream.Collectors.toSet()).equals(Set.of(A, B, C)),
                "three exact operation-bound acknowledgements were not collected");
    }

    void assertCommittedAll() {
        require(published != null && readback != null && published.equals(readback)
                        && published.generation() == 1
                        && new LinkedHashSet<>(published.replicas()).equals(Set.of(A, B, C)),
                "real Ratis did not commit and read back one A/B/C generation: published="
                        + published + ", readback=" + readback);
    }

    void assertDefaultCounters() {
        require(counters.transferAttempts.get() == 2 && counters.transferSuccesses.get() == 2
                        && counters.transferFailures.get() == 0 && counters.proposed.get() == 1
                        && counters.submitted.get() == 1 && counters.committed.get() == 1
                        && plans.isEmpty() && metrics.values().stream()
                        .allMatch(value -> value.maximumInboundOutstanding() <= 1),
                "ordinary default counters differ");
    }

    void assertTerminalClean() throws Exception {
        for (NodeIdentity node : List.of(A, B, C)) {
            require(files.get(node).temporaryFileCount() == 0 && stores.get(node).activeSinks.get() == 0,
                    "terminal receiver resource remains on " + node);
        }
        require(counters.activeTransfers.get() == 0, "terminal RPC handle remains");
    }

    void assertPayloadOutsideRatis() throws Exception {
        byte[] selectedFrame = Arrays.copyOfRange(fixture, FRAME, FRAME * 2);
        for (NodeIdentity node : List.of(A, B, C)) {
            try (Stream<Path> walk = Files.walk(ratisRoot(node))) {
                for (Path path : walk.filter(Files::isRegularFile).toList()) {
                    byte[] content = Files.readAllBytes(path);
                    require(!contains(content, fixture) && !contains(content, selectedFrame),
                            "fixture payload entered Ratis persistence");
                }
            }
        }
    }

    private void configure(String operation, String artifact) {
        this.operation = operation;
        this.artifact = artifact;
        this.key = "whole-object/" + artifact + ".bin";
    }

    private void install(NodeIdentity target, MutableDeliveryPlan plan) throws Exception {
        plans.put(target, plan);
        restartServer(target, plan);
    }

    private void startRealCluster() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        for (Map.Entry<NodeIdentity, String> entry : Map.of(A, "A", B, "B", C, "C").entrySet()) {
            materials.put(entry.getKey(), authority.create(entry.getValue(), entry.getKey()));
        }
        for (NodeIdentity node : List.of(A, B, C)) {
            TestCertificateAuthority.Material material = materials.get(node);
            ratisTls.put(node, new RatisTlsConfig(material.certificate(), material.key(), material.ca(),
                    node, Set.of(A, B, C)));
            replicaTls.put(node, new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(),
                    node, Set.of(A, B, C)));
            FileLocalArtifactStore fileStore = new FileLocalArtifactStore(objectRoot(node), temporaryRoot(node), node);
            files.put(node, fileStore);
            stores.put(node, new ObservedStore(fileStore));
        }
        ratis = new FixedThreeNodeRatisCluster(membership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A));
        ratis.startBlocking(List.of(A, B, C));
        awaitLeader();
        control = new ObservedControl(ratis.controlPlane(ratisTls.get(A)), counters);
        await(control.createBucket(bucket));
        for (NodeIdentity node : List.of(A, B, C)) startServer(node, ReplicaTransferFaultPlan.none());
        clients.put(B, new GrpcReplicaClient(address(B), replicaTls.get(A), B, LIMITS));
        clients.put(C, new GrpcReplicaClient(address(C), replicaTls.get(A), C, LIMITS));
        counters.clear();
    }

    private void startServer(NodeIdentity node, ReplicaTransferFaultPlan plan) throws Exception {
        ReplicaTransferMetrics transferMetrics = new ReplicaTransferMetrics();
        GrpcReplicaServer server = new GrpcReplicaServer(address(node), replicaTls.get(node), stores.get(node),
                transferMetrics, Duration.ZERO, LIMITS, plan).start();
        require(server.port() == dataPort(node), "replica server bound unexpected port");
        metrics.put(node, transferMetrics);
        servers.put(node, server);
    }

    private void restartServer(NodeIdentity node, ReplicaTransferFaultPlan plan) throws Exception {
        GrpcReplicaServer oldServer = servers.remove(node);
        oldServer.close();
        if (!node.equals(A)) {
            GrpcReplicaClient oldClient = clients.remove(node);
            if (oldClient != null) oldClient.close();
        }
        startServer(node, plan);
        if (!node.equals(A)) {
            clients.put(node, new GrpcReplicaClient(address(node), replicaTls.get(A), node, LIMITS));
        }
    }

    private void seedLocal() throws Exception {
        if (files.get(A).publishedExists(artifact)) return;
        try (LocalArtifactPort.IncomingSink sink = stores.get(A).beginIncoming(operation, artifact)) {
            for (int offset = 0; offset < fixture.length; offset += FRAME) {
                sink.accept(ByteBuffer.wrap(fixture, offset, Math.min(FRAME, fixture.length - offset)));
            }
            sink.publish();
        }
    }

    private void prepareCoordinator() throws Exception {
        prepared = await(new ClusterWriteCoordinator(A, control, stores.get(A), transferPort(), FIVE_SECONDS)
                .prepare(bucket, key, new PreparedArtifact(operation, artifact, A, LENGTH, SHA)));
        captureAcceptedAndRejected();
    }

    private ReplicaTransferPort transferPort() {
        return new ReplicaTransferPort() {
            @Override
            public CompletionStage<TransferResult> stage(TransferRequest request, LocalArtifactPort.Source source) {
                counters.transferAttempts.incrementAndGet();
                counters.activeTransfers.incrementAndGet();
                CompletionStage<TransferResult> result = clients.get(request.targetNode()).stage(request, source);
                result.whenComplete((value, failure) -> {
                    if (failure == null) counters.transferSuccesses.incrementAndGet();
                    else counters.transferFailures.incrementAndGet();
                    counters.activeTransfers.decrementAndGet();
                });
                return result;
            }
        };
    }

    private TransferRequest request(NodeIdentity target, Duration deadline) {
        require(operation != null && artifact != null, "operation is not configured");
        return new TransferRequest(operation, artifact, target, LENGTH, HexFormat.of().parseHex(SHA),
                TOPOLOGY, POLICY, deadline);
    }

    private void assertExact(NodeIdentity node) throws Exception {
        Path path = files.get(node).publishedPath(artifact);
        require(Files.isRegularFile(path) && Files.size(path) == LENGTH
                        && Arrays.equals(Files.readAllBytes(path), fixture)
                        && sha256(Files.readAllBytes(path)).equals(SHA),
                "published artifact differs on " + node);
    }

    private MutableDeliveryPlan plan(NodeIdentity node) {
        MutableDeliveryPlan plan = plans.get(node);
        require(plan != null, "receiver plan is absent for " + node);
        return plan;
    }

    private static String artifactFor(String operation) {
        return operation.replace("put-", "whole-");
    }

    private static Set<NodeIdentity> parseNodes(String text) {
        if (text.equals("none") || text.isBlank()) return Set.of();
        Set<NodeIdentity> nodes = new LinkedHashSet<>();
        for (String token : text.split(",")) {
            nodes.add(switch (token.trim()) {
                case "A" -> A;
                case "B" -> B;
                case "C" -> C;
                default -> throw new IllegalArgumentException("unknown fixed node " + token);
            });
        }
        return Set.copyOf(nodes);
    }

    private static List<Long> expectedOffsets() {
        List<Long> offsets = new ArrayList<>();
        for (long offset = 0; offset < LENGTH; offset += FRAME) offsets.add(offset);
        return List.copyOf(offsets);
    }

    private static byte[] generatedFixture() {
        byte[] bytes = new byte[LENGTH];
        for (int index = 0; index < 1_048_576; index++) bytes[index] = (byte) (index & 0xff);
        for (int index = 0; index < 17; index++) bytes[1_048_576 + index] = (byte) index;
        return bytes;
    }

    private void awaitLeader() throws Exception {
        long end = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(20);
        }
        throw new TimeoutException("Ratis leader was not ready within five seconds");
    }

    private static <T> T await(Mono<T> value) throws Exception {
        return value.toFuture().get(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static InetSocketAddress address(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", dataPort(node));
    }

    private static int dataPort(NodeIdentity node) {
        return node.equals(A) ? 19901 : node.equals(B) ? 19902 : 19903;
    }

    private static Path nodeRoot(NodeIdentity node) {
        return ROOT.resolve(node.equals(A) ? "node-a" : node.equals(B) ? "node-b" : "node-c");
    }

    private static Path identityRoot(NodeIdentity node) { return nodeRoot(node).resolve("identity"); }
    private static Path ratisRoot(NodeIdentity node) { return nodeRoot(node).resolve("ratis"); }
    private static Path objectRoot(NodeIdentity node) { return nodeRoot(node).resolve("objects"); }
    private static Path temporaryRoot(NodeIdentity node) { return nodeRoot(node).resolve("temporary"); }

    private static Map<NodeIdentity, Path> roots(String child) {
        return Map.of(A, nodeRoot(A).resolve(child), B, nodeRoot(B).resolve(child),
                C, nodeRoot(C).resolve(child));
    }

    private static Path resolve(Path path) {
        return path;
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        outer: for (int offset = 0; offset <= haystack.length - needle.length; offset++) {
            for (int index = 0; index < needle.length; index++) {
                if (haystack[offset + index] != needle[index]) continue outer;
            }
            return true;
        }
        return false;
    }

    private static Throwable root(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return current;
    }

    private static void deleteRecursively(Path path) throws Exception {
        Path resolved = resolve(path);
        if (!Files.exists(resolved)) return;
        try (Stream<Path> walk = Files.walk(resolved)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(entry);
        }
    }

    @Override
    public void close() {
        new ArrayList<>(clients.values()).forEach(GrpcReplicaClient::close);
        new ArrayList<>(servers.values()).forEach(GrpcReplicaServer::close);
        if (ratis != null) ratis.close();
        clients.clear();
        servers.clear();
        ratis = null;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private enum DeliveryKind { DELAY, OFFSET, DUPLICATE }

    private static final class MutableDeliveryPlan implements ReplicaTransferFaultPlan {
        private final String operation;
        private final NodeIdentity target;
        private final DeliveryKind kind;
        private final Duration delay;
        private final boolean barrier;
        private final long mappedOffset;
        private final AtomicBoolean oneFire = new AtomicBoolean();
        private final AtomicBoolean selectedFrameActive = new AtomicBoolean();
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch returned = new CountDownLatch(1);
        final AtomicInteger selected = new AtomicInteger();
        final AtomicInteger fired = new AtomicInteger();
        final AtomicInteger delayed = new AtomicInteger();
        final AtomicInteger callbacks = new AtomicInteger();
        final AtomicInteger maximumOwnedFrames = new AtomicInteger();
        final AtomicLong elapsedNanos = new AtomicLong();
        final AtomicReference<String> callbackThread = new AtomicReference<>("");

        private MutableDeliveryPlan(String operation, NodeIdentity target, DeliveryKind kind,
                                    Duration delay, boolean barrier, long mappedOffset) {
            this.operation = operation;
            this.target = target;
            this.kind = kind;
            this.delay = delay;
            this.barrier = barrier;
            this.mappedOffset = mappedOffset;
        }

        static MutableDeliveryPlan delay(String operation, NodeIdentity target, Duration delay, boolean barrier) {
            return new MutableDeliveryPlan(operation, target, DeliveryKind.DELAY, delay, barrier, SELECTED_OFFSET);
        }

        static MutableDeliveryPlan offset(String operation, NodeIdentity target, long mappedOffset) {
            return new MutableDeliveryPlan(operation, target, DeliveryKind.OFFSET, Duration.ZERO, false, mappedOffset);
        }

        static MutableDeliveryPlan duplicate(String operation, NodeIdentity target) {
            return new MutableDeliveryPlan(operation, target, DeliveryKind.DUPLICATE, Duration.ZERO, false, SELECTED_OFFSET);
        }

        @Override
        public void beforePayload(TransferRequest request, long offset, int length) throws InterruptedException {
            selectedFrameActive.set(false);
            if (!matches(request, offset, length) || !oneFire.compareAndSet(false, true)) return;
            selected.incrementAndGet();
            fired.incrementAndGet();
            selectedFrameActive.set(true);
            maximumOwnedFrames.accumulateAndGet(1, Math::max);
            callbackThread.set(Thread.currentThread().getName());
            require(callbackThread.get().startsWith("replica-data-io-"),
                    "receiver delay ran on a Netty event-loop thread instead of the dedicated executor");
            entered.countDown();
            try {
                if (!delay.isZero()) {
                    delayed.incrementAndGet();
                    long started = System.nanoTime();
                    if (barrier && !release.await(FIVE_SECONDS.toNanos(), TimeUnit.NANOSECONDS)) {
                        throw new InterruptedException("bounded receiver barrier timed out");
                    }
                    long remaining = delay.toNanos() - (System.nanoTime() - started);
                    if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
                    elapsedNanos.set(System.nanoTime() - started);
                    callbacks.incrementAndGet();
                }
            } finally {
                returned.countDown();
            }
        }

        @Override
        public long deliveredOffset(TransferRequest request, long receivedOffset, int length) {
            return selectedFrameActive.get() && kind == DeliveryKind.OFFSET ? mappedOffset : receivedOffset;
        }

        @Override
        public int deliveryCount(TransferRequest request, long receivedOffset, int length) {
            return selectedFrameActive.get() && kind == DeliveryKind.DUPLICATE ? 2 : 1;
        }

        boolean awaitEntered() throws InterruptedException { return entered.await(1, TimeUnit.SECONDS); }
        boolean awaitCallbackReturn() throws InterruptedException {
            return returned.await(FIVE_SECONDS.toNanos(), TimeUnit.NANOSECONDS);
        }
        void releaseDelayedCallback() { release.countDown(); }

        boolean matches(TransferRequest request, long offset, int length) {
            return request.operationId().equals(operation) && request.targetNode().equals(target)
                    && offset == SELECTED_OFFSET && length == FRAME;
        }

        boolean allZero() {
            return selected.get() == 0 && fired.get() == 0 && delayed.get() == 0 && callbacks.get() == 0;
        }

        boolean payloadFree() {
            return Arrays.stream(getClass().getDeclaredFields()).noneMatch(field -> field.getType().equals(byte[].class)
                    || field.getType().equals(ByteBuffer.class));
        }
    }

    private record StableEvent(String eventId, String operation, long attempt, NodeIdentity target,
                               long occurrence, long frameIndex, long offset, String kind, long delayMillis) {
        String coordinate() {
            return operation + '|' + attempt + '|' + target + '|' + occurrence + '|' + frameIndex
                    + '|' + offset + '|' + kind + '|' + delayMillis;
        }
    }

    private static final class StableDecisionPlan {
        private final String operation;
        private final NodeIdentity target;
        private final String kind;
        private final long delayMillis;
        private final Map<String, String> decisions = new ConcurrentHashMap<>();
        private final Map<String, String> coordinates = new ConcurrentHashMap<>();
        final AtomicInteger fires = new AtomicInteger();
        final AtomicInteger skips = new AtomicInteger();

        StableDecisionPlan(String operation, NodeIdentity target, String kind, long delayMillis) {
            this.operation = operation;
            this.target = target;
            this.kind = kind;
            this.delayMillis = delayMillis;
        }

        String evaluate(StableEvent event) {
            String previous = coordinates.putIfAbsent(event.eventId(), event.coordinate());
            if (previous != null && !previous.equals(event.coordinate())) {
                throw new IllegalArgumentException("event ID is already bound to another receiver coordinate");
            }
            return decisions.computeIfAbsent(event.eventId(), ignored -> {
                boolean selected = event.operation().equals(operation) && event.attempt() == 1
                        && event.target().equals(target) && event.occurrence() == 2
                        && event.frameIndex() == 2 && event.offset() == SELECTED_OFFSET
                        && event.kind().equals(kind) && event.delayMillis() == delayMillis;
                if (selected) fires.incrementAndGet(); else skips.incrementAndGet();
                return selected ? "FIRE:" + event.coordinate() : "SKIP:" + event.coordinate();
            });
        }
    }

    private static final class ObservedStore implements LocalArtifactPort {
        private final FileLocalArtifactStore delegate;
        final List<Long> attemptedOffsets = java.util.Collections.synchronizedList(new ArrayList<>());
        final List<Long> acceptedOffsets = java.util.Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger accepted = new AtomicInteger();
        final AtomicInteger sequencingRejected = new AtomicInteger();
        final AtomicInteger aborted = new AtomicInteger();
        final AtomicInteger activeSinks = new AtomicInteger();
        private final CountDownLatch abortCompleted = new CountDownLatch(1);

        ObservedStore(FileLocalArtifactStore delegate) { this.delegate = delegate; }

        @Override public Source openPublished(String artifactId) throws IOException { return delegate.openPublished(artifactId); }
        @Override public boolean publishedExists(String artifactId) { return delegate.publishedExists(artifactId); }
        @Override public ArtifactProbe probePublished(String artifactId, long length, String sha) throws IOException {
            return delegate.probePublished(artifactId, length, sha);
        }
        @Override public RepairSink beginRepair(TransferRequest request, RepairToken token) throws IOException {
            return delegate.beginRepair(request, token);
        }
        @Override public IncomingSink beginIncoming(String operation, String artifact) throws IOException {
            return delegate.beginIncoming(operation, artifact);
        }
        @Override public CleanupDeleteResult deleteRetired(String artifact, long length, String sha,
                                                           CleanupDeletionToken token) throws IOException {
            return delegate.deleteRetired(artifact, length, sha, token);
        }
        @Override public Sink beginUnpublished(TransferRequest request) throws IOException {
            Sink sink = delegate.beginUnpublished(request);
            activeSinks.incrementAndGet();
            AtomicBoolean terminal = new AtomicBoolean();
            return new Sink() {
                @Override public void accept(long offset, ByteBuffer bytes) throws IOException {
                    attemptedOffsets.add(offset);
                    try {
                        sink.accept(offset, bytes);
                        acceptedOffsets.add(offset);
                        accepted.incrementAndGet();
                    } catch (TransferException failure) {
                        if (failure.error() == TransferError.OFFSET_MISMATCH) {
                            sequencingRejected.incrementAndGet();
                        }
                        throw failure;
                    }
                }
                @Override public TransferResult publish() throws IOException {
                    try { return sink.publish(); }
                    finally { terminate(); }
                }
                @Override public void abort() {
                    try { sink.abort(); }
                    finally {
                        aborted.incrementAndGet();
                        terminate();
                        abortCompleted.countDown();
                    }
                }
                @Override public void close() throws IOException {
                    try { sink.close(); }
                    finally { terminate(); }
                }
                private void terminate() {
                    if (terminal.compareAndSet(false, true)) activeSinks.decrementAndGet();
                }
            };
        }

        boolean awaitAbort(Duration timeout) throws InterruptedException {
            return abortCompleted.await(timeout.toNanos(), TimeUnit.NANOSECONDS);
        }

        boolean allZero() {
            return attemptedOffsets.isEmpty() && acceptedOffsets.isEmpty() && accepted.get() == 0
                    && sequencingRejected.get() == 0 && aborted.get() == 0 && activeSinks.get() == 0;
        }
    }

    private static final class ObservedControl implements ClusterControlPlanePort {
        private final ClusterControlPlanePort delegate;
        private final Counters counters;

        ObservedControl(ClusterControlPlanePort delegate, Counters counters) {
            this.delegate = delegate;
            this.counters = counters;
        }

        @Override public Mono<MembershipSnapshot> membership() { return delegate.membership(); }
        @Override public Mono<BucketNamespace> createBucket(String bucket) { return delegate.createBucket(bucket); }
        @Override public Mono<BucketNamespace> bucket(String bucket) { return delegate.bucket(bucket); }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal proposal) {
            counters.proposed.incrementAndGet();
            counters.submitted.incrementAndGet();
            return delegate.compareAndPublish(proposal).doOnSuccess(value -> counters.committed.incrementAndGet());
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }

    private static final class Counters {
        final AtomicInteger transferAttempts = new AtomicInteger();
        final AtomicInteger transferSuccesses = new AtomicInteger();
        final AtomicInteger transferFailures = new AtomicInteger();
        final AtomicInteger activeTransfers = new AtomicInteger();
        final AtomicInteger acknowledged = new AtomicInteger();
        final AtomicInteger deadlineCancelled = new AtomicInteger();
        final AtomicInteger lateSuppressed = new AtomicInteger();
        final AtomicInteger belowW2 = new AtomicInteger();
        final AtomicInteger proposed = new AtomicInteger();
        final AtomicInteger submitted = new AtomicInteger();
        final AtomicInteger committed = new AtomicInteger();
        final AtomicLong lastOperationNanos = new AtomicLong();

        void clear() {
            transferAttempts.set(0); transferSuccesses.set(0); transferFailures.set(0);
            activeTransfers.set(0); acknowledged.set(0); deadlineCancelled.set(0);
            lateSuppressed.set(0); belowW2.set(0); proposed.set(0); submitted.set(0);
            committed.set(0); lastOperationNanos.set(0);
        }

        boolean allZero() {
            return transferAttempts.get() == 0 && transferSuccesses.get() == 0
                    && transferFailures.get() == 0 && activeTransfers.get() == 0
                    && acknowledged.get() == 0 && deadlineCancelled.get() == 0
                    && lateSuppressed.get() == 0 && belowW2.get() == 0
                    && proposed.get() == 0 && submitted.get() == 0 && committed.get() == 0
                    && lastOperationNanos.get() == 0;
        }

        boolean payloadFree() {
            return Arrays.stream(getClass().getDeclaredFields()).allMatch(field ->
                    field.getType().equals(AtomicInteger.class) || field.getType().equals(AtomicLong.class));
        }
    }
}
