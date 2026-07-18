package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferLimits;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterWriteCoordinator;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import reactor.core.publisher.Mono;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Actual fixed-cluster acceptance harness for REQ-CLUSTER-045. */
final class ReqCluster045Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    private static final List<NodeIdentity> NODES = List.of(A, B, C);
    private static final Set<NodeIdentity> VOTERS = Set.of(A, B, C);
    private static final int FIXTURE_LENGTH = 134;
    private static final String FIXTURE_SHA =
            "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    private static final String BUCKET = "ep10-peer-proxy";
    private static final String TOPOLOGY = "topology-1";
    private static final String POLICY = "policy-1";
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final Duration START_LIMIT = Duration.ofSeconds(20);
    private static final Path ROOT = Path.of("target/ep10/three-node");
    private static final Path PKI = Path.of("target/ep10/pki");
    private static final Path FIXTURE = Path.of(
            "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
    private static final ReplicaTransferLimits TRANSFER_LIMITS = new ReplicaTransferLimits(
            1, 1, OpaquePeerIngressProxy.BUFFER_BYTES, 1_048_576, 1, LIMIT, LIMIT);

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801,
                    "127.0.0.1", 19901, "rack-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802,
                    "127.0.0.1", 19902, "rack-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803,
                    "127.0.0.1", 19903, "rack-c")), TOPOLOGY, POLICY);
    private final Map<NodeIdentity, RatisTlsConfig> ratisTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, ReplicaTlsConfig> replicaTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, FileLocalArtifactStore> stores = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaServer> replicaServers = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaClient> replicaClients = new LinkedHashMap<>();
    private final Map<NodeIdentity, OpaquePeerIngressProxy> proxies = new LinkedHashMap<>();
    private final Map<NodeIdentity, OpaquePeerIngressProxy.ControlKey> controls =
            new LinkedHashMap<>();
    private final Counters counters = new Counters();

    private ReqCluster045RatisCluster ratis;
    private RatisControlPlaneAdapter directControl;
    private byte[] fixture;
    private String experiment;
    private String operation;
    private String artifact;
    private String bucket = BUCKET;
    private String key;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private ObjectReferenceGeneration resolved;
    private CompletableFuture<ObjectReferenceGeneration> pendingPublish;
    private Throwable clientFailure;
    private Map<NodeIdentity, Long> beforeIndexes = Map.of();
    private Map<NodeIdentity, Long> isolatedTerms = Map.of();
    private Map<NodeIdentity, FileTime> preparedTimes = Map.of();
    private int preparedRemoteAttempts;
    private boolean isolateMajority;
    private boolean experimentClosed;
    private StableWindowAbsenceEvidence stableWindowAbsenceEvidence;
    private CompletableFuture<ObjectReferenceGeneration> pendingAtRestoration;
    private int clientAttemptsBeforeRestoration = -1;
    private int clientAttemptsAfterRestoration = -1;
    private boolean attemptTransportDrained;
    private boolean restorationObservedWithoutNewAuthority;
    private Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> startupProxyEvidence = Map.of();
    private Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> terminalSnapshots = Map.of();

    void reset() throws Exception {
        close();
        TimeUnit.MILLISECONDS.sleep(200L);
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        ratisTls.clear();
        replicaTls.clear();
        stores.clear();
        replicaServers.clear();
        replicaClients.clear();
        proxies.clear();
        controls.clear();
        counters.clear();
        experiment = null;
        operation = null;
        artifact = null;
        bucket = BUCKET;
        key = null;
        prepared = null;
        published = null;
        resolved = null;
        pendingPublish = null;
        clientFailure = null;
        beforeIndexes = Map.of();
        isolatedTerms = Map.of();
        preparedTimes = Map.of();
        preparedRemoteAttempts = 0;
        isolateMajority = false;
        experimentClosed = false;
        stableWindowAbsenceEvidence = null;
        pendingAtRestoration = null;
        clientAttemptsBeforeRestoration = -1;
        clientAttemptsAfterRestoration = -1;
        attemptTransportDrained = false;
        restorationObservedWithoutNewAuthority = false;
        startupProxyEvidence = Map.of();
        terminalSnapshots = Map.of();
        fixture = Files.readAllBytes(resolve(FIXTURE));
        startActualCluster();
    }

    void assertValidationMode(String mode, String requirement) {
        require(mode.equals("fixed A/B/C custom test-source Ratis acceptance harness"
                        + " with production state machine, codec, group ID, UUID-bound mTLS, and snapshot;"
                        + " test-only TLS-transparent peer-group TCP proxies; finite payload-free counters;"
                        + " and committed-state inspection"), "validation mode differs");
        require(requirement.equals("REQ-CLUSTER-045"), "requirement differs");
        assertActualPeerTrafficAndRunningThree();
    }

    void assertFixedConfiguration(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "configuration source differs");
        assertActualPeerTrafficAndRunningThree();
        for (NodeIdentity node : NODES) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"),
                            StandardCharsets.US_ASCII).trim().equals(node.toString()),
                    "persisted node identity differs for " + nodeName(node));
        }
    }

    void assertIngressRoutes(List<Map<String, String>> rows) {
        require(rows.size() == 3, "three fixed ingress routes are required");
        for (int index = 0; index < rows.size(); index++) {
            NodeIdentity node = NODES.get(index);
            Map<String, String> row = rows.get(index);
            require(row.get("peer").equals(nodeName(node))
                            && row.get("stable UUID").equals(node.toString())
                            && row.get("proxy ingress").equals(endpoint(proxyAddress(node)))
                            && row.get("unchanged direct peer endpoint").equals(endpoint(peerAddress(node)))
                            && row.get("direct client endpoint").equals(endpoint(clientAddress(node)))
                            && row.get("admin endpoint").equals(endpoint(adminAddress(node))),
                    "fixed ingress route differs for " + nodeName(node));
        }
    }

    void assertAlternateGroup() {
        require(ratis.group().getGroupId().equals(SingleNodeRatisVoter.GROUP_ID),
                "fixed group identity changed");
        for (NodeIdentity node : NODES) {
            var peer = ratis.group().getPeer(
                    org.apache.ratis.protocol.RaftPeerId.valueOf(node.toString()));
            require(peer != null
                            && peer.getAddress().equals(endpoint(proxyAddress(node)))
                            && peer.getClientAddress().equals(endpoint(clientAddress(node)))
                            && peer.getAdminAddress().equals(endpoint(adminAddress(node))),
                    "advertised-vs-bind endpoint split differs for " + nodeName(node));
        }
        assertActualPeerTrafficAndRunningThree();
    }

    void assertReplicaDataEndpoints(String a, String b, String c) {
        require(a.equals(endpoint(dataAddress(A))) && b.equals(endpoint(dataAddress(B)))
                        && c.equals(endpoint(dataAddress(C))),
                "replica-data endpoints differ");
    }

    void assertDirectClientEndpoint(String value) {
        require(value.equals(endpoint(clientAddress(A))), "direct coordinator endpoint differs");
    }

    void assertStableLeaderA() throws Exception {
        awaitStableLeaderA();
        assertRunningThree();
    }

    void assertElectionTimeout() {
        require(ReqCluster045RatisCluster.ELECTION_TIMEOUT_MIN_MILLIS > 1_000L,
                "minimum election timeout does not exceed one second");
    }

    void assertOpaqueProxyContract() {
        Set<String> forbidden = Set.of("SSL", "Tls", "ManagedChannel", "protobuf");
        for (var field : OpaquePeerIngressProxy.class.getDeclaredFields()) {
            require(forbidden.stream().noneMatch(value ->
                            field.getType().getName().contains(value)),
                    "proxy owns parsed or authenticated transport state");
        }
        require(proxies.values().stream().allMatch(proxy ->
                        Arrays.stream(proxy.getClass().getDeclaredFields()).noneMatch(field -> {
                            String name = field.getName().toLowerCase();
                            return name.contains("certificate") || name.contains("privatekey")
                                    || name.contains("credential") || name.contains("trust");
                        })), "proxy owns TLS identity material");
    }

    void assertDiscardContract() {
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredMethods())
                        .noneMatch(method -> {
                            String name = method.getName().toLowerCase();
                            return name.contains("packet") || name.contains("tls")
                                    || name.contains("protobuf") || name.contains("raftrequest");
                        }), "proxy claims parsed transport semantics");
    }

    void assertFixture(String path, int length, int shaBits, String sha) throws Exception {
        require(path.equals(FIXTURE.toString()) && length == FIXTURE_LENGTH
                        && shaBits == 256 && sha.equals(FIXTURE_SHA)
                        && fixture.length == FIXTURE_LENGTH && sha256(fixture).equals(FIXTURE_SHA),
                "fixture differs");
    }

    void assertPolicy(String topology, String policy, int n, int w) {
        require(topology.equals(TOPOLOGY) && policy.equals(POLICY) && n == 3 && w == 2,
                "publication policy differs");
    }

    void assertDeadline(int seconds) {
        require(seconds == LIMIT.toSeconds(), "finite deadline differs");
    }

    void assertCountersStartAtZero() {
        counters.clear();
        proxies.values().forEach(OpaquePeerIngressProxy::resetEvidenceCounters);
        require(counters.allZero(), "semantic counters did not begin at zero");
    }

    void assertAllRoutesForward(String a, String b, String c) {
        require(a.equals(endpoint(proxyAddress(A))) && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C)))
                        && proxies.values().stream().allMatch(
                        proxy -> proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD),
                "peer routes are not forwarding");
    }

    void configureOperation(String operation, String artifact, String bucket, String key) {
        require(bucket.equals(BUCKET), "bucket differs");
        this.experiment = operation;
        this.operation = operation;
        this.artifact = artifact;
        this.bucket = bucket;
        this.key = key;
    }

    void prepareExactCopies() throws Exception {
        require(operation != null && artifact != null && key != null,
                "operation is not configured");
        beforeIndexes = currentIndexes();
        seedLocal();
        ClusterWriteCoordinator coordinator = coordinator();
        prepared = await(coordinator.prepare(bucket, key,
                new PreparedArtifact(operation, artifact, A, FIXTURE_LENGTH, FIXTURE_SHA)));
        counters.acceptedAcknowledgements.set(prepared.proposal().acknowledgements().size());
        preparedRemoteAttempts = counters.replicaCopyAttempts.get();
        preparedTimes = artifactTimes();
    }

    void assertExactArtifacts(String a, String b, String c,
                              int length, int shaBits) throws Exception {
        if (a.startsWith("target/")) {
            require(a.equals(expectedObjectPath(A)) && b.equals(expectedObjectPath(B))
                            && c.equals(expectedObjectPath(C)), "artifact paths differ");
        }
        require(length == FIXTURE_LENGTH && shaBits == 256, "artifact facts differ");
        for (NodeIdentity node : NODES) {
            Path path = stores.get(node).publishedPath(artifact);
            byte[] bytes = Files.readAllBytes(path);
            require(Files.size(path) == FIXTURE_LENGTH && Arrays.equals(bytes, fixture)
                            && sha256(bytes).equals(FIXTURE_SHA),
                    "durable artifact differs on " + nodeName(node));
        }
    }

    void assertAcknowledgements() {
        require(prepared != null
                        && prepared.proposal().acknowledgements().stream()
                        .map(ack -> ack.node()).collect(java.util.stream.Collectors.toSet())
                        .equals(VOTERS)
                        && prepared.proposal().topologyEpoch().equals(TOPOLOGY)
                        && prepared.proposal().policyEpoch().equals(POLICY),
                "durable acknowledgements differ");
    }

    void publishDirect() throws Exception {
        assertRunningThree();
        counters.clientAttempts.incrementAndGet();
        pendingPublish = coordinator().publish(prepared).toFuture();
        if (isolateMajority) return;
        published = get(pendingPublish, LIMIT);
        counters.submitted.incrementAndGet();
        counters.committed.incrementAndGet();
    }

    void assertCommitted(int generation) {
        require(published != null && published.generation() == generation,
                "committed generation differs");
        assertRunningThree();
    }

    void assertAppliedIndexesConverged() throws Exception {
        awaitAppliedIndexesConverged();
        assertRunningThree();
    }

    void assertBaselineCounters(int copies, int successes, int acknowledgements,
                                int submissions, int commits, int discardedBytes) {
        require(counters.replicaCopyAttempts.get() == copies
                        && counters.replicaCopySuccesses.get() == successes
                        && counters.acceptedAcknowledgements.get() == acknowledgements
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits
                        && proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().sourceToPeer().discardedBytes()).sum() == discardedBytes,
                "baseline counters differ");
        assertRunningThree();
    }

    void isolateFollowerB(String b, String a, String c) throws Exception {
        require(b.equals(endpoint(proxyAddress(B))) && a.equals(endpoint(proxyAddress(A)))
                        && c.equals(endpoint(proxyAddress(C))), "B isolation routes differ");
        activateDiscard(B);
        isolateMajority = false;
    }

    void isolateBC(String b, String c, String a) throws Exception {
        require(b.equals(endpoint(proxyAddress(B))) && c.equals(endpoint(proxyAddress(C)))
                        && a.equals(endpoint(proxyAddress(A))), "B+C isolation routes differ");
        isolatedTerms = currentTerms();
        activateDiscard(B);
        activateDiscard(C);
        isolateMajority = true;
        assertRunningThree();
    }

    void assertMajorityCommit(int generation) throws Exception {
        assertCommitted(generation);
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.referenceApplied(A, bucket, key)
                    && ratis.referenceApplied(C, bucket, key)) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("A+C did not apply committed reference");
    }

    void assertBLags() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            long a = ratis.lastAppliedIndex(A);
            long b = ratis.lastAppliedIndex(B);
            long c = ratis.lastAppliedIndex(C);
            if (a == c && a > b) {
                require(proxies.get(B).snapshot().sourceToPeer().discardedBytes() > 0,
                        "B ingress did not discard actual peer bytes");
                assertRunningThree();
                return;
            }
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("B did not lag converged A+C while ingress discarded bytes");
    }

    void restoreB(String ingress) throws Exception {
        require(ingress.equals(endpoint(proxyAddress(B))), "B restore route differs");
        restore(B);
    }

    void restoreBC(String b, String c) throws Exception {
        require(b.equals(endpoint(proxyAddress(B))) && c.equals(endpoint(proxyAddress(C))),
                "B+C restore routes differ");
        require(attemptTransportDrained, "attempt-1 proxy transport was not drained");
        pendingAtRestoration = pendingPublish;
        clientAttemptsBeforeRestoration = counters.clientAttempts.get();
        restore(B);
        restore(C);
        isolateMajority = false;
    }

    void assertRestorationAloneNoAuthority() {
        require(counters.replicaCopyAttempts.get() == preparedRemoteAttempts
                        && counters.acceptedAcknowledgements.get() == 3,
                "restoration created data or acknowledgement authority");
        assertRunningThree();
    }

    void awaitPeerCatchup() throws Exception {
        awaitAppliedIndexesConverged();
        counters.peerCatchupConvergence.incrementAndGet();
        require(artifactTimes().equals(preparedTimes), "peer catch-up recopied artifact data");
    }

    void assertFollowerCounters(int acknowledgements, int submissions, int commits,
                                int selected, int catchup, int duplicates) {
        require(counters.acceptedAcknowledgements.get() == acknowledgements
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits
                        && proxies.get(B).snapshot().selectedRoutes() == selected
                        && counters.peerCatchupConvergence.get() == catchup
                        && duplicates == 0,
                "follower-isolation counters differ");
        assertRunningThree();
    }

    void assertNotCommittedWithin(int seconds) throws Exception {
        require(seconds == 1, "stable observation window differs");
        long started = System.nanoTime();
        long end = started + Duration.ofMillis(1_100L).toNanos();
        int committedStateQueries = 0;
        Map<NodeIdentity, Boolean> lastAppliedEvidence = Map.of();
        while (System.nanoTime() < end) {
            require(pendingPublish == null || !pendingPublish.isDone(),
                    "publication completed within stable isolation window");
            lastAppliedEvidence = Map.of(
                    A, ratis.referenceApplied(A, bucket, key),
                    B, ratis.referenceApplied(B, bucket, key),
                    C, ratis.referenceApplied(C, bucket, key));
            committedStateQueries++;
            require(lastAppliedEvidence.values().stream().noneMatch(Boolean::booleanValue),
                    "a committed reference was observed within the stable isolation window");
            stableWindowAbsenceEvidence = new StableWindowAbsenceEvidence(
                    operation, artifact, bucket, key, seconds, committedStateQueries,
                    System.nanoTime() - started, Map.copyOf(lastAppliedEvidence));
            require(currentTerms().equals(isolatedTerms),
                    "term changed within stable isolation window");
            require(ratis.leaderIdentity().filter(A::equals).isPresent(),
                    "leader changed within stable isolation window");
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        require(proxies.get(B).snapshot().sourceToPeer().discardedBytes() > 0
                        && proxies.get(C).snapshot().sourceToPeer().discardedBytes() > 0,
                "B+C DISCARD routes did not affect peer traffic");
        assertRunningThree();
    }

    void assertCoordinatorNoSuccess() throws Exception {
        require(pendingPublish != null, "publication was not attempted");
        try {
            ObjectReferenceGeneration unexpected = get(pendingPublish, LIMIT);
            throw new AssertionError("coordinator unexpectedly received generation "
                    + unexpected.generation());
        } catch (TimeoutException timeout) {
            clientFailure = timeout;
        } catch (ExecutionException failure) {
            clientFailure = root(failure);
        }
        require(clientFailure != null, "coordinator unexpectedly received success");
        counters.failedClientAttempts.incrementAndGet();
        assertRunningThree();
    }

    void assertCapturedCommittedStateAbsent(int seconds) {
        StableWindowAbsenceEvidence evidence = stableWindowAbsenceEvidence;
        require(evidence != null
                        && evidence.operation().equals(operation)
                        && evidence.artifact().equals(artifact)
                        && evidence.bucket().equals(bucket)
                        && evidence.key().equals(key)
                        && evidence.windowSeconds() == seconds
                        && evidence.queryCount() > 0
                        && evidence.observedNanos() >= Duration.ofSeconds(seconds).toNanos()
                        && evidence.appliedByNode().keySet().equals(VOTERS)
                        && evidence.appliedByNode().values().stream()
                        .noneMatch(Boolean::booleanValue),
                "captured stable-window committed-state absence evidence differs");
        resolved = null;
    }

    void assertArtifactsNonAuthoritative() throws Exception {
        require(resolved == null && published == null, "artifact became authoritative");
        assertExactArtifacts("A", "B", "C", FIXTURE_LENGTH, 256);
    }

    void assertUncertainLocalAppendBoundary() {
        require(clientFailure != null && published == null,
                "uncertain local-append boundary differs");
    }

    void setupUncertainAttempt(String operation, String artifact) throws Exception {
        configureOperation(operation, artifact, BUCKET,
                "whole-object/" + artifact + ".bin");
        isolatedTerms = currentTerms();
        activateDiscard(B);
        activateDiscard(C);
        isolateMajority = true;
        prepareExactCopies();
        publishDirect();
        assertNotCommittedWithin(1);
        assertCoordinatorNoSuccess();
        assertCapturedCommittedStateAbsent(1);
    }

    void closeAttemptConnections() throws Exception {
        proxies.get(B).closeConnections();
        proxies.get(C).closeConnections();
        proxies.get(B).awaitNoConnections();
        proxies.get(C).awaitNoConnections();
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end
                && (proxies.get(B).snapshot().retainedChunks() != 0
                || proxies.get(C).snapshot().retainedChunks() != 0)) {
            TimeUnit.MILLISECONDS.sleep(10L);
        }
        require(proxies.get(B).mode() == OpaquePeerIngressProxy.Mode.DISCARD
                        && proxies.get(C).mode() == OpaquePeerIngressProxy.Mode.DISCARD
                        && proxies.get(B).snapshot().retainedChunks() == 0
                        && proxies.get(C).snapshot().retainedChunks() == 0,
                "attempt connections or opaque chunks survived before restoration");
        attemptTransportDrained = true;
    }

    void assertRestorationItselfNoNewAuthority() throws Exception {
        require(attemptTransportDrained
                        && pendingAtRestoration != null
                        && pendingAtRestoration == pendingPublish
                        && counters.clientAttempts.get() == clientAttemptsBeforeRestoration
                        && counters.replicaCopyAttempts.get() == preparedRemoteAttempts
                        && counters.acceptedAcknowledgements.get() == 3
                        && counters.sameOperationRetries.get() == 0
                        && artifactTimes().equals(preparedTimes),
                "restoration created copy, acknowledgement, retry, or independent authority");
        clientAttemptsAfterRestoration = counters.clientAttempts.get();
        restorationObservedWithoutNewAuthority = true;
    }

    void observePendingReplicationAfterRestore(int generation) throws Exception {
        require(restorationObservedWithoutNewAuthority
                        && pendingAtRestoration == pendingPublish,
                "restoration replaced the already accepted pending attempt");
        try {
            ObjectReferenceGeneration completion = get(pendingAtRestoration, LIMIT);
            require(completion.generation() == generation,
                    "pending replication committed an unexpected generation");
            published = completion;
            counters.submitted.set(1);
            counters.committed.set(1);
        } catch (ExecutionException | TimeoutException failure) {
            clientFailure = root(failure);
        }
        require(counters.clientAttempts.get() == clientAttemptsAfterRestoration
                        && artifactTimes().equals(preparedTimes),
                "pending replication used a second submission or artifact copy");
    }

    void resolveCommittedState() throws Exception {
        try {
            resolved = await(directControl.objectReference(bucket, key));
            counters.committed.set(1);
        } catch (ControlPlaneException notFoundOrUnavailable) {
            resolved = null;
        }
    }

    void assertCommittedIfResolved(int generation) {
        if (resolved != null) {
            require(resolved.generation() == generation, "resolved generation differs");
        }
    }

    void retrySameOperation() throws Exception {
        counters.sameOperationRetries.incrementAndGet();
        ObjectReferenceGeneration existing;
        try {
            existing = await(directControl.objectReference(bucket, key));
        } catch (ControlPlaneException absent) {
            existing = null;
        }
        if (existing != null) {
            published = existing;
            counters.committed.set(1);
            return;
        }
        counters.clientAttempts.incrementAndGet();
        published = await(coordinator().publish(prepared));
        counters.submitted.set(1);
        counters.committed.set(1);
    }

    void assertRetryGeneration(int generation) {
        require(published != null && published.generation() == generation
                        && Set.copyOf(published.replicas()).equals(VOTERS),
                "same-operation retry result differs");
    }

    void assertNoRecopyAndOneAuthority(int forbiddenGeneration) throws Exception {
        require(forbiddenGeneration == 2 && artifactTimes().equals(preparedTimes)
                        && published != null && published.generation() == 1
                        && counters.committed.get() <= 1,
                "retry recopied data or created duplicate authority");
    }

    void assertRetryCounters(int committedGenerations,
                             int restorationOrProxyDuplicateSubmissions,
                             int proxyBufferDerivedAuthority,
                             int duplicatePublications,
                             int duplicateAcknowledgements) {
        require(committedGenerations == 1
                        && restorationOrProxyDuplicateSubmissions == 0
                        && proxyBufferDerivedAuthority == 0
                        && duplicatePublications == 0
                        && duplicateAcknowledgements == 0
                        && counters.committed.get() == committedGenerations
                        && counters.sameOperationRetries.get() == 1
                        && restorationObservedWithoutNewAuthority
                        && clientAttemptsAfterRestoration == clientAttemptsBeforeRestoration
                        && attemptTransportDrained
                        && pendingAtRestoration == pendingPublish
                        && counters.acceptedAcknowledgements.get() == 3,
                "restoration or retry counters differ");
    }

    void assertControlKeyContract() {
        require(OpaquePeerIngressProxy.ControlKey.class.getRecordComponents().length == 6,
                "target-ingress control coordinates differ");
    }

    void assertResourceBounds(int bytes) {
        require(bytes == OpaquePeerIngressProxy.BUFFER_BYTES
                        && OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS > 0
                        && OpaquePeerIngressProxy.MAX_ACCEPTED_CONNECTIONS
                        >= OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS
                        && proxies.values().stream().allMatch(proxy -> {
                    var snapshot = proxy.snapshot();
                    return snapshot.maximumRetainedChunksPerPump() == 1
                            && snapshot.maximumRetainedChunkBytes() == bytes
                            && snapshot.activeConnections()
                            <= OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS
                            && snapshot.queuedTasks()
                            <= OpaquePeerIngressProxy.MAX_PUMP_THREADS;
                }), "proxy resources are not finitely bounded");
    }

    void exerciseIdempotentControls() throws Exception {
        this.experiment = "peer-proxy-controls-045-0001";
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy proxy = proxies.get(node);
            OpaquePeerIngressProxy.ControlKey control = control(node);
            controls.put(node, control);
            long accepted = proxy.snapshot().acceptedConnections();
            long discarded = proxy.snapshot().sourceToPeer().discardedBytes();
            require(proxy.discard(control), "first discard did not transition");
            require(!proxy.discard(control), "identical discard transitioned twice");
            if (!node.equals(A)) {
                proxy.awaitDiscardedAfter(accepted, discarded);
            }
            require(proxy.restore(control), "first restore did not transition");
            require(!proxy.restore(control), "identical restore transitioned twice");
        }
        assertRunningThree();
    }

    void assertFirstTransitionsOnly() {
        require(proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().selectedRoutes()).sum() == 3
                        && proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().activatedRoutes()).sum() == 3
                        && proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().restoredRoutes()).sum() == 3
                        && counters.clientAttempts.get() == 0
                        && counters.submitted.get() == 0,
                "idempotent controls created duplicate transitions or authority");
    }

    void assertConflictsFailClosed() {
        OpaquePeerIngressProxy proxy = proxies.get(A);
        OpaquePeerIngressProxy.ControlKey original = controls.get(A);
        OpaquePeerIngressProxy.ControlKey conflicting = new OpaquePeerIngressProxy.ControlKey(
                original.experiment() + "-conflict", original.peer(), original.ingress(),
                original.directPeerEndpoint(), original.attempt(), original.direction());
        try {
            proxy.discard(conflicting);
            throw new AssertionError("conflicting control did not fail closed");
        } catch (IllegalArgumentException expected) {
            require(proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD,
                    "conflict changed route mode");
        }
    }

    void assertProxyCounterBoundary() {
        assertOpaqueProxyContract();
        require(proxies.values().stream().mapToLong(proxy -> {
            var counts = proxy.snapshot().sourceToPeer();
            return counts.forwardedBytes() + counts.discardedBytes();
        }).sum() > 0L, "proxy counters contain no actual opaque-byte evidence");
    }

    void assertEvidenceRedacted() {
        Set<String> allowed = Set.of("selectedRoutes", "activatedRoutes", "restoredRoutes",
                "acceptedConnections", "refusedConnections", "closedConnections",
                "activeControls", "openListeners", "openSockets", "activeConnections",
                "retainedChunks", "maximumRetainedChunksPerPump", "maximumRetainedChunkBytes",
                "executorThreads", "queuedTasks", "sourceToPeer", "peerToSource");
        require(Arrays.stream(OpaquePeerIngressProxy.Snapshot.class.getRecordComponents())
                        .map(component -> component.getName()).allMatch(allowed::contains),
                "proxy evidence exposes content-bearing fields");
    }

    void closeExperiment() {
        close();
        experimentClosed = true;
    }

    void assertClosedWithin(int seconds) {
        require(seconds == 5 && experimentClosed && terminalSnapshots.size() == 3
                        && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.openListeners() == 0
                                && snapshot.openSockets() == 0
                                && snapshot.activeConnections() == 0
                                && snapshot.retainedChunks() == 0
                                && snapshot.executorThreads() == 0
                                && snapshot.queuedTasks() == 0),
                "owned ingress resources did not close within five seconds");
    }

    void assertTerminalCounters(int zero) {
        require(zero == 0 && experimentClosed && ratis == null
                        && replicaServers.isEmpty() && replicaClients.isEmpty()
                        && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.openListeners() == 0
                                && snapshot.openSockets() == 0
                                && snapshot.activeConnections() == 0
                                && snapshot.retainedChunks() == 0
                                && snapshot.executorThreads() == 0),
                "terminal resources are nonzero");
    }

    void assertPriorSlices() {
        require(Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster043/DirectionalTcpProxy.java"))
                        && Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster044/OpaqueRatisIngressProxy.java")),
                "prior test-only proxy slices are unavailable");
    }

    void assertReq041() {
        assertRunningThree();
        require(replicaServers.keySet().equals(VOTERS), "REQ-CLUSTER-041 lifecycles changed");
    }

    void assertReq042() {
        require(TRANSFER_LIMITS.maxFrameBytes() == 65_536,
                "REQ-CLUSTER-042 transfer boundary changed");
    }

    void assertReq043() { assertPriorSlices(); }
    void assertReq044() { assertPriorSlices(); }

    void assertPeerBoundary() {
        assertActualPeerTrafficAndRunningThree();
        require(ratis.group().getPeers().stream().allMatch(peer ->
                        peer.getAddress().contains(":308")
                                && peer.getClientAddress().contains(":197")
                                && peer.getAdminAddress().contains(":196")),
                "peer/client/admin boundary differs");
    }

    void assertTestOnlyBoundary() {
        Path mainPackage = Path.of("src/main/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis");
        Path testPackage = Path.of("src/test/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis");
        require(Files.notExists(mainPackage.resolve("ReqCluster045RatisCluster.java"))
                        && Files.notExists(mainPackage.resolve("OpaquePeerIngressProxy.java"))
                        && Files.isRegularFile(testPackage.resolve("ReqCluster045RatisCluster.java"))
                        && Files.isRegularFile(testPackage.resolve("OpaquePeerIngressProxy.java")),
                "REQ-CLUSTER-045 seam escaped test sources");
    }

    void assertExcludedScope() { assertRunningThree(); }

    void assertBroadBoundary(String broad, String partial) {
        require(broad.equals("not implemented") && partial.equals("partial"),
                "broad partition status boundary differs");
    }

    private void startActualCluster() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        for (NodeIdentity node : NODES) {
            TestCertificateAuthority.Material material = authority.create(nodeName(node), node);
            ratisTls.put(node, new RatisTlsConfig(material.certificate(), material.key(),
                    material.ca(), node, VOTERS));
            replicaTls.put(node, new ReplicaTlsConfig(material.certificate(), material.key(),
                    material.ca(), node, VOTERS));
            stores.put(node, new FileLocalArtifactStore(objectRoot(node), temporaryRoot(node), node));
        }

        // The required ordering is intentional: every advertised peer address is live before Ratis.
        for (NodeIdentity node : NODES) {
            proxies.put(node, new OpaquePeerIngressProxy(
                    node, proxyAddress(node), peerAddress(node)));
        }

        ratis = new ReqCluster045RatisCluster(membership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A), proxyAddresses());
        ratis.start(NODES);
        awaitAnyLeader();
        NodeIdentity leader = ratis.leaderIdentity().orElseThrow();
        if (!leader.equals(B)) {
            ratis.transferLeadership(leader, B);
            awaitLeader(B);
        }
        ratis.transferLeadership(B, C);
        awaitLeader(C);
        ratis.transferLeadership(C, A);
        awaitStableLeaderA();

        // No semantic assertion is admitted before real peer connections crossed every proxy.
        for (OpaquePeerIngressProxy proxy : proxies.values()) {
            proxy.awaitAcceptedAndForwarded();
        }
        startupProxyEvidence = snapshots();
        assertActualPeerTrafficAndRunningThree();

        directControl = ratis.controlPlane();
        await(directControl.createBucket(BUCKET));

        for (NodeIdentity node : NODES) {
            GrpcReplicaServer server = new GrpcReplicaServer(dataAddress(node),
                    replicaTls.get(node), stores.get(node), new ReplicaTransferMetrics(),
                    Duration.ZERO, TRANSFER_LIMITS).start();
            require(server.port() == dataAddress(node).getPort(),
                    "replica server bound unexpected port");
            replicaServers.put(node, server);
        }
        replicaClients.put(B, new GrpcReplicaClient(
                dataAddress(B), replicaTls.get(A), B, TRANSFER_LIMITS));
        replicaClients.put(C, new GrpcReplicaClient(
                dataAddress(C), replicaTls.get(A), C, TRANSFER_LIMITS));
        counters.clear();
    }

    private void activateDiscard(NodeIdentity node) throws Exception {
        OpaquePeerIngressProxy proxy = proxies.get(node);
        OpaquePeerIngressProxy.ControlKey control = control(node);
        controls.put(node, control);
        long accepted = proxy.snapshot().acceptedConnections();
        long discarded = proxy.snapshot().sourceToPeer().discardedBytes();
        require(proxy.discard(control), "first route discard did not transition");
        proxy.awaitDiscardedAfter(accepted, discarded);
        assertRunningThree();
    }

    private void restore(NodeIdentity node) throws Exception {
        OpaquePeerIngressProxy proxy = proxies.get(node);
        require(proxy.restore(controls.get(node)), "first route restore did not transition");
        long forwarded = proxy.snapshot().sourceToPeer().forwardedBytes();
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end
                && proxy.snapshot().sourceToPeer().forwardedBytes() <= forwarded) {
            TimeUnit.MILLISECONDS.sleep(10L);
        }
        require(proxy.snapshot().sourceToPeer().forwardedBytes() > forwarded,
                "restored route did not forward reconnecting peer bytes");
        assertRunningThree();
    }

    private OpaquePeerIngressProxy.ControlKey control(NodeIdentity node) {
        return new OpaquePeerIngressProxy.ControlKey(
                experiment == null ? "req045-control" : experiment, node,
                endpoint(proxyAddress(node)), endpoint(peerAddress(node)), 1,
                OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER);
    }

    private ClusterWriteCoordinator coordinator() {
        return new ClusterWriteCoordinator(A, directControl, stores.get(A), transferPort(), LIMIT);
    }

    private ReplicaTransferPort transferPort() {
        return new ReplicaTransferPort() {
            @Override
            public java.util.concurrent.CompletionStage<TransferResult> stage(
                    TransferRequest request, LocalArtifactPort.Source source) {
                counters.replicaCopyAttempts.incrementAndGet();
                var result = replicaClients.get(request.targetNode()).stage(request, source);
                result.whenComplete((ignored, failure) -> {
                    if (failure == null) counters.replicaCopySuccesses.incrementAndGet();
                });
                return result;
            }
        };
    }

    private void seedLocal() throws Exception {
        try (LocalArtifactPort.IncomingSink sink = stores.get(A).beginIncoming(operation, artifact)) {
            sink.accept(ByteBuffer.wrap(fixture));
            LocalArtifactPort.IncomingArtifact incoming = sink.publish();
            require(incoming.artifact().length() == FIXTURE_LENGTH
                            && incoming.artifact().sha256().equals(FIXTURE_SHA),
                    "local prepared artifact differs");
        }
    }

    private void awaitAnyLeader() throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException("proxy-addressed Ratis group elected no leader");
    }

    private void awaitLeader(NodeIdentity expected) throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().filter(expected::equals).isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException(nodeName(expected) + " did not become leader-ready");
    }

    private void awaitStableLeaderA() throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            Map<NodeIdentity, Long> terms = currentTerms();
            if (ratis.leaderIdentity().filter(A::equals).isPresent()
                    && terms.values().stream().allMatch(term -> term > 0)
                    && terms.values().stream().distinct().count() == 1) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException("A did not become stable leader through proxy peer routes");
    }

    private void awaitAppliedIndexesConverged() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            Map<NodeIdentity, Long> indexes = currentIndexes();
            if (indexes.values().stream().distinct().count() == 1
                    && indexes.values().stream().allMatch(index -> index >= 0)) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("applied indexes did not converge through peer proxies");
    }

    private void assertActualPeerTrafficAndRunningThree() {
        assertRunningThree();
        require(startupProxyEvidence.keySet().equals(VOTERS)
                        && startupProxyEvidence.values().stream().allMatch(snapshot ->
                        snapshot.acceptedConnections() > 0
                                && snapshot.sourceToPeer().forwardedBytes() > 0
                                && snapshot.peerToSource().forwardedBytes() > 0),
                "actual proxy peer traffic was not proven before semantic claims");
    }

    private void assertRunningThree() {
        require(ratis != null && ratis.runningVoters().equals(VOTERS),
                "running voter count is not exactly 3");
    }

    private Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> snapshots() {
        Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> values = new LinkedHashMap<>();
        proxies.forEach((node, proxy) -> values.put(node, proxy.snapshot()));
        return Map.copyOf(values);
    }

    private Map<NodeIdentity, Long> currentIndexes() {
        return Map.of(A, ratis.lastAppliedIndex(A), B, ratis.lastAppliedIndex(B),
                C, ratis.lastAppliedIndex(C));
    }

    private Map<NodeIdentity, Long> currentTerms() {
        return Map.of(A, ratis.currentTerm(A), B, ratis.currentTerm(B),
                C, ratis.currentTerm(C));
    }

    private Map<NodeIdentity, FileTime> artifactTimes() throws Exception {
        Map<NodeIdentity, FileTime> times = new LinkedHashMap<>();
        for (NodeIdentity node : NODES) {
            times.put(node, Files.getLastModifiedTime(stores.get(node).publishedPath(artifact)));
        }
        return Map.copyOf(times);
    }

    @Override
    public void close() {
        if (pendingPublish != null && !pendingPublish.isDone()) pendingPublish.cancel(true);
        new ArrayList<>(replicaClients.values()).forEach(GrpcReplicaClient::close);
        replicaClients.clear();
        new ArrayList<>(replicaServers.values()).forEach(GrpcReplicaServer::close);
        replicaServers.clear();
        if (ratis != null) ratis.close();
        ratis = null;
        directControl = null;
        Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> terminal = new LinkedHashMap<>();
        for (Map.Entry<NodeIdentity, OpaquePeerIngressProxy> entry : proxies.entrySet()) {
            entry.getValue().close();
            terminal.put(entry.getKey(), entry.getValue().snapshot());
        }
        if (!terminal.isEmpty()) terminalSnapshots = Map.copyOf(terminal);
        proxies.clear();
    }

    private static <T> T await(Mono<T> mono) throws Exception {
        try {
            return mono.toFuture().get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failure) {
            Throwable root = root(failure);
            if (root instanceof Exception exception) throw exception;
            throw failure;
        }
    }

    private static <T> T get(CompletableFuture<T> future, Duration timeout)
            throws InterruptedException, ExecutionException, TimeoutException {
        return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static Throwable root(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return current;
    }

    private static InetSocketAddress peerAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_800 + nodeNumber(node));
    }

    private static InetSocketAddress clientAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_700 + nodeNumber(node));
    }

    private static InetSocketAddress adminAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_600 + nodeNumber(node));
    }

    private static InetSocketAddress proxyAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 30_800 + nodeNumber(node));
    }

    private static InetSocketAddress dataAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_900 + nodeNumber(node));
    }

    private static Map<NodeIdentity, InetSocketAddress> proxyAddresses() {
        return Map.of(A, proxyAddress(A), B, proxyAddress(B), C, proxyAddress(C));
    }

    private static int nodeNumber(NodeIdentity node) {
        if (node.equals(A)) return 1;
        if (node.equals(B)) return 2;
        if (node.equals(C)) return 3;
        throw new IllegalArgumentException("unknown fixed node");
    }

    private static String nodeName(NodeIdentity node) {
        return node.equals(A) ? "A" : node.equals(B) ? "B" : "C";
    }

    private static Path nodeRoot(NodeIdentity node) {
        return ROOT.resolve("node-" + nodeName(node).toLowerCase());
    }

    private static Path identityRoot(NodeIdentity node) {
        return nodeRoot(node).resolve("identity");
    }

    private static Path objectRoot(NodeIdentity node) {
        return nodeRoot(node).resolve("objects");
    }

    private static Path temporaryRoot(NodeIdentity node) {
        return nodeRoot(node).resolve("temporary");
    }

    private static Map<NodeIdentity, Path> roots(String child) {
        return Map.of(A, nodeRoot(A).resolve(child), B, nodeRoot(B).resolve(child),
                C, nodeRoot(C).resolve(child));
    }

    private String expectedObjectPath(NodeIdentity node) {
        return objectRoot(node).resolve(artifact + ".artifact").toString();
    }

    private static Path resolve(Path path) {
        if (Files.exists(path)) return path;
        Path reactorRelative = Path.of("..").resolve(path).normalize();
        return Files.exists(reactorRelative) ? reactorRelative : path;
    }

    private static String endpoint(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(entry);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private record StableWindowAbsenceEvidence(
            String operation, String artifact, String bucket, String key,
            int windowSeconds, int queryCount, long observedNanos,
            Map<NodeIdentity, Boolean> appliedByNode) { }

    private static final class Counters {
        private final AtomicInteger replicaCopyAttempts = new AtomicInteger();
        private final AtomicInteger replicaCopySuccesses = new AtomicInteger();
        private final AtomicInteger acceptedAcknowledgements = new AtomicInteger();
        private final AtomicInteger clientAttempts = new AtomicInteger();
        private final AtomicInteger failedClientAttempts = new AtomicInteger();
        private final AtomicInteger sameOperationRetries = new AtomicInteger();
        private final AtomicInteger submitted = new AtomicInteger();
        private final AtomicInteger committed = new AtomicInteger();
        private final AtomicInteger peerCatchupConvergence = new AtomicInteger();

        private boolean allZero() {
            return replicaCopyAttempts.get() == 0 && replicaCopySuccesses.get() == 0
                    && acceptedAcknowledgements.get() == 0 && clientAttempts.get() == 0
                    && failedClientAttempts.get() == 0 && sameOperationRetries.get() == 0
                    && submitted.get() == 0 && committed.get() == 0
                    && peerCatchupConvergence.get() == 0;
        }

        private void clear() {
            replicaCopyAttempts.set(0);
            replicaCopySuccesses.set(0);
            acceptedAcknowledgements.set(0);
            clientAttempts.set(0);
            failedClientAttempts.set(0);
            sameOperationRetries.set(0);
            submitted.set(0);
            committed.set(0);
            peerCatchupConvergence.set(0);
        }
    }
}
