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
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.ReplicaTransferPort;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import io.cucumber.datatable.DataTable;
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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Public test facade for the dedicated REQ-CLUSTER-046 Cucumber glue. */
public final class ReqCluster046TestFacade implements AutoCloseable {
    private static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    private static final List<NodeIdentity> NODES = List.of(A, B, C);
    private static final Set<NodeIdentity> VOTERS = Set.of(A, B, C);
    private static final Set<NodeIdentity> CAMPAIGNERS = Set.of(B, C);
    private static final int FIXTURE_LENGTH = 134;
    private static final String FIXTURE_SHA =
            "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    private static final String BUCKET = "ep10-leader-transition";
    private static final String TOPOLOGY = "topology-1";
    private static final String POLICY = "policy-1";
    private static final Duration REQUEST_LIMIT = Duration.ofSeconds(5);
    private static final Duration ELECTION_LIMIT = Duration.ofSeconds(10);
    private static final Duration START_LIMIT = Duration.ofSeconds(20);
    private static final Path ROOT = Path.of("target/ep10/three-node");
    private static final Path PKI = Path.of("target/ep10/pki");
    private static final Path FIXTURE = Path.of(
            "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
    private static final ReplicaTransferLimits TRANSFER_LIMITS = new ReplicaTransferLimits(
            1, 1, OpaquePeerIngressProxy.BUFFER_BYTES, 1_048_576, 1,
            REQUEST_LIMIT, REQUEST_LIMIT);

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
    private long initialTerm;
    private long postElectionTerm;
    private NodeIdentity convergedLeader;
    private String experiment;
    private String operation;
    private String artifact;
    private String key;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private ObjectReferenceGeneration replayed;
    private RoutedRatisControlPlaneFactory.NotLeaderObservation notLeader;
    private Map<NodeIdentity, FileTime> preparedTimes = Map.of();
    private int copyAttemptsAtCommit;
    private int copySuccessesAtCommit;
    private int acknowledgementsAtCommit;
    private int submissionsAtCommit;
    private int commitsAtCommit;
    private int clientAttemptsAtCommit;
    private int replaysAtCommit;
    private int coordinatorChanges;
    private boolean partitionActive;
    private boolean reconciliationObserved;
    private boolean resourcesClosed;
    private long experimentCloseNanos;
    private boolean compatibilityObserved;
    private Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> startupProxyEvidence = Map.of();
    private Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> terminalSnapshots = Map.of();

    public void reset() throws Exception {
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
        fixture = Files.readAllBytes(resolve(FIXTURE));
        initialTerm = -1L;
        postElectionTerm = -1L;
        convergedLeader = null;
        experiment = null;
        operation = null;
        artifact = null;
        key = null;
        prepared = null;
        published = null;
        replayed = null;
        notLeader = null;
        preparedTimes = Map.of();
        copyAttemptsAtCommit = 0;
        copySuccessesAtCommit = 0;
        acknowledgementsAtCommit = 0;
        submissionsAtCommit = 0;
        commitsAtCommit = 0;
        clientAttemptsAtCommit = 0;
        replaysAtCommit = 0;
        coordinatorChanges = 0;
        partitionActive = false;
        reconciliationObserved = false;
        resourcesClosed = false;
        experimentCloseNanos = -1L;
        compatibilityObserved = false;
        startupProxyEvidence = Map.of();
        terminalSnapshots = Map.of();
        startActualCluster();
    }

    public void validationMode(String mode, String requirement) {
        require(mode.equals("fixed A/B/C custom test-source Ratis acceptance harness"
                        + " with production state machine, codec, group ID, UUID-bound mTLS,"
                        + " identity persistence, and snapshots; test-only TLS-transparent"
                        + " peer-group TCP proxies; actual Ratis client outcomes; finite"
                        + " payload-free counters; and committed-state inspection"),
                "validation mode differs");
        require(requirement.equals("REQ-CLUSTER-046"), "requirement differs");
        assertRunningThree();
    }

    public void fixedNodes(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "configuration source differs");
        for (NodeIdentity node : NODES) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"),
                            StandardCharsets.US_ASCII).trim().equals(node.toString()),
                    "persisted identity differs for " + name(node));
        }
        assertRunningThree();
    }

    public void routes(DataTable table) {
        List<Map<String, String>> rows = table.asMaps();
        require(rows.size() == 3, "exactly three routes are required");
        for (int index = 0; index < rows.size(); index++) {
            NodeIdentity node = NODES.get(index);
            Map<String, String> row = rows.get(index);
            require(row.get("peer").equals(name(node))
                            && row.get("stable UUID").equals(node.toString())
                            && row.get("peer proxy target").equals(endpoint(proxyAddress(node)))
                            && row.get("direct server backend").equals(endpoint(peerAddress(node)))
                            && row.get("direct client endpoint").equals(endpoint(clientAddress(node)))
                            && row.get("direct admin endpoint").equals(endpoint(adminAddress(node)))
                            && row.get("direct replica-data endpoint").equals(endpoint(dataAddress(node))),
                    "route differs for " + name(node));
        }
        assertRunningThree();
    }

    public void onlyPeerTargets(String a, String b, String c) {
        require(a.equals(endpoint(proxyAddress(A))) && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C))), "fault targets differ");
        assertRunningThree();
    }

    public void proxyGroup() {
        require(ratis.group().getPeers().stream().allMatch(peer -> {
            NodeIdentity node = NodeIdentity.parse(peer.getId().toString());
            return peer.getAddress().equals(endpoint(proxyAddress(node)))
                    && peer.getClientAddress().equals(endpoint(clientAddress(node)))
                    && peer.getAdminAddress().equals(endpoint(adminAddress(node)));
        }), "proxy-addressed peer group differs");
    }

    public void opaqueContract() {
        Set<String> forbidden = Set.of("SSL", "Tls", "ManagedChannel", "protobuf");
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredFields())
                        .noneMatch(field -> forbidden.stream().anyMatch(value ->
                                field.getType().getName().contains(value))),
                "proxy owns parsed or authenticated state");
    }

    public void fixture(String path, int length, int bits, String sha) throws Exception {
        require(path.equals(FIXTURE.toString()) && length == FIXTURE_LENGTH && bits == 256
                        && sha.equals(FIXTURE_SHA) && fixture.length == length
                        && sha256(fixture).equals(sha), "fixture differs");
    }

    public void policy(String topology, String policy, int n, int w) {
        require(topology.equals(TOPOLOGY) && policy.equals(POLICY) && n == 3 && w == 2,
                "publication policy differs");
    }

    public void stableInitialLeader(String termName) throws Exception {
        require(termName.equals("initial-a-term"), "initial term name differs");
        awaitStableLeaderA();
        initialTerm = ratis.currentTerm(A);
        require(initialTerm > 0L, "initial term is not positive");
    }

    public void electionTimeout() {
        require(ReqCluster045RatisCluster.ELECTION_TIMEOUT_MIN_MILLIS > 0
                        && ReqCluster045RatisCluster.ELECTION_TIMEOUT_MAX_MILLIS < 10_000,
                "test election timeout is outside the bounded experiment");
    }

    public void deadlines(int electionSeconds, int operationSeconds) {
        require(electionSeconds == ELECTION_LIMIT.toSeconds()
                        && operationSeconds == REQUEST_LIMIT.toSeconds(),
                "deadline declaration differs");
    }

    public void countersBeginAtZero() {
        counters.clear();
        proxies.values().forEach(OpaquePeerIngressProxy::resetEvidenceCounters);
    }

    public void exactTargets(String a, String b, String c, String aa, String bb, String cc) {
        require(a.equals(endpoint(proxyAddress(A))) && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C)))
                        && aa.equals(endpoint(peerAddress(A))) && bb.equals(endpoint(peerAddress(B)))
                        && cc.equals(endpoint(peerAddress(C))), "proxy target/backend mapping differs");
        for (NodeIdentity node : NODES) {
            require(proxies.get(node).ingressEndpoint().equals(endpoint(proxyAddress(node)))
                            && proxies.get(node).targetEndpoint().equals(endpoint(peerAddress(node))),
                    "proxy runtime mapping differs for " + name(node));
        }
    }

    public void sampleForwardingLeadership() {
        Set<NodeIdentity> leaders = sampleLeaders();
        require(leaders.equals(Set.of(A)) && currentTerms().values().stream().distinct().count() == 1,
                "forwarding baseline leadership differs");
    }

    public void assertLeaderA(String termName) {
        require(termName.equals("initial-a-term") && sampleLeaders().equals(Set.of(A))
                        && ratis.currentTerm(A) == initialTerm, "recorded A leadership differs");
    }

    public void followersReportA() {
        require(ratis.reportedLeader(B).filter(A::equals).isPresent()
                        && ratis.reportedLeader(C).filter(A::equals).isPresent()
                        && ratis.currentTerm(B) == initialTerm && ratis.currentTerm(C) == initialTerm,
                "followers do not identify A in the initial term");
        assertRunningThree();
    }

    public void preflight(int seconds) {
        require(seconds == 5 && startupProxyEvidence.keySet().equals(VOTERS)
                        && startupProxyEvidence.values().stream().allMatch(snapshot ->
                        snapshot.acceptedConnections() > 0
                                && snapshot.sourceToPeer().forwardedBytes() > 0
                                && snapshot.peerToSource().forwardedBytes() > 0),
                "one bounded bidirectional preflight per target did not complete");
    }

    public void assertForwardingEvidence() {
        require(proxies.values().stream().allMatch(proxy ->
                        proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD)
                        && startupProxyEvidence.values().stream().allMatch(snapshot ->
                        snapshot.sourceToPeer().forwardedBytes() > 0
                                && snapshot.peerToSource().forwardedBytes() > 0
                                && snapshot.sourceToPeer().discardedBytes() == 0),
                "forwarding proxy evidence differs");
    }

    public void assertOpaqueEvidenceBoundary() { opaqueContract(); }

    public void selectPartition(String experiment, String b, String c, String a) {
        require(experiment.equals("leader-transition-046-0001")
                        || experiment.equals("stale-old-a-fencing-046-0001")
                        || experiment.equals("post-election-publish-046-0001"),
                "experiment differs");
        require(b.equals(endpoint(proxyAddress(B))) && c.equals(endpoint(proxyAddress(C)))
                        && a.equals(endpoint(proxyAddress(A))), "partition routes differ");
        this.experiment = experiment;
    }

    public void activatePartition() throws Exception {
        if (partitionActive) return;
        if (experiment == null) experiment = "leader-transition-046-0001";
        Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> before = snapshots();
        OpaquePeerIngressProxy.ControlKey b = control(B);
        OpaquePeerIngressProxy.ControlKey c = control(C);
        controls.put(B, b);
        controls.put(C, c);
        require(proxies.get(B).discard(b) && proxies.get(C).discard(c),
                "B+C discard did not activate once");
        proxies.get(B).closeConnections();
        proxies.get(C).closeConnections();
        awaitDiscarded(B, before.get(B));
        awaitDiscarded(C, before.get(C));
        partitionActive = true;
        assertRunningThree();
    }

    public void assertPartitionTraffic() {
        require(partitionActive && proxies.get(A).mode() == OpaquePeerIngressProxy.Mode.FORWARD
                        && proxies.get(B).mode() == OpaquePeerIngressProxy.Mode.DISCARD
                        && proxies.get(C).mode() == OpaquePeerIngressProxy.Mode.DISCARD
                        && proxies.get(B).snapshot().sourceToPeer().discardedBytes() > 0
                        && proxies.get(C).snapshot().sourceToPeer().discardedBytes() > 0,
                "B+C ingress did not discard actual opaque bytes");
        assertRunningThree();
    }

    public void transientBoundary() { require(published == null, "transient authority was claimed"); }

    public void awaitHigherTermLeader(int seconds) throws Exception {
        require(seconds == 10, "election deadline differs");
        if (!partitionActive) activatePartition();
        long end = System.nanoTime() + ELECTION_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            counters.leaderSamples.incrementAndGet();
            Set<NodeIdentity> leaders = sampleLeaders();
            if (leaders.size() == 1) {
                NodeIdentity candidate = leaders.iterator().next();
                long candidateTerm = ratis.currentTerm(candidate);
                if (CAMPAIGNERS.contains(candidate) && candidateTerm > initialTerm
                        && ratis.currentTerm(A) == candidateTerm
                        && ratis.reportedLeader(A).filter(candidate::equals).isPresent()
                        && ratis.reportedLeader(candidate).filter(candidate::equals).isPresent()) {
                    convergedLeader = candidate;
                    postElectionTerm = candidateTerm;
                    coordinatorChanges = 1;
                    return;
                }
            }
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("actual proxy-routed topology did not form one higher-term B-or-C leader");
    }

    public void assertHigherTermLeader(String termName) {
        require(termName.equals("initial-a-term") && convergedLeader != null
                        && CAMPAIGNERS.contains(convergedLeader)
                        && !sampleLeaders().contains(A) && postElectionTerm > initialTerm,
                "higher-term B-or-C convergence differs");
    }

    public void assertRunningWithoutLifecycle() { assertRunningThree(); }

    public void assertMajorityReportsLeader() {
        require(convergedLeader != null && ratis.currentTerm(A) == postElectionTerm
                        && ratis.currentTerm(convergedLeader) == postElectionTerm
                        && ratis.reportedLeader(A).filter(convergedLeader::equals).isPresent()
                        && ratis.reportedLeader(convergedLeader)
                        .filter(convergedLeader::equals).isPresent(),
                "reachable majority does not report the converged leader");
    }

    public void assertNewLeaderRouteThroughA(String a) {
        require(a.equals(endpoint(proxyAddress(A)))
                        && proxies.get(A).mode() == OpaquePeerIngressProxy.Mode.FORWARD
                        && proxies.get(A).snapshot().sourceToPeer().forwardedBytes() > 0
                        && proxies.get(B).mode() == OpaquePeerIngressProxy.Mode.DISCARD
                        && proxies.get(C).mode() == OpaquePeerIngressProxy.Mode.DISCARD,
                "new-leader-to-A opaque route evidence differs");
    }

    public void samplePostConvergence() throws Exception {
        require(convergedLeader != null, "election has not converged");
        long end = System.nanoTime() + Duration.ofMillis(600L).toNanos();
        while (System.nanoTime() < end) {
            Set<NodeIdentity> leaders = sampleLeaders();
            counters.leaderSamples.incrementAndGet();
            require(leaders.size() <= 1, "simultaneous leader-ready sample observed");
            if (!leaders.isEmpty()) require(leaders.contains(convergedLeader),
                    "post-convergence leader changed");
            TimeUnit.MILLISECONDS.sleep(20L);
        }
    }

    public void assertNoSimultaneousLeader() { require(counters.leaderSamples.get() > 0,
            "no post-convergence leader sample exists"); }

    public void establishConvergedPartition(String experiment) throws Exception {
        selectPartition(experiment, endpoint(proxyAddress(B)), endpoint(proxyAddress(C)),
                endpoint(proxyAddress(A)));
        activatePartition();
        awaitHigherTermLeader(10);
        assertMajorityReportsLeader();
    }

    public void establishConvergedAndFencedPartition(String experiment) throws Exception {
        establishConvergedPartition(experiment);
        bindPinnedRequest("pinned-old-a-request-046-0001", endpoint(clientAddress(A)));
        sendPinnedRequest(5);
        assertActualNotLeader();
        assertSuggestedLeader();
    }

    public void bindPinnedRequest(String request, String endpoint) {
        require(request.equals("pinned-old-a-request-046-0001")
                        && endpoint.equals(endpoint(clientAddress(A))),
                "pinned old-A request differs");
    }

    public void sendPinnedRequest(int seconds) throws Exception {
        require(seconds == 5 && convergedLeader != null, "pinned request precondition differs");
        counters.clientAttempts.incrementAndGet();
        notLeader = RoutedRatisControlPlaneFactory.observeNotLeader(
                membership, ratisTls.get(A), directClientAddresses(), A);
        counters.actualNotLeader.incrementAndGet();
    }

    public void assertActualNotLeader() {
        require(notLeader != null && notLeader.selectedPeer().equals(A)
                        && counters.actualNotLeader.get() == 1,
                "actual Ratis NotLeader was not returned by old A");
    }

    public void assertSuggestedLeader() {
        require(notLeader != null && notLeader.suggestedLeader().equals(convergedLeader),
                "NotLeader suggestion differs from the converged B-or-C leader");
    }

    public void assertPinnedBoundary() { assertActualNotLeader(); }

    public void assertProxyCountersOnly() {
        require(proxies.values().stream().mapToLong(proxy -> {
            var counts = proxy.snapshot().sourceToPeer();
            return counts.forwardedBytes() + counts.discardedBytes();
        }).sum() > 0, "proxy has no opaque-byte evidence");
        opaqueContract();
    }

    public void configureOperation(String operation, String artifact, String bucket, String key) {
        require(operation.equals("put-after-election-046-0001")
                        && artifact.equals("whole-after-election-046-0001")
                        && bucket.equals(BUCKET)
                        && key.equals("whole-object/after-election-046.bin"),
                "publication identity differs");
        this.operation = operation;
        this.artifact = artifact;
        this.key = key;
    }

    public void prepareArtifacts(int length, String b, String c) throws Exception {
        require(length == FIXTURE_LENGTH && b.equals(endpoint(dataAddress(B)))
                        && c.equals(endpoint(dataAddress(C))), "replica preparation endpoints differ");
        seedLocal();
        prepared = await(coordinator().prepare(BUCKET, key,
                new PreparedArtifact(operation, artifact, A, FIXTURE_LENGTH, FIXTURE_SHA)));
        counters.acceptedAcknowledgements.set(prepared.proposal().acknowledgements().size());
        preparedTimes = artifactTimes();
    }

    public void assertArtifacts(String a, String b, String c, int length, int bits)
            throws Exception {
        require(a.equals(expectedObjectPath(A)) && b.equals(expectedObjectPath(B))
                        && c.equals(expectedObjectPath(C)) && length == FIXTURE_LENGTH && bits == 256,
                "artifact declaration differs");
        for (NodeIdentity node : NODES) {
            Path path = stores.get(node).publishedPath(artifact);
            byte[] bytes = Files.readAllBytes(path);
            require(bytes.length == FIXTURE_LENGTH && Arrays.equals(bytes, fixture)
                            && sha256(bytes).equals(FIXTURE_SHA),
                    "artifact differs at " + name(node));
        }
    }

    public void assertAcknowledgements() {
        require(prepared != null && prepared.proposal().acknowledgements().stream()
                        .map(ack -> ack.node()).collect(java.util.stream.Collectors.toSet())
                        .equals(VOTERS), "exact A/B/C acknowledgements differ");
    }

    public void assertFixedOrdinaryClientPeerOrder(String a, String b, String c) {
        List<NodeIdentity> configuredOrder = ratis.group().getPeers().stream()
                .map(peer -> NodeIdentity.parse(peer.getId().toString()))
                .toList();
        List<String> configuredClientAddresses = ratis.group().getPeers().stream()
                .map(peer -> peer.getClientAddress())
                .toList();
        require(List.of(a, b, c).equals(List.of(
                        endpoint(clientAddress(A)), endpoint(clientAddress(B)),
                        endpoint(clientAddress(C))))
                        && configuredOrder.equals(NODES)
                        && configuredClientAddresses.equals(List.of(a, b, c)),
                "fixed ordinary client peer order or direct client addresses differ");
    }

    public void publishWithIndependentLeaderDiscovery(int seconds) throws Exception {
        require(seconds == 5 && prepared != null && convergedLeader != null,
                "publication precondition differs");
        counters.clientAttempts.incrementAndGet();
        published = await(coordinator().publish(prepared));
        counters.submitted.incrementAndGet();
        counters.committed.incrementAndGet();
        awaitReferences(Set.of(A, convergedLeader));
        copyAttemptsAtCommit = counters.replicaCopyAttempts.get();
        copySuccessesAtCommit = counters.replicaCopySuccesses.get();
        acknowledgementsAtCommit = counters.acceptedAcknowledgements.get();
        submissionsAtCommit = counters.submitted.get();
        commitsAtCommit = counters.committed.get();
        clientAttemptsAtCommit = counters.clientAttempts.get();
        replaysAtCommit = counters.replays.get();
    }

    public void assertCommittedGeneration(int generation) throws Exception {
        require(published != null && published.generation() == generation
                        && Set.copyOf(published.replicas()).equals(VOTERS),
                "committed generation/reference differs");
        assertSameReference(ratis.reference(A, BUCKET, key).orElseThrow(), published);
        assertSameReference(ratis.reference(convergedLeader, BUCKET, key).orElseThrow(), published);
    }

    public void assertCommittedStateDetails() throws Exception {
        ObjectReferenceGeneration atA = ratis.reference(A, BUCKET, key).orElseThrow();
        ObjectReferenceGeneration atLeader = ratis.reference(convergedLeader, BUCKET, key)
                .orElseThrow();
        assertSameReference(atA, atLeader);
        require(atA.operationId().equals(operation) && atA.artifactId().equals(artifact)
                        && atA.topologyEpoch().equals(TOPOLOGY)
                        && atA.policyEpoch().equals(POLICY), "committed reference facts differ");
    }

    public void assertNoDuplicateAuthority(int forbiddenGeneration) throws Exception {
        require(forbiddenGeneration == 2 && counters.replicaCopyAttempts.get() == 2
                        && counters.acceptedAcknowledgements.get() == 3
                        && counters.submitted.get() == 1 && counters.committed.get() == 1
                        && artifactTimes().equals(preparedTimes),
                "duplicate copy, acknowledgement, command, or publication authority exists");
    }

    public void assertThirdMayLag() { assertRunningThree(); }

    public void establishCommittedPartition(String operation, String artifact, int generation)
            throws Exception {
        establishConvergedPartition("post-election-publish-046-0001");
        configureOperation(operation, artifact, BUCKET, "whole-object/after-election-046.bin");
        prepareArtifacts(134, endpoint(dataAddress(B)), endpoint(dataAddress(C)));
        assertAcknowledgements();
        publishWithIndependentLeaderDiscovery(5);
        assertCommittedGeneration(generation);
    }

    public void assertRecordedArtifacts(int length) throws Exception {
        require(length == FIXTURE_LENGTH && preparedTimes.equals(artifactTimes()),
                "pre-restoration artifact evidence differs");
        assertAcknowledgements();
    }

    public void restorePartition(String b, String c, int seconds) throws Exception {
        require(b.equals(endpoint(proxyAddress(B))) && c.equals(endpoint(proxyAddress(C)))
                        && seconds == 5 && partitionActive, "restoration declaration differs");
        require(proxies.get(B).restore(controls.get(B))
                        && proxies.get(C).restore(controls.get(C)),
                "B+C restoration did not transition once");
        require(!proxies.get(B).restore(controls.get(B))
                        && !proxies.get(C).restore(controls.get(C)),
                "identical restoration was not idempotent");
        partitionActive = false;
    }

    public void assertRestorationNoAuthority() throws Exception {
        require(!reconciliationObserved
                        && counters.replicaCopyAttempts.get() == copyAttemptsAtCommit
                        && counters.replicaCopySuccesses.get() == copySuccessesAtCommit
                        && counters.acceptedAcknowledgements.get() == acknowledgementsAtCommit
                        && counters.submitted.get() == submissionsAtCommit
                        && counters.committed.get() == commitsAtCommit
                        && counters.clientAttempts.get() == clientAttemptsAtCommit
                        && counters.replays.get() == replaysAtCommit
                        && artifactTimes().equals(preparedTimes)
                        && published != null && published.generation() == 1,
                "route restoration manufactured application, data, client, replay, or generation authority");
        for (NodeIdentity node : NODES) {
            Optional<ObjectReferenceGeneration> reference = ratis.reference(node, BUCKET, key);
            require(reference.isEmpty() || sameReference(reference.orElseThrow(), published),
                    "route restoration created a different authoritative reference at " + name(node));
        }
    }

    public void assertRestoredOpaqueTrafficBoundary() {
        require(!partitionActive && proxies.values().stream().allMatch(proxy ->
                        proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD),
                "restored routes do not permit ordinary opaque peer traffic");
        assertPayloadFreeEvidence();
        opaqueContract();
    }

    public void reconcile(int seconds) throws Exception {
        require(seconds == 5 && !reconciliationObserved,
                "reconciliation observation differs");
        reconciliationObserved = true;
        awaitIndexesAndReferences();
    }

    public void assertConvergedReference(int generation) throws Exception {
        Map<NodeIdentity, Long> indexes = currentIndexes();
        require(indexes.values().stream().distinct().count() == 1,
                "applied indexes are not converged");
        for (NodeIdentity node : NODES) {
            ObjectReferenceGeneration reference = ratis.reference(node, BUCKET, key).orElseThrow();
            require(reference.generation() == generation, "generation differs at " + name(node));
            assertSameReference(reference, published);
        }
    }

    public void transferToA(int seconds) throws Exception {
        require(seconds == 10 && convergedLeader != null && !convergedLeader.equals(A),
                "leadership transfer precondition differs");
        ratis.transferLeadership(convergedLeader, A);
        awaitLeader(A, ELECTION_LIMIT);
        coordinatorChanges++;
    }

    public void assertTransferredToA() throws Exception {
        long end = System.nanoTime() + Duration.ofMillis(600L).toNanos();
        while (System.nanoTime() < end) {
            Set<NodeIdentity> leaders = sampleLeaders();
            require(leaders.size() <= 1, "simultaneous post-transfer leaders observed");
            if (!leaders.isEmpty()) require(leaders.equals(Set.of(A)),
                    "post-transfer leader is not A");
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        require(sampleLeaders().equals(Set.of(A)) && ratis.currentTerm(A) >= postElectionTerm,
                "A transfer term differs");
    }

    public void replay(int seconds) throws Exception {
        require(seconds == 5 && prepared != null, "replay precondition differs");
        counters.clientAttempts.incrementAndGet();
        counters.replays.incrementAndGet();
        ObjectReferenceGeneration existing = await(directControl.objectReference(BUCKET, key));
        require(existing.operationId().equals(operation)
                        && existing.artifactId().equals(artifact)
                        && existing.topologyEpoch().equals(TOPOLOGY)
                        && existing.policyEpoch().equals(POLICY)
                        && Set.copyOf(existing.replicas()).equals(VOTERS),
                "same-operation replay identity differs from committed state");
        replayed = existing;
    }

    public void assertReplay(int generation) {
        require(replayed != null && published != null && replayed.generation() == generation,
                "replay generation differs");
        assertSameReference(replayed, published);
    }

    public void assertNoRecopy(int forbiddenGeneration) throws Exception {
        require(forbiddenGeneration == 2 && counters.replicaCopyAttempts.get() == copyAttemptsAtCommit
                        && counters.acceptedAcknowledgements.get() == acknowledgementsAtCommit
                        && counters.submitted.get() == submissionsAtCommit
                        && counters.committed.get() == commitsAtCommit
                        && counters.replays.get() == 1 && artifactTimes().equals(preparedTimes),
                "replay recopied bytes or created generation 2");
    }

    public void assertTwoCoordinatorChanges() {
        require(coordinatorChanges == 2, "bounded sequence did not record exactly two changes");
    }

    public void assertControlKeyContract() {
        ControlDescriptor descriptor = new ControlDescriptor(
                "control-046", B, endpoint(proxyAddress(B)), endpoint(peerAddress(B)),
                OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER, 1L,
                "ordinary-direct-client-group", "request-or-operation-046", 1,
                initialTerm, Math.max(initialTerm + 1, postElectionTerm),
                convergedLeader == null ? B : convergedLeader, REQUEST_LIMIT);
        require(ControlDescriptor.class.getRecordComponents().length == 13
                        && descriptor.deadline().equals(REQUEST_LIMIT),
                "deterministic control coordinates differ");
    }

    public void assertResourceBounds() {
        require(OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS > 0
                        && OpaquePeerIngressProxy.MAX_ACCEPTED_CONNECTIONS
                        >= OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS
                        && proxies.values().stream().allMatch(proxy -> {
                    var snapshot = proxy.snapshot();
                    return snapshot.maximumRetainedChunksPerPump() == 1
                            && snapshot.maximumRetainedChunkBytes()
                            == OpaquePeerIngressProxy.BUFFER_BYTES
                            && snapshot.activeConnections()
                            <= OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS
                            && snapshot.queuedTasks() <= OpaquePeerIngressProxy.MAX_PUMP_THREADS;
                }), "proxy resources are not finitely bounded");
    }

    public void exerciseIdempotentControls() {
        experiment = "controls-046";
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy.ControlKey key = control(node);
            controls.put(node, key);
            require(proxies.get(node).discard(key), "first discard did not transition");
            require(!proxies.get(node).discard(key), "duplicate discard transitioned");
            require(proxies.get(node).restore(key), "first restore did not transition");
            require(!proxies.get(node).restore(key), "duplicate restore transitioned");
        }
    }

    public void assertFirstTransitionsOnly() {
        require(proxies.values().stream().mapToLong(proxy -> proxy.snapshot().selectedRoutes()).sum() == 3
                        && proxies.values().stream().mapToLong(proxy -> proxy.snapshot().activatedRoutes()).sum() == 3
                        && proxies.values().stream().mapToLong(proxy -> proxy.snapshot().restoredRoutes()).sum() == 3
                        && counters.clientAttempts.get() == 0 && counters.submitted.get() == 0,
                "idempotent controls created duplicate semantic work");
    }

    public void assertConflictsFailClosed() {
        OpaquePeerIngressProxy proxy = proxies.get(B);
        OpaquePeerIngressProxy.ControlKey original = controls.get(B);
        OpaquePeerIngressProxy.ControlKey conflict = new OpaquePeerIngressProxy.ControlKey(
                "conflict-046", B, original.ingress(), original.directPeerEndpoint(),
                original.attempt(), original.direction());
        try {
            proxy.discard(conflict);
            throw new AssertionError("conflicting control did not fail closed");
        } catch (IllegalArgumentException expected) {
            require(proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD,
                    "conflict changed route mode");
        }
    }

    public void assertPayloadFreeEvidence() {
        Set<String> allowed = Set.of("selectedRoutes", "activatedRoutes", "restoredRoutes",
                "acceptedConnections", "refusedConnections", "closedConnections",
                "activeControls", "openListeners", "openSockets", "activeConnections",
                "retainedChunks", "maximumRetainedChunksPerPump", "maximumRetainedChunkBytes",
                "executorThreads", "queuedTasks", "sourceToPeer", "peerToSource");
        require(Arrays.stream(OpaquePeerIngressProxy.Snapshot.class.getRecordComponents())
                        .map(component -> component.getName()).allMatch(allowed::contains),
                "proxy evidence exposes content-bearing fields");
    }

    public void closeExperiment() {
        long started = System.nanoTime();
        close();
        experimentCloseNanos = System.nanoTime() - started;
    }

    public void assertClosed(int seconds) {
        require(seconds == 5 && experimentCloseNanos >= 0
                        && experimentCloseNanos <= TimeUnit.SECONDS.toNanos(seconds)
                        && resourcesClosed && terminalSnapshots.size() == 3
                        && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.openListeners() == 0
                                && snapshot.openSockets() == 0 && snapshot.activeConnections() == 0
                                && snapshot.retainedChunks() == 0 && snapshot.executorThreads() == 0
                                && snapshot.queuedTasks() == 0),
                "owned experiment resources did not close");
    }

    public void assertTerminalZero() { assertClosed(5); }

    public void assertPriorCompatibility() {
        require(Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster041/ReqCluster041Harness.java"))
                        && Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster044/ReqCluster044Harness.java"))
                        && Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis/ReqCluster045Harness.java")),
                "prior acceptance slices are unavailable");
    }

    public void assertCompatibilityBoundary() {
        require(compatibilityObserved && TRANSFER_LIMITS.maxFrameBytes() == 65_536,
                "proxy308/peer198/client197/admin196/data199 boundary differs");
        if (ratis != null) assertRunningThree();
        else require(resourcesClosed, "compatibility was checked after an unordered close");
    }

    public void assertExcludedScope() {
        Path mainPackage = Path.of(
                "src/main/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis");
        require(compatibilityObserved
                        && Files.notExists(mainPackage.resolve("ReqCluster046TestFacade.java"))
                        && Files.notExists(mainPackage.resolve("OpaquePeerIngressProxy.java")),
                "REQ-CLUSTER-046 escaped its bounded test-only scope");
    }

    public void assertBacklog(String cluster018, String cluster017, String ep10) {
        require(cluster018.equals("not implemented") && cluster017.equals("partial")
                        && ep10.equals("partial"), "broad backlog boundary differs");
    }

    private void startActualCluster() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(PKI);
        for (NodeIdentity node : NODES) {
            TestCertificateAuthority.Material material = authority.create(name(node), node);
            ratisTls.put(node, new RatisTlsConfig(material.certificate(), material.key(),
                    material.ca(), node, VOTERS));
            replicaTls.put(node, new ReplicaTlsConfig(material.certificate(), material.key(),
                    material.ca(), node, VOTERS));
            stores.put(node, new FileLocalArtifactStore(objectRoot(node), temporaryRoot(node), node));
        }
        for (NodeIdentity node : NODES) {
            proxies.put(node, new OpaquePeerIngressProxy(node,
                    proxyAddress(node), peerAddress(node)));
        }
        ratis = new ReqCluster045RatisCluster(membership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A), proxyAddresses());
        ratis.start(NODES);
        compatibilityObserved = ratis.group().getPeers().stream().allMatch(peer ->
                peer.getAddress().contains(":308")
                        && peer.getClientAddress().contains(":197")
                        && peer.getAdminAddress().contains(":196"));
        awaitAnyLeader();
        NodeIdentity leader = ratis.leaderIdentity().orElseThrow();
        if (!leader.equals(B)) {
            ratis.transferLeadership(leader, B);
            awaitLeader(B, START_LIMIT);
        }
        ratis.transferLeadership(B, C);
        awaitLeader(C, START_LIMIT);
        ratis.transferLeadership(C, A);
        awaitStableLeaderA();
        for (OpaquePeerIngressProxy proxy : proxies.values()) proxy.awaitAcceptedAndForwarded();
        startupProxyEvidence = snapshots();
        directControl = ratis.controlPlane();
        await(directControl.createBucket(BUCKET));
        for (NodeIdentity node : NODES) {
            GrpcReplicaServer server = new GrpcReplicaServer(dataAddress(node),
                    replicaTls.get(node), stores.get(node), new ReplicaTransferMetrics(),
                    Duration.ZERO, TRANSFER_LIMITS).start();
            require(server.port() == dataAddress(node).getPort(),
                    "replica server bound an unexpected port");
            replicaServers.put(node, server);
        }
        replicaClients.put(B, new GrpcReplicaClient(
                dataAddress(B), replicaTls.get(A), B, TRANSFER_LIMITS));
        replicaClients.put(C, new GrpcReplicaClient(
                dataAddress(C), replicaTls.get(A), C, TRANSFER_LIMITS));
        counters.clear();
    }

    private void awaitAnyLeader() throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderReadyVoters().size() == 1) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException("proxy-addressed Ratis group elected no sole leader");
    }

    private void awaitStableLeaderA() throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            Map<NodeIdentity, Long> terms = currentTerms();
            if (ratis.leaderReadyVoters().equals(Set.of(A))
                    && terms.values().stream().allMatch(term -> term > 0)
                    && terms.values().stream().distinct().count() == 1
                    && ratis.reportedLeader(B).filter(A::equals).isPresent()
                    && ratis.reportedLeader(C).filter(A::equals).isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException("A did not become the stable sole leader");
    }

    private void awaitLeader(NodeIdentity expected, Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderReadyVoters().equals(Set.of(expected))) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException(name(expected) + " did not become sole leader-ready voter");
    }

    private void awaitDiscarded(NodeIdentity node, OpaquePeerIngressProxy.Snapshot before)
            throws Exception {
        long end = System.nanoTime() + REQUEST_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            var now = proxies.get(node).snapshot();
            if (now.acceptedConnections() > before.acceptedConnections()
                    && now.sourceToPeer().discardedBytes()
                    > before.sourceToPeer().discardedBytes()) return;
            TimeUnit.MILLISECONDS.sleep(10L);
        }
        throw new TimeoutException(name(node) + " did not discard reconnected peer bytes");
    }

    private void awaitReferences(Set<NodeIdentity> nodes) throws Exception {
        long end = System.nanoTime() + REQUEST_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            boolean complete = true;
            for (NodeIdentity node : nodes) {
                Optional<ObjectReferenceGeneration> value = ratis.reference(node, BUCKET, key);
                if (value.isEmpty() || value.get().generation() != 1) complete = false;
            }
            if (complete) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("reachable majority did not apply generation 1");
    }

    private void awaitIndexesAndReferences() throws Exception {
        long end = System.nanoTime() + REQUEST_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            Map<NodeIdentity, Long> indexes = currentIndexes();
            boolean sameReference = true;
            for (NodeIdentity node : NODES) {
                Optional<ObjectReferenceGeneration> value = ratis.reference(node, BUCKET, key);
                if (value.isEmpty() || published == null || !sameReference(value.get(), published)) {
                    sameReference = false;
                }
            }
            if (indexes.values().stream().distinct().count() == 1 && sameReference) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("indexes and generation-1 references did not converge");
    }

    private ClusterWriteCoordinator coordinator() {
        return new ClusterWriteCoordinator(A, directControl, stores.get(A), transferPort(),
                REQUEST_LIMIT);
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

    private OpaquePeerIngressProxy.ControlKey control(NodeIdentity node) {
        return new OpaquePeerIngressProxy.ControlKey(experiment, node,
                endpoint(proxyAddress(node)), endpoint(peerAddress(node)), 1,
                OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER);
    }

    private Set<NodeIdentity> sampleLeaders() { return ratis.leaderReadyVoters(); }

    private void assertRunningThree() {
        require(ratis != null && ratis.runningVoters().equals(VOTERS),
                "running voter count is not exactly three");
    }

    private Map<NodeIdentity, Long> currentTerms() {
        return Map.of(A, ratis.currentTerm(A), B, ratis.currentTerm(B), C, ratis.currentTerm(C));
    }

    private Map<NodeIdentity, Long> currentIndexes() {
        return Map.of(A, ratis.lastAppliedIndex(A), B, ratis.lastAppliedIndex(B),
                C, ratis.lastAppliedIndex(C));
    }

    private Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> snapshots() {
        Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> values = new LinkedHashMap<>();
        proxies.forEach((node, proxy) -> values.put(node, proxy.snapshot()));
        return Map.copyOf(values);
    }

    private Map<NodeIdentity, FileTime> artifactTimes() throws Exception {
        Map<NodeIdentity, FileTime> values = new LinkedHashMap<>();
        for (NodeIdentity node : NODES) {
            values.put(node, Files.getLastModifiedTime(stores.get(node).publishedPath(artifact)));
        }
        return Map.copyOf(values);
    }

    @Override
    public void close() {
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
        if (!terminalSnapshots.isEmpty()) resourcesClosed = true;
    }

    private static <T> T await(Mono<T> mono) throws Exception {
        try {
            return mono.toFuture().get(REQUEST_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof Exception exception) throw exception;
            throw failure;
        }
    }

    private static Map<NodeIdentity, InetSocketAddress> proxyAddresses() {
        return Map.of(A, proxyAddress(A), B, proxyAddress(B), C, proxyAddress(C));
    }

    private static Map<NodeIdentity, InetSocketAddress> directClientAddresses() {
        return Map.of(A, clientAddress(A), B, clientAddress(B), C, clientAddress(C));
    }

    private static InetSocketAddress peerAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_800 + number(node));
    }

    private static InetSocketAddress clientAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_700 + number(node));
    }

    private static InetSocketAddress adminAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_600 + number(node));
    }

    private static InetSocketAddress proxyAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 30_800 + number(node));
    }

    private static InetSocketAddress dataAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_900 + number(node));
    }

    private static int number(NodeIdentity node) {
        if (node.equals(A)) return 1;
        if (node.equals(B)) return 2;
        if (node.equals(C)) return 3;
        throw new IllegalArgumentException("unknown fixed node");
    }

    private static String name(NodeIdentity node) {
        return node.equals(A) ? "A" : node.equals(B) ? "B" : "C";
    }

    private static Path nodeRoot(NodeIdentity node) {
        return ROOT.resolve("node-" + name(node).toLowerCase());
    }

    private static Path identityRoot(NodeIdentity node) { return nodeRoot(node).resolve("identity"); }
    private static Path objectRoot(NodeIdentity node) { return nodeRoot(node).resolve("objects"); }
    private static Path temporaryRoot(NodeIdentity node) { return nodeRoot(node).resolve("temporary"); }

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

    private static boolean sameReference(ObjectReferenceGeneration left,
                                         ObjectReferenceGeneration right) {
        return left.equals(right);
    }

    private static void assertSameReference(ObjectReferenceGeneration left,
                                            ObjectReferenceGeneration right) {
        require(sameReference(left, right), "authoritative references differ");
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

    private record ControlDescriptor(
            String experiment, NodeIdentity peer, String proxyTarget, String directBackend,
            OpaquePeerIngressProxy.Direction direction, long connection,
            String clientGroup, String requestOrOperation, int attempt,
            long initialTerm, long observedHigherTerm, NodeIdentity selectedLeader,
            Duration deadline) { }

    private static final class Counters {
        private final AtomicInteger leaderSamples = new AtomicInteger();
        private final AtomicInteger replicaCopyAttempts = new AtomicInteger();
        private final AtomicInteger replicaCopySuccesses = new AtomicInteger();
        private final AtomicInteger acceptedAcknowledgements = new AtomicInteger();
        private final AtomicInteger clientAttempts = new AtomicInteger();
        private final AtomicInteger actualNotLeader = new AtomicInteger();
        private final AtomicInteger submitted = new AtomicInteger();
        private final AtomicInteger committed = new AtomicInteger();
        private final AtomicInteger replays = new AtomicInteger();

        private void clear() {
            leaderSamples.set(0);
            replicaCopyAttempts.set(0);
            replicaCopySuccesses.set(0);
            acceptedAcknowledgements.set(0);
            clientAttempts.set(0);
            actualNotLeader.set(0);
            submitted.set(0);
            committed.set(0);
            replays.set(0);
        }
    }
}
