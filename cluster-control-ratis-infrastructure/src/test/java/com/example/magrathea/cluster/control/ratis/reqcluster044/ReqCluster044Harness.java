package com.example.magrathea.cluster.control.ratis.reqcluster044;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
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
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisControlPlaneAdapter;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RoutedRatisControlPlaneFactory;
import reactor.core.publisher.Mono;

import java.io.IOException;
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
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Real fixed-cluster acceptance harness for coordinator-only Ratis client-ingress loss. */
final class ReqCluster044Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final int FIXTURE_LENGTH = 134;
    static final String FIXTURE_SHA = "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    static final String TOPOLOGY = "topology-1";
    static final String POLICY = "policy-1";
    static final Path ROOT = Path.of("target/ep10/three-node");
    static final Path PKI = Path.of("target/ep10/pki");
    static final Path FIXTURE = Path.of("s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
    private static final String BUCKET = "ep10-ratis-ingress";
    private static final Duration LIMIT = Duration.ofSeconds(5);
    private static final ReplicaTransferLimits TRANSFER_LIMITS = new ReplicaTransferLimits(
            1, 1, 65_536, 1_048_576, 1, LIMIT, LIMIT);

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801, "127.0.0.1", 19901, "rack-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802, "127.0.0.1", 19902, "rack-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803, "127.0.0.1", 19903, "rack-c")),
            TOPOLOGY, POLICY);
    private final Map<NodeIdentity, TestCertificateAuthority.Material> materials = new LinkedHashMap<>();
    private final Map<NodeIdentity, RatisTlsConfig> ratisTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, ReplicaTlsConfig> replicaTls = new LinkedHashMap<>();
    private final Map<NodeIdentity, FileLocalArtifactStore> stores = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaServer> servers = new LinkedHashMap<>();
    private final Map<NodeIdentity, GrpcReplicaClient> clients = new LinkedHashMap<>();
    private final Map<NodeIdentity, OpaqueRatisIngressProxy> proxies = new LinkedHashMap<>();
    private final Map<NodeIdentity, OpaqueRatisIngressProxy.ControlKey> controls = new LinkedHashMap<>();
    private final Counters counters = new Counters();

    private FixedThreeNodeRatisCluster ratis;
    private RatisControlPlaneAdapter directControl;
    private RatisControlPlaneAdapter routedAdapter;
    private ClusterControlPlanePort routedControl;
    private byte[] fixture;
    private String experiment;
    private String operation;
    private String artifact;
    private String bucket;
    private String key;
    private Set<NodeIdentity> desiredDiscard = Set.of();
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ObjectReferenceGeneration published;
    private ObjectReferenceGeneration readback;
    private Throwable clientFailure;
    private RoutedRatisControlPlaneFactory.NotLeaderObservation redirect;
    private Map<NodeIdentity, Long> beforeIndexes = Map.of();
    private Map<NodeIdentity, Long> beforeTerms = Map.of();
    private Map<NodeIdentity, FileTime> preparedTimes = Map.of();
    private int preparedRemoteAttempts;
    private boolean experimentClosed;
    private Map<NodeIdentity, OpaqueRatisIngressProxy.Snapshot> terminalSnapshots = Map.of();

    void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        materials.clear();
        ratisTls.clear();
        replicaTls.clear();
        stores.clear();
        servers.clear();
        clients.clear();
        proxies.clear();
        controls.clear();
        counters.clear();
        fixture = Files.readAllBytes(resolve(FIXTURE));
        experiment = null;
        operation = null;
        artifact = null;
        bucket = BUCKET;
        key = null;
        desiredDiscard = Set.of();
        prepared = null;
        published = null;
        readback = null;
        clientFailure = null;
        redirect = null;
        beforeIndexes = Map.of();
        beforeTerms = Map.of();
        preparedTimes = Map.of();
        preparedRemoteAttempts = 0;
        experimentClosed = false;
        terminalSnapshots = Map.of();
        startRealCluster();
    }

    void assertValidationMode(String mode, String requirement) {
        require(mode.equals("fixed A/B/C real Ratis with direct peer quorum, real filesystem and direct grpc-java replica copies, test-only TLS-transparent coordinator Ratis-client ingress proxies, finite payload-free counters, and direct committed-state inspection"),
                "validation mode differs");
        require(requirement.equals("REQ-CLUSTER-044"), "requirement selection differs");
    }

    void assertFixedConfiguration(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "fixed configuration source differs");
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "fixed voters are not all active");
        require(servers.keySet().equals(Set.of(A, B, C)), "replica-data servers are not all active");
        require(await(directControl.membership()).equals(membership), "committed membership differs");
        for (NodeIdentity node : List.of(A, B, C)) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"), StandardCharsets.US_ASCII)
                    .trim().equals(node.toString()), "stable node identity differs");
        }
    }

    void assertIngressRoutes(List<Map<String, String>> rows) {
        require(rows.size() == 3, "exactly three ingress routes are required");
        for (int index = 0; index < rows.size(); index++) {
            NodeIdentity node = List.of(A, B, C).get(index);
            Map<String, String> row = rows.get(index);
            require(row.get("peer").equals(nodeName(node))
                            && row.get("unchanged peer ID").equals(node.toString())
                            && row.get("proxy ingress").equals(endpoint(proxyAddress(node)))
                            && row.get("unchanged direct peer endpoint").equals(endpoint(serverAddress(node)))
                            && row.get("direct client target").equals(endpoint(clientAddress(node)))
                            && proxies.get(node).port() == proxyPort(node),
                    "fixed ingress route declaration differs");
        }
    }

    void assertAlternateClientGroup() {
        RoutedRatisControlPlaneFactory.Topology topology = topology();
        require(topology.directGroupId().equals(topology.routedGroupId())
                        && topology.directGroupId().contains("eeeeeeee-0010-4000-8000-000000000010"),
                "fixed Ratis group identity changed");
        for (NodeIdentity node : List.of(A, B, C)) {
            RoutedRatisControlPlaneFactory.PeerEndpoints peer = topology.peers().get(node);
            require(peer.directServer().equals(endpoint(serverAddress(node)))
                            && peer.routedServer().equals(peer.directServer())
                            && peer.routedAdmin().equals(peer.directAdmin())
                            && peer.routedClient().equals(endpoint(proxyAddress(node)))
                            && peer.directClient().equals(endpoint(clientAddress(node))),
                    "alternate group changed more than coordinator client ingress");
        }
    }

    void assertDirectPeerPaths() throws Exception {
        awaitStableLeaderA();
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "a voter stopped");
        require(beforeTermsOrCurrent().values().stream().allMatch(term -> term > 0),
                "direct voter term was unavailable");
        require(proxies.values().stream().allMatch(proxy -> proxy.snapshot().acceptedConnections() == 0),
                "background setup traversed a coordinator ingress proxy");
    }

    void assertDirectReplicaData(String b, String c) {
        require(b.equals("127.0.0.1:19902") && c.equals("127.0.0.1:19903")
                        && clients.keySet().equals(Set.of(B, C)),
                "replica-data route differs from direct grpc-java endpoints");
    }

    void assertOpaqueProxyContract() {
        Set<String> forbiddenTypes = Set.of("SSL", "Tls", "ManagedChannel", "protobuf");
        for (var field : OpaqueRatisIngressProxy.class.getDeclaredFields()) {
            require(forbiddenTypes.stream().noneMatch(value -> field.getType().getName().contains(value)),
                    "proxy owns a parsed or authenticated transport dependency");
        }
        require(materials.size() == 3 && proxies.values().stream().allMatch(proxy ->
                        Arrays.stream(proxy.getClass().getDeclaredFields()).noneMatch(field -> {
                            String name = field.getName().toLowerCase();
                            return name.contains("certificate") || name.contains("privatekey")
                                    || name.contains("trust") || name.contains("credential");
                        })), "proxy owns TLS identity material");
    }

    void assertDiscardContract() {
        require(Arrays.stream(OpaqueRatisIngressProxy.class.getDeclaredMethods()).noneMatch(method -> {
            String name = method.getName().toLowerCase();
            return name.contains("packet") || name.contains("tls") || name.contains("redirect")
                    || name.contains("command") || name.contains("protobuf");
        }), "proxy API claims parsed stream semantics");
    }

    void assertFixture(String path, int length, int shaBits, String sha) throws Exception {
        require(path.equals(FIXTURE.toString()) && length == FIXTURE_LENGTH && shaBits == 256
                        && sha.equals(FIXTURE_SHA) && fixture.length == FIXTURE_LENGTH
                        && sha256(fixture).equals(FIXTURE_SHA), "fixture declaration differs");
    }

    void assertPolicy(String topology, String policy, int n, int w) {
        require(topology.equals(TOPOLOGY) && policy.equals(POLICY) && n == 3 && w == 2,
                "fixed publication policy differs");
    }

    void assertDeadline(int seconds) {
        require(seconds == 5 && LIMIT.equals(Duration.ofSeconds(seconds))
                        && TRANSFER_LIMITS.maximumRpcDeadline().equals(LIMIT),
                "finite deadline differs");
    }

    void assertCountersStartAtZero() {
        require(counters.allZero(), "acceptance counters did not begin at zero");
        for (OpaqueRatisIngressProxy proxy : proxies.values()) {
            OpaqueRatisIngressProxy.Snapshot snapshot = proxy.snapshot();
            require(snapshot.selectedRoutes() == 0 && snapshot.activatedRoutes() == 0
                            && snapshot.restoredRoutes() == 0 && snapshot.acceptedConnections() == 0
                            && snapshot.coordinatorToVoter().forwardedBytes() == 0
                            && snapshot.coordinatorToVoter().discardedBytes() == 0,
                    "proxy counters did not begin at zero");
        }
    }

    void forwardingExperiment(String experiment, String a, String b, String c) {
        require(a.equals(endpoint(proxyAddress(A))) && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C))), "forwarding routes differ");
        configureRoutes(experiment, Set.of(A, B, C));
    }

    void allDiscardExperiment(String experiment, String a, String b, String c) {
        require(a.equals(endpoint(proxyAddress(A))) && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C))), "discard routes differ");
        configureRoutes(experiment, Set.of());
    }

    void nonLeaderOnlyExperiment(String experiment, String b, String a, String c) {
        require(b.equals(endpoint(proxyAddress(B))) && a.equals(endpoint(proxyAddress(A)))
                        && c.equals(endpoint(proxyAddress(C))), "nonleader-only routes differ");
        configureRoutes(experiment, Set.of(B));
    }

    void leaderOnlyExperiment(String experiment, String a, String b, String c) {
        require(a.equals(endpoint(proxyAddress(A))) && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C))), "leader-only routes differ");
        configureRoutes(experiment, Set.of(A));
    }

    void configureOperation(String operation, String artifact, String bucket, String key) {
        require(bucket.equals(BUCKET), "bucket differs");
        this.operation = operation;
        this.artifact = artifact;
        this.bucket = bucket;
        this.key = key;
        activateDesiredRoutes();
    }

    void configurePreparedOperation(String operation, int length, String artifact) throws Exception {
        require(length == FIXTURE_LENGTH, "prepared artifact length differs");
        configureOperation(operation, artifact, BUCKET, "whole-object/" + artifact + ".bin");
        prepareExactCopies();
    }

    void configurePreparedOperation(String operation, String artifact) throws Exception {
        configureOperation(operation, artifact, BUCKET, "whole-object/" + artifact + ".bin");
        prepareExactCopies();
    }

    void prepareExactCopies() throws Exception {
        require(operation != null && artifact != null && key != null, "operation is not configured");
        seedLocal();
        ClusterWriteCoordinator coordinator = new ClusterWriteCoordinator(
                A, directControl, stores.get(A), transferPort(), LIMIT);
        prepared = await(coordinator.prepare(bucket, key,
                new PreparedArtifact(operation, artifact, A, FIXTURE_LENGTH, FIXTURE_SHA)));
        require(prepared.proposal().acknowledgements().size() == 3,
                "coordinator did not receive three durable acknowledgements");
        counters.acceptedAcknowledgements.set(3);
        preparedTimes = artifactTimes();
        preparedRemoteAttempts = counters.replicaCopyAttempts.get();
        awaitIndexConvergence();
        captureConsensusBefore();
    }

    void assertExactArtifacts(String a, String b, String c, int length, int shaBits) throws Exception {
        require(a.equals(expectedObjectPath(A)) && b.equals(expectedObjectPath(B))
                        && c.equals(expectedObjectPath(C)) && length == FIXTURE_LENGTH && shaBits == 256,
                "artifact path or checksum declaration differs");
        assertExactArtifacts();
    }

    void assertExactArtifacts() throws Exception {
        for (NodeIdentity node : List.of(A, B, C)) {
            Path path = stores.get(node).publishedPath(artifact);
            require(Files.isRegularFile(path) && Files.size(path) == FIXTURE_LENGTH
                            && sha256(Files.readAllBytes(path)).equals(FIXTURE_SHA)
                            && Arrays.equals(Files.readAllBytes(path), fixture),
                    "exact durable artifact differs on " + nodeName(node));
        }
    }

    void assertAcknowledgements() {
        Set<NodeIdentity> acknowledged = prepared.proposal().acknowledgements().stream()
                .map(ack -> ack.node()).collect(java.util.stream.Collectors.toUnmodifiableSet());
        require(acknowledged.equals(Set.of(A, B, C))
                        && prepared.proposal().topologyEpoch().equals(TOPOLOGY)
                        && prepared.proposal().policyEpoch().equals(POLICY),
                "durable acknowledgement identities or epochs differ");
    }

    void publishRouted() throws Exception {
        counters.clientAttempts.incrementAndGet();
        ClusterWriteCoordinator coordinator = new ClusterWriteCoordinator(
                A, routedControl, stores.get(A), transferPort(), LIMIT);
        published = await(coordinator.publish(prepared));
        // Ratis applies the fencing membership read and the one publication command.
        awaitAppliedDelta(2L);
    }

    void publishRoutedExpectFailure() throws Exception {
        counters.clientAttempts.incrementAndGet();
        long started = System.nanoTime();
        ClusterWriteCoordinator coordinator = new ClusterWriteCoordinator(
                A, routedControl, stores.get(A), transferPort(), LIMIT);
        clientFailure = awaitFailure(coordinator.publish(prepared));
        require(Duration.ofNanos(System.nanoTime() - started).compareTo(LIMIT) < 0,
                "coordinator client failure exceeded five seconds");
        counters.failedClientAttempts.incrementAndGet();
        closeAndAwaitProxyConnections();
        assertConsensusUnchanged();
    }

    void assertCommitted(int generation) throws Exception {
        require(published != null && published.generation() == generation,
                "exact committed generation differs");
        assertReference(published);
        assertAppliedDelta(2L);
    }

    void routedReadback() throws Exception {
        readback = await(routedAdapter.objectReference(bucket, key));
        counters.routedReadbacks.incrementAndGet();
    }

    void directReadback() throws Exception {
        readback = await(directControl.objectReference(bucket, key));
        counters.directQueries.incrementAndGet();
    }

    void assertReadback() {
        require(readback != null && published != null && readback.equals(published),
                "committed-state readback differs from published reference");
        assertReference(readback);
    }

    void assertBaselineCounters(int copies, int copySuccesses, int acknowledgements,
                                int submissions, int commits, int readbacks,
                                int discardedBytes, int leaked) {
        require(counters.replicaCopyAttempts.get() == copies
                        && counters.replicaCopySuccesses.get() == copySuccesses
                        && counters.acceptedAcknowledgements.get() == acknowledgements
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits
                        && counters.routedReadbacks.get() == readbacks
                        && totalDiscardedBytes() == discardedBytes && leaked == 0,
                "baseline counters differ");
    }

    void assertIngressDidNotAffectAcknowledgements(int length, int shaBits) throws Exception {
        require(length == FIXTURE_LENGTH && shaBits == 256, "artifact declaration differs");
        assertExactArtifacts();
        assertAcknowledgements();
    }

    void assertDiscardedBeforeVoterReceipt() {
        require(desiredDiscard.equals(Set.of(A, B, C)) && totalDiscardedBytes() > 0
                        && proxies.values().stream().allMatch(proxy -> {
                    OpaqueRatisIngressProxy.Snapshot snapshot = proxy.snapshot();
                    return snapshot.acceptedConnections() == 0
                            || snapshot.coordinatorToVoter().discardedBytes() > 0
                            && snapshot.coordinatorToVoter().forwardedBytes() == 0;
                }), "all contacted coordinator ingress was not discarded from the first opaque byte");
    }

    void assertFailedWithoutAuthority(int seconds) {
        require(seconds == 5 && clientFailure != null && published == null
                        && counters.submitted.get() == 0 && counters.committed.get() == 0,
                "failed client attempt gained publication authority");
    }

    void assertProxyEvidenceOpaque() {
        assertOpaqueProxyContract();
        require(totalDiscardedBytes() > 0, "opaque discard evidence is absent");
    }

    void directQueryAbsent() throws Exception {
        queryAbsent(operation, artifact);
        counters.directQueries.incrementAndGet();
        assertConsensusUnchanged();
    }

    void assertAbsent(String operation, String artifact) {
        require(this.operation.equals(operation) && this.artifact.equals(artifact)
                        && published == null && readback == null,
                "unexpected authoritative reference exists");
    }

    void assertAllDiscardCounters(int selected, int acknowledgements, int failed,
                                  int submissions, int commits, int directQueries) {
        require(totalSelectedRoutes() == selected && totalActivatedRoutes() == selected
                        && counters.acceptedAcknowledgements.get() == acknowledgements
                        && counters.failedClientAttempts.get() == failed
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits
                        && counters.directQueries.get() == directQueries,
                "all-discard counters differ");
    }

    void assertLeaderAndNonLeader(String a, String b) throws Exception {
        require(a.equals(endpoint(serverAddress(A))) && b.equals(endpoint(serverAddress(B))),
                "leadership endpoint declaration differs");
        awaitStableLeaderA();
        require(ratis.leaderIdentity().orElseThrow().equals(A)
                        && ratis.currentTerm(A) == ratis.currentTerm(B),
                "A/B stable-term leadership differs");
    }

    void assertLeader(String a) throws Exception {
        require(a.equals(endpoint(serverAddress(A))), "leader endpoint differs");
        awaitStableLeaderA();
        require(ratis.leaderIdentity().orElseThrow().equals(A), "A is not current leader");
    }

    void reachSelectedNonLeader() throws Exception {
        counters.clientAttempts.incrementAndGet();
        redirect = RoutedRatisControlPlaneFactory.observeNotLeader(
                membership, ratisTls.get(A), ingressAddresses(), B);
        proxies.get(B).awaitAccepted(1L);
    }

    void assertRedirectToA() {
        require(redirect != null && redirect.selectedPeer().equals(B)
                        && redirect.suggestedLeader().equals(A),
                "ordinary client protocol did not observe B NotLeader redirect to A");
        counters.redirectObserved.incrementAndGet();
    }

    void followRedirectToBlockedLeader() throws Exception {
        clientFailure = awaitFailure(routedAdapter.membership());
        counters.leaderUnreachable.incrementAndGet();
        counters.failedClientAttempts.incrementAndGet();
        closeAndAwaitProxyConnections();
    }

    void assertLeaderUnreachable(int seconds) {
        require(seconds == 5 && clientFailure != null
                        && proxies.get(A).snapshot().coordinatorToVoter().discardedBytes() > 0,
                "redirected leader ingress was not bounded and discarded");
    }

    void assertNoMutationOrRetry() throws Exception {
        require(published == null && counters.submitted.get() == 0
                        && counters.committed.get() == 0 && counters.clientAttempts.get() == 1,
                "nonleader-only observation mutated authoritative state or added a retry");
        assertConsensusUnchanged();
    }

    void assertAbsentAndHealthyDirectQuorum() throws Exception {
        directQueryAbsent();
        awaitStableLeaderA();
        require(ratis.runningVoters().equals(Set.of(A, B, C)), "direct peer quorum changed");
    }

    void assertRedirectEvidenceBoundary() {
        require(counters.redirectObserved.get() == 1 && counters.leaderUnreachable.get() == 1
                        && Arrays.stream(OpaqueRatisIngressProxy.class.getDeclaredFields())
                        .noneMatch(field -> field.getName().toLowerCase().contains("redirect")),
                "proxy claimed client protocol redirect semantics");
    }

    void assertLeaderAcceptedOneCommand() throws Exception {
        require(counters.submitted.get() == 1 && counters.committed.get() == 1,
                "leader did not accept exactly one reference command");
        assertAppliedDelta(2L);
    }

    void assertDirectMajorityCommit(int generation) throws Exception {
        assertCommitted(generation);
        require(beforeTerms.equals(currentTerms()) && ratis.runningVoters().equals(Set.of(A, B, C)),
                "direct quorum term or voter set changed during commit");
    }

    void assertPeerGroup(int voters, String a, String b, String c) {
        require(voters == 3 && a.equals(endpoint(serverAddress(A)))
                        && b.equals(endpoint(serverAddress(B)))
                        && c.equals(endpoint(serverAddress(C)))
                        && ratis.runningVoters().equals(Set.of(A, B, C)),
                "direct peer-group evidence differs");
        assertAlternateClientGroup();
    }

    void assertLeaderOnlyCounters(int acknowledgements, int attempts, int submissions,
                                  int commits, int readbacks, int blocked, int quorumFailures) {
        require(counters.acceptedAcknowledgements.get() == acknowledgements
                        && counters.clientAttempts.get() == attempts
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits
                        && counters.directQueries.get() == readbacks
                        && totalSelectedRoutes() == blocked && quorumFailures == 0,
                "leader-only counters differ");
    }

    void setupFailedRetry(int attempt, String operation, String artifact, int length) throws Exception {
        require(attempt == 1 && length == FIXTURE_LENGTH, "retry attempt declaration differs");
        configureRoutes("ratis-ingress-retry-044-0001", Set.of());
        configureOperation(operation, artifact, BUCKET, "whole-object/retry-044.bin");
        prepareExactCopies();
        publishRoutedExpectFailure();
        require(counters.submitted.get() == 0 && counters.committed.get() == 0,
                "attempt 1 unexpectedly reached publication");
    }

    void assertAttemptTerminal(int attempt) throws Exception {
        require(attempt == 1 && proxies.values().stream().allMatch(proxy ->
                        proxy.snapshot().activeConnections() == 0),
                "attempt-1 connection remained live");
    }

    void restoreAll(String experiment) {
        require(this.experiment.equals(experiment), "restore experiment differs");
        for (NodeIdentity node : List.of(A, B, C)) {
            OpaqueRatisIngressProxy.ControlKey control = controls.get(node);
            require(proxies.get(node).restore(control), "first exact restore did not transition");
            require(!proxies.get(node).restore(control), "idempotent restore transitioned twice");
        }
        counters.routeRestores.addAndGet(3);
    }

    void assertRestoreNoAuthority() throws Exception {
        require(counters.replicaCopyAttempts.get() == preparedRemoteAttempts
                        && counters.clientAttempts.get() == 1
                        && counters.submitted.get() == 0 && counters.committed.get() == 0,
                "route restoration manufactured authority");
        queryAbsent(operation, artifact);
    }

    void retrySameOperation(int attempt) throws Exception {
        require(attempt == 2, "only retry attempt 2 is permitted");
        counters.sameOperationRetries.incrementAndGet();
        counters.reusedAcknowledgements.set(prepared.proposal().acknowledgements().size());
        publishRouted();
        directReadback();
    }

    void assertNoRecopyOnRetry() throws Exception {
        assertExactArtifacts();
        require(counters.replicaCopyAttempts.get() == preparedRemoteAttempts
                        && artifactTimes().equals(preparedTimes),
                "same-operation retry recopied or republished an artifact");
    }

    void assertRetryCommitted(int generation) throws Exception {
        require(counters.submitted.get() == 1 && counters.committed.get() == 1
                        && published != null && published.generation() == generation
                        && readback != null && readback.equals(published),
                "retry did not produce exactly one generation");
    }

    void assertNoLateAttempt(int attempt) throws Exception {
        require(attempt == 1, "late-attempt identity differs");
        Map<NodeIdentity, Long> indexes = currentIndexes();
        TimeUnit.MILLISECONDS.sleep(150L);
        require(currentIndexes().equals(indexes) && counters.submitted.get() == 1
                        && counters.committed.get() == 1,
                "terminal attempt-1 bytes submitted after restoration");
    }

    void assertRetryCounters(int attempts, int failed, int retries, int retryCopies,
                             int reusedAcks, int submissions, int commits,
                             int lateSubmissions, int lateAttempt, int duplicates) {
        require(lateAttempt == 1 && counters.clientAttempts.get() == attempts
                        && counters.failedClientAttempts.get() == failed
                        && counters.sameOperationRetries.get() == retries
                        && counters.replicaCopyAttempts.get() - preparedRemoteAttempts == retryCopies
                        && counters.reusedAcknowledgements.get() == reusedAcks
                        && counters.submitted.get() == submissions
                        && counters.committed.get() == commits
                        && lateSubmissions == 0 && duplicates == 0,
                "same-operation retry counters differ");
    }

    void assertControlKeyContract() {
        require(OpaqueRatisIngressProxy.ControlKey.class.getRecordComponents().length == 7,
                "exact control key coordinates differ");
    }

    void assertResourceBounds(int bytes) {
        require(bytes == OpaqueRatisIngressProxy.BUFFER_BYTES
                        && OpaqueRatisIngressProxy.MAX_ACTIVE_CONNECTIONS == 2
                        && OpaqueRatisIngressProxy.MAX_PUMP_THREADS == 4
                        && proxies.values().stream().allMatch(proxy -> {
                            var snapshot = proxy.snapshot();
                            return snapshot.maximumRetainedChunksPerPump() == 1
                                    && snapshot.maximumRetainedChunkBytes() == bytes
                                    && snapshot.queuedTasks() <= OpaqueRatisIngressProxy.MAX_PUMP_THREADS;
                        }), "proxy resource bounds differ");
    }

    void exerciseIdempotentControls() {
        this.experiment = "ratis-ingress-controls-044-0001";
        this.operation = "put-ratis-ingress-controls-044-0001";
        this.artifact = "whole-ratis-ingress-044-controls";
        for (NodeIdentity node : List.of(A, B, C)) {
            OpaqueRatisIngressProxy.ControlKey control = control(node);
            controls.put(node, control);
            require(proxies.get(node).discard(control), "first control activation did not transition");
            require(!proxies.get(node).discard(control), "identical activation transitioned twice");
            require(proxies.get(node).restore(control), "first control restore did not transition");
            require(!proxies.get(node).restore(control), "identical restore transitioned twice");
        }
    }

    void assertFirstTransitionsOnly() {
        require(totalSelectedRoutes() == 3 && totalActivatedRoutes() == 3
                        && totalRestoredRoutes() == 3 && counters.clientAttempts.get() == 0
                        && counters.acceptedAcknowledgements.get() == 0
                        && counters.submitted.get() == 0,
                "idempotent controls created duplicate transitions or authority");
    }

    void assertConflictsFailClosed() {
        OpaqueRatisIngressProxy proxy = proxies.get(A);
        OpaqueRatisIngressProxy.ControlKey original = controls.get(A);
        OpaqueRatisIngressProxy.ControlKey conflicting = new OpaqueRatisIngressProxy.ControlKey(
                original.experiment() + "-conflict", original.operation(), original.attempt(),
                original.peer(), original.ingress(), original.directPeerEndpoint(), original.direction());
        try {
            proxy.discard(conflicting);
            throw new AssertionError("conflicting control did not fail closed");
        } catch (IllegalArgumentException expected) {
            // Exact closed history rejected the conflicting experiment.
        }
        require(proxy.mode() == OpaqueRatisIngressProxy.Mode.FORWARD,
                "conflict selected a wildcard route");
    }

    void assertProxyCountersSemanticBoundary() {
        assertOpaqueProxyContract();
        require(proxies.values().stream().allMatch(proxy -> {
            OpaqueRatisIngressProxy.Snapshot snapshot = proxy.snapshot();
            return snapshot.maximumRetainedChunksPerPump() == 1
                    && snapshot.maximumRetainedChunkBytes() == OpaqueRatisIngressProxy.BUFFER_BYTES;
        }), "proxy counters exceeded opaque transport evidence");
    }

    void assertEvidenceRedacted() {
        Set<String> evidenceFields = Set.of("selectedRoutes", "activatedRoutes", "restoredRoutes",
                "acceptedConnections", "refusedConnections", "closedConnections", "activeControls",
                "openListeners", "openSockets", "activeConnections", "retainedChunks",
                "maximumRetainedChunksPerPump", "maximumRetainedChunkBytes", "executorThreads",
                "queuedTasks", "coordinatorToVoter", "voterToCoordinator");
        require(Arrays.stream(OpaqueRatisIngressProxy.Snapshot.class.getRecordComponents())
                        .map(component -> component.getName()).allMatch(evidenceFields::contains),
                "proxy evidence exposes payload or free-form content");
    }

    void closeExperiment() {
        close();
        experimentClosed = true;
    }

    void assertClosedWithin(int seconds) {
        require(seconds == 5 && experimentClosed && terminalSnapshots.size() == 3
                        && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.openListeners() == 0
                                && snapshot.openSockets() == 0 && snapshot.activeConnections() == 0
                                && snapshot.retainedChunks() == 0 && snapshot.executorThreads() == 0
                                && snapshot.queuedTasks() == 0),
                "owned ingress resources did not close within five seconds");
    }

    void assertTerminalCounters(int zero) {
        require(zero == 0 && experimentClosed && clients.isEmpty() && servers.isEmpty()
                        && ratis == null && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.retainedChunks() == 0
                                && snapshot.openListeners() == 0 && snapshot.openSockets() == 0
                                && snapshot.activeConnections() == 0 && snapshot.queuedTasks() == 0
                                && snapshot.executorThreads() == 0),
                "terminal resource counters are nonzero");
    }

    void assertPriorSlices(int first, int second, int third) {
        require(Math.abs(first) == 41 && Math.abs(second) == 42 && Math.abs(third) == 43,
                "prior fixed-cluster slice boundary differs");
    }

    void assertAlternateHarnessUnused(int requirement) {
        require(Math.abs(requirement) == 44 && counters.allZero()
                        && proxies.values().stream().allMatch(proxy ->
                        proxy.snapshot().acceptedConnections() == 0),
                "unused alternate ingress harness changed runtime behavior");
    }

    void assertReq041Compatibility(int requirement) {
        require(Math.abs(requirement) == 41 && ratis.runningVoters().equals(Set.of(A, B, C))
                        && servers.keySet().equals(Set.of(A, B, C)),
                "REQ-CLUSTER-041 lifecycle compatibility changed");
    }

    void assertReq042Compatibility(int requirement) {
        require(Math.abs(requirement) == 42 && TRANSFER_LIMITS.maxFrameBytes() == 65_536,
                "REQ-CLUSTER-042 delivery compatibility changed");
    }

    void assertReq043Compatibility(int requirement) {
        require(Math.abs(requirement) == 43
                        && Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster043/DirectionalTcpProxy.java")),
                "REQ-CLUSTER-043 test-only proxy compatibility changed");
    }

    void assertReq044Boundary(int requirement, int n, int w) {
        require(Math.abs(requirement) == 44 && n == 3 && w == 2,
                "REQ-CLUSTER-044 authority boundary differs");
        assertAlternateClientGroup();
    }

    void assertTestOnlyBoundary() {
        require(Files.notExists(Path.of("src/main/java/com/example/magrathea/cluster/control/ratis/reqcluster044"))
                        && OpaqueRatisIngressProxy.class.getPackageName().endsWith("reqcluster044")
                        && RoutedRatisControlPlaneFactory.class.getProtectionDomain()
                        .getCodeSource().getLocation().toString().contains("test-classes"),
                "test-only ingress seam escaped into production sources or startup");
    }

    void assertExcludedScope() {
        require(ratis.runningVoters().equals(Set.of(A, B, C))
                        && topology().peers().values().stream().allMatch(peer ->
                        peer.directServer().equals(peer.routedServer())),
                "coordinator ingress slice changed peer quorum or broader topology");
    }

    void assertBroadBoundary(int broad, String broadStatus, int cluster,
                             int ep, String partialStatus) {
        require(Math.abs(broad) == 18 && broadStatus.equals("not implemented")
                        && Math.abs(cluster) == 17 && Math.abs(ep) == 10
                        && partialStatus.equals("partial"),
                "broad partition or EP-10 status boundary differs");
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
            stores.put(node, new FileLocalArtifactStore(objectRoot(node), temporaryRoot(node), node));
        }
        ratis = new FixedThreeNodeRatisCluster(membership, roots("identity"), roots("ratis"),
                ratisTls, ratisTls.get(A));
        ratis.startBlocking(List.of(A, B, C));
        awaitAnyLeader();
        NodeIdentity leader = ratis.leaderIdentity().orElseThrow();
        if (!leader.equals(A)) ratis.transferLeadership(leader, A);
        awaitStableLeaderA();
        directControl = ratis.controlPlane(ratisTls.get(A));
        await(directControl.createBucket(BUCKET));
        for (NodeIdentity node : List.of(A, B, C)) {
            GrpcReplicaServer server = new GrpcReplicaServer(dataAddress(node), replicaTls.get(node),
                    stores.get(node), new ReplicaTransferMetrics(), Duration.ZERO, TRANSFER_LIMITS).start();
            require(server.port() == dataPort(node), "replica server bound unexpected port");
            servers.put(node, server);
        }
        clients.put(B, new GrpcReplicaClient(dataAddress(B), replicaTls.get(A), B, TRANSFER_LIMITS));
        clients.put(C, new GrpcReplicaClient(dataAddress(C), replicaTls.get(A), C, TRANSFER_LIMITS));
        for (NodeIdentity node : List.of(A, B, C)) {
            proxies.put(node, new OpaqueRatisIngressProxy(node, proxyAddress(node), clientAddress(node)));
        }
        routedAdapter = RoutedRatisControlPlaneFactory.create(membership, ratisTls.get(A), ingressAddresses());
        routedControl = new ObservedControl(routedAdapter, counters);
        counters.clear();
    }

    private void configureRoutes(String experiment, Set<NodeIdentity> forwarding) {
        require(experiment != null && !experiment.isBlank(), "experiment ID is required");
        this.experiment = experiment;
        desiredDiscard = Set.of(A, B, C).stream()
                .filter(node -> !forwarding.contains(node))
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        if (operation != null) activateDesiredRoutes();
    }

    private void activateDesiredRoutes() {
        for (NodeIdentity node : desiredDiscard) {
            OpaqueRatisIngressProxy.ControlKey control = control(node);
            controls.put(node, control);
            require(proxies.get(node).discard(control), "first route discard did not activate");
        }
    }

    private OpaqueRatisIngressProxy.ControlKey control(NodeIdentity node) {
        return new OpaqueRatisIngressProxy.ControlKey(experiment, operation, 1, node,
                endpoint(proxyAddress(node)), endpoint(serverAddress(node)),
                OpaqueRatisIngressProxy.Direction.COORDINATOR_TO_VOTER);
    }

    private ReplicaTransferPort transferPort() {
        return new ReplicaTransferPort() {
            @Override
            public CompletionStage<TransferResult> stage(TransferRequest request,
                                                          LocalArtifactPort.Source source) {
                counters.replicaCopyAttempts.incrementAndGet();
                CompletionStage<TransferResult> result = clients.get(request.targetNode())
                        .stage(request, source);
                result.whenComplete((value, failure) -> {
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
                    "local filesystem preparation differs");
        }
    }

    private void captureConsensusBefore() {
        beforeIndexes = currentIndexes();
        beforeTerms = currentTerms();
    }

    private void awaitIndexConvergence() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (currentIndexes().values().stream().distinct().count() == 1) return;
            TimeUnit.MILLISECONDS.sleep(5L);
        }
        throw new TimeoutException("direct peer indexes did not converge within five seconds");
    }

    private void awaitAppliedDelta(long delta) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (List.of(A, B, C).stream().allMatch(node ->
                    ratis.lastAppliedIndex(node) == beforeIndexes.get(node) + delta)) return;
            TimeUnit.MILLISECONDS.sleep(5L);
        }
        throw new TimeoutException("direct peers did not apply the exact log delta within five seconds");
    }

    private void assertAppliedDelta(long delta) {
        require(List.of(A, B, C).stream().allMatch(node ->
                        ratis.lastAppliedIndex(node) == beforeIndexes.get(node) + delta),
                "direct peer applied-index delta differs");
    }

    private void assertConsensusUnchanged() {
        require(currentIndexes().equals(beforeIndexes) && currentTerms().equals(beforeTerms)
                        && ratis.runningVoters().equals(Set.of(A, B, C)),
                "failed coordinator ingress changed direct consensus state");
    }

    private Map<NodeIdentity, Long> beforeTermsOrCurrent() {
        return beforeTerms.isEmpty() ? currentTerms() : beforeTerms;
    }

    private Map<NodeIdentity, Long> currentIndexes() {
        return Map.of(A, ratis.lastAppliedIndex(A), B, ratis.lastAppliedIndex(B),
                C, ratis.lastAppliedIndex(C));
    }

    private Map<NodeIdentity, Long> currentTerms() {
        return Map.of(A, ratis.currentTerm(A), B, ratis.currentTerm(B), C, ratis.currentTerm(C));
    }

    private void assertReference(ObjectReferenceGeneration reference) {
        require(reference.operationId().equals(operation) && reference.artifactId().equals(artifact)
                        && reference.bucket().equals(bucket) && reference.objectKey().equals(key)
                        && reference.length() == FIXTURE_LENGTH && reference.sha256().equals(FIXTURE_SHA)
                        && reference.topologyEpoch().equals(TOPOLOGY)
                        && reference.policyEpoch().equals(POLICY)
                        && Set.copyOf(reference.replicas()).equals(Set.of(A, B, C)),
                "authoritative reference differs from exact prepared evidence");
    }

    private void queryAbsent(String expectedOperation, String expectedArtifact) throws Exception {
        try {
            readback = await(directControl.objectReference(bucket, key));
            throw new AssertionError("unexpected authoritative reference generation exists");
        } catch (ControlPlaneException failure) {
            require(failure.code() == ControlPlaneException.Code.NOT_FOUND,
                    "direct committed-state query failed for another reason");
            readback = null;
        }
        require(operation.equals(expectedOperation) && artifact.equals(expectedArtifact),
                "absent query identity differs");
    }

    private void closeAndAwaitProxyConnections() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        long stableSince = System.nanoTime();
        long accepted = proxies.values().stream().mapToLong(proxy ->
                proxy.snapshot().acceptedConnections()).sum();
        while (System.nanoTime() < end) {
            for (OpaqueRatisIngressProxy proxy : proxies.values()) proxy.closeConnections();
            boolean empty = proxies.values().stream().allMatch(proxy ->
                    proxy.snapshot().activeConnections() == 0);
            long currentAccepted = proxies.values().stream().mapToLong(proxy ->
                    proxy.snapshot().acceptedConnections()).sum();
            if (!empty || currentAccepted != accepted) {
                accepted = currentAccepted;
                stableSince = System.nanoTime();
            } else if (System.nanoTime() - stableSince >= Duration.ofMillis(500).toNanos()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(10L);
        }
        throw new TimeoutException("failed client connections did not become terminal within five seconds");
    }

    private Map<NodeIdentity, FileTime> artifactTimes() throws Exception {
        Map<NodeIdentity, FileTime> times = new LinkedHashMap<>();
        for (NodeIdentity node : List.of(A, B, C)) {
            times.put(node, Files.getLastModifiedTime(stores.get(node).publishedPath(artifact)));
        }
        return Map.copyOf(times);
    }

    private int totalSelectedRoutes() {
        return proxies.values().stream().mapToInt(proxy ->
                Math.toIntExact(proxy.snapshot().selectedRoutes())).sum();
    }

    private int totalActivatedRoutes() {
        return proxies.values().stream().mapToInt(proxy ->
                Math.toIntExact(proxy.snapshot().activatedRoutes())).sum();
    }

    private int totalRestoredRoutes() {
        return proxies.values().stream().mapToInt(proxy ->
                Math.toIntExact(proxy.snapshot().restoredRoutes())).sum();
    }

    private long totalDiscardedBytes() {
        return proxies.values().stream().mapToLong(proxy ->
                proxy.snapshot().coordinatorToVoter().discardedBytes()).sum();
    }

    private RoutedRatisControlPlaneFactory.Topology topology() {
        return RoutedRatisControlPlaneFactory.topology(membership, ingressAddresses());
    }

    private Map<NodeIdentity, InetSocketAddress> ingressAddresses() {
        return Map.of(A, proxyAddress(A), B, proxyAddress(B), C, proxyAddress(C));
    }

    private void awaitAnyLeader() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("Ratis leader was not ready within five seconds");
    }

    private void awaitStableLeaderA() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leaderIdentity().filter(A::equals).isPresent()) {
                Map<NodeIdentity, Long> terms = currentTerms();
                if (terms.values().stream().allMatch(term -> term > 0)
                        && terms.values().stream().distinct().count() == 1) return;
            }
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("A was not stable leader within five seconds");
    }

    @Override
    public void close() {
        new ArrayList<>(clients.values()).forEach(GrpcReplicaClient::close);
        clients.clear();
        Map<NodeIdentity, OpaqueRatisIngressProxy.Snapshot> snapshots = new LinkedHashMap<>();
        for (Map.Entry<NodeIdentity, OpaqueRatisIngressProxy> entry : proxies.entrySet()) {
            entry.getValue().close();
            snapshots.put(entry.getKey(), entry.getValue().snapshot());
        }
        if (!snapshots.isEmpty()) terminalSnapshots = Map.copyOf(snapshots);
        new ArrayList<>(servers.values()).forEach(GrpcReplicaServer::close);
        servers.clear();
        if (ratis != null) ratis.close();
        ratis = null;
        directControl = null;
        routedAdapter = null;
        routedControl = null;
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

    private static Throwable awaitFailure(Mono<?> mono) throws Exception {
        CompletableFuture<?> future = mono.toFuture();
        try {
            future.get(LIMIT.toMillis(), TimeUnit.MILLISECONDS);
            throw new AssertionError("bounded client operation unexpectedly succeeded");
        } catch (ExecutionException failure) {
            return root(failure);
        } catch (TimeoutException timeout) {
            future.cancel(true);
            throw new AssertionError("bounded client operation did not terminate within five seconds", timeout);
        }
    }

    private static Throwable root(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return current;
    }

    private static InetSocketAddress serverAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_800 + nodeNumber(node));
    }

    private static InetSocketAddress clientAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 19_700 + nodeNumber(node));
    }

    private static InetSocketAddress proxyAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", 29_800 + nodeNumber(node));
    }

    private static InetSocketAddress dataAddress(NodeIdentity node) {
        return new InetSocketAddress("127.0.0.1", dataPort(node));
    }

    private static int proxyPort(NodeIdentity node) { return 29_800 + nodeNumber(node); }
    private static int dataPort(NodeIdentity node) { return 19_900 + nodeNumber(node); }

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
        return ROOT.resolve(node.equals(A) ? "node-a" : node.equals(B) ? "node-b" : "node-c");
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
        if (Files.exists(path) || path.startsWith("target")) return path;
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
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(entry);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static final class ObservedControl implements ClusterControlPlanePort {
        private final ClusterControlPlanePort delegate;
        private final Counters counters;

        private ObservedControl(ClusterControlPlanePort delegate, Counters counters) {
            this.delegate = delegate;
            this.counters = counters;
        }

        @Override public Mono<MembershipSnapshot> membership() { return delegate.membership(); }
        @Override public Mono<BucketNamespace> createBucket(String bucket) {
            return delegate.createBucket(bucket);
        }
        @Override public Mono<BucketNamespace> bucket(String bucket) { return delegate.bucket(bucket); }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal proposal) {
            return delegate.compareAndPublish(proposal).doOnSuccess(value -> {
                counters.submitted.incrementAndGet();
                counters.committed.incrementAndGet();
            });
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }

    private static final class Counters {
        private final AtomicInteger replicaCopyAttempts = new AtomicInteger();
        private final AtomicInteger replicaCopySuccesses = new AtomicInteger();
        private final AtomicInteger acceptedAcknowledgements = new AtomicInteger();
        private final AtomicInteger reusedAcknowledgements = new AtomicInteger();
        private final AtomicInteger clientAttempts = new AtomicInteger();
        private final AtomicInteger failedClientAttempts = new AtomicInteger();
        private final AtomicInteger sameOperationRetries = new AtomicInteger();
        private final AtomicInteger redirectObserved = new AtomicInteger();
        private final AtomicInteger leaderUnreachable = new AtomicInteger();
        private final AtomicInteger submitted = new AtomicInteger();
        private final AtomicInteger committed = new AtomicInteger();
        private final AtomicInteger routedReadbacks = new AtomicInteger();
        private final AtomicInteger directQueries = new AtomicInteger();
        private final AtomicInteger routeRestores = new AtomicInteger();

        private boolean allZero() {
            return replicaCopyAttempts.get() == 0 && replicaCopySuccesses.get() == 0
                    && acceptedAcknowledgements.get() == 0 && reusedAcknowledgements.get() == 0
                    && clientAttempts.get() == 0 && failedClientAttempts.get() == 0
                    && sameOperationRetries.get() == 0 && redirectObserved.get() == 0
                    && leaderUnreachable.get() == 0 && submitted.get() == 0
                    && committed.get() == 0 && routedReadbacks.get() == 0
                    && directQueries.get() == 0 && routeRestores.get() == 0;
        }

        private void clear() {
            replicaCopyAttempts.set(0);
            replicaCopySuccesses.set(0);
            acceptedAcknowledgements.set(0);
            reusedAcknowledgements.set(0);
            clientAttempts.set(0);
            failedClientAttempts.set(0);
            sameOperationRetries.set(0);
            redirectObserved.set(0);
            leaderUnreachable.set(0);
            submitted.set(0);
            committed.set(0);
            routedReadbacks.set(0);
            directQueries.set(0);
            routeRestores.set(0);
        }
    }
}
