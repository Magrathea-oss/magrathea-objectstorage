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
import io.cucumber.datatable.DataTable;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.LeaderNotReadyException;
import org.apache.ratis.protocol.exceptions.LeaderSteppingDownException;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.protocol.exceptions.NotReplicatedException;
import org.apache.ratis.protocol.exceptions.RaftRetryFailureException;
import org.apache.ratis.protocol.exceptions.ReadIndexException;
import org.apache.ratis.protocol.exceptions.ResourceUnavailableException;
import org.apache.ratis.protocol.exceptions.ServerNotReadyException;
import org.apache.ratis.protocol.exceptions.TimeoutIOException;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.TimeDuration;
import reactor.core.publisher.Mono;

import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/** Public test facade for the dedicated REQ-CLUSTER-047 Story BDD glue. */
public final class ReqCluster047TestFacade implements AutoCloseable {
    private static final NodeIdentity A =
            NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B =
            NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C =
            NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    private static final List<NodeIdentity> NODES = List.of(A, B, C);
    private static final Set<NodeIdentity> VOTERS = Set.of(A, B, C);
    private static final int FIXTURE_LENGTH = 134;
    private static final String FIXTURE_SHA =
            "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    private static final String BUCKET = "ep10-total-isolation";
    private static final String TOPOLOGY = "topology-1";
    private static final String POLICY = "policy-1";
    private static final Duration REQUEST_LIMIT = Duration.ofSeconds(5);
    private static final Duration CLIENT_REPLY_LIMIT = Duration.ofMillis(4_500L);
    private static final Duration ELECTION_LIMIT = Duration.ofSeconds(10);
    private static final Duration START_LIMIT = Duration.ofSeconds(20);
    private static final Duration ZERO_LEADER_OBSERVATION = Duration.ofSeconds(3);
    private static final Duration STABLE_ABSENCE_OBSERVATION = Duration.ofSeconds(1);
    private static final Duration SAMPLE_CADENCE = Duration.ofMillis(50L);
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
    private final Map<String, PinnedRequest> pinnedRequests = new LinkedHashMap<>();
    private final Map<String, ActualOutcome> pinnedOutcomes = new LinkedHashMap<>();
    private final List<LeaderSample> zeroLeaderSamples = new ArrayList<>();
    private final List<LeaderSample> recoverySamples = new ArrayList<>();
    private final AtomicLong nextCallId = new AtomicLong(47_000L);
    private final Counters counters = new Counters();

    private ReqCluster045RatisCluster ratis;
    private RatisControlPlaneAdapter directControl;
    private byte[] fixture;
    private long initialTerm;
    private String experiment;
    private String operation;
    private String artifact;
    private String key;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private ActualOutcome uncertainOutcome;
    private ObjectReferenceGeneration resolvedBeforeRetry;
    private ObjectReferenceGeneration retryResult;
    private Map<NodeIdentity, ConnectivityProbeEvidence> connectivityProbeEvidence = Map.of();
    private Map<NodeIdentity, FileTime> preparedTimes = Map.of();
    private Map<NodeIdentity, Long> appliedBeforeUncertain = Map.of();
    private Map<NodeIdentity, Long> committedBeforeUncertain = Map.of();
    private Map<NodeIdentity, Long> appliedBeforeRetry = Map.of();
    private Map<NodeIdentity, Long> committedBeforeRetry = Map.of();
    private RestorationAuthoritySnapshot restorationAuthorityBefore;
    private RestorationAuthoritySnapshot restorationAuthorityAfter;
    private int opaqueConnectivityProbeCount;
    private boolean stableProxyAddressedLeadershipObserved;
    private boolean followersIdentifiedA;
    private boolean isolationActive;
    private boolean oldASteppedDown;
    private boolean resourcesClosed;
    private boolean compatibilityObserved;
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
        pinnedRequests.clear();
        pinnedOutcomes.clear();
        zeroLeaderSamples.clear();
        recoverySamples.clear();
        counters.clear();
        nextCallId.set(47_000L);
        fixture = Files.readAllBytes(resolve(FIXTURE));
        initialTerm = -1L;
        experiment = null;
        operation = null;
        artifact = null;
        key = null;
        prepared = null;
        uncertainOutcome = null;
        resolvedBeforeRetry = null;
        retryResult = null;
        connectivityProbeEvidence = Map.of();
        preparedTimes = Map.of();
        appliedBeforeUncertain = Map.of();
        committedBeforeUncertain = Map.of();
        appliedBeforeRetry = Map.of();
        committedBeforeRetry = Map.of();
        restorationAuthorityBefore = null;
        restorationAuthorityAfter = null;
        opaqueConnectivityProbeCount = 0;
        stableProxyAddressedLeadershipObserved = false;
        followersIdentifiedA = false;
        isolationActive = false;
        oldASteppedDown = false;
        resourcesClosed = false;
        compatibilityObserved = false;
        terminalSnapshots = Map.of();
        startActualCluster();
    }

    public void validationMode(String mode, String requirement) {
        require(mode.equals("fixed A/B/C custom test-source Ratis acceptance harness"
                        + " with production state machine, codec, group ID, UUID-bound mTLS,"
                        + " identity persistence, and snapshots; test-only TLS-transparent"
                        + " peer-group TCP proxies; actual Ratis client outcomes; finite"
                        + " payload-free observations; and committed-state inspection"),
                "validation mode differs");
        require(requirement.equals("REQ-CLUSTER-047"), "requirement differs");
        assertRunningThree();
    }

    public void fixedNodes(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "configuration source differs");
        for (NodeIdentity node : NODES) {
            String identity = Files.readString(identityRoot(node).resolve("node.uuid"),
                    StandardCharsets.US_ASCII).trim();
            require(identity.equals(node.toString()),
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
                            && row.get("direct replica-data endpoint")
                            .equals(endpoint(dataAddress(node))),
                    "route differs for " + name(node));
        }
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
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredMethods())
                        .map(method -> method.getName().toLowerCase())
                        .noneMatch(name -> name.contains("heartbeat") || name.contains("vote")
                                || name.contains("append") || name.contains("request")
                                || name.contains("protobuf") || name.contains("tls")),
                "proxy API claims protocol semantics");
    }

    public void fixture(String path, int length, String sha) throws Exception {
        require(path.equals(FIXTURE.toString()) && length == FIXTURE_LENGTH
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

    public void deadlines() {
        require(ELECTION_LIMIT.equals(Duration.ofSeconds(10))
                        && ZERO_LEADER_OBSERVATION.compareTo(Duration.ofSeconds(3)) >= 0
                        && REQUEST_LIMIT.equals(Duration.ofSeconds(5)),
                "bounded deadlines differ");
    }

    public void countersBeginAtZero() {
        counters.clear();
        pinnedOutcomes.clear();
        zeroLeaderSamples.clear();
        recoverySamples.clear();
        proxies.values().forEach(OpaquePeerIngressProxy::resetEvidenceCounters);
        require(counters.allZero(), "semantic counters did not begin at zero");
    }

    public void exactTargets(String a, String b, String c,
                             String aa, String bb, String cc) {
        require(List.of(a, b, c).equals(NODES.stream()
                        .map(ReqCluster047TestFacade::proxyAddress)
                        .map(ReqCluster047TestFacade::endpoint).toList())
                        && List.of(aa, bb, cc).equals(NODES.stream()
                        .map(ReqCluster047TestFacade::peerAddress)
                        .map(ReqCluster047TestFacade::endpoint).toList()),
                "proxy target/backend mapping differs");
        for (NodeIdentity node : NODES) {
            require(proxies.get(node).ingressEndpoint().equals(endpoint(proxyAddress(node)))
                            && proxies.get(node).targetEndpoint().equals(endpoint(peerAddress(node))),
                    "runtime route differs for " + name(node));
        }
    }

    public void configureOperation(String operation, String artifact,
                                   String bucket, String key) {
        require(bucket.equals(BUCKET) && operation != null && !operation.isBlank()
                        && artifact != null && !artifact.isBlank()
                        && key != null && !key.isBlank(), "operation identity differs");
        this.operation = operation;
        this.artifact = artifact;
        this.key = key;
    }

    public void inspectForwardingBaseline() throws Exception {
        ReqCluster045RatisCluster.LeadershipSnapshot sample = ratis.leadershipSnapshot();
        require(sample.runningVoters().equals(VOTERS)
                        && sample.leaderReadyVoters().equals(Set.of(A))
                        && sample.terms().values().stream().distinct().count() == 1,
                "forwarding baseline differs");
        stableProxyAddressedLeadershipObserved = proxyAddressedPeerGroup();
        require(stableProxyAddressedLeadershipObserved,
                "stable leadership was not observed on the proxy-addressed peer group");
        assertReferenceAbsentAtEveryVoter();
    }

    public void assertLeaderA(String termName) {
        require(termName.equals("initial-a-term")
                        && ratis.leadershipSnapshot().leaderReadyVoters().equals(Set.of(A))
                        && ratis.currentTerm(A) == initialTerm,
                "recorded A leadership differs");
    }

    public void followersReportA() {
        require(ratis.reportedLeader(B).filter(A::equals).isPresent()
                        && ratis.reportedLeader(C).filter(A::equals).isPresent()
                        && ratis.currentTerm(B) == initialTerm
                        && ratis.currentTerm(C) == initialTerm,
                "followers do not report A in the initial term");
        followersIdentifiedA = true;
        assertRunningThree();
    }

    public void assertNoSelectedReference() throws Exception {
        assertReferenceAbsentAtEveryVoter();
    }

    public void opaqueConnectivityProbe(int seconds) throws Exception {
        require(seconds == 5, "connectivity-probe deadline differs");
        Map<NodeIdentity, ConnectivityProbeEvidence> evidence = new LinkedHashMap<>();
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy proxy = proxies.get(node);
            OpaquePeerIngressProxy.Snapshot before = proxy.snapshot();
            InetSocketAddress ingress = proxyAddress(node);
            try (SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault()
                    .createSocket(ingress.getHostString(), ingress.getPort())) {
                socket.setSoTimeout(1_000);
                opaqueConnectivityProbeCount++;
                try {
                    socket.startHandshake();
                } catch (IOException expected) {
                    // This untrusted probe has no test-CA identity and exchanges only opaque bytes.
                }
            }
            long end = System.nanoTime() + REQUEST_LIMIT.toNanos();
            while (System.nanoTime() < end) {
                OpaquePeerIngressProxy.Snapshot after = proxy.snapshot();
                if (after.acceptedConnections() > before.acceptedConnections()
                        && after.sourceToPeer().forwardedBytes()
                        > before.sourceToPeer().forwardedBytes()
                        && after.peerToSource().forwardedBytes()
                        > before.peerToSource().forwardedBytes()) {
                    evidence.put(node, new ConnectivityProbeEvidence(before, after));
                    break;
                }
                TimeUnit.MILLISECONDS.sleep(10L);
            }
            require(evidence.containsKey(node),
                    "bounded opaque connectivity probe did not cross " + name(node));
        }
        connectivityProbeEvidence = Map.copyOf(evidence);
    }

    public void assertProbeForwardingEvidence() {
        require(connectivityProbeEvidence.keySet().equals(VOTERS)
                        && connectivityProbeEvidence.values().stream().allMatch(evidence ->
                        evidence.after().acceptedConnections()
                                > evidence.before().acceptedConnections()
                                && evidence.after().sourceToPeer().forwardedBytes()
                                > evidence.before().sourceToPeer().forwardedBytes()
                                && evidence.after().peerToSource().forwardedBytes()
                                > evidence.before().peerToSource().forwardedBytes()
                                && evidence.after().sourceToPeer().discardedBytes() == 0
                                && evidence.after().peerToSource().discardedBytes() == 0)
                        && NODES.stream().allMatch(node -> {
                    OpaquePeerIngressProxy proxy = proxies.get(node);
                    return proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD
                            && proxy.ingressEndpoint().equals(endpoint(proxyAddress(node)))
                            && proxy.targetEndpoint().equals(endpoint(peerAddress(node)));
                }), "opaque connectivity-probe forwarding evidence differs");
    }

    public void assertProbeAndActualPeerEvidenceBoundary() {
        require(opaqueConnectivityProbeCount == NODES.size()
                        && connectivityProbeEvidence.keySet().equals(VOTERS),
                "opaque connectivity probes are incomplete");
        require(stableProxyAddressedLeadershipObserved && followersIdentifiedA
                        && initialTerm > 0L && proxyAddressedPeerGroup(),
                "actual proxy-addressed leadership evidence was not observed separately");
    }

    public void assertOpaqueEvidenceBoundary() { opaqueContract(); }

    public void selectIsolation(String experiment, String a, String b, String c) {
        require(experiment.equals("total-target-isolation-047-0001")
                        && a.equals(endpoint(proxyAddress(A)))
                        && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C))),
                "total-isolation control differs");
        this.experiment = experiment;
    }

    public void activateAllIsolation() throws Exception {
        if (isolationActive) return;
        if (experiment == null) experiment = "total-target-isolation-047-0001";
        Map<NodeIdentity, OpaquePeerIngressProxy.Snapshot> before = snapshots();
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy.ControlKey control = control(node);
            controls.put(node, control);
            require(proxies.get(node).discard(control),
                    "first discard did not activate for " + name(node));
        }
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy.Snapshot prior = before.get(node);
            proxies.get(node).awaitDiscardedAfter(prior.acceptedConnections(),
                    prior.sourceToPeer().discardedBytes());
        }
        proxies.values().forEach(OpaquePeerIngressProxy::closeConnections);
        for (OpaquePeerIngressProxy proxy : proxies.values()) proxy.awaitNoConnections();
        isolationActive = true;
        counters.routeActivations.set(3);
    }

    public void assertAllDiscard() {
        require(isolationActive && proxies.values().stream().allMatch(proxy ->
                        proxy.mode() == OpaquePeerIngressProxy.Mode.DISCARD),
                "route-state set is not all DISCARD");
    }

    public void assertDiscardedReconnectBytes(String a, String b, String c) {
        require(List.of(a, b, c).equals(NODES.stream()
                        .map(ReqCluster047TestFacade::peerAddress)
                        .map(ReqCluster047TestFacade::endpoint).toList())
                        && proxies.values().stream().allMatch(proxy ->
                        proxy.snapshot().acceptedConnections() > 0
                                && proxy.snapshot().sourceToPeer().discardedBytes() > 0),
                "actual reconnect bytes were not discarded on every target route");
    }

    public void assertRunningWithoutChanges() { assertRunningThree(); }

    public void awaitAStepDown(int seconds) throws Exception {
        require(seconds == 10 && isolationActive, "stepdown precondition differs");
        long end = System.nanoTime() + ELECTION_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            ReqCluster045RatisCluster.LeadershipSnapshot sample = ratis.leadershipSnapshot();
            counters.leaderSamples.incrementAndGet();
            if (!sample.leaderReadyVoters().contains(A)) {
                oldASteppedDown = true;
                return;
            }
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        throw new TimeoutException("old A remained leader-ready beyond the election deadline");
    }

    public void assertAObservedNonLeader() {
        require(oldASteppedDown
                        && !ratis.leadershipSnapshot().leaderReadyVoters().contains(A),
                "A was not observed directly as nonleader");
    }

    public void sampleZeroLeaders() throws Exception {
        require(oldASteppedDown, "zero-leader sampling began before A stepped down");
        zeroLeaderSamples.clear();
        long started = System.nanoTime();
        long end = started + ZERO_LEADER_OBSERVATION.toNanos();
        int sequence = 0;
        while (System.nanoTime() < end) {
            zeroLeaderSamples.add(sample(++sequence));
            counters.leaderSamples.incrementAndGet();
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        zeroLeaderSamples.add(sample(++sequence));
        require(System.nanoTime() - started >= ZERO_LEADER_OBSERVATION.toNanos(),
                "zero-leader observation ended before three seconds");
    }

    public void assertEverySampleZero() {
        require(zeroLeaderSamples.size() >= 2
                        && zeroLeaderSamples.stream().allMatch(sample ->
                        sample.running().equals(VOTERS) && sample.leaders().isEmpty()),
                "a complete isolation sample was not running-three/zero-leader");
    }

    public void assertNeverMultipleLeaders() {
        require(zeroLeaderSamples.stream().noneMatch(sample -> sample.leaders().size() > 1),
                "a simultaneous leader-ready sample was observed");
    }

    public void assertTermEvolutionBoundary() {
        require(zeroLeaderSamples.stream().allMatch(sample ->
                        sample.terms().keySet().equals(VOTERS)
                                && sample.terms().values().stream().allMatch(term -> term > 0L)),
                "term observations are incomplete");
    }

    public void assertFiniteObservationBoundary() {
        assertEverySampleZero();
        require(isolationActive, "finite observation outlived its isolation control");
    }

    public void establishIsolation() throws Exception {
        selectIsolation("total-target-isolation-047-0001",
                endpoint(proxyAddress(A)), endpoint(proxyAddress(B)), endpoint(proxyAddress(C)));
        activateAllIsolation();
        awaitAStepDown(10);
        sampleZeroLeaders();
        assertEverySampleZero();
    }

    public void bindPinnedRequests(DataTable table) {
        List<Map<String, String>> rows = table.asMaps();
        require(rows.size() == 3, "exactly three pinned requests are required");
        pinnedRequests.clear();
        for (int index = 0; index < rows.size(); index++) {
            NodeIdentity node = NODES.get(index);
            Map<String, String> row = rows.get(index);
            String expectedRequest = "pinned-isolated-" + name(node).toLowerCase()
                    + "-047-0001";
            require(row.get("request").equals(expectedRequest)
                            && row.get("peer").equals(name(node))
                            && row.get("direct client endpoint")
                            .equals(endpoint(clientAddress(node))),
                    "pinned request binding differs for " + name(node));
            pinnedRequests.put(expectedRequest, new PinnedRequest(
                    expectedRequest, node, endpoint(clientAddress(node))));
        }
    }

    public void sendPinnedRequests() throws Exception {
        require(isolationActive && pinnedRequests.size() == 3,
                "pinned request precondition differs");
        Map<NodeIdentity, Long> appliedBefore = currentAppliedIndexes();
        for (PinnedRequest request : pinnedRequests.values()) {
            ActualOutcome outcome = sendExactRequest(request.peer(),
                    ControlPlaneCodec.queryMembership(), true);
            pinnedOutcomes.put(request.request(), outcome);
            counters.clientAttempts.incrementAndGet();
            if (outcome.category() == OutcomeCategory.SUCCESS) {
                counters.clientSuccesses.incrementAndGet();
            }
        }
        require(currentAppliedIndexes().equals(appliedBefore),
                "pinned read requests applied state");
    }

    public void assertAllowedOutcomes(DataTable table) {
        List<String> allowed = table.asList().subList(1, table.asList().size());
        require(allowed.equals(List.of(
                        "NotLeader with no currently authoritative suggested leader",
                        "timeout", "quorum-unavailable")),
                "allowed outcome table differs");
        require(pinnedOutcomes.size() == 3 && pinnedOutcomes.values().stream().allMatch(
                        outcome -> outcome.category().allowedNonSuccess()),
                "a pinned request returned an unallowed actual outcome");
    }

    public void assertSuggestionsNonAuthoritative() {
        Set<NodeIdentity> ready = ratis.leadershipSnapshot().leaderReadyVoters();
        require(ready.isEmpty(), "a voter became leader-ready during suggestion validation");
        for (ActualOutcome outcome : pinnedOutcomes.values()) {
            if (outcome.suggestedLeader() != null) {
                require(!ready.contains(outcome.suggestedLeader()),
                        "a transient suggestion was incorrectly authoritative");
            }
        }
    }

    public void assertPinnedNoSuccessOrApply() throws Exception {
        require(counters.clientAttempts.get() == 3 && counters.clientSuccesses.get() == 0
                        && pinnedOutcomes.values().stream().noneMatch(outcome ->
                        outcome.category() == OutcomeCategory.SUCCESS),
                "a pinned request succeeded");
        assertNoKnownReferences();
        assertEverySampleZero();
    }

    public void assertActualOutcomeBoundary() {
        require(pinnedOutcomes.values().stream().allMatch(outcome ->
                        outcome.actualType() != null
                                && outcome.category() != OutcomeCategory.UNCLASSIFIED),
                "an actual Ratis outcome was replaced or left unclassified");
    }

    public void assertProxyOutcomeBoundary() {
        opaqueContract();
        require(proxies.values().stream().allMatch(proxy ->
                        proxy.snapshot().sourceToPeer().discardedBytes() > 0),
                "proxy route evidence is absent");
    }

    public void prepareArtifacts(int length, String b, String c) throws Exception {
        require(length == FIXTURE_LENGTH && b.equals(endpoint(dataAddress(B)))
                        && c.equals(endpoint(dataAddress(C))) && operation != null,
                "artifact preparation endpoints differ");
        seedLocal();
        prepared = await(coordinator().prepare(BUCKET, key,
                new PreparedArtifact(operation, artifact, A, FIXTURE_LENGTH, FIXTURE_SHA)));
        counters.acceptedAcknowledgements.set(prepared.proposal().acknowledgements().size());
        preparedTimes = artifactTimes();
        require(counters.localWrites.get() == 1
                        && counters.replicaCopyAttempts.get() == 2
                        && counters.replicaCopySuccesses.get() == 2,
                "filesystem/gRPC preparation was not exact-once");
    }

    public void assertArtifacts(String a, String b, String c, int length) throws Exception {
        require(List.of(a, b, c).equals(NODES.stream().map(this::expectedObjectPath).toList())
                        && length == FIXTURE_LENGTH, "artifact declaration differs");
        for (NodeIdentity node : NODES) {
            byte[] bytes = Files.readAllBytes(stores.get(node).publishedPath(artifact));
            require(bytes.length == FIXTURE_LENGTH && Arrays.equals(bytes, fixture)
                            && sha256(bytes).equals(FIXTURE_SHA),
                    "artifact differs at " + name(node));
        }
    }

    public void assertAcknowledgements() {
        require(prepared != null && prepared.proposal().acknowledgements().size() == 3
                        && prepared.proposal().acknowledgements().stream()
                        .map(ack -> ack.node()).collect(java.util.stream.Collectors.toSet())
                        .equals(VOTERS)
                        && prepared.proposal().topologyEpoch().equals(TOPOLOGY)
                        && prepared.proposal().policyEpoch().equals(POLICY),
                "exact A/B/C acknowledgements differ");
    }

    public void isolatePreparedPublication() throws Exception {
        establishIsolation();
        appliedBeforeUncertain = currentAppliedIndexes();
        committedBeforeUncertain = currentCommittedIndexes();
    }

    public void sendPinnedPublication(String endpoint) throws Exception {
        require(endpoint.equals(endpoint(clientAddress(A))) && prepared != null
                        && isolationActive && zeroLeaderSamples.stream()
                        .allMatch(sample -> sample.leaders().isEmpty()),
                "pinned publication precondition differs");
        if (appliedBeforeUncertain.isEmpty()) {
            appliedBeforeUncertain = currentAppliedIndexes();
            committedBeforeUncertain = currentCommittedIndexes();
        }
        uncertainOutcome = sendExactRequest(A,
                ControlPlaneCodec.publish(prepared.proposal()), false);
        counters.clientAttempts.incrementAndGet();
        counters.publishAttempts.incrementAndGet();
        if (uncertainOutcome.category() == OutcomeCategory.SUCCESS) {
            counters.clientSuccesses.incrementAndGet();
        }
    }

    public void assertLocalAppendBoundary() {
        require(counters.publishAttempts.get() == 1 && uncertainOutcome != null,
                "the actual publication request was not attempted");
    }

    public void assertUncertainNonSuccess() {
        require(uncertainOutcome != null && uncertainOutcome.category().allowedNonSuccess()
                        && uncertainOutcome.elapsedNanos() > 0L
                        && uncertainOutcome.elapsedNanos() <= REQUEST_LIMIT.toNanos()
                        && counters.clientSuccesses.get() == 0,
                "uncertain publication returned a disallowed or unbounded outcome");
        if (uncertainOutcome.suggestedLeader() != null) {
            require(!ratis.leadershipSnapshot().leaderReadyVoters()
                            .contains(uncertainOutcome.suggestedLeader()),
                    "uncertain result suggested an authoritative current leader");
        }
    }

    public void sampleStableAbsence() throws Exception {
        require(!appliedBeforeUncertain.isEmpty() && uncertainOutcome != null,
                "stable absence precondition differs");
        long started = System.nanoTime();
        long end = started + STABLE_ABSENCE_OBSERVATION.toNanos();
        do {
            require(currentAppliedIndexes().equals(appliedBeforeUncertain),
                    "an isolated command was applied");
            require(currentCommittedIndexes().equals(committedBeforeUncertain),
                    "an isolated command was committed");
            assertReferenceAbsentAtEveryVoter();
            counters.committedStateSamples.incrementAndGet();
            TimeUnit.MILLISECONDS.sleep(20L);
        } while (System.nanoTime() < end);
        require(System.nanoTime() - started >= STABLE_ABSENCE_OBSERVATION.toNanos(),
                "committed-state absence was not stable for one second");
    }

    public void assertLocalReferencesAbsent() throws Exception {
        assertReferenceAbsentAtEveryVoter();
        require(currentAppliedIndexes().equals(appliedBeforeUncertain),
                "local state-machine apply changed during total isolation");
    }

    public void assertPreparedEvidenceNonAuthoritative() throws Exception {
        assertArtifacts(expectedObjectPath(A), expectedObjectPath(B), expectedObjectPath(C),
                FIXTURE_LENGTH);
        assertAcknowledgements();
        assertReferenceAbsentAtEveryVoter();
    }

    public void establishUncertainAttempt(String operation, String artifact, int length)
            throws Exception {
        require(length == FIXTURE_LENGTH, "uncertain fixture length differs");
        configureOperation(operation, artifact, BUCKET,
                "whole-object/pending-total-isolation-047.bin");
        prepareArtifacts(length, endpoint(dataAddress(B)), endpoint(dataAddress(C)));
        isolatePreparedPublication();
        sendPinnedPublication(endpoint(clientAddress(A)));
        assertUncertainNonSuccess();
        sampleStableAbsence();
    }

    public void assertOriginalOutcomeUncertain() {
        assertUncertainNonSuccess();
        require(retryResult == null, "uncertain result was resolved before restoration");
    }

    public void restoreAll(String a, String b, String c) throws Exception {
        require(List.of(a, b, c).equals(NODES.stream()
                        .map(ReqCluster047TestFacade::proxyAddress)
                        .map(ReqCluster047TestFacade::endpoint).toList())
                        && isolationActive, "restoration declaration differs");
        restorationAuthorityBefore = restorationAuthoritySnapshot();
        for (OpaquePeerIngressProxy proxy : proxies.values()) proxy.closeConnections();
        for (OpaquePeerIngressProxy proxy : proxies.values()) proxy.awaitNoConnections();
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy proxy = proxies.get(node);
            OpaquePeerIngressProxy.ControlKey control = controls.get(node);
            require(proxy.restore(control), "first restore did not transition");
            require(!proxy.restore(control), "identical restore transitioned twice");
        }
        isolationActive = false;
        counters.routeRestores.set(3);
        restorationAuthorityAfter = restorationAuthoritySnapshot();
    }

    public void assertRestorationNoAuthority() throws Exception {
        require(restorationAuthorityBefore != null && restorationAuthorityAfter != null
                        && restorationAuthorityAfter.equals(restorationAuthorityBefore)
                        && counters.routeRestores.get() == 3
                        && recoverySamples.isEmpty()
                        && resolvedBeforeRetry == null && retryResult == null,
                "route restoration invoked application, data, client-retry, or publication work");
        require(artifactTimes().equals(preparedTimes),
                "route restoration recopied an artifact");
        require(NODES.stream().allMatch(node -> {
                    OpaquePeerIngressProxy proxy = proxies.get(node);
                    return proxy.ingressEndpoint().equals(endpoint(proxyAddress(node)))
                            && proxy.targetEndpoint().equals(endpoint(peerAddress(node)));
                }), "route restoration changed a peer target's direct backend");
        assertProxyTransportOnlyAuthorityBoundary();
    }

    public void assertRestoredOpaqueTrafficBoundary() {
        require(restorationAuthorityAfter != null && !isolationActive
                        && recoverySamples.isEmpty()
                        && proxies.values().stream().allMatch(proxy ->
                        proxy.mode() == OpaquePeerIngressProxy.Mode.FORWARD),
                "restored routes do not permit opaque traffic before recovery observation");
        opaqueContract();
        assertProxyTransportOnlyAuthorityBoundary();
    }

    public void awaitOrdinaryRecovery(int seconds) throws Exception {
        require(seconds == 10 && !isolationActive && restorationAuthorityAfter != null,
                "recovery precondition differs");
        recoverySamples.clear();
        long end = System.nanoTime() + ELECTION_LIMIT.toNanos();
        int sequence = 0;
        while (System.nanoTime() < end) {
            LeaderSample sample = sample(++sequence);
            recoverySamples.add(sample);
            require(sample.leaders().size() <= 1,
                    "simultaneous leader-ready voters observed during recovery");
            if (sample.leaders().size() == 1) {
                awaitIndexConvergence(ELECTION_LIMIT);
                return;
            }
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        throw new TimeoutException("ordinary Ratis recovery elected no sole leader");
    }

    public void assertSoleLeaderRecovery() {
        require(!recoverySamples.isEmpty()
                        && recoverySamples.stream().noneMatch(sample ->
                        sample.leaders().size() > 1)
                        && ratis.leadershipSnapshot().leaderReadyVoters().size() == 1
                        && ratis.runningVoters().equals(VOTERS),
                "sole-leader recovery differs");
    }

    public void inspectOriginalResolution() throws Exception {
        resolvedBeforeRetry = consensusReference().orElse(null);
        if (resolvedBeforeRetry != null) assertExactReference(resolvedBeforeRetry);
    }

    public void resolveAndRetry() throws Exception {
        Optional<ObjectReferenceGeneration> resolved = queryCommittedReference();
        if (resolved.isPresent()) {
            assertExactReference(resolved.orElseThrow());
            throw new AssertionError(
                    "MISSING_DOMAIN_BEHAVIOR: whole-object same-operation replay is not idempotent");
        }
        appliedBeforeRetry = currentAppliedIndexes();
        committedBeforeRetry = currentCommittedIndexes();
        counters.retryAttempts.incrementAndGet();
        retryResult = await(coordinator().publish(prepared));
        counters.clientAttempts.incrementAndGet();
        counters.clientSuccesses.incrementAndGet();
        awaitIndexesAndReferences();
    }

    public void assertGenerationOne() {
        require(retryResult != null && retryResult.generation() == 1,
                "retry did not return generation 1");
        assertExactReference(retryResult);
    }

    public void assertConvergedReferenceAndIndexes() throws Exception {
        require(currentAppliedIndexes().values().stream().distinct().count() == 1
                        && currentCommittedIndexes().values().stream().distinct().count() == 1,
                "commit/applied indexes did not converge");
        for (NodeIdentity node : NODES) {
            ObjectReferenceGeneration reference = ratis.reference(node, BUCKET, key)
                    .orElseThrow();
            require(reference.equals(retryResult),
                    "committed reference differs at " + name(node));
        }
    }

    public void assertNoDuplicateAuthority() throws Exception {
        require(counters.localWrites.get() == 1
                        && counters.replicaCopyAttempts.get() == 2
                        && counters.replicaCopySuccesses.get() == 2
                        && counters.acceptedAcknowledgements.get() == 3
                        && counters.retryAttempts.get() == 1
                        && counters.clientSuccesses.get() == 1
                        && artifactTimes().equals(preparedTimes),
                "retry recopied bytes or duplicated acknowledgements");
        require(NODES.stream().allMatch(node ->
                        ratis.lastAppliedIndex(node) > appliedBeforeRetry.get(node))
                        && NODES.stream().allMatch(node ->
                        ratis.lastCommittedIndex(node) > committedBeforeRetry.get(node)),
                "retry did not advance committed/applied consensus state");
        assertGenerationOne();
    }

    public void assertControlCoordinates() {
        ControlDescriptor descriptor = new ControlDescriptor(
                "total-target-isolation-047-0001", "control-scenario-047", A,
                endpoint(proxyAddress(A)), endpoint(peerAddress(A)), 1L,
                OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER,
                OpaquePeerIngressProxy.Mode.DISCARD, initialTerm, 1L,
                "pinned-isolated-a-047-0001", 1, "operation-047", "artifact-047",
                "ack-a-047", 0L, REQUEST_LIMIT);
        require(ControlDescriptor.class.getRecordComponents().length == 17
                        && descriptor.deadline().equals(REQUEST_LIMIT),
                "deterministic control coordinates differ");
    }

    public void assertResourceBounds() {
        require(OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS > 0
                        && OpaquePeerIngressProxy.MAX_ACCEPTED_CONNECTIONS
                        >= OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS
                        && proxies.values().stream().allMatch(proxy -> {
                    OpaquePeerIngressProxy.Snapshot snapshot = proxy.snapshot();
                    return snapshot.maximumRetainedChunksPerPump() == 1
                            && snapshot.maximumRetainedChunkBytes()
                            == OpaquePeerIngressProxy.BUFFER_BYTES
                            && snapshot.activeConnections()
                            <= OpaquePeerIngressProxy.MAX_ACTIVE_CONNECTIONS
                            && snapshot.queuedTasks() <= OpaquePeerIngressProxy.MAX_PUMP_THREADS;
                }), "proxy resources are not finitely bounded");
    }

    public void exerciseIdempotentControls() {
        experiment = "controls-total-isolation-047";
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy.ControlKey control = control(node);
            controls.put(node, control);
            require(proxies.get(node).discard(control), "first discard did not transition");
            require(!proxies.get(node).discard(control), "duplicate discard transitioned");
            require(proxies.get(node).restore(control), "first restore did not transition");
            require(!proxies.get(node).restore(control), "duplicate restore transitioned");
        }
    }

    public void assertFirstTransitionsOnly() {
        require(proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().selectedRoutes()).sum() == 3L
                        && proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().activatedRoutes()).sum() == 3L
                        && proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().restoredRoutes()).sum() == 3L
                        && counters.clientAttempts.get() == 0
                        && counters.replicaCopyAttempts.get() == 0,
                "idempotent controls created duplicate semantic work");
    }

    public void assertConflictsFailClosed() {
        OpaquePeerIngressProxy proxy = proxies.get(A);
        OpaquePeerIngressProxy.ControlKey original = controls.get(A);
        OpaquePeerIngressProxy.ControlKey conflict = new OpaquePeerIngressProxy.ControlKey(
                "conflict-total-isolation-047", A, original.ingress(),
                original.directPeerEndpoint(), original.attempt(), original.direction());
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
                        .map(component -> component.getName()).allMatch(allowed::contains)
                        && ActualOutcome.class.getRecordComponents().length == 5,
                "evidence exposes payload or free-form fields");
    }

    public void closeExperiment() { close(); }

    public void assertClosed(int seconds) {
        require(seconds == 5 && resourcesClosed && terminalSnapshots.size() == 3
                        && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.openListeners() == 0
                                && snapshot.openSockets() == 0
                                && snapshot.activeConnections() == 0
                                && snapshot.retainedChunks() == 0
                                && snapshot.executorThreads() == 0
                                && snapshot.queuedTasks() == 0),
                "owned experiment resources did not close");
    }

    public void assertTerminalZero() {
        assertClosed(5);
        require(replicaClients.isEmpty() && replicaServers.isEmpty()
                        && proxies.isEmpty() && controls.isEmpty()
                        && pinnedRequests.isEmpty() && pinnedOutcomes.isEmpty()
                        && zeroLeaderSamples.isEmpty() && recoverySamples.isEmpty(),
                "terminal semantic resources are nonzero");
    }

    public void assertPriorCompatibility() {
        require(Files.isRegularFile(Path.of(
                        "src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster045/ReqCluster045ClusterControlCucumberTest.java"))
                        && Files.isRegularFile(Path.of(
                        "src/test/java/com/example/magrathea/cluster/control/ratis/reqcluster046/ReqCluster046LeaderTransitionCucumberTest.java"))
                        && Files.isRegularFile(Path.of(
                        "src/test/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis/ReqCluster046TestFacade.java")),
                "REQ-CLUSTER-045/046 acceptance slices are unavailable");
    }

    public void assertCompatibilityBoundary() {
        require(compatibilityObserved && TRANSFER_LIMITS.maxFrameBytes() == 65_536,
                "proxy308/backend198/client197/admin196/data199 compatibility differs");
        if (ratis != null) assertRunningThree();
        else require(resourcesClosed, "compatibility was checked after unordered close");
    }

    public void assertTotalIsolationBoundary() {
        require(!isolationActive && resourcesClosed,
                "total-isolation boundary was not terminal");
    }

    public void assertExcludedScope() {
        Path mainPackage = Path.of(
                "src/main/java/com/example/magrathea/storageengine/cluster/infrastructure/control/ratis");
        require(compatibilityObserved
                        && Files.notExists(mainPackage.resolve("ReqCluster047TestFacade.java"))
                        && Files.notExists(mainPackage.resolve("OpaquePeerIngressProxy.java")),
                "REQ-CLUSTER-047 escaped its bounded test-only scope");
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
            stores.put(node, new FileLocalArtifactStore(
                    objectRoot(node), temporaryRoot(node), node));
        }
        for (NodeIdentity node : NODES) {
            proxies.put(node, new OpaquePeerIngressProxy(
                    node, proxyAddress(node), peerAddress(node)));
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
        for (OpaquePeerIngressProxy proxy : proxies.values()) {
            proxy.awaitAcceptedAndForwarded();
        }
        directControl = ratis.controlPlane();
        await(directControl.createBucket(BUCKET));
        awaitIndexConvergence(REQUEST_LIMIT);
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

    private ActualOutcome sendExactRequest(NodeIdentity selected, byte[] command,
                                           boolean readOnly) throws Exception {
        RaftPeerId selectedId = RaftPeerId.valueOf(selected.toString());
        long started = System.nanoTime();
        try (RaftClient client = RaftClient.newBuilder()
                .setRaftGroup(ratis.group())
                .setLeaderId(selectedId)
                .setProperties(exactClientProperties())
                .setParameters(SingleNodeRatisVoter.tlsParameters(ratisTls.get(A), false))
                .build()) {
            RaftClientRequest request = RaftClientRequest.newBuilder()
                    .setClientId(client.getId())
                    .setServerId(selectedId)
                    .setGroupId(ratis.group().getGroupId())
                    .setCallId(nextCallId.incrementAndGet())
                    .setType(readOnly ? RaftClientRequest.readRequestType()
                            : RaftClientRequest.writeRequestType())
                    .setTimeoutMs(4_000L)
                    .setMessage(Message.valueOf(ByteString.copyFrom(command)))
                    .build();
            CompletableFuture<RaftClientReply> pending =
                    client.getClientRpc().sendRequestAsyncUnordered(request);
            try {
                RaftClientReply reply = pending.get(
                        CLIENT_REPLY_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
                if (reply.isSuccess()) {
                    return new ActualOutcome(selected, OutcomeCategory.SUCCESS,
                            null, RaftClientReply.class, elapsed(started));
                }
                return classify(selected, reply.getException(), started);
            } catch (ExecutionException failure) {
                return classify(selected, root(failure), started);
            } catch (TimeoutException timeout) {
                pending.cancel(true);
                return new ActualOutcome(selected, OutcomeCategory.TIMEOUT,
                        null, TimeoutException.class, elapsed(started));
            }
        } catch (IOException failure) {
            return classify(selected, root(failure), started);
        }
    }

    private ActualOutcome classify(NodeIdentity selected, Throwable actual, long started) {
        if (actual instanceof NotLeaderException notLeader) {
            NodeIdentity suggestion = notLeader.getSuggestedLeader() == null ? null
                    : NodeIdentity.parse(notLeader.getSuggestedLeader().getId().toString());
            return new ActualOutcome(selected,
                    OutcomeCategory.NOT_LEADER_NO_AUTHORITATIVE_CURRENT_LEADER,
                    suggestion, actual.getClass(), elapsed(started));
        }
        if (actual instanceof TimeoutException || actual instanceof TimeoutIOException) {
            return new ActualOutcome(selected, OutcomeCategory.TIMEOUT,
                    null, actual.getClass(), elapsed(started));
        }
        if (actual instanceof LeaderNotReadyException
                || actual instanceof LeaderSteppingDownException
                || actual instanceof NotReplicatedException
                || actual instanceof RaftRetryFailureException
                || actual instanceof ReadIndexException
                || actual instanceof ResourceUnavailableException
                || actual instanceof ServerNotReadyException) {
            return new ActualOutcome(selected, OutcomeCategory.QUORUM_UNAVAILABLE,
                    null, actual.getClass(), elapsed(started));
        }
        return new ActualOutcome(selected, OutcomeCategory.UNCLASSIFIED,
                null, actual == null ? Throwable.class : actual.getClass(), elapsed(started));
    }

    private void awaitAnyLeader() throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leadershipSnapshot().leaderReadyVoters().size() == 1) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException("proxy-addressed Ratis group elected no sole leader");
    }

    private void awaitStableLeaderA() throws Exception {
        long end = System.nanoTime() + START_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            ReqCluster045RatisCluster.LeadershipSnapshot sample = ratis.leadershipSnapshot();
            if (sample.leaderReadyVoters().equals(Set.of(A))
                    && sample.terms().values().stream().allMatch(term -> term > 0L)
                    && sample.terms().values().stream().distinct().count() == 1
                    && ratis.reportedLeader(B).filter(A::equals).isPresent()
                    && ratis.reportedLeader(C).filter(A::equals).isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(50L);
        }
        throw new TimeoutException("A did not become stable sole leader");
    }

    private void awaitLeader(NodeIdentity expected, Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leadershipSnapshot().leaderReadyVoters().equals(Set.of(expected))) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException(name(expected) + " did not become sole leader-ready voter");
    }

    private void awaitIndexConvergence(Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            Map<NodeIdentity, Long> applied = currentAppliedIndexes();
            Map<NodeIdentity, Long> committed = currentCommittedIndexes();
            if (applied.values().stream().distinct().count() == 1
                    && committed.values().stream().distinct().count() == 1) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("Ratis commit/applied indexes did not converge");
    }

    private void awaitIndexesAndReferences() throws Exception {
        long end = System.nanoTime() + REQUEST_LIMIT.toNanos();
        while (System.nanoTime() < end) {
            boolean sameReferences = true;
            for (NodeIdentity node : NODES) {
                Optional<ObjectReferenceGeneration> reference = ratis.reference(node, BUCKET, key);
                if (reference.isEmpty() || retryResult == null
                        || !reference.orElseThrow().equals(retryResult)) {
                    sameReferences = false;
                }
            }
            if (sameReferences
                    && currentAppliedIndexes().values().stream().distinct().count() == 1
                    && currentCommittedIndexes().values().stream().distinct().count() == 1) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("generation-1 reference/index convergence timed out");
    }

    private Optional<ObjectReferenceGeneration> consensusReference() throws Exception {
        Map<NodeIdentity, Optional<ObjectReferenceGeneration>> references = new LinkedHashMap<>();
        for (NodeIdentity node : NODES) {
            references.put(node, ratis.reference(node, BUCKET, key));
        }
        long present = references.values().stream().filter(Optional::isPresent).count();
        require(present == 0L || present == 3L,
                "reconciled voters disagree about committed reference presence");
        if (present == 0L) return Optional.empty();
        ObjectReferenceGeneration first = references.get(A).orElseThrow();
        require(references.values().stream().map(Optional::orElseThrow)
                        .allMatch(first::equals),
                "reconciled voters disagree about committed reference identity");
        return Optional.of(first);
    }

    private Optional<ObjectReferenceGeneration> queryCommittedReference() throws Exception {
        try {
            return Optional.of(await(directControl.objectReference(BUCKET, key)));
        } catch (ControlPlaneException failure) {
            require(failure.code() == ControlPlaneException.Code.NOT_FOUND,
                    "committed-state resolution failed for another reason");
            return Optional.empty();
        }
    }

    private void assertReferenceAbsentAtEveryVoter() throws Exception {
        require(operation != null && artifact != null && key != null,
                "selected operation is not configured");
        for (NodeIdentity node : NODES) {
            require(ratis.reference(node, BUCKET, key).isEmpty(),
                    "reference unexpectedly exists at " + name(node));
        }
    }

    private void assertNoKnownReferences() throws Exception {
        for (NodeIdentity node : NODES) {
            require(ratis.reference(node, BUCKET,
                            "whole-object/total-isolation-047.bin").isEmpty()
                            && ratis.reference(node, BUCKET,
                            "whole-object/pending-total-isolation-047.bin").isEmpty(),
                    "a pinned request created a reference");
        }
    }

    private void assertExactReference(ObjectReferenceGeneration reference) {
        require(reference.operationId().equals(operation)
                        && reference.artifactId().equals(artifact)
                        && reference.bucket().equals(BUCKET)
                        && reference.objectKey().equals(key)
                        && reference.generation() == 1
                        && reference.length() == FIXTURE_LENGTH
                        && reference.sha256().equals(FIXTURE_SHA)
                        && reference.topologyEpoch().equals(TOPOLOGY)
                        && reference.policyEpoch().equals(POLICY)
                        && Set.copyOf(reference.replicas()).equals(VOTERS),
                "authoritative reference differs from exact prepared evidence");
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
                java.util.concurrent.CompletionStage<TransferResult> result =
                        replicaClients.get(request.targetNode()).stage(request, source);
                result.whenComplete((ignored, failure) -> {
                    if (failure == null) counters.replicaCopySuccesses.incrementAndGet();
                });
                return result;
            }
        };
    }

    private void seedLocal() throws Exception {
        require(counters.localWrites.incrementAndGet() == 1,
                "local fixture write was attempted more than once");
        try (LocalArtifactPort.IncomingSink sink =
                     stores.get(A).beginIncoming(operation, artifact)) {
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

    private LeaderSample sample(int sequence) {
        ReqCluster045RatisCluster.LeadershipSnapshot actual = ratis.leadershipSnapshot();
        return new LeaderSample(sequence, actual.runningVoters(),
                actual.leaderReadyVoters(), actual.terms());
    }

    private void assertRunningThree() {
        require(ratis != null && ratis.runningVoters().equals(VOTERS),
                "running voter set is not exactly A/B/C");
    }

    private Map<NodeIdentity, Long> currentAppliedIndexes() {
        return Map.of(A, ratis.lastAppliedIndex(A), B, ratis.lastAppliedIndex(B),
                C, ratis.lastAppliedIndex(C));
    }

    private Map<NodeIdentity, Long> currentCommittedIndexes() {
        return Map.of(A, ratis.lastCommittedIndex(A), B, ratis.lastCommittedIndex(B),
                C, ratis.lastCommittedIndex(C));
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

    private boolean proxyAddressedPeerGroup() {
        return ratis.group().getPeers().stream().allMatch(peer -> {
            NodeIdentity node = NodeIdentity.parse(peer.getId().toString());
            return peer.getAddress().equals(endpoint(proxyAddress(node)));
        });
    }

    private RestorationAuthoritySnapshot restorationAuthoritySnapshot() {
        return new RestorationAuthoritySnapshot(counters.localWrites.get(),
                counters.replicaCopyAttempts.get(), counters.replicaCopySuccesses.get(),
                counters.acceptedAcknowledgements.get(), counters.clientAttempts.get(),
                counters.clientSuccesses.get(), counters.publishAttempts.get(),
                counters.retryAttempts.get());
    }

    private void assertProxyTransportOnlyAuthorityBoundary() {
        Set<String> authorityNames = Set.of("apply", "command", "copy", "acknowledg",
                "retry", "publish", "reference");
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredMethods())
                        .map(method -> method.getName().toLowerCase())
                        .noneMatch(name -> authorityNames.stream().anyMatch(name::contains)),
                "opaque route control exposes application or publication authority");
    }

    @Override
    public void close() {
        if (ratis == null && proxies.isEmpty() && replicaClients.isEmpty()
                && replicaServers.isEmpty()) return;
        for (NodeIdentity node : NODES) {
            OpaquePeerIngressProxy proxy = proxies.get(node);
            OpaquePeerIngressProxy.ControlKey control = controls.get(node);
            if (proxy != null && control != null
                    && proxy.mode() == OpaquePeerIngressProxy.Mode.DISCARD) {
                try {
                    proxy.restore(control);
                } catch (IllegalArgumentException ignored) {
                    // A closed or conflicting test control cannot escape teardown.
                }
            }
        }
        isolationActive = false;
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
        controls.clear();
        pinnedRequests.clear();
        pinnedOutcomes.clear();
        zeroLeaderSamples.clear();
        recoverySamples.clear();
        resourcesClosed = !terminalSnapshots.isEmpty();
    }

    private static <T> T await(Mono<T> mono) throws Exception {
        try {
            return mono.toFuture().get(REQUEST_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException failure) {
            Throwable cause = root(failure);
            if (cause instanceof Exception exception) throw exception;
            throw failure;
        }
    }

    private static RaftProperties exactClientProperties() {
        RaftProperties properties = SingleNodeRatisVoter.baseProperties();
        RaftClientConfigKeys.Rpc.setRequestTimeout(properties,
                TimeDuration.valueOf(4, TimeUnit.SECONDS));
        return properties;
    }

    private static Throwable root(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    private static long elapsed(long started) {
        return System.nanoTime() - started;
    }

    private static Map<NodeIdentity, InetSocketAddress> proxyAddresses() {
        return Map.of(A, proxyAddress(A), B, proxyAddress(B), C, proxyAddress(C));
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
        return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(bytes));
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

    private enum OutcomeCategory {
        NOT_LEADER_NO_AUTHORITATIVE_CURRENT_LEADER,
        TIMEOUT,
        QUORUM_UNAVAILABLE,
        SUCCESS,
        UNCLASSIFIED;

        private boolean allowedNonSuccess() {
            return this == NOT_LEADER_NO_AUTHORITATIVE_CURRENT_LEADER
                    || this == TIMEOUT || this == QUORUM_UNAVAILABLE;
        }
    }

    private record ActualOutcome(NodeIdentity peer, OutcomeCategory category,
                                 NodeIdentity suggestedLeader,
                                 Class<?> actualType,
                                 long elapsedNanos) { }

    private record PinnedRequest(String request, NodeIdentity peer, String endpoint) { }

    private record LeaderSample(int sequence, Set<NodeIdentity> running,
                                Set<NodeIdentity> leaders,
                                Map<NodeIdentity, Long> terms) { }

    private record ConnectivityProbeEvidence(OpaquePeerIngressProxy.Snapshot before,
                                             OpaquePeerIngressProxy.Snapshot after) { }

    private record RestorationAuthoritySnapshot(
            int localWrites, int replicaCopyAttempts, int replicaCopySuccesses,
            int acceptedAcknowledgements, int clientAttempts, int clientSuccesses,
            int publishAttempts, int retryAttempts) { }

    private record ControlDescriptor(
            String experiment, String scenario, NodeIdentity voter, String peerTarget,
            String directBackend, long connection,
            OpaquePeerIngressProxy.Direction direction, OpaquePeerIngressProxy.Mode routeState,
            long baselineTerm, long sample, String request, int clientAttempt,
            String operation, String artifact, String acknowledgement,
            long expectedGeneration, Duration deadline) { }

    private static final class Counters {
        private final AtomicInteger leaderSamples = new AtomicInteger();
        private final AtomicInteger committedStateSamples = new AtomicInteger();
        private final AtomicInteger routeActivations = new AtomicInteger();
        private final AtomicInteger routeRestores = new AtomicInteger();
        private final AtomicInteger localWrites = new AtomicInteger();
        private final AtomicInteger replicaCopyAttempts = new AtomicInteger();
        private final AtomicInteger replicaCopySuccesses = new AtomicInteger();
        private final AtomicInteger acceptedAcknowledgements = new AtomicInteger();
        private final AtomicInteger clientAttempts = new AtomicInteger();
        private final AtomicInteger clientSuccesses = new AtomicInteger();
        private final AtomicInteger publishAttempts = new AtomicInteger();
        private final AtomicInteger retryAttempts = new AtomicInteger();

        private boolean allZero() {
            return leaderSamples.get() == 0 && committedStateSamples.get() == 0
                    && routeActivations.get() == 0 && routeRestores.get() == 0
                    && localWrites.get() == 0 && replicaCopyAttempts.get() == 0
                    && replicaCopySuccesses.get() == 0
                    && acceptedAcknowledgements.get() == 0
                    && clientAttempts.get() == 0 && clientSuccesses.get() == 0
                    && publishAttempts.get() == 0 && retryAttempts.get() == 0;
        }

        private void clear() {
            leaderSamples.set(0);
            committedStateSamples.set(0);
            routeActivations.set(0);
            routeRestores.set(0);
            localWrites.set(0);
            replicaCopyAttempts.set(0);
            replicaCopySuccesses.set(0);
            acceptedAcknowledgements.set(0);
            clientAttempts.set(0);
            clientSuccesses.set(0);
            publishAttempts.set(0);
            retryAttempts.set(0);
        }
    }
}
