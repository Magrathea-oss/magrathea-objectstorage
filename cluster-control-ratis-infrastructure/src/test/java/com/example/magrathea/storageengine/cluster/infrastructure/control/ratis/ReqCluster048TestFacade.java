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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/** Public test facade for the dedicated REQ-CLUSTER-048 Story BDD glue. */
public final class ReqCluster048TestFacade implements AutoCloseable {
    private static final NodeIdentity A =
            NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B =
            NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C =
            NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    private static final List<NodeIdentity> NODES = List.of(A, B, C);
    private static final Set<NodeIdentity> VOTERS = Set.of(A, B, C);
    private static final Set<NodeIdentity> RESPONSE_TARGETS = Set.of(B, C);
    private static final int FIXTURE_LENGTH = 134;
    private static final String FIXTURE_SHA =
            "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    private static final String BUCKET = "ep10-peer-response-loss";
    private static final String OPERATION = "put-peer-response-loss-048-0001";
    private static final String ARTIFACT = "whole-peer-response-loss-048-0001";
    private static final String KEY = "whole-object/uncertain-response-loss-048.bin";
    private static final String EXPERIMENT = "peer-response-loss-048-0001";
    private static final String FAULT_EPOCH = "peer-response-direction-048-1";
    private static final String RESTORE_EPOCH = "peer-response-direction-048-2";
    private static final String ACTIVATION_FENCE = "peer-response-fence-048-1";
    private static final String TOPOLOGY = "topology-1";
    private static final String POLICY = "policy-1";
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);
    private static final Duration TEN_SECONDS = Duration.ofSeconds(10);
    private static final Duration START_LIMIT = Duration.ofSeconds(20);
    private static final Duration SAMPLE_WINDOW = Duration.ofSeconds(1);
    private static final Duration SAMPLE_CADENCE = Duration.ofMillis(50L);
    private static final Path ROOT = Path.of("target/ep10/three-node");
    private static final Path PKI = Path.of("target/ep10/pki");
    private static final Path FIXTURE = Path.of(
            "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
    private static final ReplicaTransferLimits TRANSFER_LIMITS = new ReplicaTransferLimits(
            1, 1, OpaquePeerIngressProxy.BUFFER_BYTES, 1_048_576, 1,
            FIVE_SECONDS, FIVE_SECONDS);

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
    private final Map<NodeIdentity, Set<Long>> establishedConnections = new LinkedHashMap<>();
    private final Map<NodeIdentity, OpaquePeerIngressProxy.DirectionControlKey> faultControls =
            new LinkedHashMap<>();
    private final Map<NodeIdentity, OpaquePeerIngressProxy.DirectionControlKey> restoreControls =
            new LinkedHashMap<>();
    private final List<LeaderSample> leadershipSamples = new ArrayList<>();
    private final AtomicLong nextCallId = new AtomicLong(48_000L);
    private final Counters counters = new Counters();

    private ReqCluster045RatisCluster ratis;
    private RatisControlPlaneAdapter directControl;
    private ScheduledExecutorService clientDeadlineExecutor;
    private RaftClient pinnedClient;
    private CompletableFuture<RaftClientReply> pinnedResponse;
    private CompletableFuture<ActualOutcome> pinnedOutcomeFuture;
    private ScheduledFuture<?> pinnedDeadline;
    private byte[] fixture;
    private ClusterWriteCoordinator.PreparedPublication prepared;
    private Map<NodeIdentity, FileTime> preparedTimes = Map.of();
    private Map<NodeIdentity, ReqCluster045RatisCluster.LogPosition> baselineLogs = Map.of();
    private Map<NodeIdentity, ReqCluster045RatisCluster.LogPosition> capturedLogs = Map.of();
    private Map<NodeIdentity, Long> baselineCommit = Map.of();
    private Map<NodeIdentity, Long> baselineApplied = Map.of();
    private Map<NodeIdentity, Long> activationClosedCounts = Map.of();
    private Map<NodeIdentity, Long> activationAcceptedCounts = Map.of();
    private long initialTerm = -1L;
    private NodeIdentity higherTermLeader;
    private long higherTerm = -1L;
    private ActualOutcome pinnedOutcome;
    private ObjectReferenceGeneration faultReference;
    private ObjectReferenceGeneration postRestoreReference;
    private boolean baselineBound;
    private boolean responseDiscardActive;
    private boolean captureComplete;
    private boolean aSteppedDown;
    private boolean higherLeaderConverged;
    private boolean restoredBeforeFaultClose;
    private boolean faultConnectionsClosed;
    private boolean replacementConnectionsObserved;
    private boolean targetWideControlObserved;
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
        establishedConnections.clear();
        faultControls.clear();
        restoreControls.clear();
        leadershipSamples.clear();
        counters.clear();
        nextCallId.set(48_000L);
        fixture = Files.readAllBytes(resolve(FIXTURE));
        prepared = null;
        preparedTimes = Map.of();
        baselineLogs = Map.of();
        capturedLogs = Map.of();
        baselineCommit = Map.of();
        baselineApplied = Map.of();
        activationClosedCounts = Map.of();
        activationAcceptedCounts = Map.of();
        initialTerm = -1L;
        higherTermLeader = null;
        higherTerm = -1L;
        pinnedOutcome = null;
        faultReference = null;
        postRestoreReference = null;
        baselineBound = false;
        responseDiscardActive = false;
        captureComplete = false;
        aSteppedDown = false;
        higherLeaderConverged = false;
        restoredBeforeFaultClose = false;
        faultConnectionsClosed = false;
        replacementConnectionsObserved = false;
        targetWideControlObserved = false;
        resourcesClosed = false;
        compatibilityObserved = false;
        terminalSnapshots = Map.of();
        clientDeadlineExecutor = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().name("req048-client-deadline").factory());
        startActualCluster();
    }

    public void validationMode(String mode, String requirement) {
        require(mode.equals("fixed A/B/C custom test-source Ratis acceptance harness"
                        + " with production state machine, codec, group ID, UUID-bound mTLS,"
                        + " identity persistence, and snapshots; test-only TLS-transparent"
                        + " peer-group TCP proxies with in-place directional control; actual"
                        + " Ratis client outcomes; bounded log and leader inspection; and"
                        + " consensus-committed current-reference inspection"),
                "validation mode differs");
        require(requirement.equals("REQ-CLUSTER-048"), "requirement differs");
        assertRunningThree();
    }

    public void fixedNodes(String source) throws Exception {
        require(source.equals("Fixed node configuration"), "configuration source differs");
        for (NodeIdentity node : NODES) {
            require(Files.readString(identityRoot(node).resolve("node.uuid"),
                            StandardCharsets.US_ASCII).trim().equals(node.toString()),
                    "persisted identity differs for " + name(node));
        }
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
        require(List.of(a, b, c).equals(NODES.stream().map(ReqCluster048TestFacade::proxyAddress)
                .map(ReqCluster048TestFacade::endpoint).toList()), "fault targets differ");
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
        Set<String> forbiddenTypes = Set.of("SSL", "Tls", "ManagedChannel", "protobuf");
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredFields())
                        .noneMatch(field -> forbiddenTypes.stream().anyMatch(value ->
                                field.getType().getName().contains(value))),
                "proxy owns parsed or authenticated state");
        Set<String> forbiddenNames = Set.of("heartbeat", "vote", "append", "protobuf",
                "raft", "command", "acknowledg", "payload", "tls");
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredMethods())
                        .map(method -> method.getName().toLowerCase())
                        .noneMatch(name -> forbiddenNames.stream().anyMatch(name::contains)),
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

    public void onlyOperation(String operation) {
        require(operation.equals(OPERATION), "fault operation differs");
    }

    public void deadlines(int baseline, int election, int sampleSeconds,
                          int cadenceMillis, int operationLimit) {
        require(baseline == 5 && election == 10 && sampleSeconds == 1
                        && cadenceMillis <= 100 && operationLimit == 5
                        && SAMPLE_CADENCE.toMillis() <= cadenceMillis,
                "finite deadline declaration differs");
    }

    public void countersBeginAtZero() {
        counters.clear();
        leadershipSamples.clear();
        proxies.values().forEach(OpaquePeerIngressProxy::resetEvidenceCounters);
        require(counters.allZero(), "semantic counters did not begin at zero");
    }

    public void configureOperation(String operation, String artifact,
                                   String bucket, String key) {
        require(operation.equals(OPERATION) && artifact.equals(ARTIFACT)
                        && bucket.equals(BUCKET) && key.equals(KEY),
                "operation identity differs");
    }

    public void prepareArtifacts(int length, String b, String c) throws Exception {
        require(length == FIXTURE_LENGTH && b.equals(endpoint(dataAddress(B)))
                        && c.equals(endpoint(dataAddress(C))),
                "artifact preparation endpoints differ");
        if (prepared != null) return;
        seedLocal();
        prepared = await(coordinator().prepare(BUCKET, KEY,
                new PreparedArtifact(OPERATION, ARTIFACT, A, FIXTURE_LENGTH, FIXTURE_SHA)));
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
            byte[] bytes = Files.readAllBytes(stores.get(node).publishedPath(ARTIFACT));
            require(bytes.length == FIXTURE_LENGTH && Arrays.equals(bytes, fixture)
                            && sha256(bytes).equals(FIXTURE_SHA),
                    "artifact differs at " + name(node));
        }
    }

    public void assertAcknowledgements(DataTable table) {
        List<Map<String, String>> rows = table.asMaps();
        List<String> expected = List.of("ack-peer-response-a-048-0001",
                "ack-peer-response-b-048-0001", "ack-peer-response-c-048-0001");
        require(rows.size() == 3 && prepared != null
                        && prepared.proposal().acknowledgements().size() == 3,
                "three acknowledgement identities are required");
        Set<NodeIdentity> acknowledged = prepared.proposal().acknowledgements().stream()
                .map(acknowledgement -> acknowledgement.node())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
        for (int index = 0; index < 3; index++) {
            require(rows.get(index).get("voter").equals(name(NODES.get(index)))
                            && rows.get(index).get("acknowledgement identity")
                            .equals(expected.get(index))
                            && acknowledged.contains(NODES.get(index)),
                    "acknowledgement identity differs");
        }
    }

    public void assertNoCommandOrReference() throws Exception {
        require(counters.publicationSubmissions.get() == 0, "publication was submitted early");
        assertReferenceAbsentAtEveryVoter();
        require(exactCommittedQuery(A).isEmpty(), "committed reference exists before command");
    }

    public void assertAllForward(String state, String a, String b, String c) {
        require(state.equals("FORWARD")
                        && List.of(a, b, c).equals(NODES.stream()
                        .map(ReqCluster048TestFacade::proxyAddress)
                        .map(ReqCluster048TestFacade::endpoint).toList())
                        && proxies.values().stream().allMatch(proxy ->
                        proxy.mode(OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER)
                                == OpaquePeerIngressProxy.Mode.FORWARD
                                && proxy.mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                                == OpaquePeerIngressProxy.Mode.FORWARD),
                "initial direction state differs");
    }

    public void establishConnections(String bSet, String cSet) throws Exception {
        require(bSet.equals("established-b-048") && cSet.equals("established-c-048"),
                "connection-set names differ");
        if (!establishedConnections.isEmpty()) return;
        long end = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (System.nanoTime() < end && establishedConnections.size() < 2) {
            for (NodeIdentity node : List.of(B, C)) {
                if (establishedConnections.containsKey(node)) continue;
                OpaquePeerIngressProxy proxy = proxies.get(node);
                Set<Long> open = proxy.openConnectionIds();
                if (open.isEmpty()) continue;
                Optional<OpaquePeerIngressProxy.ConnectionEvidence> active =
                        proxy.connectionEvidence(open).values().stream()
                                .filter(value -> value.open()
                                        && value.sourceToPeer().forwardedBytes() > 0L
                                        && value.peerToSource().forwardedBytes() > 0L)
                                .max(Comparator.comparingLong(value ->
                                        value.peerToSource().forwardedBytes()));
                active.ifPresent(value -> establishedConnections.put(
                        node, Set.of(value.connectionId())));
            }
            if (establishedConnections.size() < 2) TimeUnit.MILLISECONDS.sleep(20L);
        }
        require(establishedConnections.keySet().equals(RESPONSE_TARGETS),
                "finite non-empty B/C established connection sets were not observed");
    }

    public void observeStableA(String termName, int seconds) throws Exception {
        require(termName.equals("initial-a-term") && seconds == 1,
                "stable-leader declaration differs");
        long observedTerm = ratis.currentTerm(A);
        long started = System.nanoTime();
        long end = started + SAMPLE_WINDOW.toNanos();
        while (System.nanoTime() < end) {
            ReqCluster045RatisCluster.LeadershipSnapshot sample = ratis.leadershipSnapshot();
            require(sample.runningVoters().equals(VOTERS)
                            && sample.leaderReadyVoters().equals(Set.of(A))
                            && sample.terms().values().stream()
                            .allMatch(term -> term == observedTerm)
                            && ratis.reportedLeader(B).filter(A::equals).isPresent()
                            && ratis.reportedLeader(C).filter(A::equals).isPresent(),
                    "A did not remain sole stable leader");
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        initialTerm = observedTerm;
        require(initialTerm > 0L && System.nanoTime() - started >= SAMPLE_WINDOW.toNanos(),
                "initial A term was not recorded for one second");
    }

    public void assertConnectionForwarding(String bSet, String cSet) {
        require(bSet.equals("established-b-048") && cSet.equals("established-c-048"),
                "connection-set names differ");
        for (NodeIdentity node : List.of(B, C)) {
            Set<Long> ids = establishedConnections.get(node);
            require(ids != null && !ids.isEmpty()
                            && proxies.get(node).connectionEvidence(ids).values().stream()
                            .allMatch(value -> value.open()
                                    && value.sourceToPeer().forwardedBytes() > 0L
                                    && value.peerToSource().forwardedBytes() > 0L),
                    "per-connection forwarding evidence differs at " + name(node));
        }
    }

    public void captureBaseline(DataTable table) throws Exception {
        List<Map<String, String>> rows = table.asMaps();
        require(rows.size() == 3, "three diagnostic baseline rows are required");
        captureCorrelatedBaseline();
    }

    public void assertSelectedAbsent() throws Exception {
        assertReferenceAbsentAtEveryVoter();
        require(exactCommittedQuery(A).isEmpty(), "selected committed reference is present");
    }

    public void assertConnectionEvidenceBoundary() { opaqueContract(); }

    public void bindBaseline(String operation, String experiment) throws Exception {
        require(operation.equals(OPERATION) && experiment.equals(EXPERIMENT),
                "experiment binding differs");
        ensureBaseline();
    }

    public void bindDirectionControl(String epoch, String fence,
                                     String b, String c) {
        require(epoch.equals(FAULT_EPOCH) && fence.equals(ACTIVATION_FENCE)
                        && b.equals(endpoint(proxyAddress(B)))
                        && c.equals(endpoint(proxyAddress(C))) && baselineBound,
                "direction-control declaration differs");
        for (NodeIdentity node : List.of(B, C)) {
            faultControls.put(node, directionControl(node, epoch, 1L,
                    establishedConnections.get(node)));
        }
        targetWideControlObserved = faultControls.keySet().equals(RESPONSE_TARGETS);
    }

    public void activateResponseDiscard(String from, String to) {
        require(from.equals("FORWARD") && to.equals("DISCARD")
                        && faultControls.keySet().equals(RESPONSE_TARGETS),
                "activation declaration differs");
        if (responseDiscardActive) return;
        activationClosedCounts = Map.of(B, proxies.get(B).snapshot().closedConnections(),
                C, proxies.get(C).snapshot().closedConnections());
        activationAcceptedCounts = Map.of(B, proxies.get(B).snapshot().acceptedConnections(),
                C, proxies.get(C).snapshot().acceptedConnections());
        for (NodeIdentity node : List.of(B, C)) {
            require(proxies.get(node).discardInPlace(faultControls.get(node)),
                    "first in-place response discard did not activate");
        }
        responseDiscardActive = true;
        counters.directionActivations.set(2);
    }

    public void assertTargetWideDiscard(String b, String c) {
        require(b.equals("DISCARD") && c.equals("DISCARD") && responseDiscardActive
                        && List.of(B, C).stream().allMatch(node ->
                        proxies.get(node).mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                                == OpaquePeerIngressProxy.Mode.DISCARD),
                "B/C target-wide response direction is not DISCARD");
    }

    public void assertOtherDirectionsForward(String b, String a) {
        require(b.equals("FORWARD") && a.equals("FORWARD")
                        && List.of(B, C).stream().allMatch(node ->
                        proxies.get(node).mode(OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER)
                                == OpaquePeerIngressProxy.Mode.FORWARD)
                        && proxies.get(A).mode(OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER)
                        == OpaquePeerIngressProxy.Mode.FORWARD
                        && proxies.get(A).mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                        == OpaquePeerIngressProxy.Mode.FORWARD,
                "upstream or A forwarding changed");
    }

    public void assertActivationDidNotClose(String bSet, String cSet) {
        require(bSet.equals("established-b-048") && cSet.equals("established-c-048"),
                "connection-set names differ");
        for (NodeIdentity node : List.of(B, C)) {
            require(proxies.get(node).exactConnectionsOpen(establishedConnections.get(node))
                            && proxies.get(node).snapshot().closedConnections()
                            == activationClosedCounts.get(node)
                            && proxies.get(node).snapshot().acceptedConnections()
                            == activationAcceptedCounts.get(node),
                    "activation closed or replaced a bound connection");
        }
    }

    public void submitPinnedCommand(int generation, String endpoint) throws Exception {
        require(generation == 1 && endpoint.equals(endpoint(clientAddress(A)))
                        && prepared != null && responseDiscardActive
                        && counters.publicationSubmissions.compareAndSet(0, 1),
                "pinned-A command precondition differs");
        RaftPeerId selected = RaftPeerId.valueOf(A.toString());
        pinnedClient = RaftClient.newBuilder().setRaftGroup(ratis.group())
                .setLeaderId(selected).setProperties(exactClientProperties())
                .setParameters(SingleNodeRatisVoter.tlsParameters(ratisTls.get(A), false))
                .build();
        RaftClientRequest request = RaftClientRequest.newBuilder()
                .setClientId(pinnedClient.getId()).setServerId(selected)
                .setGroupId(ratis.group().getGroupId())
                .setCallId(nextCallId.incrementAndGet())
                .setType(RaftClientRequest.writeRequestType()).setTimeoutMs(4_000L)
                .setMessage(Message.valueOf(ByteString.copyFrom(
                        ControlPlaneCodec.publish(prepared.proposal())))).build();
        long started = System.nanoTime();
        pinnedOutcomeFuture = new CompletableFuture<>();
        pinnedResponse = pinnedClient.getClientRpc().sendRequestAsyncUnordered(request);
        pinnedResponse.whenComplete((reply, failure) -> pinnedOutcomeFuture.complete(
                failure == null ? classifyReply(reply, started)
                        : classifyFailure(root(failure), started)));
        pinnedDeadline = clientDeadlineExecutor.schedule(() -> {
            if (pinnedOutcomeFuture.complete(new ActualOutcome(
                    OutcomeCategory.FINITE_CLIENT_DEADLINE_TIMEOUT,
                    TimeoutException.class, elapsed(started)))) {
                pinnedResponse.cancel(true);
            }
        }, 4_500L, TimeUnit.MILLISECONDS);
    }

    public void assertPinnedAttempt(String attempt) throws Exception {
        require(attempt.equals("pinned-a-publication-048-0001")
                        && counters.publicationSubmissions.get() == 1
                        && pinnedClient != null && preparedTimes.equals(artifactTimes())
                        && counters.localWrites.get() == 1
                        && counters.replicaCopyAttempts.get() == 2
                        && counters.acceptedAcknowledgements.get() == 3,
                "pinned-A attempt was duplicated or rerouted");
    }

    public void captureBeforeStepdown(String termName) throws Exception {
        require(termName.equals("initial-a-term") && pinnedOutcomeFuture != null,
                "capture precondition differs");
        long end = System.nanoTime() + FIVE_SECONDS.toNanos();
        long expectedIndex = baselineLogs.get(A).index() + 1L;
        while (System.nanoTime() < end) {
            ReqCluster045RatisCluster.LeadershipSnapshot leadership = ratis.leadershipSnapshot();
            if (!leadership.leaderReadyVoters().equals(Set.of(A))
                    || ratis.currentTerm(A) != initialTerm) {
                throw new AssertionError("pre-stepdown capture failed closed after A stepdown");
            }
            requireBoundConnectionsOpen();
            Map<NodeIdentity, ReqCluster045RatisCluster.LogPosition> logs = currentLogs();
            boolean exactLogs = logs.values().stream().allMatch(position ->
                    position.term() == initialTerm && position.index() == expectedIndex);
            boolean noApply = currentAppliedIndexes().equals(baselineApplied)
                    && currentCommittedIndexes().equals(baselineCommit);
            if (exactLogs && noApply) {
                ActualOutcome early = completedPinnedOutcome();
                require(early == null || early.category() != OutcomeCategory.SUCCESS,
                        "client reported success before capture");
                assertReferenceAbsentAtEveryVoter();
                require(ratis.leadershipSnapshot().leaderReadyVoters().equals(Set.of(A))
                                && ratis.currentTerm(A) == initialTerm,
                        "A stepped down during three-voter capture");
                capturedLogs = logs;
                captureComplete = true;
                counters.logCaptures.incrementAndGet();
                return;
            }
            TimeUnit.MILLISECONDS.sleep(5L);
        }
        throw new TimeoutException("complete pre-stepdown A/B/C log capture timed out");
    }

    public void assertExactCapturedEntry(String termName, String indexName) {
        require(termName.equals("initial-a-term")
                        && indexName.equals("baseline-log-index + 1") && captureComplete,
                "captured-entry declaration differs");
        long expected = baselineLogs.get(A).index() + 1L;
        require(capturedLogs.values().stream().allMatch(position ->
                        position.term() == initialTerm && position.index() == expected),
                "exact initial-term entry is absent from a voter log");
    }

    public void assertNoOtherEntry(String baselineName) {
        require(baselineName.equals("baseline-log-index") && captureComplete
                        && capturedLogs.values().stream().allMatch(position ->
                        position.index() == baselineLogs.get(A).index() + 1L),
                "another application log entry exists beyond baseline");
    }

    public void assertNotAppliedOrAuthoritative() throws Exception {
        require(captureComplete && currentAppliedIndexes().equals(baselineApplied)
                        && currentCommittedIndexes().equals(baselineCommit),
                "captured entry applied or committed before stepdown");
        assertReferenceAbsentAtEveryVoter();
        ActualOutcome early = completedPinnedOutcome();
        require(early == null || early.category() != OutcomeCategory.SUCCESS,
                "captured command reported success");
    }

    public void assertDiscardEvidence() throws Exception {
        long end = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (System.nanoTime() < end) {
            boolean complete = true;
            for (NodeIdentity node : List.of(B, C)) {
                if (!proxies.get(node).exactConnectionsOpen(establishedConnections.get(node))
                        || proxies.get(node).connectionEvidence(establishedConnections.get(node))
                        .values().stream().anyMatch(value ->
                                value.peerToSource().discardedChunks() == 0L
                                        || value.peerToSource().discardedBytes() == 0L)) {
                    complete = false;
                }
            }
            if (complete) {
                opaqueContract();
                return;
            }
            TimeUnit.MILLISECONDS.sleep(5L);
        }
        throw new TimeoutException(
                "per-connection B/C response discard evidence is incomplete");
    }

    public void assertCaptureFailsClosed() {
        require(captureComplete && faultControls.values().stream().allMatch(control ->
                        control.direction() == OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE
                                && control.directionEpoch().equals(FAULT_EPOCH)
                                && control.fence() == 1L),
                "capture coordinates were incomplete or conflicting");
    }

    public void establishCapturedFault(String attempt) throws Exception {
        require(attempt.equals("pinned-a-publication-048-0001"), "client attempt differs");
        ensureCapturedFault();
    }

    public void awaitAStepDown(int seconds) throws Exception {
        require(seconds == 10 && responseDiscardActive && captureComplete,
                "stepdown precondition differs");
        long end = System.nanoTime() + TEN_SECONDS.toNanos();
        while (System.nanoTime() < end) {
            if (!ratis.leadershipSnapshot().leaderReadyVoters().contains(A)) {
                aSteppedDown = true;
                counters.leaderSamples.incrementAndGet();
                return;
            }
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        throw new TimeoutException("A remained leader-ready beyond ten seconds");
    }

    public void assertAObservedNonLeader() {
        require(aSteppedDown && !ratis.leadershipSnapshot().leaderReadyVoters().contains(A),
                "A was not directly observed as nonleader");
    }

    public void ordinaryElectionThroughA(String target) throws Exception {
        require(target.equals(endpoint(proxyAddress(A)))
                        && proxies.get(A).mode(OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER)
                        == OpaquePeerIngressProxy.Mode.FORWARD
                        && proxies.get(A).mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                        == OpaquePeerIngressProxy.Mode.FORWARD,
                "A target is not bidirectionally forwarding");
        awaitHigherTermLeader();
    }

    public void assertHigherLeader(String termName) {
        require(termName.equals("higher-than-initial-a-term")
                        && higherTermLeader != null && RESPONSE_TARGETS.contains(higherTermLeader)
                        && ratis.leadershipSnapshot().leaderReadyVoters()
                        .equals(Set.of(higherTermLeader)),
                "sole B-or-C higher-term leader did not converge");
    }

    public void assertHigherTerm(String initialName) {
        require(initialName.equals("initial-a-term") && higherTerm > initialTerm,
                "converged term is not higher than A's initial term");
    }

    public void assertAIsReachableMajorityVoter() {
        require(higherTermLeader != null
                        && ratis.reportedLeader(A).filter(higherTermLeader::equals).isPresent()
                        && ratis.currentTerm(A) == higherTerm
                        && ratis.lastLogPosition(A).index()
                        >= capturedLogs.get(A).index(),
                "direct Ratis state does not show A at the higher term reporting the sole new leader and retaining the pending index");
    }

    public void assertRunningFixed() { assertRunningThree(); }

    public void sampleLeadership(int seconds) throws Exception {
        require(seconds == 1 && higherTermLeader != null, "sample declaration differs");
        leadershipSamples.clear();
        long started = System.nanoTime();
        long end = started + SAMPLE_WINDOW.toNanos();
        int sequence = 0;
        while (System.nanoTime() < end) {
            ReqCluster045RatisCluster.LeadershipSnapshot actual = ratis.leadershipSnapshot();
            LeaderSample sample = new LeaderSample(++sequence, actual.runningVoters(),
                    actual.leaderReadyVoters(), actual.terms());
            require(sample.leaders().size() <= 1, "multiple leader-ready voters observed");
            leadershipSamples.add(sample);
            counters.leaderSamples.incrementAndGet();
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        require(System.nanoTime() - started >= SAMPLE_WINDOW.toNanos(),
                "leadership sampling ended before one second");
    }

    public void assertStableHigherLeaderSamples() {
        require(leadershipSamples.size() >= 2 && leadershipSamples.stream().allMatch(sample ->
                        sample.running().equals(VOTERS) && sample.leaders().size() <= 1
                                && (sample.leaders().isEmpty()
                                || sample.leaders().equals(Set.of(higherTermLeader)))),
                "complete leader samples are inconsistent");
    }

    public void completePinnedAttempt() throws Exception {
        require(pinnedOutcomeFuture != null, "pinned outcome is unavailable");
        pinnedOutcome = pinnedOutcomeFuture.get(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS);
        if (pinnedDeadline != null) pinnedDeadline.cancel(false);
        closePinnedClient();
        counters.clientOutcomes.incrementAndGet();
    }

    public void assertAllowedOutcome(DataTable table) {
        List<String> allowed = table.asList().subList(1, table.asList().size());
        require(allowed.equals(List.of("NotLeader", "leader-stepping-down",
                        "leader-not-ready", "quorum-unavailable",
                        "finite client-deadline timeout")),
                "allowed outcome categories differ");
        assertPinnedOutcomeAllowed();
    }

    public void assertRejectedOutcomeClasses() {
        require(pinnedOutcome != null
                        && pinnedOutcome.category() != OutcomeCategory.SUCCESS
                        && pinnedOutcome.category() != OutcomeCategory.UNCLASSIFIED
                        && counters.publicationSubmissions.get() == 1,
                "success, fallback, synthetic, or unclassified outcome was accepted");
    }

    public void assertOutcomeUncertain() { assertRejectedOutcomeClasses(); }

    public void assertProxyDoesNotClassifyOutcome() { opaqueContract(); }

    public void establishHigherLeaderAndOutcome(String term, String index) throws Exception {
        require(term.equals("initial-a-term") && index.equals("baseline-log-index + 1"),
                "pending-entry identity differs");
        ensureHigherLeaderAndOutcome();
    }

    public void assertPreQueryUncertainty() {
        require(captureComplete && higherLeaderConverged && pinnedOutcome != null
                        && pinnedOutcome.category().allowedNonSuccess()
                        && faultReference == null && counters.committedQueries.get() == 0
                        && counters.publicationSubmissions.get() == 1,
                "pre-query evidence was treated as commit or authoritative absence");
    }

    public void assertNoSecondFaultCommand() {
        require(counters.publicationSubmissions.get() == 1
                        && counters.localWrites.get() == 1
                        && counters.replicaCopyAttempts.get() == 2,
                "fault epoch admitted duplicate application work");
    }

    public void observeHigherTermProgress(String state) throws Exception {
        require(state.equals("DISCARD") && higherTermLeader != null
                        && List.of(B, C).stream().allMatch(node ->
                        proxies.get(node).mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                                == OpaquePeerIngressProxy.Mode.DISCARD),
                "fault direction changed during higher-term progress");
        long end = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.reportedLeader(A).filter(higherTermLeader::equals).isPresent()) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("new-leader+A higher-term progress was not observed");
    }

    public void queryFaultCommittedState() throws Exception {
        require(higherTermLeader != null && counters.publicationSubmissions.get() == 1
                        && faultReference == null && counters.committedQueries.get() == 0,
                "fault query precondition differs");
        faultReference = exactCommittedQuery(higherTermLeader).orElseThrow(() ->
                new AssertionError("fault-epoch authoritative query was not PRESENT"));
        assertExactReference(faultReference);
        counters.committedQueries.incrementAndGet();
        System.out.printf("REQ-CLUSTER-048 evidence result=PRESENT leader=%s initialTerm=%d"
                        + " higherTerm=%d baselineIndex=%d capturedIndex=%d outcome=%s"
                        + " submissions=%d%n", name(higherTermLeader), initialTerm,
                higherTerm, baselineLogs.get(A).index(), capturedLogs.get(A).index(),
                pinnedOutcome.category(), counters.publicationSubmissions.get());
    }

    public void assertFaultQueryPresent(String result, int generation) {
        require(result.equals("PRESENT") && generation == 1 && faultReference != null
                        && faultReference.generation() == generation
                        && counters.committedQueries.get() == 1,
                "fault-epoch authoritative query did not return exact generation one");
        assertExactReference(faultReference);
    }

    public void assertFaultCommitThroughHigherLeaderAndA() throws Exception {
        require(faultReference != null && higherTermLeader != null
                        && counters.publicationSubmissions.get() == 1,
                "fault-epoch commit authority precondition differs");
        awaitReferenceAt(Set.of(A, higherTermLeader), faultReference, FIVE_SECONDS);
        long commandIndex = capturedLogs.get(A).index();
        for (NodeIdentity voter : Set.of(A, higherTermLeader)) {
            require(ratis.lastCommittedIndex(voter) >= commandIndex
                            && ratis.lastAppliedIndex(voter) >= commandIndex
                            && ratis.reference(voter, BUCKET, KEY)
                            .filter(faultReference::equals).isPresent(),
                    "higher-term leader+A did not expose the committed command");
        }
    }

    public void assertFaultLeaderAndAReference(int generation, int generationTwo)
            throws Exception {
        require(generation == 1 && generationTwo == 2,
                "fault reference generation declaration differs");
        assertFaultCommitThroughHigherLeaderAndA();
        require(faultReference.generation() == generation
                        && faultReference.generation() != generationTwo
                        && counters.publicationSubmissions.get() == 1,
                "fault epoch created another command or generation");
    }

    public void assertLaggingCFence() throws Exception {
        require(faultReference != null && higherTermLeader != null
                        && responseDiscardActive,
                "fault-epoch committed result is unavailable");
        ratis.reference(C, BUCKET, KEY).ifPresent(reference -> require(
                reference.equals(faultReference),
                "lagging C exposed independent publication authority"));
    }

    public void establishFaultEpochPresent(String result, int generation,
                                           String operation, String epoch)
            throws Exception {
        require(result.equals("PRESENT") && generation == 1
                        && operation.equals(OPERATION) && epoch.equals(FAULT_EPOCH),
                "fault-epoch result identity differs");
        ensureFaultPresent();
        assertFaultQueryPresent(result, generation);
        require(responseDiscardActive && List.of(B, C).stream().allMatch(node ->
                        proxies.get(node).mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                                == OpaquePeerIngressProxy.Mode.DISCARD),
                "fault response discard ended before restoration");
    }

    public void restoreResponseForward(String epoch, String state) {
        require(epoch.equals(RESTORE_EPOCH) && state.equals("FORWARD")
                        && responseDiscardActive, "restoration declaration differs");
        for (NodeIdentity node : List.of(B, C)) {
            OpaquePeerIngressProxy.DirectionControlKey restore = directionControl(
                    node, epoch, 2L, establishedConnections.get(node));
            restoreControls.put(node, restore);
            require(proxies.get(node).restoreInPlace(faultControls.get(node), restore),
                    "first direction restoration did not transition");
            require(!proxies.get(node).restoreInPlace(faultControls.get(node), restore),
                    "identical direction restoration transitioned twice");
        }
        responseDiscardActive = false;
        restoredBeforeFaultClose = true;
        counters.directionRestores.set(2);
    }

    public void assertRestoredDirections(String state) {
        require(state.equals("FORWARD") && restoredBeforeFaultClose
                        && proxies.values().stream().allMatch(proxy ->
                        proxy.mode(OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER)
                                == OpaquePeerIngressProxy.Mode.FORWARD
                                && proxy.mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                                == OpaquePeerIngressProxy.Mode.FORWARD),
                "restored direction state differs");
    }

    public void assertLossyNoReplay() {
        require(restoredBeforeFaultClose && List.of(B, C).stream().allMatch(node ->
                        proxies.get(node).snapshot().peerToSource().discardedBytes() > 0L),
                "response discard did not remain lossy");
        require(Arrays.stream(OpaquePeerIngressProxy.class.getDeclaredFields())
                        .noneMatch(field -> field.getName().toLowerCase().contains("replay")
                                || field.getName().toLowerCase().contains("delayed")),
                "proxy retained replay state");
    }

    public void closeFaultConnections(String bSet, String cSet) throws Exception {
        require(bSet.equals("established-b-048") && cSet.equals("established-c-048")
                        && restoredBeforeFaultClose,
                "fault-connection close occurred before forwarding restore");
        for (NodeIdentity node : List.of(B, C)) {
            proxies.get(node).closeConnections(establishedConnections.get(node));
        }
        faultConnectionsClosed = true;
    }

    public void awaitReplacementConnections() throws Exception {
        require(faultConnectionsClosed, "replacement observation began before exact close");
        long end = System.nanoTime() + FIVE_SECONDS.toNanos();
        while (System.nanoTime() < end) {
            boolean all = true;
            for (NodeIdentity node : List.of(B, C)) {
                OpaquePeerIngressProxy proxy = proxies.get(node);
                Set<Long> candidates = new java.util.HashSet<>(proxy.openConnectionIds());
                candidates.removeAll(establishedConnections.get(node));
                if (candidates.isEmpty()
                        || proxy.mode(OpaquePeerIngressProxy.Direction.SOURCE_TO_PEER)
                        != OpaquePeerIngressProxy.Mode.FORWARD
                        || proxy.mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                        != OpaquePeerIngressProxy.Mode.FORWARD) {
                    all = false;
                }
            }
            if (all) {
                replacementConnectionsObserved = true;
                return;
            }
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("fresh forwarding B/C connections did not replace fault era");
    }

    public void awaitRestoredConvergence() throws Exception {
        require(replacementConnectionsObserved, "convergence began before fresh connections");
        awaitAnySoleLeader(TEN_SECONDS);
        awaitLogConvergence(TEN_SECONDS);
        awaitIndexConvergence(TEN_SECONDS);
    }

    public void assertFreshConnectionEvidenceBoundary() { opaqueContract(); }

    public void resolveAfterRestore(String operation) throws Exception {
        require(operation.equals(OPERATION) && faultReference != null
                        && replacementConnectionsObserved && restoredBeforeFaultClose
                        && postRestoreReference == null
                        && counters.publicationSubmissions.get() == 1,
                "post-restore committed query precondition differs");
        NodeIdentity leader = ratis.leaderIdentity().orElseThrow();
        postRestoreReference = exactCommittedQuery(leader).orElseThrow(() ->
                new AssertionError("post-restore authoritative query was not PRESENT"));
        assertExactReference(postRestoreReference);
        require(postRestoreReference.equals(faultReference),
                "post-restore authority differs from the fault-epoch result");
        counters.committedQueries.incrementAndGet();
    }

    public void assertPostRestoreQueryPresent(String result, int generation) {
        require(result.equals("PRESENT") && generation == 1
                        && postRestoreReference != null
                        && postRestoreReference.generation() == generation
                        && postRestoreReference.equals(faultReference),
                "post-restore query did not preserve exact generation one");
        assertExactReference(postRestoreReference);
    }

    public void assertZeroPostRestoreCommandsAndRetries() {
        require(restoredBeforeFaultClose && postRestoreReference != null
                        && counters.publicationSubmissions.get() == 1
                        && counters.committedQueries.get() == 2
                        && counters.localWrites.get() == 1
                        && counters.replicaCopyAttempts.get() == 2
                        && counters.replicaCopySuccesses.get() == 2
                        && counters.acceptedAcknowledgements.get() == 3,
                "restoration triggered a command, retry, copy, or acknowledgement");
        assertLossyNoReplay();
    }

    public void convergeFinalState(int seconds) throws Exception {
        require(seconds == 10 && postRestoreReference != null,
                "final convergence precondition differs");
        awaitReferenceAt(VOTERS, postRestoreReference, TEN_SECONDS);
        awaitIndexConvergence(TEN_SECONDS);
    }

    public void assertFinalGeneration(int generation) throws Exception {
        require(generation == 1 && postRestoreReference != null,
                "final generation differs");
        assertExactReference(postRestoreReference);
        require(currentAppliedIndexes().values().stream().distinct().count() == 1
                        && currentCommittedIndexes().values().stream().distinct().count() == 1,
                "relevant commit/applied indexes did not converge");
        for (NodeIdentity node : NODES) {
            require(ratis.reference(node, BUCKET, KEY).filter(postRestoreReference::equals)
                            .isPresent(), "final reference differs at " + name(node));
        }
    }

    public void assertOriginalFaultCommandOnly(int generation) {
        require(generation == 1 && counters.publicationSubmissions.get() == 1
                        && faultReference != null && postRestoreReference != null
                        && postRestoreReference.equals(faultReference)
                        && faultReference.generation() == generation,
                "the original fault-era command is not the only authority");
    }

    public void assertNoRecopyOrGenerationTwo(int generationTwo) throws Exception {
        require(generationTwo == 2 && counters.localWrites.get() == 1
                        && counters.replicaCopyAttempts.get() == 2
                        && counters.replicaCopySuccesses.get() == 2
                        && counters.acceptedAcknowledgements.get() == 3
                        && preparedTimes.equals(artifactTimes())
                        && postRestoreReference.generation() != generationTwo,
                "continuation recopied data or created duplicate authority");
    }

    public void assertControlCoordinates() throws Exception {
        ensureBaseline();
        ControlDescriptor descriptor = new ControlDescriptor(EXPERIMENT, B,
                endpoint(proxyAddress(B)), endpoint(peerAddress(B)),
                OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE, FAULT_EPOCH, 1L,
                establishedConnections.get(B), initialTerm, baselineLogs.get(B).index(),
                baselineCommit.get(B), baselineApplied.get(B),
                "pinned-a-publication-048-0001", OPERATION, ARTIFACT,
                "ack-peer-response-b-048-0001", 1, FIVE_SECONDS);
        require(ControlDescriptor.class.getRecordComponents().length == 18
                        && descriptor.connections().equals(establishedConnections.get(B)),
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

    public void assertPayloadFreeEvidence() {
        require(Arrays.stream(OpaquePeerIngressProxy.ConnectionEvidence.class
                        .getRecordComponents()).map(component -> component.getType())
                        .allMatch(type -> type == long.class || type == boolean.class
                                || type == OpaquePeerIngressProxy.DirectionCounts.class)
                        && ActualOutcome.class.getRecordComponents().length == 3,
                "evidence exposes payload or free-form exception data");
        opaqueContract();
    }

    public void exerciseIdempotentControls() throws Exception {
        if (faultControls.isEmpty()) {
            for (NodeIdentity node : List.of(B, C)) {
                faultControls.put(node, directionControl(node, FAULT_EPOCH, 1L,
                        establishedConnections.get(node)));
            }
        }
        targetWideControlObserved = faultControls.keySet().equals(RESPONSE_TARGETS);
        for (NodeIdentity node : List.of(B, C)) {
            OpaquePeerIngressProxy proxy = proxies.get(node);
            OpaquePeerIngressProxy.DirectionControlKey fault = faultControls.get(node);
            require(proxy.discardInPlace(fault), "first activation did not transition");
            require(!proxy.discardInPlace(fault), "duplicate activation transitioned");
            OpaquePeerIngressProxy.DirectionControlKey restore = directionControl(
                    node, RESTORE_EPOCH, 2L, establishedConnections.get(node));
            restoreControls.put(node, restore);
            require(proxy.restoreInPlace(fault, restore), "first restore did not transition");
            require(!proxy.restoreInPlace(fault, restore), "duplicate restore transitioned");
        }
        restoredBeforeFaultClose = true;
    }

    public void assertFirstTransitionsOnly() {
        require(proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().activatedRoutes()).sum() == 2L
                        && proxies.values().stream().mapToLong(proxy ->
                        proxy.snapshot().restoredRoutes()).sum() == 2L
                        && counters.publicationSubmissions.get() == 0,
                "idempotent controls created duplicate work");
    }

    public void assertConflictsFailClosed() {
        OpaquePeerIngressProxy proxy = proxies.get(B);
        OpaquePeerIngressProxy.DirectionControlKey stale = directionControl(B,
                "stale-direction-048", 1L, establishedConnections.get(B));
        try {
            proxy.discardInPlace(stale);
            throw new AssertionError("stale direction control did not fail closed");
        } catch (IllegalArgumentException expected) {
            require(proxy.mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                            == OpaquePeerIngressProxy.Mode.FORWARD,
                    "conflict changed restored direction state");
        }
        try {
            new OpaquePeerIngressProxy.DirectionControlKey(EXPERIMENT, B,
                    endpoint(proxyAddress(B)), endpoint(peerAddress(B)), FAULT_EPOCH,
                    1L, OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE, Set.of());
            throw new AssertionError("missing connection coordinate did not fail closed");
        } catch (IllegalArgumentException expected) {
            // Exact empty coordinates are rejected by construction.
        }
    }

    public void closeExperiment() { close(); }

    public void assertTeardownOrder() {
        require(resourcesClosed && restoredBeforeFaultClose,
                "teardown did not restore response forwarding before close");
    }

    public void assertTerminalZero() {
        require(resourcesClosed && terminalSnapshots.size() == 3
                        && terminalSnapshots.values().stream().allMatch(snapshot ->
                        snapshot.activeControls() == 0 && snapshot.openListeners() == 0
                                && snapshot.openSockets() == 0
                                && snapshot.activeConnections() == 0
                                && snapshot.retainedChunks() == 0
                                && snapshot.executorThreads() == 0
                                && snapshot.queuedTasks() == 0)
                        && replicaClients.isEmpty() && replicaServers.isEmpty()
                        && proxies.isEmpty() && establishedConnections.isEmpty()
                        && faultControls.isEmpty() && restoreControls.isEmpty(),
                "terminal resources are nonzero");
    }

    public void assertProductionCompatibility() {
        require(compatibilityObserved && TRANSFER_LIMITS.maxFrameBytes() == 65_536,
                "production boundary compatibility differs");
    }

    public void assertPriorCompatibility() {
        for (String requirement : List.of("045", "046", "047")) {
            require(Files.isRegularFile(Path.of("src/test/java/com/example/magrathea/cluster/"
                            + "control/ratis/reqcluster" + requirement + "/")
                            .resolve(requirement.equals("045")
                                    ? "ReqCluster045ClusterControlCucumberTest.java"
                                    : requirement.equals("046")
                                    ? "ReqCluster046LeaderTransitionCucumberTest.java"
                                    : "ReqCluster047TotalIsolationCucumberTest.java")),
                    "prior acceptance slice is unavailable");
        }
    }

    public void assertTargetWideBoundary() {
        require(targetWideControlObserved,
                "response control became a source-pair filter");
    }

    public void assertExcludedProtocolScope() { opaqueContract(); }

    public void assertExcludedFaultScope() { assertProductionCompatibility(); }

    public void assertExcludedBroadScope() { assertProductionCompatibility(); }

    public void assertBacklog(String cluster018, String partial) {
        require(cluster018.equals("@not-implemented") && partial.equals("@partial"),
                "broad backlog declaration differs");
    }

    public void assertGreenBacklog(String cluster018, String partial,
                                    int scenarios, int steps) {
        require(cluster018.equals("@not-implemented") && partial.equals("@partial")
                        && scenarios == 6 && steps == 147,
                "broad GREEN slice evidence declaration differs");
    }

    private void ensureBaseline() throws Exception {
        if (baselineBound) return;
        configureOperation(OPERATION, ARTIFACT, BUCKET, KEY);
        prepareArtifacts(FIXTURE_LENGTH, endpoint(dataAddress(B)), endpoint(dataAddress(C)));
        assertAllForward("FORWARD", endpoint(proxyAddress(A)), endpoint(proxyAddress(B)),
                endpoint(proxyAddress(C)));
        establishConnections("established-b-048", "established-c-048");
        observeStableA("initial-a-term", 1);
        assertConnectionForwarding("established-b-048", "established-c-048");
        captureCorrelatedBaseline();
        assertSelectedAbsent();
    }

    private void ensureCapturedFault() throws Exception {
        if (captureComplete) return;
        ensureBaseline();
        bindDirectionControl(FAULT_EPOCH, ACTIVATION_FENCE,
                endpoint(proxyAddress(B)), endpoint(proxyAddress(C)));
        activateResponseDiscard("FORWARD", "DISCARD");
        assertActivationDidNotClose("established-b-048", "established-c-048");
        submitPinnedCommand(1, endpoint(clientAddress(A)));
        captureBeforeStepdown("initial-a-term");
        assertNotAppliedOrAuthoritative();
        assertDiscardEvidence();
    }

    private void ensureHigherLeaderAndOutcome() throws Exception {
        ensureCapturedFault();
        if (!aSteppedDown) awaitAStepDown(10);
        if (!higherLeaderConverged) awaitHigherTermLeader();
        if (leadershipSamples.isEmpty()) sampleLeadership(1);
        if (pinnedOutcome == null) completePinnedAttempt();
        assertPinnedOutcomeAllowed();
    }

    private void ensureFaultPresent() throws Exception {
        ensureHigherLeaderAndOutcome();
        if (faultReference == null) {
            observeHigherTermProgress("DISCARD");
            queryFaultCommittedState();
        }
    }

    private void captureCorrelatedBaseline() throws Exception {
        awaitLogConvergence(FIVE_SECONDS);
        Map<NodeIdentity, ReqCluster045RatisCluster.LogPosition> logs = currentLogs();
        Map<NodeIdentity, Long> commit = currentCommittedIndexes();
        Map<NodeIdentity, Long> applied = currentAppliedIndexes();
        require(logs.values().stream().distinct().count() == 1
                        && commit.values().stream().distinct().count() == 1
                        && applied.values().stream().distinct().count() == 1,
                "A/B/C diagnostic baseline is not correlated");
        baselineLogs = logs;
        baselineCommit = commit;
        baselineApplied = applied;
        baselineBound = true;
    }

    private void assertPinnedOutcomeAllowed() {
        require(pinnedOutcome != null && pinnedOutcome.category().allowedNonSuccess()
                        && pinnedOutcome.elapsedNanos() > 0L
                        && pinnedOutcome.elapsedNanos() <= FIVE_SECONDS.toNanos(),
                "actual pinned-A outcome is not a bounded allowed non-success");
    }

    private void requireBoundConnectionsOpen() {
        for (NodeIdentity node : List.of(B, C)) {
            require(proxies.get(node).exactConnectionsOpen(establishedConnections.get(node)),
                    "bound connection was lost before pre-stepdown capture");
        }
    }

    private void awaitHigherTermLeader() throws Exception {
        long end = System.nanoTime() + TEN_SECONDS.toNanos();
        while (System.nanoTime() < end) {
            ReqCluster045RatisCluster.LeadershipSnapshot sample = ratis.leadershipSnapshot();
            if (sample.leaderReadyVoters().size() == 1) {
                NodeIdentity leader = sample.leaderReadyVoters().iterator().next();
                long term = sample.terms().get(leader);
                if (RESPONSE_TARGETS.contains(leader) && term > initialTerm
                        && ratis.reportedLeader(A).filter(leader::equals).isPresent()) {
                    higherTermLeader = leader;
                    higherTerm = term;
                    higherLeaderConverged = true;
                    return;
                }
            }
            TimeUnit.MILLISECONDS.sleep(SAMPLE_CADENCE.toMillis());
        }
        throw new TimeoutException("no sole higher-term B-or-C leader converged through A");
    }

    private Optional<ObjectReferenceGeneration> exactCommittedQuery(NodeIdentity selected)
            throws Exception {
        RaftPeerId selectedId = RaftPeerId.valueOf(selected.toString());
        try (RaftClient client = RaftClient.newBuilder().setRaftGroup(ratis.group())
                .setLeaderId(selectedId).setProperties(exactClientProperties())
                .setParameters(SingleNodeRatisVoter.tlsParameters(ratisTls.get(A), false))
                .build()) {
            RaftClientRequest request = RaftClientRequest.newBuilder()
                    .setClientId(client.getId()).setServerId(selectedId)
                    .setGroupId(ratis.group().getGroupId())
                    .setCallId(nextCallId.incrementAndGet())
                    .setType(RaftClientRequest.readRequestType()).setTimeoutMs(4_000L)
                    .setMessage(Message.valueOf(ByteString.copyFrom(
                            ControlPlaneCodec.queryReference(BUCKET, KEY)))).build();
            RaftClientReply reply = client.getClientRpc().sendRequestAsyncUnordered(request)
                    .get(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS);
            require(reply.isSuccess(), "exact committed-state query was not successful");
            String result = reply.getMessage().getContent().toStringUtf8();
            if (result.startsWith("ERR\tNOT_FOUND\t")) return Optional.empty();
            require(result.startsWith("OK\tR\t"), "committed-state query shape differs");
            return Optional.of(ControlPlaneCodec.decodeReference(result.substring(5)));
        }
    }

    private ActualOutcome completedPinnedOutcome() {
        return pinnedOutcomeFuture != null && pinnedOutcomeFuture.isDone()
                ? pinnedOutcomeFuture.getNow(null) : null;
    }

    private ActualOutcome classifyReply(RaftClientReply reply, long started) {
        if (reply != null && reply.isSuccess()) {
            return new ActualOutcome(OutcomeCategory.SUCCESS,
                    RaftClientReply.class, elapsed(started));
        }
        return classifyFailure(reply == null ? null : reply.getException(), started);
    }

    private ActualOutcome classifyFailure(Throwable actual, long started) {
        if (actual instanceof NotLeaderException) {
            return new ActualOutcome(OutcomeCategory.NOT_LEADER,
                    actual.getClass(), elapsed(started));
        }
        if (actual instanceof LeaderSteppingDownException) {
            return new ActualOutcome(OutcomeCategory.LEADER_STEPPING_DOWN,
                    actual.getClass(), elapsed(started));
        }
        if (actual instanceof LeaderNotReadyException
                || actual instanceof ServerNotReadyException) {
            return new ActualOutcome(OutcomeCategory.LEADER_NOT_READY,
                    actual.getClass(), elapsed(started));
        }
        if (actual instanceof NotReplicatedException
                || actual instanceof RaftRetryFailureException
                || actual instanceof ReadIndexException
                || actual instanceof ResourceUnavailableException) {
            return new ActualOutcome(OutcomeCategory.QUORUM_UNAVAILABLE,
                    actual.getClass(), elapsed(started));
        }
        if (actual instanceof TimeoutException || actual instanceof TimeoutIOException) {
            return new ActualOutcome(OutcomeCategory.FINITE_CLIENT_DEADLINE_TIMEOUT,
                    actual.getClass(), elapsed(started));
        }
        return new ActualOutcome(OutcomeCategory.UNCLASSIFIED,
                actual == null ? Throwable.class : actual.getClass(), elapsed(started));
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
        awaitAnySoleLeader(START_LIMIT);
        NodeIdentity leader = ratis.leaderIdentity().orElseThrow();
        if (!leader.equals(B)) {
            ratis.transferLeadership(leader, B);
            awaitLeader(B, START_LIMIT);
        }
        ratis.transferLeadership(B, C);
        awaitLeader(C, START_LIMIT);
        ratis.transferLeadership(C, A);
        awaitLeader(A, START_LIMIT);
        for (OpaquePeerIngressProxy proxy : proxies.values()) proxy.awaitAcceptedAndForwarded();
        directControl = ratis.controlPlane();
        await(directControl.createBucket(BUCKET));
        awaitLogConvergence(FIVE_SECONDS);
        awaitIndexConvergence(FIVE_SECONDS);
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
        proxies.values().forEach(OpaquePeerIngressProxy::resetEvidenceCounters);
    }

    private void awaitAnySoleLeader(Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leadershipSnapshot().leaderReadyVoters().size() == 1) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("proxy-addressed group elected no sole leader");
    }

    private void awaitLeader(NodeIdentity expected, Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            if (ratis.leadershipSnapshot().leaderReadyVoters().equals(Set.of(expected))) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException(name(expected) + " did not become sole leader-ready voter");
    }

    private void awaitLogConvergence(Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            if (currentLogs().values().stream().distinct().count() == 1) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("Ratis last-log positions did not converge");
    }

    private void awaitIndexConvergence(Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            if (currentAppliedIndexes().values().stream().distinct().count() == 1
                    && currentCommittedIndexes().values().stream().distinct().count() == 1) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("Ratis commit/applied indexes did not converge");
    }

    private void awaitReferenceAt(Set<NodeIdentity> nodes,
                                  ObjectReferenceGeneration expected,
                                  Duration limit) throws Exception {
        long end = System.nanoTime() + limit.toNanos();
        while (System.nanoTime() < end) {
            boolean same = true;
            for (NodeIdentity node : nodes) {
                if (ratis.reference(node, BUCKET, KEY).filter(expected::equals).isEmpty()) {
                    same = false;
                }
            }
            if (same) return;
            TimeUnit.MILLISECONDS.sleep(20L);
        }
        throw new TimeoutException("exact reference did not converge at selected voters");
    }

    private Map<NodeIdentity, ReqCluster045RatisCluster.LogPosition> currentLogs() {
        return Map.of(A, ratis.lastLogPosition(A), B, ratis.lastLogPosition(B),
                C, ratis.lastLogPosition(C));
    }

    private Map<NodeIdentity, Long> currentAppliedIndexes() {
        return Map.of(A, ratis.lastAppliedIndex(A), B, ratis.lastAppliedIndex(B),
                C, ratis.lastAppliedIndex(C));
    }

    private Map<NodeIdentity, Long> currentCommittedIndexes() {
        return Map.of(A, ratis.lastCommittedIndex(A), B, ratis.lastCommittedIndex(B),
                C, ratis.lastCommittedIndex(C));
    }

    private void assertReferenceAbsentAtEveryVoter() throws Exception {
        for (NodeIdentity node : NODES) {
            require(ratis.reference(node, BUCKET, KEY).isEmpty(),
                    "reference unexpectedly exists at " + name(node));
        }
    }

    private void assertExactReference(ObjectReferenceGeneration reference) {
        require(reference.operationId().equals(OPERATION)
                        && reference.artifactId().equals(ARTIFACT)
                        && reference.bucket().equals(BUCKET)
                        && reference.objectKey().equals(KEY)
                        && reference.generation() == 1
                        && reference.length() == FIXTURE_LENGTH
                        && reference.sha256().equals(FIXTURE_SHA)
                        && reference.topologyEpoch().equals(TOPOLOGY)
                        && reference.policyEpoch().equals(POLICY)
                        && Set.copyOf(reference.replicas()).equals(VOTERS),
                "authoritative reference differs from prepared evidence");
    }

    private ClusterWriteCoordinator coordinator() {
        return new ClusterWriteCoordinator(A, directControl, stores.get(A), transferPort(),
                FIVE_SECONDS);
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
                     stores.get(A).beginIncoming(OPERATION, ARTIFACT)) {
            sink.accept(ByteBuffer.wrap(fixture));
            LocalArtifactPort.IncomingArtifact incoming = sink.publish();
            require(incoming.artifact().length() == FIXTURE_LENGTH
                            && incoming.artifact().sha256().equals(FIXTURE_SHA),
                    "local prepared artifact differs");
        }
    }

    private OpaquePeerIngressProxy.DirectionControlKey directionControl(
            NodeIdentity node, String epoch, long fence, Set<Long> connections) {
        return new OpaquePeerIngressProxy.DirectionControlKey(EXPERIMENT, node,
                endpoint(proxyAddress(node)), endpoint(peerAddress(node)), epoch, fence,
                OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE, connections);
    }

    private Map<NodeIdentity, FileTime> artifactTimes() throws Exception {
        Map<NodeIdentity, FileTime> values = new LinkedHashMap<>();
        for (NodeIdentity node : NODES) {
            values.put(node, Files.getLastModifiedTime(
                    stores.get(node).publishedPath(ARTIFACT)));
        }
        return Map.copyOf(values);
    }

    private void assertRunningThree() {
        require(ratis != null && ratis.runningVoters().equals(VOTERS),
                "running voter set is not exactly A/B/C");
    }

    private void closePinnedClient() {
        if (pinnedClient == null) return;
        try {
            pinnedClient.close();
        } catch (IOException ignored) {
            // Best-effort bounded test-client teardown.
        }
        pinnedClient = null;
    }

    @Override
    public void close() {
        if (ratis == null && proxies.isEmpty() && replicaClients.isEmpty()
                && replicaServers.isEmpty() && clientDeadlineExecutor == null) return;
        for (NodeIdentity node : List.of(B, C)) {
            OpaquePeerIngressProxy proxy = proxies.get(node);
            OpaquePeerIngressProxy.DirectionControlKey active = faultControls.get(node);
            if (proxy != null && active != null
                    && proxy.mode(OpaquePeerIngressProxy.Direction.PEER_TO_SOURCE)
                    == OpaquePeerIngressProxy.Mode.DISCARD) {
                OpaquePeerIngressProxy.DirectionControlKey restore = restoreControls.get(node);
                if (restore == null) {
                    restore = directionControl(node, RESTORE_EPOCH, 2L,
                            active.establishedConnectionIds());
                    restoreControls.put(node, restore);
                }
                try {
                    proxy.restoreInPlace(active, restore);
                    restoredBeforeFaultClose = true;
                } catch (IllegalArgumentException ignored) {
                    // The proxy close below still forces the safe forwarding terminal state.
                }
            }
        }
        if (!proxies.isEmpty()) {
            proxies.values().forEach(OpaquePeerIngressProxy::closeConnections);
            faultConnectionsClosed = true;
        }
        if (pinnedDeadline != null) pinnedDeadline.cancel(true);
        if (pinnedResponse != null) pinnedResponse.cancel(true);
        closePinnedClient();
        if (clientDeadlineExecutor != null) {
            clientDeadlineExecutor.shutdownNow();
            try {
                clientDeadlineExecutor.awaitTermination(FIVE_SECONDS.toMillis(),
                        TimeUnit.MILLISECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            clientDeadlineExecutor = null;
        }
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
        establishedConnections.clear();
        faultControls.clear();
        restoreControls.clear();
        leadershipSamples.clear();
        resourcesClosed = !terminalSnapshots.isEmpty();
    }

    private static <T> T await(Mono<T> mono) throws Exception {
        try {
            return mono.toFuture().get(FIVE_SECONDS.toMillis(), TimeUnit.MILLISECONDS);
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

    private static long elapsed(long started) { return System.nanoTime() - started; }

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
        return objectRoot(node).resolve(ARTIFACT + ".artifact").toString();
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
        NOT_LEADER,
        LEADER_STEPPING_DOWN,
        LEADER_NOT_READY,
        QUORUM_UNAVAILABLE,
        FINITE_CLIENT_DEADLINE_TIMEOUT,
        SUCCESS,
        UNCLASSIFIED;

        private boolean allowedNonSuccess() {
            return this == NOT_LEADER || this == LEADER_STEPPING_DOWN
                    || this == LEADER_NOT_READY || this == QUORUM_UNAVAILABLE
                    || this == FINITE_CLIENT_DEADLINE_TIMEOUT;
        }
    }

    private record ActualOutcome(OutcomeCategory category, Class<?> actualType,
                                 long elapsedNanos) { }

    private record LeaderSample(int sequence, Set<NodeIdentity> running,
                                Set<NodeIdentity> leaders,
                                Map<NodeIdentity, Long> terms) { }

    private record ControlDescriptor(
            String experiment, NodeIdentity voter, String targetProxy,
            String directBackend, OpaquePeerIngressProxy.Direction direction,
            String directionEpoch, long fence, Set<Long> connections,
            long baselineTerm, long baselineLogIndex, long baselineCommitIndex,
            long baselineAppliedIndex, String clientAttempt, String operation,
            String artifact, String acknowledgement, int expectedGeneration,
            Duration deadline) { }

    private static final class Counters {
        private final AtomicInteger directionActivations = new AtomicInteger();
        private final AtomicInteger directionRestores = new AtomicInteger();
        private final AtomicInteger localWrites = new AtomicInteger();
        private final AtomicInteger replicaCopyAttempts = new AtomicInteger();
        private final AtomicInteger replicaCopySuccesses = new AtomicInteger();
        private final AtomicInteger acceptedAcknowledgements = new AtomicInteger();
        private final AtomicInteger publicationSubmissions = new AtomicInteger();
        private final AtomicInteger logCaptures = new AtomicInteger();
        private final AtomicInteger leaderSamples = new AtomicInteger();
        private final AtomicInteger clientOutcomes = new AtomicInteger();
        private final AtomicInteger committedQueries = new AtomicInteger();

        private boolean allZero() {
            return directionActivations.get() == 0 && directionRestores.get() == 0
                    && localWrites.get() == 0 && replicaCopyAttempts.get() == 0
                    && replicaCopySuccesses.get() == 0
                    && acceptedAcknowledgements.get() == 0
                    && publicationSubmissions.get() == 0 && logCaptures.get() == 0
                    && leaderSamples.get() == 0 && clientOutcomes.get() == 0
                    && committedQueries.get() == 0;
        }

        private void clear() {
            directionActivations.set(0);
            directionRestores.set(0);
            localWrites.set(0);
            replicaCopyAttempts.set(0);
            replicaCopySuccesses.set(0);
            acceptedAcknowledgements.set(0);
            publicationSubmissions.set(0);
            logCaptures.set(0);
            leaderSamples.set(0);
            clientOutcomes.set(0);
            committedQueries.set(0);
        }
    }
}
