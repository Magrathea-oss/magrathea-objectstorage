package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.conf.Parameters;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.TimeDuration;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Test-only fixed Ratis group whose advertised peer addresses are proxy ingresses
 * while each server binds its production-style peer, client, and admin ports.
 */
final class ReqCluster045RatisCluster implements AutoCloseable {
    static final long ELECTION_TIMEOUT_MIN_MILLIS = 2_000L;
    static final long ELECTION_TIMEOUT_MAX_MILLIS = 2_500L;

    private final MembershipSnapshot membership;
    private final Map<NodeIdentity, Path> identityRoots;
    private final Map<NodeIdentity, Path> ratisRoots;
    private final Map<NodeIdentity, RatisTlsConfig> tlsConfigs;
    private final RaftGroup group;
    private final RaftProperties clientProperties;
    private final Parameters clientParameters;
    private final Map<NodeIdentity, RaftServer> servers = new LinkedHashMap<>();
    private final Map<NodeIdentity, ClusterControlStateMachine> stateMachines =
            new LinkedHashMap<>();
    private final PersistedNodeIdentityStore identityStore =
            new PersistedNodeIdentityStore();

    ReqCluster045RatisCluster(
            MembershipSnapshot membership,
            Map<NodeIdentity, Path> identityRoots,
            Map<NodeIdentity, Path> ratisRoots,
            Map<NodeIdentity, RatisTlsConfig> tlsConfigs,
            RatisTlsConfig clientTlsConfig,
            Map<NodeIdentity, InetSocketAddress> peerIngresses) {
        this.membership = Objects.requireNonNull(membership, "membership");
        this.identityRoots = Map.copyOf(identityRoots);
        this.ratisRoots = Map.copyOf(ratisRoots);
        this.tlsConfigs = Map.copyOf(tlsConfigs);
        Set<NodeIdentity> voters = membership.voterIdentities();
        if (!this.identityRoots.keySet().equals(voters)
                || !this.ratisRoots.keySet().equals(voters)
                || !this.tlsConfigs.keySet().equals(voters)
                || !peerIngresses.keySet().equals(voters)) {
            throw new IllegalArgumentException(
                    "every fixed voter requires identity, Ratis, TLS, and peer-ingress configuration");
        }
        RaftGroup direct = SingleNodeRatisVoter.group(membership);
        List<RaftPeer> routed = direct.getPeers().stream().map(peer -> {
            NodeIdentity identity = NodeIdentity.parse(peer.getId().toString());
            InetSocketAddress ingress = peerIngresses.get(identity);
            return RaftPeer.newBuilder(peer)
                    .setAddress(endpoint(ingress))
                    .build();
        }).toList();
        this.group = RaftGroup.valueOf(direct.getGroupId(), routed);
        this.clientProperties = boundedProperties();
        this.clientParameters = SingleNodeRatisVoter.tlsParameters(
                Objects.requireNonNull(clientTlsConfig, "clientTlsConfig"), false);
    }

    synchronized void start(List<NodeIdentity> seedOrder) {
        if (seedOrder.size() != 3
                || !Set.copyOf(seedOrder).equals(membership.voterIdentities())) {
            throw new IllegalArgumentException("seed order must name fixed A/B/C once");
        }
        for (NodeIdentity identity : seedOrder) {
            ClusterMember member = membership.member(identity);
            identityStore.initializeOrRecover(identityRoots.get(identity), identity);
            RaftProperties properties = boundedProperties();
            GrpcConfigKeys.Server.setHost(properties, member.host());
            GrpcConfigKeys.Server.setPort(properties, member.controlPort());
            GrpcConfigKeys.Client.setHost(properties, member.host());
            GrpcConfigKeys.Client.setPort(properties, member.controlPort() - 100);
            GrpcConfigKeys.Admin.setHost(properties, member.host());
            GrpcConfigKeys.Admin.setPort(properties, member.controlPort() - 200);
            RaftServerConfigKeys.setStorageDir(
                    properties, List.of(ratisRoots.get(identity).toFile()));
            RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(properties, true);
            RaftServerConfigKeys.Snapshot.setAutoTriggerThreshold(properties, 8);
            RaftServerConfigKeys.Snapshot.setTriggerWhenStopEnabled(properties, true);
            ClusterControlStateMachine stateMachine = new ClusterControlStateMachine(
                    membership, ControlSnapshotCheckpoint.open());
            RaftServer server = null;
            try {
                server = RaftServer.newBuilder()
                        .setServerId(RaftPeerId.valueOf(identity.toString()))
                        .setGroup(group)
                        .setProperties(properties)
                        .setParameters(SingleNodeRatisVoter.tlsParameters(
                                tlsConfigs.get(identity), true))
                        .setStateMachine(stateMachine)
                        .setOption(RaftStorage.StartupOption.RECOVER)
                        .build();
                server.start();
                servers.put(identity, server);
                stateMachines.put(identity, stateMachine);
            } catch (IOException | RuntimeException failure) {
                closeServer(server);
                close();
                throw new ControlPlaneException(
                        ControlPlaneException.Code.INTERNAL_FAILURE,
                        "cannot start proxy-addressed Ratis voter " + member.name(), failure);
            }
        }
    }

    RatisControlPlaneAdapter controlPlane() {
        return new RatisControlPlaneAdapter(group, clientProperties, clientParameters);
    }

    synchronized Set<NodeIdentity> runningVoters() {
        return Set.copyOf(servers.keySet());
    }

    synchronized Optional<NodeIdentity> leaderIdentity() {
        return servers.entrySet().stream()
                .filter(entry -> division(entry.getValue()).isLeaderReady())
                .map(Map.Entry::getKey)
                .findFirst();
    }

    synchronized Set<NodeIdentity> leaderReadyVoters() {
        return servers.entrySet().stream()
                .filter(entry -> division(entry.getValue()).isLeaderReady())
                .map(Map.Entry::getKey)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    synchronized LeadershipSnapshot leadershipSnapshot() {
        Map<NodeIdentity, Long> terms = new LinkedHashMap<>();
        Set<NodeIdentity> leaders = new java.util.LinkedHashSet<>();
        servers.forEach((identity, server) -> {
            org.apache.ratis.server.DivisionInfo info = division(server);
            terms.put(identity, info.getCurrentTerm());
            if (info.isLeaderReady()) leaders.add(identity);
        });
        return new LeadershipSnapshot(Set.copyOf(servers.keySet()), Set.copyOf(leaders),
                Map.copyOf(terms));
    }

    synchronized Optional<NodeIdentity> reportedLeader(NodeIdentity identity) {
        RaftServer server = servers.get(identity);
        if (server == null) return Optional.empty();
        RaftPeerId leader = division(server).getLeaderId();
        return leader == null ? Optional.empty()
                : Optional.of(NodeIdentity.parse(leader.toString()));
    }

    synchronized long currentTerm(NodeIdentity identity) {
        RaftServer server = servers.get(identity);
        return server == null ? -1L : division(server).getCurrentTerm();
    }

    synchronized long lastAppliedIndex(NodeIdentity identity) {
        RaftServer server = servers.get(identity);
        return server == null ? -1L : division(server).getLastAppliedIndex();
    }

    synchronized LogPosition lastLogPosition(NodeIdentity identity) {
        RaftServer server = servers.get(identity);
        if (server == null) return new LogPosition(-1L, -1L);
        try {
            TermIndex last = server.getDivision(SingleNodeRatisVoter.GROUP_ID)
                    .getRaftLog().getLastEntryTermIndex();
            return last == null ? new LogPosition(-1L, -1L)
                    : new LogPosition(last.getTerm(), last.getIndex());
        } catch (IOException failure) {
            throw new ControlPlaneException(ControlPlaneException.Code.INTERNAL_FAILURE,
                    "Ratis log position is unavailable", failure);
        }
    }

    synchronized long lastCommittedIndex(NodeIdentity identity) {
        RaftServer server = servers.get(identity);
        if (server == null) return -1L;
        try {
            return server.getDivision(SingleNodeRatisVoter.GROUP_ID)
                    .getRaftLog().getLastCommittedIndex();
        } catch (IOException failure) {
            throw new ControlPlaneException(ControlPlaneException.Code.INTERNAL_FAILURE,
                    "Ratis commit index is unavailable", failure);
        }
    }

    synchronized boolean referenceApplied(
            NodeIdentity identity, String bucket, String key) throws Exception {
        return reference(identity, bucket, key).isPresent();
    }

    synchronized Optional<com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration>
            reference(NodeIdentity identity, String bucket, String key) throws Exception {
        ClusterControlStateMachine stateMachine = stateMachines.get(identity);
        if (stateMachine == null) return Optional.empty();
        String result = stateMachine.query(Message.valueOf(ByteString.copyFrom(
                        ControlPlaneCodec.queryReference(bucket, key))))
                .get(5L, TimeUnit.SECONDS).getContent().toStringUtf8();
        if (!result.startsWith("OK\tR\t")) return Optional.empty();
        return Optional.of(ControlPlaneCodec.decodeReference(result.substring(5)));
    }

    void transferLeadership(NodeIdentity expectedLeader, NodeIdentity newLeader) {
        if (expectedLeader.equals(newLeader)) return;
        try (RaftClient client = RaftClient.newBuilder()
                .setRaftGroup(group)
                .setLeaderId(RaftPeerId.valueOf(expectedLeader.toString()))
                .setProperties(clientProperties)
                .setParameters(clientParameters)
                .build()) {
            RaftClientReply reply = client.admin().transferLeadership(
                    RaftPeerId.valueOf(newLeader.toString()), 10_000L);
            if (!reply.isSuccess()) {
                throw new IOException(String.valueOf(reply.getException()));
            }
        } catch (IOException failure) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.QUORUM_UNAVAILABLE,
                    "proxy-addressed Ratis leadership transfer failed", failure);
        }
    }

    RaftGroup group() {
        return group;
    }

    record LeadershipSnapshot(Set<NodeIdentity> runningVoters,
                              Set<NodeIdentity> leaderReadyVoters,
                              Map<NodeIdentity, Long> terms) { }

    record LogPosition(long term, long index) { }

    @Override
    public synchronized void close() {
        List<RaftServer> closing = new ArrayList<>(servers.values());
        servers.clear();
        stateMachines.clear();
        java.util.Collections.reverse(closing);
        closing.forEach(ReqCluster045RatisCluster::closeServer);
    }

    private static RaftProperties boundedProperties() {
        RaftProperties properties = SingleNodeRatisVoter.baseProperties();
        RaftServerConfigKeys.Rpc.setTimeoutMin(properties,
                TimeDuration.valueOf(ELECTION_TIMEOUT_MIN_MILLIS, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Rpc.setTimeoutMax(properties,
                TimeDuration.valueOf(ELECTION_TIMEOUT_MAX_MILLIS, TimeUnit.MILLISECONDS));
        RaftServerConfigKeys.Rpc.setRequestTimeout(properties,
                TimeDuration.valueOf(5, TimeUnit.SECONDS));
        return properties;
    }

    private static org.apache.ratis.server.DivisionInfo division(RaftServer server) {
        try {
            return server.getDivision(SingleNodeRatisVoter.GROUP_ID).getInfo();
        } catch (IOException failure) {
            throw new ControlPlaneException(ControlPlaneException.Code.INTERNAL_FAILURE,
                    "Ratis division is unavailable", failure);
        }
    }

    private static void closeServer(RaftServer server) {
        if (server == null) return;
        try {
            server.close();
        } catch (IOException ignored) {
            // Best-effort test teardown.
        }
    }

    private static String endpoint(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }
}
