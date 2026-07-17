package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import org.apache.ratis.client.RaftClient;
import org.apache.ratis.client.RaftClientConfigKeys;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.protocol.exceptions.NotLeaderException;
import org.apache.ratis.thirdparty.com.google.protobuf.ByteString;
import org.apache.ratis.util.TimeDuration;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Test-source access to the package-private fixed Ratis client construction boundary. */
public final class RoutedRatisControlPlaneFactory {
    private RoutedRatisControlPlaneFactory() { }

    public static RatisControlPlaneAdapter create(
            MembershipSnapshot membership,
            RatisTlsConfig clientTls,
            Map<NodeIdentity, InetSocketAddress> clientIngresses) {
        RaftGroup group = routedGroup(membership, clientIngresses);
        return new RatisControlPlaneAdapter(group, boundedClientProperties(),
                SingleNodeRatisVoter.tlsParameters(clientTls, false));
    }

    /** Sends one read-only request to an exact peer without applying the ordinary redirect retry. */
    public static NotLeaderObservation observeNotLeader(
            MembershipSnapshot membership,
            RatisTlsConfig clientTls,
            Map<NodeIdentity, InetSocketAddress> clientIngresses,
            NodeIdentity selectedNonLeader) throws IOException {
        RaftGroup group = routedGroup(membership, clientIngresses);
        RaftPeerId selected = RaftPeerId.valueOf(selectedNonLeader.toString());
        try (RaftClient client = RaftClient.newBuilder()
                .setRaftGroup(group)
                .setLeaderId(selected)
                .setProperties(boundedClientProperties())
                .setParameters(SingleNodeRatisVoter.tlsParameters(clientTls, false))
                .build()) {
            RaftClientRequest request = RaftClientRequest.newBuilder()
                    .setClientId(client.getId())
                    .setServerId(selected)
                    .setGroupId(group.getGroupId())
                    .setCallId(1L)
                    .setType(RaftClientRequest.readRequestType())
                    .setTimeoutMs(2_000L)
                    .setMessage(Message.valueOf(ByteString.copyFrom(
                            ControlPlaneCodec.queryMembership())))
                    .build();
            CompletableFuture<RaftClientReply> pending =
                    client.getClientRpc().sendRequestAsyncUnordered(request);
            RaftClientReply reply;
            try {
                reply = pending.get(2L, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("bounded NotLeader observation was interrupted", interrupted);
            } catch (ExecutionException failure) {
                if (failure.getCause() instanceof NotLeaderException notLeader
                        && notLeader.getSuggestedLeader() != null) {
                    return observation(selectedNonLeader, notLeader);
                }
                throw new IOException("bounded NotLeader observation failed", failure.getCause());
            } catch (TimeoutException timeout) {
                pending.cancel(true);
                throw new IOException("bounded NotLeader observation timed out", timeout);
            }
            NotLeaderException notLeader = reply.getNotLeaderException();
            if (reply.isSuccess() || notLeader == null || notLeader.getSuggestedLeader() == null) {
                throw new IOException("selected peer did not return a bounded NotLeader redirect");
            }
            return observation(selectedNonLeader, notLeader);
        }
    }

    private static NotLeaderObservation observation(
            NodeIdentity selectedNonLeader, NotLeaderException notLeader) {
        return new NotLeaderObservation(selectedNonLeader,
                NodeIdentity.parse(notLeader.getSuggestedLeader().getId().toString()));
    }

    public static Topology topology(
            MembershipSnapshot membership,
            Map<NodeIdentity, InetSocketAddress> clientIngresses) {
        RaftGroup direct = SingleNodeRatisVoter.group(membership);
        RaftGroup routed = routedGroup(membership, clientIngresses);
        Map<NodeIdentity, PeerEndpoints> endpoints = new LinkedHashMap<>();
        for (RaftPeer peer : direct.getPeers()) {
            NodeIdentity identity = NodeIdentity.parse(peer.getId().toString());
            RaftPeer routedPeer = routed.getPeer(peer.getId());
            endpoints.put(identity, new PeerEndpoints(peer.getAddress(), peer.getClientAddress(),
                    peer.getAdminAddress(), routedPeer.getAddress(), routedPeer.getClientAddress(),
                    routedPeer.getAdminAddress()));
        }
        return new Topology(direct.getGroupId().getUuid().toString(),
                routed.getGroupId().getUuid().toString(), Map.copyOf(endpoints));
    }

    private static RaftGroup routedGroup(
            MembershipSnapshot membership,
            Map<NodeIdentity, InetSocketAddress> clientIngresses) {
        Objects.requireNonNull(clientIngresses, "clientIngresses");
        if (!clientIngresses.keySet().equals(membership.voterIdentities())) {
            throw new IllegalArgumentException("every fixed voter requires one client ingress");
        }
        RaftGroup direct = SingleNodeRatisVoter.group(membership);
        List<RaftPeer> routedPeers = new ArrayList<>();
        for (RaftPeer peer : direct.getPeers()) {
            NodeIdentity identity = NodeIdentity.parse(peer.getId().toString());
            InetSocketAddress ingress = clientIngresses.get(identity);
            RaftPeer.Builder builder = RaftPeer.newBuilder(peer)
                    .setClientAddress(ingress.getHostString() + ":" + ingress.getPort());
            routedPeers.add(builder.build());
        }
        return RaftGroup.valueOf(direct.getGroupId(), routedPeers);
    }

    private static RaftProperties boundedClientProperties() {
        RaftProperties properties = SingleNodeRatisVoter.baseProperties();
        RaftClientConfigKeys.Rpc.setRequestTimeout(properties,
                TimeDuration.valueOf(40, TimeUnit.MILLISECONDS));
        return properties;
    }

    public record NotLeaderObservation(NodeIdentity selectedPeer, NodeIdentity suggestedLeader) { }

    public record PeerEndpoints(
            String directServer,
            String directClient,
            String directAdmin,
            String routedServer,
            String routedClient,
            String routedAdmin) { }

    public record Topology(String directGroupId, String routedGroupId,
                           Map<NodeIdentity, PeerEndpoints> peers) { }
}
