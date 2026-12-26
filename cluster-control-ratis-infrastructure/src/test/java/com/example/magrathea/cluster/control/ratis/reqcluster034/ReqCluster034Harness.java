package com.example.magrathea.cluster.control.ratis.reqcluster034;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Real three-voter Ratis and transport-neutral acknowledgement harness for REQ-CLUSTER-034. */
final class ReqCluster034Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "req-cluster-034";
    static final String TOPOLOGY = "topology-34";
    static final String POLICY = "policy-34";
    static final Path ROOT = Path.of("target/reqcluster034");
    static final long SHARD_BYTES = EcShardReference.SHARD_BYTES;

    final MembershipSnapshot membership;
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> tls = new LinkedHashMap<>();
    final AtomicInteger consensusPublications = new AtomicInteger();
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort rawControl;
    ClusterControlPlanePort countingControl;
    boolean latestSnapshotsUseSchema4;

    ReqCluster034Harness() throws Exception {
        deleteRecursively(ROOT);
        List<Integer> ports = freePorts(3);
        membership = new MembershipSnapshot(List.of(
                member("A", A, ports.get(0), "zone-a"),
                member("B", B, ports.get(1), "zone-b"),
                member("C", C, ports.get(2), "zone-c")), TOPOLOGY, POLICY);
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        Map<NodeIdentity, TestCertificateAuthority.Material> materials = Map.of(
                A, authority.create("A", A), B, authority.create("B", B),
                C, authority.create("C", C));
        Set<NodeIdentity> voters = membership.voterIdentities();
        for (ClusterMember member : membership.voters()) {
            NodeIdentity id = member.identity();
            TestCertificateAuthority.Material material = materials.get(id);
            tls.put(id, new RatisTlsConfig(material.certificate(), material.key(),
                    material.ca(), id, voters));
            identityRoots.put(id, ROOT.resolve("control/" + member.name() + "/identity"));
            ratisRoots.put(id, ROOT.resolve("control/" + member.name() + "/ratis"));
        }
        start();
    }

    List<ClusterEcGeometry> safeGeometries() {
        List<ClusterEcGeometry> result = new ArrayList<>();
        for (int k = 2; k <= 8; k++) {
            for (int m = 1; m <= 8; m++) {
                if (k + m <= 12) {
                    ClusterEcGeometry geometry = ClusterEcGeometry.of(k, m);
                    if (geometry.survivesAnyOneOfThreeNodes()) result.add(geometry);
                }
            }
        }
        return List.copyOf(result);
    }

    ObjectReferenceGeneration publish(
            ClusterEcGeometry geometry, String key, String operation) {
        return publish(geometry, key, operation, 0, TOPOLOGY, POLICY, true);
    }

    ObjectReferenceGeneration publish(
            ClusterEcGeometry geometry,
            String key,
            String operation,
            long prior,
            String topology,
            String policy,
            boolean completeAcknowledgements) {
        EcPublicationProposal proposal = proposal(
                geometry, key, operation, prior, topology, policy, completeAcknowledgements);
        return new EcReferencePublicationService(countingControl).publish(proposal)
                .block(Duration.ofSeconds(20));
    }

    EcPublicationProposal proposal(
            ClusterEcGeometry geometry,
            String key,
            String operation,
            long prior,
            String topology,
            String policy,
            boolean completeAcknowledgements) {
        List<EcShardReference> shards = shards(geometry, operation);
        List<ReplicaAcknowledgement> acknowledgements = shards.stream()
                .limit(completeAcknowledgements ? shards.size() : shards.size() - 1L)
                .map(shard -> new ReplicaAcknowledgement(operation, shard.artifactId(),
                        shard.location(), shard.storedLength(), shard.sha256(), topology,
                        policy, true))
                .toList();
        return new EcPublicationProposal(BUCKET, key, prior, operation,
                geometry.stripeBytes(), sha(900), topology, policy, shards,
                acknowledgements, ClusterObjectMetadata.EMPTY);
    }

    List<EcShardReference> shards(ClusterEcGeometry geometry, String operation) {
        List<PreparedEcShard> prepared = new ArrayList<>();
        for (int index = 0; index < geometry.totalShards(); index++) {
            String artifactId = operation + "-shard-" + index;
            PreparedArtifact artifact = new PreparedArtifact(operation, artifactId, A,
                    SHARD_BYTES, sha(index + 1));
            prepared.add(new PreparedEcShard(artifact, 0, index,
                    geometry.dataShards(), geometry.parityShards(),
                    index >= geometry.dataShards(), geometry.stripeBytes(),
                    index < geometry.dataShards() ? SHARD_BYTES : 0));
        }
        return new ThreeNodeEcPlacement().plan(membership, prepared);
    }

    ObjectReferenceGeneration reference(String key) {
        try {
            return rawControl.objectReference(BUCKET, key).block(Duration.ofSeconds(10));
        } catch (ControlPlaneException failure) {
            if (failure.code() == ControlPlaneException.Code.NOT_FOUND) return null;
            throw failure;
        }
    }

    void snapshotAndRestart() {
        for (NodeIdentity voter : List.of(A, B, C)) cluster.snapshot(voter);
        latestSnapshotsUseSchema4 = List.of(A, B, C).stream().allMatch(this::latestSnapshotIsSchema4);
        cluster.close();
        start();
    }

    private boolean latestSnapshotIsSchema4(NodeIdentity voter) {
        try (Stream<Path> paths = Files.walk(ratisRoots.get(voter))) {
            Path latest = paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("snapshot."))
                    .filter(path -> !path.getFileName().toString().endsWith(".md5"))
                    .max(Comparator.comparingLong(ReqCluster034Harness::snapshotIndex))
                    .orElseThrow();
            try (DataInputStream in = new DataInputStream(Files.newInputStream(latest))) {
                return in.readInt() == 4;
            }
        } catch (IOException failure) {
            throw new IllegalStateException("cannot inspect Ratis snapshot schema", failure);
        }
    }

    private static long snapshotIndex(Path path) {
        String name = path.getFileName().toString();
        return Long.parseLong(name.substring(name.lastIndexOf('_') + 1));
    }

    private void start() {
        cluster = new FixedThreeNodeRatisCluster(
                membership, identityRoots, ratisRoots, tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(Duration.ofSeconds(15));
        awaitControlLeader();
        rawControl = cluster.controlPlane();
        countingControl = new CountingControlPlane(rawControl, consensusPublications);
    }

    private void awaitControlLeader() {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (cluster.runningVoters().equals(Set.of(A, B, C))
                    && cluster.leaderIdentity().isPresent()) return;
            try {
                Thread.sleep(25);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting control quorum", interrupted);
            }
        }
        throw new AssertionError("control quorum did not elect a leader within 10 seconds");
    }

    private static ClusterMember member(
            String name, NodeIdentity id, int controlPort, String zone) {
        return new ClusterMember(name, id, "127.0.0.1", controlPort,
                "127.0.0.1", controlPort + 10000, zone);
    }

    private static String sha(int value) { return "%064x".formatted(value); }

    private static List<Integer> freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int index = 0; index < count; index++) {
                sockets.add(new ServerSocket(0));
            }
            return sockets.stream().map(ServerSocket::getLocalPort).toList();
        } finally {
            for (ServerSocket socket : sockets) socket.close();
        }
    }

    @Override public void close() {
        if (cluster != null) cluster.close();
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static final class CountingControlPlane implements ClusterControlPlanePort {
        private final ClusterControlPlanePort delegate;
        private final AtomicInteger publications;
        private CountingControlPlane(
                ClusterControlPlanePort delegate, AtomicInteger publications) {
            this.delegate = delegate; this.publications = publications;
        }
        @Override public Mono<MembershipSnapshot> membership() { return delegate.membership(); }
        @Override public Mono<BucketNamespace> createBucket(String bucket) {
            return delegate.createBucket(bucket);
        }
        @Override public Mono<BucketNamespace> bucket(String bucket) { return delegate.bucket(bucket); }
        @Override public Flux<BucketNamespace> buckets() { return delegate.buckets(); }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal p) {
            return delegate.compareAndPublish(p);
        }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublishEc(EcPublicationProposal p) {
            publications.incrementAndGet();
            return delegate.compareAndPublishEc(p);
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }
}
