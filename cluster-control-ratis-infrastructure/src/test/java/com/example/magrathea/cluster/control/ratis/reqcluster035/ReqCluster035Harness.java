package com.example.magrathea.cluster.control.ratis.reqcluster035;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.*;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import com.example.magrathea.storageengine.infrastructure.pipeline.BoundedClusterShardReconstructionAdapter;
import com.example.magrathea.storageengine.infrastructure.pipeline.GaloisField256Codec;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Real Ratis, grpc-java/mTLS, and exact-artifact harness for REQ-CLUSTER-035. */
final class ReqCluster035Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "req-cluster-035";
    static final String TOPOLOGY = "topology-35";
    static final String POLICY = "policy-35";
    static final Path ROOT = Path.of("target/reqcluster035");
    static final ClusterEcGeometry GEOMETRY = ClusterEcGeometry.of(3, 4);

    final FileLocalArtifactStore aDelegate;
    final FileLocalArtifactStore bDelegate;
    final FileLocalArtifactStore cDelegate;
    final FaultingArtifacts aStore;
    final FaultingArtifacts bStore;
    final FaultingArtifacts cStore;
    final GrpcReplicaServer bServer;
    final GrpcReplicaServer cServer;
    final GrpcReplicaClient bClient;
    final GrpcReplicaClient cClient;
    final MembershipSnapshot membership;
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> tls = new LinkedHashMap<>();
    final Scheduler decoder = Schedulers.newBoundedElastic(1, 4, "req-cluster-035");
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort control;

    ReqCluster035Harness() throws Exception {
        deleteRecursively(ROOT);
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        TestCertificateAuthority.Material aMaterial = authority.create("A", A);
        TestCertificateAuthority.Material bMaterial = authority.create("B", B);
        TestCertificateAuthority.Material cMaterial = authority.create("C", C);
        aDelegate = delegate("node-a", A);
        bDelegate = delegate("node-b", B);
        cDelegate = delegate("node-c", C);
        aStore = new FaultingArtifacts(aDelegate);
        bStore = new FaultingArtifacts(bDelegate);
        cStore = new FaultingArtifacts(cDelegate);
        bServer = new GrpcReplicaServer(new java.net.InetSocketAddress("127.0.0.1", 0),
                dataTls(bMaterial, B, Set.of(A)), bStore, new ReplicaTransferMetrics(),
                Duration.ZERO).start();
        cServer = new GrpcReplicaServer(new java.net.InetSocketAddress("127.0.0.1", 0),
                dataTls(cMaterial, C, Set.of(A)), cStore, new ReplicaTransferMetrics(),
                Duration.ZERO).start();
        List<Integer> ports = freePorts(3);
        membership = new MembershipSnapshot(List.of(
                member("A", A, ports.get(0), 23901, "zone-a"),
                member("B", B, ports.get(1), bServer.port(), "zone-b"),
                member("C", C, ports.get(2), cServer.port(), "zone-c")),
                TOPOLOGY, POLICY);
        Set<NodeIdentity> voters = membership.voterIdentities();
        tls.put(A, ratisTls(aMaterial, A, voters));
        tls.put(B, ratisTls(bMaterial, B, voters));
        tls.put(C, ratisTls(cMaterial, C, voters));
        for (ClusterMember member : membership.voters()) {
            identityRoots.put(member.identity(), ROOT.resolve("control/" + member.name() + "/identity"));
            ratisRoots.put(member.identity(), ROOT.resolve("control/" + member.name() + "/ratis"));
        }
        startControl();
        control.createBucket(BUCKET).block(Duration.ofSeconds(10));
        ReplicaTlsConfig aTls = dataTls(aMaterial, A, Set.of(B, C));
        bClient = new GrpcReplicaClient(new java.net.InetSocketAddress(
                "127.0.0.1", bServer.port()), aTls, B);
        cClient = new GrpcReplicaClient(new java.net.InetSocketAddress(
                "127.0.0.1", cServer.port()), aTls, C);
    }

    HealingContext context(String key, int targetIndex, Set<Integer> unavailable)
            throws Exception {
        SeededReference seeded = publish(key);
        unavailable.forEach(index -> artifacts(seeded.shards().get(index).location())
                .makeUnavailable(seeded.shards().get(index).artifactId()));
        return new HealingContext(key, targetIndex, seeded.reference(), seeded.shards());
    }

    void restart(HealingContext context) throws Exception {
        for (NodeIdentity voter : List.of(A, B, C)) cluster.snapshot(voter);
        cluster.close();
        Thread.sleep(250);
        startControl();
        context.rewire();
    }

    RepairCommandResult ensureContradictory(
            HealingContext context,
            EcShardRepairIdentity identity,
            long generation,
            NodeIdentity target,
            long length,
            String sha256) {
        RepairSpecification specification = new RepairSpecification(
                BUCKET, context.key, generation, identity.encodedTarget(), target,
                length, sha256, TOPOLOGY, POLICY,
                new RepairRetryPolicy(3, Duration.ofMillis(50), Duration.ofMillis(200),
                        Duration.ofSeconds(5)));
        return control.ensureRepair(new RepairCommands.Ensure(
                        "req035-contradiction-" + UUID.randomUUID(), specification,
                        Instant.now(), B))
                .block(Duration.ofSeconds(10));
    }

    private SeededReference publish(String key) throws Exception {
        String token = key.replace('/', '-').replace('.', '-');
        byte[][] data = new byte[GEOMETRY.dataShards()][Math.toIntExact(
                EcShardReference.SHARD_BYTES)];
        for (int shard = 0; shard < data.length; shard++) {
            for (int offset = 0; offset < data[shard].length; offset++) {
                data[shard][offset] = (byte) ((offset * 31L + shard * 17L + 11L) & 0xff);
            }
        }
        byte[][] parity = GaloisField256Codec.encodeParity(data, GEOMETRY.parityShards());
        byte[][] encoded = new byte[GEOMETRY.totalShards()][];
        System.arraycopy(data, 0, encoded, 0, data.length);
        System.arraycopy(parity, 0, encoded, data.length, parity.length);
        List<EcShardReference> shards = new ArrayList<>();
        for (int index = 0; index < encoded.length; index++) {
            NodeIdentity location = List.of(A, B, C).get(index % 3);
            String artifact = "req035-" + token + "-shard-" + index;
            LocalArtifactPort.IncomingSink sink = artifacts(location)
                    .beginIncoming("seed-" + token, artifact);
            for (int offset = 0; offset < encoded[index].length; offset += 65_536) {
                int count = Math.min(65_536, encoded[index].length - offset);
                sink.accept(ByteBuffer.wrap(encoded[index], offset, count));
            }
            sink.publish(); sink.close();
            shards.add(new EcShardReference(0, index, 3, 4, index >= 3,
                    GEOMETRY.stripeBytes(), index < 3 ? EcShardReference.SHARD_BYTES : 0,
                    artifact, EcShardReference.SHARD_BYTES, sha256(encoded[index]), location));
        }
        byte[] object = new byte[Math.toIntExact(GEOMETRY.stripeBytes())];
        for (int index = 0; index < data.length; index++) {
            System.arraycopy(data[index], 0, object,
                    Math.toIntExact(index * EcShardReference.SHARD_BYTES), data[index].length);
        }
        String operation = "publish-" + token;
        List<ReplicaAcknowledgement> acknowledgements = shards.stream().map(shard ->
                new ReplicaAcknowledgement(operation, shard.artifactId(), shard.location(),
                        shard.storedLength(), shard.sha256(), TOPOLOGY, POLICY, true)).toList();
        ObjectReferenceGeneration reference = control.compareAndPublishEc(
                new EcPublicationProposal(BUCKET, key, 0, operation, object.length,
                        sha256(object), TOPOLOGY, POLICY, shards, acknowledgements,
                        ClusterObjectMetadata.EMPTY)).block(Duration.ofSeconds(15));
        if (reference == null) throw new AssertionError("parameterized reference absent");
        return new SeededReference(reference, List.copyOf(shards));
    }

    private void startControl() {
        cluster = new FixedThreeNodeRatisCluster(
                membership, identityRoots, ratisRoots, tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(Duration.ofSeconds(15));
        control = cluster.controlPlane();
    }

    private FaultingArtifacts artifacts(NodeIdentity node) {
        if (node.equals(A)) return aStore;
        if (node.equals(B)) return bStore;
        if (node.equals(C)) return cStore;
        throw new IllegalArgumentException("unknown node");
    }

    private FileLocalArtifactStore delegate(String node, NodeIdentity identity)
            throws IOException {
        return new FileLocalArtifactStore(ROOT.resolve(node + "/objects"),
                ROOT.resolve(node + "/temporary"), identity);
    }

    private static ClusterMember member(
            String name, NodeIdentity identity, int control, int data, String zone) {
        return new ClusterMember(name, identity, "127.0.0.1", control,
                "127.0.0.1", data, zone);
    }

    private static ReplicaTlsConfig dataTls(
            TestCertificateAuthority.Material material,
            NodeIdentity local,
            Set<NodeIdentity> peers) {
        return new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(),
                local, peers);
    }

    private static RatisTlsConfig ratisTls(
            TestCertificateAuthority.Material material,
            NodeIdentity local,
            Set<NodeIdentity> peers) {
        return new RatisTlsConfig(material.certificate(), material.key(), material.ca(),
                local, peers);
    }

    static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static List<Integer> freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            for (int index = 0; index < count; index++) sockets.add(new ServerSocket(0));
            return sockets.stream().map(ServerSocket::getLocalPort).toList();
        } finally {
            for (ServerSocket socket : sockets) socket.close();
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    @Override public void close() {
        if (cluster != null) cluster.close();
        bClient.close(); cClient.close(); bServer.close(); cServer.close();
        decoder.dispose();
    }

    final class HealingContext implements AutoCloseable {
        final String key;
        final int targetIndex;
        final ObjectReferenceGeneration reference;
        final List<EcShardReference> shards;
        final ClusterEcShardHealingMetrics metrics = new ClusterEcShardHealingMetrics();
        final AtomicInteger remoteReads = new AtomicInteger();
        ClusterEcShardMonitor monitor;
        ClusterEcShardRepairWorker worker;
        ClusterEcShardMonitor.Inspection inspection;
        RepairJob job;

        private HealingContext(String key, int targetIndex,
                               ObjectReferenceGeneration reference,
                               List<EcShardReference> shards) {
            this.key = key; this.targetIndex = targetIndex;
            this.reference = reference; this.shards = shards;
            rewire();
        }

        private void rewire() {
            ReplicaReadPort reads = (source, request, sink) -> {
                remoteReads.incrementAndGet();
                return (source.identity().equals(B) ? bClient : cClient).read(request, sink);
            };
            monitor = new ClusterEcShardMonitor(A, control, aStore, metrics, Clock.systemUTC());
            worker = new ClusterEcShardRepairWorker(A, "req035-session", control,
                    aStore, reads, new BoundedClusterShardReconstructionAdapter(decoder),
                    Duration.ofSeconds(10), RepairExecutionGate.open(), metrics,
                    Clock.systemUTC());
        }

        RepairJob inspect() {
            inspection = monitor.inspect(reference, targetIndex).block(Duration.ofSeconds(10));
            if (inspection == null || inspection.job() == null) {
                throw new AssertionError("parameterized repair job absent");
            }
            job = inspection.job();
            return job;
        }

        RepairJob repair() {
            if (job == null) inspect();
            job = worker.claimAndRepair(job.jobId()).block(Duration.ofSeconds(30));
            if (job == null) throw new AssertionError("parameterized repair outcome absent");
            return job;
        }

        EcShardReference target() { return shards.get(targetIndex); }

        boolean targetExact() throws IOException {
            Path path = aDelegate.publishedPath(target().artifactId());
            return Files.isRegularFile(path)
                    && Files.size(path) == target().storedLength()
                    && sha256(Files.readAllBytes(path)).equals(target().sha256());
        }

        @Override public void close() {
            shards.forEach(shard -> artifacts(shard.location())
                    .makeAvailable(shard.artifactId()));
        }
    }

    private record SeededReference(
            ObjectReferenceGeneration reference, List<EcShardReference> shards) { }

    static final class FaultingArtifacts implements LocalArtifactPort {
        private final FileLocalArtifactStore delegate;
        private final Set<String> unavailable = java.util.concurrent.ConcurrentHashMap.newKeySet();

        private FaultingArtifacts(FileLocalArtifactStore delegate) { this.delegate = delegate; }
        void makeUnavailable(String artifactId) { unavailable.add(artifactId); }
        void makeAvailable(String artifactId) { unavailable.remove(artifactId); }

        @Override public Source openPublished(String artifactId) throws IOException {
            if (unavailable.contains(artifactId)) throw new NoSuchFileException(artifactId);
            return delegate.openPublished(artifactId);
        }
        @Override public boolean publishedExists(String artifactId) {
            return !unavailable.contains(artifactId) && delegate.publishedExists(artifactId);
        }
        @Override public ArtifactProbe probePublished(
                String artifactId, long length, String sha256) throws IOException {
            if (unavailable.contains(artifactId)) {
                return new ArtifactProbe(ArtifactProbe.Status.MISSING, -1, "");
            }
            return delegate.probePublished(artifactId, length, sha256);
        }
        @Override public Sink beginUnpublished(TransferRequest request) throws IOException {
            return delegate.beginUnpublished(request);
        }
        @Override public RepairSink beginRepair(
                TransferRequest request, RepairToken token) throws IOException {
            RepairSink sink = delegate.beginRepair(request, token);
            return new RepairSink() {
                @Override public void accept(long offset, ByteBuffer bytes) throws IOException {
                    sink.accept(offset, bytes);
                }
                @Override public TransferResult verify() throws IOException { return sink.verify(); }
                @Override public TransferResult publishVerified() throws IOException {
                    TransferResult result = sink.publishVerified();
                    unavailable.remove(request.artifactId());
                    return result;
                }
                @Override public void abort() { sink.abort(); }
                @Override public void close() throws IOException { sink.close(); }
            };
        }
        @Override public IncomingSink beginIncoming(String operationId, String artifactId)
                throws IOException {
            return delegate.beginIncoming(operationId, artifactId);
        }
        @Override public CleanupDeleteResult deleteRetired(
                String artifactId, long length, String sha256, CleanupDeletionToken token)
                throws IOException {
            return delegate.deleteRetired(artifactId, length, sha256, token);
        }
    }
}
