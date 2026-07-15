package com.example.magrathea.cluster.control.ratis.reqcluster031;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.*;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import com.example.magrathea.storageengine.infrastructure.pipeline.FixedEc42ClusterShardReconstructionAdapter;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Real Ratis, filesystem, and grpc-java/mTLS harness for REQ-CLUSTER-031. */
final class ReqCluster031Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "ep10-ec-rebalance-archive";
    static final String KEY = "evidence/2026/rebalance/stripe-0.bin";
    static final String OPERATION = "rebalance-ec-g13-swap-0-1";
    static final Path ROOT = Path.of("target/reqcluster031");

    final FileLocalArtifactStore aStore;
    final FileLocalArtifactStore bStore;
    final FileLocalArtifactStore cStore;
    final GrpcReplicaServer bServer;
    final GrpcReplicaServer cServer;
    final GrpcReplicaClient bClient;
    final GrpcReplicaClient cClient;
    final MembershipSnapshot membership;
    final EcRebalanceMetrics metrics = new EcRebalanceMetrics();
    final AtomicInteger remoteReads = new AtomicInteger();
    final AtomicInteger remoteStages = new AtomicInteger();
    final Scheduler decoder = Schedulers.newBoundedElastic(1, 4, "req-cluster-031-read");
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> controlTls = new LinkedHashMap<>();
    final byte[] logicalObject;
    final List<EcShardReference> originalShards;
    final List<EcShardReference> targetShards;
    final ReplicaReadPort reads;
    final ReplicaTransferPort transfers;
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort control;
    ObjectReferenceGeneration generation13;
    ObjectReferenceGeneration currentBeforePublish;
    ObjectReferenceGeneration outcome;
    EcRebalanceRequest request;
    ClusterEcRebalanceCoordinator coordinator;
    ClusterEcRebalanceCoordinator.PreparedRebalance prepared;
    Throwable failure;

    ReqCluster031Harness() throws Exception {
        deleteRecursively(ROOT);
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        TestCertificateAuthority.Material aMaterial = authority.create("A", A);
        TestCertificateAuthority.Material bMaterial = authority.create("B", B);
        TestCertificateAuthority.Material cMaterial = authority.create("C", C);
        aStore = store("node-a", A);
        bStore = store("node-b", B);
        cStore = store("node-c", C);
        bServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 0),
                dataTls(bMaterial, B, Set.of(A)), bStore, new ReplicaTransferMetrics(),
                Duration.ZERO).start();
        cServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 0),
                dataTls(cMaterial, C, Set.of(A)), cStore, new ReplicaTransferMetrics(),
                Duration.ZERO).start();
        membership = new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", 22801,
                        "127.0.0.1", 22901, "zone-a"),
                new ClusterMember("B", B, "127.0.0.1", 22802,
                        "127.0.0.1", bServer.port(), "zone-b"),
                new ClusterMember("C", C, "127.0.0.1", 22803,
                        "127.0.0.1", cServer.port(), "zone-c")),
                "topology-1", "policy-1");
        Set<NodeIdentity> voters = membership.voterIdentities();
        controlTls.put(A, ratisTls(aMaterial, A, voters));
        controlTls.put(B, ratisTls(bMaterial, B, voters));
        controlTls.put(C, ratisTls(cMaterial, C, voters));
        for (ClusterMember member : membership.voters()) {
            identityRoots.put(member.identity(), ROOT.resolve("control/node-"
                    + member.name().toLowerCase() + "/identity"));
            ratisRoots.put(member.identity(), ROOT.resolve("control/node-"
                    + member.name().toLowerCase() + "/ratis"));
        }
        cluster = new FixedThreeNodeRatisCluster(
                membership, identityRoots, ratisRoots, controlTls, controlTls.get(A));
        cluster.start(List.of(A, B, C)).block(Duration.ofSeconds(15));
        control = cluster.controlPlane();
        ReplicaTlsConfig aTls = dataTls(aMaterial, A, Set.of(B, C));
        bClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", bServer.port()),
                aTls, B);
        cClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", cServer.port()),
                aTls, C);
        reads = (source, transfer, sink) -> {
            remoteReads.incrementAndGet();
            return client(source.identity()).read(transfer, sink);
        };
        transfers = new ReplicaTransferPort() {
            @Override public CompletionStage<TransferResult> stage(
                    TransferRequest transfer, LocalArtifactPort.Source source) {
                remoteStages.incrementAndGet();
                return client(transfer.targetNode()).stage(transfer, source);
            }
            @Override public CompletionStage<TransferResult> stage(
                    ClusterMember target, TransferRequest transfer,
                    LocalArtifactPort.Source source) {
                if (!target.identity().equals(transfer.targetNode())) {
                    throw new IllegalArgumentException("target identity differs");
                }
                return stage(transfer, source);
            }
        };
        logicalObject = fixture();
        originalShards = seedShards(logicalObject);
        targetShards = swappedTargets(originalShards);
        publishGeneration13();
        request = new EcRebalanceRequest(OPERATION, generation13, targetShards);
        wire(EcRebalanceExecutionGate.open(), transfers);
    }

    void wire(EcRebalanceExecutionGate gate, ReplicaTransferPort transferPort) {
        coordinator = new ClusterEcRebalanceCoordinator(A, control, aStore, reads,
                transferPort, new EcRebalancePublicationService(control), gate,
                Duration.ofSeconds(10), metrics);
    }

    void executeSuccess() {
        prepared = coordinator.prepare(request).block(Duration.ofSeconds(30));
        require(prepared != null, "prepared rebalance is absent");
        currentBeforePublish = control.objectReference(BUCKET, KEY)
                .block(Duration.ofSeconds(10));
        outcome = coordinator.publish(prepared).block(Duration.ofSeconds(30));
        require(outcome != null, "rebalance outcome is absent");
    }

    void executeCapacityFailure() {
        ReplicaTransferPort failing = new ReplicaTransferPort() {
            @Override public CompletionStage<TransferResult> stage(
                    TransferRequest transfer, LocalArtifactPort.Source source) {
                if (transfer.targetNode().equals(B)
                        && transfer.artifactId().endsWith("shard-0")) {
                    try { source.close(); } catch (IOException ignored) { }
                    return CompletableFuture.failedFuture(new TransferException(
                            TransferError.IO_FAILURE,
                            "destination capacity unavailable"));
                }
                return transfers.stage(transfer, source);
            }
            @Override public CompletionStage<TransferResult> stage(
                    ClusterMember target, TransferRequest transfer,
                    LocalArtifactPort.Source source) {
                return stage(transfer, source);
            }
        };
        wire(EcRebalanceExecutionGate.open(), failing);
        try {
            coordinator.rebalance(request).block(Duration.ofSeconds(30));
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
    }

    void prepareThenSupersedeAfterExistingCopy() {
        require(prepared != null, "prepared rebalance is absent");
        publishCompetingGeneration14();
        try {
            coordinator.publish(prepared).block(Duration.ofSeconds(20));
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
        outcome = control.objectReference(BUCKET, KEY).block(Duration.ofSeconds(10));
    }

    void commitWithheldThenReplay() {
        AtomicInteger withheld = new AtomicInteger();
        EcRebalanceExecutionGate gate = (checkpoint, proposal) -> {
            if (checkpoint == EcRebalanceExecutionGate.Checkpoint
                    .REFERENCE_COMMITTED_BEFORE_ACKNOWLEDGEMENT
                    && withheld.getAndIncrement() == 0) {
                return reactor.core.publisher.Mono.error(
                        new IllegalStateException("rebalance success response withheld"));
            }
            return reactor.core.publisher.Mono.empty();
        };
        wire(gate, transfers);
        try {
            coordinator.rebalance(request).block(Duration.ofSeconds(30));
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
        ObjectReferenceGeneration committed = control.objectReference(BUCKET, KEY)
                .block(Duration.ofSeconds(10));
        require(committed != null && committed.generation() == 14,
                "rebalance was not committed before response loss");
        int readsBefore = remoteReads.get();
        int stagesBefore = remoteStages.get();
        wire(EcRebalanceExecutionGate.open(), transfers);
        outcome = coordinator.rebalance(request).block(Duration.ofSeconds(20));
        require(remoteReads.get() == readsBefore && remoteStages.get() == stagesBefore,
                "replay repeated shard I/O");
    }

    byte[] readCurrent() {
        ObjectReferenceGeneration current = control.objectReference(BUCKET, KEY)
                .block(Duration.ofSeconds(10));
        ClusterEcObjectReader reader = new ClusterEcObjectReader(A, control, aStore, reads,
                new FixedEc42ClusterShardReconstructionAdapter(decoder),
                Duration.ofSeconds(10), new ClusterEcReadMetrics());
        ClusterEcObjectReader.ReadResult result = reader.read(current)
                .block(Duration.ofSeconds(30));
        return result == null ? null : result.logicalBytes();
    }

    void assertNonExactReplayRejected() {
        List<ReplicaAcknowledgement> acknowledgements = targetShards.stream().map(target ->
                ack(OPERATION, target, true, target.location(), target.storedLength(),
                        target.sha256(), membership.topologyEpoch(),
                        membership.policyEpoch())).toList();
        ClusterObjectMetadata wrongMetadata = new ClusterObjectMetadata(
                "STANDARD", Map.of("replay", "wrong"), Map.of(), "",
                java.time.Instant.EPOCH);
        try {
            control.compareAndRebalanceEc(new EcRebalanceProposal(
                    BUCKET, KEY, 13, OPERATION, logicalObject.length,
                    sha256(logicalObject), membership.topologyEpoch(),
                    membership.policyEpoch(), targetShards, acknowledgements,
                    wrongMetadata)).block(Duration.ofSeconds(10));
            throw new AssertionError("non-exact committed replay was accepted");
        } catch (ControlPlaneException expected) {
            require(expected.code() == ControlPlaneException.Code.STALE_GENERATION,
                    "non-exact replay did not fail closed");
        }
        ObjectReferenceGeneration current = control.objectReference(BUCKET, KEY)
                .block(Duration.ofSeconds(10));
        require(current != null && current.generation() == 14
                        && current.metadata().equals(ClusterObjectMetadata.EMPTY),
                "non-exact replay changed the committed reference");
    }

    void assertInvalidAcknowledgementsRejected() {
        List<ReplicaAcknowledgement> valid = targetShards.stream().map(target ->
                ack(OPERATION, target, true, target.location(), target.storedLength(),
                        target.sha256(), membership.topologyEpoch(),
                        membership.policyEpoch())).toList();
        List<List<ReplicaAcknowledgement>> invalid = new ArrayList<>();
        invalid.add(valid.subList(0, 5));
        invalid.add(replace(valid, 0, ack(OPERATION, targetShards.get(0), true,
                targetShards.get(0).location(), 1, targetShards.get(0).sha256(),
                membership.topologyEpoch(), membership.policyEpoch())));
        invalid.add(replace(valid, 0, ack(OPERATION, targetShards.get(0), true, A,
                targetShards.get(0).storedLength(), targetShards.get(0).sha256(),
                membership.topologyEpoch(), membership.policyEpoch())));
        invalid.add(replace(valid, 0, ack("wrong-operation", targetShards.get(0), true,
                targetShards.get(0).location(), targetShards.get(0).storedLength(),
                targetShards.get(0).sha256(), membership.topologyEpoch(),
                membership.policyEpoch())));
        invalid.add(replace(valid, 0, ack(OPERATION, targetShards.get(0), true,
                targetShards.get(0).location(), targetShards.get(0).storedLength(),
                "0".repeat(64), membership.topologyEpoch(), membership.policyEpoch())));
        invalid.add(replace(valid, 0, ack(OPERATION, targetShards.get(0), true,
                targetShards.get(0).location(), targetShards.get(0).storedLength(),
                targetShards.get(0).sha256(), "stale-topology",
                membership.policyEpoch())));
        invalid.add(replace(valid, 0, ack(OPERATION, targetShards.get(0), false,
                targetShards.get(0).location(), targetShards.get(0).storedLength(),
                targetShards.get(0).sha256(), membership.topologyEpoch(),
                membership.policyEpoch())));
        for (List<ReplicaAcknowledgement> acknowledgements : invalid) {
            try {
                EcRebalancePublicationService.validate(new EcRebalanceProposal(
                        BUCKET, KEY, 13, OPERATION, logicalObject.length,
                        sha256(logicalObject), membership.topologyEpoch(),
                        membership.policyEpoch(), targetShards, acknowledgements,
                        ClusterObjectMetadata.EMPTY));
                throw new AssertionError("invalid rebalance acknowledgement was accepted");
            } catch (ControlPlaneException expected) {
                // Each malformed evidence set must fail before a control command exists.
            }
        }
    }

    EcShardReference original(int index) { return shard(originalShards, index); }
    EcShardReference target(int index) { return shard(targetShards, index); }
    Path path(NodeIdentity node, String artifact) { return store(node).publishedPath(artifact); }

    private void publishGeneration13() {
        control.createBucket(BUCKET).block(Duration.ofSeconds(8));
        for (int generation = 1; generation <= 13; generation++) {
            String operation = "publish-ec-rebalance-generation-" + generation;
            List<ReplicaAcknowledgement> acknowledgements = originalShards.stream()
                    .map(shard -> new ReplicaAcknowledgement(operation,
                            shard.artifactId(), shard.location(), shard.storedLength(),
                            shard.sha256(), membership.topologyEpoch(),
                            membership.policyEpoch(), true)).toList();
            generation13 = control.compareAndPublishEc(new EcPublicationProposal(
                    BUCKET, KEY, generation - 1L, operation, logicalObject.length,
                    sha256(logicalObject), membership.topologyEpoch(),
                    membership.policyEpoch(), originalShards, acknowledgements,
                    ClusterObjectMetadata.EMPTY)).block(Duration.ofSeconds(10));
        }
        require(generation13 != null && generation13.generation() == 13,
                "generation 13 was not committed");
    }

    private void publishCompetingGeneration14() {
        String operation = "competing-generation-14";
        List<ReplicaAcknowledgement> acknowledgements = originalShards.stream()
                .map(shard -> new ReplicaAcknowledgement(operation, shard.artifactId(),
                        shard.location(), shard.storedLength(), shard.sha256(),
                        membership.topologyEpoch(), membership.policyEpoch(), true)).toList();
        ObjectReferenceGeneration competing = control.compareAndPublishEc(
                new EcPublicationProposal(BUCKET, KEY, 13, operation,
                        logicalObject.length, sha256(logicalObject),
                        membership.topologyEpoch(), membership.policyEpoch(),
                        originalShards, acknowledgements, ClusterObjectMetadata.EMPTY))
                .block(Duration.ofSeconds(10));
        require(competing != null && competing.generation() == 14,
                "competing generation was not committed");
    }

    private List<EcShardReference> seedShards(byte[] object) throws IOException {
        byte[][] encoded = encode42(object);
        List<EcShardReference> shards = new ArrayList<>();
        for (int index = 0; index < encoded.length; index++) {
            NodeIdentity location = switch (index) {
                case 0, 3 -> A;
                case 1, 4 -> B;
                case 2, 5 -> C;
                default -> throw new IllegalStateException();
            };
            String artifact = "ec-rebalance-s0-shard-" + index;
            try (LocalArtifactPort.IncomingSink sink = store(location).beginIncoming(
                    "seed-ec-rebalance", artifact)) {
                for (int offset = 0; offset < encoded[index].length; offset += 65_536) {
                    int count = Math.min(65_536, encoded[index].length - offset);
                    sink.accept(ByteBuffer.wrap(encoded[index], offset, count));
                }
                sink.publish();
            }
            shards.add(new EcShardReference(0, index, index >= 4,
                    EcShardReference.STRIPE_BYTES,
                    index < 4 ? EcShardReference.SHARD_BYTES : 0,
                    artifact, EcShardReference.SHARD_BYTES,
                    sha256(encoded[index]), location));
        }
        return List.copyOf(shards);
    }

    private static List<EcShardReference> swappedTargets(List<EcShardReference> original) {
        return original.stream().map(shard -> new EcShardReference(shard.stripeIndex(),
                shard.shardIndex(), shard.parity(), shard.stripeLogicalLength(),
                shard.logicalDataLength(), shard.artifactId(), shard.storedLength(),
                shard.sha256(), switch (shard.shardIndex()) {
                    case 0 -> B;
                    case 1 -> A;
                    default -> shard.location();
                })).sorted().toList();
    }

    private static ReplicaAcknowledgement ack(
            String operation, EcShardReference shard, boolean durable,
            NodeIdentity node, long length, String sha, String topology, String policy) {
        return new ReplicaAcknowledgement(operation, shard.artifactId(), node, length, sha,
                topology, policy, durable);
    }

    private static List<ReplicaAcknowledgement> replace(
            List<ReplicaAcknowledgement> source, int index,
            ReplicaAcknowledgement replacement) {
        List<ReplicaAcknowledgement> copy = new ArrayList<>(source);
        copy.set(index, replacement);
        return List.copyOf(copy);
    }

    private GrpcReplicaClient client(NodeIdentity node) {
        if (node.equals(B)) return bClient;
        if (node.equals(C)) return cClient;
        throw new IllegalArgumentException("no remote client for " + node);
    }

    private FileLocalArtifactStore store(NodeIdentity node) {
        if (node.equals(A)) return aStore;
        if (node.equals(B)) return bStore;
        if (node.equals(C)) return cStore;
        throw new IllegalArgumentException("unknown node");
    }

    private FileLocalArtifactStore store(String node, NodeIdentity identity) throws IOException {
        return new FileLocalArtifactStore(ROOT.resolve(node + "/objects"),
                ROOT.resolve(node + "/temporary"), identity);
    }

    private static EcShardReference shard(List<EcShardReference> shards, int index) {
        return shards.stream().filter(shard -> shard.shardIndex() == index)
                .findFirst().orElseThrow();
    }

    private static byte[] fixture() {
        byte[] object = new byte[Math.toIntExact(EcShardReference.STRIPE_BYTES)];
        for (int offset = 0; offset < object.length; offset++) {
            object[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        return object;
    }

    private static byte[][] encode42(byte[] object) {
        int shardBytes = Math.toIntExact(EcShardReference.SHARD_BYTES);
        byte[][] shards = new byte[6][shardBytes];
        for (int data = 0; data < 4; data++) {
            System.arraycopy(object, data * shardBytes, shards[data], 0, shardBytes);
        }
        for (int offset = 0; offset < shardBytes; offset++) {
            int p0 = 0;
            int p1 = 0;
            for (int data = 0; data < 4; data++) {
                int value = shards[data][offset] & 0xff;
                p0 ^= value;
                p1 ^= multiply(value, data + 1);
            }
            shards[4][offset] = (byte) p0;
            shards[5][offset] = (byte) p1;
        }
        return shards;
    }

    private static int multiply(int left, int right) {
        int result = 0;
        int a = left;
        int b = right;
        while (b != 0) {
            if ((b & 1) != 0) result ^= a;
            boolean high = (a & 0x80) != 0;
            a = (a << 1) & 0xff;
            if (high) a ^= 0x1d;
            b >>>= 1;
        }
        return result;
    }

    static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static Throwable rootCause(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return current;
    }

    private static ReplicaTlsConfig dataTls(
            TestCertificateAuthority.Material material,
            NodeIdentity node, Set<NodeIdentity> peers) {
        return new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(),
                node, peers);
    }

    private static RatisTlsConfig ratisTls(
            TestCertificateAuthority.Material material,
            NodeIdentity node, Set<NodeIdentity> voters) {
        return new RatisTlsConfig(material.certificate(), material.key(), material.ca(),
                node, voters);
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    @Override public void close() {
        if (cluster != null) cluster.close();
        if (bClient != null) bClient.close();
        if (cClient != null) cClient.close();
        bServer.close();
        cServer.close();
        decoder.dispose();
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(entry);
            }
        }
    }
}
