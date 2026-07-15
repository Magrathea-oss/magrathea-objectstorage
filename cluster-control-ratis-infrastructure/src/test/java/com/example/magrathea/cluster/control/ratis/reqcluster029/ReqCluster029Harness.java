package com.example.magrathea.cluster.control.ratis.reqcluster029;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.*;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import com.example.magrathea.storageengine.infrastructure.pipeline.FixedEc42ClusterShardReconstructionAdapter;
import com.example.magrathea.storageengine.fault.application.*;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/** Real Ratis, grpc-java/mTLS, and filesystem harness for REQ-CLUSTER-029. */
final class ReqCluster029Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "ep10-ec-healing-archive";
    static final String KEY = "evidence/2026/healing/stripe-0.bin";
    static final Path ROOT = Path.of("target/reqcluster029");

    final FileLocalArtifactStore aStore;
    final FileLocalArtifactStore bStore;
    final FileLocalArtifactStore cStore;
    final GrpcReplicaServer bServer;
    final GrpcReplicaServer cServer;
    final GrpcReplicaClient bClient;
    final GrpcReplicaClient cClient;
    final ClusterEcShardHealingMetrics metrics = new ClusterEcShardHealingMetrics();
    final AtomicInteger remoteReads = new AtomicInteger();
    final Scheduler decoderScheduler = Schedulers.newBoundedElastic(1, 4, "req-cluster-029");
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> controlTls = new LinkedHashMap<>();
    final List<CommittedEcShardFaultAdapter> faultAdapters = new ArrayList<>();
    final MembershipSnapshot membership;
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort control;
    ClusterEcShardMonitor monitor;
    ClusterEcShardRepairWorker worker;
    ObjectReferenceGeneration reference;
    ClusterEcShardMonitor.Inspection inspection;
    RepairJob outcome;

    ReqCluster029Harness() throws Exception {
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
                new ClusterMember("A", A, "127.0.0.1", 21801,
                        "127.0.0.1", 21901, "zone-a"),
                new ClusterMember("B", B, "127.0.0.1", 21802,
                        "127.0.0.1", bServer.port(), "zone-b"),
                new ClusterMember("C", C, "127.0.0.1", 21803,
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
        startControl();
        ReplicaTlsConfig aTls = dataTls(aMaterial, A, Set.of(B, C));
        bClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", bServer.port()),
                aTls, B);
        cClient = new GrpcReplicaClient(new InetSocketAddress("127.0.0.1", cServer.port()),
                aTls, C);
        wireWorkers(RepairExecutionGate.open(), Clock.systemUTC());
        publishGenerationNine();
    }

    void makeTargetUnavailable() throws IOException {
        applyUnavailableFaults(List.of(0), FaultBlastRadius.RECOVERABLE);
    }

    void makeThreeUnavailable() throws IOException {
        applyUnavailableFaults(List.of(0, 1, 2), FaultBlastRadius.EXPECT_BLOCKED);
    }

    RepairJob inspectTarget() {
        inspection = monitor.inspect(reference, 0).block(Duration.ofSeconds(10));
        if (inspection == null || inspection.job() == null) throw new AssertionError("repair job absent");
        return inspection.job();
    }

    RepairJob repairTarget() {
        if (inspection == null) inspectTarget();
        outcome = worker.claimAndRepair(inspection.job().jobId()).block(Duration.ofSeconds(30));
        if (outcome == null) throw new AssertionError("repair outcome absent");
        return outcome;
    }

    void restartControl() throws Exception {
        RepairJobId jobId = inspection.job().jobId();
        cluster.close();
        Thread.sleep(250);
        startControl();
        wireWorkers(RepairExecutionGate.open(), Clock.systemUTC());
        RepairJob restored = control.repairJob(jobId).block(Duration.ofSeconds(10));
        if (restored == null) throw new AssertionError("snapshot/log recovery lost repair job");
        outcome = restored;
    }

    EcShardReference shard(int index) {
        return reference.ecShards().stream().filter(value -> value.shardIndex() == index)
                .findFirst().orElseThrow();
    }

    void restoreFaultState() {
        List<CommittedEcShardFaultAdapter> adapters = List.copyOf(faultAdapters);
        faultAdapters.clear();
        adapters.forEach(CommittedEcShardFaultAdapter::close);
    }

    private void applyUnavailableFaults(
            List<Integer> shardIndexes, FaultBlastRadius blastRadius) throws IOException {
        String planId = "req-cluster-029-" + blastRadius.name().toLowerCase(Locale.ROOT);
        String operation = "req-cluster-029-committed-shard-fault";
        List<CommittedEcShardTarget> targets = shardIndexes.stream().map(this::faultTarget).toList();
        List<FaultRule> rules = new ArrayList<>();
        for (int index = 0; index < targets.size(); index++) {
            rules.add(FaultRule.unavailable(planId + "-rule-" + index, operation,
                    targets.get(index)));
        }
        FaultPlan plan = FaultPlan.create(planId, blastRadius, false, 16, 32, rules);
        Map<String, String> hashes = Map.of(A.toString(), plan.canonicalHash(),
                B.toString(), plan.canonicalHash(), C.toString(), plan.canonicalHash());
        StorageFaultInjectionPort port = FaultInjectionActivation.compose(
                Set.of(FaultInjectionActivation.PROFILE), true, plan, hashes);
        for (int index = 0; index < targets.size(); index++) {
            CommittedEcShardTarget target = targets.get(index);
            NodeIdentity node = NodeIdentity.parse(target.nodeId());
            CommittedEcShardFaultAdapter adapter = new CommittedEcShardFaultAdapter(
                    port, store(node), node, ROOT.resolve("fault-state/quarantine"));
            faultAdapters.add(adapter);
            FaultEvent event = new FaultEvent(planId + "-event-" + index, operation,
                    FaultSemanticPoint.AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE,
                    target);
            CommittedEcShardFaultAdapter.ActionResult result = adapter.apply(reference, event)
                    .toCompletableFuture().join();
            if (result.outcomeCode() != FaultOutcomeCode.APPLIED) {
                throw new AssertionError("committed-shard fault was not applied");
            }
        }
    }

    private CommittedEcShardTarget faultTarget(int shardIndex) {
        EcShardReference target = shard(shardIndex);
        return new CommittedEcShardTarget(reference.operationId(), reference.generation(),
                target.stripeIndex(), target.shardIndex(), target.artifactId(),
                target.location().toString(), target.storedLength(), target.sha256());
    }

    private void startControl() {
        cluster = new FixedThreeNodeRatisCluster(
                membership, identityRoots, ratisRoots, controlTls, controlTls.get(A));
        cluster.start(List.of(A, B, C)).block(Duration.ofSeconds(15));
        control = cluster.controlPlane();
    }

    void wireWorkers(RepairExecutionGate gate, Clock workerClock) {
        ReplicaReadPort reads = (source, request, sink) -> {
            remoteReads.incrementAndGet();
            return (source.identity().equals(B) ? bClient : cClient).read(request, sink);
        };
        monitor = new ClusterEcShardMonitor(A, control, aStore, metrics, workerClock);
        worker = new ClusterEcShardRepairWorker(A, "req-cluster-029-session", control,
                aStore, reads,
                new FixedEc42ClusterShardReconstructionAdapter(decoderScheduler),
                Duration.ofSeconds(10), gate, metrics, workerClock);
    }

    private void publishGenerationNine() throws Exception {
        byte[] object = new byte[Math.toIntExact(EcShardReference.STRIPE_BYTES)];
        for (int offset = 0; offset < object.length; offset++) {
            object[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        byte[][] encoded = encode42(object);
        List<EcShardReference> shards = new ArrayList<>();
        for (int index = 0; index < encoded.length; index++) {
            NodeIdentity location = switch (index) {
                case 0, 3 -> A;
                case 1, 4 -> B;
                case 2, 5 -> C;
                default -> throw new IllegalStateException();
            };
            String artifact = "ec-healing-s0-shard-" + index;
            FileLocalArtifactStore target = store(location);
            LocalArtifactPort.IncomingSink sink = target.beginIncoming(
                    "seed-ec-healing", artifact);
            for (int offset = 0; offset < encoded[index].length; offset += 65_536) {
                int count = Math.min(65_536, encoded[index].length - offset);
                sink.accept(ByteBuffer.wrap(encoded[index], offset, count));
            }
            sink.publish();
            sink.close();
            shards.add(new EcShardReference(0, index, index >= 4,
                    EcShardReference.STRIPE_BYTES,
                    index < 4 ? EcShardReference.SHARD_BYTES : 0,
                    artifact, EcShardReference.SHARD_BYTES, sha256(encoded[index]), location));
        }
        control.createBucket(BUCKET).block(Duration.ofSeconds(8));
        String objectSha = sha256(object);
        for (int generation = 1; generation <= 9; generation++) {
            String operation = "publish-ec-healing-generation-" + generation;
            List<ReplicaAcknowledgement> acknowledgements = shards.stream().map(shard ->
                    new ReplicaAcknowledgement(operation, shard.artifactId(), shard.location(),
                            shard.storedLength(), shard.sha256(), membership.topologyEpoch(),
                            membership.policyEpoch(), true)).toList();
            EcPublicationProposal proposal = new EcPublicationProposal(BUCKET, KEY,
                    generation - 1L, operation, object.length, objectSha,
                    membership.topologyEpoch(), membership.policyEpoch(), shards,
                    acknowledgements, ClusterObjectMetadata.EMPTY);
            reference = control.compareAndPublishEc(proposal).block(Duration.ofSeconds(10));
        }
        if (reference == null || reference.generation() != 9) {
            throw new AssertionError("generation 9 was not committed");
        }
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

    private static ReplicaTlsConfig dataTls(
            TestCertificateAuthority.Material material,
            NodeIdentity node, Set<NodeIdentity> peers) {
        return new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(), node, peers);
    }

    private static RatisTlsConfig ratisTls(
            TestCertificateAuthority.Material material,
            NodeIdentity node, Set<NodeIdentity> voters) {
        return new RatisTlsConfig(material.certificate(), material.key(), material.ca(), node, voters);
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
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    @Override public void close() {
        restoreFaultState();
        if (cluster != null) cluster.close();
        if (bClient != null) bClient.close();
        if (cClient != null) cClient.close();
        bServer.close();
        cServer.close();
        decoderScheduler.dispose();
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
