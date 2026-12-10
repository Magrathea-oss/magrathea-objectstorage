package com.example.magrathea.cluster.control.ratis.reqcluster032;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

/** Real Ratis and filesystem harness for consensus-fenced EC cleanup. */
final class ReqCluster032Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "ep10-ec-cleanup-archive";
    static final String KEY = "evidence/2026/cleanup/stripe-0.bin";
    static final String REBALANCE = "rebalance-ec-g13-swap-0-1";
    private static final Path ROOT_BASE = Path.of("target/reqcluster032");
    static final Instant BASE = Instant.parse("2026-07-15T10:00:00Z");

    private final Path root;
    final FileLocalArtifactStore aStore;
    final FileLocalArtifactStore bStore;
    final FileLocalArtifactStore cStore;
    final MembershipSnapshot membership;
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> tls = new LinkedHashMap<>();
    final List<EcShardReference> original;
    final List<EcShardReference> currentShards;
    final EcArtifactRetirement retireA0;
    final EcArtifactRetirement retireB1;
    final EcCleanupMetrics aMetrics = new EcCleanupMetrics();
    final EcCleanupMetrics bMetrics = new EcCleanupMetrics();
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort control;
    ObjectReferenceGeneration generation14;
    Clock clock = Clock.fixed(BASE, ZoneOffset.UTC);
    ClusterEcCleanupWorker workerA;
    ClusterEcCleanupWorker workerB;
    Throwable failure;
    EcCleanupJob jobA;
    EcCleanupJob jobB;
    long aDeletesBeforeRestart;

    ReqCluster032Harness() throws Exception {
        root = ROOT_BASE.resolve("scenario-" + UUID.randomUUID());
        Files.createDirectories(root);
        TestCertificateAuthority authority = new TestCertificateAuthority(root.resolve("pki"));
        TestCertificateAuthority.Material am = authority.create("A", A);
        TestCertificateAuthority.Material bm = authority.create("B", B);
        TestCertificateAuthority.Material cm = authority.create("C", C);
        aStore = store("node-a", A); bStore = store("node-b", B); cStore = store("node-c", C);
        int aPort = freePort(), bPort = freePort(), cPort = freePort();
        membership = new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", aPort, "127.0.0.1", freePort(), "zone-a"),
                new ClusterMember("B", B, "127.0.0.1", bPort, "127.0.0.1", freePort(), "zone-b"),
                new ClusterMember("C", C, "127.0.0.1", cPort, "127.0.0.1", freePort(), "zone-c")),
                "topology-1", "policy-1");
        Set<NodeIdentity> voters = membership.voterIdentities();
        tls.put(A, ratisTls(am, A, voters)); tls.put(B, ratisTls(bm, B, voters));
        tls.put(C, ratisTls(cm, C, voters));
        for (ClusterMember member : membership.voters()) {
            identityRoots.put(member.identity(), root.resolve("control/node-"
                    + member.name().toLowerCase() + "/identity"));
            ratisRoots.put(member.identity(), root.resolve("control/node-"
                    + member.name().toLowerCase() + "/ratis"));
        }
        startCluster();
        byte[][] shardBytes = encodedFixture();
        original = seedOriginal(shardBytes);
        currentShards = swapAndCopy(shardBytes, original);
        publishThroughGeneration14();
        retireA0 = retirement(original(0));
        retireB1 = retirement(original(1));
        wireWorkers(EcCleanupExecutionGate.open(), "session-a-1", "session-b-1");
    }

    void retireAndCleanBoth() {
        jobA = workerA.retire(retireA0).block(Duration.ofSeconds(10));
        jobB = workerB.retire(retireB1).block(Duration.ofSeconds(10));
        jobA = workerA.execute(jobA).block(Duration.ofSeconds(10));
        jobB = workerB.execute(jobB).block(Duration.ofSeconds(10));
    }

    void evaluateInvalidAndConflict() throws IOException {
        ClusterEcCleanupWorker beforeRetention = new ClusterEcCleanupWorker(A,
                "session-before-retention", control, aStore, EcCleanupExecutionGate.open(),
                new EcCleanupMetrics(), Clock.fixed(BASE.minus(Duration.ofMinutes(6)),
                        ZoneOffset.UTC), Duration.ofSeconds(10));
        try {
            beforeRetention.retire(retireA0).block(Duration.ofSeconds(10));
            throw new AssertionError("retirement before retention succeeded");
        } catch (RuntimeException expected) {
            Throwable root = rootCause(expected);
            require(root instanceof ControlPlaneException exception
                            && exception.code()
                            == ControlPlaneException.Code.RETENTION_NOT_ELAPSED,
                    "retention rejection differs: " + root);
        }
        EcArtifactRetirement currentLocation = new EcArtifactRetirement(BUCKET, KEY, 14,
                REBALANCE, current(0), membership.topologyEpoch(), membership.policyEpoch());
        assertRejected(currentLocation, ControlPlaneException.Code.REACHABLE_ARTIFACT);
        EcArtifactRetirement staleGeneration = new EcArtifactRetirement(BUCKET, KEY, 13,
                REBALANCE, original(0), membership.topologyEpoch(), membership.policyEpoch());
        assertRejected(staleGeneration, ControlPlaneException.Code.STALE_GENERATION);
        EcArtifactRetirement staleEpoch = new EcArtifactRetirement(BUCKET, KEY, 14,
                REBALANCE, original(0), "stale-topology", membership.policyEpoch());
        assertRejected(staleEpoch, ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH);
        jobA = workerA.retire(retireA0).block(Duration.ofSeconds(10));
        Files.write(aStore.publishedPath(original(0).artifactId()), new byte[]{1, 2, 3},
                StandardOpenOption.TRUNCATE_EXISTING);
        jobA = workerA.execute(jobA).block(Duration.ofSeconds(10));
    }

    void deleteThenCrashBeforeCompletion() {
        jobA = workerA.retire(retireA0).block(Duration.ofSeconds(10));
        AtomicBoolean interrupted = new AtomicBoolean();
        EcCleanupExecutionGate gate = (checkpoint, job) -> {
            if (checkpoint == EcCleanupExecutionGate.Checkpoint.DELETE_DURABLE_BEFORE_COMPLETION
                    && interrupted.compareAndSet(false, true)) {
                return Mono.error(new IllegalStateException("cleanup completion response lost"));
            }
            return Mono.empty();
        };
        wireWorkers(gate, "session-a-crashed", "session-b-unused");
        try { workerA.execute(jobA).block(Duration.ofSeconds(10)); }
        catch (RuntimeException expected) { failure = rootCause(expected); }
        jobA = control.ecCleanupJob(retireA0.retirementId()).block(Duration.ofSeconds(10));
    }

    void restartWorkerAndCompleteMissing() {
        wireWorkers(EcCleanupExecutionGate.open(), "session-a-restarted", "session-b-unused-2");
        jobA = workerA.execute(jobA).block(Duration.ofSeconds(10));
        try {
            control.completeEcCleanup(new EcCleanupCommands.Complete(
                    "stale-complete", retireA0.retirementId(),
                    retireA0.retirementId().value() + "-delete-999", BASE.plusSeconds(1),
                    "stale")).block(Duration.ofSeconds(10));
            throw new AssertionError("stale cleanup token succeeded");
        } catch (RuntimeException expected) { failure = rootCause(expected); }
    }

    void prepareSnapshotStates() {
        jobA = workerA.retire(retireA0).block(Duration.ofSeconds(10));
        jobA = workerA.execute(jobA).block(Duration.ofSeconds(10));
        jobB = workerB.retire(retireB1).block(Duration.ofSeconds(10));
        EcCleanupExecutionGate gate = (checkpoint, job) -> checkpoint
                == EcCleanupExecutionGate.Checkpoint.DELETION_AUTHORIZED_BEFORE_DELETE
                ? Mono.error(new IllegalStateException("stop after authorization")) : Mono.empty();
        wireWorkers(EcCleanupExecutionGate.open(), "session-a-snapshot", "session-b-snapshot");
        ClusterEcCleanupWorker interruptedB = new ClusterEcCleanupWorker(B, "session-b-snapshot",
                control, bStore, gate, bMetrics, clock, Duration.ofSeconds(10));
        try { interruptedB.execute(jobB).block(Duration.ofSeconds(10)); }
        catch (RuntimeException expected) { failure = rootCause(expected); }
        jobB = control.ecCleanupJob(retireB1.retirementId()).block(Duration.ofSeconds(10));
        aDeletesBeforeRestart = aMetrics.status().deletes();
    }

    void snapshotAndRestart() {
        for (NodeIdentity node : List.of(A, B, C)) cluster.snapshot(node);
        cluster.close();
        startCluster();
        jobA = control.ecCleanupJob(retireA0.retirementId()).block(Duration.ofSeconds(10));
        jobB = control.ecCleanupJob(retireB1.retirementId()).block(Duration.ofSeconds(10));
        wireWorkers(EcCleanupExecutionGate.open(), "session-a-after-snapshot",
                "session-b-after-snapshot");
    }

    void resumeAuthorized() {
        jobB = workerB.execute(jobB).block(Duration.ofSeconds(10));
    }

    void assertPublicationFences() {
        String operation = "forbidden-republish";
        List<ReplicaAcknowledgement> acknowledgements = original.stream().map(shard ->
                new ReplicaAcknowledgement(operation, shard.artifactId(), shard.location(),
                        shard.storedLength(), shard.sha256(), membership.topologyEpoch(),
                        membership.policyEpoch(), true)).toList();
        try {
            control.compareAndPublishEc(new EcPublicationProposal(BUCKET, KEY, 14, operation,
                    EcShardReference.STRIPE_BYTES, sha256(fixture()),
                    membership.topologyEpoch(), membership.policyEpoch(), original,
                    acknowledgements, metadata())).block(Duration.ofSeconds(10));
            throw new AssertionError("retired initial placement was republished");
        } catch (RuntimeException expected) {
            require(rootCause(expected) instanceof ControlPlaneException exception
                    && exception.code() == ControlPlaneException.Code.REACHABLE_ARTIFACT,
                    "retired publication was not fenced");
        }
        try {
            List<ReplicaAcknowledgement> targetAcks = original.stream().map(shard ->
                    new ReplicaAcknowledgement("forbidden-rebalance-back", shard.artifactId(),
                            shard.location(), shard.storedLength(), shard.sha256(),
                            membership.topologyEpoch(), membership.policyEpoch(), true)).toList();
            control.compareAndRebalanceEc(new EcRebalanceProposal(BUCKET, KEY, 14,
                    "forbidden-rebalance-back", EcShardReference.STRIPE_BYTES,
                    sha256(fixture()), membership.topologyEpoch(), membership.policyEpoch(),
                    original, targetAcks, metadata())).block(Duration.ofSeconds(10));
            throw new AssertionError("retired placement was rebalanced back");
        } catch (RuntimeException expected) {
            require(rootCause(expected) instanceof ControlPlaneException exception
                    && exception.code() == ControlPlaneException.Code.REACHABLE_ARTIFACT,
                    "retired rebalance was not fenced");
        }
    }

    boolean currentReadable() {
        ObjectReferenceGeneration current = control.objectReference(BUCKET, KEY)
                .block(Duration.ofSeconds(10));
        return current != null && current.equals(generation14)
                && current.ecShards().stream().allMatch(shard -> {
                    try {
                        return store(shard.location()).probePublished(shard.artifactId(),
                                shard.storedLength(), shard.sha256()).exact();
                    } catch (IOException failure) { return false; }
                });
    }

    Path oldPath(EcArtifactRetirement retirement) {
        return store(retirement.retiredShard().location())
                .publishedPath(retirement.retiredShard().artifactId());
    }

    private void assertRejected(EcArtifactRetirement retirement,
                                ControlPlaneException.Code expectedCode) {
        try {
            worker(retirement.retiredShard().location()).retire(retirement)
                    .block(Duration.ofSeconds(10));
            throw new AssertionError("invalid retirement succeeded");
        } catch (RuntimeException expected) {
            Throwable root = rootCause(expected);
            require(root instanceof ControlPlaneException exception
                            && exception.code() == expectedCode,
                    "retirement rejection differs: " + root);
        }
    }

    private void startCluster() {
        cluster = new FixedThreeNodeRatisCluster(membership, identityRoots, ratisRoots,
                tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(Duration.ofSeconds(15));
        control = cluster.controlPlane();
    }

    private void wireWorkers(EcCleanupExecutionGate gate, String aSession, String bSession) {
        workerA = new ClusterEcCleanupWorker(A, aSession, control, aStore, gate,
                aMetrics, clock, Duration.ofSeconds(10));
        workerB = new ClusterEcCleanupWorker(B, bSession, control, bStore, gate,
                bMetrics, clock, Duration.ofSeconds(10));
    }

    private ClusterEcCleanupWorker worker(NodeIdentity target) {
        if (target.equals(A)) return workerA;
        if (target.equals(B)) return workerB;
        throw new IllegalArgumentException("no cleanup worker for target");
    }

    private void publishThroughGeneration14() {
        control.createBucket(BUCKET).block(Duration.ofSeconds(10));
        ObjectReferenceGeneration current = null;
        for (int generation = 1; generation <= 13; generation++) {
            String operation = "seed-cleanup-generation-" + generation;
            current = control.compareAndPublishEc(new EcPublicationProposal(BUCKET, KEY,
                    generation - 1L, operation, EcShardReference.STRIPE_BYTES,
                    sha256(fixture()), membership.topologyEpoch(), membership.policyEpoch(),
                    original, acknowledgements(operation, original), metadata()))
                    .block(Duration.ofSeconds(10));
        }
        generation14 = control.compareAndRebalanceEc(new EcRebalanceProposal(BUCKET, KEY,
                13, REBALANCE, EcShardReference.STRIPE_BYTES, sha256(fixture()),
                membership.topologyEpoch(), membership.policyEpoch(), currentShards,
                acknowledgements(REBALANCE, currentShards), metadata()))
                .block(Duration.ofSeconds(10));
        require(current != null && current.generation() == 13
                        && generation14 != null && generation14.generation() == 14,
                "cleanup reference setup failed");
    }

    private List<ReplicaAcknowledgement> acknowledgements(
            String operation, List<EcShardReference> shards) {
        return shards.stream().map(shard -> new ReplicaAcknowledgement(operation,
                shard.artifactId(), shard.location(), shard.storedLength(), shard.sha256(),
                membership.topologyEpoch(), membership.policyEpoch(), true)).toList();
    }

    private List<EcShardReference> seedOriginal(byte[][] bytes) throws IOException {
        List<EcShardReference> shards = new ArrayList<>();
        for (int index = 0; index < 6; index++) {
            NodeIdentity location = switch (index) {
                case 0, 3 -> A; case 1, 4 -> B; default -> C;
            };
            String artifact = "ec-cleanup-s0-shard-" + index;
            publish(store(location), "seed", artifact, bytes[index]);
            shards.add(reference(index, artifact, bytes[index], location));
        }
        return List.copyOf(shards);
    }

    private List<EcShardReference> swapAndCopy(
            byte[][] bytes, List<EcShardReference> source) throws IOException {
        publish(bStore, "rebalance", source.get(0).artifactId(), bytes[0]);
        publish(aStore, "rebalance", source.get(1).artifactId(), bytes[1]);
        return source.stream().map(shard -> reference(shard.shardIndex(), shard.artifactId(),
                bytes[shard.shardIndex()], switch (shard.shardIndex()) {
                    case 0 -> B; case 1 -> A; default -> shard.location();
                })).sorted().toList();
    }

    private EcArtifactRetirement retirement(EcShardReference retired) {
        return new EcArtifactRetirement(BUCKET, KEY, 14, REBALANCE, retired,
                membership.topologyEpoch(), membership.policyEpoch());
    }

    private ClusterObjectMetadata metadata() {
        return new ClusterObjectMetadata("STANDARD", Map.of(), Map.of(),
                "6571ec0aad63dcd09f50e76da3cb20cd", BASE.minus(Duration.ofMinutes(10)));
    }

    EcShardReference original(int index) { return original.get(index); }
    EcShardReference current(int index) { return currentShards.get(index); }

    private static EcShardReference reference(
            int index, String artifact, byte[] bytes, NodeIdentity location) {
        return new EcShardReference(0, index, index >= 4, EcShardReference.STRIPE_BYTES,
                index < 4 ? EcShardReference.SHARD_BYTES : 0, artifact,
                EcShardReference.SHARD_BYTES, sha256(bytes), location);
    }

    private static void publish(FileLocalArtifactStore store, String operation,
                                String artifact, byte[] bytes) throws IOException {
        try (LocalArtifactPort.IncomingSink sink = store.beginIncoming(operation, artifact)) {
            for (int offset = 0; offset < bytes.length; offset += 65_536) {
                int count = Math.min(65_536, bytes.length - offset);
                sink.accept(ByteBuffer.wrap(bytes, offset, count));
            }
            sink.publish();
        }
    }

    private FileLocalArtifactStore store(NodeIdentity node) {
        if (node.equals(A)) return aStore;
        if (node.equals(B)) return bStore;
        if (node.equals(C)) return cStore;
        throw new IllegalArgumentException("unknown node");
    }

    private FileLocalArtifactStore store(String name, NodeIdentity node) throws IOException {
        return new FileLocalArtifactStore(root.resolve(name + "/objects"),
                root.resolve(name + "/temporary"), node);
    }

    private static RatisTlsConfig ratisTls(TestCertificateAuthority.Material material,
                                           NodeIdentity node, Set<NodeIdentity> peers) {
        return new RatisTlsConfig(material.certificate(), material.key(),
                material.ca(), node, peers);
    }

    private static byte[][] encodedFixture() { return encode42(fixture()); }
    private static byte[] fixture() {
        byte[] value = new byte[Math.toIntExact(EcShardReference.STRIPE_BYTES)];
        for (int i = 0; i < value.length; i++) value[i] = (byte) ((i * 31L + 17L) & 0xff);
        return value;
    }

    private static byte[][] encode42(byte[] object) {
        int size = Math.toIntExact(EcShardReference.SHARD_BYTES);
        byte[][] shards = new byte[6][size];
        for (int i = 0; i < 4; i++) System.arraycopy(object, i * size, shards[i], 0, size);
        for (int offset = 0; offset < size; offset++) {
            int p0 = 0, p1 = 0;
            for (int data = 0; data < 4; data++) {
                int value = shards[data][offset] & 0xff;
                p0 ^= value; p1 ^= multiply(value, data + 1);
            }
            shards[4][offset] = (byte) p0; shards[5][offset] = (byte) p1;
        }
        return shards;
    }

    private static int multiply(int left, int right) {
        int result = 0, a = left, b = right;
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
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (Exception impossible) { throw new IllegalStateException(impossible); }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) { return socket.getLocalPort(); }
    }

    static Throwable rootCause(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null && current.getCause() != current) current = current.getCause();
        return current;
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try { Files.deleteIfExists(path); } catch (IOException failure) {
                    throw new IllegalStateException(failure);
                }
            });
        }
    }

    @Override public void close() {
        if (cluster != null) cluster.close();
    }
}
