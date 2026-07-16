package com.example.magrathea.cluster.control.ratis.reqcluster037;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.*;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import com.example.magrathea.storageengine.infrastructure.pipeline.GaloisField256Codec;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** Real filesystem, grpc-java/mTLS, codec, and three-voter Ratis harness for REQ-CLUSTER-037. */
final class ReqCluster037Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "ep10-ec-rebalance-archive";
    static final String KEY = "evidence/2026/ec/rebalance-parameterized-3-plus-4.bin";
    static final String OPERATION = "rebalance-parameterized-ec34-g21-swap-0-1";
    static final String TOPOLOGY = "topology-34";
    static final String POLICY = "policy-34";
    static final String OBJECT_SHA = "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3";
    static final String SHARD_SHA = "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc";
    static final String ETAG = "2b3b5747f773869f340a72bf78648286";
    static final long SHARD_BYTES = 1_048_576L;
    static final Path ROOT = Path.of("target/reqcluster037");
    static final Path OBJECT_ROOT = Path.of("target/ep10/three-node");
    static final Path PKI_ROOT = Path.of("target/ep10/pki");
    static final Path FIXTURE = Path.of(
            "target/test-fixtures/ep10/ec-rebalance-parameterized-one-stripe-3m.bin");
    static final ClusterEcGeometry GEOMETRY = ClusterEcGeometry.of(3, 4);

    final FileLocalArtifactStore aStore;
    final FileLocalArtifactStore bStore;
    final FileLocalArtifactStore cStore;
    final GrpcReplicaServer bServer;
    final GrpcReplicaServer cServer;
    final GrpcReplicaClient bClient;
    final GrpcReplicaClient cClient;
    final MembershipSnapshot membership;
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> controlTls = new LinkedHashMap<>();
    final AtomicInteger remoteReads = new AtomicInteger();
    final AtomicInteger remoteStages = new AtomicInteger();
    final ReplicaReadPort reads;
    final ReplicaTransferPort transfers;
    final byte[] logicalObject;
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort control;
    Seed success;
    Seed failureSeed;
    Seed fenceSeed;
    Seed replaySeed;
    ClusterEcRebalanceCoordinator.PreparedRebalance prepared;
    ObjectReferenceGeneration outcome;
    ObjectReferenceGeneration beforeRestart;
    Throwable failure;
    EcRebalanceMetrics metrics;
    int readsBeforeReplay;
    int stagesBeforeReplay;
    int commandType;
    int commandVersion;
    boolean schema4;
    boolean historicalSchemasReadable;
    boolean fixedBytesPreserved;
    Path fixedCodecRoot;

    ReqCluster037Harness() throws Exception {
        deleteRecursively(ROOT);
        deleteRecursively(OBJECT_ROOT);
        deleteRecursively(PKI_ROOT);
        Files.deleteIfExists(FIXTURE);
        Files.createDirectories(FIXTURE.getParent());
        logicalObject = fixture();
        Files.write(FIXTURE, logicalObject, StandardOpenOption.CREATE_NEW);
        require(logicalObject.length == 3 * SHARD_BYTES
                        && sha256(logicalObject).equals(OBJECT_SHA)
                        && md5(logicalObject).equals(ETAG),
                "deterministic logical fixture differs");

        TestCertificateAuthority authority = new TestCertificateAuthority(PKI_ROOT);
        TestCertificateAuthority.Material aMaterial = authority.create("A", A);
        TestCertificateAuthority.Material bMaterial = authority.create("B", B);
        TestCertificateAuthority.Material cMaterial = authority.create("C", C);
        aStore = store("node-a", A);
        bStore = store("node-b", B);
        cStore = store("node-c", C);
        bServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 19902),
                dataTls(bMaterial, B, Set.of(A)), bStore, new ReplicaTransferMetrics(),
                Duration.ZERO).start();
        cServer = new GrpcReplicaServer(new InetSocketAddress("127.0.0.1", 0),
                dataTls(cMaterial, C, Set.of(A)), cStore, new ReplicaTransferMetrics(),
                Duration.ZERO).start();
        List<Integer> controlPorts = freePorts(3);
        membership = new MembershipSnapshot(List.of(
                member("A", A, controlPorts.get(0), 19901, "zone-a"),
                member("B", B, controlPorts.get(1), bServer.port(), "zone-b"),
                member("C", C, controlPorts.get(2), cServer.port(), "zone-c")),
                TOPOLOGY, POLICY);
        Set<NodeIdentity> voters = membership.voterIdentities();
        Map<NodeIdentity, TestCertificateAuthority.Material> materials = Map.of(
                A, aMaterial, B, bMaterial, C, cMaterial);
        for (ClusterMember member : membership.voters()) {
            NodeIdentity id = member.identity();
            TestCertificateAuthority.Material material = materials.get(id);
            controlTls.put(id, ratisTls(material, id, voters));
            identityRoots.put(id, ROOT.resolve("control/" + member.name() + "/identity"));
            ratisRoots.put(id, ROOT.resolve("control/" + member.name() + "/ratis"));
        }
        startControl(List.of(A, B, C));
        control.createBucket(BUCKET).block(Duration.ofSeconds(10));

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
                    TransferRequest request, LocalArtifactPort.Source source) {
                remoteStages.incrementAndGet();
                return client(request.targetNode()).stage(request, source);
            }
            @Override public CompletionStage<TransferResult> stage(
                    ClusterMember target, TransferRequest request,
                    LocalArtifactPort.Source source) {
                if (!target.identity().equals(request.targetNode())) {
                    throw new IllegalArgumentException("target identity differs");
                }
                return stage(request, source);
            }
        };
    }

    void prepareSuccess() {
        if (success == null) success = seed(KEY, "ec34-rebalance-g21-s0-shard-");
    }

    void executeSuccess() {
        prepareSuccess();
        metrics = new EcRebalanceMetrics();
        ClusterEcRebalanceCoordinator coordinator = coordinator(
                control, transfers, EcRebalanceExecutionGate.open(), metrics);
        prepared = coordinator.prepare(success.request()).block(Duration.ofSeconds(40));
        require(prepared != null, "parameterized rebalance preparation is absent");
        beforeRestart = control.objectReference(BUCKET, KEY).block(Duration.ofSeconds(10));
        outcome = coordinator.publish(prepared).block(Duration.ofSeconds(40));
        require(outcome != null, "parameterized rebalance outcome is absent");
    }

    void executeDestinationFailure() {
        if (failureSeed == null) {
            failureSeed = seed("failure/ec34.bin", "ec34-failure-g21-s0-shard-");
        }
        ReplicaTransferPort failing = new ReplicaTransferPort() {
            @Override public CompletionStage<TransferResult> stage(
                    TransferRequest request, LocalArtifactPort.Source source) {
                if (request.targetNode().equals(B) && request.artifactId().endsWith("shard-0")) {
                    try { source.close(); } catch (IOException ignored) { }
                    return CompletableFuture.failedFuture(new TransferException(
                            TransferError.IO_FAILURE, "destination atomic publication failed"));
                }
                return transfers.stage(request, source);
            }
            @Override public CompletionStage<TransferResult> stage(
                    ClusterMember target, TransferRequest request,
                    LocalArtifactPort.Source source) {
                return stage(request, source);
            }
        };
        metrics = new EcRebalanceMetrics();
        try {
            coordinator(control, failing, EcRebalanceExecutionGate.open(), metrics)
                    .rebalance(failureSeed.request()).block(Duration.ofSeconds(30));
            throw new AssertionError("destination failure unexpectedly published");
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
    }

    void executeFence(String difference) {
        if (fenceSeed == null) {
            fenceSeed = seed("fencing/ec34.bin", "ec34-fence-g21-s0-shard-");
        }
        EcRebalanceRequest request = fenceSeed.request();
        ClusterControlPlanePort selectedControl = control;
        if (difference.startsWith("observed generation")) {
            request = new EcRebalanceRequest(OPERATION,
                    copyReference(fenceSeed.reference(), 20, null, null, null),
                    fenceSeed.target());
        } else if (difference.startsWith("geometry")) {
            request = new EcRebalanceRequest(OPERATION,
                    copyReference(fenceSeed.reference(), 21, null, null,
                            geometry43(fenceSeed.current())), fenceSeed.target());
        } else if (difference.startsWith("topology epoch")) {
            request = new EcRebalanceRequest(OPERATION,
                    copyReference(fenceSeed.reference(), 21, "topology-33", null, null),
                    fenceSeed.target());
        } else if (difference.startsWith("policy epoch")) {
            request = new EcRebalanceRequest(OPERATION,
                    copyReference(fenceSeed.reference(), 21, null, "policy-33", null),
                    fenceSeed.target());
        } else if (difference.startsWith("sorted membership")) {
            NodeIdentity d = NodeIdentity.parse("44444444-4444-4444-8444-444444444444");
            MembershipSnapshot changed = new MembershipSnapshot(List.of(
                    membership.voters().get(0), membership.voters().get(1),
                    member("D", d, 29999, 29998, "zone-d")), TOPOLOGY, POLICY);
            selectedControl = new MembershipOverrideControl(control, changed);
        } else if (difference.startsWith("current or target placement")) {
            List<EcShardReference> wrong = new ArrayList<>(fenceSeed.target());
            EcShardReference shard = wrong.get(2);
            wrong.set(2, relocated(shard, A));
            request = new EcRebalanceRequest(OPERATION, fenceSeed.reference(), wrong);
        } else {
            throw new IllegalArgumentException("unknown fence: " + difference);
        }
        int beforeReads = remoteReads.get();
        int beforeStages = remoteStages.get();
        try {
            coordinator(selectedControl, transfers, EcRebalanceExecutionGate.open(),
                    new EcRebalanceMetrics()).rebalance(request).block(Duration.ofSeconds(20));
            throw new AssertionError("stale parameterized request unexpectedly published");
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
        require(remoteReads.get() == beforeReads && remoteStages.get() == beforeStages,
                "fenced request performed shard I/O");
    }

    void executeLostResponseReplay() {
        if (replaySeed == null) {
            replaySeed = seed("replay/ec34.bin", "ec34-replay-g21-s0-shard-");
        }
        AtomicInteger response = new AtomicInteger();
        EcRebalanceExecutionGate gate = (checkpoint, proposal) -> {
            if (checkpoint == EcRebalanceExecutionGate.Checkpoint
                    .REFERENCE_COMMITTED_BEFORE_ACKNOWLEDGEMENT
                    && response.getAndIncrement() == 0) {
                return Mono.error(new IllegalStateException("success response lost"));
            }
            return Mono.empty();
        };
        metrics = new EcRebalanceMetrics();
        ClusterEcRebalanceCoordinator coordinator = coordinator(control, transfers, gate, metrics);
        try {
            coordinator.rebalance(replaySeed.request()).block(Duration.ofSeconds(40));
            throw new AssertionError("response-loss gate did not withhold success");
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
        ObjectReferenceGeneration committed = reference(replaySeed);
        require(committed.generation() == 22, "response was lost before commit");
        readsBeforeReplay = remoteReads.get();
        stagesBeforeReplay = remoteStages.get();
        outcome = coordinator.rebalance(replaySeed.request()).block(Duration.ofSeconds(20));
    }

    void assertDifferentReplayRejected() {
        List<EcShardReference> wrong = new ArrayList<>(replaySeed.target());
        wrong.set(2, relocated(wrong.get(2), A));
        try {
            coordinator(control, transfers, EcRebalanceExecutionGate.open(), metrics)
                    .rebalance(new EcRebalanceRequest(OPERATION, replaySeed.reference(), wrong))
                    .block(Duration.ofSeconds(20));
            throw new AssertionError("different replay unexpectedly succeeded");
        } catch (RuntimeException expected) {
            require(reference(replaySeed).generation() == 22,
                    "different replay changed generation");
        }
    }

    void assertInvalidAcknowledgementsRejected() {
        Seed seed = failureSeed;
        List<ReplicaAcknowledgement> valid = acknowledgements(seed.target(), OPERATION);
        List<List<ReplicaAcknowledgement>> invalid = new ArrayList<>();
        invalid.add(valid.subList(0, 6));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), OPERATION, B, 1,
                SHARD_SHA, TOPOLOGY, POLICY, true)));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), OPERATION, B, SHARD_BYTES,
                "0".repeat(64), TOPOLOGY, POLICY, true)));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), OPERATION, A, SHARD_BYTES,
                SHARD_SHA, TOPOLOGY, POLICY, true)));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), "wrong-operation", B,
                SHARD_BYTES, SHARD_SHA, TOPOLOGY, POLICY, true)));
        invalid.add(replace(valid, 0, new ReplicaAcknowledgement(OPERATION,
                "wrong-artifact", B, SHARD_BYTES, SHARD_SHA, TOPOLOGY, POLICY, true)));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), OPERATION, B, SHARD_BYTES,
                SHARD_SHA, "topology-33", POLICY, true)));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), OPERATION, B, SHARD_BYTES,
                SHARD_SHA, TOPOLOGY, "policy-33", true)));
        invalid.add(replace(valid, 0, ack(seed.target().get(0), OPERATION, B, SHARD_BYTES,
                SHARD_SHA, TOPOLOGY, POLICY, false)));
        List<ReplicaAcknowledgement> extra = new ArrayList<>(valid);
        extra.add(valid.get(0)); invalid.add(extra);
        for (List<ReplicaAcknowledgement> evidence : invalid) {
            try {
                EcRebalancePublicationService.validate(proposal(seed, evidence));
                throw new AssertionError("invalid seven-obligation evidence was accepted");
            } catch (ControlPlaneException expected) {
                // Every malformed set fails before the consensus port.
            }
        }
    }

    void captureHistoricalFixedCodecs() throws IOException {
        FixedCodec fixed = fixedCodec();
        fixedCodecRoot = Path.of(
                "target/test-fixtures/ep10/control-codec/fixed-rebalance-type-4");
        deleteRecursively(fixedCodecRoot);
        Files.createDirectories(fixedCodecRoot);
        byte[] fixedCommand = ParameterizedEcRebalanceCodecEvidence
                .historicalFixedCommand(fixed.proposal());
        byte[] fixedReference = ParameterizedEcRebalanceCodecEvidence
                .historicalFixedReference(fixed.reference());
        writeManifest("command-type-4.bin", fixedCommand);
        writeManifest("committed-reference.txt", fixedReference);
        fixedBytesPreserved = ParameterizedEcRebalanceCodecEvidence
                .preservesHistoricalFixedCommand(fixed.proposal())
                && ParameterizedEcRebalanceCodecEvidence
                .preservesHistoricalFixedReference(fixed.reference())
                && Arrays.equals(fixedCommand,
                        ParameterizedEcRebalanceCodecEvidence.commandBytes(fixed.proposal()));
    }

    void exerciseParameterizedCodec() {
        prepareSuccess();
        if (prepared == null) executeSuccess();
        EcRebalanceProposal parameterized = prepared.proposal();
        commandType = ParameterizedEcRebalanceCodecEvidence.commandType(parameterized);
        commandVersion = ParameterizedEcRebalanceCodecEvidence.commandVersion(parameterized);
        require(ParameterizedEcRebalanceCodecEvidence.completeReferencesRoundTrip(parameterized),
                "parameterized observed and target references do not round-trip");
        require(ParameterizedEcRebalanceCodecEvidence.rejectsUnknownVersion(parameterized),
                "unknown parameterized rebalance command version was accepted");
        require(ParameterizedEcRebalanceCodecEvidence.commandBytes(parameterized).length < 8_192,
                "parameterized rebalance command is payload-sized");
        require(ParameterizedEcRebalanceCodecEvidence.referenceVersion(outcome) == 1
                        && ParameterizedEcRebalanceCodecEvidence.referenceRoundTrip(outcome)
                                .equals(outcome),
                "parameterized committed-reference encoding changed");
        historicalSchemasReadable = ParameterizedEcRebalanceCodecEvidence
                .historicalSnapshotSchemasReadable(membership,
                        ROOT.resolve("snapshot-compatibility"));
    }

    void snapshotAndRestart() {
        beforeRestart = outcome;
        for (NodeIdentity voter : List.of(A, B, C)) cluster.snapshot(voter);
        schema4 = List.of(A, B, C).stream().allMatch(this::latestSnapshotIsSchema4);
        require(payloadAbsentFromRatis(), "fixture payload entered Ratis files");
        cluster.close();
        try { Thread.sleep(250); } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        startControl(List.of(C, A, B));
        outcome = control.objectReference(beforeRestart.bucket(), beforeRestart.objectKey())
                .block(Duration.ofSeconds(15));
    }

    boolean originalSourcesExact(Seed seed) {
        return exact(path(A, seed.current().get(0).artifactId()), seed.current().get(0))
                && exact(path(B, seed.current().get(1).artifactId()), seed.current().get(1));
    }

    boolean allOriginalsExact(Seed seed) {
        return seed.current().stream().allMatch(shard -> exact(
                path(shard.location(), shard.artifactId()), shard));
    }

    boolean targetCopiesExact(Seed seed) {
        return exact(path(B, seed.target().get(0).artifactId()), seed.target().get(0))
                && exact(path(A, seed.target().get(1).artifactId()), seed.target().get(1));
    }

    boolean certificatesPresent() {
        return Files.isRegularFile(PKI_ROOT.resolve("nodes/A/tls.crt"))
                && Files.isRegularFile(PKI_ROOT.resolve("nodes/B/tls.crt"));
    }

    ObjectReferenceGeneration reference(Seed seed) {
        return control.objectReference(BUCKET, seed.key()).block(Duration.ofSeconds(10));
    }

    Path path(NodeIdentity node, String artifact) {
        return store(node).publishedPath(artifact);
    }

    Map<NodeIdentity, Set<Integer>> placement(List<EcShardReference> shards) {
        return shards.stream().collect(Collectors.groupingBy(EcShardReference::location,
                Collectors.mapping(EcShardReference::shardIndex, Collectors.toSet())));
    }

    private Seed seed(String key, String artifactPrefix) {
        try {
            byte[][] encoded = encodedShards();
            List<EcShardReference> current = new ArrayList<>();
            for (int index = 0; index < encoded.length; index++) {
                NodeIdentity location = List.of(A, B, C).get(index % 3);
                String artifact = artifactPrefix + index;
                Path path = path(location, artifact);
                if (!Files.exists(path)) {
                    try (LocalArtifactPort.IncomingSink sink = store(location)
                            .beginIncoming("seed-" + key.replace('/', '-'), artifact)) {
                        for (int offset = 0; offset < encoded[index].length; offset += 65_536) {
                            int count = Math.min(65_536, encoded[index].length - offset);
                            sink.accept(ByteBuffer.wrap(encoded[index], offset, count));
                        }
                        sink.publish();
                    }
                }
                current.add(new EcShardReference(0, index, 3, 4, index >= 3,
                        logicalObject.length, index < 3 ? SHARD_BYTES : 0,
                        artifact, SHARD_BYTES, sha256(encoded[index]), location));
            }
            require(current.stream().allMatch(shard -> shard.sha256().equals(SHARD_SHA)),
                    "fixture does not produce seven canonical shard hashes");
            List<EcShardReference> ordered = current.stream().sorted().toList();
            ObjectReferenceGeneration reference = null;
            ClusterObjectMetadata metadata = new ClusterObjectMetadata("STANDARD", Map.of(),
                    Map.of(), ETAG, Instant.parse("2026-07-16T00:00:00Z"));
            for (int generation = 1; generation <= 21; generation++) {
                String publishOperation = "seed-" + key.replace('/', '-') + "-g" + generation;
                reference = new EcReferencePublicationService(control).publish(
                        new EcPublicationProposal(BUCKET, key, generation - 1L,
                                publishOperation, logicalObject.length, OBJECT_SHA,
                                TOPOLOGY, POLICY, ordered,
                                acknowledgements(ordered, publishOperation), metadata))
                        .block(Duration.ofSeconds(15));
            }
            require(reference != null && reference.generation() == 21,
                    "generation 21 seed was not committed");
            List<EcShardReference> target = ordered.stream()
                    .map(shard -> relocated(shard, switch (shard.shardIndex()) {
                        case 0 -> B;
                        case 1 -> A;
                        default -> shard.location();
                    })).sorted().toList();
            return new Seed(key, reference, ordered, target,
                    new EcRebalanceRequest(OPERATION, reference, target));
        } catch (IOException failure) {
            throw new IllegalStateException("cannot seed parameterized rebalance", failure);
        }
    }

    private ClusterEcRebalanceCoordinator coordinator(
            ClusterControlPlanePort selectedControl,
            ReplicaTransferPort selectedTransfers,
            EcRebalanceExecutionGate gate,
            EcRebalanceMetrics selectedMetrics) {
        return new ClusterEcRebalanceCoordinator(A, selectedControl, aStore, reads,
                selectedTransfers, new EcRebalancePublicationService(selectedControl), gate,
                Duration.ofSeconds(12), selectedMetrics);
    }

    private EcRebalanceProposal proposal(
            Seed seed, List<ReplicaAcknowledgement> acknowledgements) {
        return new EcRebalanceProposal(BUCKET, seed.key(), 21, OPERATION,
                logicalObject.length, OBJECT_SHA, TOPOLOGY, POLICY,
                seed.target(), acknowledgements, seed.reference().metadata());
    }

    private byte[][] encodedShards() {
        byte[][] data = new byte[3][Math.toIntExact(SHARD_BYTES)];
        for (int index = 0; index < data.length; index++) {
            System.arraycopy(logicalObject, index * data[index].length,
                    data[index], 0, data[index].length);
        }
        byte[][] parity = GaloisField256Codec.encodeParity(data, 4);
        byte[][] result = new byte[7][];
        System.arraycopy(data, 0, result, 0, 3);
        System.arraycopy(parity, 0, result, 3, 4);
        return result;
    }

    private FixedCodec fixedCodec() {
        List<EcShardReference> source = new ArrayList<>();
        for (int index = 0; index < 6; index++) {
            NodeIdentity location = switch (index) {
                case 0, 3 -> A;
                case 1, 4 -> B;
                default -> C;
            };
            source.add(new EcShardReference(0, index, index >= 4,
                    4 * SHARD_BYTES, index < 4 ? SHARD_BYTES : 0,
                    "fixed-codec-shard-" + index, SHARD_BYTES,
                    "%064x".formatted(index + 1), location));
        }
        List<EcShardReference> target = source.stream().map(shard -> relocated(shard,
                switch (shard.shardIndex()) {
                    case 0 -> B;
                    case 1 -> A;
                    default -> shard.location();
                })).toList();
        ObjectReferenceGeneration reference = ObjectReferenceGeneration.ec42(
                "fixed-codec", "fixed.bin", 13, "fixed-current", 4 * SHARD_BYTES,
                "%064x".formatted(77), TOPOLOGY, POLICY, source,
                ClusterObjectMetadata.EMPTY);
        EcRebalanceProposal proposal = new EcRebalanceProposal("fixed-codec", "fixed.bin",
                13, "fixed-rebalance", 4 * SHARD_BYTES, "%064x".formatted(77),
                TOPOLOGY, POLICY, target, acknowledgements(target, "fixed-rebalance"),
                ClusterObjectMetadata.EMPTY);
        return new FixedCodec(reference, proposal);
    }

    private void writeManifest(String name, byte[] bytes) throws IOException {
        Files.write(fixedCodecRoot.resolve(name), bytes);
        Files.writeString(fixedCodecRoot.resolve(name + ".sha256"),
                sha256(bytes) + "  " + name + "\n", StandardCharsets.UTF_8);
    }

    private boolean latestSnapshotIsSchema4(NodeIdentity voter) {
        try (Stream<Path> paths = Files.walk(ratisRoots.get(voter))) {
            Path latest = paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("snapshot."))
                    .filter(path -> !path.getFileName().toString().endsWith(".md5"))
                    .max(Comparator.comparingLong(ReqCluster037Harness::snapshotIndex))
                    .orElseThrow();
            try (DataInputStream in = new DataInputStream(Files.newInputStream(latest))) {
                return in.readInt() == 4;
            }
        } catch (IOException failure) {
            throw new IllegalStateException("cannot inspect snapshot", failure);
        }
    }

    private boolean payloadAbsentFromRatis() {
        byte[] marker = Arrays.copyOf(logicalObject, 65_536);
        for (Path root : ratisRoots.values()) {
            try (Stream<Path> paths = Files.walk(root)) {
                for (Path file : paths.filter(Files::isRegularFile).toList()) {
                    byte[] bytes = Files.readAllBytes(file);
                    if (contains(bytes, marker)) return false;
                }
            } catch (IOException failure) {
                throw new IllegalStateException("cannot inspect Ratis payload boundary", failure);
            }
        }
        return true;
    }

    private static boolean contains(byte[] value, byte[] marker) {
        outer: for (int offset = 0; offset <= value.length - marker.length; offset++) {
            for (int index = 0; index < marker.length; index++) {
                if (value[offset + index] != marker[index]) continue outer;
            }
            return true;
        }
        return false;
    }

    private static ObjectReferenceGeneration copyReference(
            ObjectReferenceGeneration source, long generation, String topology,
            String policy, List<EcShardReference> shards) {
        List<EcShardReference> selected = shards == null ? source.ecShards() : shards;
        return new ObjectReferenceGeneration(source.bucket(), source.objectKey(), generation,
                source.operationId(), source.artifactId(), source.length(), source.sha256(),
                topology == null ? source.topologyEpoch() : topology,
                policy == null ? source.policyEpoch() : policy,
                selected.stream().map(EcShardReference::location).distinct().sorted().toList(),
                source.metadata(), ClusterStorageLayout.EC_PARAMETERIZED, selected);
    }

    private static List<EcShardReference> geometry43(List<EcShardReference> shards) {
        return shards.stream().map(shard -> new EcShardReference(shard.stripeIndex(),
                shard.shardIndex(), 4, 3, shard.shardIndex() >= 4,
                4 * SHARD_BYTES, shard.shardIndex() < 4 ? SHARD_BYTES : 0,
                shard.artifactId(), shard.storedLength(), shard.sha256(), shard.location()))
                .toList();
    }

    private static EcShardReference relocated(EcShardReference shard, NodeIdentity location) {
        return new EcShardReference(shard.stripeIndex(), shard.shardIndex(),
                shard.dataShards(), shard.parityShards(), shard.parity(),
                shard.stripeLogicalLength(), shard.logicalDataLength(), shard.artifactId(),
                shard.storedLength(), shard.sha256(), location);
    }

    private static List<ReplicaAcknowledgement> acknowledgements(
            List<EcShardReference> shards, String operation) {
        return shards.stream().map(shard -> ack(shard, operation, shard.location(),
                shard.storedLength(), shard.sha256(), TOPOLOGY, POLICY, true)).toList();
    }

    private static ReplicaAcknowledgement ack(
            EcShardReference shard, String operation, NodeIdentity node, long length,
            String sha, String topology, String policy, boolean durable) {
        return new ReplicaAcknowledgement(operation, shard.artifactId(), node, length, sha,
                topology, policy, durable);
    }

    private static List<ReplicaAcknowledgement> replace(
            List<ReplicaAcknowledgement> source, int index,
            ReplicaAcknowledgement replacement) {
        List<ReplicaAcknowledgement> copy = new ArrayList<>(source);
        copy.set(index, replacement);
        return copy;
    }

    private static boolean exact(Path path, EcShardReference shard) {
        try {
            return Files.isRegularFile(path) && Files.size(path) == shard.storedLength()
                    && sha256(Files.readAllBytes(path)).equals(shard.sha256());
        } catch (IOException failure) {
            return false;
        }
    }

    private void startControl(List<NodeIdentity> order) {
        cluster = new FixedThreeNodeRatisCluster(
                membership, identityRoots, ratisRoots, controlTls, controlTls.get(A));
        cluster.start(order).block(Duration.ofSeconds(20));
        control = cluster.controlPlane();
    }

    private FileLocalArtifactStore store(NodeIdentity node) {
        if (node.equals(A)) return aStore;
        if (node.equals(B)) return bStore;
        if (node.equals(C)) return cStore;
        throw new IllegalArgumentException("unknown node " + node);
    }

    private FileLocalArtifactStore store(String node, NodeIdentity identity) throws IOException {
        return new FileLocalArtifactStore(OBJECT_ROOT.resolve(node + "/objects"),
                ROOT.resolve("temporary/" + node), identity);
    }

    private GrpcReplicaClient client(NodeIdentity node) {
        if (node.equals(B)) return bClient;
        if (node.equals(C)) return cClient;
        throw new IllegalArgumentException("no remote client for " + node);
    }

    private static ClusterMember member(
            String name, NodeIdentity identity, int controlPort, int dataPort, String zone) {
        return new ClusterMember(name, identity, "127.0.0.1", controlPort,
                "127.0.0.1", dataPort, zone);
    }

    private static ReplicaTlsConfig dataTls(
            TestCertificateAuthority.Material material, NodeIdentity local,
            Set<NodeIdentity> peers) {
        return new ReplicaTlsConfig(material.certificate(), material.key(), material.ca(),
                local, peers);
    }

    private static RatisTlsConfig ratisTls(
            TestCertificateAuthority.Material material, NodeIdentity local,
            Set<NodeIdentity> peers) {
        return new RatisTlsConfig(material.certificate(), material.key(), material.ca(),
                local, peers);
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

    private static byte[] fixture() {
        byte[] bytes = new byte[Math.toIntExact(3 * SHARD_BYTES)];
        for (int offset = 0; offset < bytes.length; offset++) {
            bytes[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        return bytes;
    }

    static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static String md5(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static long snapshotIndex(Path path) {
        String name = path.getFileName().toString();
        return Long.parseLong(name.substring(name.lastIndexOf('_') + 1));
    }

    private static Throwable rootCause(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null) current = current.getCause();
        return current;
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    @Override public void close() {
        if (cluster != null) cluster.close();
        if (bClient != null) bClient.close();
        if (cClient != null) cClient.close();
        bServer.close(); cServer.close();
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    record Seed(String key, ObjectReferenceGeneration reference,
                List<EcShardReference> current, List<EcShardReference> target,
                EcRebalanceRequest request) {
        Seed {
            current = List.copyOf(current); target = List.copyOf(target);
        }
    }

    private record FixedCodec(
            ObjectReferenceGeneration reference, EcRebalanceProposal proposal) { }

    private static final class MembershipOverrideControl implements ClusterControlPlanePort {
        private final ClusterControlPlanePort delegate;
        private final MembershipSnapshot membership;
        private MembershipOverrideControl(
                ClusterControlPlanePort delegate, MembershipSnapshot membership) {
            this.delegate = delegate; this.membership = membership;
        }
        @Override public Mono<MembershipSnapshot> membership() { return Mono.just(membership); }
        @Override public Mono<BucketNamespace> createBucket(String bucket) {
            return delegate.createBucket(bucket);
        }
        @Override public Mono<BucketNamespace> bucket(String bucket) {
            return delegate.bucket(bucket);
        }
        @Override public Flux<BucketNamespace> buckets() { return delegate.buckets(); }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal p) {
            return delegate.compareAndPublish(p);
        }
        @Override public Mono<ObjectReferenceGeneration> compareAndPublishEc(EcPublicationProposal p) {
            return delegate.compareAndPublishEc(p);
        }
        @Override public Mono<ObjectReferenceGeneration> compareAndRebalanceEc(EcRebalanceProposal p) {
            return delegate.compareAndRebalanceEc(p);
        }
        @Override public Mono<ObjectReferenceGeneration> objectReference(String bucket, String key) {
            return delegate.objectReference(bucket, key);
        }
    }
}
