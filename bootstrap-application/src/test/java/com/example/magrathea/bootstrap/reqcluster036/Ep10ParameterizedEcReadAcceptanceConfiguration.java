package com.example.magrathea.bootstrap.reqcluster036;

import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.bootstrap.ClusterProfileProperties;
import com.example.magrathea.storageengine.cluster.application.ClusterEcGeometry;
import com.example.magrathea.storageengine.cluster.application.ClusterEcReadCheckpoint;
import com.example.magrathea.storageengine.cluster.application.ClusterObjectMetadata;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.EcPublicationProposal;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import com.example.magrathea.storageengine.infrastructure.pipeline.GaloisField256Codec;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.springframework.web.reactive.function.server.RouterFunctions.route;

/** Guarded real-process controls for the bounded REQ-CLUSTER-036 acceptance deployment. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "magrathea.acceptance.enabled", havingValue = "true")
class Ep10ParameterizedEcReadAcceptanceConfiguration {
    static final String BUCKET = "ep10-ec-read-archive";
    static final String OBJECT_SHA =
            "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3";
    static final String ETAG = "2b3b5747f773869f340a72bf78648286";
    static final long OBJECT_LENGTH = 3L * 1024 * 1024;
    private static final ClusterEcGeometry GEOMETRY = ClusterEcGeometry.of(3, 4);
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");

    @Bean
    AcceptanceEcReadCheckpoint acceptanceEcReadCheckpoint() {
        return new AcceptanceEcReadCheckpoint();
    }

    @Bean
    RouterFunction<ServerResponse> acceptanceParameterizedEcReadRoutes(
            ClusterNodeRuntime runtime,
            ClusterProfileProperties properties,
            AcceptanceEcReadCheckpoint checkpoint) {
        return route()
                .POST("/__acceptance/ec34/setup/{generation}", request -> {
                    int generation = Integer.parseInt(request.pathVariable("generation"));
                    return setup(runtime, properties, generation)
                            .then(ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                                    .bodyValue(Map.of("generation", generation,
                                            "node", runtime.localIdentity().toString())));
                })
                .POST("/__acceptance/ec34/change-reference", request ->
                        publishChangedGeneration(runtime)
                                .then(ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                                        .bodyValue(Map.of("generation", 19))))
                .POST("/__acceptance/ec34/arm/{point}", request -> {
                    ClusterEcReadCheckpoint.Point point = ClusterEcReadCheckpoint.Point
                            .valueOf(request.pathVariable("point"));
                    checkpoint.arm(point, () -> publishChangedGeneration(runtime));
                    return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of("point", point.name()));
                })
                .GET("/__acceptance/ec34/reference/{generation}", request -> {
                    int generation = Integer.parseInt(request.pathVariable("generation"));
                    return runtime.controlPlane().objectReference(BUCKET, key(generation))
                            .flatMap(reference -> ServerResponse.ok()
                                    .contentType(MediaType.TEXT_PLAIN)
                                    .bodyValue(reference.toString()));
                })
                .GET("/__acceptance/ec34/status", request -> {
                    var reads = runtime.ecReadStatus();
                    var healing = runtime.ecShardHealingStatus();
                    var rebalance = runtime.ecRebalanceStatus();
                    var cleanup = runtime.ecCleanupStatus();
                    return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.ofEntries(
                                    Map.entry("ecReads", reads.reads()),
                                    Map.entry("ecLocalSurvivors", reads.localSurvivors()),
                                    Map.entry("ecRemoteSurvivors", reads.remoteSurvivors()),
                                    Map.entry("ecReconstructions", reads.reconstructions()),
                                    Map.entry("ecInsufficientSurvivors", reads.insufficientSurvivors()),
                                    Map.entry("ecReadFailures", reads.failures()),
                                    Map.entry("changedReferences", reads.changedReferences()),
                                    Map.entry("healingReplacements", healing.replacements()),
                                    Map.entry("rebalancePublications", rebalance.publications()),
                                    Map.entry("cleanupRetirements", cleanup.retirements()),
                                    Map.entry("cleanupAuthorizations", cleanup.authorizations()),
                                    Map.entry("cleanupDeletions", cleanup.deletes())));
                })
                .build();
    }

    private Mono<Void> setup(
            ClusterNodeRuntime runtime,
            ClusterProfileProperties properties,
            int generation) {
        if (generation != 11 && (generation < 16 || generation > 20)) {
            return Mono.error(new IllegalArgumentException(
                    "only REQ-CLUSTER-036 and historical generation 11 are accepted"));
        }
        if (generation == 11) {
            return setupFixedCompatibility(runtime, properties);
        }
        byte[][] shards = parameterizedShards();
        return Mono.fromRunnable(() -> stageParameterizedLocal(runtime, generation, shards))
                .then(runtime.controlPlane().createBucket(BUCKET)
                        .onErrorResume(ignored -> runtime.controlPlane().bucket(BUCKET)))
                .then(currentGeneration(runtime, key(generation)))
                .flatMap(current -> advance(runtime, generation, key(generation), shards, current))
                .then();
    }

    private Mono<Void> setupFixedCompatibility(
            ClusterNodeRuntime runtime,
            ClusterProfileProperties properties) {
        byte[][] shards = fixedShards();
        return Mono.fromRunnable(() -> stageFixedLocal(runtime, shards))
                .then(runtime.controlPlane().createBucket(BUCKET)
                        .onErrorResume(ignored -> runtime.controlPlane().bucket(BUCKET)))
                .then(currentGeneration(runtime, key(11)))
                .flatMap(current -> advanceFixed(runtime, shards, current))
                .then();
    }

    private Mono<Long> currentGeneration(ClusterNodeRuntime runtime, String key) {
        return runtime.controlPlane().objectReference(BUCKET, key)
                .map(ObjectReferenceGeneration::generation)
                .onErrorResume(failure -> failure instanceof ControlPlaneException exception
                                && exception.code() == ControlPlaneException.Code.NOT_FOUND,
                        ignored -> Mono.just(0L));
    }

    private Mono<Void> advance(
            ClusterNodeRuntime runtime,
            int target,
            String key,
            byte[][] shardBytes,
            long current) {
        if (current >= target) return Mono.empty();
        long next = current + 1;
        String operation = next == target ? operation(target)
                : "acceptance-ec34-bootstrap-" + target + '-' + next;
        List<EcShardReference> shards = references(target, shardBytes);
        EcPublicationProposal proposal = proposal(
                key, current, operation, OBJECT_LENGTH, OBJECT_SHA, ETAG,
                "topology-34", "policy-34", shards);
        return runtime.controlPlane().compareAndPublishEc(proposal)
                .then(advance(runtime, target, key, shardBytes, next));
    }

    private Mono<Void> advanceFixed(
            ClusterNodeRuntime runtime,
            byte[][] shardBytes,
            long current) {
        if (current >= 11) return Mono.empty();
        long next = current + 1;
        String operation = next == 11 ? "acceptance-ec-11-11"
                : "acceptance-fixed-bootstrap-11-" + next;
        List<EcShardReference> shards = fixedReferences(shardBytes);
        EcPublicationProposal proposal = proposal(key(11), current, operation,
                4L * 1024 * 1024,
                "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45",
                "6571ec0aad63dcd09f50e76da3cb20cd",
                "topology-34", "policy-34", shards);
        return runtime.controlPlane().compareAndPublishEc(proposal)
                .then(advanceFixed(runtime, shardBytes, next));
    }

    private Mono<Void> publishChangedGeneration(ClusterNodeRuntime runtime) {
        byte[][] changed = parameterizedShards();
        changed[0][0] ^= (byte) 0xff;
        List<EcShardReference> original = references(19, changed);
        List<EcShardReference> changedFacts = original.stream().map(shard ->
                new EcShardReference(shard.stripeIndex(), shard.shardIndex(),
                        shard.dataShards(), shard.parityShards(), shard.parity(),
                        shard.stripeLogicalLength(), shard.logicalDataLength(),
                        "changed-" + shard.artifactId(), shard.storedLength(),
                        shard.sha256(), shard.location())).toList();
        String changedSha = sha256(logicalFixtureWithChangedFirstByte());
        return runtime.controlPlane().compareAndPublishEc(proposal(
                        key(18), 18, "publish-ec-3-4-read-g19-changed",
                        OBJECT_LENGTH, changedSha, "4a7782a973efc30ac145f232b0084d8f",
                        "topology-34", "policy-34", changedFacts))
                .then();
    }

    private static EcPublicationProposal proposal(
            String key,
            long expectedGeneration,
            String operation,
            long length,
            String sha,
            String etag,
            String topology,
            String policy,
            List<EcShardReference> shards) {
        List<ReplicaAcknowledgement> acknowledgements = shards.stream().map(shard ->
                new ReplicaAcknowledgement(operation, shard.artifactId(), shard.location(),
                        shard.storedLength(), shard.sha256(), topology, policy, true)).toList();
        return new EcPublicationProposal(BUCKET, key, expectedGeneration, operation,
                length, sha, topology, policy, shards, acknowledgements,
                new ClusterObjectMetadata("STANDARD", Map.of(), Map.of(), etag,
                        Instant.parse("2026-07-16T00:00:00Z")));
    }

    private void stageParameterizedLocal(
            ClusterNodeRuntime runtime,
            int generation,
            byte[][] shards) {
        for (int index = 0; index < shards.length; index++) {
            NodeIdentity named = location(index);
            if (generation == 17) {
                if (index == 2 && runtime.localIdentity().equals(C)) {
                    stage(runtime, artifact(16, 2), shards[2]);
                }
                if (index == 5 && runtime.localIdentity().equals(A)) {
                    stage(runtime, artifact(17, 5), shards[5]);
                    continue;
                }
                if (index == 0) continue;
            }
            if (!named.equals(runtime.localIdentity())) continue;
            byte[] bytes = shards[index];
            if (generation == 17 && index == 3) {
                bytes = bytes.clone();
                bytes[bytes.length - 1] ^= (byte) 0xff;
            }
            if ((generation == 16 || generation == 20) && index == 0) continue;
            stage(runtime, artifact(generation, index), bytes);
        }
    }

    private void stageFixedLocal(ClusterNodeRuntime runtime, byte[][] shards) {
        for (int index = 0; index < shards.length; index++) {
            if (index == 0 || !fixedLocation(index).equals(runtime.localIdentity())) continue;
            stage(runtime, fixedArtifact(index), shards[index]);
        }
    }

    private void stage(ClusterNodeRuntime runtime, String artifact, byte[] bytes) {
        try (LocalArtifactPort.IncomingSink sink = runtime.artifacts()
                .beginIncoming("acceptance-seed-" + artifact, artifact)) {
            for (int offset = 0; offset < bytes.length; offset += 65_536) {
                int count = Math.min(65_536, bytes.length - offset);
                sink.accept(ByteBuffer.wrap(bytes, offset, count));
            }
            sink.publish();
        } catch (IOException failure) {
            throw new IllegalStateException("cannot stage acceptance shard", failure);
        }
    }

    private static List<EcShardReference> references(int generation, byte[][] shards) {
        List<EcShardReference> references = new ArrayList<>();
        for (int index = 0; index < GEOMETRY.totalShards(); index++) {
            references.add(new EcShardReference(0, index, 3, 4, index >= 3,
                    OBJECT_LENGTH, index < 3 ? EcShardReference.SHARD_BYTES : 0,
                    artifact(generation, index), EcShardReference.SHARD_BYTES,
                    sha256(shards[index]), location(index)));
        }
        return List.copyOf(references);
    }

    private static List<EcShardReference> fixedReferences(byte[][] shards) {
        List<EcShardReference> references = new ArrayList<>();
        for (int index = 0; index < 6; index++) {
            references.add(new EcShardReference(0, index, index >= 4,
                    4L * 1024 * 1024,
                    index < 4 ? EcShardReference.SHARD_BYTES : 0,
                    fixedArtifact(index), EcShardReference.SHARD_BYTES,
                    sha256(shards[index]), fixedLocation(index)));
        }
        return List.copyOf(references);
    }

    private static byte[][] parameterizedShards() {
        byte[] object = logicalFixture();
        int shardBytes = Math.toIntExact(EcShardReference.SHARD_BYTES);
        byte[][] data = new byte[3][shardBytes];
        for (int index = 0; index < data.length; index++) {
            System.arraycopy(object, index * shardBytes, data[index], 0, shardBytes);
        }
        byte[][] parity = GaloisField256Codec.encodeParity(data, 4);
        byte[][] result = new byte[7][];
        System.arraycopy(data, 0, result, 0, data.length);
        System.arraycopy(parity, 0, result, data.length, parity.length);
        return result;
    }

    private static byte[][] fixedShards() {
        byte[] object = new byte[4 * 1024 * 1024];
        fillFormula(object);
        int shardBytes = Math.toIntExact(EcShardReference.SHARD_BYTES);
        byte[][] data = new byte[4][shardBytes];
        for (int index = 0; index < data.length; index++) {
            System.arraycopy(object, index * shardBytes, data[index], 0, shardBytes);
        }
        byte[][] parity = GaloisField256Codec.encodeParity(data, 2);
        byte[][] result = new byte[6][];
        System.arraycopy(data, 0, result, 0, data.length);
        System.arraycopy(parity, 0, result, data.length, parity.length);
        return result;
    }

    static byte[] logicalFixture() {
        byte[] object = new byte[Math.toIntExact(OBJECT_LENGTH)];
        fillFormula(object);
        if (!sha256(object).equals(OBJECT_SHA)) {
            throw new IllegalStateException("parameterized fixture SHA-256 differs");
        }
        return object;
    }

    private static byte[] logicalFixtureWithChangedFirstByte() {
        byte[] object = logicalFixture();
        object[0] ^= (byte) 0xff;
        return object;
    }

    private static void fillFormula(byte[] bytes) {
        for (int offset = 0; offset < bytes.length; offset++) {
            bytes[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
    }

    private static NodeIdentity location(int index) {
        return switch (index) {
            case 0, 3, 6 -> A;
            case 1, 4 -> B;
            case 2, 5 -> C;
            default -> throw new IllegalArgumentException("invalid EC 3+4 shard index");
        };
    }

    private static NodeIdentity fixedLocation(int index) {
        return switch (index) {
            case 0, 3 -> A;
            case 1, 4 -> B;
            case 2, 5 -> C;
            default -> throw new IllegalArgumentException("invalid EC 4+2 shard index");
        };
    }

    static String key(int generation) {
        return switch (generation) {
            case 11 -> "evidence/2026/ec/read-one-stripe.bin";
            case 16 -> "evidence/2026/ec/read-parameterized-3-plus-4.bin";
            case 17 -> "evidence/2026/ec/reject-parameterized-evidence.bin";
            case 18, 19 -> "evidence/2026/ec/fenced-parameterized-read.bin";
            case 20 -> "evidence/2026/ec/restart-parameterized-read.bin";
            default -> throw new IllegalArgumentException("unsupported generation");
        };
    }

    private static String operation(int generation) {
        return "publish-ec-3-4-read-g" + generation;
    }

    static String artifact(int generation, int shard) {
        return "ec34-read-g" + generation + "-s0-shard-" + shard;
    }

    static String fixedArtifact(int shard) {
        return "ec-read-g11-s0-shard-" + shard;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static final class AcceptanceEcReadCheckpoint implements ClusterEcReadCheckpoint {
        private final AtomicReference<Armed> armed = new AtomicReference<>();

        void arm(Point point, Supplier<Mono<Void>> action) {
            if (!armed.compareAndSet(null, new Armed(point, action))) {
                throw new IllegalStateException("an EC read checkpoint is already armed");
            }
        }

        @Override
        public Mono<Void> await(
                Point point,
                ObjectReferenceGeneration reference,
                EcShardReference candidate) {
            Armed expected = armed.get();
            if (expected == null || expected.point() != point
                    || reference.generation() != 18
                    || !armed.compareAndSet(expected, null)) {
                return Mono.empty();
            }
            return Mono.defer(expected.action());
        }

        @Override
        public Mono<EcShardReference> evidence(
                ObjectReferenceGeneration reference,
                EcShardReference candidate) {
            if (reference.generation() != 17) return Mono.just(candidate);
            return Mono.just(switch (candidate.shardIndex()) {
                case 2 -> withIdentity(candidate, candidate.dataShards(),
                        candidate.parityShards(), candidate.parity(),
                        artifact(16, 2), candidate.location());
                case 4 -> reference.ecShards().get(1);
                case 5 -> withIdentity(candidate, candidate.dataShards(),
                        candidate.parityShards(), candidate.parity(),
                        candidate.artifactId(), A);
                case 6 -> withIdentity(candidate, 4, 3, true,
                        candidate.artifactId(), candidate.location());
                default -> candidate;
            });
        }

        private static EcShardReference withIdentity(
                EcShardReference source,
                int dataShards,
                int parityShards,
                boolean parity,
                String artifact,
                NodeIdentity location) {
            return new EcShardReference(source.stripeIndex(), source.shardIndex(),
                    dataShards, parityShards, parity,
                    source.stripeLogicalLength(), parity ? 0 : source.logicalDataLength(),
                    artifact, source.storedLength(), source.sha256(), location);
        }

        private record Armed(Point point, Supplier<Mono<Void>> action) {
            private Armed {
                Objects.requireNonNull(point, "point");
                Objects.requireNonNull(action, "action");
            }
        }
    }
}
