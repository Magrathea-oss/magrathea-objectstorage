package com.example.magrathea.bootstrap.ep10;

import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.bootstrap.ClusterProfileProperties;
import com.example.magrathea.cluster.data.grpc.CommittedEcShardFaultAdapter;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.fault.application.*;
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
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static org.springframework.web.reactive.function.server.RouterFunctions.route;

/** Test-only fixed EC setup and deterministic committed-shard controls. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "magrathea.acceptance.enabled", havingValue = "true")
class Ep10EcReadAcceptanceConfiguration {
    private static final String BUCKET = "ep10-ec-read-archive";
    private static final String OBJECT_SHA =
            "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");

    @Bean(destroyMethod = "close")
    AcceptanceEcFaultState acceptanceEcFaultState() {
        return new AcceptanceEcFaultState();
    }

    @Bean
    RouterFunction<ServerResponse> acceptanceEcReadRoutes(
            ClusterNodeRuntime runtime,
            ClusterProfileProperties properties,
            AcceptanceEcFaultState faultState) {
        return route()
                .POST("/__acceptance/ec/setup/{generation}", request -> {
                    int generation = Integer.parseInt(request.pathVariable("generation"));
                    return setup(runtime, properties, faultState, generation)
                            .then(ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                                    .bodyValue(Map.of(
                                            "generation", generation,
                                            "node", runtime.localIdentity().toString(),
                                            "ecReadMetrics", runtime.ecReadStatus())));
                })
                .GET("/__acceptance/ec/reference/{generation}", request -> {
                    int generation = Integer.parseInt(request.pathVariable("generation"));
                    return runtime.controlPlane().objectReference(BUCKET, key(generation))
                            .flatMap(reference -> ServerResponse.ok()
                                    .contentType(MediaType.TEXT_PLAIN)
                                    .bodyValue(reference.toString()));
                })
                .GET("/__acceptance/ec/status", request -> {
                    ClusterEcReadMetrics.Status reads = runtime.ecReadStatus();
                    ClusterEcShardHealingMetrics.Status healing =
                            runtime.ecShardHealingStatus();
                    return ServerResponse.ok().contentType(MediaType.APPLICATION_JSON)
                            .bodyValue(Map.of(
                                    "ecReads", reads.reads(),
                                    "ecLocalSurvivors", reads.localSurvivors(),
                                    "ecRemoteSurvivors", reads.remoteSurvivors(),
                                    "ecReconstructions", reads.reconstructions(),
                                    "ecInsufficientSurvivors", reads.insufficientSurvivors(),
                                    "ecReadFailures", reads.failures(),
                                    "healingReplacements", healing.replacements(),
                                    "faultEvidence", faultState.evidence()));
                })
                .build();
    }

    private Mono<Void> setup(
            ClusterNodeRuntime runtime,
            ClusterProfileProperties properties,
            AcceptanceEcFaultState faultState,
            int generation) {
        if (generation != 11 && generation != 12) {
            return Mono.error(new IllegalArgumentException(
                    "only EC read generations 11 and 12 are accepted"));
        }
        String key = key(generation);
        byte[][] shards = shards();
        return Mono.fromRunnable(() -> stageLocal(runtime, generation, shards))
                .then(runtime.controlPlane().createBucket(BUCKET)
                        .onErrorResume(ignored -> runtime.controlPlane().bucket(BUCKET)))
                .then(currentGeneration(runtime, key))
                .flatMap(current -> advance(runtime, generation, key, shards, current))
                .then(runtime.controlPlane().objectReference(BUCKET, key))
                .doOnNext(reference -> applyLocalFaults(
                        runtime, properties, faultState, generation, reference))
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
        String operation = "acceptance-ec-" + target + '-' + next;
        List<EcShardReference> shards = references(target, shardBytes);
        List<ReplicaAcknowledgement> acknowledgements = shards.stream().map(shard ->
                new ReplicaAcknowledgement(operation, shard.artifactId(), shard.location(),
                        shard.storedLength(), shard.sha256(), "topology-1", "policy-1", true))
                .toList();
        EcPublicationProposal proposal = new EcPublicationProposal(
                BUCKET, key, current, operation, EcShardReference.STRIPE_BYTES,
                OBJECT_SHA, "topology-1", "policy-1", shards, acknowledgements,
                new ClusterObjectMetadata("STANDARD", Map.of(), Map.of(), ETAG,
                        Instant.parse("2026-07-15T00:00:00Z")));
        return runtime.controlPlane().compareAndPublishEc(proposal)
                .then(advance(runtime, target, key, shardBytes, next));
    }

    private void stageLocal(
            ClusterNodeRuntime runtime,
            int generation,
            byte[][] shards) {
        for (int index = 0; index < shards.length; index++) {
            if (!location(index).equals(runtime.localIdentity())) continue;
            String artifact = artifact(generation, index);
            try (LocalArtifactPort.IncomingSink sink = runtime.artifacts()
                    .beginIncoming("acceptance-ec-seed-" + generation, artifact)) {
                for (int offset = 0; offset < shards[index].length; offset += 65_536) {
                    int count = Math.min(65_536, shards[index].length - offset);
                    sink.accept(ByteBuffer.wrap(shards[index], offset, count));
                }
                sink.publish();
            } catch (IOException failure) {
                throw new IllegalStateException("cannot stage acceptance EC shard", failure);
            }
        }
    }

    private void applyLocalFaults(
            ClusterNodeRuntime runtime,
            ClusterProfileProperties properties,
            AcceptanceEcFaultState state,
            int generation,
            ObjectReferenceGeneration reference) {
        List<Integer> selected = generation == 11 ? List.of(0) : List.of(0, 1, 2);
        FaultBlastRadius radius = generation == 11
                ? FaultBlastRadius.RECOVERABLE : FaultBlastRadius.EXPECT_BLOCKED;
        String planId = "acceptance-ec-read-" + generation;
        String operation = "acceptance-ec-read-fault-" + generation;
        List<CommittedEcShardTarget> targets = selected.stream()
                .map(index -> target(reference, index)).toList();
        List<FaultRule> rules = new ArrayList<>();
        for (int index = 0; index < targets.size(); index++) {
            rules.add(FaultRule.unavailable(planId + "-rule-" + index,
                    operation, targets.get(index)));
        }
        FaultPlan plan = FaultPlan.create(planId, radius, false, 16, 32, rules);
        Map<String, String> hashes = Map.of(A.toString(), plan.canonicalHash(),
                B.toString(), plan.canonicalHash(), C.toString(), plan.canonicalHash());
        DeterministicStorageFaultInjectionPort port =
                (DeterministicStorageFaultInjectionPort) FaultInjectionActivation.compose(
                        Set.of(FaultInjectionActivation.PROFILE), true, plan, hashes);
        state.addPort(port);
        FileLocalArtifactStore store = (FileLocalArtifactStore) runtime.artifacts();
        Path quarantine = properties.getRoots().getRuntime()
                .resolve("acceptance-ec-fault-quarantine");
        for (int index = 0; index < targets.size(); index++) {
            CommittedEcShardTarget target = targets.get(index);
            if (!target.nodeId().equals(runtime.localIdentity().toString())) continue;
            try {
                CommittedEcShardFaultAdapter adapter = new CommittedEcShardFaultAdapter(
                        port, store, runtime.localIdentity(), quarantine);
                state.addAdapter(adapter);
                FaultEvent event = new FaultEvent(planId + "-event-" + index,
                        operation,
                        FaultSemanticPoint
                                .AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE,
                        target);
                CommittedEcShardFaultAdapter.ActionResult result =
                        adapter.apply(reference, event).toCompletableFuture().join();
                if (result.outcomeCode() != FaultOutcomeCode.APPLIED) {
                    throw new IllegalStateException("acceptance EC fault was not applied");
                }
            } catch (IOException failure) {
                throw new IllegalStateException("cannot create acceptance EC fault adapter",
                        failure);
            }
        }
    }

    private static CommittedEcShardTarget target(
            ObjectReferenceGeneration reference,
            int shardIndex) {
        EcShardReference shard = reference.ecShards().stream()
                .filter(candidate -> candidate.shardIndex() == shardIndex)
                .findFirst().orElseThrow();
        return new CommittedEcShardTarget(reference.operationId(), reference.generation(),
                shard.stripeIndex(), shard.shardIndex(), shard.artifactId(),
                shard.location().toString(), shard.storedLength(), shard.sha256());
    }

    private static List<EcShardReference> references(int generation, byte[][] shards) {
        List<EcShardReference> references = new ArrayList<>();
        for (int index = 0; index < shards.length; index++) {
            references.add(new EcShardReference(0, index, index >= 4,
                    EcShardReference.STRIPE_BYTES,
                    index < 4 ? EcShardReference.SHARD_BYTES : 0,
                    artifact(generation, index), EcShardReference.SHARD_BYTES,
                    sha256(shards[index]), location(index)));
        }
        return List.copyOf(references);
    }

    private static byte[][] shards() {
        byte[] object = new byte[Math.toIntExact(EcShardReference.STRIPE_BYTES)];
        for (int offset = 0; offset < object.length; offset++) {
            object[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        if (!sha256(object).equals(OBJECT_SHA)) {
            throw new IllegalStateException("acceptance EC fixture SHA-256 differs");
        }
        int shardBytes = Math.toIntExact(EcShardReference.SHARD_BYTES);
        byte[][] data = new byte[EcShardReference.DATA_SHARDS][shardBytes];
        for (int index = 0; index < data.length; index++) {
            System.arraycopy(object, index * shardBytes, data[index], 0, shardBytes);
        }
        byte[][] parity = GaloisField256Codec.encodeParity(
                data, EcShardReference.PARITY_SHARDS);
        byte[][] result = new byte[EcShardReference.TOTAL_SHARDS][];
        System.arraycopy(data, 0, result, 0, data.length);
        System.arraycopy(parity, 0, result, data.length, parity.length);
        return result;
    }

    private static NodeIdentity location(int index) {
        return switch (index) {
            case 0, 3 -> A;
            case 1, 4 -> B;
            case 2, 5 -> C;
            default -> throw new IllegalArgumentException("invalid fixed EC shard index");
        };
    }

    private static String key(int generation) {
        return generation == 11 ? "evidence/2026/ec/read-one-stripe.bin"
                : "evidence/2026/ec/insufficient-survivors.bin";
    }

    private static String artifact(int generation, int shard) {
        return "ec-read-g" + generation + "-s0-shard-" + shard;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static final class AcceptanceEcFaultState implements AutoCloseable {
        private final List<CommittedEcShardFaultAdapter> adapters = new ArrayList<>();
        private final List<DeterministicStorageFaultInjectionPort> ports = new ArrayList<>();

        synchronized void addAdapter(CommittedEcShardFaultAdapter adapter) {
            adapters.add(adapter);
        }

        synchronized void addPort(DeterministicStorageFaultInjectionPort port) {
            ports.add(port);
        }

        synchronized List<String> evidence() {
            return ports.stream().flatMap(port -> port.evidence().stream())
                    .map(Object::toString).sorted().toList();
        }

        @Override public synchronized void close() {
            List<CommittedEcShardFaultAdapter> copy = new ArrayList<>(adapters);
            adapters.clear();
            Collections.reverse(copy);
            copy.forEach(CommittedEcShardFaultAdapter::close);
            ports.clear();
        }
    }
}
