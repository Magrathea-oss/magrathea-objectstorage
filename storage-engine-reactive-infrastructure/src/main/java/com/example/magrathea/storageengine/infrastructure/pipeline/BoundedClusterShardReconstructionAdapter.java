package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.cluster.application.ClusterEcGeometry;
import com.example.magrathea.storageengine.cluster.application.ClusterEcShardReconstructionPort;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

/** Bounded GF(256) reconstruction for one authoritative geometry-bound EC stripe. */
public final class BoundedClusterShardReconstructionAdapter
        implements ClusterEcShardReconstructionPort {
    private final Scheduler scheduler;

    public BoundedClusterShardReconstructionAdapter(Scheduler scheduler) {
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    }

    @Override
    public Mono<byte[]> reconstruct(
            ObjectReferenceGeneration reference,
            EcShardReference target,
            List<Survivor> survivors) {
        return Mono.fromCallable(() -> {
                    ClusterEcGeometry geometry = reference.ecGeometry()
                            .requireThreeNodeSurvivability();
                    byte[][] shards = decode(reference, survivors, target.shardIndex());
                    if (!target.parity()) return shards[target.shardIndex()];
                    byte[][] data = Arrays.copyOf(shards, geometry.dataShards());
                    return GaloisField256Codec.encodeParity(data, geometry.parityShards())
                            [target.shardIndex() - geometry.dataShards()];
                })
                .subscribeOn(scheduler);
    }

    @Override
    public Mono<byte[]> reconstructLogicalStripe(
            ObjectReferenceGeneration reference,
            List<Survivor> survivors) {
        return Mono.fromCallable(() -> {
                    ClusterEcGeometry geometry = reference.ecGeometry()
                            .requireThreeNodeSurvivability();
                    byte[][] shards = decode(reference, survivors, -1);
                    int logicalLength = Math.toIntExact(reference.length());
                    if (logicalLength < 1 || logicalLength > geometry.stripeBytes()) {
                        throw new IllegalArgumentException(
                                "clustered EC read requires exactly one configured logical stripe");
                    }
                    byte[] logical = new byte[logicalLength];
                    int offset = 0;
                    for (int index = 0; index < geometry.dataShards()
                            && offset < logical.length; index++) {
                        int count = Math.min(shards[index].length, logical.length - offset);
                        System.arraycopy(shards[index], 0, logical, offset, count);
                        offset += count;
                    }
                    if (!sha256(logical).equals(reference.sha256())) {
                        throw new IllegalArgumentException(
                                "reconstructed logical stripe differs from committed SHA-256");
                    }
                    return logical;
                })
                .subscribeOn(scheduler);
    }

    private static byte[][] decode(
            ObjectReferenceGeneration reference,
            List<Survivor> survivors,
            int excludedTarget) {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(survivors, "survivors");
        if (!reference.erasureCoded()) {
            throw new IllegalArgumentException("authoritative EC reference is required");
        }
        ClusterEcGeometry geometry = reference.ecGeometry().requireThreeNodeSurvivability();
        if (reference.ecShards().size() != geometry.totalShards()
                || survivors.size() != geometry.dataShards()) {
            throw new IllegalArgumentException(
                    geometry.identity() + " requires exactly k authoritative survivors");
        }
        byte[][] shards = new byte[geometry.totalShards()][];
        int[] selected = new int[geometry.dataShards()];
        for (int index = 0; index < survivors.size(); index++) {
            Survivor survivor = survivors.get(index);
            EcShardReference committed = reference.ecShards().stream()
                    .filter(candidate -> candidate.geometry().equals(geometry)
                            && candidate.stripeIndex()
                                    == survivor.reference().stripeIndex()
                            && candidate.shardIndex()
                                    == survivor.reference().shardIndex())
                    .findFirst().orElse(null);
            byte[] bytes = survivor.bytes();
            if (committed == null || !committed.equals(survivor.reference())
                    || committed.shardIndex() == excludedTarget
                    || bytes.length != EcShardReference.SHARD_BYTES
                    || !sha256(bytes).equals(committed.sha256())
                    || shards[committed.shardIndex()] != null) {
                throw new IllegalArgumentException("invalid bounded survivor set");
            }
            selected[index] = committed.shardIndex();
            shards[selected[index]] = bytes;
        }
        GaloisField256Codec.reconstructMissingData(shards, selected,
                geometry.dataShards(), Math.toIntExact(EcShardReference.SHARD_BYTES));
        return shards;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }
}
