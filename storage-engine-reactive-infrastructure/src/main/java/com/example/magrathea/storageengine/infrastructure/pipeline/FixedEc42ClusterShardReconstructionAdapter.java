package com.example.magrathea.storageengine.infrastructure.pipeline;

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

/** Bounded GF(256) adapter for one consensus-bound fixed EC 4+2 stripe. */
public final class FixedEc42ClusterShardReconstructionAdapter
        implements ClusterEcShardReconstructionPort {
    private final Scheduler scheduler;

    public FixedEc42ClusterShardReconstructionAdapter(Scheduler scheduler) {
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
    }

    @Override
    public Mono<byte[]> reconstruct(
            ObjectReferenceGeneration reference,
            EcShardReference target,
            List<Survivor> survivors) {
        return Mono.fromCallable(() -> {
                    byte[][] shards = decode(reference, survivors, target.shardIndex());
                    if (!target.parity()) return shards[target.shardIndex()];
                    byte[][] data = Arrays.copyOf(shards, EcShardReference.DATA_SHARDS);
                    return GaloisField256Codec.encodeParity(
                            data, EcShardReference.PARITY_SHARDS)
                            [target.shardIndex() - EcShardReference.DATA_SHARDS];
                })
                .subscribeOn(scheduler);
    }

    @Override
    public Mono<byte[]> reconstructLogicalStripe(
            ObjectReferenceGeneration reference,
            List<Survivor> survivors) {
        return Mono.fromCallable(() -> {
                    byte[][] shards = decode(reference, survivors, -1);
                    int logicalLength = Math.toIntExact(reference.length());
                    if (logicalLength < 1 || logicalLength > EcShardReference.STRIPE_BYTES) {
                        throw new IllegalArgumentException(
                                "fixed clustered EC read requires exactly one logical stripe");
                    }
                    byte[] logical = new byte[logicalLength];
                    int offset = 0;
                    for (int index = 0; index < EcShardReference.DATA_SHARDS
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
        if (!reference.erasureCoded()
                || reference.ecShards().size() != EcShardReference.TOTAL_SHARDS
                || survivors.size() != EcShardReference.DATA_SHARDS) {
            throw new IllegalArgumentException(
                    "exact fixed EC 4+2 stripe and four survivors required");
        }
        byte[][] shards = new byte[EcShardReference.TOTAL_SHARDS][];
        int[] selected = new int[EcShardReference.DATA_SHARDS];
        for (int i = 0; i < survivors.size(); i++) {
            Survivor survivor = survivors.get(i);
            EcShardReference committed = reference.ecShards().stream()
                    .filter(candidate -> candidate.stripeIndex()
                                    == survivor.reference().stripeIndex()
                            && candidate.shardIndex() == survivor.reference().shardIndex())
                    .findFirst().orElse(null);
            byte[] bytes = survivor.bytes();
            if (committed == null || !committed.equals(survivor.reference())
                    || committed.shardIndex() == excludedTarget
                    || bytes.length != EcShardReference.SHARD_BYTES
                    || !sha256(bytes).equals(committed.sha256())
                    || shards[committed.shardIndex()] != null) {
                throw new IllegalArgumentException("invalid bounded survivor set");
            }
            selected[i] = committed.shardIndex();
            shards[selected[i]] = bytes;
        }
        GaloisField256Codec.reconstructMissingData(
                shards, selected, EcShardReference.DATA_SHARDS,
                Math.toIntExact(EcShardReference.SHARD_BYTES));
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
