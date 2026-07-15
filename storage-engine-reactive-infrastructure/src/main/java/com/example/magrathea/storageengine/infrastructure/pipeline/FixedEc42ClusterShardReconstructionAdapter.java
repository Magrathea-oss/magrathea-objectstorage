package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.cluster.application.ClusterEcShardReconstructionPort;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;

import java.util.List;
import java.util.Objects;

/** Bounded GF(256) adapter for one consensus-bound fixed EC 4+2 shard repair. */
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
        return Mono.fromCallable(() -> reconstructNow(reference, target, survivors))
                .subscribeOn(scheduler);
    }

    private static byte[] reconstructNow(
            ObjectReferenceGeneration reference,
            EcShardReference target,
            List<Survivor> survivors) {
        Objects.requireNonNull(reference, "reference");
        Objects.requireNonNull(target, "target");
        if (!reference.erasureCoded() || reference.ecShards().size() != EcShardReference.TOTAL_SHARDS
                || survivors.size() != EcShardReference.DATA_SHARDS) {
            throw new IllegalArgumentException("exact fixed EC 4+2 stripe and four survivors required");
        }
        byte[][] shards = new byte[EcShardReference.TOTAL_SHARDS][];
        int[] selected = new int[EcShardReference.DATA_SHARDS];
        for (int i = 0; i < survivors.size(); i++) {
            Survivor survivor = survivors.get(i);
            if (survivor.reference().stripeIndex() != target.stripeIndex()
                    || survivor.reference().shardIndex() == target.shardIndex()
                    || survivor.bytes().length != EcShardReference.SHARD_BYTES
                    || shards[survivor.reference().shardIndex()] != null) {
                throw new IllegalArgumentException("invalid bounded survivor set");
            }
            selected[i] = survivor.reference().shardIndex();
            shards[selected[i]] = survivor.bytes();
        }
        GaloisField256Codec.reconstructMissingData(
                shards, selected, EcShardReference.DATA_SHARDS,
                Math.toIntExact(EcShardReference.SHARD_BYTES));
        if (!target.parity()) return shards[target.shardIndex()];
        byte[][] data = new byte[EcShardReference.DATA_SHARDS][];
        System.arraycopy(shards, 0, data, 0, data.length);
        return GaloisField256Codec.encodeParity(data, EcShardReference.PARITY_SHARDS)
                [target.shardIndex() - EcShardReference.DATA_SHARDS];
    }
}
