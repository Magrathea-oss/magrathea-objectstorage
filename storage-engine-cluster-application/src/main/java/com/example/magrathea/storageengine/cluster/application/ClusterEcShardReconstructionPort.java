package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

import java.util.Arrays;
import java.util.List;

/** Bounded application port for reconstructing one exact committed EC 4+2 shard. */
public interface ClusterEcShardReconstructionPort {
    Mono<byte[]> reconstruct(
            ObjectReferenceGeneration reference,
            EcShardReference target,
            List<Survivor> survivors);

    /** Reconstructs and verifies the exact logical bytes of one fixed current stripe. */
    Mono<byte[]> reconstructLogicalStripe(
            ObjectReferenceGeneration reference,
            List<Survivor> survivors);

    record Survivor(EcShardReference reference, byte[] bytes) {
        public Survivor {
            if (reference == null) throw new IllegalArgumentException("shard reference is required");
            if (bytes == null) throw new IllegalArgumentException("survivor bytes are required");
            bytes = Arrays.copyOf(bytes, bytes.length);
        }

        @Override
        public byte[] bytes() {
            return Arrays.copyOf(bytes, bytes.length);
        }
    }
}
