package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Optional orchestration checkpoint for observing or fencing an authoritative EC read. */
@FunctionalInterface
public interface ClusterEcReadCheckpoint {
    enum Point {
        BEFORE_SURVIVOR_COLLECTION,
        BEFORE_CANDIDATE_READ,
        AFTER_CANDIDATE_READ,
        BEFORE_RECONSTRUCTION,
        BEFORE_RESULT_RELEASE
    }

    Mono<Void> await(
            Point point,
            ObjectReferenceGeneration reference,
            EcShardReference candidate);

    /** Returns transport evidence for exact committed-identity validation. */
    default Mono<EcShardReference> evidence(
            ObjectReferenceGeneration reference,
            EcShardReference candidate) {
        return Mono.just(candidate);
    }

    static ClusterEcReadCheckpoint none() {
        return (point, reference, candidate) -> Mono.empty();
    }
}
