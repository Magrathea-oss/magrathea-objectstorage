package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Optional deterministic acceptance checkpoint; production uses the non-blocking default. */
@FunctionalInterface
public interface ClusterDiscoveryCheckpoint {
    Mono<Void> afterDamagedTarget(
            MaintenanceCycleFence fence,
            ObjectReferenceGeneration reference,
            NodeIdentity target);

    static ClusterDiscoveryCheckpoint none() {
        return (fence, reference, target) -> Mono.empty();
    }
}
