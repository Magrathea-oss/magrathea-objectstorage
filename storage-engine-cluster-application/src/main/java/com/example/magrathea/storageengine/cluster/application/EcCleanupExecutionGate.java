package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Deterministic interruption boundary around the irreversible cleanup side effect. */
@FunctionalInterface
public interface EcCleanupExecutionGate {
    enum Checkpoint {
        DELETION_AUTHORIZED_BEFORE_DELETE,
        DELETE_DURABLE_BEFORE_COMPLETION
    }

    Mono<Void> await(Checkpoint checkpoint, EcCleanupJob job);

    static EcCleanupExecutionGate open() {
        return (checkpoint, job) -> Mono.empty();
    }
}
