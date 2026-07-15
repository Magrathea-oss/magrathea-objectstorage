package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Deterministic side-effect boundaries for bounded rebalance interruption evidence. */
@FunctionalInterface
public interface EcRebalanceExecutionGate {
    enum Checkpoint {
        MOVED_SHARDS_DURABLE_BEFORE_PUBLICATION,
        BEFORE_REFERENCE_PUBLICATION,
        REFERENCE_COMMITTED_BEFORE_ACKNOWLEDGEMENT
    }

    Mono<Void> await(Checkpoint checkpoint, EcRebalanceProposal proposal);

    static EcRebalanceExecutionGate open() {
        return (checkpoint, proposal) -> Mono.empty();
    }
}
