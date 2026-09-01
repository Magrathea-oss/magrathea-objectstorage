package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Driven port that obtains a finite signed-voter proof for one exact maintenance command. */
@FunctionalInterface
public interface MaintenanceTimeProofSource {
    Mono<MaintenanceTimeProof> prove(MaintenanceTimeChallenge challenge);
}
