package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Driven port that obtains a finite signed-voter proof for one exact maintenance command. */
public interface MaintenanceTimeProofSource {
    Mono<MaintenanceTimeProof> prove(MaintenanceTimeChallenge challenge);

    /**
     * ADR 0107 version-2 proof for an expiry claim: at least two (up to the
     * voter ceiling) signed attestations over the deterministic protobuf
     * serialization of the policy-bound challenge.
     */
    default Mono<MaintenanceTimeProofV2> proveV2(MaintenanceTimeChallengeV2 challenge) {
        return Mono.error(new UnsupportedOperationException(
                "maintenance time proof v2 is not implemented"));
    }
}
