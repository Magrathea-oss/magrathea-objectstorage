package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Validates six exact target obligations before one consensus placement transition. */
public final class EcRebalancePublicationService {
    private final ClusterControlPlanePort controlPlane;

    public EcRebalancePublicationService(ClusterControlPlanePort controlPlane) {
        this.controlPlane = java.util.Objects.requireNonNull(controlPlane, "controlPlane");
    }

    public Mono<ObjectReferenceGeneration> publish(EcRebalanceProposal proposal) {
        return Mono.defer(() -> controlPlane.compareAndRebalanceEc(validate(proposal)));
    }

    public static EcRebalanceProposal validate(EcRebalanceProposal proposal) {
        java.util.Objects.requireNonNull(proposal, "proposal");
        if (proposal.targetShards().stream().anyMatch(shard -> !shard.fixedEc42())) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "current rebalance lifecycle accepts only EC_4_2");
        }
        EcPublicationProposal validated = EcReferencePublicationService.validate(
                new EcPublicationProposal(proposal.bucket(), proposal.objectKey(),
                        proposal.priorGeneration(), proposal.operationId(),
                        proposal.objectLength(), proposal.objectSha256(),
                        proposal.topologyEpoch(), proposal.policyEpoch(),
                        proposal.targetShards(), proposal.acknowledgements(),
                        proposal.metadata()));
        return new EcRebalanceProposal(validated.bucket(), validated.objectKey(),
                validated.priorGeneration(), validated.operationId(),
                validated.objectLength(), validated.objectSha256(),
                validated.topologyEpoch(), validated.policyEpoch(), validated.shards(),
                validated.acknowledgements(), validated.metadata());
    }
}
