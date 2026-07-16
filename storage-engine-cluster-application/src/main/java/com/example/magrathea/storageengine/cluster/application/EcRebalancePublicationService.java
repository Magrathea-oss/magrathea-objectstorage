package com.example.magrathea.storageengine.cluster.application;

import reactor.core.publisher.Mono;

/** Validates every exact target obligation before one bounded consensus transition. */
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
        boolean fixed = proposal.targetShards().stream()
                .allMatch(EcShardReference::fixedEc42);
        if (!fixed && !ClusterEcRebalanceCoordinator.exactParameterizedEc34Transition(
                proposal.observedReference(), proposal.targetShards())) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "rebalance accepts fixed EC 4+2 or the exact bounded EC 3+4 swap");
        }
        if (!fixed && (proposal.observedReference().generation()
                        != proposal.priorGeneration()
                || !proposal.observedReference().bucket().equals(proposal.bucket())
                || !proposal.observedReference().objectKey().equals(proposal.objectKey())
                || proposal.observedReference().length() != proposal.objectLength()
                || !proposal.observedReference().sha256().equals(proposal.objectSha256())
                || !proposal.observedReference().topologyEpoch()
                        .equals(proposal.topologyEpoch())
                || !proposal.observedReference().policyEpoch().equals(proposal.policyEpoch())
                || !proposal.observedReference().metadata().equals(proposal.metadata()))) {
            throw new ControlPlaneException(
                    ControlPlaneException.Code.INVALID_ACKNOWLEDGEMENT,
                    "parameterized rebalance proposal contradicts its complete observed reference");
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
                validated.topologyEpoch(), validated.policyEpoch(),
                proposal.observedReference(), validated.shards(),
                validated.acknowledgements(), validated.metadata());
    }
}
