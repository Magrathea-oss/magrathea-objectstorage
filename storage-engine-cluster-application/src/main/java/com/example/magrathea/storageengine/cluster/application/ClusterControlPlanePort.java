package com.example.magrathea.storageengine.cluster.application;

import java.util.Optional;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Reactive application port for consensus-owned cluster metadata. */
public interface ClusterControlPlanePort {
    Mono<MembershipSnapshot> membership();

    Mono<BucketNamespace> createBucket(String bucket);

    Mono<BucketNamespace> bucket(String bucket);

    default Flux<BucketNamespace> buckets() {
        return Flux.error(new UnsupportedOperationException("bucket listing is not implemented"));
    }

    Mono<ObjectReferenceGeneration> compareAndPublish(PublicationProposal proposal);

    /** Publishes one complete bounded EC layout after exact shard evidence validation. */
    default Mono<ObjectReferenceGeneration> compareAndPublishEc(EcPublicationProposal proposal) {
        return Mono.error(new UnsupportedOperationException(
                "distributed EC publication is not implemented"));
    }

    /** Atomically changes one current fixed-EC layout after all target copies are durable. */
    default Mono<ObjectReferenceGeneration> compareAndRebalanceEc(
            EcRebalanceProposal proposal) {
        return Mono.error(new UnsupportedOperationException(
                "distributed EC rebalance is not implemented"));
    }

    Mono<ObjectReferenceGeneration> objectReference(String bucket, String objectKey);

    /** Returns the latest active or deletion generation, or zero for a never-seen key. */
    default Mono<Long> objectGeneration(String bucket, String objectKey) {
        return objectReference(bucket, objectKey)
                .map(ObjectReferenceGeneration::generation)
                .onErrorResume(failure -> failure instanceof ControlPlaneException exception
                                && exception.code() == ControlPlaneException.Code.NOT_FOUND,
                        ignored -> Mono.just(0L));
    }

    /** Consensus-commits a logical deletion before the S3 success response. */
    default Mono<ObjectDeletionTombstone> deleteObject(ObjectDeleteProposal proposal) {
        return Mono.error(new UnsupportedOperationException(
                "cluster object deletion is not implemented"));
    }

    default Mono<ObjectDeletionTombstone> objectTombstone(String bucket, String objectKey) {
        return Mono.error(new UnsupportedOperationException(
                "cluster object tombstone lookup is not implemented"));
    }

    /** Compare-and-sets one multipart session transition in consensus. */
    default Mono<ClusterMultipartUploadState> saveMultipart(
            MultipartStateProposal proposal) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart state is not implemented"));
    }

    default Mono<ClusterMultipartUploadState> multipart(String uploadId) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart state is not implemented"));
    }

    default Flux<ClusterMultipartUploadState> multiparts(String bucketId) {
        return Flux.error(new UnsupportedOperationException(
                "cluster multipart state is not implemented"));
    }

    /** Lists every committed multipart upload in upload-ID order for expiry inspection. */
    default Flux<ClusterMultipartUploadState> multipartUploads() {
        return Flux.error(new UnsupportedOperationException(
                "cluster multipart enumeration is not implemented"));
    }

    /** Bounded, ordered multipart upload enumeration for maintenance workers. */
    default Mono<MultipartUploadPage> multipartUploadPage(MultipartUploadPageQuery query) {
        return Mono.error(new UnsupportedOperationException(
                "bounded cluster multipart enumeration is not implemented"));
    }

    /** Reads one upload's lifecycle metadata without transferring its part collection. */
    default Mono<ClusterMultipartUploadSummary> multipartSummary(String uploadId) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart summary lookup is not implemented"));
    }

    /** Bounded read-only page of committed part metadata within one upload. */
    default Mono<MultipartPartPage> multipartPartPage(MultipartPartPageQuery query) {
        return Mono.error(new UnsupportedOperationException(
                "bounded cluster multipart part enumeration is not implemented"));
    }

    /** Consensus-fences and durably aborts one expired cluster multipart upload. */
    default Mono<MultipartExpiryCommandResult> expireMultipart(
            MultipartExpiryCommands.Expire command) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart expiry is not implemented"));
    }

    /**
     * ADR 0107 version-2 expiry claim: eligibility is recomputed from committed
     * state under the committed idle-age policy; no caller activity is trusted.
     */
    default Mono<MultipartExpiryCommandResult> expireMultipartV2(
            MultipartExpiryCommands.ExpireV2 command) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart expiry v2 is not implemented"));
    }

    /** Commits the consensus multipart expiry policy (admin-only). */
    default Mono<MultipartExpiryPolicyCommitResult> commitMultipartExpiryPolicy(
            MultipartExpiryPolicyCommit commit) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart expiry policy commit is not implemented"));
    }

    /** Reads the consensus-committed multipart expiry policy, if any. */
    default Mono<Optional<MultipartExpiryPolicy>> committedMultipartExpiryPolicy() {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart expiry policy read is not implemented"));
    }

    /** Reads the committed expiry claim/result for one multipart upload. */
    default Mono<MultipartExpiryCommandResult> multipartExpiry(String uploadId) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart expiry is not implemented"));
    }

    /** Atomically installs one permanent EC artifact/location tombstone and cleanup job. */
    default Mono<EcCleanupJob> retireEcArtifact(EcCleanupCommands.Retire command) {
        return Mono.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    default Mono<EcCleanupJob> claimEcCleanup(EcCleanupCommands.Claim command) {
        return Mono.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    default Mono<EcCleanupJob> authorizeEcCleanup(
            EcCleanupCommands.AuthorizeDeletion command) {
        return Mono.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    default Mono<EcCleanupJob> completeEcCleanup(EcCleanupCommands.Complete command) {
        return Mono.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    default Mono<EcCleanupJob> blockEcCleanup(EcCleanupCommands.Block command) {
        return Mono.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    default Mono<EcCleanupJob> ecCleanupJob(EcArtifactRetirementId jobId) {
        return ecCleanupJob(jobId,
                EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
    }

    /** Version-isolated cleanup lookup; version 1 remains the historical default. */
    default Mono<EcCleanupJob> ecCleanupJob(
            EcArtifactRetirementId jobId, int representationVersion) {
        return Mono.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    default Flux<EcCleanupJob> ecCleanupJobs(EcCleanupJobQuery query) {
        return Flux.error(new UnsupportedOperationException("EC cleanup is not implemented"));
    }

    /** Bounded read-only page of current references in canonical namespace-key order. */
    default Mono<ReferencePage> currentReferences(ReferencePageQuery query) {
        return Mono.error(new UnsupportedOperationException(
                "current-reference paging is not implemented"));
    }

    /** Acquires or higher-term-replaces one finite cluster maintenance cycle lease. */
    default Mono<MaintenanceCycleCommandResult> acquireMaintenanceCycle(
            MaintenanceCycleCommands.Acquire command) {
        return Mono.error(new UnsupportedOperationException(
                "cluster maintenance cycle leases are not implemented"));
    }

    /** Explicitly replaces only the cited expired token for a later due identity. */
    default Mono<MaintenanceCycleCommandResult> recoverExpiredMaintenanceCycle(
            MaintenanceCycleCommands.RecoverExpired command) {
        return Mono.error(new UnsupportedOperationException(
                "cluster maintenance cycle expiry recovery is not implemented"));
    }

    /** Completes only the exact active term/token lease. */
    default Mono<MaintenanceCycleCommandResult> completeMaintenanceCycle(
            MaintenanceCycleCommands.Complete command) {
        return Mono.error(new UnsupportedOperationException(
                "cluster maintenance cycle leases are not implemented"));
    }

    /** Returns the current committed lease for one task. */
    default Mono<MaintenanceCycleLease> maintenanceCycleLease(String taskId) {
        return Mono.error(new UnsupportedOperationException(
                "cluster maintenance cycle leases are not implemented"));
    }

    /** Ensures one canonical job after consensus validates the exact current reference and target. */
    default Mono<RepairCommandResult> ensureRepair(RepairCommands.Ensure command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairJob> repairJob(RepairJobId jobId) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Flux<RepairJob> repairJobs(RepairJobQuery query) {
        return Flux.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> claimRepair(RepairCommands.Claim command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> renewRepair(RepairCommands.Renew command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> retryRepair(RepairCommands.Retry command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> blockRepair(RepairCommands.Block command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> succeedRepair(RepairCommands.Succeed command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> obsoleteRepair(RepairCommands.Obsolete command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }

    default Mono<RepairCommandResult> reevaluateRepair(RepairCommands.Reevaluate command) {
        return Mono.error(new UnsupportedOperationException("repair control is not implemented"));
    }
}
