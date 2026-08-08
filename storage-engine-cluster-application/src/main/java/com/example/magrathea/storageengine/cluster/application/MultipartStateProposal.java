package com.example.magrathea.storageengine.cluster.application;

/** Compare-and-set proposal for one consensus-owned multipart session transition. */
public record MultipartStateProposal(
        long expectedRevision,
        String operationId,
        ClusterMultipartUploadState desiredState) {

    public MultipartStateProposal {
        if (expectedRevision < 0) {
            throw new IllegalArgumentException("expected multipart revision cannot be negative");
        }
        if (operationId == null || operationId.isBlank()) {
            throw new IllegalArgumentException("multipart operation ID is required");
        }
        if (desiredState == null) {
            throw new IllegalArgumentException("desired multipart state is required");
        }
        if (desiredState.revision() != expectedRevision + 1) {
            throw new IllegalArgumentException(
                    "desired multipart revision must immediately follow expected revision");
        }
    }
}
