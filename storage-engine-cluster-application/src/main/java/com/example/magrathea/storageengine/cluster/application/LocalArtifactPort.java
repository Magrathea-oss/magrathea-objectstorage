package com.example.magrathea.storageengine.cluster.application;

import java.io.IOException;
import java.nio.ByteBuffer;

/** Local immutable-artifact boundary used by data-plane infrastructure, independent of gRPC. */
public interface LocalArtifactPort {
    Source openPublished(String artifactId) throws IOException;
    boolean publishedExists(String artifactId);
    ArtifactProbe probePublished(String artifactId, long expectedLength, String expectedSha256)
            throws IOException;
    Sink beginUnpublished(TransferRequest request) throws IOException;
    RepairSink beginRepair(TransferRequest request, RepairToken token) throws IOException;
    IncomingSink beginIncoming(String operationId, String artifactId) throws IOException;

    /**
     * Deletes only the exact immutable artifact named by a consensus-committed object
     * tombstone. Callers must obtain the tombstone from the control-plane port and must
     * recheck that it still names the retired generation before invoking local deletion.
     */
    default CleanupDeleteResult deleteRetiredObject(
            ObjectDeletionTombstone tombstone) throws IOException {
        throw new UnsupportedOperationException(
                "consensus-authorized object artifact deletion is not implemented");
    }

    /** Deletes only an exact artifact under a consensus-issued permanent-retirement token. */
    default CleanupDeleteResult deleteRetired(
            String artifactId, long expectedLength, String expectedSha256,
            CleanupDeletionToken token) throws IOException {
        throw new UnsupportedOperationException("retired artifact deletion is not implemented");
    }

    record CleanupDeletionToken(
            EcArtifactRetirementId jobId, long claimGeneration, String value,
            int representationVersion) {
        public CleanupDeletionToken {
            if (jobId == null || claimGeneration < 1 || value == null || value.isBlank()) {
                throw new IllegalArgumentException("complete cleanup deletion token is required");
            }
            String expected = EcCleanupCommands.canonicalDeletionToken(
                    jobId, claimGeneration, representationVersion);
            if (!expected.equals(value)) {
                throw new IllegalArgumentException("cleanup deletion token is not canonical");
            }
        }

        /** Historical fixed cleanup token. */
        public CleanupDeletionToken(EcArtifactRetirementId jobId,
                                    long claimGeneration, String value) {
            this(jobId, claimGeneration, value,
                    EcArtifactRetirement.FIXED_REPRESENTATION_VERSION);
        }

        public static CleanupDeletionToken parameterized(
                EcArtifactRetirementId jobId, long claimGeneration, String value) {
            return new CleanupDeletionToken(jobId, claimGeneration, value,
                    EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
        }
    }

    record CleanupDeleteResult(
            boolean alreadyMissing,
            long deletedLength,
            String deletedSha256,
            boolean parentDirectorySyncConfirmed) {
        public CleanupDeleteResult {
            if (deletedLength < 0 || deletedSha256 == null) {
                throw new IllegalArgumentException("cleanup deletion evidence is invalid");
            }
            if (alreadyMissing && (deletedLength != 0 || !deletedSha256.isEmpty()
                    || !parentDirectorySyncConfirmed)) {
                throw new IllegalArgumentException(
                        "confirmed absence requires zero deletion facts and a synced parent directory");
            }
            if (!alreadyMissing && !deletedSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException(
                        "confirmed unlink requires a lowercase SHA-256 digest");
            }
        }
    }

    record RepairToken(RepairJobId jobId, long claimGeneration) {
        public RepairToken {
            if (jobId == null) throw new IllegalArgumentException("repair job ID is required");
            if (claimGeneration < 1) {
                throw new IllegalArgumentException("claim generation must be positive");
            }
        }
    }

    record ArtifactProbe(Status status, long actualLength, String actualSha256) {
        public enum Status { MISSING, EXACT, INVALID }

        public ArtifactProbe {
            if (status == null) throw new IllegalArgumentException("probe status is required");
            if (actualLength < -1) throw new IllegalArgumentException("actual length is invalid");
            actualSha256 = actualSha256 == null ? "" : actualSha256;
        }

        public boolean exact() { return status == Status.EXACT; }
    }

    interface Source extends AutoCloseable {
        int read(ByteBuffer target) throws IOException;
        long length();
        @Override void close() throws IOException;
    }

    interface IncomingSink extends AutoCloseable {
        void accept(ByteBuffer bytes) throws IOException;
        IncomingArtifact publish() throws IOException;
        void abort();
        @Override void close() throws IOException;
    }

    record IncomingArtifact(PreparedArtifact artifact, String md5) {
        public IncomingArtifact {
            if (artifact == null) throw new IllegalArgumentException("prepared artifact is required");
            if (md5 == null || !md5.matches("[0-9a-f]{32}")) {
                throw new IllegalArgumentException("lowercase MD5 is required");
            }
        }
    }

    interface Sink extends AutoCloseable {
        void accept(long offset, ByteBuffer bytes) throws IOException;
        TransferResult publish() throws IOException;
        void abort();
        @Override void close() throws IOException;
    }

    /** Token-specific repair staging; verification and durable replacement are separate fences. */
    interface RepairSink extends AutoCloseable {
        void accept(long offset, ByteBuffer bytes) throws IOException;
        TransferResult verify() throws IOException;
        TransferResult publishVerified() throws IOException;
        void abort();
        @Override void close() throws IOException;
    }
}
