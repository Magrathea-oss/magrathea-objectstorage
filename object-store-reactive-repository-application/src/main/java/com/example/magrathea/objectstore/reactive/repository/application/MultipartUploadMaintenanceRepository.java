package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Bounded maintenance access to durable multipart-upload authority.
 *
 * <p>The S3 request path continues to use the command/query repositories. This separate port lets
 * the lifecycle-owned health worker seek a finite canonical page and atomically claim an expired
 * active upload without relying on a request-fed queue. A claim durably transitions eligible
 * authority to aborted before any adapter-local part artifact is deleted.</p>
 */
public interface MultipartUploadMaintenanceRepository {

    /** Emits at most {@code limit} durable states in upload-id order after the opaque cursor. */
    Flux<MultipartUpload> findMaintenancePageAfter(
            Optional<UploadId> afterExclusive, long limit);

    /** Re-reads current authority and atomically claims it against the strict expiry cutoff. */
    Mono<ExpiryClaim> claimExpired(UploadId uploadId, Instant cutoffExclusive);

    /**
     * Proves whether exact committed upload authority exists while holding the repository's
     * per-upload state boundary. An unreadable committed document is distinct from absence and
     * must fail state-free cleanup closed.
     */
    Mono<AuthorityEvidence> inspectAuthority(UploadId uploadId);

    enum AuthorityEvidence {
        PRESENT,
        ABSENT,
        UNREADABLE
    }

    enum ClaimOutcome {
        CLAIMED_EXPIRED,
        TERMINAL,
        NOT_EXPIRED,
        NOT_FOUND
    }

    record ExpiryClaim(ClaimOutcome outcome, Optional<MultipartUpload> upload) {
        public ExpiryClaim {
            Objects.requireNonNull(outcome, "outcome must not be null");
            upload = Objects.requireNonNull(upload, "upload must not be null");
            if ((outcome == ClaimOutcome.NOT_FOUND) != upload.isEmpty()) {
                throw new IllegalArgumentException(
                        "only a not-found multipart expiry claim may omit upload authority");
            }
        }

        public static ExpiryClaim found(
                ClaimOutcome outcome, MultipartUpload upload) {
            if (outcome == ClaimOutcome.NOT_FOUND) {
                throw new IllegalArgumentException(
                        "not-found multipart expiry claim cannot carry upload authority");
            }
            return new ExpiryClaim(outcome, Optional.of(upload));
        }

        public static ExpiryClaim notFound() {
            return new ExpiryClaim(ClaimOutcome.NOT_FOUND, Optional.empty());
        }
    }
}
