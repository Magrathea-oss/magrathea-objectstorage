package com.example.magrathea.s3api.security;

import java.nio.file.Path;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Lock-free committed-prefix evidence for bounded, read-only security-audit verification.
 *
 * <p>The foreground audit writer publishes a new immutable snapshot only after all bytes of an
 * append have completed. Health observation may pin that byte boundary without acquiring the
 * writer monitor. The snapshot grants no append, rotation, retention, truncation, or repair
 * authority.</p>
 */
public interface S3SecurityAuditCommitSource {

    String GENESIS_SHA256 =
            "0000000000000000000000000000000000000000000000000000000000000000";

    AuditCommitSnapshot committedSnapshot();

    record AuditCommitSnapshot(
            Path file,
            UUID sourceSession,
            long contentGeneration,
            long committedBytes,
            String committedTailSha256) {

        private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

        public AuditCommitSnapshot {
            file = Objects.requireNonNull(file, "audit file must not be null")
                    .toAbsolutePath().normalize();
            sourceSession = Objects.requireNonNull(
                    sourceSession, "audit source session must not be null");
            if (contentGeneration < 0) {
                throw new IllegalArgumentException(
                        "audit content generation must not be negative");
            }
            if (committedBytes < 0) {
                throw new IllegalArgumentException(
                        "audit committed bytes must not be negative");
            }
            committedTailSha256 = Objects.requireNonNull(
                    committedTailSha256,
                    "audit committed tail hash must not be null");
            if (!SHA256.matcher(committedTailSha256).matches()) {
                throw new IllegalArgumentException(
                        "audit committed tail hash must be lowercase SHA-256");
            }
            if (committedBytes == 0
                    && !GENESIS_SHA256.equals(committedTailSha256)) {
                throw new IllegalArgumentException(
                        "empty audit prefix must use the genesis hash");
            }
        }
    }
}
