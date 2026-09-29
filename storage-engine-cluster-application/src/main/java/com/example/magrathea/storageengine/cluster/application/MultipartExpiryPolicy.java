package com.example.magrathea.storageengine.cluster.application;

import java.util.Arrays;
import java.util.Objects;

/**
 * Consensus-committed cluster multipart expiry policy (ADR 0107).
 *
 * <p>The committed policy is the only source of idle-age eligibility on the
 * version-2 expiry path. Absence of a committed policy disables that path
 * entirely: the proposer skips the cycle and every version-2 command fails
 * closed. There is no local fallback and no voter-side default. The digest is
 * the SHA-256 over the canonical serialization of the same record with the
 * digest cleared, computed by the cluster protocol codec so this
 * transport-neutral record carries only the agreed policy identity.</p>
 */
public record MultipartExpiryPolicy(
        int policyVersion,
        long idleAgeSeconds,
        byte[] digest) {

    public static final int FIRST_POLICY_VERSION = 1;
    /** Operational bound: ten years, keeping every encoded value finite. */
    public static final long MAXIMUM_IDLE_AGE_SECONDS = 315_360_000L;
    public static final int DIGEST_LENGTH = 32;

    public MultipartExpiryPolicy {
        if (policyVersion < FIRST_POLICY_VERSION) {
            throw new IllegalArgumentException(
                    "multipart expiry policy version must start at "
                            + FIRST_POLICY_VERSION);
        }
        if (idleAgeSeconds < 1 || idleAgeSeconds > MAXIMUM_IDLE_AGE_SECONDS) {
            throw new IllegalArgumentException(
                    "multipart expiry idle age must be positive and bounded by "
                            + MAXIMUM_IDLE_AGE_SECONDS + " seconds");
        }
        Objects.requireNonNull(digest, "digest");
        if (digest.length != DIGEST_LENGTH) {
            throw new IllegalArgumentException(
                    "multipart expiry policy digest must be a SHA-256 of "
                            + DIGEST_LENGTH + " bytes");
        }
        digest = Arrays.copyOf(digest, DIGEST_LENGTH);
    }

    // Explicit value semantics: this JDK build generates record equals that
    // compares array components by reference, so the JLS-mandated deep
    // equality of the digest is implemented here.
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof MultipartExpiryPolicy that)) {
            return false;
        }
        return policyVersion == that.policyVersion
                && idleAgeSeconds == that.idleAgeSeconds
                && Arrays.equals(digest, that.digest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(policyVersion, idleAgeSeconds, Arrays.hashCode(digest));
    }
}
