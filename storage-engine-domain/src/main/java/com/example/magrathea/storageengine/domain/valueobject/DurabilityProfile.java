package com.example.magrathea.storageengine.domain.valueobject;

/**
 * Per-policy filesystem durability profile governing write-acknowledgment synchronization
 * barriers (ADR 0122, ADR 0133).
 *
 * <ul>
 *   <li>{@link #ASYNC_VERIFIED} — Default fast-path: single-pass asynchronous write +
 *       64-KiB readback SHA-256 verification + atomic sidecar-first rename with zero
 *       request-time {@code FileChannel.force} calls (preserves ADR 0109 throughput).</li>
 *   <li>{@link #GROUP_COMMIT_FSYNC} — Opt-in group-commit durability: forces temporary
 *       data/metadata descriptors ({@code fdatasync}, {@code force(false)}) and coalesces
 *       concurrent parent-directory {@code fsync} operations into ordered generations.</li>
 *   <li>{@link #STRICT_FSYNC} — Opt-in strict synchronous crash-consistency boundary for
 *       WORM, regulated, or compliance policies: forces payload, checksum sidecar, manifest,
 *       latest reference, and every mutated parent directory with {@code force(true)} before
 *       returning {@code 200 OK}.</li>
 * </ul>
 */
public enum DurabilityProfile {
    ASYNC_VERIFIED,
    GROUP_COMMIT_FSYNC,
    STRICT_FSYNC;

    public boolean requiresSyncBarriers() {
        return this != ASYNC_VERIFIED;
    }
}
