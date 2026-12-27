package com.example.magrathea.storageengine.application.pipeline;

import java.nio.file.Path;
import java.util.Optional;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import reactor.core.publisher.Mono;

/**
 * Application port for persisting a processed StorageUnit to durable storage.
 *
 * This is the single point in the pipeline that uses instanceof/pattern matching
 * to distinguish unit subtypes (FileUnit, ChunkUnit, ECStripeUnit, PartUnit).
 * No other step or pipeline component needs to know the concrete type.
 *
 * The Flux<DataBuffer> inside unit.data() is consumed exactly once by the implementation.
 * Implementations must perform atomic writes (temp file + rename) and compute a
 * content hash (SHA-256) incrementally while streaming — no full materialisation.
 */
public interface StorePort {
    Mono<StorageTrace> write(StorageUnit unit);

    /**
     * Writes with the per-write {@link TransformBoundaryEvidence} accumulator. The store
     * completes the CRYPT descriptor's encoded side from the ciphertext it writes and reads
     * the already-complete COMPRESS descriptor from the accumulator (no reconstruction).
     */
    default Mono<StorageTrace> write(
            StorageUnit unit, TransformBoundaryEvidence evidence) {
        return write(unit);
    }

    /**
     * Descriptor for an already-persisted local multipart part file eligible for zero-copy
     * manifest stitching when no whole-object transform step is active.
     */
    record PrepersistedPart(Path sourceFile, long size, String sha256Hex, int partNumber) {
        public PrepersistedPart {
            java.util.Objects.requireNonNull(sourceFile, "sourceFile must not be null");
            if (size < 0) {
                throw new IllegalArgumentException("size must be >= 0: " + size);
            }
            if (sha256Hex == null || sha256Hex.length() != 64) {
                throw new IllegalArgumentException("sha256Hex must be a 64-character hex digest");
            }
            if (partNumber < 1) {
                throw new IllegalArgumentException("partNumber must be >= 1: " + partNumber);
            }
        }
    }

    /**
     * Links an already-persisted part artifact into the chunk store without copying payload bytes.
     * Implementations that do not support zero-copy filesystem linking return {@link Optional#empty()}.
     */
    default Mono<Optional<StorageTrace>> linkPrepersistedPart(
            StorageUnitInfo info, PrepersistedPart part) {
        return Mono.just(Optional.empty());
    }

    /**
     * Deletes an uncommitted newly written physical artifact and its checksum sidecar when a
     * multi-unit pipeline execution fails or is cancelled mid-stream before manifest commit.
     */
    default Mono<Void> deleteUncommitted(StorageTrace trace) {
        return Mono.empty();
    }
}
