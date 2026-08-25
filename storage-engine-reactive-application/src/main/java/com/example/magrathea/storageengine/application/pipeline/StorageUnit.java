package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;

import java.util.Optional;

/**
 * Transport object for the data processing pipeline.
 * Carries a reactive data stream (Flux<DataBuffer>) plus domain metadata (StorageUnitInfo).
 *
 * Lives in the application layer — NOT in domain — because it depends on Reactor types.
 *
 * Unit types:
 *   FileUnit     — whole object, not yet split (non-dedup path or before structural steps)
 *   ChunkUnit    — dedup window produced by DeduplicationStep
 *   ECStripeUnit — erasure coding stripe produced by ErasureCodingStep
 *   PartUnit     — multipart upload part (reserved for future use)
 *
 * KNOWN CRITICALITY (1): Flux<DataBuffer> is single-subscription. DeduplicationStep
 * must materialize each chunk window to compute the fingerprint, then re-wrap as a new
 * Flux for downstream steps. Accepted trade-off — each window is small (dedup chunk size).
 *
 * KNOWN CRITICALITY (2): ChunkUnit.fingerprint is Optional to permit lazy/parallel
 * fingerprint strategies in infrastructure. Implementations must ensure fingerprint is
 * present before StorePort.write() is called.
 *
 * TODO (criticality 4): Cleanup handles for partial writes on mid-pipeline failure
 * are not yet modelled in this type. To be added in a follow-up.
 */
public sealed interface StorageUnit {

    Flux<DataBuffer> data();
    StorageUnitInfo info();

    /**
     * Returns a copy of this unit with the given data stream replacing the current one.
     * Used by transform steps (compress, encrypt) to update data while preserving
     * the unit subtype and all metadata — without the step knowing the concrete type.
     */
    StorageUnit withData(Flux<DataBuffer> newData);

    record FileUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info
    ) implements StorageUnit {
        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new FileUnit(newData, info);
        }
    }

    /**
     * Whole-object unit produced by a physical compression step. Carries the framed
     * compressed data plus an AtomicReference holding the COMPLETE immutable
     * {@link FramedCompressionDescriptor} (decoded+encoded length, decoded+encoded checksum,
     * frameCount, algorithm, level, bounds) computed by the compression step at its own
     * forward boundary. The reference is only the async handoff mechanism for the complete
     * descriptor; the store reads it (or the per-write accumulator) without reconstruction.
     */
    record CompressedFileUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info,
        java.util.concurrent.atomic.AtomicReference<FramedCompressionDescriptor> encodeRef
    ) implements StorageUnit {
        public CompressedFileUnit {
            java.util.Objects.requireNonNull(data, "data must not be null");
            java.util.Objects.requireNonNull(info, "info must not be null");
            java.util.Objects.requireNonNull(encodeRef, "encodeRef must not be null");
        }

        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new CompressedFileUnit(newData, info, encodeRef);
        }

        /** The COMPLETE COMPRESS descriptor once the framed stream has been fully emitted. */
        public FramedCompressionDescriptor encode() {
            FramedCompressionDescriptor encode = encodeRef.get();
            if (encode == null) {
                throw new IllegalStateException(
                        "CompressedFileUnit is missing COMPRESS boundary evidence");
            }
            return encode;
        }
    }

    /**
     * Whole-object unit produced by a physical CRYPT (authenticated-encryption) step. Carries
     * the framed authenticated-ciphertext data plus a mutable holder for the decoded-side CRYPT
     * evidence (filled by the step as it streams the framed output). {@link AesGcmEncryptionStep}
     * completes the full
     * {@link com.example.magrathea.storageengine.application.port.EncryptionDescriptor} at its own
     * forward boundary (measuring encoded length and encoded SHA-256 from the ciphertext stream
     * it emits); the store reads the completed descriptor from evidence and VALIDATES it
     * (encodedLength==storedSize, encodedChecksum==fingerprint) — it does not reconstruct — and
     * emits a {@link StorageTrace} that records the descriptor in the manifest (ADR 0095 §5).
     *
     * <p>The unit carries ONLY its own CRYPT boundary evidence ({@code encodeRef}); it does not
     * copy or carry the COMPRESS holder from an input {@link CompressedFileUnit}. For a combined
     * COMPRESS+CRYPT artifact the already-complete COMPRESS descriptor is carried by the
     * per-write {@link TransformBoundaryEvidence} accumulator, so there is no nullable
     * dual-meaning field and no cross-step coupling.
     */
    record EncryptedFileUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info,
        java.util.concurrent.atomic.AtomicReference<EncryptionEncode> encodeRef
    ) implements StorageUnit {
        public EncryptedFileUnit {
            java.util.Objects.requireNonNull(data, "data must not be null");
            java.util.Objects.requireNonNull(info, "info must not be null");
            java.util.Objects.requireNonNull(encodeRef, "encodeRef must not be null");
        }

        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new EncryptedFileUnit(newData, info, encodeRef);
        }

        /** Decoded-side CRYPT evidence once the framed stream has been fully emitted. */
        public EncryptionEncode encode() {
            EncryptionEncode encode = encodeRef.get();
            if (encode == null) {
                throw new IllegalStateException(
                        "EncryptedFileUnit is missing CRYPT boundary evidence");
            }
            return encode;
        }
    }

    record ChunkUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info,
        int index,
        Optional<Fingerprint> fingerprint,
        boolean deduplicatedReuse
    ) implements StorageUnit {
        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new ChunkUnit(newData, info, index, fingerprint, deduplicatedReuse);
        }
    }

    record ECStripeUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info,
        int stripeIndex,
        int dataBlocks,
        int parityBlocks
    ) implements StorageUnit {
        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new ECStripeUnit(newData, info, stripeIndex, dataBlocks, parityBlocks);
        }
    }

    /**
     * One physical data or parity shard produced from a bounded EC stripe.
     * Stripe/shard geometry is carried explicitly so persistence never infers layout
     * from pipeline emission order.
     */
    record ECShardUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info,
        int stripeIndex,
        int shardIndex,
        boolean parity,
        long logicalSize,
        int dataBlocks,
        int parityBlocks,
        long stripeLogicalLength
    ) implements StorageUnit {

        /**
         * Compatibility constructor for historical callers without stripe layout.
         * Persistence rejects the sentinel rather than inferring the missing value.
         */
        public ECShardUnit(
                Flux<DataBuffer> data,
                StorageUnitInfo info,
                int stripeIndex,
                int shardIndex,
                boolean parity,
                long logicalSize,
                int dataBlocks,
                int parityBlocks) {
            this(data, info, stripeIndex, shardIndex, parity, logicalSize,
                    dataBlocks, parityBlocks, -1L);
        }

        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new ECShardUnit(newData, info, stripeIndex, shardIndex, parity,
                    logicalSize, dataBlocks, parityBlocks, stripeLogicalLength);
        }
    }

    /** Reserved for multipart upload — not yet integrated into the pipeline. */
    record PartUnit(
        Flux<DataBuffer> data,
        StorageUnitInfo info,
        int partNumber
    ) implements StorageUnit {
        @Override
        public StorageUnit withData(Flux<DataBuffer> newData) {
            return new PartUnit(newData, info, partNumber);
        }
    }
}
