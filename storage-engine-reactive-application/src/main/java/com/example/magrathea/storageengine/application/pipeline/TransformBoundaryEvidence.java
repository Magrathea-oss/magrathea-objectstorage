package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;

import java.util.Optional;

/**
 * Per-write, pipeline-scoped bounded accumulator for transform boundary evidence
 * (domain-expert forward-boundary descriptor-capture refactor).
 *
 * <p>Each codec step records its own forward-boundary evidence at the boundary it owns:
 * <ul>
 *   <li>{@link GzipCompressionStep} computes the COMPLETE COMPRESS inverse descriptor
 *       (decoded+encoded length, decoded+encoded checksum, frameCount, algorithm, level,
 *       bounds) at its own forward boundary and records it via {@link #recordCompression}.</li>
 *   <li>{@link AesGcmEncryptionStep} completes the FULL CRYPT {@link EncryptionDescriptor} at its
 *       own forward boundary (measuring the encoded side — encoded length and encoded SHA-256 —
 *       from the ciphertext stream it emits) via {@link #completeEncryption}, and records the
 *       decoded-side {@link EncryptionEncode} via {@link #recordEncryptionEncode}.</li>
 *   <li>The store ({@code FileSystemStorePort}) reads the already-complete CRYPT descriptor and
 *       VALIDATES it (encodedLength==storedSize, encodedChecksum==fingerprint); it never
 *       reconstructs the descriptor. It also reads the already-complete COMPRESS descriptor —
 *       there is no implicit reconstruction ("CRYPT decoded == COMPRESS encoded" is never
 *       assumed) and no cross-step holder copied onto the CRYPT unit.</li>
 * </ul>
 *
 * The accumulator is created fresh per write by {@code DataProcessingPipeline} (wired by
 * {@code DataProcessingPipelineFactory}) and passed to the transform steps and the store.
 * It holds only small immutable descriptor records — no data, no byte[], no unbounded
 * aggregation, no Reactor/byte[] types in the domain.
 */
public final class TransformBoundaryEvidence {

    private Optional<FramedCompressionDescriptor> compressionDescriptor = Optional.empty();
    private Optional<EncryptionEncode> encryptionEncode = Optional.empty();
    private Optional<EncryptionDescriptor> encryptionDescriptor = Optional.empty();
    private Optional<String> dedupWindowBinding = Optional.empty();

    public static TransformBoundaryEvidence forDedupWindow(String binding) {
        TransformBoundaryEvidence evidence = new TransformBoundaryEvidence();
        if (binding != null && !binding.isBlank()) {
            evidence.dedupWindowBinding = Optional.of(binding);
        }
        return evidence;
    }

    public Optional<String> dedupWindowBinding() {
        return dedupWindowBinding;
    }

    /**
     * Records the COMPLETE COMPRESS inverse descriptor computed by the compression step at its
     * own forward boundary (decoded+encoded side both measured by the codec, never the store).
     */
    public void recordCompression(FramedCompressionDescriptor descriptor) {
        java.util.Objects.requireNonNull(descriptor, "descriptor must not be null");
        compressionDescriptor = Optional.of(descriptor);
    }

    /**
     * Records the decoded-side CRYPT evidence computed by the encryption step at its own
     * forward boundary. The full descriptor (including the encoded side) is completed by the
     * encryption step itself at the same boundary via {@link #completeEncryption}.
     */
    public void recordEncryptionEncode(EncryptionEncode encode) {
        java.util.Objects.requireNonNull(encode, "encode must not be null");
        encryptionEncode = Optional.of(encode);
    }

    /**
     * Completes the FULL CRYPT {@link EncryptionDescriptor} at the encryption step's own
     * forward boundary. The step measures the encoded side (encoded length and encoded SHA-256)
     * from the ciphertext stream it emits, so the descriptor is available before any downstream
     * structural step (e.g. ERASURE_CODING) splits the ciphertext. The store only validates it
     * against what it actually writes; it never reconstructs the descriptor.
     */
    public void completeEncryption(EncryptionDescriptor descriptor) {
        java.util.Objects.requireNonNull(descriptor, "descriptor must not be null");
        encryptionDescriptor = Optional.of(descriptor);
    }

    /** The COMPLETE COMPRESS inverse descriptor, filled by the compression step. */
    public Optional<FramedCompressionDescriptor> compressionDescriptor() {
        return compressionDescriptor;
    }

    /** The decoded-side CRYPT evidence, filled by the encryption step. */
    public Optional<EncryptionEncode> encryptionEncode() {
        return encryptionEncode;
    }

    /** The COMPLETE CRYPT descriptor, completed by the encryption step at its own forward
     * boundary from the ciphertext stream it emits (validated by the store, never reconstructed). */
    public Optional<EncryptionDescriptor> encryptionDescriptor() {
        return encryptionDescriptor;
    }
}
