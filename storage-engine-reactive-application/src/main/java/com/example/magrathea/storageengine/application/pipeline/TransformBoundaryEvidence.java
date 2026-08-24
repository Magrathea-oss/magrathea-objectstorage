package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;

import java.util.Optional;

/**
 * Per-write, pipeline-scoped bounded accumulator for transform boundary evidence
 * (domain-expert forward-boundary descriptor-capture refactor).
 *
 * <p>Each codec step records its own forward-boundary evidence at the boundary it owns, and
 * the store completes the CRYPT descriptor from the written ciphertext:
 * <ul>
 *   <li>{@link GzipCompressionStep} computes the COMPLETE COMPRESS inverse descriptor
 *       (decoded+encoded length, decoded+encoded checksum, frameCount, algorithm, level,
 *       bounds) at its own forward boundary and records it via {@link #recordCompression}.</li>
 *   <li>{@link AesGcmEncryptionStep} records its decoded-side CRYPT evidence
 *       ({@link EncryptionEncode}) via {@link #recordEncryptionEncode}; the encoded side is
 *       completed by the store from the ciphertext bytes actually written.</li>
 *   <li>The store completes the CRYPT {@link EncryptionDescriptor} via
 *       {@link #completeEncryption} and reads the already-complete COMPRESS descriptor —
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
     * forward boundary. The encoded side is completed later by the store from the ciphertext.
     */
    public void recordEncryptionEncode(EncryptionEncode encode) {
        java.util.Objects.requireNonNull(encode, "encode must not be null");
        encryptionEncode = Optional.of(encode);
    }

    /**
     * Completes the CRYPT descriptor with the encoded side confirmed by the store from the
     * ciphertext bytes it wrote, after reading the decoded-side {@link EncryptionEncode}.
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

    /** The COMPLETE CRYPT descriptor, completed by the store from written ciphertext. */
    public Optional<EncryptionDescriptor> encryptionDescriptor() {
        return encryptionDescriptor;
    }
}
