package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;

/**
 * Decoded-side COMPRESS evidence computed by the physical compression step.
 *
 * The store completes this with the encoded side (encoded length and encoded
 * checksum confirmed from the bytes it writes) to build the complete
 * {@link FramedCompressionDescriptor} recorded in the committed manifest.
 */
public record FramedCompressionEncode(
        CompressionAlgorithm algorithm,
        int level,
        long frameDecodedLimit,
        long maxExpansionBytes,
        long decodedLength,
        ContentHash decodedChecksum,
        int frameCount) {

    public FramedCompressionEncode {
        java.util.Objects.requireNonNull(algorithm, "algorithm must not be null");
        if (level < 0 || level > 22) {
            throw new IllegalArgumentException("compression level must be between 0 and 22: " + level);
        }
        if (frameDecodedLimit <= 0) {
            throw new IllegalArgumentException("frameDecodedLimit must be positive: " + frameDecodedLimit);
        }
        if (maxExpansionBytes <= 0) {
            throw new IllegalArgumentException("maxExpansionBytes must be positive: " + maxExpansionBytes);
        }
        if (decodedLength < 0) {
            throw new IllegalArgumentException("decodedLength must be >= 0: " + decodedLength);
        }
        if (frameCount < 1) {
            throw new IllegalArgumentException("frameCount must be >= 1: " + frameCount);
        }
        java.util.Objects.requireNonNull(decodedChecksum, "decodedChecksum must not be null");
    }
}
