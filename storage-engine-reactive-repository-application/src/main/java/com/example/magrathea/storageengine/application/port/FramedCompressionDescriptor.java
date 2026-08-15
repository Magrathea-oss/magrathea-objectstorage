package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;

/**
 * Application-layer value object recording one physical framed COMPRESS boundary result.
 *
 * <p>Carried from the CompressionStep to the storage trace so the orchestrator can record
 * the non-secret COMPRESS boundary evidence in the committed manifest. Encoded length and
 * encoded checksum are confirmed by the store from the bytes actually written; decoded
 * length and decoded checksum come from the codec step. Reads invert the COMPRESS boundary
 * from this committed record, never from the current policy catalog.</p>
 */
public record FramedCompressionDescriptor(
        CompressionAlgorithm algorithm,
        int level,
        long frameDecodedLimit,
        long maxExpansionBytes,
        long decodedLength,
        long encodedLength,
        ContentHash decodedChecksum,
        ContentHash encodedChecksum,
        int frameCount) {

    public FramedCompressionDescriptor {
        java.util.Objects.requireNonNull(algorithm, "algorithm must not be null");
        if (level < 0 || level > 22) {
            throw new IllegalArgumentException(
                    "compression level must be between 0 and 22: " + level);
        }
        if (frameDecodedLimit <= 0) {
            throw new IllegalArgumentException(
                    "frameDecodedLimit must be positive: " + frameDecodedLimit);
        }
        if (maxExpansionBytes <= 0) {
            throw new IllegalArgumentException(
                    "maxExpansionBytes must be positive: " + maxExpansionBytes);
        }
        if (decodedLength < 0) {
            throw new IllegalArgumentException(
                    "decodedLength must be >= 0: " + decodedLength);
        }
        if (encodedLength < 0) {
            throw new IllegalArgumentException(
                    "encodedLength must be >= 0: " + encodedLength);
        }
        if (frameCount < 1) {
            throw new IllegalArgumentException("frameCount must be >= 1: " + frameCount);
        }
        java.util.Objects.requireNonNull(decodedChecksum, "decodedChecksum must not be null");
        java.util.Objects.requireNonNull(encodedChecksum, "encodedChecksum must not be null");
    }
}
