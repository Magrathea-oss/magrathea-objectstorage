package com.example.magrathea.objectstore.reactive.repository.application;

import java.nio.file.Path;
import java.util.Objects;

/**
 * Describes a locally persisted multipart upload part eligible for zero-copy manifest
 * stitching during {@code CompleteMultipartUpload}.
 */
public record StitchedMultipartPart(
        int partNumber,
        Path sourceFile,
        long size,
        String etag,
        String sha256Hex) {

    public StitchedMultipartPart {
        if (partNumber < 1) {
            throw new IllegalArgumentException("partNumber must be >= 1: " + partNumber);
        }
        Objects.requireNonNull(sourceFile, "sourceFile must not be null");
        if (size < 0) {
            throw new IllegalArgumentException("size must be >= 0: " + size);
        }
        Objects.requireNonNull(etag, "etag must not be null");
        if (sha256Hex == null || sha256Hex.length() != 64) {
            throw new IllegalArgumentException("sha256Hex must be a 64-character hex digest");
        }
    }
}
