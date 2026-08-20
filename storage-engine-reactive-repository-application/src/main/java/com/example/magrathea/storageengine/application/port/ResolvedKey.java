package com.example.magrathea.storageengine.application.port;

/**
 * Application-layer key resolution result: a non-secret key identity/generation plus the
 * secret key material bytes (AES-256 = 32 bytes) used by the authenticated-encryption codec.
 *
 * <p>The non-secret {@code keyId} and {@code generation} are the only values allowed to be
 * recorded in manifests, logs, metrics, or filenames. The {@code keyBytes} secret must never
 * be persisted, logged, or exposed through any diagnostic or manifest surface.</p>
 */
public record ResolvedKey(String keyId, int generation, byte[] keyBytes) {

    public ResolvedKey {
        java.util.Objects.requireNonNull(keyId, "keyId must not be null");
        if (keyId.isBlank()) {
            throw new IllegalArgumentException("keyId must not be blank");
        }
        if (generation < 1) {
            throw new IllegalArgumentException("generation must be >= 1: " + generation);
        }
        java.util.Objects.requireNonNull(keyBytes, "keyBytes must not be null");
        if (keyBytes.length != 32) {
            throw new IllegalArgumentException(
                    "AES-256 CRYPT requires 32 key bytes, got " + keyBytes.length);
        }
    }

    public static ResolvedKey of(String keyId, int generation, byte[] keyBytes) {
        return new ResolvedKey(keyId, generation, keyBytes);
    }
}
