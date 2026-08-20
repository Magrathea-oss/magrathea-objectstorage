package com.example.magrathea.storageengine.application.port;

import java.util.Optional;

/**
 * Application port — key provider for storage-policy CRYPT (ADR 0095 §5).
 *
 * <p>Returns a non-secret key identifier/generation and retains old generations so committed
 * ciphertext can be decrypted historically (the manifest records only the non-secret key
 * identity/generation; reads resolve the decrypt-capable key generation from this provider).
 * Key material (the {@link ResolvedKey#keyBytes()} secret) never enters manifests, logs,
 * metrics, test packets, or filenames.</p>
 */
public interface KeyProvider {

    /**
     * Resolves the current encrypt-capable key for the given non-secret key id.
     *
     * @param keyId the non-secret key identifier
     * @return the current key generation and its secret key material
     * @throws IllegalArgumentException if the key id is unknown
     */
    ResolvedKey resolveCurrent(String keyId);

    /**
     * Resolves the named key generation for historical decrypt.
     *
     * @param keyId      the non-secret key identifier
     * @param generation the committed key generation to decrypt with
     * @return the key material for that generation, or empty if the generation is no longer
     *         retained as decrypt-capable (fail-closed: no unauthenticated plaintext released)
     */
    Optional<ResolvedKey> resolve(String keyId, int generation);
}
