package com.example.magrathea.s3api.security;

import java.util.Base64;

/**
 * Pluggable Key-Encryption-Key (KEK) / Master-Key wrapping port for Magrathea S3 key rings (ADR 0134).
 *
 * <p>Allows the local S3 Data Encryption Key (DEK) ring ({@code s3-local-master.key}) to run either
 * 100% standalone on local owner-only ({@code 0600}) storage ({@link #local()}) for LAN/homelab and
 * edge deployments, or envelope-wrapped via an external enterprise KMS such as HashiCorp Vault /
 * OpenBao Transit ({@link HttpVaultTransitS3MasterKeyProvider}) without adding any network round-trip
 * to the per-object S3 {@code PUT}/{@code GET} hot path.</p>
 */
public interface S3MasterKeyProvider {

    String providerId();

    /**
     * Encodes or envelope-encrypts raw 256-bit DEK bytes into a single-line persisted representation.
     */
    String wrapKeyMaterial(byte[] rawKeyBytes);

    /**
     * Decodes or envelope-decrypts a single-line persisted representation back into raw 256-bit DEK bytes.
     */
    byte[] unwrapKeyMaterial(String storedRepresentation);

    static S3MasterKeyProvider local() {
        return LocalIdentityMasterKeyProvider.INSTANCE;
    }

    final class LocalIdentityMasterKeyProvider implements S3MasterKeyProvider {
        static final LocalIdentityMasterKeyProvider INSTANCE = new LocalIdentityMasterKeyProvider();

        private LocalIdentityMasterKeyProvider() {
        }

        @Override
        public String providerId() {
            return "local";
        }

        @Override
        public String wrapKeyMaterial(byte[] rawKeyBytes) {
            if (rawKeyBytes == null || rawKeyBytes.length != 32) {
                throw new S3EncryptionException("Local S3 key material must contain 256 bits");
            }
            return Base64.getEncoder().encodeToString(rawKeyBytes);
        }

        @Override
        public byte[] unwrapKeyMaterial(String storedRepresentation) {
            if (storedRepresentation == null || storedRepresentation.isBlank()) {
                throw new S3EncryptionException("Local S3 key material is empty");
            }
            byte[] decoded;
            try {
                decoded = Base64.getDecoder().decode(storedRepresentation.trim());
            } catch (IllegalArgumentException malformed) {
                throw new S3EncryptionException("Local S3 key material is not valid Base64", malformed);
            }
            if (decoded.length != 32) {
                throw new S3EncryptionException("Local S3 key material must contain 256 bits");
            }
            return decoded;
        }
    }
}
