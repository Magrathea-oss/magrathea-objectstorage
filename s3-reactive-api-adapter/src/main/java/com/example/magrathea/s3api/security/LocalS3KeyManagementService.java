package com.example.magrathea.s3api.security;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;

/**
 * Local durable key-management service for the EP-1 single-node production profile.
 *
 * <p>The key file contains a Base64 encoded 256-bit AES key. New object and credential
 * ciphertext uses a versioned AES-256-GCM envelope with a fresh 96-bit nonce. Object
 * authentication additionally binds the bucket and key as associated data. The key is
 * reused across process restarts without embedding constants in code.</p>
 *
 * <p>Legacy random-nonce AES-CTR credential records remain readable so an existing
 * credential file can be rewritten through the normal upsert path. Legacy unauthenticated
 * object ciphertext is deliberately not auto-detected: accepting a magic-less object as
 * CTR would let an attacker turn a damaged authenticated envelope into unauthenticated
 * plaintext.</p>
 */
public final class LocalS3KeyManagementService {

    static final byte[] OBJECT_ENVELOPE_MAGIC = "MAGSSE1".getBytes(StandardCharsets.US_ASCII);
    static final byte[] SECRET_ENVELOPE_MAGIC = "MAGSEC1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SECRET_ASSOCIATED_DATA =
        "magrathea:s3:credential:v1".getBytes(StandardCharsets.UTF_8);
    private static final String SECRET_PREFIX = "gcm1:";
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String AES = "AES";
    private static final String AES_GCM = "AES/GCM/NoPadding";
    private static final String LEGACY_AES_CTR = "AES/CTR/NoPadding";
    private static final int KEY_BYTES = 32;
    private static final int GCM_NONCE_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final int GCM_TAG_BYTES = GCM_TAG_BITS / Byte.SIZE;

    private final Path keyFile;
    private final SecretKey masterKey;

    public LocalS3KeyManagementService(Path keyFile) {
        this.keyFile = keyFile;
        this.masterKey = new SecretKeySpec(loadOrCreateKey(keyFile), AES);
    }

    public String encryptSecret(String plaintext) {
        byte[] envelope = encryptEnvelope(SECRET_ENVELOPE_MAGIC,
            plaintext.getBytes(StandardCharsets.UTF_8), SECRET_ASSOCIATED_DATA);
        return SECRET_PREFIX + Base64.getEncoder().encodeToString(envelope);
    }

    public String decryptSecret(String encodedCiphertext) {
        if (encodedCiphertext.startsWith(SECRET_PREFIX)) {
            byte[] envelope;
            try {
                envelope = Base64.getDecoder().decode(encodedCiphertext.substring(SECRET_PREFIX.length()));
            } catch (IllegalArgumentException malformed) {
                throw new S3EncryptionException("Encrypted credential envelope is malformed", malformed);
            }
            return new String(decryptEnvelope(SECRET_ENVELOPE_MAGIC, envelope,
                SECRET_ASSOCIATED_DATA), StandardCharsets.UTF_8);
        }
        return decryptLegacySecret(encodedCiphertext);
    }

    public byte[] encryptObject(String bucket, String key, byte[] plaintext) {
        return encryptEnvelope(OBJECT_ENVELOPE_MAGIC, plaintext, objectAssociatedData(bucket, key));
    }

    public byte[] decryptObject(String bucket, String key, byte[] ciphertext) {
        return decryptEnvelope(OBJECT_ENVELOPE_MAGIC, ciphertext, objectAssociatedData(bucket, key));
    }

    public Path keyFile() {
        return keyFile;
    }

    private byte[] encryptEnvelope(byte[] magic, byte[] plaintext, byte[] associatedData) {
        byte[] nonce = new byte[GCM_NONCE_BYTES];
        RANDOM.nextBytes(nonce);
        try {
            Cipher cipher = Cipher.getInstance(AES_GCM);
            cipher.init(Cipher.ENCRYPT_MODE, masterKey, new GCMParameterSpec(GCM_TAG_BITS, nonce));
            cipher.updateAAD(authenticatedHeader(magic, associatedData));
            byte[] encrypted = cipher.doFinal(plaintext);
            return ByteBuffer.allocate(magic.length + nonce.length + encrypted.length)
                .put(magic)
                .put(nonce)
                .put(encrypted)
                .array();
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to encrypt authenticated local S3 data", failure);
        }
    }

    private byte[] decryptEnvelope(byte[] expectedMagic, byte[] envelope, byte[] associatedData) {
        int minimumLength = expectedMagic.length + GCM_NONCE_BYTES + GCM_TAG_BYTES;
        if (envelope.length < minimumLength || !startsWith(envelope, expectedMagic)) {
            throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
        }
        byte[] nonce = Arrays.copyOfRange(envelope, expectedMagic.length,
            expectedMagic.length + GCM_NONCE_BYTES);
        byte[] ciphertext = Arrays.copyOfRange(envelope,
            expectedMagic.length + GCM_NONCE_BYTES, envelope.length);
        try {
            Cipher cipher = Cipher.getInstance(AES_GCM);
            cipher.init(Cipher.DECRYPT_MODE, masterKey, new GCMParameterSpec(GCM_TAG_BITS, nonce));
            cipher.updateAAD(authenticatedHeader(expectedMagic, associatedData));
            return cipher.doFinal(ciphertext);
        } catch (AEADBadTagException authenticationFailure) {
            throw new S3EncryptionException("Authenticated ciphertext verification failed",
                authenticationFailure);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to decrypt authenticated local S3 data", failure);
        }
    }

    private String decryptLegacySecret(String encodedCiphertext) {
        byte[] packed;
        try {
            packed = Base64.getDecoder().decode(encodedCiphertext);
        } catch (IllegalArgumentException malformed) {
            throw new S3EncryptionException("Encrypted credential is malformed", malformed);
        }
        if (packed.length < 17) {
            throw new S3EncryptionException("Encrypted credential is malformed");
        }
        byte[] nonce = Arrays.copyOfRange(packed, 0, 16);
        byte[] ciphertext = Arrays.copyOfRange(packed, 16, packed.length);
        try {
            Cipher cipher = Cipher.getInstance(LEGACY_AES_CTR);
            cipher.init(Cipher.DECRYPT_MODE, masterKey, new IvParameterSpec(nonce));
            return new String(cipher.doFinal(ciphertext), StandardCharsets.UTF_8);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to decrypt legacy local S3 credential", failure);
        }
    }

    private static byte[] authenticatedHeader(byte[] magic, byte[] associatedData) {
        return ByteBuffer.allocate(magic.length + Integer.BYTES + associatedData.length)
            .put(magic)
            .putInt(associatedData.length)
            .put(associatedData)
            .array();
    }

    private static byte[] objectAssociatedData(String bucket, String key) {
        byte[] bucketBytes = bucket.getBytes(StandardCharsets.UTF_8);
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Integer.BYTES + bucketBytes.length + Integer.BYTES + keyBytes.length)
            .putInt(bucketBytes.length)
            .put(bucketBytes)
            .putInt(keyBytes.length)
            .put(keyBytes)
            .array();
    }

    private static boolean startsWith(byte[] value, byte[] prefix) {
        if (value.length < prefix.length) {
            return false;
        }
        for (int index = 0; index < prefix.length; index++) {
            if (value[index] != prefix[index]) {
                return false;
            }
        }
        return true;
    }

    private static byte[] loadOrCreateKey(Path keyFile) {
        try {
            Path parent = keyFile.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            if (Files.exists(keyFile)) {
                byte[] key = Base64.getDecoder().decode(
                    Files.readString(keyFile, StandardCharsets.UTF_8).trim());
                if (key.length != KEY_BYTES) {
                    throw new S3EncryptionException("Local S3 master key must contain 256 bits");
                }
                return key;
            }
            byte[] key = new byte[KEY_BYTES];
            RANDOM.nextBytes(key);
            Files.writeString(keyFile, Base64.getEncoder().encodeToString(key), StandardCharsets.UTF_8);
            return key;
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to load or create local S3 master key " + keyFile,
                failure);
        } catch (IllegalArgumentException malformed) {
            throw new S3EncryptionException("Local S3 master key is not valid Base64", malformed);
        }
    }

    public String fingerprint() {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return java.util.HexFormat.of().formatHex(digest.digest(masterKey.getEncoded()));
        } catch (Exception failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }
}
