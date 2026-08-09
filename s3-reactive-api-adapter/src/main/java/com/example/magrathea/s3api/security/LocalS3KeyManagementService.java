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
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Durable local AES-256-GCM key ring for the built-in S3 security profile.
 *
 * <p>A new installation starts with the historical Base64 encoded 256-bit key file and
 * writes version-1 authenticated envelopes. The first explicit rotation atomically
 * upgrades that file to the {@code MAGKEY1} key-ring format, retains the original key for
 * decryption, and writes version-2 envelopes containing a non-secret key identifier.
 * Rotation never exposes raw key material through the status API.</p>
 *
 * <p>Legacy random-nonce AES-CTR credential records remain readable so an existing
 * credential file can be rewritten through the normal upsert path. Legacy unauthenticated
 * object ciphertext is deliberately not auto-detected because fallback after a damaged
 * authenticated-envelope magic would be a cryptographic downgrade.</p>
 */
public final class LocalS3KeyManagementService {

    static final byte[] OBJECT_ENVELOPE_MAGIC = "MAGSSE1".getBytes(StandardCharsets.US_ASCII);
    static final byte[] OBJECT_ENVELOPE_MAGIC_V2 = "MAGSSE2".getBytes(StandardCharsets.US_ASCII);
    static final byte[] SECRET_ENVELOPE_MAGIC = "MAGSEC1".getBytes(StandardCharsets.US_ASCII);
    static final byte[] SECRET_ENVELOPE_MAGIC_V2 = "MAGSEC2".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] SECRET_ASSOCIATED_DATA =
        "magrathea:s3:credential:v1".getBytes(StandardCharsets.UTF_8);
    private static final String SECRET_PREFIX = "gcm1:";
    private static final String SECRET_PREFIX_V2 = "gcm2:";
    private static final String KEY_RING_MAGIC = "MAGKEY1";
    private static final Pattern KEY_ID_PATTERN = Pattern.compile("[0-9a-f]{32}");
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String AES = "AES";
    private static final String AES_GCM = "AES/GCM/NoPadding";
    private static final String LEGACY_AES_CTR = "AES/CTR/NoPadding";
    private static final int KEY_BYTES = 32;
    private static final int GCM_NONCE_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final int GCM_TAG_BYTES = GCM_TAG_BITS / Byte.SIZE;
    private static final Set<PosixFilePermission> OWNER_ONLY = Set.of(
        PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);

    private final Path keyFile;
    private volatile KeyRing keyRing;

    public LocalS3KeyManagementService(Path keyFile) {
        this.keyFile = keyFile;
        this.keyRing = loadOrCreateKeyRing(keyFile);
    }

    public String encryptSecret(String plaintext) {
        KeyRing ring = keyRing;
        if (!ring.versioned()) {
            byte[] envelope = encryptEnvelopeV1(SECRET_ENVELOPE_MAGIC, ring.currentKey(),
                plaintext.getBytes(StandardCharsets.UTF_8), SECRET_ASSOCIATED_DATA);
            return SECRET_PREFIX + Base64.getEncoder().encodeToString(envelope);
        }
        byte[] envelope = encryptEnvelopeV2(SECRET_ENVELOPE_MAGIC_V2, ring.currentKeyId(),
            ring.currentKey(), plaintext.getBytes(StandardCharsets.UTF_8), SECRET_ASSOCIATED_DATA);
        return SECRET_PREFIX_V2 + Base64.getEncoder().encodeToString(envelope);
    }

    public String decryptSecret(String encodedCiphertext) {
        if (encodedCiphertext.startsWith(SECRET_PREFIX_V2)) {
            byte[] envelope = decodeBase64Envelope(encodedCiphertext.substring(SECRET_PREFIX_V2.length()),
                "Encrypted credential envelope is malformed");
            return new String(decryptEnvelopeV2(SECRET_ENVELOPE_MAGIC_V2, envelope,
                SECRET_ASSOCIATED_DATA), StandardCharsets.UTF_8);
        }
        if (encodedCiphertext.startsWith(SECRET_PREFIX)) {
            byte[] envelope = decodeBase64Envelope(encodedCiphertext.substring(SECRET_PREFIX.length()),
                "Encrypted credential envelope is malformed");
            return new String(decryptEnvelopeV1(SECRET_ENVELOPE_MAGIC, keyRing.legacyKey(),
                envelope, SECRET_ASSOCIATED_DATA), StandardCharsets.UTF_8);
        }
        return decryptLegacySecret(encodedCiphertext);
    }

    public byte[] encryptObject(String bucket, String key, byte[] plaintext) {
        KeyRing ring = keyRing;
        byte[] associatedData = objectAssociatedData(bucket, key);
        if (!ring.versioned()) {
            return encryptEnvelopeV1(OBJECT_ENVELOPE_MAGIC, ring.currentKey(), plaintext,
                associatedData);
        }
        return encryptEnvelopeV2(OBJECT_ENVELOPE_MAGIC_V2, ring.currentKeyId(),
            ring.currentKey(), plaintext, associatedData);
    }

    public byte[] decryptObject(String bucket, String key, byte[] ciphertext) {
        byte[] associatedData = objectAssociatedData(bucket, key);
        if (startsWith(ciphertext, OBJECT_ENVELOPE_MAGIC_V2)) {
            return decryptEnvelopeV2(OBJECT_ENVELOPE_MAGIC_V2, ciphertext, associatedData);
        }
        if (startsWith(ciphertext, OBJECT_ENVELOPE_MAGIC)) {
            return decryptEnvelopeV1(OBJECT_ENVELOPE_MAGIC, keyRing.legacyKey(), ciphertext,
                associatedData);
        }
        throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
    }

    public Path keyFile() {
        return keyFile;
    }

    public KeyStatus status() {
        KeyRing ring = keyRing;
        return new KeyStatus("local-keyring", "AES-256-GCM", ring.currentKeyId(),
            ring.keys().size(), ring.rotationGeneration(), true);
    }

    /** Atomically adds a new current key while retaining every existing decrypt key. */
    public synchronized KeyStatus rotate() {
        KeyRing previous = keyRing;
        byte[] newKeyBytes = randomKey();
        String newKeyId = keyId(newKeyBytes);
        while (previous.keys().containsKey(newKeyId)) {
            newKeyBytes = randomKey();
            newKeyId = keyId(newKeyBytes);
        }
        Map<String, SecretKey> keys = new LinkedHashMap<>(previous.keys());
        keys.put(newKeyId, new SecretKeySpec(newKeyBytes, AES));
        KeyRing rotated = new KeyRing(newKeyId, previous.legacyKeyId(),
            previous.rotationGeneration() + 1, Map.copyOf(keys), true);
        persistKeyRing(rotated);
        keyRing = rotated;
        return status();
    }

    private byte[] encryptEnvelopeV1(byte[] magic, SecretKey key, byte[] plaintext,
                                     byte[] associatedData) {
        byte[] nonce = randomNonce();
        byte[] ciphertext = encryptGcm(key, nonce, authenticatedHeader(magic, associatedData),
            plaintext);
        return ByteBuffer.allocate(magic.length + nonce.length + ciphertext.length)
            .put(magic).put(nonce).put(ciphertext).array();
    }

    private byte[] decryptEnvelopeV1(byte[] expectedMagic, SecretKey key, byte[] envelope,
                                     byte[] associatedData) {
        int minimumLength = expectedMagic.length + GCM_NONCE_BYTES + GCM_TAG_BYTES;
        if (envelope.length < minimumLength || !startsWith(envelope, expectedMagic)) {
            throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
        }
        byte[] nonce = Arrays.copyOfRange(envelope, expectedMagic.length,
            expectedMagic.length + GCM_NONCE_BYTES);
        byte[] ciphertext = Arrays.copyOfRange(envelope,
            expectedMagic.length + GCM_NONCE_BYTES, envelope.length);
        return decryptGcm(key, nonce, authenticatedHeader(expectedMagic, associatedData), ciphertext);
    }

    private byte[] encryptEnvelopeV2(byte[] magic, String keyId, SecretKey key, byte[] plaintext,
                                     byte[] associatedData) {
        byte[] keyIdBytes = keyId.getBytes(StandardCharsets.US_ASCII);
        if (keyIdBytes.length > 255) {
            throw new S3EncryptionException("Local S3 key identifier is too long");
        }
        byte[] header = ByteBuffer.allocate(magic.length + 1 + keyIdBytes.length)
            .put(magic).put((byte) keyIdBytes.length).put(keyIdBytes).array();
        byte[] nonce = randomNonce();
        byte[] ciphertext = encryptGcm(key, nonce, authenticatedHeader(header, associatedData),
            plaintext);
        return ByteBuffer.allocate(header.length + nonce.length + ciphertext.length)
            .put(header).put(nonce).put(ciphertext).array();
    }

    private byte[] decryptEnvelopeV2(byte[] expectedMagic, byte[] envelope,
                                     byte[] associatedData) {
        ParsedV2Envelope parsed = parseV2Envelope(expectedMagic, envelope);
        SecretKey key = keyRing.keys().get(parsed.keyId());
        if (key == null) {
            throw new S3EncryptionException("Authenticated ciphertext names an unknown key id");
        }
        return decryptGcm(key, parsed.nonce(),
            authenticatedHeader(parsed.header(), associatedData), parsed.ciphertext());
    }

    private static ParsedV2Envelope parseV2Envelope(byte[] expectedMagic, byte[] envelope) {
        int lengthOffset = expectedMagic.length;
        if (envelope.length <= lengthOffset || !startsWith(envelope, expectedMagic)) {
            throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
        }
        int keyIdLength = Byte.toUnsignedInt(envelope[lengthOffset]);
        int headerLength = expectedMagic.length + 1 + keyIdLength;
        int minimumLength = headerLength + GCM_NONCE_BYTES + GCM_TAG_BYTES;
        if (keyIdLength == 0 || envelope.length < minimumLength) {
            throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
        }
        String keyId = new String(envelope, expectedMagic.length + 1, keyIdLength,
            StandardCharsets.US_ASCII);
        if (!KEY_ID_PATTERN.matcher(keyId).matches()) {
            throw new S3EncryptionException("Authenticated ciphertext key id is malformed");
        }
        byte[] header = Arrays.copyOfRange(envelope, 0, headerLength);
        byte[] nonce = Arrays.copyOfRange(envelope, headerLength,
            headerLength + GCM_NONCE_BYTES);
        byte[] ciphertext = Arrays.copyOfRange(envelope,
            headerLength + GCM_NONCE_BYTES, envelope.length);
        return new ParsedV2Envelope(keyId, header, nonce, ciphertext);
    }

    private static byte[] encryptGcm(SecretKey key, byte[] nonce, byte[] associatedData,
                                     byte[] plaintext) {
        try {
            Cipher cipher = Cipher.getInstance(AES_GCM);
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(GCM_TAG_BITS, nonce));
            cipher.updateAAD(associatedData);
            return cipher.doFinal(plaintext);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to encrypt authenticated local S3 data", failure);
        }
    }

    private static byte[] decryptGcm(SecretKey key, byte[] nonce, byte[] associatedData,
                                     byte[] ciphertext) {
        try {
            Cipher cipher = Cipher.getInstance(AES_GCM);
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(GCM_TAG_BITS, nonce));
            cipher.updateAAD(associatedData);
            return cipher.doFinal(ciphertext);
        } catch (AEADBadTagException authenticationFailure) {
            throw new S3EncryptionException("Authenticated ciphertext verification failed",
                authenticationFailure);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to decrypt authenticated local S3 data", failure);
        }
    }

    private String decryptLegacySecret(String encodedCiphertext) {
        byte[] packed = decodeBase64Envelope(encodedCiphertext, "Encrypted credential is malformed");
        if (packed.length < 17) {
            throw new S3EncryptionException("Encrypted credential is malformed");
        }
        byte[] nonce = Arrays.copyOfRange(packed, 0, 16);
        byte[] ciphertext = Arrays.copyOfRange(packed, 16, packed.length);
        try {
            Cipher cipher = Cipher.getInstance(LEGACY_AES_CTR);
            cipher.init(Cipher.DECRYPT_MODE, keyRing.legacyKey(), new IvParameterSpec(nonce));
            return new String(cipher.doFinal(ciphertext), StandardCharsets.UTF_8);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to decrypt legacy local S3 credential", failure);
        }
    }

    private static byte[] decodeBase64Envelope(String encoded, String error) {
        try {
            return Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException malformed) {
            throw new S3EncryptionException(error, malformed);
        }
    }

    private static byte[] authenticatedHeader(byte[] envelopeHeader, byte[] associatedData) {
        return ByteBuffer.allocate(envelopeHeader.length + Integer.BYTES + associatedData.length)
            .put(envelopeHeader).putInt(associatedData.length).put(associatedData).array();
    }

    private static byte[] objectAssociatedData(String bucket, String key) {
        byte[] bucketBytes = bucket.getBytes(StandardCharsets.UTF_8);
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Integer.BYTES + bucketBytes.length + Integer.BYTES + keyBytes.length)
            .putInt(bucketBytes.length).put(bucketBytes)
            .putInt(keyBytes.length).put(keyBytes).array();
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

    private static KeyRing loadOrCreateKeyRing(Path keyFile) {
        try {
            Path parent = keyFile.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            if (Files.isSymbolicLink(keyFile)) {
                throw new S3EncryptionException("Local S3 key file must not be a symbolic link");
            }
            if (!Files.exists(keyFile)) {
                byte[] key = randomKey();
                persistRawKey(keyFile, key);
                String keyId = keyId(key);
                return new KeyRing(keyId, keyId, 0,
                    Map.of(keyId, new SecretKeySpec(key, AES)), false);
            }
            tightenPermissions(keyFile);
            String content = Files.readString(keyFile, StandardCharsets.UTF_8).trim();
            if (content.startsWith(KEY_RING_MAGIC + "\n")) {
                return parseKeyRing(content);
            }
            byte[] key = decodeRawKey(content);
            String keyId = keyId(key);
            return new KeyRing(keyId, keyId, 0,
                Map.of(keyId, new SecretKeySpec(key, AES)), false);
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to load or create local S3 key ring " + keyFile,
                failure);
        }
    }

    private static KeyRing parseKeyRing(String content) {
        Map<String, String> fields = new LinkedHashMap<>();
        String[] lines = content.split("\\R");
        for (int index = 1; index < lines.length; index++) {
            String line = lines[index];
            int separator = line.indexOf('=');
            if (separator <= 0 || separator == line.length() - 1) {
                throw new S3EncryptionException("Local S3 key ring contains a malformed field");
            }
            String name = line.substring(0, separator);
            String value = line.substring(separator + 1);
            if (fields.putIfAbsent(name, value) != null) {
                throw new S3EncryptionException("Local S3 key ring contains a duplicate field");
            }
        }
        long generation;
        try {
            generation = Long.parseLong(required(fields, "generation"));
        } catch (NumberFormatException malformed) {
            throw new S3EncryptionException("Local S3 key-ring generation is malformed", malformed);
        }
        if (generation < 1) {
            throw new S3EncryptionException("Versioned local S3 key-ring generation must be positive");
        }
        String current = validKeyId(required(fields, "current"));
        String legacy = validKeyId(required(fields, "legacy"));
        Map<String, SecretKey> keys = new LinkedHashMap<>();
        fields.entrySet().stream()
            .filter(entry -> entry.getKey().startsWith("key."))
            .sorted(Map.Entry.comparingByKey())
            .forEach(entry -> {
                String id = validKeyId(entry.getKey().substring("key.".length()));
                byte[] bytes = decodeRawKey(entry.getValue());
                if (!id.equals(keyId(bytes))) {
                    throw new S3EncryptionException("Local S3 key id does not match its key material");
                }
                keys.put(id, new SecretKeySpec(bytes, AES));
            });
        if (keys.size() < 2 || !keys.containsKey(current) || !keys.containsKey(legacy)) {
            throw new S3EncryptionException("Local S3 key ring is missing current or legacy key material");
        }
        return new KeyRing(current, legacy, generation, Map.copyOf(keys), true);
    }

    private static String required(Map<String, String> fields, String name) {
        String value = fields.get(name);
        if (value == null || value.isBlank()) {
            throw new S3EncryptionException("Local S3 key ring is missing field " + name);
        }
        return value;
    }

    private static String validKeyId(String keyId) {
        if (!KEY_ID_PATTERN.matcher(keyId).matches()) {
            throw new S3EncryptionException("Local S3 key identifier is malformed");
        }
        return keyId;
    }

    private void persistKeyRing(KeyRing ring) {
        StringBuilder content = new StringBuilder(KEY_RING_MAGIC).append('\n')
            .append("generation=").append(ring.rotationGeneration()).append('\n')
            .append("current=").append(ring.currentKeyId()).append('\n')
            .append("legacy=").append(ring.legacyKeyId()).append('\n');
        ring.keys().entrySet().stream()
            .sorted(Map.Entry.comparingByKey(Comparator.naturalOrder()))
            .forEach(entry -> content.append("key.").append(entry.getKey()).append('=')
                .append(Base64.getEncoder().encodeToString(entry.getValue().getEncoded()))
                .append('\n'));
        atomicWrite(keyFile, content.toString());
    }

    private static void persistRawKey(Path keyFile, byte[] key) {
        atomicWrite(keyFile, Base64.getEncoder().encodeToString(key));
    }

    private static void atomicWrite(Path target, String content) {
        Path absolute = target.toAbsolutePath();
        Path parent = absolute.getParent();
        try {
            Files.createDirectories(parent);
            Path temporary = Files.createTempFile(parent, target.getFileName().toString(), ".tmp");
            try {
                tightenPermissions(temporary);
                try (FileChannel channel = FileChannel.open(temporary,
                        StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                    ByteBuffer bytes = StandardCharsets.UTF_8.encode(content);
                    while (bytes.hasRemaining()) {
                        channel.write(bytes);
                    }
                    channel.force(true);
                }
                try {
                    Files.move(temporary, absolute, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException unsupported) {
                    Files.move(temporary, absolute, StandardCopyOption.REPLACE_EXISTING);
                }
                tightenPermissions(absolute);
                forceDirectory(parent);
            } finally {
                Files.deleteIfExists(temporary);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to persist local S3 key ring " + target, failure);
        }
    }

    private static void tightenPermissions(Path file) throws IOException {
        try {
            Set<PosixFilePermission> current = Files.getPosixFilePermissions(file);
            if (OWNER_ONLY.containsAll(current)) {
                // Deployment secrets are commonly mounted read-only. Avoid a metadata
                // write when the file is already no broader than owner read/write.
                return;
            }
            Files.setPosixFilePermissions(file, OWNER_ONLY);
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX filesystems rely on their native ACL implementation.
        }
    }

    private static void forceDirectory(Path directory) {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | UnsupportedOperationException ignored) {
            // Some platforms do not permit opening directories; file fsync still completed.
        }
    }

    private static byte[] decodeRawKey(String encoded) {
        byte[] key;
        try {
            key = Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException malformed) {
            throw new S3EncryptionException("Local S3 key material is not valid Base64", malformed);
        }
        if (key.length != KEY_BYTES) {
            throw new S3EncryptionException("Local S3 key material must contain 256 bits");
        }
        return key;
    }

    private static byte[] randomKey() {
        byte[] key = new byte[KEY_BYTES];
        RANDOM.nextBytes(key);
        return key;
    }

    private static byte[] randomNonce() {
        byte[] nonce = new byte[GCM_NONCE_BYTES];
        RANDOM.nextBytes(nonce);
        return nonce;
    }

    private static String keyId(byte[] key) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(key);
            return HexFormat.of().formatHex(Arrays.copyOf(digest, 16));
        } catch (Exception failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    public String fingerprint() {
        try {
            byte[] encoded = keyRing.currentKey().getEncoded();
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(encoded));
        } catch (Exception failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    public record KeyStatus(String provider, String algorithm, String currentKeyId,
                            int decryptKeyCount, long rotationGeneration,
                            boolean rotationSupported) {
    }

    private record ParsedV2Envelope(String keyId, byte[] header, byte[] nonce,
                                    byte[] ciphertext) {
    }

    private record KeyRing(String currentKeyId, String legacyKeyId, long rotationGeneration,
                           Map<String, SecretKey> keys, boolean versioned) {
        SecretKey currentKey() {
            return keys.get(currentKeyId);
        }

        SecretKey legacyKey() {
            return keys.get(legacyKeyId);
        }
    }
}
