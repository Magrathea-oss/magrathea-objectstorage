package com.example.magrathea.s3api.security;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.IvParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import java.io.ByteArrayOutputStream;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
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
    static final byte[] STREAM_ENVELOPE_MARKER = "\0STRM1".getBytes(StandardCharsets.US_ASCII);
    static final byte[] OBJECT_STREAM_MAGIC_V1 = "MAGSSE1\0STRM1".getBytes(StandardCharsets.US_ASCII);
    static final byte[] OBJECT_STREAM_MAGIC_V2 = "MAGSSE2\0STRM1".getBytes(StandardCharsets.US_ASCII);
    public static final byte[] OBJECT_STREAM_MAGIC_SSEC = "MAGSSEC1\0STRM1".getBytes(StandardCharsets.US_ASCII);
    private static final int SSEC_KEY_MD5_BYTES = 16;
    public static final int STREAM_FRAME_PLAINTEXT_BYTES = 64 * 1024;
    private static final int STREAM_ID_BYTES = 12;
    private static final int STREAM_FRAME_PREFIX_BYTES = Integer.BYTES;
    private static final int STREAM_FRAME_FINAL_FLAG_BYTES = 1;
    private static final int STREAM_FRAME_BODY_MIN_BYTES =
        STREAM_FRAME_FINAL_FLAG_BYTES + 12 + 16;
    private static final int STREAM_FRAME_OVERHEAD_BYTES =
        STREAM_FRAME_PREFIX_BYTES + STREAM_FRAME_BODY_MIN_BYTES;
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
    private final S3MasterKeyProvider masterKeyProvider;
    private volatile KeyRing keyRing;

    public LocalS3KeyManagementService(Path keyFile) {
        this(keyFile, S3MasterKeyProvider.local());
    }

    public LocalS3KeyManagementService(Path keyFile, S3MasterKeyProvider masterKeyProvider) {
        this.keyFile = keyFile;
        this.masterKeyProvider = masterKeyProvider == null ? S3MasterKeyProvider.local() : masterKeyProvider;
        this.keyRing = loadOrCreateKeyRing(keyFile, this.masterKeyProvider);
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
        if (startsWith(ciphertext, OBJECT_STREAM_MAGIC_V2)
                || startsWith(ciphertext, OBJECT_STREAM_MAGIC_V1)) {
            return decryptFramedStreamBytes(ciphertext, associatedData);
        }
        if (startsWith(ciphertext, OBJECT_ENVELOPE_MAGIC_V2)) {
            return decryptEnvelopeV2(OBJECT_ENVELOPE_MAGIC_V2, ciphertext, associatedData);
        }
        if (startsWith(ciphertext, OBJECT_ENVELOPE_MAGIC)) {
            return decryptEnvelopeV1(OBJECT_ENVELOPE_MAGIC, keyRing.legacyKey(), ciphertext,
                associatedData);
        }
        throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
    }

    /**
     * Deterministic ciphertext byte length for a known plaintext byte count encoded via
     * {@link #encryptObjectStream}, enabling exact Content-Length propagation without buffering.
     */
    public long encryptedStreamLength(long plaintextLength) {
        if (plaintextLength < 0) {
            return -1L;
        }
        KeyRing ring = keyRing;
        int headerLength = ring.versioned()
            ? OBJECT_STREAM_MAGIC_V2.length + 1
                + ring.currentKeyId().getBytes(StandardCharsets.US_ASCII).length + STREAM_ID_BYTES
            : OBJECT_STREAM_MAGIC_V1.length + STREAM_ID_BYTES;
        long frameCount = plaintextLength == 0L
            ? 1L
            : ((plaintextLength + STREAM_FRAME_PLAINTEXT_BYTES - 1L) / STREAM_FRAME_PLAINTEXT_BYTES);
        return Math.addExact(
            headerLength,
            Math.addExact(Math.multiplyExact(frameCount, STREAM_FRAME_OVERHEAD_BYTES), plaintextLength));
    }

    /**
     * Streams plaintext {@link DataBuffer}s through bounded 64 KiB AES-256-GCM authenticated
     * frames without materializing the complete object in heap.
     */
    public Flux<DataBuffer> encryptObjectStream(
            String bucket,
            String key,
            Flux<DataBuffer> plaintextStream,
            DataBufferFactory bufferFactory,
            Consumer<byte[]> plaintextChunkObserver,
            Consumer<byte[]> ciphertextChunkObserver) {
        return Flux.defer(() -> {
            KeyRing ring = keyRing;
            byte[] associatedData = objectAssociatedData(bucket, key);
            byte[] streamId = new byte[STREAM_ID_BYTES];
            RANDOM.nextBytes(streamId);
            SecretKey secretKey = ring.currentKey();
            byte[] header;
            if (!ring.versioned()) {
                header = ByteBuffer.allocate(OBJECT_STREAM_MAGIC_V1.length + STREAM_ID_BYTES)
                    .put(OBJECT_STREAM_MAGIC_V1)
                    .put(streamId)
                    .array();
            } else {
                byte[] keyIdBytes = ring.currentKeyId().getBytes(StandardCharsets.US_ASCII);
                if (keyIdBytes.length == 0 || keyIdBytes.length > 255) {
                    throw new S3EncryptionException("Local S3 key identifier length is invalid");
                }
                header = ByteBuffer.allocate(OBJECT_STREAM_MAGIC_V2.length + 1 + keyIdBytes.length + STREAM_ID_BYTES)
                    .put(OBJECT_STREAM_MAGIC_V2)
                    .put((byte) keyIdBytes.length)
                    .put(keyIdBytes)
                    .put(streamId)
                    .array();
            }
            StreamEncryptAccumulator accumulator = new StreamEncryptAccumulator(
                secretKey, header, associatedData, plaintextChunkObserver, ciphertextChunkObserver);
            return plaintextStream
                .concatMap(buffer -> Flux.fromIterable(accumulator.onNext(buffer))
                    .map(bufferFactory::wrap), 1)
                .concatWith(Mono.fromCallable(() -> bufferFactory.wrap(accumulator.onComplete())))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    /**
     * Authenticates and decrypts an SSE-S3 ciphertext stream in bounded 64 KiB frames, while
     * transparently falling back to legacy single-envelope decoding for historical MAGSSE1/MAGSSE2 blobs.
     */
    public Flux<DataBuffer> decryptObjectStream(
            String bucket,
            String key,
            Flux<DataBuffer> ciphertextStream,
            DataBufferFactory bufferFactory) {
        return Flux.defer(() -> {
            byte[] associatedData = objectAssociatedData(bucket, key);
            StreamDecryptParser parser = new StreamDecryptParser(keyRing, associatedData);
            return ciphertextStream
                .concatMap(buffer -> Flux.fromIterable(parser.onNext(buffer))
                    .map(bufferFactory::wrap), 1)
                .concatWith(Mono.defer(() -> {
                    byte[] trailing = parser.onComplete();
                    return trailing.length == 0 ? Mono.empty() : Mono.just(bufferFactory.wrap(trailing));
                }))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    /**
     * Deterministic ciphertext byte length for a known plaintext byte count encoded via
     * {@link #encryptCustomerObjectStream} ({@code MAGSSEC1\0STRM1} 64 KiB framed SSE-C).
     */
    public long encryptedCustomerStreamLength(long plaintextLength) {
        if (plaintextLength < 0) {
            return -1L;
        }
        int headerLength = OBJECT_STREAM_MAGIC_SSEC.length + SSEC_KEY_MD5_BYTES + STREAM_ID_BYTES;
        long frameCount = plaintextLength == 0L
            ? 1L
            : ((plaintextLength + STREAM_FRAME_PLAINTEXT_BYTES - 1L) / STREAM_FRAME_PLAINTEXT_BYTES);
        return Math.addExact(
            headerLength,
            Math.addExact(Math.multiplyExact(frameCount, STREAM_FRAME_OVERHEAD_BYTES), plaintextLength));
    }

    /**
     * Streams plaintext {@link DataBuffer}s through bounded 64 KiB AES-256-GCM frames using a
     * customer-supplied 256-bit SSE-C key without ever persisting raw customer key material.
     */
    public Flux<DataBuffer> encryptCustomerObjectStream(
            String bucket,
            String key,
            SecretKey customerKey,
            byte[] keyMd5Bytes,
            Flux<DataBuffer> plaintextStream,
            DataBufferFactory bufferFactory,
            Consumer<byte[]> plaintextChunkObserver,
            Consumer<byte[]> ciphertextChunkObserver) {
        if (customerKey == null || keyMd5Bytes == null || keyMd5Bytes.length != SSEC_KEY_MD5_BYTES) {
            return Flux.error(new S3EncryptionException("Invalid SSE-C customer key specification"));
        }
        return Flux.defer(() -> {
            byte[] associatedData = objectAssociatedData(bucket, key);
            byte[] streamId = new byte[STREAM_ID_BYTES];
            RANDOM.nextBytes(streamId);
            byte[] header = ByteBuffer.allocate(
                    OBJECT_STREAM_MAGIC_SSEC.length + SSEC_KEY_MD5_BYTES + STREAM_ID_BYTES)
                .put(OBJECT_STREAM_MAGIC_SSEC)
                .put(keyMd5Bytes)
                .put(streamId)
                .array();
            StreamEncryptAccumulator accumulator = new StreamEncryptAccumulator(
                customerKey, header, associatedData, plaintextChunkObserver, ciphertextChunkObserver);
            return plaintextStream
                .concatMap(buffer -> Flux.fromIterable(accumulator.onNext(buffer))
                    .map(bufferFactory::wrap), 1)
                .concatWith(Mono.fromCallable(() -> bufferFactory.wrap(accumulator.onComplete())))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    /**
     * Authenticates and decrypts an SSE-C ({@code MAGSSEC1\0STRM1}) ciphertext stream in bounded
     * 64 KiB AES-256-GCM frames using the caller's verified customer key.
     */
    public Flux<DataBuffer> decryptCustomerObjectStream(
            String bucket,
            String key,
            SecretKey customerKey,
            byte[] expectedKeyMd5Bytes,
            Flux<DataBuffer> ciphertextStream,
            DataBufferFactory bufferFactory) {
        if (customerKey == null || expectedKeyMd5Bytes == null
                || expectedKeyMd5Bytes.length != SSEC_KEY_MD5_BYTES) {
            return Flux.error(new S3EncryptionException("Invalid SSE-C customer key specification"));
        }
        return Flux.defer(() -> {
            byte[] associatedData = objectAssociatedData(bucket, key);
            CustomerStreamDecryptParser parser = new CustomerStreamDecryptParser(
                customerKey, expectedKeyMd5Bytes, associatedData);
            return ciphertextStream
                .concatMap(buffer -> Flux.fromIterable(parser.onNext(buffer))
                    .map(bufferFactory::wrap), 1)
                .concatWith(Mono.defer(() -> {
                    parser.onComplete();
                    return Mono.empty();
                }))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    public Path keyFile() {
        return keyFile;
    }

    public KeyStatus status() {
        KeyRing ring = keyRing;
        String providerName = "local".equals(masterKeyProvider.providerId())
            ? "local-keyring"
            : masterKeyProvider.providerId();
        return new KeyStatus(providerName, "AES-256-GCM", ring.currentKeyId(),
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

    private static byte[] authenticatedStreamFrameAad(
            byte[] streamHeader, byte[] associatedData, int frameOrdinal, byte finalFlag) {
        return ByteBuffer.allocate(
                streamHeader.length + Integer.BYTES + associatedData.length + Integer.BYTES + 1)
            .put(streamHeader)
            .putInt(associatedData.length)
            .put(associatedData)
            .putInt(frameOrdinal)
            .put(finalFlag)
            .array();
    }

    private byte[] decryptFramedStreamBytes(byte[] ciphertext, byte[] associatedData) {
        StreamDecryptParser parser = new StreamDecryptParser(keyRing, associatedData);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] chunk : parser.consumeBytes(ciphertext)) {
            out.writeBytes(chunk);
        }
        byte[] tail = parser.onComplete();
        if (tail.length > 0) {
            out.writeBytes(tail);
        }
        return out.toByteArray();
    }

    private static final class StreamEncryptAccumulator {
        private final SecretKey key;
        private final byte[] header;
        private final byte[] associatedData;
        private final Consumer<byte[]> plaintextObserver;
        private final Consumer<byte[]> ciphertextObserver;
        private final byte[] lookahead = new byte[STREAM_FRAME_PLAINTEXT_BYTES + 1];
        private int buffered;
        private int frameOrdinal;
        private boolean headerEmitted;

        private StreamEncryptAccumulator(
                SecretKey key,
                byte[] header,
                byte[] associatedData,
                Consumer<byte[]> plaintextObserver,
                Consumer<byte[]> ciphertextObserver) {
            this.key = key;
            this.header = header;
            this.associatedData = associatedData;
            this.plaintextObserver = plaintextObserver;
            this.ciphertextObserver = ciphertextObserver;
        }

        List<byte[]> onNext(DataBuffer buffer) {
            List<byte[]> emitted = new ArrayList<>();
            try {
                int readable = buffer.readableByteCount();
                if (readable == 0) {
                    return emitted;
                }
                byte[] chunk = new byte[readable];
                buffer.read(chunk);
                if (plaintextObserver != null) {
                    plaintextObserver.accept(chunk);
                }
                int offset = 0;
                while (offset < chunk.length) {
                    int space = lookahead.length - buffered;
                    int toCopy = Math.min(space, chunk.length - offset);
                    System.arraycopy(chunk, offset, lookahead, buffered, toCopy);
                    buffered += toCopy;
                    offset += toCopy;
                    if (buffered > STREAM_FRAME_PLAINTEXT_BYTES) {
                        byte[] plainFrame = Arrays.copyOf(lookahead, STREAM_FRAME_PLAINTEXT_BYTES);
                        lookahead[0] = lookahead[STREAM_FRAME_PLAINTEXT_BYTES];
                        buffered = 1;
                        emitted.add(encodeFrame(plainFrame, (byte) 0));
                    }
                }
                return emitted;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        byte[] onComplete() {
            byte[] finalPlain = Arrays.copyOf(lookahead, buffered);
            buffered = 0;
            return encodeFrame(finalPlain, (byte) 1);
        }

        private byte[] encodeFrame(byte[] plainFrame, byte finalFlag) {
            if (frameOrdinal < 0) {
                throw new S3EncryptionException("SSE-S3 stream frame count overflow");
            }
            int ordinal = frameOrdinal++;
            byte[] nonce = randomNonce();
            byte[] aad = authenticatedStreamFrameAad(header, associatedData, ordinal, finalFlag);
            byte[] cipherAndTag = encryptGcm(key, nonce, aad, plainFrame);
            int frameBodyLen = STREAM_FRAME_FINAL_FLAG_BYTES + nonce.length + cipherAndTag.length;
            int prefixHeaderLen = headerEmitted ? 0 : header.length;
            ByteBuffer packet = ByteBuffer.allocate(prefixHeaderLen + STREAM_FRAME_PREFIX_BYTES + frameBodyLen);
            if (!headerEmitted) {
                packet.put(header);
                headerEmitted = true;
            }
            packet.putInt(frameBodyLen);
            packet.put(finalFlag);
            packet.put(nonce);
            packet.put(cipherAndTag);
            byte[] out = packet.array();
            if (ciphertextObserver != null) {
                ciphertextObserver.accept(out);
            }
            return out;
        }
    }

    private final class StreamDecryptParser {
        private static final int MODE_DETECT = 0;
        private static final int MODE_FRAMED = 1;
        private static final int MODE_LEGACY = 2;
        private static final int MAX_FRAME_BODY_BYTES =
            STREAM_FRAME_BODY_MIN_BYTES + STREAM_FRAME_PLAINTEXT_BYTES;

        private final KeyRing ring;
        private final byte[] associatedData;
        private int mode = MODE_DETECT;
        private ByteArrayOutputStream legacyBuffer;
        private byte[] window = new byte[STREAM_FRAME_PREFIX_BYTES + MAX_FRAME_BODY_BYTES + 256];
        private int length;
        private SecretKey streamKey;
        private byte[] streamHeader;
        private int frameOrdinal;
        private boolean finalFrameSeen;

        private StreamDecryptParser(KeyRing ring, byte[] associatedData) {
            this.ring = ring;
            this.associatedData = associatedData;
        }

        List<byte[]> onNext(DataBuffer buffer) {
            try {
                int readable = buffer.readableByteCount();
                if (readable == 0) {
                    return List.of();
                }
                byte[] chunk = new byte[readable];
                buffer.read(chunk);
                return consumeBytes(chunk);
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        List<byte[]> consumeBytes(byte[] chunk) {
            if (mode == MODE_LEGACY) {
                legacyBuffer.writeBytes(chunk);
                return List.of();
            }
            List<byte[]> out = new ArrayList<>();
            int offset = 0;
            while (offset < chunk.length) {
                if (mode == MODE_LEGACY) {
                    legacyBuffer.write(chunk, offset, chunk.length - offset);
                    return out;
                }
                int space = window.length - length;
                if (space <= 0) {
                    throw new S3EncryptionException("Authenticated ciphertext frame window overflow");
                }
                int toCopy = Math.min(space, chunk.length - offset);
                System.arraycopy(chunk, offset, window, length, toCopy);
                length += toCopy;
                offset += toCopy;
                if (mode == MODE_DETECT) {
                    if (!tryDetectMode()) {
                        continue;
                    }
                    if (mode == MODE_LEGACY) {
                        continue;
                    }
                }
                extractFrames(out);
            }
            return out;
        }

        byte[] onComplete() {
            if (mode == MODE_DETECT) {
                if (length == 0) {
                    throw new S3EncryptionException("Authenticated ciphertext envelope is empty");
                }
                byte[] raw = Arrays.copyOf(window, length);
                length = 0;
                return decryptLegacySingleEnvelope(raw);
            }
            if (mode == MODE_LEGACY) {
                byte[] raw = legacyBuffer.toByteArray();
                legacyBuffer = null;
                return decryptLegacySingleEnvelope(raw);
            }
            if (!finalFrameSeen || length != 0) {
                throw new S3EncryptionException("Authenticated ciphertext stream ended prematurely");
            }
            return new byte[0];
        }

        private boolean tryDetectMode() {
            if (length < OBJECT_STREAM_MAGIC_V1.length) {
                return false;
            }
            if (startsWith(window, OBJECT_STREAM_MAGIC_V1)) {
                int headerLen = OBJECT_STREAM_MAGIC_V1.length + STREAM_ID_BYTES;
                if (length < headerLen) {
                    return false;
                }
                streamHeader = Arrays.copyOf(window, headerLen);
                streamKey = ring.legacyKey();
                consumeWindowPrefix(headerLen);
                mode = MODE_FRAMED;
                return true;
            }
            if (startsWith(window, OBJECT_STREAM_MAGIC_V2)) {
                if (length < OBJECT_STREAM_MAGIC_V2.length + 1) {
                    return false;
                }
                int keyIdLen = Byte.toUnsignedInt(window[OBJECT_STREAM_MAGIC_V2.length]);
                if (keyIdLen == 0) {
                    throw new S3EncryptionException("Authenticated ciphertext key id is empty");
                }
                int headerLen = OBJECT_STREAM_MAGIC_V2.length + 1 + keyIdLen + STREAM_ID_BYTES;
                if (length < headerLen) {
                    return false;
                }
                String keyId = new String(
                    window, OBJECT_STREAM_MAGIC_V2.length + 1, keyIdLen, StandardCharsets.US_ASCII);
                if (!KEY_ID_PATTERN.matcher(keyId).matches()) {
                    throw new S3EncryptionException("Authenticated ciphertext key id is malformed");
                }
                SecretKey resolved = ring.keys().get(keyId);
                if (resolved == null) {
                    throw new S3EncryptionException("Authenticated ciphertext names an unknown key id");
                }
                streamHeader = Arrays.copyOf(window, headerLen);
                streamKey = resolved;
                consumeWindowPrefix(headerLen);
                mode = MODE_FRAMED;
                return true;
            }
            mode = MODE_LEGACY;
            legacyBuffer = new ByteArrayOutputStream(Math.max(256, length * 2));
            legacyBuffer.write(window, 0, length);
            length = 0;
            return true;
        }

        private void extractFrames(List<byte[]> out) {
            int consumed = 0;
            while (true) {
                int remaining = length - consumed;
                if (remaining == 0) {
                    break;
                }
                if (finalFrameSeen) {
                    boolean v1Match = matchesPrefixAt(window, consumed, remaining, OBJECT_STREAM_MAGIC_V1);
                    boolean v2Match = matchesPrefixAt(window, consumed, remaining, OBJECT_STREAM_MAGIC_V2);
                    if (!v1Match && !v2Match) {
                        throw new S3EncryptionException(
                            "Authenticated ciphertext stream has trailing bytes after final frame");
                    }
                    if (v1Match) {
                        int headerLen = OBJECT_STREAM_MAGIC_V1.length + STREAM_ID_BYTES;
                        if (remaining < headerLen) {
                            break;
                        }
                        streamHeader = Arrays.copyOfRange(window, consumed, consumed + headerLen);
                        streamKey = ring.legacyKey();
                        consumed += headerLen;
                        frameOrdinal = 0;
                        finalFrameSeen = false;
                        continue;
                    }
                    if (remaining < OBJECT_STREAM_MAGIC_V2.length + 1) {
                        break;
                    }
                    int keyIdLen = Byte.toUnsignedInt(window[consumed + OBJECT_STREAM_MAGIC_V2.length]);
                    if (keyIdLen == 0) {
                        throw new S3EncryptionException("Authenticated ciphertext key id is empty");
                    }
                    int headerLen = OBJECT_STREAM_MAGIC_V2.length + 1 + keyIdLen + STREAM_ID_BYTES;
                    if (remaining < headerLen) {
                        break;
                    }
                    String keyId = new String(
                        window, consumed + OBJECT_STREAM_MAGIC_V2.length + 1, keyIdLen, StandardCharsets.US_ASCII);
                    if (!KEY_ID_PATTERN.matcher(keyId).matches()) {
                        throw new S3EncryptionException("Authenticated ciphertext key id is malformed");
                    }
                    SecretKey resolved = ring.keys().get(keyId);
                    if (resolved == null) {
                        throw new S3EncryptionException("Authenticated ciphertext names an unknown key id");
                    }
                    streamHeader = Arrays.copyOfRange(window, consumed, consumed + headerLen);
                    streamKey = resolved;
                    consumed += headerLen;
                    frameOrdinal = 0;
                    finalFrameSeen = false;
                    continue;
                }
                if (remaining < STREAM_FRAME_PREFIX_BYTES) {
                    break;
                }
                int frameBodyLen = ByteBuffer.wrap(window, consumed, STREAM_FRAME_PREFIX_BYTES).getInt();
                if (frameBodyLen < STREAM_FRAME_BODY_MIN_BYTES || frameBodyLen > MAX_FRAME_BODY_BYTES) {
                    throw new S3EncryptionException(
                        "Authenticated ciphertext stream declares an invalid frame length");
                }
                if (remaining < STREAM_FRAME_PREFIX_BYTES + frameBodyLen) {
                    break;
                }
                int bodyStart = consumed + STREAM_FRAME_PREFIX_BYTES;
                byte finalFlag = window[bodyStart];
                if (finalFlag != 0 && finalFlag != 1) {
                    throw new S3EncryptionException(
                        "Authenticated ciphertext stream carries an invalid frame finality flag");
                }
                byte[] nonce = Arrays.copyOfRange(
                    window, bodyStart + 1, bodyStart + 1 + GCM_NONCE_BYTES);
                byte[] cipherAndTag = Arrays.copyOfRange(
                    window, bodyStart + 1 + GCM_NONCE_BYTES, bodyStart + frameBodyLen);
                byte[] aad = authenticatedStreamFrameAad(
                    streamHeader, associatedData, frameOrdinal++, finalFlag);
                byte[] plain = decryptGcm(streamKey, nonce, aad, cipherAndTag);
                if (finalFlag == 1) {
                    finalFrameSeen = true;
                }
                if (plain.length > 0) {
                    out.add(plain);
                }
                consumed += STREAM_FRAME_PREFIX_BYTES + frameBodyLen;
            }
            if (consumed > 0) {
                consumeWindowPrefix(consumed);
            }
        }

        private void consumeWindowPrefix(int count) {
            int remaining = length - count;
            if (remaining > 0) {
                System.arraycopy(window, count, window, 0, remaining);
            }
            length = remaining;
        }

        private byte[] decryptLegacySingleEnvelope(byte[] raw) {
            if (startsWith(raw, OBJECT_ENVELOPE_MAGIC_V2)) {
                return decryptEnvelopeV2(OBJECT_ENVELOPE_MAGIC_V2, raw, associatedData);
            }
            if (startsWith(raw, OBJECT_ENVELOPE_MAGIC)) {
                return decryptEnvelopeV1(OBJECT_ENVELOPE_MAGIC, ring.legacyKey(), raw, associatedData);
            }
            throw new S3EncryptionException("Authenticated ciphertext envelope is malformed");
        }
    }

    private static final class CustomerStreamDecryptParser {
        private static final int HEADER_LEN =
            OBJECT_STREAM_MAGIC_SSEC.length + SSEC_KEY_MD5_BYTES + STREAM_ID_BYTES;
        private static final int MAX_FRAME_BODY_BYTES =
            STREAM_FRAME_BODY_MIN_BYTES + STREAM_FRAME_PLAINTEXT_BYTES;

        private final SecretKey customerKey;
        private final byte[] expectedKeyMd5;
        private final byte[] associatedData;
        private final byte[] window = new byte[STREAM_FRAME_PREFIX_BYTES + MAX_FRAME_BODY_BYTES + 256];
        private int length;
        private byte[] streamHeader;
        private int frameOrdinal;
        private boolean finalFrameSeen;

        private CustomerStreamDecryptParser(
                SecretKey customerKey, byte[] expectedKeyMd5, byte[] associatedData) {
            this.customerKey = customerKey;
            this.expectedKeyMd5 = expectedKeyMd5;
            this.associatedData = associatedData;
        }

        List<byte[]> onNext(DataBuffer buffer) {
            try {
                int readable = buffer.readableByteCount();
                if (readable == 0) {
                    return List.of();
                }
                byte[] chunk = new byte[readable];
                buffer.read(chunk);
                List<byte[]> out = new ArrayList<>();
                int offset = 0;
                while (offset < chunk.length) {
                    int space = window.length - length;
                    if (space <= 0) {
                        throw new S3EncryptionException("SSE-C ciphertext frame window overflow");
                    }
                    int toCopy = Math.min(space, chunk.length - offset);
                    System.arraycopy(chunk, offset, window, length, toCopy);
                    length += toCopy;
                    offset += toCopy;
                    if (streamHeader == null) {
                        if (length < HEADER_LEN) {
                            continue;
                        }
                        if (!startsWith(window, OBJECT_STREAM_MAGIC_SSEC)) {
                            throw new S3EncryptionException("SSE-C ciphertext envelope header is malformed");
                        }
                        byte[] headerMd5 = Arrays.copyOfRange(
                            window,
                            OBJECT_STREAM_MAGIC_SSEC.length,
                            OBJECT_STREAM_MAGIC_SSEC.length + SSEC_KEY_MD5_BYTES);
                        if (!MessageDigest.isEqual(headerMd5, expectedKeyMd5)) {
                            throw new S3EncryptionException("SSE-C customer key digest mismatch");
                        }
                        streamHeader = Arrays.copyOf(window, HEADER_LEN);
                        consumeWindowPrefix(HEADER_LEN);
                    }
                    extractFrames(out);
                }
                return out;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        void onComplete() {
            if (streamHeader == null || !finalFrameSeen || length != 0) {
                throw new S3EncryptionException("SSE-C authenticated ciphertext stream ended prematurely");
            }
        }

        private void extractFrames(List<byte[]> out) {
            int consumed = 0;
            while (true) {
                int remaining = length - consumed;
                if (remaining == 0) {
                    break;
                }
                if (finalFrameSeen) {
                    if (!matchesPrefixAt(window, consumed, remaining, OBJECT_STREAM_MAGIC_SSEC)) {
                        throw new S3EncryptionException(
                            "SSE-C ciphertext stream has trailing bytes after final frame");
                    }
                    if (remaining < HEADER_LEN) {
                        break;
                    }
                    byte[] headerMd5 = Arrays.copyOfRange(
                        window,
                        consumed + OBJECT_STREAM_MAGIC_SSEC.length,
                        consumed + OBJECT_STREAM_MAGIC_SSEC.length + SSEC_KEY_MD5_BYTES);
                    if (!MessageDigest.isEqual(headerMd5, expectedKeyMd5)) {
                        throw new S3EncryptionException("SSE-C customer key digest mismatch");
                    }
                    streamHeader = Arrays.copyOfRange(window, consumed, consumed + HEADER_LEN);
                    consumed += HEADER_LEN;
                    frameOrdinal = 0;
                    finalFrameSeen = false;
                    continue;
                }
                if (remaining < STREAM_FRAME_PREFIX_BYTES) {
                    break;
                }
                int frameBodyLen = ByteBuffer.wrap(window, consumed, STREAM_FRAME_PREFIX_BYTES).getInt();
                if (frameBodyLen < STREAM_FRAME_BODY_MIN_BYTES || frameBodyLen > MAX_FRAME_BODY_BYTES) {
                    throw new S3EncryptionException("SSE-C ciphertext stream declares an invalid frame length");
                }
                if (remaining < STREAM_FRAME_PREFIX_BYTES + frameBodyLen) {
                    break;
                }
                int bodyStart = consumed + STREAM_FRAME_PREFIX_BYTES;
                byte finalFlag = window[bodyStart];
                if (finalFlag != 0 && finalFlag != 1) {
                    throw new S3EncryptionException("SSE-C ciphertext stream carries an invalid finality flag");
                }
                byte[] nonce = Arrays.copyOfRange(
                    window, bodyStart + 1, bodyStart + 1 + GCM_NONCE_BYTES);
                byte[] cipherAndTag = Arrays.copyOfRange(
                    window, bodyStart + 1 + GCM_NONCE_BYTES, bodyStart + frameBodyLen);
                byte[] aad = authenticatedStreamFrameAad(
                    streamHeader, associatedData, frameOrdinal++, finalFlag);
                byte[] plain = decryptGcm(customerKey, nonce, aad, cipherAndTag);
                if (finalFlag == 1) {
                    finalFrameSeen = true;
                }
                if (plain.length > 0) {
                    out.add(plain);
                }
                consumed += STREAM_FRAME_PREFIX_BYTES + frameBodyLen;
            }
            if (consumed > 0) {
                consumeWindowPrefix(consumed);
            }
        }

        private void consumeWindowPrefix(int count) {
            int remaining = length - count;
            if (remaining > 0) {
                System.arraycopy(window, count, window, 0, remaining);
            }
            length = remaining;
        }
    }

    private static byte[] objectAssociatedData(String bucket, String key) {
        byte[] bucketBytes = bucket.getBytes(StandardCharsets.UTF_8);
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(Integer.BYTES + bucketBytes.length + Integer.BYTES + keyBytes.length)
            .putInt(bucketBytes.length).put(bucketBytes)
            .putInt(keyBytes.length).put(keyBytes).array();
    }

    private static boolean matchesPrefixAt(byte[] buf, int offset, int available, byte[] magic) {
        int cmp = Math.min(available, magic.length);
        for (int i = 0; i < cmp; i++) {
            if (buf[offset + i] != magic[i]) {
                return false;
            }
        }
        return cmp > 0;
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

    private static KeyRing loadOrCreateKeyRing(Path keyFile, S3MasterKeyProvider provider) {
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
                persistRawKey(keyFile, key, provider);
                String keyId = keyId(key);
                return new KeyRing(keyId, keyId, 0,
                    Map.of(keyId, new SecretKeySpec(key, AES)), false);
            }
            tightenPermissions(keyFile);
            String content = Files.readString(keyFile, StandardCharsets.UTF_8).trim();
            if (content.startsWith(KEY_RING_MAGIC + "\n")) {
                return parseKeyRing(content, provider);
            }
            byte[] key = unwrapKey(content, provider);
            String keyId = keyId(key);
            return new KeyRing(keyId, keyId, 0,
                Map.of(keyId, new SecretKeySpec(key, AES)), false);
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to load or create local S3 key ring " + keyFile,
                failure);
        }
    }

    private static KeyRing parseKeyRing(String content, S3MasterKeyProvider provider) {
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
                byte[] bytes = unwrapKey(entry.getValue(), provider);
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
                .append(masterKeyProvider.wrapKeyMaterial(entry.getValue().getEncoded()))
                .append('\n'));
        atomicWrite(keyFile, content.toString());
    }

    private static void persistRawKey(Path keyFile, byte[] key, S3MasterKeyProvider provider) {
        atomicWrite(keyFile, provider.wrapKeyMaterial(key));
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

    private static byte[] unwrapKey(String stored, S3MasterKeyProvider provider) {
        byte[] key = provider.unwrapKeyMaterial(stored);
        if (key == null || key.length != KEY_BYTES) {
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
