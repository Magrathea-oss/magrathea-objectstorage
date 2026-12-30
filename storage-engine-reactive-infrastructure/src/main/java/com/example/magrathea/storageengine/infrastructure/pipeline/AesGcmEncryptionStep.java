package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.EncryptionEncode;
import com.example.magrathea.storageengine.application.pipeline.EncryptionStep;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.ResolvedKey;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionConfig;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import org.reactivestreams.Publisher;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Physical CRYPT step using JDK {@code javax.crypto} AES-256-GCM (ADR 0095 §5, ADR 0060
 * security properties). This replaces the pass-through {@link NoOpEncryptionStep} for the
 * storage-policy CRYPT enabled case.
 *
 * <p>Envelope (MAGSSE1 properties): {@code magic || nonce || ciphertext-and-tag}, where the
 * magic is the versioned {@code MAGCRYP1} marker, the nonce is a fresh 96-bit (12-byte)
 * {@code SecureRandom} nonce per encryption operation, and AES-GCM appends a 128-bit (16-byte)
 * authentication tag. Every frame is wrapped as {@code [uint32 BE envelopeLength][envelope]}
 * so the stream is self-describing and deterministically parsable:
 *
 * <pre>{@code
 *   envelope = MAGCRYP1 || nonce(12) || ciphertext-and-tag
 *   frame    = [uint32 BE envelopeLength][envelope]
 *   stream   = frame[0] || frame[1] || ...
 * }</pre>
 *
 * Associated data per frame binds the envelope version, immutable object/manifest identity,
 * frame ordinal, and committed resource binding, so moving a frame to another resource or
 * reordering frames fails closed. Each frame is authenticated before its plaintext is released
 * downstream; the whole object is never aggregated (bounded frame workspace). Two writes of
 * identical input differ because every frame uses a fresh nonce.
 *
 * <p>Fail-closed: a missing key/generation, malformed envelope, nonce/layout contradiction,
 * changed binding, or tag failure never releases unauthenticated plaintext. An enabled CRYPT
 * step with no non-secret key reference fails with {@code ENABLED_TRANSFORM_NOT_APPLIED}. No
 * key material enters logs, metrics, errors, or filenames — only the non-secret key
 * identity/generation is carried in the {@link EncryptionEncode} evidence.</p>
 */
public class AesGcmEncryptionStep implements EncryptionStep {

    /** Versioned envelope magic for classical storage-policy CRYPT (distinct from SSE-S3 MAGSSE1). */
    public static final byte[] ENVELOPE_MAGIC =
            "MAGCRYP1".getBytes(StandardCharsets.US_ASCII);
    /** Versioned envelope magic for Post-Quantum storage-policy CRYPT (ML-KEM + ML-DSA + AES-256-GCM). */
    public static final byte[] PQC_ENVELOPE_MAGIC =
            "MAGPQC01".getBytes(StandardCharsets.US_ASCII);
    /** Envelope version bound in associated data for classical AES_GCM. */
    public static final int ENVELOPE_VERSION = 1;
    /** Envelope version bound in associated data for Post-Quantum ML_KEM_*_AES_256_GCM. */
    public static final int PQC_ENVELOPE_VERSION = 2;
    /** GCM nonce length (96 bits = 12 bytes). */
    public static final int NONCE_BYTES = 12;
    /** GCM authentication tag length in bits (128). */
    public static final int TAG_BITS = 128;
    /** Wire-level CRYPT algorithm label recorded in the descriptor for classical AES-256-GCM. */
    public static final String ALGORITHM_LABEL = "AES_GCM";
    /** Framing description recorded in the descriptor for classical AES-256-GCM. */
    public static final String FRAMING_LABEL =
            "MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix";
    /** Framing description recorded in the descriptor for Post-Quantum ML-KEM + ML-DSA + AES-256-GCM. */
    public static final String PQC_FRAMING_LABEL =
            "MAGPQC01|alg(1)|kemLen(2)|kemCt|sigLen(2)|mldsaSig|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix";
    /** Default decoded frame bound (bounded workspace). */
    static final int FRAME_DECODED_LIMIT_DEFAULT = 64 * 1024;

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int LENGTH_PREFIX_BYTES = 4;

    private final EncryptionConfig config;
    private final KeyProvider keyProvider;
    private final int frameDecodedLimit;
    private final SecureRandom secureRandom;

    public AesGcmEncryptionStep(EncryptionConfig config, KeyProvider keyProvider) {
        this(config, keyProvider, FRAME_DECODED_LIMIT_DEFAULT);
    }

    public AesGcmEncryptionStep(EncryptionConfig config, KeyProvider keyProvider, int frameDecodedLimit) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (keyProvider == null) {
            throw new IllegalArgumentException("keyProvider must not be null");
        }
        // CRYPT requires a non-secret key reference; an enabled encryptor without one is a
        // pass-through that must not be recorded as a physical transform.
        if (config.keyReference().isEmpty()) {
            throw new IllegalArgumentException(
                    "ENABLED_TRANSFORM_NOT_APPLIED: storage-policy CRYPT requires a non-secret "
                            + "key reference");
        }
        if (frameDecodedLimit <= 0) {
            throw new IllegalArgumentException("frameDecodedLimit must be positive: " + frameDecodedLimit);
        }
        this.config = config;
        this.keyProvider = keyProvider;
        this.frameDecodedLimit = frameDecodedLimit;
        this.secureRandom = new SecureRandom();
    }

    @Override
    public Publisher<StorageUnit> apply(StorageUnit unit) {
        return apply(unit, new TransformBoundaryEvidence());
    }

    @Override
    public Publisher<StorageUnit> apply(
            StorageUnit unit, TransformBoundaryEvidence evidence) {
        if (unit instanceof StorageUnit.FileUnit fileUnit) {
            String binding = evidence.dedupWindowBinding().orElseGet(() -> bindingOf(fileUnit.info()));
            return encrypt(fileUnit, binding, evidence);
        }
        if (unit instanceof StorageUnit.CompressedFileUnit compressed) {
            String binding = evidence.dedupWindowBinding().orElseGet(() -> bindingOf(compressed.info()));
            return encrypt(compressed, binding, evidence);
        }
        // Non-whole-object units pass through unchanged (CRYPT is a whole-object step).
        return Mono.just(unit);
    }

    private Publisher<StorageUnit> encrypt(
            StorageUnit unit, String binding, TransformBoundaryEvidence evidence) {
        KeyReference keyRef = config.keyReference().orElseThrow(() ->
                new IllegalStateException("ENABLED_TRANSFORM_NOT_APPLIED: CRYPT key reference missing"));
        ResolvedKey key = keyProvider.resolveCurrent(keyRef.keyId());
        AtomicReference<EncryptionEncode> encodeRef = new AtomicReference<>();
        Flux<DataBuffer> framed = frameAndEncrypt(unit.data(), key, binding, encodeRef, evidence);
        // CRYPT carries only its own encodeRef (decoded-side evidence). For a combined
        // COMPRESS+CRYPT artifact the already-complete COMPRESS descriptor is carried by the
        // per-write TransformBoundaryEvidence accumulator, not copied onto this unit (no
        // nullable dual-meaning field, no cross-step coupling).
        return Mono.just(new StorageUnit.EncryptedFileUnit(
                framed, unit.info(), encodeRef));
    }

    private String algorithmLabel() {
        return config.algorithm().isPostQuantum() ? config.algorithm().name() : ALGORITHM_LABEL;
    }

    private int envelopeVersion() {
        return config.algorithm().isPostQuantum() ? PQC_ENVELOPE_VERSION : ENVELOPE_VERSION;
    }

    private String framingLabel() {
        return config.algorithm().isPostQuantum() ? PQC_FRAMING_LABEL : FRAMING_LABEL;
    }

    private String bindingOf(StorageUnitInfo info) {
        var ctx = info.uploadContext();
        String objectIdentity = ctx.bucket().bucketName() + "/" + ctx.objectKey().key();
        String binding = "envelopeVersion=" + envelopeVersion()
                + ";algorithm=" + algorithmLabel()
                + ";tagSize=" + TAG_BITS
                + ";object=" + objectIdentity
                + ";storageClass=" + ctx.storageClassId().value()
                + ";unit=whole-object";
        // The committed resource binding is the non-secret key reference (keyId), never key material.
        String keyId = config.keyReference().map(KeyReference::keyId).orElse("");
        return binding + ";keyId=" + keyId;
    }

    private Flux<DataBuffer> frameAndEncrypt(
            Flux<DataBuffer> input,
            ResolvedKey key,
            String binding,
            AtomicReference<EncryptionEncode> encodeRef,
            TransformBoundaryEvidence evidence) {
        return Flux.defer(() -> {
            AtomicLong decodedLength = new AtomicLong(0);
            AtomicInteger frameCount = new AtomicInteger(0);
            // Per-frame AAD ordinal: incremented once per emitted frame (1-based) so the
            // associated data binds each frame's position in emission order, independent of
            // the total frame count (which is the descriptor frameCount). The decoder
            // reconstructs the same 1-based ordinal per parsed frame.
            AtomicInteger frameOrdinal = new AtomicInteger(0);
            AtomicLong encodedLength = new AtomicLong(0);
            AtomicReference<PostQuantumKemSealSupport.EncapsulatedObjectKey> pqcStreamKey =
                    new AtomicReference<>();
            MessageDigest digest = sha256();
            MessageDigest encodedDigest = sha256();
            FrameAccumulator accumulator = new FrameAccumulator(
                    frameDecodedLimit, digest, decodedLength, frameCount);

            return input
                    .concatMap(buffer -> Flux.fromIterable(accumulator.append(buffer))
                            .concatMap(frame -> encryptFrame(
                                    frame, key, binding, encodedLength, frameOrdinal,
                                    encodedDigest, pqcStreamKey), 1), 1)
                    .concatWith(Mono.defer(() -> accumulator.finish()
                            .flatMap(frame -> encryptFrame(
                                    frame, key, binding, encodedLength, frameOrdinal,
                                    encodedDigest, pqcStreamKey))))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                    .doOnComplete(() -> {
                        EncryptionEncode encode = new EncryptionEncode(
                                key.keyId(),
                                key.generation(),
                                algorithmLabel(),
                                envelopeVersion(),
                                TAG_BITS,
                                framingLabel(),
                                binding,
                                frameDecodedLimit,
                                decodedLength.get(),
                                ContentHash.of(
                                        ChecksumAlgorithm.SHA256,
                                        HexFormat.of().formatHex(digest.digest())),
                                frameCount.get());
                        encodeRef.set(encode);
                        // CRYPT fills its decoded-side boundary evidence into the per-write
                        // accumulator.
                        evidence.recordEncryptionEncode(encode);
                        // CRYPT also completes the full non-secret EncryptionDescriptor at its
                        // own forward boundary, measuring the encoded side (encoded length and
                        // encoded SHA-256) from the ciphertext stream it emits. This makes the
                        // descriptor available before any downstream structural step (e.g. EC)
                        // splits the ciphertext into shards, so a CRYPT+EC manifest records it
                        // even though the store never writes one whole-object ciphertext.
                        evidence.completeEncryption(new EncryptionDescriptor(
                                encode.keyId(),
                                encode.generation(),
                                encode.algorithm(),
                                encode.envelopeVersion(),
                                encode.tagSize(),
                                encode.framing(),
                                encode.binding(),
                                encode.frameDecodedLimit(),
                                encode.decodedLength(),
                                encodedLength.get(),
                                encode.decodedChecksum(),
                                ContentHash.of(
                                        ChecksumAlgorithm.SHA256,
                                        HexFormat.of().formatHex(encodedDigest.digest())),
                                encode.frameCount()));
                    });
        });
    }

    /**
     * Encrypts one decoded frame with a fresh 96-bit nonce, binding associated data to the
     * envelope version, object identity, frame ordinal, and committed resource binding.
     * Emits the length-prefixed envelope frame and tracks the encoded length.
     */
    private Mono<DataBuffer> encryptFrame(
            byte[] frame,
            ResolvedKey key,
            String binding,
            AtomicLong encodedLength,
            AtomicInteger frameOrdinal,
            MessageDigest encodedDigest,
            AtomicReference<PostQuantumKemSealSupport.EncapsulatedObjectKey> pqcStreamKey) {
        return Mono.fromCallable(() -> {
            int ordinal = frameOrdinal.incrementAndGet();
            byte[] nonce = new byte[NONCE_BYTES];
            secureRandom.nextBytes(nonce);
            byte[] envelope;
            if (config.algorithm().isPostQuantum()) {
                PostQuantumKemSealSupport.EncapsulatedObjectKey pqcKey = pqcStreamKey.get();
                boolean includeKemHeader = false;
                if (pqcKey == null) {
                    pqcKey = PostQuantumKemSealSupport.encapsulateAndSign(
                            config.algorithm(),
                            key.keyId(),
                            key.generation(),
                            key.keyBytes(),
                            binding,
                            secureRandom);
                    pqcStreamKey.set(pqcKey);
                    includeKemHeader = true;
                }
                byte[] aad = associatedData(
                        PQC_ENVELOPE_VERSION,
                        ordinal,
                        binding + "|pqcKemSha384=" + pqcKey.kemCiphertextSha384Hex());
                byte[] ciphertextAndTag = aesGcm(true, pqcKey.objectDek32(), nonce, aad, frame);
                envelope = pqcEnvelope(
                        pqcKey.algId(),
                        includeKemHeader ? pqcKey.kemCiphertext() : new byte[0],
                        includeKemHeader ? pqcKey.mldsaSignature() : new byte[0],
                        nonce,
                        ciphertextAndTag);
            } else {
                byte[] aad = associatedData(ENVELOPE_VERSION, ordinal, binding);
                byte[] ciphertextAndTag = aesGcm(true, key.keyBytes(), nonce, aad, frame);
                envelope = envelope(nonce, ciphertextAndTag);
            }
            byte[] framed = lengthPrefix(envelope);
            encodedLength.addAndGet(framed.length);
            encodedDigest.update(framed);
            return BUF_FACTORY.wrap(framed);
        });
    }

    private byte[] pqcEnvelope(
            byte algId, byte[] kemCt, byte[] mldsaSig, byte[] nonce, byte[] ciphertextAndTag) {
        int headerLen = PQC_ENVELOPE_MAGIC.length + 1 + 2 + kemCt.length + 2 + mldsaSig.length;
        byte[] out = new byte[headerLen + NONCE_BYTES + ciphertextAndTag.length];
        int pos = 0;
        System.arraycopy(PQC_ENVELOPE_MAGIC, 0, out, pos, PQC_ENVELOPE_MAGIC.length);
        pos += PQC_ENVELOPE_MAGIC.length;
        out[pos++] = algId;
        out[pos++] = (byte) ((kemCt.length >>> 8) & 0xff);
        out[pos++] = (byte) (kemCt.length & 0xff);
        if (kemCt.length > 0) {
            System.arraycopy(kemCt, 0, out, pos, kemCt.length);
            pos += kemCt.length;
        }
        out[pos++] = (byte) ((mldsaSig.length >>> 8) & 0xff);
        out[pos++] = (byte) (mldsaSig.length & 0xff);
        if (mldsaSig.length > 0) {
            System.arraycopy(mldsaSig, 0, out, pos, mldsaSig.length);
            pos += mldsaSig.length;
        }
        System.arraycopy(nonce, 0, out, pos, NONCE_BYTES);
        pos += NONCE_BYTES;
        System.arraycopy(ciphertextAndTag, 0, out, pos, ciphertextAndTag.length);
        return out;
    }

    private byte[] envelope(byte[] nonce, byte[] ciphertextAndTag) {
        byte[] envelope = new byte[ENVELOPE_MAGIC.length + NONCE_BYTES + ciphertextAndTag.length];
        System.arraycopy(ENVELOPE_MAGIC, 0, envelope, 0, ENVELOPE_MAGIC.length);
        System.arraycopy(nonce, 0, envelope, ENVELOPE_MAGIC.length, NONCE_BYTES);
        System.arraycopy(ciphertextAndTag, 0, envelope, ENVELOPE_MAGIC.length + NONCE_BYTES,
                ciphertextAndTag.length);
        return envelope;
    }

    private static byte[] lengthPrefix(byte[] payload) {
        byte[] framed = new byte[LENGTH_PREFIX_BYTES + payload.length];
        int n = payload.length;
        framed[0] = (byte) (n >>> 24);
        framed[1] = (byte) (n >>> 16);
        framed[2] = (byte) (n >>> 8);
        framed[3] = (byte) n;
        System.arraycopy(payload, 0, framed, LENGTH_PREFIX_BYTES, payload.length);
        return framed;
    }

    private static byte[] associatedData(int version, int frameOrdinal, String binding) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeIntBE(out, version);
        writeIntBE(out, frameOrdinal);
        try {
            out.write(binding.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("AAD build failed", e);
        }
        return out.toByteArray();
    }

    private static void writeIntBE(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
    }

    /** AES-256-GCM with the pinned 128-bit tag. {@code encrypt=true} for CRYPT, false for DECRYPT. */
    static byte[] aesGcm(boolean encrypt, byte[] keyBytes, byte[] nonce, byte[] aad, byte[] data) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            SecretKeySpec key = new SecretKeySpec(keyBytes, "AES");
            GCMParameterSpec spec = new GCMParameterSpec(TAG_BITS, nonce);
            cipher.init(encrypt ? Cipher.ENCRYPT_MODE : Cipher.DECRYPT_MODE, key, spec);
            cipher.updateAAD(aad);
            return cipher.doFinal(data);
        } catch (javax.crypto.AEADBadTagException e) {
            throw new IllegalStateException(
                    "CRYPT authentication tag verification failed; no plaintext released", e);
        } catch (Exception e) {
            throw new IllegalStateException(
                    "CRYPT AES-GCM operation failed; fail-closed without plaintext", e);
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Bounded decoded-frame accumulator, following the {@code FrameAccumulator} pattern in
     * {@link GzipCompressionStep}. Fills {@code frameDecodedLimit}-byte decoded windows while
     * consuming DataBuffers incrementally, updates the decoded SHA-256 digest and decoded
     * length, and emits each complete frame's decoded bytes. {@code finish()} emits the final
     * partial frame.
     */
    private final class FrameAccumulator {
        private final int frameLimit;
        private final MessageDigest digest;
        private final AtomicLong decodedLength;
        private final AtomicInteger frameCount;
        private final byte[] currentFrame = new byte[frameDecodedLimit];
        private int currentLength;

        private FrameAccumulator(
                int frameLimit,
                MessageDigest digest,
                AtomicLong decodedLength,
                AtomicInteger frameCount) {
            this.frameLimit = frameLimit;
            this.digest = digest;
            this.decodedLength = decodedLength;
            this.frameCount = frameCount;
        }

        private List<byte[]> append(DataBuffer buffer) {
            List<byte[]> completedFrames = new ArrayList<>();
            try {
                while (buffer.readableByteCount() > 0) {
                    int bytesToRead = Math.min(frameLimit - currentLength, buffer.readableByteCount());
                    buffer.read(currentFrame, currentLength, bytesToRead);
                    currentLength += bytesToRead;
                    if (currentLength == frameLimit) {
                        byte[] frame = Arrays.copyOf(currentFrame, currentLength);
                        digest.update(frame);
                        decodedLength.addAndGet(frame.length);
                        frameCount.incrementAndGet();
                        completedFrames.add(frame);
                        currentLength = 0;
                    }
                }
                return completedFrames;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        private Mono<byte[]> finish() {
            if (currentLength == 0) {
                return Mono.empty();
            }
            byte[] frame = Arrays.copyOf(currentFrame, currentLength);
            digest.update(frame);
            decodedLength.addAndGet(frame.length);
            frameCount.incrementAndGet();
            return Mono.just(frame);
        }
    }
}
