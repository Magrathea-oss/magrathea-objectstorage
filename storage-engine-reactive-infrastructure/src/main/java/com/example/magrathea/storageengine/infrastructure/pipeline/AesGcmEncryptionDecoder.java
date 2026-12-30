package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.EncryptionDecoderPort;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.application.port.ResolvedKey;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Inverse DECRYPT implementation for the length-prefixed authenticated-ciphertext framing
 * produced by {@link AesGcmEncryptionStep} (ADR 0095 §5). Consumes the self-describing
 * ciphertext-envelope stream and emits the authenticated plaintext stream, enforcing:
 *
 * <ul>
 *   <li>the committed envelope version, magic, nonce length, and tag size;</li>
 *   <li>the associated-data binding (envelope version + object identity + frame ordinal +
 *       committed resource binding) — a changed binding or moved/reordered frame fails the
 *       GCM tag and releases no plaintext;</li>
 *   <li>the named key generation (missing generation fails closed with no plaintext);</li>
 *   <li>the committed decoded length — the decoded stream must equal it exactly at completion;</li>
 *   <li>the committed decoded SHA-256 — verified before the stream completes; and</li>
 *   <li>a bounded encoded-frame window so the parser never allocates from an
 *       attacker-controlled unbounded length.</li>
 * </ul>
 *
 * The decoder never aggregates the whole object: it parses and authenticates one bounded frame
 * at a time under downstream demand, releasing each plaintext frame only after its GCM tag
 * verifies. Reads are driven by the committed {@link EncryptionDescriptor} and the named key
 * generation retained by the {@link KeyProvider}; the codec is never rediscovered from the
 * current policy catalog.
 */
public class AesGcmEncryptionDecoder implements EncryptionDecoderPort {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int LENGTH_PREFIX_BYTES = 4;
    /** Encoded-frame bound: decoded limit plus bounded PQC ML-KEM-1024 + ML-DSA-87 header margin. */
    private static final int ENCODED_MARGIN_BYTES = 16_384;

    private final KeyProvider keyProvider;

    public AesGcmEncryptionDecoder(KeyProvider keyProvider) {
        this.keyProvider = java.util.Objects.requireNonNull(keyProvider, "keyProvider must not be null");
    }

    @Override
    public Flux<DataBuffer> decode(
            Flux<DataBuffer> ciphertext,
            EncryptionDescriptor descriptor) {
        if (descriptor == null) {
            throw new IllegalArgumentException("descriptor must not be null");
        }
        return Flux.defer(() -> {
            int maxEncodedFrameBytes = Math.toIntExact(descriptor.frameDecodedLimit() + ENCODED_MARGIN_BYTES);
            FrameParser parser = new FrameParser(maxEncodedFrameBytes);
            AtomicLong decodedTotal = new AtomicLong(0);
            AtomicLong committedTotal = new AtomicLong(descriptor.decodedLength());
            AtomicInteger frameOrdinal = new AtomicInteger(0);
            AtomicReference<PostQuantumKemSealSupport.DecapsulatedObjectKey> pqcStreamKey =
                    new AtomicReference<>();
            MessageDigest digest = sha256();

            return ciphertext
                    .concatMap(buffer -> Flux.fromIterable(parser.append(buffer))
                            .concatMap(frame -> decryptFrame(frame, descriptor, digest,
                                    decodedTotal, committedTotal, frameOrdinal, pqcStreamKey), 1), 1)
                    .concatWith(Mono.defer(() -> parser.finish()
                            .flatMap(frame -> decryptFrame(frame, descriptor, digest,
                                    decodedTotal, committedTotal, frameOrdinal, pqcStreamKey))))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                    .doOnComplete(() -> verifyCommitted(descriptor, decodedTotal, digest));
        });
    }

    private Mono<DataBuffer> decryptFrame(
            byte[] encoded,
            EncryptionDescriptor descriptor,
            MessageDigest digest,
            AtomicLong decodedTotal,
            AtomicLong committedTotal,
            AtomicInteger frameOrdinal,
            AtomicReference<PostQuantumKemSealSupport.DecapsulatedObjectKey> pqcStreamKey) {
        return Mono.fromCallable(() -> {
            int ordinal = frameOrdinal.incrementAndGet();
            byte[] plaintext = isPostQuantumDescriptor(descriptor)
                    ? decryptPostQuantumEnvelope(encoded, descriptor, ordinal, pqcStreamKey)
                    : decryptClassicalEnvelope(encoded, descriptor, ordinal);
            long total = decodedTotal.addAndGet(plaintext.length);
            if (total > committedTotal.get()) {
                throw new IllegalStateException(
                        "DECRYPT output exceeds the committed decoded length");
            }
            digest.update(plaintext);
            return BUF_FACTORY.wrap(plaintext);
        });
    }

    private static boolean isPostQuantumDescriptor(EncryptionDescriptor descriptor) {
        String alg = descriptor.algorithm();
        if (EncryptionAlgorithm.ML_KEM_768_AES_256_GCM.name().equals(alg)
                || EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM.name().equals(alg)) {
            return true;
        }
        if (AesGcmEncryptionStep.ALGORITHM_LABEL.equals(alg)) {
            return false;
        }
        throw new IllegalStateException(
                "DECRYPT unsupported encryption algorithm in descriptor: " + alg + "; fail-closed");
    }

    private byte[] decryptPostQuantumEnvelope(
            byte[] encoded,
            EncryptionDescriptor descriptor,
            int ordinal,
            AtomicReference<PostQuantumKemSealSupport.DecapsulatedObjectKey> pqcStreamKey) {
        int minHeader = AesGcmEncryptionStep.PQC_ENVELOPE_MAGIC.length + 1 + 2 + 2;
        if (encoded.length < minHeader + AesGcmEncryptionStep.NONCE_BYTES + 16) {
            throw new IllegalStateException(
                    "DECRYPT PQC frame is shorter than minimum MAGPQC01 layout; no plaintext released");
        }
        for (int i = 0; i < AesGcmEncryptionStep.PQC_ENVELOPE_MAGIC.length; i++) {
            if (encoded[i] != AesGcmEncryptionStep.PQC_ENVELOPE_MAGIC[i]) {
                throw new IllegalStateException(
                        "DECRYPT PQC envelope magic mismatch; malformed MAGPQC01 envelope (fail-closed)");
            }
        }
        int pos = AesGcmEncryptionStep.PQC_ENVELOPE_MAGIC.length;
        byte algId = encoded[pos++];
        int kemLen = ((encoded[pos] & 0xff) << 8) | (encoded[pos + 1] & 0xff);
        pos += 2;
        if (pos + kemLen + 2 > encoded.length) {
            throw new IllegalStateException("DECRYPT truncated ML-KEM ciphertext in MAGPQC01 frame");
        }
        byte[] kemCt = Arrays.copyOfRange(encoded, pos, pos + kemLen);
        pos += kemLen;
        int sigLen = ((encoded[pos] & 0xff) << 8) | (encoded[pos + 1] & 0xff);
        pos += 2;
        if (pos + sigLen + AesGcmEncryptionStep.NONCE_BYTES + 16 > encoded.length) {
            throw new IllegalStateException("DECRYPT truncated ML-DSA signature in MAGPQC01 frame");
        }
        byte[] mldsaSig = Arrays.copyOfRange(encoded, pos, pos + sigLen);
        pos += sigLen;

        EncryptionAlgorithm expectedAlg = EncryptionAlgorithm.valueOf(descriptor.algorithm());
        PostQuantumKemSealSupport.DecapsulatedObjectKey decKey;
        if (ordinal == 1) {
            if (kemLen == 0 || sigLen == 0) {
                throw new IllegalStateException(
                        "DECRYPT first MAGPQC01 frame missing ML-KEM encapsulation or ML-DSA seal");
            }
            byte[] masterSeed = resolveKeyBytes(descriptor);
            decKey = PostQuantumKemSealSupport.verifyAndDecapsulate(
                    expectedAlg,
                    algId,
                    descriptor.keyId(),
                    descriptor.generation(),
                    masterSeed,
                    descriptor.binding(),
                    kemCt,
                    mldsaSig);
            pqcStreamKey.set(decKey);
        } else {
            if (kemLen != 0 || sigLen != 0) {
                throw new IllegalStateException(
                        "DECRYPT unexpected extra KEM/signature header on continuation MAGPQC01 frame");
            }
            if (PostQuantumKemSealSupport.algorithmForId(algId) != expectedAlg) {
                throw new IllegalStateException(
                        "DECRYPT continuation MAGPQC01 algorithm mismatch; fail-closed");
            }
            decKey = pqcStreamKey.get();
            if (decKey == null) {
                throw new IllegalStateException("DECRYPT missing decapsulated PQC stream key");
            }
        }

        byte[] nonce = Arrays.copyOfRange(encoded, pos, pos + AesGcmEncryptionStep.NONCE_BYTES);
        pos += AesGcmEncryptionStep.NONCE_BYTES;
        byte[] ciphertextAndTag = Arrays.copyOfRange(encoded, pos, encoded.length);
        byte[] aad = associatedData(
                descriptor.envelopeVersion(),
                ordinal,
                descriptor.binding() + "|pqcKemSha384=" + decKey.kemCiphertextSha384Hex());
        byte[] plaintext = AesGcmEncryptionStep.aesGcm(
                false, decKey.objectDek32(), nonce, aad, ciphertextAndTag);
        if (plaintext.length == 0) {
            throw new IllegalStateException(
                    "DECRYPT produced an empty PQC frame; layout contradiction (fail-closed)");
        }
        return plaintext;
    }

    private byte[] decryptClassicalEnvelope(
            byte[] encoded, EncryptionDescriptor descriptor, int ordinal) {
        if (encoded.length < AesGcmEncryptionStep.ENVELOPE_MAGIC.length
                + AesGcmEncryptionStep.NONCE_BYTES + 16) {
            throw new IllegalStateException(
                    "DECRYPT frame is shorter than the minimum envelope layout; no plaintext released");
        }
        // Verify the versioned magic.
        for (int i = 0; i < AesGcmEncryptionStep.ENVELOPE_MAGIC.length; i++) {
            if (encoded[i] != AesGcmEncryptionStep.ENVELOPE_MAGIC[i]) {
                throw new IllegalStateException(
                        "DECRYPT envelope magic mismatch; malformed envelope (fail-closed)");
            }
        }
        int magicLen = AesGcmEncryptionStep.ENVELOPE_MAGIC.length;
        byte[] nonce = Arrays.copyOfRange(encoded, magicLen, magicLen + AesGcmEncryptionStep.NONCE_BYTES);
        byte[] ciphertextAndTag = Arrays.copyOfRange(
                encoded, magicLen + AesGcmEncryptionStep.NONCE_BYTES, encoded.length);
        byte[] aad = associatedData(descriptor.envelopeVersion(), ordinal, descriptor.binding());
        byte[] keyBytes = resolveKeyBytes(descriptor);
        byte[] plaintext = AesGcmEncryptionStep.aesGcm(false, keyBytes, nonce, aad, ciphertextAndTag);
        if (plaintext.length == 0) {
            throw new IllegalStateException(
                    "DECRYPT produced an empty frame; layout contradiction (fail-closed)");
        }
        return plaintext;
    }

    private byte[] resolveKeyBytes(EncryptionDescriptor descriptor) {
        ResolvedKey resolved = keyProvider.resolve(descriptor.keyId(), descriptor.generation())
                .orElseThrow(() -> new IllegalStateException(
                        "DECRYPT key generation " + descriptor.generation()
                                + " for key id " + descriptor.keyId()
                                + " is not retained as decrypt-capable; no plaintext released"));
        return resolved.keyBytes();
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

    private static void verifyCommitted(
            EncryptionDescriptor descriptor, AtomicLong decodedTotal, MessageDigest digest) {
        long decoded = decodedTotal.get();
        if (decoded != descriptor.decodedLength()) {
            throw new IllegalStateException(
                    "DECRYPT output length " + decoded
                            + " differs from the committed decoded length "
                            + descriptor.decodedLength());
        }
        String computed = HexFormat.of().formatHex(digest.digest());
        if (!computed.equals(descriptor.decodedChecksum().value())) {
            throw new IllegalStateException(
                    "DECRYPT decoded SHA-256 differs from the committed decoded checksum; "
                            + "no plaintext released");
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
     * Bounded length-prefixed frame parser for the authenticated-ciphertext framing. Extracts
     * complete {@code [uint32 BE envelopeLength][envelope]} frames. A declared envelope length
     * that exceeds the configured bound fails immediately so no allocation is
     * attacker-controlled.
     */
    private static final class FrameParser {
        private final byte[] buffer;
        private final int maxEncodedFrameBytes;
        private int length;

        private FrameParser(int maxEncodedFrameBytes) {
            this.maxEncodedFrameBytes = maxEncodedFrameBytes;
            this.buffer = new byte[LENGTH_PREFIX_BYTES + maxEncodedFrameBytes];
        }

        private List<byte[]> append(DataBuffer data) {
            List<byte[]> frames = new ArrayList<>();
            try {
                byte[] src = new byte[data.readableByteCount()];
                data.read(src);
                int srcPos = 0;
                while (srcPos < src.length) {
                    int space = buffer.length - length;
                    if (space <= 0) {
                        throw new IllegalStateException(
                                "Ciphertext stream exceeds the bounded encoded-frame window");
                    }
                    int toCopy = Math.min(space, src.length - srcPos);
                    System.arraycopy(src, srcPos, buffer, length, toCopy);
                    length += toCopy;
                    srcPos += toCopy;
                    frames.addAll(extractFrames());
                }
                return frames;
            } finally {
                DataBufferUtils.release(data);
            }
        }

        private List<byte[]> extractFrames() {
            List<byte[]> frames = new ArrayList<>();
            int consumed = 0;
            while (true) {
                int remaining = length - consumed;
                if (remaining < LENGTH_PREFIX_BYTES) {
                    break;
                }
                int encodedLength = readInt(buffer, consumed);
                if (encodedLength > maxEncodedFrameBytes) {
                    throw new IllegalStateException(
                            "Ciphertext stream declares an encoded frame larger than the bounded "
                                    + "window: " + encodedLength);
                }
                if (remaining < LENGTH_PREFIX_BYTES + encodedLength) {
                    break;
                }
                byte[] frame = Arrays.copyOfRange(
                        buffer, consumed + LENGTH_PREFIX_BYTES,
                        consumed + LENGTH_PREFIX_BYTES + encodedLength);
                frames.add(frame);
                consumed += LENGTH_PREFIX_BYTES + encodedLength;
            }
            if (consumed > 0) {
                System.arraycopy(buffer, consumed, buffer, 0, length - consumed);
                length -= consumed;
            }
            return frames;
        }

        private Mono<byte[]> finish() {
            if (length == 0) {
                return Mono.empty();
            }
            if (length < LENGTH_PREFIX_BYTES) {
                return Mono.error(new IllegalStateException(
                        "Ciphertext stream ended with a truncated length prefix"));
            }
            int encodedLength = readInt(buffer, 0);
            if (length != LENGTH_PREFIX_BYTES + encodedLength) {
                return Mono.error(new IllegalStateException(
                        "Ciphertext stream ended with a truncated frame body"));
            }
            byte[] frame = Arrays.copyOfRange(
                    buffer, LENGTH_PREFIX_BYTES, LENGTH_PREFIX_BYTES + encodedLength);
            length = 0;
            return Mono.just(frame);
        }

        private static int readInt(byte[] b, int offset) {
            return ((b[offset] & 0xff) << 24)
                    | ((b[offset + 1] & 0xff) << 16)
                    | ((b[offset + 2] & 0xff) << 8)
                    | (b[offset + 3] & 0xff);
        }
    }
}
