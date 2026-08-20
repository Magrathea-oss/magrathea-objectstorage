package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.EncryptionEncode;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionConfig;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import com.example.magrathea.storageengine.infrastructure.filesystem.AesGcmKeyProvider;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Complementary JUnit mechanism evidence for the authenticated-encryption codec boundary of
 * Slice 2 (REQ-TRANSFORM-001 crypt example). Validates that {@link AesGcmEncryptionStep}
 * produces a physical length-prefixed {@code MAGCRYP1} authenticated ciphertext-envelope and
 * that {@link AesGcmEncryptionDecoder} returns the exact authenticated plaintext while
 * enforcing the envelope version, associated-data binding, named key generation, tag, and
 * committed decoded length/checksum — without aggregating the whole object and without ever
 * exposing key material.
 *
 * This is the authenticated-encryption/envelope mechanism boundary only; the S3-visible round
 * trip, committed manifest descriptor, and physical artifact are validated through the shared
 * Cucumber feature on the authorized hosts.
 */
class AesGcmCodecMechanismTest {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int FRAME_DECODED_LIMIT = 64 * 1024;
    private static final String KEY_ID = "crypt-key-001";
    private static final byte[] KEY_BYTES = Base64.getDecoder().decode(
        "pr/JDVrarIbAEz6R1w6n7cM17IuL0J8C5VQaFFIF0LI=");
    private static final byte[] ENVELOPE_MAGIC = "MAGCRYP1".getBytes(java.nio.charset.StandardCharsets.US_ASCII);
    private static final int NONCE_BYTES = 12;

    private final AesGcmKeyProvider keyProvider =
            new AesGcmKeyProvider(Map.of(KEY_ID, Map.of(1, KEY_BYTES)));

    /** Deterministic fixture: repeated 31-byte formula. */
    private static byte[] fixture(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) ((i * 31 + 17) & 0xff);
        }
        return data;
    }

    /** Seeded deterministic high-entropy fixture: SHA-256 expansion so content is random-looking. */
    private static byte[] highEntropyFixture(int length) {
        byte[] data = new byte[length];
        MessageDigest digest;
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
        byte[] seed = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        int offset = 0;
        int block = 0;
        while (offset < length) {
            byte[] input = new byte[seed.length + 4];
            System.arraycopy(seed, 0, input, 0, seed.length);
            input[seed.length] = (byte) (block >>> 24);
            input[seed.length + 1] = (byte) (block >>> 16);
            input[seed.length + 2] = (byte) (block >>> 8);
            input[seed.length + 3] = (byte) block;
            byte[] blockDigest = digest.digest(input);
            int n = Math.min(blockDigest.length, length - offset);
            System.arraycopy(blockDigest, 0, data, offset, n);
            offset += n;
            block++;
        }
        return data;
    }

    private static byte[] sha256(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return md.digest(data);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static Flux<DataBuffer> buffers(byte[] data) {
        return Flux.just(BUF_FACTORY.wrap(data));
    }

    private static byte[] collect(Flux<DataBuffer> flux) {
        DataBuffer joined = DataBufferUtils.join(flux).block();
        try {
            byte[] bytes = new byte[joined.readableByteCount()];
            joined.read(bytes);
            return bytes;
        } finally {
            DataBufferUtils.release(joined);
        }
    }

    private static StorageUnitInfo info(byte[] data) {
        UploadRequestContext ctx = UploadRequestContext.of(
                com.example.magrathea.storageengine.domain.valueobject.ObjectKey.of("test-bucket", "key"),
                com.example.magrathea.storageengine.domain.valueobject.BucketRef.of(
                        com.example.magrathea.storageengine.domain.valueobject.BucketId.of("test-bucket"),
                        "test-bucket"),
                StorageClassId.STANDARD,
                ObjectContentDescriptor.of("application/octet-stream", data.length),
                ObjectMetadataDescriptor.empty(),
                EncryptionRequest.none(),
                Optional.empty());
        return StorageUnitInfo.of(ctx, data.length);
    }

    private static int readInt(byte[] b, int offset) {
        return ((b[offset] & 0xff) << 24)
                | ((b[offset + 1] & 0xff) << 16)
                | ((b[offset + 2] & 0xff) << 8)
                | (b[offset + 3] & 0xff);
    }

    private record FramedCodec(byte[] framed, EncryptionDescriptor descriptor) {}

    /** Encrypts to a framed authenticated-ciphertext stream and completes the CRYPT descriptor. */
    private FramedCodec encryptToFramed(byte[] plaintext) {
        AesGcmEncryptionStep step = new AesGcmEncryptionStep(
                EncryptionConfig.of(EncryptionAlgorithm.AES_GCM, KeyReference.of(KEY_ID)),
                keyProvider, FRAME_DECODED_LIMIT);
        StorageUnit unit = Flux.from(step.apply(new StorageUnit.FileUnit(
                buffers(plaintext), info(plaintext))))
                .toIterable().iterator().next();
        assertThat(unit).isInstanceOf(StorageUnit.EncryptedFileUnit.class);
        StorageUnit.EncryptedFileUnit encrypted = (StorageUnit.EncryptedFileUnit) unit;
        // Single subscription: collect the framed ciphertext once to fill the encodeRef and
        // capture the framed bytes; the decoder is always fed a fresh Flux.just of captured bytes.
        byte[] framed = collect(encrypted.data());
        EncryptionEncode encode = encrypted.encode();
        EncryptionDescriptor descriptor = new EncryptionDescriptor(
                encode.keyId(), encode.generation(), encode.algorithm(),
                encode.envelopeVersion(), encode.tagSize(), encode.framing(),
                encode.binding(), encode.frameDecodedLimit(), encode.decodedLength(),
                framed.length,
                encode.decodedChecksum(),
                ContentHash.of(ChecksumAlgorithm.SHA256, HexFormat.of().formatHex(sha256(framed))),
                encode.frameCount());
        return new FramedCodec(framed, descriptor);
    }

    @Test
    void cryptRoundTrip_returnsExactAuthenticatedPlaintext() {
        byte[] plaintext = fixture(4194304);
        FramedCodec codec = encryptToFramed(plaintext);
        EncryptionDescriptor descriptor = codec.descriptor();

        assertThat(descriptor.keyId()).isEqualTo(KEY_ID);
        assertThat(descriptor.generation()).isEqualTo(1);
        assertThat(descriptor.algorithm()).isEqualTo("AES_GCM");
        assertThat(descriptor.envelopeVersion()).isEqualTo(1);
        assertThat(descriptor.tagSize()).isEqualTo(128);
        assertThat(descriptor.decodedLength()).isEqualTo(plaintext.length);
        assertThat(descriptor.encodedLength()).isEqualTo(codec.framed().length);
        assertThat(descriptor.decodedChecksum().value())
                .isEqualTo(HexFormat.of().formatHex(sha256(plaintext)));

        byte[] decoded = collect(new AesGcmEncryptionDecoder(keyProvider)
                .decode(buffers(codec.framed()), descriptor));
        assertThat(decoded).isEqualTo(plaintext);
    }

    @Test
    void envelopeLayout_andMagicAreVersionedAndPhysical() {
        byte[] plaintext = fixture(FRAME_DECODED_LIMIT);
        FramedCodec codec = encryptToFramed(plaintext);
        byte[] framed = codec.framed();

        // The stream opens with a uint32 BE length prefix parsing to the first envelope length,
        // and that envelope carries the versioned MAGCRYP1 magic — never pass-through.
        int envelopeLength = readInt(framed, 0);
        assertThat(envelopeLength).isPositive();
        assertThat(framed.length).isEqualTo(4 + envelopeLength);
        for (int i = 0; i < ENVELOPE_MAGIC.length; i++) {
            assertThat(framed[4 + i]).isEqualTo(ENVELOPE_MAGIC[i]);
        }
        // Envelope layout: magic(8) || nonce(12) || ciphertext-and-tag(≥ tag 16).
        assertThat(envelopeLength).isGreaterThan(ENVELOPE_MAGIC.length + NONCE_BYTES + 16);

        byte[] decoded = collect(new AesGcmEncryptionDecoder(keyProvider)
                .decode(buffers(framed), codec.descriptor()));
        assertThat(decoded).isEqualTo(plaintext);
    }

    @Test
    void identicalWritesProduceDifferentCiphertext_bothDecrypt() {
        byte[] plaintext = fixture(131072); // two 64KiB frames
        FramedCodec first = encryptToFramed(plaintext);
        FramedCodec second = encryptToFramed(plaintext);

        // Nonce uniqueness (ADR 0095 §5): identical input, different valid ciphertext.
        assertThat(first.framed()).isNotEqualTo(second.framed());
        assertThat(first.descriptor().encodedLength()).isEqualTo(first.framed().length);
        assertThat(second.descriptor().encodedLength()).isEqualTo(second.framed().length);

        AesGcmEncryptionDecoder decoder = new AesGcmEncryptionDecoder(keyProvider);
        assertThat(collect(decoder.decode(buffers(first.framed()), first.descriptor())))
                .isEqualTo(plaintext);
        assertThat(collect(decoder.decode(buffers(second.framed()), second.descriptor())))
                .isEqualTo(plaintext);
    }

    @Test
    void tagTamper_failsClosed_noPlaintextReleased() {
        byte[] plaintext = fixture(65536);
        FramedCodec codec = encryptToFramed(plaintext);
        byte[] tampered = codec.framed().clone();
        // Flip one byte in the final authentication tag region.
        tampered[tampered.length - 1] ^= 0x01;

        assertThatThrownBy(() -> collect(new AesGcmEncryptionDecoder(keyProvider)
                .decode(buffers(tampered), codec.descriptor())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("authentication");
    }

    @Test
    void missingKeyGeneration_failsClosed_noPlaintextReleased() {
        byte[] plaintext = fixture(65536);
        FramedCodec codec = encryptToFramed(plaintext);
        // A key provider that retains no generation for the committed key id cannot decrypt.
        AesGcmKeyProvider emptyProvider = new AesGcmKeyProvider(Map.of());

        assertThatThrownBy(() -> collect(new AesGcmEncryptionDecoder(emptyProvider)
                .decode(buffers(codec.framed()), codec.descriptor())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not retained as decrypt-capable");
    }

    @Test
    void changedBinding_failsClosed_noPlaintextReleased() {
        byte[] plaintext = fixture(65536);
        FramedCodec codec = encryptToFramed(plaintext);
        // A different associated-data binding must fail the GCM tag before any plaintext.
        EncryptionDescriptor wrongBinding = new EncryptionDescriptor(
                codec.descriptor().keyId(), codec.descriptor().generation(),
                codec.descriptor().algorithm(), codec.descriptor().envelopeVersion(),
                codec.descriptor().tagSize(), codec.descriptor().framing(),
                "changed-binding", codec.descriptor().frameDecodedLimit(),
                codec.descriptor().decodedLength(), codec.descriptor().encodedLength(),
                codec.descriptor().decodedChecksum(), codec.descriptor().encodedChecksum(),
                codec.descriptor().frameCount());

        assertThatThrownBy(() -> collect(new AesGcmEncryptionDecoder(keyProvider)
                .decode(buffers(codec.framed()), wrongBinding)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("authentication");
    }

    @Test
    void associatedData_bindsVersionOrdinalAndObject() {
        byte[] plaintext = fixture(65536);
        FramedCodec codec = encryptToFramed(plaintext);
        String binding = codec.descriptor().binding();
        assertThat(binding).contains("envelopeVersion=1");
        assertThat(binding).contains("algorithm=AES_GCM");
        assertThat(binding).contains("object=test-bucket/key");
        assertThat(binding).contains("keyId=" + KEY_ID);
        // Only the non-secret key id is bound, never key material.
        assertThat(binding).doesNotContain(HexFormat.of().formatHex(KEY_BYTES));
    }

    @Test
    void highEntropyInput_isPhysicallyEnvelopedAndExactlyReversible() {
        byte[] highEntropy = highEntropyFixture(FRAME_DECODED_LIMIT);
        FramedCodec codec = encryptToFramed(highEntropy);
        byte[] framed = codec.framed();
        int envelopeLength = readInt(framed, 0);
        assertThat(framed.length).isEqualTo(4 + envelopeLength);
        for (int i = 0; i < ENVELOPE_MAGIC.length; i++) {
            assertThat(framed[4 + i]).isEqualTo(ENVELOPE_MAGIC[i]);
        }

        byte[] decoded = collect(new AesGcmEncryptionDecoder(keyProvider)
                .decode(buffers(framed), codec.descriptor()));
        assertThat(decoded).isEqualTo(highEntropy);
    }

    @Test
    void decoder_rejectsOutputBeyondCommittedDecodedLength() {
        byte[] plaintext = fixture(131072); // two 64KiB frames
        FramedCodec codec = encryptToFramed(plaintext);
        EncryptionDescriptor wrongLength = new EncryptionDescriptor(
                codec.descriptor().keyId(), codec.descriptor().generation(),
                codec.descriptor().algorithm(), codec.descriptor().envelopeVersion(),
                codec.descriptor().tagSize(), codec.descriptor().framing(),
                codec.descriptor().binding(), codec.descriptor().frameDecodedLimit(),
                65536, // committed decoded length too small
                codec.descriptor().encodedLength(),
                codec.descriptor().decodedChecksum(), codec.descriptor().encodedChecksum(),
                codec.descriptor().frameCount());

        assertThatThrownBy(() -> collect(new AesGcmEncryptionDecoder(keyProvider)
                .decode(buffers(codec.framed()), wrongLength)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("exceeds the committed decoded length");
    }
}
