package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Complementary JUnit mechanism evidence for the framed GZIP codec boundary of Slice 1
 * (REQ-TRANSFORM-001 compress example). Validates that {@link GzipCompressionStep} produces a
 * physical length-prefixed framed GZIP representation and that {@link GzipCompressionDecoder}
 * returns the exact decoded input while enforcing the committed logical length, per-frame
 * decoded limit, and maximum expansion bound — without aggregating the whole object.
 *
 * This is the framing/codec mechanism boundary only; the S3-visible round trip and committed
 * manifest descriptor are validated through the shared Cucumber feature on the authorized hosts.
 */
class GzipFramedCodecMechanismTest {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int FRAME_DECODED_LIMIT = 64 * 1024;

    private final GzipCompressionDecoder decoder = new GzipCompressionDecoder();

    /** Deterministic compressible fixture: repeated 31-byte pattern. */
    private static byte[] fixture(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) ((i * 31 + 17) & 0xff);
        }
        return data;
    }

    /**
     * Seeded deterministic high-entropy fixture: {@code SHA-256(seed || uint32 blockIndex)}
     * expanded block by block. SHA-256 output is cryptographically random-looking, so the
     * content is genuinely incompressible and the expansion is fully reproducible across runs.
     */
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
            byte[] blockDigest = digest.digest(input); // one-shot: resets the digest for each block
            int n = Math.min(blockDigest.length, length - offset);
            System.arraycopy(blockDigest, 0, data, offset, n);
            offset += n;
            block++;
        }
        return data;
    }

    private static int readInt(byte[] b, int offset) {
        return ((b[offset] & 0xff) << 24)
                | ((b[offset + 1] & 0xff) << 16)
                | ((b[offset + 2] & 0xff) << 8)
                | (b[offset + 3] & 0xff);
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
            // Read bytes directly from the joined/pooled buffer rather than ByteBuffer::array,
            // which fails on joined or pooled buffers.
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

    @Test
    void compressRoundTrip_returnsExactDecodedInput() {
        byte[] plaintext = fixture(4194304);
        FramedCodec codec = compressToFramed(plaintext);
        FramedCompressionDescriptor encode = codec.encode();

        assertThat(encode.algorithm()).isEqualTo(CompressionAlgorithm.GZIP);
        assertThat(encode.decodedLength()).isEqualTo(plaintext.length);
        assertThat(encode.frameCount()).isEqualTo(64); // 4194304 / 65536
        assertThat(encode.decodedChecksum().value())
                .isEqualTo(HexFormat.of().formatHex(sha256(plaintext)));
        // The step computes the COMPLETE descriptor at its forward boundary: the encoded side
        // (length + SHA-256 over the framed GZIP output) is measured by the codec itself, not
        // reconstructed by the store.
        assertThat(encode.encodedLength()).isEqualTo(codec.framed().length);
        assertThat(encode.encodedChecksum().value())
                .isEqualTo(HexFormat.of().formatHex(sha256(codec.framed())));

        byte[] decoded = collect(decoder.decode(
                buffers(codec.framed()), encode.decodedLength(),
                encode.maxExpansionBytes(), encode.frameDecodedLimit()));

        assertThat(decoded).isEqualTo(plaintext);
    }

    @Test
    void compressRoundTrip_incompressibleInput_isStillFramedAndReversible() {
        // Genuine high-entropy input: a seeded deterministic SHA-256 expansion so the content is
        // actually incompressible. (A 256-byte-periodic formula XORed with a constant is still
        // highly compressible; SHA-256 output is not.) Physical activation is proven by the
        // length-prefixed framing and exact reversibility, never by a size-shrink assertion.
        byte[] highEntropy = highEntropyFixture(FRAME_DECODED_LIMIT);
        FramedCodec codec = compressToFramed(highEntropy);
        byte[] framed = codec.framed();

        // Physically framed: the stream opens with a uint32 BE length prefix that parses to the
        // first GZIP member length, and that member carries the RFC-1952 GZIP magic. Because the
        // fixture is exactly one 64 KiB frame, the whole stream is [4-byte length][one GZIP member].
        int memberLength = readInt(framed, 0);
        assertThat(memberLength).isPositive();
        assertThat(framed.length).isEqualTo(4 + memberLength);
        assertThat(framed[4]).isEqualTo((byte) 0x1f);
        assertThat(framed[5]).isEqualTo((byte) 0x8b);
        // Incompressible content grows under GZIP framing (frame length prefix + deflate overhead),
        // so the stored artifact is strictly larger than the plaintext — never pass-through.
        assertThat(framed.length).isGreaterThan(highEntropy.length);

        byte[] decoded = collect(decoder.decode(
                buffers(framed), codec.encode().decodedLength(),
                codec.encode().maxExpansionBytes(),
                codec.encode().frameDecodedLimit()));
        // Exactly reversible: the decoder returns the identical high-entropy plaintext.
        assertThat(decoded).isEqualTo(highEntropy);
    }

    @Test
    void step_rejectsNonGzipAlgorithm_failClosedBeforeWriting() {
        // RQR-005: the factory routes every StepSpec.Compress to GzipCompressionStep, which is a
        // GZIP-only JDK codec. A ZSTD/LZ4 config must be rejected before any byte is written so
        // GZIP bytes are never labelled as the declared non-GZIP algorithm.
        assertThatThrownBy(() -> new GzipCompressionStep(
                CompressionConfig.of(CompressionAlgorithm.ZSTD, 3), FRAME_DECODED_LIMIT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsupported-algorithm");
        assertThatThrownBy(() -> new GzipCompressionStep(
                CompressionConfig.of(CompressionAlgorithm.LZ4, 3), FRAME_DECODED_LIMIT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unsupported-algorithm");
    }

    @Test
    void decoder_rejectsOutputBeyondCommittedLogicalLength() {
        byte[] plaintext = fixture(131072); // two 64KiB frames
        FramedCodec codec = compressToFramed(plaintext);

        assertThatThrownBy(() -> collect(decoder.decode(
                buffers(codec.framed()), 65536, // committed logical length too small
                131072, FRAME_DECODED_LIMIT)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("committed logical length");
    }

    @Test
    void decoder_rejectsOutputBeyondMaximumExpansionBound() {
        byte[] plaintext = fixture(131072);
        FramedCodec codec = compressToFramed(plaintext);

        assertThatThrownBy(() -> collect(decoder.decode(
                buffers(codec.framed()), 131072,
                65536, // max expansion bound smaller than decoded output
                FRAME_DECODED_LIMIT)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("maximum expansion");
    }

    @Test
    void decoder_rejectsTruncatedFramedStream() {
        byte[] plaintext = fixture(65536);
        FramedCodec codec = compressToFramed(plaintext);
        byte[] truncated = java.util.Arrays.copyOf(codec.framed(), codec.framed().length - 5);

        assertThatThrownBy(() -> collect(decoder.decode(
                buffers(truncated), plaintext.length, plaintext.length, FRAME_DECODED_LIMIT)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("truncated");
    }

    private record FramedCodec(byte[] framed, FramedCompressionDescriptor encode) {}

    private static FramedCodec compressToFramed(byte[] plaintext) {
        GzipCompressionStep step = new GzipCompressionStep(
                CompressionConfig.of(CompressionAlgorithm.GZIP, 6), FRAME_DECODED_LIMIT);
        StorageUnit unit = Flux.from(step.apply(new StorageUnit.FileUnit(
                buffers(plaintext), info(plaintext))))
                .toIterable().iterator().next();
        assertThat(unit).isInstanceOf(StorageUnit.CompressedFileUnit.class);
        StorageUnit.CompressedFileUnit compressed = (StorageUnit.CompressedFileUnit) unit;
        // Single subscription: the framed Flux wraps a single-use input DataBuffer and must
        // never be re-subscribed. Collect it once to fill the encodeRef and capture the framed
        // bytes; the decoder is always fed a fresh Flux.just of the captured bytes.
        byte[] framed = collect(compressed.data());
        return new FramedCodec(framed, compressed.encode());
    }
}
