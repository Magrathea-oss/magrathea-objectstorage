package com.example.magrathea.s3api.security;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3AwsChunkedBodyDecoderTest {
    private static final DefaultDataBufferFactory BUFFERS =
            new DefaultDataBufferFactory();
    private static final long REFLECTED_POLYNOMIAL = 0x9a6c9329ac4bc9b5L;

    @Test
    void decodesFragmentedChunksAndVerifiesTheAnnouncedCrc64NvmeTrailer() {
        byte[] first = "first-frame".getBytes(StandardCharsets.UTF_8);
        byte[] second = new byte[]{0, 1, 2, 3, 4};
        byte[] expected = concat(first, second);
        byte[] encoded = encoded(List.of(first, second), checksumTrailer(expected));
        S3AwsChunkedBodyDecoder.Specification specification =
                S3AwsChunkedBodyDecoder.specification(Integer.toString(expected.length),
                        S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER);
        S3AwsChunkedBodyDecoder.Decoding decoding = S3AwsChunkedBodyDecoder.decode(
                oneByteBuffers(encoded), BUFFERS, specification);

        assertArrayEquals(expected, join(decoding.body()));
        assertTrue(decoding.maximumRetainedBytes() <= 8 * 1024 + 1,
                "decoder retained more than one transport byte plus its bounded line parser");
    }

    @Test
    void rejectsAChangedChecksumTrailerWithBadDigestAfterEmittingNoPublicationSuccess() {
        byte[] payload = "checksum-authenticated-body".getBytes(StandardCharsets.UTF_8);
        String valid = checksumTrailer(payload);
        int mutation = valid.indexOf(':') + 1;
        char replacement = valid.charAt(mutation) == 'A' ? 'B' : 'A';
        String changed = valid.substring(0, mutation) + replacement + valid.substring(mutation + 1);
        byte[] encoded = encoded(List.of(payload), changed);
        S3AwsChunkedBodyDecoder.Decoding decoding = S3AwsChunkedBodyDecoder.decode(
                oneByteBuffers(encoded), BUFFERS,
                S3AwsChunkedBodyDecoder.specification(Integer.toString(payload.length),
                        S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER));

        StepVerifier.create(decoding.body())
                .thenConsumeWhile(buffer -> {
                    DataBufferUtils.release(buffer);
                    return true;
                })
                .expectErrorMatches(failure -> failure instanceof
                        S3StreamingPayloadException decodingFailure
                        && "BadDigest".equals(decodingFailure.errorCode()))
                .verify();
    }

    @Test
    void rejectsDeclaredLengthMismatchAndUnsupportedOrDuplicateTrailers() {
        byte[] payload = "body".getBytes(StandardCharsets.UTF_8);
        byte[] encoded = encoded(List.of(payload), checksumTrailer(payload));
        S3AwsChunkedBodyDecoder.Decoding lengthMismatch = S3AwsChunkedBodyDecoder.decode(
                oneByteBuffers(encoded), BUFFERS,
                S3AwsChunkedBodyDecoder.specification("5",
                        S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER));

        StepVerifier.create(lengthMismatch.body())
                .thenConsumeWhile(buffer -> {
                    DataBufferUtils.release(buffer);
                    return true;
                })
                .expectError(S3StreamingPayloadException.class).verify();
        org.junit.jupiter.api.Assertions.assertThrows(
                S3StreamingPayloadException.class,
                () -> S3AwsChunkedBodyDecoder.specification("4",
                        "x-amz-checksum-sha256"));
        org.junit.jupiter.api.Assertions.assertThrows(
                S3StreamingPayloadException.class,
                () -> S3AwsChunkedBodyDecoder.specification("4",
                        "x-amz-checksum-crc64nvme,x-amz-checksum-crc64nvme"));
    }

    @Test
    void crc64NvmeMatchesThePublishedCheckVector() {
        assertEquals("ae8b14860a799888", HexFormat.of().formatHex(
                ByteBuffer.allocate(Long.BYTES)
                        .putLong(crc64Nvme("123456789".getBytes(StandardCharsets.US_ASCII)))
                        .array()));
    }

    private static Flux<DataBuffer> oneByteBuffers(byte[] encoded) {
        List<DataBuffer> buffers = new ArrayList<>(encoded.length);
        for (byte value : encoded) buffers.add(BUFFERS.wrap(new byte[]{value}));
        return Flux.fromIterable(buffers);
    }

    private static byte[] join(Flux<DataBuffer> body) {
        DataBuffer joined = DataBufferUtils.join(body).block();
        if (joined == null) return new byte[0];
        try {
            byte[] bytes = new byte[joined.readableByteCount()];
            joined.read(bytes);
            return bytes;
        } finally {
            DataBufferUtils.release(joined);
        }
    }

    private static byte[] encoded(List<byte[]> chunks, String trailer) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (byte[] chunk : chunks) chunk(output, chunk);
        output.writeBytes("0\r\n".getBytes(StandardCharsets.US_ASCII));
        output.writeBytes(trailer.getBytes(StandardCharsets.US_ASCII));
        output.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
        return output.toByteArray();
    }

    private static String checksumTrailer(byte[] payload) {
        byte[] checksum = ByteBuffer.allocate(Long.BYTES).putLong(crc64Nvme(payload)).array();
        return S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER + ":"
                + Base64.getEncoder().encodeToString(checksum) + "\r\n";
    }

    private static void chunk(ByteArrayOutputStream output, byte[] bytes) {
        output.writeBytes(Integer.toHexString(bytes.length)
                .getBytes(StandardCharsets.US_ASCII));
        output.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
        output.writeBytes(bytes);
        output.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
    }

    private static long crc64Nvme(byte[] bytes) {
        long crc = -1L;
        for (byte value : bytes) {
            crc ^= value & 0xffL;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc >>> 1) ^ ((-(crc & 1L)) & REFLECTED_POLYNOMIAL);
            }
        }
        return ~crc;
    }

    private static byte[] concat(byte[] left, byte[] right) {
        byte[] combined = new byte[left.length + right.length];
        System.arraycopy(left, 0, combined, 0, left.length);
        System.arraycopy(right, 0, combined, left.length, right.length);
        return combined;
    }
}
