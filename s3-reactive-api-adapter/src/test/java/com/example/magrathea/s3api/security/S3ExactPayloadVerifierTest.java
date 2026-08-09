package com.example.magrathea.s3api.security;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class S3ExactPayloadVerifierTest {

    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    @Test
    void verifiesIncrementallyUnderDemandAndPassesTheSameReadableBuffers() throws Exception {
        DataBuffer first = BUFFERS.wrap("signed ".getBytes(StandardCharsets.UTF_8));
        DataBuffer second = BUFFERS.wrap("payload".getBytes(StandardCharsets.UTF_8));
        String expected = sha256("signed payload");

        StepVerifier.create(S3ExactPayloadVerifier.verify(
                Flux.just(first, second),
                new S3ExactPayloadVerifier.Specification(expected)), 0)
            .thenRequest(1)
            .assertNext(buffer -> {
                assertSame(first, buffer);
                assertEquals(7, buffer.readableByteCount());
                DataBufferUtils.release(buffer);
            })
            .thenRequest(1)
            .assertNext(buffer -> {
                assertSame(second, buffer);
                assertEquals(7, buffer.readableByteCount());
                DataBufferUtils.release(buffer);
            })
            .verifyComplete();
    }

    @Test
    void emitsAllStorageConsumedBuffersThenFailsInsteadOfCompletingOnMismatch() {
        DataBuffer first = BUFFERS.wrap("wrong ".getBytes(StandardCharsets.UTF_8));
        DataBuffer second = BUFFERS.wrap("payload".getBytes(StandardCharsets.UTF_8));

        StepVerifier.create(S3ExactPayloadVerifier.verify(
                Flux.just(first, second),
                new S3ExactPayloadVerifier.Specification("0".repeat(64))))
            .assertNext(buffer -> {
                assertSame(first, buffer);
                DataBufferUtils.release(buffer);
            })
            .assertNext(buffer -> {
                assertSame(second, buffer);
                DataBufferUtils.release(buffer);
            })
            .expectErrorMatches(error -> error instanceof S3StreamingPayloadException failure
                && "XAmzContentSHA256Mismatch".equals(failure.errorCode()))
            .verify();
    }

    private static String sha256(String value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
            .digest(value.getBytes(StandardCharsets.UTF_8)));
    }
}
