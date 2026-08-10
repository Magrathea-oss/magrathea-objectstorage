package com.example.magrathea.s3api.security;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.core.io.buffer.NettyDataBufferFactory;
import org.springframework.core.io.buffer.PooledDataBuffer;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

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

    @Test
    void hashesDirectPooledBuffersWithoutCopyingOrTakingOwnership() throws Exception {
        NettyDataBufferFactory factory = new NettyDataBufferFactory(
            PooledByteBufAllocator.DEFAULT);
        byte[] payload = "direct pooled payload".getBytes(StandardCharsets.UTF_8);
        DataBuffer observed = spy(factory.allocateBuffer(payload.length).write(payload));
        PooledDataBuffer pooled = (PooledDataBuffer) observed;
        int readPosition = observed.readPosition();

        StepVerifier.create(S3ExactPayloadVerifier.verify(
                Flux.just(observed),
                new S3ExactPayloadVerifier.Specification(sha256("direct pooled payload"))))
            .assertNext(buffer -> {
                assertSame(pooled, buffer);
                assertEquals(readPosition, buffer.readPosition());
                assertTrue(pooled.isAllocated());
                DataBufferUtils.release(buffer);
            })
            .verifyComplete();

        verify(observed, never()).toByteBuffer();
        verify(observed).readableByteBuffers();
        assertFalse(pooled.isAllocated());
    }

    @Test
    void hashesEveryReadableComponentWithoutCopyingTheCompositePayload() throws Exception {
        NettyDataBufferFactory factory = new NettyDataBufferFactory(
            PooledByteBufAllocator.DEFAULT);
        CompositeByteBuf composite = PooledByteBufAllocator.DEFAULT.compositeDirectBuffer(2);
        composite.addComponents(true,
            PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(
                "composite ".getBytes(StandardCharsets.UTF_8)),
            PooledByteBufAllocator.DEFAULT.directBuffer().writeBytes(
                "payload".getBytes(StandardCharsets.UTF_8)));
        PooledDataBuffer pooled = factory.wrap(composite);
        int readPosition = ((DataBuffer) pooled).readPosition();

        StepVerifier.create(S3ExactPayloadVerifier.verify(
                Flux.just((DataBuffer) pooled),
                new S3ExactPayloadVerifier.Specification(sha256("composite payload"))))
            .assertNext(buffer -> {
                assertSame(pooled, buffer);
                assertEquals(readPosition, buffer.readPosition());
                assertTrue(pooled.isAllocated());
                DataBufferUtils.release(buffer);
            })
            .verifyComplete();

        assertFalse(pooled.isAllocated());
    }

    private static String sha256(String value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
            .digest(value.getBytes(StandardCharsets.UTF_8)));
    }
}
