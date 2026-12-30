package com.example.magrathea.s3api.security;

import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Incremental exact-payload SHA-256 verification over the storage-consumed DataBuffers. */
final class S3ExactPayloadVerifier {

    private S3ExactPayloadVerifier() {
    }

    static Flux<DataBuffer> verify(
            Flux<DataBuffer> body,
            Specification specification) {
        return Flux.defer(() -> {
            MessageDigest digest = sha256();
            return body
                .doOnNext(buffer -> updateDigest(digest, buffer))
                .concatWith(Mono.defer(() -> {
                    String actual = HexFormat.of().formatHex(digest.digest());
                    if (!MessageDigest.isEqual(
                            actual.getBytes(StandardCharsets.US_ASCII),
                            specification.expectedSha256Hex()
                                .getBytes(StandardCharsets.US_ASCII))) {
                        return Mono.error(S3StreamingPayloadException.payloadHashMismatch(
                            "The provided X-Amz-Content-SHA256 header does not match the request body"));
                    }
                    return Mono.empty();
                }));
        });
    }

    private static void updateDigest(MessageDigest digest, DataBuffer buffer) {
        try (DataBuffer.ByteBufferIterator iterator = buffer.readableByteBuffers()) {
            while (iterator.hasNext()) {
                digest.update(iterator.next());
            }
        }
    }

    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    });

    private static MessageDigest sha256() {
        try {
            return (MessageDigest) THREAD_LOCAL_SHA256.get().clone();
        } catch (CloneNotSupportedException fallback) {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (NoSuchAlgorithmException error) {
                throw new IllegalStateException("SHA-256 unavailable", error);
            }
        }
    }

    record Specification(String expectedSha256Hex) {
        Specification {
            if (expectedSha256Hex == null || expectedSha256Hex.isBlank()) {
                throw new IllegalArgumentException("Expected payload SHA-256 must not be blank");
            }
        }
    }
}
