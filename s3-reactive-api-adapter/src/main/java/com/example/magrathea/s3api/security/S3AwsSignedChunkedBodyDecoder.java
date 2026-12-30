package com.example.magrathea.s3api.security;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Flux;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.stream.Collectors;

/**
 * Streaming, zero-whole-object-buffering AWS chunked payload decoder and SigV4 chunk-signature
 * verifier supporting {@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD},
 * {@code STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER}, and {@code STREAMING-UNSIGNED-PAYLOAD}.
 */
final class S3AwsSignedChunkedBodyDecoder {

    static final String MODE_SIGNED = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD";
    static final String MODE_SIGNED_TRAILER = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER";
    static final String MODE_UNSIGNED = "STREAMING-UNSIGNED-PAYLOAD";

    private static final String EMPTY_SHA256_HEX =
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final int MAX_LINE_BYTES = 8 * 1024;

    private S3AwsSignedChunkedBodyDecoder() {
    }

    static boolean isSupportedStreamingMode(String contentSha256) {
        return MODE_SIGNED.equals(contentSha256)
                || MODE_SIGNED_TRAILER.equals(contentSha256)
                || MODE_UNSIGNED.equals(contentSha256);
    }

    static Specification specification(
            String mode,
            String decodedLengthHeader,
            S3SigV4Verifier.ChunkSigningContext signingContext) {
        if (!isSupportedStreamingMode(mode)) {
            throw S3StreamingPayloadException.invalid("Unsupported AWS streaming mode: " + mode);
        }
        long decodedLength = parseDecodedLength(decodedLengthHeader);
        boolean signed = !MODE_UNSIGNED.equals(mode);
        if (signed && signingContext == null) {
            throw S3StreamingPayloadException.invalid("Missing SigV4 chunk signing context");
        }
        boolean expectTrailers = MODE_SIGNED_TRAILER.equals(mode);
        return new Specification(mode, decodedLength, signed, expectTrailers, signingContext);
    }

    static Flux<DataBuffer> decode(
            Flux<DataBuffer> encoded,
            DataBufferFactory bufferFactory,
            Specification spec) {
        Objects.requireNonNull(encoded, "encoded");
        Objects.requireNonNull(bufferFactory, "bufferFactory");
        Objects.requireNonNull(spec, "spec");

        return Flux.defer(() -> {
            Decoder state = new Decoder(spec);
            return encoded.<DataBuffer>handle((input, sink) -> {
                int readable = input.readableByteCount();
                ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(16, readable));
                try (DataBuffer.ByteBufferIterator it = input.readableByteBuffers()) {
                    while (it.hasNext()) {
                        state.accept(it.next(), out);
                    }
                    if (out.size() > 0) {
                        sink.next(bufferFactory.wrap(out.toByteArray()));
                    }
                } catch (Throwable failure) {
                    sink.error(failure instanceof S3StreamingPayloadException
                            ? failure
                            : S3StreamingPayloadException.invalid("Malformed AWS signed chunked payload", failure));
                } finally {
                    DataBufferUtils.release(input);
                }
            }).concatWith(Flux.defer(() -> {
                state.complete();
                return Flux.empty();
            }));
        });
    }

    private static long parseDecodedLength(String value) {
        if (value == null || value.isBlank()) {
            throw S3StreamingPayloadException.invalid("x-amz-decoded-content-length is required");
        }
        try {
            long len = Long.parseLong(value.trim());
            if (len < 0) {
                throw new NumberFormatException("negative");
            }
            return len;
        } catch (NumberFormatException ex) {
            throw S3StreamingPayloadException.invalid("Invalid x-amz-decoded-content-length", ex);
        }
    }

    record Specification(
            String mode,
            long decodedLength,
            boolean signed,
            boolean expectTrailers,
            S3SigV4Verifier.ChunkSigningContext signingContext) {
    }

    private enum Phase {
        CHUNK_HEADER,
        CHUNK_DATA,
        CHUNK_DATA_CR,
        CHUNK_DATA_LF,
        TRAILER_OR_END,
        COMPLETE
    }

    private static final class Decoder {
        private final Specification spec;
        private final byte[] line = new byte[MAX_LINE_BYTES];
        private final MessageDigest chunkSha256;
        private final Map<String, String> trailers = new TreeMap<>();
        private Phase phase = Phase.CHUNK_HEADER;
        private int lineLen;
        private boolean sawCr;
        private long chunkRemaining;
        private long totalDecoded;
        private String currentChunkExpectedSigHex;
        private String previousSignatureHex;

        private Decoder(Specification spec) {
            this.spec = spec;
            this.chunkSha256 = newSha256();
            this.previousSignatureHex = spec.signingContext() != null
                    ? spec.signingContext().seedSignature()
                    : "";
        }

        private void accept(ByteBuffer in, ByteArrayOutputStream out) {
            while (in.hasRemaining()) {
                switch (phase) {
                    case CHUNK_HEADER, TRAILER_OR_END -> acceptLineByte(in.get());
                    case CHUNK_DATA -> acceptPayloadBytes(in, out);
                    case CHUNK_DATA_CR -> {
                        if (in.get() != '\r') {
                            throw S3StreamingPayloadException.invalid("AWS chunk missing CR");
                        }
                        phase = Phase.CHUNK_DATA_LF;
                    }
                    case CHUNK_DATA_LF -> {
                        if (in.get() != '\n') {
                            throw S3StreamingPayloadException.invalid("AWS chunk missing LF");
                        }
                        verifyCompletedChunkSignature();
                        phase = Phase.CHUNK_HEADER;
                    }
                    case COMPLETE -> throw S3StreamingPayloadException.invalid(
                            "Unexpected trailing bytes after terminal AWS chunk");
                }
            }
        }

        private void acceptPayloadBytes(ByteBuffer in, ByteArrayOutputStream out) {
            int n = (int) Math.min(in.remaining(), chunkRemaining);
            byte[] slice = new byte[n];
            in.get(slice);
            out.write(slice, 0, n);
            if (spec.signed()) {
                chunkSha256.update(slice, 0, n);
            }
            totalDecoded += n;
            chunkRemaining -= n;
            if (totalDecoded > spec.decodedLength()) {
                throw S3StreamingPayloadException.invalid("Decoded AWS chunked body exceeds declared length");
            }
            if (chunkRemaining == 0) {
                phase = Phase.CHUNK_DATA_CR;
            }
        }

        private void acceptLineByte(byte b) {
            if (sawCr) {
                if (b != '\n') {
                    throw S3StreamingPayloadException.invalid("Expected LF after CR in AWS chunk frame");
                }
                String completed = new String(line, 0, lineLen, StandardCharsets.US_ASCII);
                lineLen = 0;
                sawCr = false;
                if (phase == Phase.CHUNK_HEADER) {
                    onChunkHeader(completed);
                } else {
                    onTrailerLine(completed);
                }
                return;
            }
            if (b == '\r') {
                sawCr = true;
                return;
            }
            if (b == '\n' || lineLen >= line.length) {
                throw S3StreamingPayloadException.invalid("Malformed or oversized AWS chunk header line");
            }
            line[lineLen++] = b;
        }

        private void onChunkHeader(String header) {
            int semi = header.indexOf(';');
            String hexLen = (semi < 0 ? header : header.substring(0, semi)).trim();
            if (hexLen.isEmpty() || hexLen.length() > 16) {
                throw S3StreamingPayloadException.invalid("Invalid AWS chunk size header");
            }
            long len;
            try {
                len = Long.parseLong(hexLen, 16);
            } catch (NumberFormatException ex) {
                throw S3StreamingPayloadException.invalid("Invalid hex AWS chunk size", ex);
            }
            if (len < 0 || len > spec.decodedLength() - totalDecoded) {
                throw S3StreamingPayloadException.invalid("AWS chunk size exceeds remaining decoded length");
            }

            String chunkSig = null;
            if (semi >= 0) {
                for (String ext : header.substring(semi + 1).split(";")) {
                    int eq = ext.indexOf('=');
                    if (eq > 0) {
                        String k = ext.substring(0, eq).trim().toLowerCase(Locale.ROOT);
                        String v = ext.substring(eq + 1).trim();
                        if ("chunk-signature".equals(k)) {
                            chunkSig = v.toLowerCase(Locale.ROOT);
                        }
                    }
                }
            }
            if (spec.signed() && (chunkSig == null || chunkSig.length() != 64)) {
                throw S3StreamingPayloadException.payloadHashMismatch("Missing SigV4 chunk-signature");
            }
            this.currentChunkExpectedSigHex = chunkSig;
            this.chunkSha256.reset();

            if (len == 0) {
                verifyCompletedChunkSignature();
                phase = Phase.TRAILER_OR_END;
            } else {
                this.chunkRemaining = len;
                phase = Phase.CHUNK_DATA;
            }
        }

        private void verifyCompletedChunkSignature() {
            if (!spec.signed()) {
                return;
            }
            String chunkHashHex = HexFormat.of().formatHex(chunkSha256.digest());
            S3SigV4Verifier.ChunkSigningContext ctx = spec.signingContext();
            String stringToSign = "AWS4-HMAC-SHA256-PAYLOAD\n"
                    + ctx.amzDate() + "\n"
                    + ctx.credentialScope() + "\n"
                    + previousSignatureHex + "\n"
                    + EMPTY_SHA256_HEX + "\n"
                    + chunkHashHex;
            String computed = hmacHex(ctx.signingKey(), stringToSign);
            if (!MessageDigest.isEqual(
                    computed.getBytes(StandardCharsets.US_ASCII),
                    currentChunkExpectedSigHex.getBytes(StandardCharsets.US_ASCII))) {
                throw S3StreamingPayloadException.payloadHashMismatch(
                        "SigV4 chunk-signature mismatch on streaming upload");
            }
            this.previousSignatureHex = computed;
        }

        private void onTrailerLine(String trailer) {
            if (trailer.isEmpty()) {
                if (totalDecoded != spec.decodedLength()) {
                    throw S3StreamingPayloadException.invalid("Decoded AWS streaming length mismatch");
                }
                if (spec.expectTrailers() && spec.signed() && !trailers.isEmpty()) {
                    verifyTrailerSignature();
                }
                phase = Phase.COMPLETE;
                return;
            }
            int colon = trailer.indexOf(':');
            if (colon <= 0) {
                throw S3StreamingPayloadException.invalid("Malformed AWS streaming trailer line");
            }
            String name = trailer.substring(0, colon).trim().toLowerCase(Locale.ROOT);
            String value = trailer.substring(colon + 1).trim();
            trailers.put(name, value);
        }

        private void verifyTrailerSignature() {
            String providedSig = trailers.get("x-amz-trailer-signature");
            if (providedSig == null) {
                return;
            }
            String canonicalTrailers = trailers.entrySet().stream()
                    .filter(e -> !"x-amz-trailer-signature".equals(e.getKey()))
                    .map(e -> e.getKey() + ":" + e.getValue() + "\n")
                    .collect(Collectors.joining());
            MessageDigest md = newSha256();
            String trailerHashHex = HexFormat.of().formatHex(
                    md.digest(canonicalTrailers.getBytes(StandardCharsets.UTF_8)));
            S3SigV4Verifier.ChunkSigningContext ctx = spec.signingContext();
            String stringToSign = "AWS4-HMAC-SHA256-TRAILER\n"
                    + ctx.amzDate() + "\n"
                    + ctx.credentialScope() + "\n"
                    + previousSignatureHex + "\n"
                    + trailerHashHex;
            String computed = hmacHex(ctx.signingKey(), stringToSign);
            if (!MessageDigest.isEqual(
                    computed.getBytes(StandardCharsets.US_ASCII),
                    providedSig.toLowerCase(Locale.ROOT).getBytes(StandardCharsets.US_ASCII))) {
                throw S3StreamingPayloadException.payloadHashMismatch(
                        "SigV4 x-amz-trailer-signature mismatch on streaming upload");
            }
        }

        private void complete() {
            if (phase != Phase.COMPLETE) {
                throw S3StreamingPayloadException.invalid("Truncated AWS signed chunked payload");
            }
        }

        private static final ThreadLocal<Mac> THREAD_LOCAL_HMAC_SHA256 = ThreadLocal.withInitial(() -> {
            try {
                return Mac.getInstance("HmacSHA256");
            } catch (Exception ex) {
                throw new IllegalStateException("HmacSHA256 unavailable", ex);
            }
        });

        private static MessageDigest newSha256() {
            try {
                return MessageDigest.getInstance("SHA-256");
            } catch (Exception ex) {
                throw new IllegalStateException("SHA-256 unavailable", ex);
            }
        }

        private static String hmacHex(byte[] key, String data) {
            try {
                Mac mac = THREAD_LOCAL_HMAC_SHA256.get();
                mac.init(new SecretKeySpec(key, "HmacSHA256"));
                return HexFormat.of().formatHex(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
            } catch (Exception ex) {
                throw new IllegalStateException("HmacSHA256 unavailable", ex);
            }
        }
    }
}
