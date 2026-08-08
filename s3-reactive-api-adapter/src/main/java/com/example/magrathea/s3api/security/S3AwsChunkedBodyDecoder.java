package com.example.magrathea.s3api.security;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Flux;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Incremental, backpressure-preserving decoder for AWS CLI
 * {@code STREAMING-UNSIGNED-PAYLOAD-TRAILER} framing.
 */
final class S3AwsChunkedBodyDecoder {

    static final String CRC64NVME_TRAILER = "x-amz-checksum-crc64nvme";
    private static final int MAX_LINE_BYTES = 8 * 1024;
    private static final int MAX_TRANSPORT_BUFFER_BYTES = 256 * 1024;
    private static final long CRC64NVME_REFLECTED_POLYNOMIAL = 0x9a6c9329ac4bc9b5L;

    private S3AwsChunkedBodyDecoder() {
    }

    static Specification specification(String decodedLengthHeader,
            String announcedTrailers) {
        long decodedLength = parseDecodedLength(decodedLengthHeader);
        if (announcedTrailers == null || announcedTrailers.isBlank()) {
            throw S3StreamingPayloadException.invalid("x-amz-trailer is required");
        }
        Set<String> names = new LinkedHashSet<>();
        for (String value : announcedTrailers.split(",", -1)) {
            String name = value.trim().toLowerCase(Locale.ROOT);
            if (!validHeaderName(name) || !names.add(name)) {
                throw S3StreamingPayloadException.invalid("invalid or duplicate announced AWS trailer");
            }
            if (!CRC64NVME_TRAILER.equals(name)) {
                throw S3StreamingPayloadException.invalid("unsupported AWS checksum trailer");
            }
        }
        if (!names.contains(CRC64NVME_TRAILER)) {
            throw S3StreamingPayloadException.invalid("CRC64NVME trailer is required");
        }
        return new Specification(decodedLength, Set.copyOf(names));
    }

    static Decoding decode(Flux<DataBuffer> encoded, DataBufferFactory buffers,
            Specification specification) {
        Objects.requireNonNull(encoded, "encoded body");
        Objects.requireNonNull(buffers, "data buffer factory");
        Objects.requireNonNull(specification, "specification");
        Retention retention = new Retention();
        Flux<DataBuffer> body = Flux.defer(() -> {
            Decoder decoder = new Decoder(specification, retention);
            return encoded.<DataBuffer>handle((input, sink) -> {
                int readable = input.readableByteCount();
                if (readable > MAX_TRANSPORT_BUFFER_BYTES) {
                    DataBufferUtils.release(input);
                    sink.error(S3StreamingPayloadException.invalid(
                            "AWS transport buffer exceeds the bounded decoder limit"));
                    return;
                }
                retention.observe((long) readable + decoder.retainedLineBytes());
                ByteArrayOutputStream decoded = new ByteArrayOutputStream(readable);
                try (DataBuffer.ByteBufferIterator iterator = input.readableByteBuffers()) {
                    while (iterator.hasNext()) decoder.accept(iterator.next(), decoded);
                    if (decoded.size() > 0) sink.next(buffers.wrap(decoded.toByteArray()));
                } catch (Throwable failure) {
                    sink.error(failure instanceof S3StreamingPayloadException ? failure
                            : S3StreamingPayloadException.invalid("malformed AWS streaming payload", failure));
                } finally {
                    DataBufferUtils.release(input);
                }
            }).concatWith(Flux.defer(() -> {
                decoder.complete();
                return Flux.empty();
            }));
        });
        return new Decoding(body, specification.decodedLength(), retention.maximum);
    }

    private static long parseDecodedLength(String value) {
        if (value == null || value.isBlank()) {
            throw S3StreamingPayloadException.invalid("x-amz-decoded-content-length is required");
        }
        try {
            long length = Long.parseLong(value);
            if (length < 0) throw new NumberFormatException("negative");
            return length;
        } catch (NumberFormatException failure) {
            throw S3StreamingPayloadException.invalid("invalid x-amz-decoded-content-length", failure);
        }
    }

    private static boolean validHeaderName(String value) {
        if (value.isEmpty()) return false;
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            if (!(character >= 'a' && character <= 'z')
                    && !(character >= '0' && character <= '9') && character != '-') return false;
        }
        return true;
    }

    record Specification(long decodedLength, Set<String> announcedTrailers) {
        Specification {
            if (decodedLength < 0) throw new IllegalArgumentException("decoded length is negative");
            announcedTrailers = Set.copyOf(announcedTrailers);
        }
    }

    record Decoding(Flux<DataBuffer> body, long decodedLength, AtomicLong maximumRetained) {
        Decoding {
            Objects.requireNonNull(body, "body");
            Objects.requireNonNull(maximumRetained, "maximum retained bytes");
        }

        long maximumRetainedBytes() {
            return maximumRetained.get();
        }
    }

    private enum State {
        CHUNK_HEADER,
        CHUNK_DATA,
        CHUNK_DATA_CR,
        CHUNK_DATA_LF,
        TRAILER,
        COMPLETE
    }

    private static final class Decoder {
        private final Specification specification;
        private final Crc64Nvme checksum = new Crc64Nvme();
        private final byte[] line = new byte[MAX_LINE_BYTES];
        private final Map<String, String> trailers = new LinkedHashMap<>();
        private State state = State.CHUNK_HEADER;
        private int lineLength;
        private boolean lineCarriageReturn;
        private long chunkRemaining;
        private long decoded;

        private Decoder(Specification specification, Retention retention) {
            this.specification = specification;
            retention.observe(MAX_LINE_BYTES);
        }

        private long retainedLineBytes() {
            return lineLength;
        }

        private void accept(ByteBuffer input, ByteArrayOutputStream output) {
            while (input.hasRemaining()) {
                switch (state) {
                    case CHUNK_HEADER, TRAILER -> acceptLineByte(input.get());
                    case CHUNK_DATA -> acceptPayload(input, output);
                    case CHUNK_DATA_CR -> {
                        if (input.get() != '\r') {
                            throw S3StreamingPayloadException.invalid("AWS chunk payload is not CRLF terminated");
                        }
                        state = State.CHUNK_DATA_LF;
                    }
                    case CHUNK_DATA_LF -> {
                        if (input.get() != '\n') {
                            throw S3StreamingPayloadException.invalid("AWS chunk payload is not CRLF terminated");
                        }
                        state = State.CHUNK_HEADER;
                    }
                    case COMPLETE -> throw S3StreamingPayloadException.invalid(
                            "bytes follow the terminal AWS trailer line");
                }
            }
        }

        private void acceptPayload(ByteBuffer input, ByteArrayOutputStream output) {
            int count = (int) Math.min(input.remaining(), chunkRemaining);
            byte[] bytes = new byte[count];
            input.get(bytes);
            output.writeBytes(bytes);
            checksum.update(bytes, 0, bytes.length);
            decoded += count;
            chunkRemaining -= count;
            if (decoded > specification.decodedLength()) {
                throw S3StreamingPayloadException.invalid("decoded AWS payload exceeds declared length");
            }
            if (chunkRemaining == 0) state = State.CHUNK_DATA_CR;
        }

        private void acceptLineByte(byte value) {
            if (lineCarriageReturn) {
                if (value != '\n') throw S3StreamingPayloadException.invalid(
                        "AWS chunk header or trailer is not CRLF terminated");
                String completed = new String(line, 0, lineLength, StandardCharsets.US_ASCII);
                lineLength = 0;
                lineCarriageReturn = false;
                if (state == State.CHUNK_HEADER) acceptChunkHeader(completed);
                else acceptTrailer(completed);
                return;
            }
            if (value == '\r') {
                lineCarriageReturn = true;
                return;
            }
            if (value == '\n' || lineLength == line.length) {
                throw S3StreamingPayloadException.invalid("invalid or oversized AWS chunk header or trailer");
            }
            if ((value & 0x80) != 0) {
                throw S3StreamingPayloadException.invalid("AWS chunk header or trailer is not ASCII");
            }
            line[lineLength++] = value;
        }

        private void acceptChunkHeader(String header) {
            int extension = header.indexOf(';');
            String lengthText = (extension < 0 ? header : header.substring(0, extension)).trim();
            if (lengthText.isEmpty() || lengthText.length() > 16) {
                throw S3StreamingPayloadException.invalid("invalid AWS chunk length");
            }
            if (extension >= 0 && !validExtensions(header.substring(extension + 1))) {
                throw S3StreamingPayloadException.invalid("invalid AWS chunk extension");
            }
            long length;
            try {
                length = Long.parseLong(lengthText, 16);
            } catch (NumberFormatException failure) {
                throw S3StreamingPayloadException.invalid("invalid AWS chunk length", failure);
            }
            if (length < 0 || length > specification.decodedLength() - decoded) {
                throw S3StreamingPayloadException.invalid("AWS chunk exceeds declared decoded payload");
            }
            if (length == 0) {
                state = State.TRAILER;
            } else {
                chunkRemaining = length;
                state = State.CHUNK_DATA;
            }
        }

        private void acceptTrailer(String trailer) {
            if (trailer.isEmpty()) {
                verifyTrailers();
                state = State.COMPLETE;
                return;
            }
            int separator = trailer.indexOf(':');
            if (separator < 1) throw S3StreamingPayloadException.invalid("malformed AWS trailer");
            String name = trailer.substring(0, separator).trim().toLowerCase(Locale.ROOT);
            String value = trailer.substring(separator + 1).trim();
            if (!validHeaderName(name) || value.isEmpty() || trailers.putIfAbsent(name, value) != null) {
                throw S3StreamingPayloadException.invalid("invalid or duplicate AWS trailer");
            }
        }

        private void verifyTrailers() {
            if (decoded != specification.decodedLength()) {
                throw S3StreamingPayloadException.invalid("AWS streaming payload length mismatch");
            }
            if (!trailers.keySet().equals(specification.announcedTrailers())) {
                throw S3StreamingPayloadException.invalid("announced AWS trailers do not match received trailers");
            }
            String encodedChecksum = trailers.get(CRC64NVME_TRAILER);
            byte[] announced;
            try {
                announced = Base64.getDecoder().decode(encodedChecksum);
            } catch (IllegalArgumentException failure) {
                throw S3StreamingPayloadException.badDigest("CRC64NVME trailer is not valid Base64");
            }
            byte[] actual = ByteBuffer.allocate(Long.BYTES).putLong(checksum.value()).array();
            if (announced.length != Long.BYTES || !MessageDigest.isEqual(actual, announced)) {
                throw S3StreamingPayloadException.badDigest("CRC64NVME trailer does not match the request body");
            }
        }

        private void complete() {
            if (state != State.COMPLETE) {
                throw S3StreamingPayloadException.invalid("truncated AWS streaming payload");
            }
        }

        private static boolean validExtensions(String extensions) {
            if (extensions.isBlank()) return false;
            for (String extension : extensions.split(";", -1)) {
                int separator = extension.indexOf('=');
                if (separator < 1 || separator == extension.length() - 1) return false;
                String name = extension.substring(0, separator).trim().toLowerCase(Locale.ROOT);
                String value = extension.substring(separator + 1).trim();
                if (!validHeaderName(name) || value.isEmpty()) return false;
            }
            return true;
        }
    }

    private static final class Retention {
        private final AtomicLong maximum = new AtomicLong();

        private void observe(long bytes) {
            maximum.accumulateAndGet(bytes, Math::max);
        }
    }

    private static final class Crc64Nvme {
        private long crc = -1L;

        private void update(byte[] bytes, int offset, int length) {
            for (int index = offset; index < offset + length; index++) {
                crc ^= bytes[index] & 0xffL;
                for (int bit = 0; bit < 8; bit++) {
                    crc = (crc >>> 1) ^ ((-(crc & 1L)) & CRC64NVME_REFLECTED_POLYNOMIAL);
                }
            }
        }

        private long value() {
            return ~crc;
        }
    }
}
