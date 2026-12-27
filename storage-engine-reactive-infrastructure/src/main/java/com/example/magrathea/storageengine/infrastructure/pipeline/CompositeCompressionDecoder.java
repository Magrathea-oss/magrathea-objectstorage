package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.CompressionDecoderPort;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.github.luben.zstd.ZstdInputStream;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorInputStream;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;

/**
 * Multi-codec bounded frame DECOMPRESS implementation supporting RFC-1952 {@code GZIP},
 * RFC-8878 {@code ZSTD}, and official {@code LZ4} Frame Format streams produced by
 * {@link GzipCompressionStep}, {@link ZstdCompressionStep}, and {@link Lz4CompressionStep}.
 *
 * <p>Validates every frame's wire magic against the committed {@link CompressionAlgorithm}
 * (fail-closed if mismatched or corrupted), enforces {@code frameDecodedLimit},
 * {@code maxExpansionBytes}, and {@code committedLogicalLength}, and never buffers more
 * than a single bounded frame in memory.</p>
 */
public class CompositeCompressionDecoder implements CompressionDecoderPort {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int LENGTH_PREFIX_BYTES = 4;
    /** Margin above frameDecodedLimit to accommodate incompressible frame headers/trailers. */
    private static final int ENCODED_MARGIN_BYTES = 8192;

    @Override
    public Flux<DataBuffer> decode(
            Flux<DataBuffer> framed,
            long committedLogicalLength,
            long maxExpansionBytes,
            long frameDecodedLimit) {
        return decodeInternal(
            framed, null, committedLogicalLength, maxExpansionBytes, frameDecodedLimit);
    }

    @Override
    public Flux<DataBuffer> decode(
            Flux<DataBuffer> framed,
            CompressionAlgorithm expectedAlgorithm,
            long committedLogicalLength,
            long maxExpansionBytes,
            long frameDecodedLimit) {
        java.util.Objects.requireNonNull(expectedAlgorithm, "expectedAlgorithm must not be null");
        return decodeInternal(
            framed, expectedAlgorithm, committedLogicalLength, maxExpansionBytes, frameDecodedLimit);
    }

    private Flux<DataBuffer> decodeInternal(
            Flux<DataBuffer> framed,
            CompressionAlgorithm committedAlgorithm,
            long committedLogicalLength,
            long maxExpansionBytes,
            long frameDecodedLimit) {
        if (committedLogicalLength < 0) {
            throw new IllegalArgumentException("committedLogicalLength must be >= 0");
        }
        if (maxExpansionBytes < 0) {
            throw new IllegalArgumentException("maxExpansionBytes must be >= 0");
        }
        if (frameDecodedLimit <= 0) {
            throw new IllegalArgumentException("frameDecodedLimit must be positive");
        }
        return Flux.defer(() -> {
            int maxEncodedFrameBytes = Math.toIntExact(frameDecodedLimit + ENCODED_MARGIN_BYTES);
            FrameParser parser = new FrameParser(maxEncodedFrameBytes);
            AtomicLong decodedTotal = new AtomicLong(0);
            AtomicLong committedTotal = new AtomicLong(committedLogicalLength);
            AtomicLong expansionBound = new AtomicLong(maxExpansionBytes);
            AtomicLong perFrameLimit = new AtomicLong(frameDecodedLimit);
            AtomicReference<CompressionAlgorithm> activeAlgorithm =
                new AtomicReference<>(committedAlgorithm);

            return framed
                .concatMap(buffer -> Flux.fromIterable(parser.append(buffer))
                    .concatMap(frame -> inflateFrame(
                        frame, activeAlgorithm, decodedTotal, committedTotal,
                        expansionBound, perFrameLimit), 1), 1)
                .concatWith(Mono.defer(() -> parser.finish()
                    .flatMap(frame -> inflateFrame(
                        frame, activeAlgorithm, decodedTotal, committedTotal,
                        expansionBound, perFrameLimit))))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .doOnComplete(() -> verifyCommittedLength(decodedTotal, committedTotal));
        });
    }

    private Mono<DataBuffer> inflateFrame(
            byte[] encoded,
            AtomicReference<CompressionAlgorithm> activeAlgorithm,
            AtomicLong decodedTotal,
            AtomicLong committedTotal,
            AtomicLong expansionBound,
            AtomicLong perFrameLimit) {
        return Mono.fromCallable(() -> {
            CompressionAlgorithm frameAlgo = detectWireMagic(encoded);
            CompressionAlgorithm expected = activeAlgorithm.get();
            if (expected == null) {
                activeAlgorithm.set(frameAlgo);
                expected = frameAlgo;
            } else if (expected != frameAlgo) {
                throw new IllegalStateException(
                    "DECOMPRESS frame magic " + frameAlgo
                        + " contradicts committed algorithm " + expected);
            }
            byte[] decoded = inflateFrameBytes(encoded, expected, perFrameLimit.get());
            long total = decodedTotal.addAndGet(decoded.length);
            if (total > expansionBound.get()) {
                throw new IllegalStateException(
                    "DECOMPRESS output exceeds the committed maximum expansion bound");
            }
            if (total > committedTotal.get()) {
                throw new IllegalStateException(
                    "DECOMPRESS output exceeds the committed logical length");
            }
            return BUF_FACTORY.wrap(decoded);
        });
    }

    private static CompressionAlgorithm detectWireMagic(byte[] encoded) {
        if (encoded.length >= 4
                && (encoded[0] & 0xFF) == 0x28
                && (encoded[1] & 0xFF) == 0xB5
                && (encoded[2] & 0xFF) == 0x2F
                && (encoded[3] & 0xFF) == 0xFD) {
            return CompressionAlgorithm.ZSTD;
        }
        if (encoded.length >= 4
                && (encoded[0] & 0xFF) == 0x04
                && (encoded[1] & 0xFF) == 0x22
                && (encoded[2] & 0xFF) == 0x4D
                && (encoded[3] & 0xFF) == 0x18) {
            return CompressionAlgorithm.LZ4;
        }
        if (encoded.length >= 2
                && (encoded[0] & 0xFF) == 0x1F
                && (encoded[1] & 0xFF) == 0x8B) {
            return CompressionAlgorithm.GZIP;
        }
        throw new IllegalStateException(
            "DECOMPRESS frame carries unrecognized codec magic bytes (fail-closed)");
    }

    private static byte[] inflateFrameBytes(
            byte[] encoded, CompressionAlgorithm algorithm, long perFrameLimit) {
        byte[] decoded = new byte[Math.toIntExact(perFrameLimit)];
        int total = 0;
        try (InputStream stream = openDecoderStream(encoded, algorithm)) {
            int n;
            while (total < decoded.length
                    && (n = stream.read(decoded, total, decoded.length - total)) > 0) {
                total += n;
            }
            if (total == decoded.length && stream.read() != -1) {
                throw new IllegalStateException(
                    "DECOMPRESS frame exceeds the committed per-frame decoded limit");
            }
        } catch (IOException e) {
            throw new UncheckedIOException("DECOMPRESS failed for " + algorithm, e);
        }
        if (total == 0) {
            throw new IllegalStateException("DECOMPRESS produced an empty frame");
        }
        return Arrays.copyOf(decoded, total);
    }

    private static InputStream openDecoderStream(byte[] encoded, CompressionAlgorithm algorithm)
            throws IOException {
        ByteArrayInputStream raw = new ByteArrayInputStream(encoded);
        return switch (algorithm) {
            case GZIP -> new GZIPInputStream(raw);
            case ZSTD -> new ZstdInputStream(raw);
            case LZ4  -> new FramedLZ4CompressorInputStream(raw);
        };
    }

    private static void verifyCommittedLength(AtomicLong decodedTotal, AtomicLong committedTotal) {
        long decoded = decodedTotal.get();
        long committed = committedTotal.get();
        if (decoded != committed) {
            throw new IllegalStateException(
                "DECOMPRESS output length " + decoded
                    + " differs from the committed logical length " + committed);
        }
    }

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
                            "Framed stream exceeds the bounded encoded-frame window");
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
                if (encodedLength <= 0 || encodedLength > maxEncodedFrameBytes) {
                    throw new IllegalStateException(
                        "Framed stream declares an encoded frame larger than the bounded window: "
                            + encodedLength);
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
                    "Framed stream ended with a truncated length prefix"));
            }
            int encodedLength = readInt(buffer, 0);
            if (length != LENGTH_PREFIX_BYTES + encodedLength) {
                return Mono.error(new IllegalStateException(
                    "Framed stream ended with a truncated frame body"));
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
