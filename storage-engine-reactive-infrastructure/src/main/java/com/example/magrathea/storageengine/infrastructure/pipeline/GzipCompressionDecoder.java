package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.CompressionDecoderPort;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.GZIPInputStream;

/**
 * Inverse DECOMPRESS implementation for the length-prefixed GZIP framing produced by
 * {@link GzipCompressionStep}. Consumes the self-describing framed stream and emits the
 * decoded plaintext stream, enforcing:
 *
 * <ul>
 *   <li>the committed per-frame decoded limit ({@code frameDecodedLimit});</li>
 *   <li>the committed total logical length ({@code committedLogicalLength}) — the decoded
 *       stream must equal it exactly at completion;</li>
 *   <li>the configured maximum expansion bound ({@code maxExpansionBytes}) — decoded output
 *       never exceeds it; and</li>
 *   <li>a bounded encoded frame size so the parser never allocates from an
 *       attacker-controlled unbounded length.</li>
 * </ul>
 *
 * The decoder never aggregates the whole object: it parses and inflates one bounded frame at a
 * time under downstream demand. Reads are driven by the committed manifest values passed by the
 * caller; the codec is never rediscovered from the current policy catalog.
 *
 * The encoded-frame parser window is derived per {@code decode()} call from the caller's committed
 * {@code frameDecodedLimit}, so it always matches the forward step's frame bound rather than a
 * constructor field that could drift out of sync.
 *
 * Frames use the format {@code [uint32 BE encodedLength][encodedLength bytes of one GZIP member]}
 * produced by the forward step. Each GZIP member is inflated with the JDK {@link GZIPInputStream}.
 */
public class GzipCompressionDecoder implements CompressionDecoderPort {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int LENGTH_PREFIX_BYTES = 4;
    /** Encoded-frame bound: decoded limit plus GZIP header/trailer/deflate overhead margin. */
    private static final int ENCODED_MARGIN_BYTES = 4096;

    // No constructor state: the encoded-frame parser window is derived per decode() call from
    // the caller's committed frameDecodedLimit so it always matches the forward step's bound.

    @Override
    public Flux<DataBuffer> decode(
            Flux<DataBuffer> framed,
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
            // Parser bound must match the caller's committed per-frame decoded limit; derive it
            // here from the frameDecodedLimit argument (never a constructor field).
            int maxEncodedFrameBytes = Math.toIntExact(frameDecodedLimit + ENCODED_MARGIN_BYTES);
            FrameParser parser = new FrameParser(maxEncodedFrameBytes);
            AtomicLong decodedTotal = new AtomicLong(0);
            AtomicLong committedTotal = new AtomicLong(committedLogicalLength);
            AtomicLong expansionBound = new AtomicLong(maxExpansionBytes);
            AtomicLong perFrameLimit = new AtomicLong(frameDecodedLimit);

            return framed
                    .concatMap(buffer -> Flux.fromIterable(parser.append(buffer))
                            .concatMap(frame -> inflateFrame(frame, decodedTotal,
                                    committedTotal, expansionBound, perFrameLimit), 1), 1)
                    .concatWith(Mono.defer(() -> parser.finish()
                            .flatMap(frame -> inflateFrame(frame, decodedTotal,
                                    committedTotal, expansionBound, perFrameLimit))))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                    .doOnComplete(() -> verifyCommittedLength(decodedTotal, committedTotal));
        });
    }

    private Mono<DataBuffer> inflateFrame(
            byte[] encoded,
            AtomicLong decodedTotal,
            AtomicLong committedTotal,
            AtomicLong expansionBound,
            AtomicLong perFrameLimit) {
        return Mono.fromCallable(() -> {
            byte[] decoded = inflateFrameBytes(encoded, perFrameLimit.get());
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

    private byte[] inflateFrameBytes(byte[] encoded, long perFrameLimit) {
        byte[] decoded = new byte[Math.toIntExact(perFrameLimit)];
        int total = 0;
        try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(encoded))) {
            int n;
            while (total < decoded.length
                    && (n = gzip.read(decoded, total, decoded.length - total)) > 0) {
                total += n;
            }
            if (total == decoded.length && gzip.read() != -1) {
                throw new IllegalStateException(
                        "DECOMPRESS frame exceeds the committed per-frame decoded limit");
            }
        } catch (IOException e) {
            throw new UncheckedIOException("DECOMPRESS failed", e);
        }
        if (total == 0) {
            throw new IllegalStateException("DECOMPRESS produced an empty frame");
        }
        return Arrays.copyOf(decoded, total);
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

    /**
     * Bounded length-prefixed frame parser. Accumulates incoming framed bytes and extracts
     * complete {@code [uint32 BE length][length bytes]} frames. A declared encoded length that
     * exceeds the configured bound fails immediately so no allocation is attacker-controlled.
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

        /** Parses and extracts every complete frame currently buffered; compacts the remainder. */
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

        /** Emits the final complete frame, or fails if a truncated trailing frame remains. */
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
