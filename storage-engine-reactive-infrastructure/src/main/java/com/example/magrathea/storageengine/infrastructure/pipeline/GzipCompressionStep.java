package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.pipeline.CompressionStep;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import org.reactivestreams.Publisher;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPOutputStream;

/**
 * Physical COMPRESS step using the JDK {@link GZIPOutputStream} codec (java.util.zip,
 * pinned by the JDK itself — no new dependency, no simulated algorithm).
 *
 * <p>The JDK {@link GZIPOutputStream} has no constructor that accepts a custom
 * {@code Deflater} or compression level, so every frame is compressed at the fixed JDK default
 * (level 6). The descriptor records that actual applied level, so descriptor level == actual
 * compression level; honoring a non-default configured level would require a maintained
 * gzip-with-level library, intentionally out of scope for this JDK-pinned codec.
 *
 * The input FileUnit is windowed into bounded decoded frames of {@code frameDecodedLimit}
 * bytes (following the same bounded accumulator pattern as {@link FixedWindowDedupStep}).
 * Each frame is independently GZIP-compressed and emitted as a length-prefixed frame:
 *
 * <pre>{@code
 *   frame  = [uint32 BE encodedLength][encodedLength bytes of one GZIP member]
 *   stream = frame[0] || frame[1] || ...
 * }</pre>
 *
 * Every frame is a real RFC-1952 GZIP member, so the output is always a valid framed GZIP
 * representation even when incompressible input makes it larger than the input. A physical
 * activation is proven by valid codec framing plus exact reversible evidence — never by a
 * "stored size must shrink" assertion. The COMPLETE COMPRESS inverse descriptor
 * (decoded+encoded length, decoded+encoded SHA-256, frameCount, algorithm, level, bounds) is
 * computed at this step's own forward boundary: the decoded side while streaming the input,
 * and the encoded side (a SHA-256 digest over the framed GZIP output plus an encoded-length
 * accumulator) while emitting the framed bytes. On completion the step builds the full
 * {@link com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor},
 * holds it in the unit's {@code encodeRef}, and records it in the per-write
 * {@link TransformBoundaryEvidence} accumulator. Self-contained — no store/CRYPT completion
 * or reconstruction is needed.
 *
 * Bounded/demand-driven: only one frame (at most {@code frameDecodedLimit} decoded bytes) is
 * materialized at a time; the whole object is never aggregated.
 */
public class GzipCompressionStep implements CompressionStep {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    /**
     * The compression level actually applied by the JDK {@link GZIPOutputStream}. The JDK
     * codec has no constructor that accepts a custom {@code Deflater} or level, so every frame
     * is compressed at the fixed JDK default ({@code Deflater.DEFAULT_COMPRESSION == 6}). The
     * descriptor records this actual applied level so descriptor.level == actual compression
     * level; honoring a non-default configured level would require a maintained gzip-with-level
     * library, intentionally out of scope for this JDK-pinned codec.
     */
    private static final int GZIP_LEVEL_APPLIED = 6;
    /**
     * Per-object maximum-expansion default for the convenience constructor path. The real
     * per-object bound is configured by callers through the 3-arg constructor; this default
     * records an effectively-unbounded cap so multi-frame round trips are never artificially
     * rejected.
     */
    private static final long MAX_EXPANSION_BYTES_DEFAULT = Integer.MAX_VALUE;

    private final CompressionConfig config;
    private final int frameDecodedLimit;
    private final long maxExpansionBytes;

    public GzipCompressionStep(CompressionConfig config) {
        this(config, 64 * 1024);
    }

    public GzipCompressionStep(CompressionConfig config, int frameDecodedLimit) {
        this(config, frameDecodedLimit, MAX_EXPANSION_BYTES_DEFAULT);
    }

    public GzipCompressionStep(CompressionConfig config, int frameDecodedLimit, long maxExpansionBytes) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        // Fail closed: this step is a JDK GZIP codec and must never label non-GZIP output as
        // GZIP. Any configured compression algorithm other than GZIP (e.g. ZSTD or LZ4) would
        // otherwise be recorded as its declared algorithm while the emitted bytes are always
        // RFC-1952 GZIP — the exact mislabelling the review prohibits. Reject it here, before
        // any frame is written, so a non-GZIP config can never produce GZIP bytes labelled
        // ZSTD/LZ4 (ENABLED_TRANSFORM_NOT_APPLIED / unsupported-algorithm).
        if (config.algorithm() != CompressionAlgorithm.GZIP) {
            throw new IllegalArgumentException(
                    "unsupported-algorithm: GzipCompressionStep is a GZIP-only codec; configured "
                            + "algorithm " + config.algorithm()
                            + " would label GZIP bytes as " + config.algorithm()
                            + ", which is not applied (ENABLED_TRANSFORM_NOT_APPLIED)");
        }
        if (frameDecodedLimit <= 0) {
            throw new IllegalArgumentException("frameDecodedLimit must be positive: " + frameDecodedLimit);
        }
        if (maxExpansionBytes <= 0) {
            throw new IllegalArgumentException("maxExpansionBytes must be positive: " + maxExpansionBytes);
        }
        this.config = config;
        this.frameDecodedLimit = frameDecodedLimit;
        this.maxExpansionBytes = maxExpansionBytes;
    }

    @Override
    public Publisher<StorageUnit> apply(StorageUnit unit) {
        return apply(unit, new TransformBoundaryEvidence());
    }

    @Override
    public Publisher<StorageUnit> apply(
            StorageUnit unit, TransformBoundaryEvidence evidence) {
        if (unit instanceof StorageUnit.FileUnit fileUnit) {
            return compress(fileUnit, evidence);
        }
        // Non-FileUnit units pass through unchanged (compression is a whole-object step).
        return Mono.just(unit);
    }

    private Publisher<StorageUnit> compress(
            StorageUnit.FileUnit fileUnit, TransformBoundaryEvidence evidence) {
        AtomicReference<FramedCompressionDescriptor> encodeRef = new AtomicReference<>();
        Flux<DataBuffer> framed = frameAndGzip(fileUnit.data(), encodeRef, evidence);
        return Mono.just(new StorageUnit.CompressedFileUnit(
                framed, fileUnit.info(), encodeRef));
    }

    /**
     * Windows the input stream into bounded decoded frames, GZIP-compresses each frame into a
     * length-prefixed frame, and computes the COMPLETE COMPRESS inverse descriptor at this
     * forward boundary once the framed stream has been fully emitted: the decoded side comes
     * from the decoded-frame digest/length, and the encoded side from a SHA-256 digest over the
     * framed GZIP output plus the encoded-length accumulator. Self-contained — no store/CRYPT
     * completion or reconstruction is needed.
     */
    private Flux<DataBuffer> frameAndGzip(
            Flux<DataBuffer> input,
            AtomicReference<FramedCompressionDescriptor> encodeRef,
            TransformBoundaryEvidence evidence) {
        return Flux.defer(() -> {
            AtomicLong decodedLength = new AtomicLong(0);
            AtomicInteger frameCount = new AtomicInteger(0);
            AtomicLong encodedLength = new AtomicLong(0);
            MessageDigest decodedDigest = sha256();
            MessageDigest encodedDigest = sha256();
            FrameAccumulator accumulator = new FrameAccumulator(
                    frameDecodedLimit, decodedDigest, decodedLength, frameCount);

            return input
                    .concatMap(buffer -> Flux.fromIterable(accumulator.append(buffer))
                            .concatMap(frame -> gzipFrame(frame, encodedLength, encodedDigest), 1), 1)
                    .concatWith(Mono.defer(() -> accumulator.finish()
                            .flatMap(frame -> gzipFrame(frame, encodedLength, encodedDigest))))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                    .doOnComplete(() -> {
                        FramedCompressionDescriptor descriptor =
                                new FramedCompressionDescriptor(
                                        config.algorithm(),
                                        GZIP_LEVEL_APPLIED,
                                        frameDecodedLimit,
                                        maxExpansionBytes,
                                        decodedLength.get(),
                                        encodedLength.get(),
                                        ContentHash.of(
                                                ChecksumAlgorithm.SHA256,
                                                HexFormat.of().formatHex(decodedDigest.digest())),
                                        ContentHash.of(
                                                ChecksumAlgorithm.SHA256,
                                                HexFormat.of().formatHex(encodedDigest.digest())),
                                        frameCount.get());
                        encodeRef.set(descriptor);
                        evidence.recordCompression(descriptor);
                    });
        });
    }

    /**
     * GZIP-compresses one decoded frame and emits the length-prefixed framed bytes, tracking
     * the encoded length and updating the encoded-side SHA-256 digest over the framed output.
     * The compression level actually applied is the JDK {@link GZIPOutputStream} default
     * ({@code GZIP_LEVEL_APPLIED}), which the descriptor records so descriptor level equals the
     * actual compression level. The JDK codec cannot accept a custom {@code Deflater}/level.
     */
    private Mono<DataBuffer> gzipFrame(
            byte[] frame, AtomicLong encodedLength, MessageDigest encodedDigest) {
        return Mono.fromCallable(() -> {
            byte[] gzip = gzipBytes(frame);
            byte[] framed = lengthPrefix(gzip);
            encodedLength.addAndGet(framed.length);
            encodedDigest.update(framed);
            return BUF_FACTORY.wrap(framed);
        });
    }

    private byte[] gzipBytes(byte[] input) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            // The JDK GZIPOutputStream applies its fixed default level (6), which is exactly
            // GZIP_LEVEL_APPLIED; the descriptor records that actual applied level.
            try (GZIPOutputStream gzip = new GZIPOutputStream(out)) {
                gzip.write(input);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("GZIP compression failed", e);
        }
    }

    private static byte[] lengthPrefix(byte[] payload) {
        byte[] framed = new byte[4 + payload.length];
        int n = payload.length;
        framed[0] = (byte) (n >>> 24);
        framed[1] = (byte) (n >>> 16);
        framed[2] = (byte) (n >>> 8);
        framed[3] = (byte) n;
        System.arraycopy(payload, 0, framed, 4, payload.length);
        return framed;
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /**
     * Bounded decoded-frame accumulator, following the {@code WindowAccumulator} pattern in
     * {@link FixedWindowDedupStep}. Fills {@code frameDecodedLimit}-byte decoded windows while
     * consuming DataBuffers incrementally, updates the decoded SHA-256 digest and decoded
     * length, and emits each complete frame's decoded bytes. {@code finish()} emits the final
     * partial frame. The last frame's decoded length is the actual remaining length, so the
     * per-frame decoded limit is enforced on every frame including the final one.
     */
    private final class FrameAccumulator {
        private final int frameLimit;
        private final MessageDigest digest;
        private final AtomicLong decodedLength;
        private final AtomicInteger frameCount;
        private final byte[] currentFrame = new byte[frameDecodedLimit];
        private int currentLength;

        private FrameAccumulator(
                int frameLimit,
                MessageDigest digest,
                AtomicLong decodedLength,
                AtomicInteger frameCount) {
            this.frameLimit = frameLimit;
            this.digest = digest;
            this.decodedLength = decodedLength;
            this.frameCount = frameCount;
        }

        private List<byte[]> append(DataBuffer buffer) {
            List<byte[]> completedFrames = new ArrayList<>();
            try {
                while (buffer.readableByteCount() > 0) {
                    int bytesToRead = Math.min(frameLimit - currentLength, buffer.readableByteCount());
                    buffer.read(currentFrame, currentLength, bytesToRead);
                    currentLength += bytesToRead;
                    if (currentLength == frameLimit) {
                        byte[] frame = Arrays.copyOf(currentFrame, currentLength);
                        digest.update(frame);
                        decodedLength.addAndGet(frame.length);
                        frameCount.incrementAndGet();
                        completedFrames.add(frame);
                        currentLength = 0;
                    }
                }
                return completedFrames;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        private Mono<byte[]> finish() {
            if (currentLength == 0) {
                return Mono.empty();
            }
            byte[] frame = Arrays.copyOf(currentFrame, currentLength);
            digest.update(frame);
            decodedLength.addAndGet(frame.length);
            frameCount.incrementAndGet();
            return Mono.just(frame);
        }
    }
}
