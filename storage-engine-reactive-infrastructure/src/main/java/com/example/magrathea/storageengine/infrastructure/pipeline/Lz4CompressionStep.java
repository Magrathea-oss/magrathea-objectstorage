package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.CompressionStep;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import org.apache.commons.compress.compressors.lz4.FramedLZ4CompressorOutputStream;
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

/**
 * Physical COMPRESS step using official LZ4 Frame Format ({@code magic 0x184D2204}) with
 * XXHash32 content and block checksums enabled per bounded 64 KiB frame.
 *
 * <p>Format: {@code [uint32 BE encodedLength][LZ4 Frame]}. Records the exact applied
 * fast-block level ({@code 1}) in {@link FramedCompressionDescriptor} and never materializes
 * more than one bounded {@code frameDecodedLimit} frame at a time.</p>
 */
public class Lz4CompressionStep implements CompressionStep {

    private static final DataBufferFactory BUF_FACTORY = new DefaultDataBufferFactory();
    private static final int LZ4_LEVEL_APPLIED = 1;
    private static final long MAX_EXPANSION_BYTES_DEFAULT = Integer.MAX_VALUE;
    private static final FramedLZ4CompressorOutputStream.Parameters LZ4_FRAME_PARAMETERS =
        new FramedLZ4CompressorOutputStream.Parameters(
            FramedLZ4CompressorOutputStream.BlockSize.K64, true, true, false);

    private final CompressionConfig config;
    private final int frameDecodedLimit;
    private final long maxExpansionBytes;

    public Lz4CompressionStep(CompressionConfig config) {
        this(config, 64 * 1024);
    }

    public Lz4CompressionStep(CompressionConfig config, int frameDecodedLimit) {
        this(config, frameDecodedLimit, MAX_EXPANSION_BYTES_DEFAULT);
    }

    public Lz4CompressionStep(CompressionConfig config, int frameDecodedLimit, long maxExpansionBytes) {
        if (config == null) {
            throw new IllegalArgumentException("config must not be null");
        }
        if (config.algorithm() != CompressionAlgorithm.LZ4) {
            throw new IllegalArgumentException(
                "unsupported-algorithm: Lz4CompressionStep is an LZ4-only codec; configured algorithm "
                    + config.algorithm() + " is not applied (ENABLED_TRANSFORM_NOT_APPLIED)");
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
    public Publisher<StorageUnit> apply(StorageUnit unit, TransformBoundaryEvidence evidence) {
        if (unit instanceof StorageUnit.FileUnit fileUnit) {
            AtomicReference<FramedCompressionDescriptor> encodeRef = new AtomicReference<>();
            Flux<DataBuffer> framed = frameAndCompress(fileUnit.data(), encodeRef, evidence);
            return Mono.just(new StorageUnit.CompressedFileUnit(framed, fileUnit.info(), encodeRef));
        }
        return Mono.just(unit);
    }

    private Flux<DataBuffer> frameAndCompress(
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
                    .concatMap(frame -> lz4Frame(frame, encodedLength, encodedDigest), 1), 1)
                .concatWith(Mono.defer(() -> accumulator.finish()
                    .flatMap(frame -> lz4Frame(frame, encodedLength, encodedDigest))))
                .doOnDiscard(DataBuffer.class, DataBufferUtils::release)
                .doOnComplete(() -> {
                    FramedCompressionDescriptor descriptor = new FramedCompressionDescriptor(
                        config.algorithm(),
                        LZ4_LEVEL_APPLIED,
                        frameDecodedLimit,
                        maxExpansionBytes,
                        decodedLength.get(),
                        encodedLength.get(),
                        ContentHash.of(ChecksumAlgorithm.SHA256,
                            HexFormat.of().formatHex(decodedDigest.digest())),
                        ContentHash.of(ChecksumAlgorithm.SHA256,
                            HexFormat.of().formatHex(encodedDigest.digest())),
                        frameCount.get());
                    encodeRef.set(descriptor);
                    evidence.recordCompression(descriptor);
                });
        });
    }

    private Mono<DataBuffer> lz4Frame(
            byte[] frame, AtomicLong encodedLength, MessageDigest encodedDigest) {
        return Mono.fromCallable(() -> {
            byte[] lz4 = lz4Bytes(frame);
            byte[] framed = lengthPrefix(lz4);
            encodedLength.addAndGet(framed.length);
            encodedDigest.update(framed);
            return BUF_FACTORY.wrap(framed);
        });
    }

    private static byte[] lz4Bytes(byte[] input) {
        try {
            ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(64, input.length / 2));
            try (FramedLZ4CompressorOutputStream lz4 =
                     new FramedLZ4CompressorOutputStream(out, LZ4_FRAME_PARAMETERS)) {
                lz4.write(input);
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("LZ4 frame compression failed", e);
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

    private static final class FrameAccumulator {
        private final int frameLimit;
        private final MessageDigest digest;
        private final AtomicLong decodedLength;
        private final AtomicInteger frameCount;
        private final byte[] currentFrame;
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
            this.currentFrame = new byte[frameLimit];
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
            currentLength = 0;
            return Mono.just(frame);
        }
    }
}
