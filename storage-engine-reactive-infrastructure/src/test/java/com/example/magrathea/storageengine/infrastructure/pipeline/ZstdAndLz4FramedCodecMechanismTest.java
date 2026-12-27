package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.StorePort;
import com.example.magrathea.storageengine.application.pipeline.StorageTrace;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.DeviceConfigurationHash;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ZstdAndLz4FramedCodecMechanismTest {

    private static final int FRAME_LIMIT = 64 * 1024;
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private final CompositeCompressionDecoder decoder = new CompositeCompressionDecoder();

    @Test
    void zstd_multiFrameStreaming_emitsAuthenticRfc8878FramesAndRoundTripsExactBytes() {
        byte[] plaintext = structuredFixture(200_000); // 4 frames (64K + 64K + 64K + 3,392)
        ZstdCompressionStep step = new ZstdCompressionStep(
            CompressionConfig.of(CompressionAlgorithm.ZSTD, 0), FRAME_LIMIT);

        StorageUnit.CompressedFileUnit unit = (StorageUnit.CompressedFileUnit)
            Flux.from(step.apply(new StorageUnit.FileUnit(chunked(plaintext, 7111), unitInfo(plaintext.length))))
                .blockFirst();
        assertThat(unit).isNotNull();
        byte[] framed = collect(unit.data());
        FramedCompressionDescriptor desc = unit.encode();

        assertThat(desc.algorithm()).isEqualTo(CompressionAlgorithm.ZSTD);
        assertThat(desc.level()).isEqualTo(3); // 0 -> canonical Zstd default level 3
        assertThat(desc.frameCount()).isEqualTo(4);
        assertThat(desc.decodedLength()).isEqualTo(plaintext.length);
        assertThat(desc.encodedLength()).isEqualTo(framed.length);
        assertThat(framed.length).isLessThan(plaintext.length);

        // First frame after 4-byte length prefix must carry RFC-8878 ZSTD magic (0x28 B5 2F FD)
        assertThat(framed[4] & 0xFF).isEqualTo(0x28);
        assertThat(framed[5] & 0xFF).isEqualTo(0xB5);
        assertThat(framed[6] & 0xFF).isEqualTo(0x2F);
        assertThat(framed[7] & 0xFF).isEqualTo(0xFD);

        byte[] restored = collect(decoder.decode(
            chunked(framed, 4099),
            CompressionAlgorithm.ZSTD,
            desc.decodedLength(),
            desc.maxExpansionBytes(),
            desc.frameDecodedLimit()));
        assertThat(restored).isEqualTo(plaintext);
    }

    @Test
    void lz4_multiFrameStreaming_emitsAuthenticLz4FramesAndRoundTripsExactBytes() {
        byte[] plaintext = structuredFixture(150_000); // 3 frames
        Lz4CompressionStep step = new Lz4CompressionStep(
            CompressionConfig.of(CompressionAlgorithm.LZ4, 1), FRAME_LIMIT);

        StorageUnit.CompressedFileUnit unit = (StorageUnit.CompressedFileUnit)
            Flux.from(step.apply(new StorageUnit.FileUnit(chunked(plaintext, 5003), unitInfo(plaintext.length))))
                .blockFirst();
        assertThat(unit).isNotNull();
        byte[] framed = collect(unit.data());
        FramedCompressionDescriptor desc = unit.encode();

        assertThat(desc.algorithm()).isEqualTo(CompressionAlgorithm.LZ4);
        assertThat(desc.level()).isEqualTo(1);
        assertThat(desc.frameCount()).isEqualTo(3);
        assertThat(desc.decodedLength()).isEqualTo(plaintext.length);
        assertThat(desc.encodedLength()).isEqualTo(framed.length);
        assertThat(framed.length).isLessThan(plaintext.length);

        // First frame after 4-byte length prefix must carry official LZ4 Frame magic (0x04 22 4D 18)
        assertThat(framed[4] & 0xFF).isEqualTo(0x04);
        assertThat(framed[5] & 0xFF).isEqualTo(0x22);
        assertThat(framed[6] & 0xFF).isEqualTo(0x4D);
        assertThat(framed[7] & 0xFF).isEqualTo(0x18);

        byte[] restored = collect(decoder.decode(
            chunked(framed, 3331),
            CompressionAlgorithm.LZ4,
            desc.decodedLength(),
            desc.maxExpansionBytes(),
            desc.frameDecodedLimit()));
        assertThat(restored).isEqualTo(plaintext);
    }

    @Test
    void compositeDecoder_rejectsAlgorithmMismatchAndCorruptedPayloadFailClosed() {
        byte[] plaintext = structuredFixture(40_000);
        ZstdCompressionStep zstdStep = new ZstdCompressionStep(
            CompressionConfig.of(CompressionAlgorithm.ZSTD, 5), FRAME_LIMIT);
        StorageUnit.CompressedFileUnit unit = (StorageUnit.CompressedFileUnit)
            Flux.from(zstdStep.apply(new StorageUnit.FileUnit(chunked(plaintext, 8192), unitInfo(plaintext.length))))
                .blockFirst();
        byte[] zstdFramed = collect(unit.data());

        // Claiming LZ4 on a ZSTD stream must fail closed on magic mismatch
        assertThatThrownBy(() -> collect(decoder.decode(
                chunked(zstdFramed, 4096),
                CompressionAlgorithm.LZ4,
                plaintext.length,
                Integer.MAX_VALUE,
                FRAME_LIMIT)))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("contradicts committed algorithm");

        // Corrupting payload inside frame 0 must fail ZSTD XXHash64 / frame decoding
        byte[] corrupted = Arrays.copyOf(zstdFramed, zstdFramed.length);
        corrupted[corrupted.length - 3] ^= 0x5A;
        assertThatThrownBy(() -> collect(decoder.decode(
                chunked(corrupted, 4096),
                CompressionAlgorithm.ZSTD,
                plaintext.length,
                Integer.MAX_VALUE,
                FRAME_LIMIT)))
            .isInstanceOf(RuntimeException.class);
    }

    @Test
    void zeroCopyPartLinking_sharesPosixInodeWithoutPayloadCopy(@TempDir Path tempDir) throws Exception {
        Path wholeDir = tempDir.resolve("whole-objects");
        Path chunksDir = tempDir.resolve("chunks");
        Path stagingDir = tempDir.resolve("staging");
        Files.createDirectories(stagingDir);

        byte[] partBytes = structuredFixture(96_000);
        Path stagedPart = stagingDir.resolve("part-1.bin");
        Files.write(stagedPart, partBytes);
        String sha256Hex = HexFormat.of().formatHex(
            MessageDigest.getInstance("SHA-256").digest(partBytes));

        FileSystemStorePort storePort = new FileSystemStorePort(wholeDir, chunksDir);
        Optional<StorageTrace> linkedOpt = storePort.linkPrepersistedPart(
                unitInfo(partBytes.length),
                new StorePort.PrepersistedPart(stagedPart, partBytes.length, sha256Hex, 1))
            .block();

        assertThat(linkedOpt).isPresent();
        StorageTrace trace = linkedOpt.get();
        assertThat(trace.unitKind()).isEqualTo("part");
        assertThat(trace.storedSize()).isEqualTo(partBytes.length);
        Path linkedChunk = chunksDir.resolve(trace.storageRef().orElseThrow());
        Path sidecar = chunksDir.resolve(trace.storageRef().orElseThrow() + ".sha256");
        assertThat(Files.isRegularFile(linkedChunk)).isTrue();
        assertThat(Files.readString(sidecar, StandardCharsets.US_ASCII)).isEqualTo(sha256Hex);

        // On POSIX Linux same-filesystem hard links share the exact same underlying inode (0 bytes copied)
        Object stagedInode = Files.getAttribute(stagedPart, "unix:ino");
        Object chunkInode = Files.getAttribute(linkedChunk, "unix:ino");
        assertThat(chunkInode).isEqualTo(stagedInode);

        // Removing the staging part leaves the committed chunk intact
        Files.delete(stagedPart);
        assertThat(Files.readAllBytes(linkedChunk)).isEqualTo(partBytes);
    }

    private static byte[] structuredFixture(int size) {
        byte[] out = new byte[size];
        byte[] phrase = "magrathea-fast-path-streaming-codec-block-".getBytes(StandardCharsets.US_ASCII);
        for (int i = 0; i < size; i++) {
            out[i] = (byte) (phrase[i % phrase.length] ^ ((i / 257) & 0x07));
        }
        return out;
    }

    private static Flux<DataBuffer> chunked(byte[] bytes, int step) {
        List<DataBuffer> list = new ArrayList<>();
        for (int offset = 0; offset < bytes.length; offset += step) {
            int end = Math.min(bytes.length, offset + step);
            list.add(BUFFERS.wrap(Arrays.copyOfRange(bytes, offset, end)));
        }
        return Flux.fromIterable(list);
    }

    private static byte[] collect(Flux<DataBuffer> stream) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        stream.doOnNext(buf -> {
            try {
                byte[] chunk = new byte[buf.readableByteCount()];
                buf.read(chunk);
                out.writeBytes(chunk);
            } finally {
                DataBufferUtils.release(buf);
            }
        }).blockLast();
        return out.toByteArray();
    }

    private static StorageUnitInfo unitInfo(long length) {
        UploadRequestContext ctx = UploadRequestContext.of(
            ObjectKey.of("codec-bucket", "payload.bin"),
            BucketRef.of(BucketId.of("codec-bucket"), "codec-bucket"),
            StorageClassId.of("ZSTD"),
            ObjectContentDescriptor.of("application/octet-stream", length),
            ObjectMetadataDescriptor.of(Map.of()),
            EncryptionRequest.none(),
            Optional.empty());
        return StorageUnitInfo.of(ctx, length, DeviceConfigurationHash.of("a".repeat(64)));
    }
}
