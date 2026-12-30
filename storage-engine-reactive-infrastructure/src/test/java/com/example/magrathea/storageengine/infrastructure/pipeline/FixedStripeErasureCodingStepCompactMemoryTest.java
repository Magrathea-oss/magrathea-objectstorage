package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FixedStripeErasureCodingStepCompactMemoryTest {

    private static final int SHARD_SIZE = FixedStripeErasureCodingStep.SHARD_SIZE;
    private static final DefaultDataBufferFactory FACTORY = new DefaultDataBufferFactory();

    @Test
    void compactPartialStripeMatchesFullShardCodecBitForBitAcrossAllSizes() {
        FixedStripeErasureCodingStep step = new FixedStripeErasureCodingStep(ErasureCodingConfig.of(4, 2));
        Random rng = new Random(20261230L);

        int[] sizes = {1, 37, 4096, 65536, 1_500_000, 5_000_000};
        for (int size : sizes) {
            byte[] payload = new byte[size];
            rng.nextBytes(payload);

            // Feed in small 13 KiB chunks to exercise dynamic buffer growth + multi-stripe roll-over
            List<DataBuffer> chunks = new java.util.ArrayList<>();
            for (int off = 0; off < size; off += 13_333) {
                int len = Math.min(13_333, size - off);
                chunks.add(FACTORY.wrap(Arrays.copyOfRange(payload, off, off + len)));
            }

            UploadRequestContext ctx = UploadRequestContext.of(
                    ObjectKey.of("test-bucket", "obj-" + size),
                    BucketRef.of(BucketId.of("test-bucket"), "test-bucket"),
                    StorageClassId.STANDARD,
                    ObjectContentDescriptor.of("application/octet-stream", size),
                    ObjectMetadataDescriptor.empty(),
                    EncryptionRequest.none(),
                    Optional.empty());
            StorageUnitInfo info = StorageUnitInfo.of(ctx, size);
            StorageUnit.FileUnit fileUnit = new StorageUnit.FileUnit(Flux.fromIterable(chunks), info);

            List<StorageUnit> emitted = Flux.from(step.apply(fileUnit)).collectList().block();
            int expectedStripes = (size + 4 * SHARD_SIZE - 1) / (4 * SHARD_SIZE);
            assertEquals(expectedStripes * 6, emitted.size(), "size=" + size);

            for (int stripe = 0; stripe < expectedStripes; stripe++) {
                byte[][] fullShards = new byte[6][];
                for (int shard = 0; shard < 6; shard++) {
                    StorageUnit.ECShardUnit shardUnit =
                            (StorageUnit.ECShardUnit) emitted.get(stripe * 6 + shard);
                    byte[] bytes = readAll(shardUnit.data());
                    assertEquals(SHARD_SIZE, bytes.length, "Schema-3 shard size must remain exactly 1 MiB");
                    fullShards[shard] = bytes;
                }

                // Compare against reference full-shard encoder
                byte[][] refData = Arrays.copyOf(fullShards, 4);
                byte[][] refParity = GaloisField256Codec.encodeParity(refData, 2);
                assertArrayEquals(refParity[0], fullShards[4], "parity 0 mismatch for size=" + size);
                assertArrayEquals(refParity[1], fullShards[5], "parity 1 mismatch for size=" + size);

                // Verify reconstruction survives any 2 missing shards
                byte[][] degraded = new byte[6][];
                degraded[1] = fullShards[1];
                degraded[2] = fullShards[2];
                degraded[4] = fullShards[4];
                degraded[5] = fullShards[5];
                GaloisField256Codec.reconstructMissingData(degraded, new int[]{1, 2, 4, 5}, 4, SHARD_SIZE);
                assertArrayEquals(fullShards[0], degraded[0], "reconstructed shard 0 mismatch for size=" + size);
                assertArrayEquals(fullShards[3], degraded[3], "reconstructed shard 3 mismatch for size=" + size);
            }
        }
    }

    @Test
    void deferredCoalesceAvoids512KiBAllocationForSmallAndZeroTailShardsWhileCoalescingStreams() {
        AtomicInteger largeAllocations = new AtomicInteger();
        DataBufferFactory countingFactory = new DefaultDataBufferFactory() {
            @Override
            public org.springframework.core.io.buffer.DefaultDataBuffer allocateBuffer(int initialCapacity) {
                if (initialCapacity >= 512 * 1024) {
                    largeAllocations.incrementAndGet();
                }
                return super.allocateBuffer(initialCapacity);
            }
        };

        // Case 1: Single 37-byte PLAIN object -> 0 allocations
        byte[] tiny = new byte[37];
        Arrays.fill(tiny, (byte) 0x5A);
        List<DataBuffer> out1 = FileSystemStorePort.coalesceWriteFrames(
                Flux.just(countingFactory.wrap(tiny)), 512 * 1024).collectList().block();
        assertEquals(1, out1.size());
        assertEquals(37, out1.get(0).readableByteCount());
        out1.forEach(DataBufferUtils::release);
        assertEquals(0, largeAllocations.get(), "Single small frame must not allocate 512 KiB buffer");

        // Case 2: Compact EC shard (37-byte active prefix + 1,048,539-byte ZERO_SHARD slice) -> 0 allocations
        byte[] zeroTail = new byte[SHARD_SIZE - 37];
        List<DataBuffer> out2 = FileSystemStorePort.coalesceWriteFrames(
                Flux.just(countingFactory.wrap(tiny), countingFactory.wrap(zeroTail)),
                512 * 1024).collectList().block();
        assertEquals(2, out2.size());
        assertEquals(SHARD_SIZE, out2.get(0).readableByteCount() + out2.get(1).readableByteCount());
        out2.forEach(DataBufferUtils::release);
        assertEquals(0, largeAllocations.get(), "Small prefix + >=512KiB tail must not allocate 512 KiB buffer");

        // Case 3: Streaming 16 x 64 KiB (1 MiB) -> coalesced into exactly 2 x 512 KiB writes
        List<DataBuffer> streamFrames = new java.util.ArrayList<>();
        for (int i = 0; i < 16; i++) {
            streamFrames.add(countingFactory.wrap(new byte[64 * 1024]));
        }
        List<DataBuffer> out3 = FileSystemStorePort.coalesceWriteFrames(
                Flux.fromIterable(streamFrames), 512 * 1024).collectList().block();
        assertEquals(2, out3.size());
        assertEquals(512 * 1024, out3.get(0).readableByteCount());
        assertEquals(512 * 1024, out3.get(1).readableByteCount());
        out3.forEach(DataBufferUtils::release);
        assertTrue(largeAllocations.get() == 2, "Expected 2 coalesced 512 KiB buffers, got " + largeAllocations.get());
    }

    private static byte[] readAll(Flux<DataBuffer> flux) {
        List<DataBuffer> buffers = flux.collectList().block();
        int total = buffers.stream().mapToInt(DataBuffer::readableByteCount).sum();
        byte[] out = new byte[total];
        int pos = 0;
        for (DataBuffer b : buffers) {
            int n = b.readableByteCount();
            b.read(out, pos, n);
            pos += n;
            DataBufferUtils.release(b);
        }
        return out;
    }
}
