package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.ErasureCodingStep;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import org.reactivestreams.Publisher;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Bounded physical erasure-coding step for the configured local geometry.
 *
 * <p>Each stripe contains {@code dataBlocks} one-MiB data shards and
 * {@code parityBlocks} systematic MDS parity shards. Only one configured stripe
 * is retained at a time, so memory does not grow with object size.</p>
 */
public final class FixedStripeErasureCodingStep implements ErasureCodingStep {

    static final int SHARD_SIZE = 1024 * 1024;
    private static final byte[] ZERO_SHARD = new byte[SHARD_SIZE];
    private static final DataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();

    private final int dataBlocks;
    private final int parityBlocks;
    private final int stripeSize;

    public FixedStripeErasureCodingStep(ErasureCodingConfig config) {
        this.dataBlocks = config.dataBlocks();
        this.parityBlocks = config.parityBlocks();
        this.stripeSize = Math.multiplyExact(dataBlocks, SHARD_SIZE);
    }

    @Override
    public Publisher<StorageUnit> apply(StorageUnit unit) {
        // Consume any whole-object unit's data stream so the configured 4+2 one-MiB shard set
        // is applied to whatever representation precedes EC in the ordered pipeline:
        //   FileUnit          — EC_4_2 (plain whole object)
        //   CompressedFileUnit — COMPRESS+EC (EC shards of the compressed representation)
        //   EncryptedFileUnit  — CRYPT+EC (EC shards of the authenticated ciphertext)
        // CRYPT+EC therefore erasure-codes the ciphertext stream (4196864-byte MAGCRYP1
        // envelope) rather than passing it through as a single whole-object artifact. The
        // step remains structural: it never applies domain rules, only the committed geometry.
        if (unit instanceof StorageUnit.FileUnit fileUnit) {
            return shardWholeObject(fileUnit);
        }
        if (unit instanceof StorageUnit.CompressedFileUnit compressed) {
            return shardWholeObject(compressed);
        }
        if (unit instanceof StorageUnit.EncryptedFileUnit encrypted) {
            return shardWholeObject(encrypted);
        }
        // Non-whole-object units (ChunkUnit, ECStripeUnit, ECShardUnit, PartUnit) pass through
        // unchanged: EC is a whole-object structural step, not a per-chunk transform.
        return Mono.just(unit);
    }

    /** Shards one whole-object unit's data stream into the committed 4+2 stripe set. */
    private Publisher<StorageUnit> shardWholeObject(StorageUnit unit) {
        return Flux.defer(() -> {
            StripeAccumulator accumulator = new StripeAccumulator(unit);
            return unit.data()
                    .concatMap(buffer -> Flux.fromIterable(accumulator.append(buffer)), 1)
                    .concatWith(Flux.defer(accumulator::finish))
                    .doOnDiscard(DataBuffer.class, DataBufferUtils::release);
        });
    }

    private final class StripeAccumulator {
        private final StorageUnit unit;
        private byte[][] currentData = new byte[dataBlocks][];
        private int length;
        private int stripeIndex;

        private StripeAccumulator(StorageUnit unit) {
            this.unit = unit;
        }

        private List<StorageUnit> append(DataBuffer buffer) {
            List<StorageUnit> completed = new ArrayList<>();
            try {
                while (buffer.readableByteCount() > 0) {
                    int shardIdx = length / SHARD_SIZE;
                    int shardOff = length % SHARD_SIZE;
                    byte[] targetShard = currentData[shardIdx];
                    if (targetShard == null) {
                        targetShard = new byte[SHARD_SIZE];
                        currentData[shardIdx] = targetShard;
                    }
                    int copied = Math.min(SHARD_SIZE - shardOff, buffer.readableByteCount());
                    buffer.read(targetShard, shardOff, copied);
                    length += copied;
                    if (length == stripeSize) {
                        byte[][] fullData = currentData;
                        currentData = new byte[dataBlocks][];
                        int fullLen = length;
                        length = 0;
                        completed.addAll(encode(fullData, fullLen, stripeIndex++));
                    }
                }
                return completed;
            } finally {
                DataBufferUtils.release(buffer);
            }
        }

        private Publisher<StorageUnit> finish() {
            if (length == 0) {
                return Flux.empty();
            }
            byte[][] partialData = currentData;
            currentData = new byte[dataBlocks][];
            int partialLen = length;
            length = 0;
            return Flux.fromIterable(encode(partialData, partialLen, stripeIndex++));
        }

        private List<StorageUnit> encode(byte[][] data, int logicalLength, int index) {
            long[] logicalSizes = new long[dataBlocks];
            for (int shard = 0; shard < dataBlocks; shard++) {
                int offset = shard * SHARD_SIZE;
                int available = Math.max(0, Math.min(SHARD_SIZE, logicalLength - offset));
                logicalSizes[shard] = available;
                if (data[shard] == null) {
                    data[shard] = ZERO_SHARD;
                }
            }

            byte[][] parity = GaloisField256Codec.encodeParity(data, parityBlocks, logicalSizes);

            List<StorageUnit> units = new ArrayList<>(dataBlocks + parityBlocks);
            for (int shard = 0; shard < dataBlocks; shard++) {
                units.add(new StorageUnit.ECShardUnit(
                        Flux.just(BUFFER_FACTORY.wrap(data[shard])), unit.info(), index, shard,
                        false, logicalSizes[shard], dataBlocks, parityBlocks, logicalLength));
            }
            for (int shard = 0; shard < parityBlocks; shard++) {
                units.add(new StorageUnit.ECShardUnit(
                        Flux.just(BUFFER_FACTORY.wrap(parity[shard])), unit.info(), index,
                        dataBlocks + shard, true, 0L, dataBlocks, parityBlocks, logicalLength));
            }
            return units;
        }
    }

}
