package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.ECOutcome;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.infrastructure.pipeline.GaloisField256Codec;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;

/**
 * Bounded local Reed-Solomon erasure-coding adapter.
 * <p>
 * Splits data into k equal padded shards and computes m systematic MDS parity shards.
 */
public class ReedSolomonECAdapter {

    /**
     * Splits data into k data shards and creates m parity shards.
     *
     * @param data   the input data
     * @param config erasure coding configuration (k data blocks, m parity blocks)
     * @return Mono of ECOutcome with data nodes, parity nodes, and encoded data
     */
    public Mono<ECOutcome> erasureEncode(byte[] data, ErasureCodingConfig config) {
        return Mono.fromCallable(() -> {
            int k = config.dataBlocks();
            int m = config.parityBlocks();

            // Calculate shard size
            int shardSize = (int) Math.ceil((double) data.length / k);
            byte[][] dataShards = new byte[k][shardSize];

            for (int i = 0; i < k; i++) {
                int start = i * shardSize;
                int available = Math.max(0, Math.min(shardSize, data.length - start));
                if (available > 0) {
                    System.arraycopy(data, start, dataShards[i], 0, available);
                }
            }

            byte[][] parityShards = GaloisField256Codec.encodeParity(dataShards, m);

            // Build node lists
            List<NodeId> dataNodes = new ArrayList<>();
            for (int i = 0; i < k; i++) {
                dataNodes.add(NodeId.of("ec-data-node-" + (i + 1)));
            }
            List<NodeId> parityNodes = new ArrayList<>();
            for (int j = 0; j < m; j++) {
                parityNodes.add(NodeId.of("ec-parity-node-" + (j + 1)));
            }

            // Combine all shards into encoded data
            byte[] encodedData = new byte[(k + m) * shardSize];
            for (int i = 0; i < k; i++) {
                System.arraycopy(dataShards[i], 0, encodedData, i * shardSize, dataShards[i].length);
            }
            for (int j = 0; j < m; j++) {
                System.arraycopy(parityShards[j], 0, encodedData, (k + j) * shardSize, parityShards[j].length);
            }

            return new ECOutcome(dataNodes, parityNodes, encodedData);
        });
    }
}
