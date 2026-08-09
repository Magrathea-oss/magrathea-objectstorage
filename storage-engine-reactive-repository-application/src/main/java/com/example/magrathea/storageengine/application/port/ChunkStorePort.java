package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.PersistencePlan;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Application port — persists and reads chunk data by stable domain chunk identity.
 *
 * <p><b>Write path:</b> superseded by
 * {@link com.example.magrathea.storageengine.application.pipeline.StorePort} in the reactive
 * pipeline. New chunk writes flow through {@code DataProcessingPipeline} which calls
 * {@code StorePort.write(StorageUnit)} rather than this port.
 *
 * <p><b>Read path:</b> still actively used by
 * {@code ReactiveStorageOrchestrator.prepareChunkReading()} to stream persisted chunk data
 * back to callers by {@link com.example.magrathea.storageengine.domain.valueobject.ChunkId}.
 * This interface must remain until the read path is migrated to a reactive streaming port.
 */
public interface ChunkStorePort {
    Mono<List<NodeId>> store(ChunkId chunkId, byte[] data, PersistencePlan plan);

    Mono<byte[]> read(ChunkId chunkId);

    /** Reads a typed artifact while preserving compatibility with chunk-only adapters. */
    default Mono<byte[]> read(StorageArtifactReferenceDescriptor artifact) {
        return read(artifact.chunkId());
    }

    /** Streams bounded byte blocks for one artifact. */
    default Flux<byte[]> readStream(StorageArtifactReferenceDescriptor artifact) {
        return read(artifact).flux();
    }

    /** Validates reference metadata without reading payload bytes. */
    default Mono<Void> validateMetadata(StorageArtifactReferenceDescriptor artifact) {
        return Mono.empty();
    }

    /**
     * Validates one artifact and prepares its deferred bounded stream without opening payload
     * bytes. Implementations may override this to retain a selected immutable read handle and
     * avoid repeating metadata lookup when the returned stream is subscribed.
     */
    default Mono<Flux<byte[]>> prepareReadStream(StorageArtifactReferenceDescriptor artifact) {
        return validateMetadata(artifact)
            .then(Mono.fromSupplier(() -> readStream(artifact)));
    }

    /**
     * Prepares a response-native bounded stream. Filesystem implementations override this
     * boundary to fill allocated DataBuffers directly without an intermediate payload array.
     */
    default Mono<Flux<DataBuffer>> prepareReadBufferStream(
            StorageArtifactReferenceDescriptor artifact,
            DataBufferFactory responseBufferFactory) {
        return prepareReadStream(artifact)
            .map(content -> content.map(responseBufferFactory::wrap));
    }

    /** Removes a pipeline-owned unpublished artifact after a failed write. */
    default Mono<Void> delete(StorageArtifactKind artifactKind, ChunkId artifactId) {
        return delete(artifactId);
    }

    /** Removes a legacy chunk after a failed write. */
    default Mono<Void> delete(ChunkId chunkId) {
        return Mono.empty();
    }
}
