package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.ChunkStorePort;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.PersistencePlan;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.file.NoSuchFileException;
import java.util.List;
import java.util.concurrent.ExecutorService;

/**
 * Filesystem-backed chunk store port.
 * Persists chunk data under the exact ChunkId chosen by the application pipeline.
 */
public class FileSystemChunkStorePort implements ChunkStorePort {

    private final FileSystemStorageCluster cluster;
    private final ExecutorService readExecutor;

    public FileSystemChunkStorePort(FileSystemStorageCluster cluster) {
        this(cluster, null);
    }

    public FileSystemChunkStorePort(
            FileSystemStorageCluster cluster, ExecutorService readExecutor) {
        this.cluster = java.util.Objects.requireNonNull(cluster, "cluster must not be null");
        this.readExecutor = readExecutor;
    }

    @Override
    public Mono<List<NodeId>> store(ChunkId chunkId, byte[] data, PersistencePlan plan) {
        List<FileSystemStorageNode> nodes = cluster.nodes();
        int replicationFactor = plan.effectivePolicy().replication().factor();
        int nodesToUse = Math.min(replicationFactor, nodes.size());

        return Flux.fromIterable(nodes.subList(0, nodesToUse))
                .concatMap(node -> node.write(chunkId, data)
                        .subscribeOn(Schedulers.boundedElastic()))
                .map(FileSystemStorageNode.WriteResult::nodeId)
                .collectList();
    }

    @Override
    public Mono<byte[]> read(ChunkId chunkId) {
        return Flux.fromIterable(cluster.nodes())
                .concatMap(node -> node.read(chunkId)
                        .subscribeOn(Schedulers.boundedElastic())
                        .onErrorResume(NoSuchFileException.class, ignored -> Mono.empty()))
                .next()
                .switchIfEmpty(Mono.error(new NoSuchFileException("Chunk not found: " + chunkId.value())));
    }

    @Override
    public Mono<byte[]> read(StorageArtifactReferenceDescriptor artifact) {
        return Flux.fromIterable(cluster.nodes())
                .concatMap(node -> readFromNode(node, artifact)
                        .subscribeOn(Schedulers.boundedElastic())
                        .onErrorResume(NoSuchFileException.class, ignored -> Mono.empty()))
                .next()
                .switchIfEmpty(Mono.error(new NoSuchFileException(
                        "Storage artifact not found: " + artifact.chunkId().value())));
    }

    @Override
    public Flux<byte[]> readStream(StorageArtifactReferenceDescriptor artifact) {
        return prepareReadStream(artifact).flatMapMany(java.util.function.Function.identity());
    }

    @Override
    public Mono<Void> validateMetadata(StorageArtifactReferenceDescriptor artifact) {
        return selectReadableNode(artifact).then();
    }

    @Override
    public Mono<Flux<DataBuffer>> prepareReadBufferStream(
            StorageArtifactReferenceDescriptor artifact,
            DataBufferFactory responseBufferFactory) {
        return selectReadableNode(artifact)
            .map(node -> artifact.artifactKind() == StorageArtifactKind.WHOLE_OBJECT
                ? node.streamWholeObjectBuffers(
                    artifact.chunkId(), responseBufferFactory, readExecutor)
                : node.streamChunkBuffers(
                    artifact.chunkId(), responseBufferFactory, readExecutor));
    }

    @Override
    public Mono<Flux<byte[]>> prepareReadStream(StorageArtifactReferenceDescriptor artifact) {
        return selectReadableNode(artifact)
                .map(node -> artifact.artifactKind() == StorageArtifactKind.WHOLE_OBJECT
                        ? node.streamWholeObject(artifact.chunkId())
                        : node.streamChunk(artifact.chunkId()));
    }

    private Mono<FileSystemStorageNode> selectReadableNode(
            StorageArtifactReferenceDescriptor artifact) {
        return Flux.fromIterable(cluster.nodes())
                .concatMap(node -> validateOnNode(node, artifact)
                        .thenReturn(node)
                        .onErrorResume(this::isMissing, ignored -> Mono.empty()))
                .next()
                .switchIfEmpty(Mono.error(new NoSuchFileException(
                        "Storage artifact not found: " + artifact.chunkId().value())));
    }

    private Mono<Void> validateOnNode(
            FileSystemStorageNode node, StorageArtifactReferenceDescriptor artifact) {
        return artifact.artifactKind() == StorageArtifactKind.WHOLE_OBJECT
                ? node.validateWholeObjectMetadata(artifact.chunkId())
                : node.validateChunkMetadata(artifact.chunkId());
    }

    private boolean isMissing(Throwable error) {
        return error instanceof NoSuchFileException
                || error instanceof java.io.UncheckedIOException unchecked
                && unchecked.getCause() instanceof NoSuchFileException;
    }

    private Mono<byte[]> readFromNode(
            FileSystemStorageNode node, StorageArtifactReferenceDescriptor artifact) {
        return artifact.artifactKind() == StorageArtifactKind.WHOLE_OBJECT
                ? node.readWholeObject(artifact.chunkId())
                : node.readBounded(artifact.chunkId(), artifact.storedSize());
    }

    @Override
    public Mono<Void> delete(StorageArtifactKind artifactKind, ChunkId artifactId) {
        String namespace = artifactKind == StorageArtifactKind.WHOLE_OBJECT
                ? "whole-objects"
                : "chunks";
        return deleteFromNamespace(artifactId, namespace);
    }

    @Override
    public Mono<Void> delete(ChunkId chunkId) {
        return deleteFromNamespace(chunkId, "chunks");
    }

    private Mono<Void> deleteFromNamespace(ChunkId artifactId, String namespace) {
        return Flux.fromIterable(cluster.nodes())
                .concatMap(node -> Mono.fromRunnable(() -> {
                            try {
                                java.nio.file.Path root = node.nodePath().resolve(namespace);
                                java.nio.file.Files.deleteIfExists(root.resolve(artifactId.value().toString()));
                                java.nio.file.Files.deleteIfExists(root.resolve(artifactId.value() + ".sha256"));
                            } catch (java.io.IOException error) {
                                throw new java.io.UncheckedIOException(
                                        "Failed to delete unpublished storage artifact", error);
                            }
                        }).subscribeOn(Schedulers.boundedElastic()))
                .then();
    }
}
