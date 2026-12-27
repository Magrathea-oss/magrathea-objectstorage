package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.AbacConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetadataConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetadataTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.BucketCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.BucketNotFoundException;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.storageengine.cluster.application.BucketNamespace;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

/**
 * Consensus-backed bucket repository for the distributed cluster profile (ADR 0135).
 *
 * <p>Persists and restores the complete {@link Bucket} aggregate state (including versioning,
 * object lock, encryption, policy, lifecycle, CORS, tagging, ABAC, and metadata configurations)
 * in Ratis consensus via {@link BucketNamespace#configJson()}.</p>
 */
@Repository
@Profile("storage-engine & cluster")
public final class ClusterReactiveBucketRepository
        implements BucketCommandRepository, BucketQueryRepository {
    private final ClusterControlPlanePort controlPlane;
    private final AtomicLong versions = new AtomicLong(1);

    public ClusterReactiveBucketRepository(ClusterControlPlanePort controlPlane) {
        this.controlPlane = controlPlane;
    }

    @Override
    public Mono<CommandResult<Bucket>> save(Bucket bucket) {
        Mono<Boolean> existed = controlPlane.bucket(bucket.name())
                .map(ignored -> true)
                .onErrorResume(ClusterReactiveBucketRepository::notFound, ignored -> Mono.just(false));
        String configJson = serializeBucket(bucket);
        return existed.flatMap(previous -> controlPlane.saveBucket(bucket.name(), configJson)
                .map(namespace -> {
                    Bucket committed = restore(namespace);
                    long version = versions.getAndIncrement();
                    return previous
                            ? new CommandResult.Updated<Bucket>(committed, bucket.domainEvents(), version)
                            : new CommandResult.Created<Bucket>(committed, bucket.domainEvents(), version);
                }));
    }

    @Override
    public Mono<CommandResult<Bucket>> delete(Bucket bucket) {
        return controlPlane.deleteBucket(bucket.name())
                .map(deleted -> (CommandResult<Bucket>) new CommandResult.Deleted<>(
                        restore(deleted),
                        bucket.domainEvents(),
                        versions.getAndIncrement()))
                .onErrorMap(ClusterReactiveBucketRepository::notFound,
                        ignored -> new BucketNotFoundException(bucket.name()))
                .onErrorMap(ClusterReactiveBucketRepository::bucketNotEmpty,
                        ignored -> new IllegalStateException("BucketNotEmpty: " + bucket.name()));
    }

    @Override
    public Mono<Bucket> findById(Bucket.Id bucketId) {
        return findAll().filter(bucket -> bucket.id().equals(bucketId)).next();
    }

    @Override
    public Mono<Bucket> findByName(String bucketName) {
        return controlPlane.bucket(bucketName)
                .map(ClusterReactiveBucketRepository::restore)
                .onErrorResume(ClusterReactiveBucketRepository::notFound, ignored -> Mono.empty());
    }

    @Override
    public Flux<Bucket> findAll() {
        return controlPlane.buckets().map(ClusterReactiveBucketRepository::restore);
    }

    @Override
    public Mono<AbacConfiguration> findAbacConfiguration(String bucketName) {
        return findByName(bucketName)
                .flatMap(b -> Mono.justOrEmpty(
                        b.bucketConfig() != null
                                ? b.bucketConfig().getAbacConfiguration().orElse(null)
                                : null));
    }

    @Override
    public Mono<BucketMetadataConfiguration> findMetadataConfiguration(String bucketName) {
        return findByName(bucketName)
                .flatMap(b -> Mono.justOrEmpty(
                        b.bucketConfig() != null
                                ? b.bucketConfig().getMetadataConfiguration().orElse(null)
                                : null));
    }

    @Override
    public Mono<BucketMetadataTableConfiguration> findMetadataTableConfiguration(String bucketName) {
        return findByName(bucketName)
                .flatMap(b -> Mono.justOrEmpty(
                        b.bucketConfig() != null
                                ? b.bucketConfig().getMetadataTableConfiguration().orElse(null)
                                : null));
    }

    @Override
    public Mono<Void> saveAbacConfiguration(String bucketName, AbacConfiguration config) {
        return updateBucket(bucketName, b -> b.withAbacConfiguration(config));
    }

    @Override
    public Mono<Void> saveMetadataConfiguration(String bucketName, BucketMetadataConfiguration config) {
        return updateBucket(bucketName, b -> b.withMetadataConfiguration(config));
    }

    @Override
    public Mono<Void> saveMetadataTableConfiguration(
            String bucketName, BucketMetadataTableConfiguration config) {
        return updateBucket(bucketName, b -> b.withMetadataTableConfiguration(config));
    }

    private Mono<Void> updateBucket(String bucketName, UnaryOperator<Bucket> mutation) {
        return findByName(bucketName)
                .switchIfEmpty(Mono.error(new BucketNotFoundException(bucketName)))
                .flatMap(existing -> save(mutation.apply(existing)))
                .then();
    }

    private static String serializeBucket(Bucket bucket) {
        Bucket clean = bucket.clearEvents();
        return DurableJson.mapper().writeValueAsString(BucketStore.StoredBucket.from(clean));
    }

    private static Bucket restore(BucketNamespace namespace) {
        if (namespace.configJson() != null && !namespace.configJson().isBlank()) {
            return DurableJson.mapper()
                    .readValue(namespace.configJson(), BucketStore.StoredBucket.class)
                    .toBucket();
        }
        UUID deterministicId = UUID.nameUUIDFromBytes(
                ("cluster-bucket:" + namespace.bucket()).getBytes(StandardCharsets.UTF_8));
        return Bucket.restore(
                Bucket.Id.of(deterministicId.toString()),
                namespace.bucket(),
                Region.US_EAST_1,
                StorageClass.STANDARD,
                false,
                false,
                false,
                BucketConfig.EMPTY);
    }

    private static boolean notFound(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.NOT_FOUND;
    }

    private static boolean bucketNotEmpty(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.BUCKET_NOT_EMPTY;
    }
}
