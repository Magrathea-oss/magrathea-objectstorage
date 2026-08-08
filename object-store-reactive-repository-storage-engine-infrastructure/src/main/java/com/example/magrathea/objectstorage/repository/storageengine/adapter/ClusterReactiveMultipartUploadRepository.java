package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.objectstore.reactive.repository.application.CommandResult;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadCommandRepository;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadQueryRepository;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.MultipartStateProposal;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Optional;
import java.util.UUID;

/** Consensus-backed multipart session repository for the fixed cluster profile. */
@Repository
@Profile("storage-engine & cluster")
public final class ClusterReactiveMultipartUploadRepository
        implements MultipartUploadCommandRepository, MultipartUploadQueryRepository {

    private static final int MAX_STALE_RETRIES = 3;
    private final ClusterControlPlanePort controlPlane;

    public ClusterReactiveMultipartUploadRepository(ClusterControlPlanePort controlPlane) {
        this.controlPlane = controlPlane;
    }

    @Override
    public Mono<CommandResult<MultipartUpload>> save(MultipartUpload upload) {
        return save(upload, 0).map(committed -> {
            MultipartUpload restored = restore(committed);
            return committed.revision() == 1
                    ? new CommandResult.Created<MultipartUpload>(
                            restored, upload.domainEvents(), committed.revision())
                    : new CommandResult.Updated<MultipartUpload>(
                            restored, upload.domainEvents(), committed.revision());
        });
    }

    @Override
    public Mono<CommandResult<MultipartUpload>> delete(MultipartUpload upload) {
        MultipartUpload terminal = upload.completed() ? upload : upload.withAborted();
        return save(terminal, 0).map(committed -> new CommandResult.Deleted<>(
                restore(committed), upload.domainEvents(), committed.revision()));
    }

    @Override
    public Mono<MultipartUpload> findById(UploadId uploadId) {
        return controlPlane.multipart(uploadId.value())
                .map(ClusterReactiveMultipartUploadRepository::restore)
                .onErrorResume(ClusterReactiveMultipartUploadRepository::notFound,
                        ignored -> Mono.empty());
    }

    @Override
    public Flux<MultipartUpload> findByBucket(Bucket.Id bucketId) {
        return controlPlane.multiparts(bucketId.value())
                .map(ClusterReactiveMultipartUploadRepository::restore);
    }

    @Override
    public Flux<UploadPart> findParts(UploadId uploadId) {
        return findById(uploadId).flatMapMany(upload -> Flux.fromIterable(upload.parts()));
    }

    private Mono<ClusterMultipartUploadState> save(MultipartUpload upload, int retry) {
        return current(upload.uploadId())
                .flatMap(current -> {
                    long expectedRevision = current.map(
                            ClusterMultipartUploadState::revision).orElse(0L);
                    ClusterMultipartUploadState desired = translate(upload,
                            expectedRevision + 1);
                    return controlPlane.saveMultipart(new MultipartStateProposal(
                            expectedRevision, "multipart-" + UUID.randomUUID(), desired));
                })
                .onErrorResume(failure -> stale(failure) && retry < MAX_STALE_RETRIES,
                        ignored -> save(upload, retry + 1));
    }

    private Mono<Optional<ClusterMultipartUploadState>> current(UploadId uploadId) {
        return controlPlane.multipart(uploadId.value())
                .map(Optional::of)
                .onErrorResume(ClusterReactiveMultipartUploadRepository::notFound,
                        ignored -> Mono.just(Optional.empty()));
    }

    private static ClusterMultipartUploadState translate(
            MultipartUpload upload, long revision) {
        LinkedHashMap<Integer, ClusterMultipartPart> canonical = new LinkedHashMap<>();
        upload.parts().forEach(part -> canonical.put(part.partNumber().value(),
                new ClusterMultipartPart(part.partNumber().value(), part.etag(),
                        part.size(), part.lastModified())));
        return new ClusterMultipartUploadState(
                upload.id().value(), upload.bucketId().value(), upload.key().bucket(),
                upload.key().key(), upload.uploadId().value(), upload.initiated(),
                canonical.values().stream().sorted().toList(), upload.completed(),
                upload.aborted(), revision);
    }

    private static MultipartUpload restore(ClusterMultipartUploadState state) {
        return MultipartUpload.restore(
                MultipartUpload.Id.of(state.aggregateId()),
                Bucket.Id.of(state.bucketId()),
                ObjectKey.of(state.bucket(), state.objectKey()),
                UploadId.of(state.uploadId()), state.initiated(),
                state.parts().stream().map(part -> UploadPart.of(
                        PartNumber.of(part.partNumber()), part.etag(), part.size(),
                        part.lastModified())).toList(),
                state.completed(), state.aborted());
    }

    private static boolean notFound(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.NOT_FOUND;
    }

    private static boolean stale(Throwable failure) {
        return failure instanceof ControlPlaneException exception
                && exception.code() == ControlPlaneException.Code.STALE_GENERATION;
    }
}
