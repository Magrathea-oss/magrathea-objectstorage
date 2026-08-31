package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

/** Stores multipart part payloads through the normal quorum-durable cluster object path. */
public final class ClusterS3MultipartPartStore extends S3MultipartPartStore {

    private final ReactiveObjectService objectService;

    public ClusterS3MultipartPartStore(ReactiveObjectService objectService) {
        this.objectService = objectService;
    }

    @Override
    public Mono<StoredPart> savePart(MultipartUpload upload, PartNumber partNumber,
                                     Flux<DataBuffer> content) {
        ObjectKey key = S3InternalObjectKeys.multipartPart(upload, partNumber);
        return objectService.saveObjectWithContent(key, "STANDARD",
                        ObjectChecksum.of(Set.of()), null,
                        "application/octet-stream", 0L, Map.of(), content)
                .map(result -> stored(result.aggregate()));
    }

    @Override
    public Flux<DataBuffer> readPart(MultipartUpload upload, PartNumber partNumber) {
        return objectService.getContent(S3InternalObjectKeys.multipartPart(upload, partNumber));
    }

    @Override
    public Mono<Void> deleteUpload(MultipartUpload upload) {
        return Flux.fromIterable(upload.parts())
                .concatMap(part -> deletePart(upload, part.partNumber()))
                .then();
    }

    @Override
    public Mono<CleanupPage> cleanupUploadPage(
            com.example.magrathea.objectstore.domain.valueobject.UploadId uploadId,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        return Mono.error(new UnsupportedOperationException(
                "cluster multipart cleanup requires consensus authority"));
    }

    @Override
    public Mono<Integer> reclaimExpired(Instant cutoff) {
        // Consensus owns session expiry. A cluster-wide lifecycle worker can safely
        // reclaim terminal sessions without racing one node-local filesystem scan.
        return Mono.just(0);
    }

    @Override
    public void reset() {
        // Cluster state is intentionally not removed by an adapter-local test reset.
    }

    private Mono<Void> deletePart(MultipartUpload upload, PartNumber partNumber) {
        ObjectKey key = S3InternalObjectKeys.multipartPart(upload, partNumber);
        return objectService.findByBucketAndKey(key)
                .flatMap(objectService::deleteObject)
                .then()
                .onErrorResume(ignored -> Mono.empty());
    }

    private static StoredPart stored(S3Object object) {
        if (object.etag() == null || object.etag().isBlank()) {
            throw new IllegalStateException("cluster multipart part did not return an ETag");
        }
        return new StoredPart(object.etag(), object.size());
    }
}
