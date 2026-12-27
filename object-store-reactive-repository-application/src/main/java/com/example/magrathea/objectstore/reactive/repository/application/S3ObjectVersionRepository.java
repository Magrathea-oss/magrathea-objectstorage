package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.DeleteObjectVersionOutcome;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Optional reactive repository port providing durable multi-version object history,
 * delete markers, version-specific reads, and version-specific tagging.
 */
public interface S3ObjectVersionRepository {

    record VersionedWriteResult(S3Object object, String versionId) {}

    /**
     * Persists a new object upload, recording a durable version entry when bucket
     * versioning is enabled or when the key already has version history (suspended bucket).
     * When unversioned and without prior history, returns {@code versionId == null}.
     */
    Mono<VersionedWriteResult> saveVersionedWithContent(
        S3Object object,
        Flux<DataBuffer> content,
        String storageClass,
        ConditionalWritePrecondition precondition,
        boolean bucketVersioningEnabled);

    /**
     * Completes a multipart upload via zero-copy manifest stitching when supported by the
     * target storage policy, falling back lazily to {@code fallbackStreamSupplier} when
     * whole-stream transformation (such as erasure coding, compression, or encryption) is required.
     */
    default Mono<VersionedWriteResult> stitchMultipartWithFallback(
            S3Object object,
            List<StitchedMultipartPart> parts,
            Supplier<Flux<DataBuffer>> fallbackStreamSupplier,
            String storageClass,
            boolean bucketVersioningEnabled) {
        return saveVersionedWithContent(
            object,
            fallbackStreamSupplier.get(),
            storageClass,
            ConditionalWritePrecondition.unconditional(),
            bucketVersioningEnabled);
    }

    /** Returns the latest version entry (object version or delete marker) for a key, if version history exists. */
    Mono<ObjectVersionEntry> findLatestVersionEntry(ObjectKey key);

    /** Returns a specific version entry (object version or delete marker) for a key. */
    Mono<ObjectVersionEntry> findVersion(ObjectKey key, String versionId);

    /** Prepares an integrity-verified streaming read for a specific non-delete-marker versionId. */
    Mono<Flux<DataBuffer>> prepareVersionContent(ObjectKey key, String versionId);

    /**
     * Inserts a Delete Marker for a versionless DELETE on a versioned (or previously versioned) key,
     * hiding the current key from ListObjects/ListObjectsV2 and unversioned GET/HEAD while
     * preserving historical versions.
     */
    Mono<DeleteObjectVersionOutcome> createDeleteMarker(ObjectKey key, boolean bucketVersioningEnabled);

    /**
     * Permanently deletes a specific object version or delete marker.
     * Deleting the latest entry promotes the next remaining non-delete-marker version to current.
     * Emits {@link NoSuchVersionException} if {@code versionId} does not exist.
     */
    Mono<DeleteObjectVersionOutcome> deleteVersion(ObjectKey key, String versionId);

    /**
     * Lists all version entries (object versions and delete markers) in the bucket matching {@code prefix},
     * ordered by key ascending and version recency descending (latest first).
     */
    Flux<ObjectVersionEntry> listVersions(String bucketName, String prefix);

    /** Returns the isolated tag map for a specific versionId, or errors with NoSuchVersion / DeleteMarkerMethodNotAllowed. */
    Mono<Map<String, String>> findVersionTags(ObjectKey key, String versionId);

    /** Replaces the isolated tag map for a specific versionId, returning that versionId. */
    Mono<String> updateVersionTags(ObjectKey key, String versionId, Map<String, String> tags);

    /** Returns true if the key currently has durable version history entries. */
    Mono<Boolean> hasVersionHistory(ObjectKey key);
}
