package com.example.magrathea.objectstore.domain.valueobject;

import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Pure domain value object representing one durable version entry in an S3 object's
 * version history — either an immutable object version or a delete marker.
 *
 * <p>Pure domain: zero Spring, Reactor, or infrastructure imports.</p>
 */
public record ObjectVersionEntry(
    ObjectKey key,
    String versionId,
    boolean deleteMarker,
    boolean latest,
    String etag,
    long size,
    String storageClass,
    ZonedDateTime lastModified,
    Map<String, String> userMetadata,
    Map<String, String> objectTags
) {
    public ObjectVersionEntry {
        Objects.requireNonNull(key, "key must not be null");
        Objects.requireNonNull(versionId, "versionId must not be null");
        if (versionId.isBlank()) {
            throw new IllegalArgumentException("versionId must not be blank");
        }
        Objects.requireNonNull(lastModified, "lastModified must not be null");
        if (size < 0) {
            throw new IllegalArgumentException("size must not be negative");
        }
        storageClass = (storageClass == null || storageClass.isBlank()) ? "STANDARD" : storageClass;
        userMetadata = userMetadata == null
            ? Map.of()
            : Collections.unmodifiableMap(new LinkedHashMap<>(userMetadata));
        objectTags = objectTags == null
            ? Map.of()
            : Collections.unmodifiableMap(new LinkedHashMap<>(objectTags));
    }

    public static ObjectVersionEntry objectVersion(
            ObjectKey key,
            String versionId,
            boolean latest,
            String etag,
            long size,
            String storageClass,
            ZonedDateTime lastModified,
            Map<String, String> userMetadata,
            Map<String, String> objectTags) {
        return new ObjectVersionEntry(
            key,
            versionId,
            false,
            latest,
            etag == null ? "\"\"" : etag,
            size,
            storageClass,
            lastModified,
            userMetadata,
            objectTags);
    }

    public static ObjectVersionEntry deleteMarker(
            ObjectKey key,
            String versionId,
            boolean latest,
            ZonedDateTime lastModified) {
        return new ObjectVersionEntry(
            key,
            versionId,
            true,
            latest,
            null,
            0L,
            "STANDARD",
            lastModified,
            Map.of(),
            Map.of());
    }

    public ObjectVersionEntry withLatest(boolean latest) {
        return new ObjectVersionEntry(
            key, versionId, deleteMarker, latest, etag, size,
            storageClass, lastModified, userMetadata, objectTags);
    }

    public ObjectVersionEntry withObjectTags(Map<String, String> tags) {
        return new ObjectVersionEntry(
            key, versionId, deleteMarker, latest, etag, size,
            storageClass, lastModified, userMetadata, tags);
    }
}
