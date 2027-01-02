package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Response for GET /{bucket}?versions (ListObjectVersions).
 * Serializes canonical AWS S3 ListVersionsResult XML containing both {@code <Version>}
 * entries, {@code <DeleteMarker>} entries, and bounded cursor markers.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ListVersionsResult")
public record ListVersionsQuery(
    @JacksonXmlProperty(localName = "Name")
    String name,
    @JacksonXmlProperty(localName = "Prefix")
    String prefix,
    @JacksonXmlProperty(localName = "KeyMarker")
    String keyMarker,
    @JacksonXmlProperty(localName = "VersionIdMarker")
    String versionIdMarker,
    @JacksonXmlProperty(localName = "NextKeyMarker")
    String nextKeyMarker,
    @JacksonXmlProperty(localName = "NextVersionIdMarker")
    String nextVersionIdMarker,
    @JacksonXmlProperty(localName = "MaxKeys")
    Integer maxKeys,
    @JacksonXmlProperty(localName = "IsTruncated")
    boolean isTruncated,
    @JacksonXmlElementWrapper(useWrapping = false)
    @JacksonXmlProperty(localName = "Version")
    List<VersionEntry> versions,
    @JacksonXmlElementWrapper(useWrapping = false)
    @JacksonXmlProperty(localName = "DeleteMarker")
    List<DeleteMarkerEntry> deleteMarkers
) {
    public ListVersionsQuery(
            String name,
            String prefix,
            boolean isTruncated,
            List<VersionEntry> versions,
            List<DeleteMarkerEntry> deleteMarkers) {
        this(name, prefix, null, null, null, null, null, isTruncated, versions, deleteMarkers);
    }

    public record OwnerEntry(
        @JacksonXmlProperty(localName = "ID")
        String id,
        @JacksonXmlProperty(localName = "DisplayName")
        String displayName
    ) {}

    public record VersionEntry(
        @JacksonXmlProperty(localName = "Key")
        String key,
        @JacksonXmlProperty(localName = "VersionId")
        String versionId,
        @JacksonXmlProperty(localName = "IsLatest")
        boolean isLatest,
        @JacksonXmlProperty(localName = "LastModified")
        String lastModified,
        @JacksonXmlProperty(localName = "ETag")
        String eTag,
        @JacksonXmlProperty(localName = "Size")
        long size,
        @JacksonXmlProperty(localName = "StorageClass")
        String storageClass,
        @JacksonXmlProperty(localName = "Owner")
        OwnerEntry owner
    ) {
        public VersionEntry(
                String key, String versionId, boolean isLatest, String lastModified,
                String eTag, long size, String storageClass) {
            this(key, versionId, isLatest, lastModified, eTag, size, storageClass, null);
        }
    }

    public record DeleteMarkerEntry(
        @JacksonXmlProperty(localName = "Key")
        String key,
        @JacksonXmlProperty(localName = "VersionId")
        String versionId,
        @JacksonXmlProperty(localName = "IsLatest")
        boolean isLatest,
        @JacksonXmlProperty(localName = "LastModified")
        String lastModified,
        @JacksonXmlProperty(localName = "Owner")
        OwnerEntry owner
    ) {
        public DeleteMarkerEntry(String key, String versionId, boolean isLatest, String lastModified) {
            this(key, versionId, isLatest, lastModified, null);
        }
    }

    /**
     * Builds one bounded cursor-paginated {@link ListVersionsQuery} from a repository
     * {@link S3ObjectVersionPage}.
     */
    public static ListVersionsQuery fromPage(
            String bucket,
            String prefix,
            String keyMarker,
            String versionIdMarker,
            int maxKeys,
            S3ObjectVersionPage page) {
        return fromPage(bucket, prefix, keyMarker, versionIdMarker, maxKeys, page, null);
    }

    public static ListVersionsQuery fromPage(
            String bucket,
            String prefix,
            String keyMarker,
            String versionIdMarker,
            int maxKeys,
            S3ObjectVersionPage page,
            OwnerEntry owner) {
        List<VersionEntry> versions = new ArrayList<>();
        List<DeleteMarkerEntry> deleteMarkers = new ArrayList<>();
        for (ObjectVersionEntry entry : page.entries()) {
            String lastModified = entry.lastModified() != null
                ? entry.lastModified().toInstant().toString()
                : Instant.now().toString();
            String displayKey = com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor
                .decodeBlankKey(entry.key().key());
            if (entry.deleteMarker()) {
                deleteMarkers.add(new DeleteMarkerEntry(
                    displayKey,
                    entry.versionId(),
                    entry.latest(),
                    lastModified,
                    owner));
            } else {
                versions.add(new VersionEntry(
                    displayKey,
                    entry.versionId(),
                    entry.latest(),
                    lastModified,
                    entry.etag() != null ? entry.etag() : "\"\"",
                    entry.size(),
                    entry.storageClass() != null ? entry.storageClass() : "STANDARD",
                    owner));
            }
        }
        return new ListVersionsQuery(
            bucket,
            prefix == null ? "" : prefix,
            keyMarker == null || keyMarker.isEmpty() ? "" : keyMarker,
            versionIdMarker == null || versionIdMarker.isEmpty() ? null : versionIdMarker,
            page.truncated() ? page.nextKeyMarker() : null,
            page.truncated() ? page.nextVersionIdMarker() : null,
            maxKeys,
            page.truncated(),
            List.copyOf(versions),
            List.copyOf(deleteMarkers));
    }

    /**
     * Builds ListVersionsResult reactively from durable {@link ObjectVersionEntry} records,
     * splitting object versions into {@code <Version>} and delete markers into {@code <DeleteMarker>}.
     */
    public static Mono<ListVersionsQuery> fromEntries(
            String bucket, String prefix, Flux<ObjectVersionEntry> entries) {
        return entries.collectList().map(list ->
            fromPage(bucket, prefix, "", "", 1_000,
                new S3ObjectVersionPage(list, false, null, null)));
    }

    /**
     * Legacy overload from Flux<S3Object>.
     */
    public static Mono<ListVersionsQuery> from(String bucket, Flux<S3Object> objects) {
        return objects
            .map(o -> new VersionEntry(
                o.key().key(),
                "null",
                true,
                o.createdAt() != null ? o.createdAt().toInstant().toString() : Instant.now().toString(),
                o.etag() != null ? o.etag() : "\"\"",
                o.size(),
                o.storageClass() != null ? o.storageClass() : "STANDARD"
            ))
            .collectList()
            .map(list -> new ListVersionsQuery(bucket, "", false, list, List.of()));
    }

    /**
     * Legacy overload from List<S3Object>.
     */
    public static ListVersionsQuery from(String bucket, List<S3Object> objects) {
        List<VersionEntry> entries = objects.stream()
            .map(o -> new VersionEntry(
                o.key().key(),
                "null",
                true,
                o.createdAt() != null ? o.createdAt().toInstant().toString() : Instant.now().toString(),
                o.etag() != null ? o.etag() : "\"\"",
                o.size(),
                o.storageClass() != null ? o.storageClass() : "STANDARD"
            ))
            .toList();
        return new ListVersionsQuery(bucket, "", false, entries, List.of());
    }
}
