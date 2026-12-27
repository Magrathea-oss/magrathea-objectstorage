package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

/**
 * Response for GET /{bucket} (ListObjects v1).
 * Uses bounded cursor pagination over {@code prefix}, {@code marker}, and {@code max-keys}.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ListBucketResult")
public record ListObjectsQuery(
    @JacksonXmlProperty(localName = "Bucket")
    String bucket,
    @JacksonXmlProperty(localName = "Name")
    String name,
    @JacksonXmlProperty(localName = "Prefix")
    String prefix,
    @JacksonXmlProperty(localName = "Marker")
    String marker,
    @JacksonXmlProperty(localName = "NextMarker")
    String nextMarker,
    @JacksonXmlProperty(localName = "MaxKeys")
    Integer maxKeys,
    @JacksonXmlProperty(localName = "IsTruncated")
    Boolean isTruncated,
    @JacksonXmlElementWrapper(useWrapping = false)
    @JacksonXmlProperty(localName = "Contents")
    List<ContentEntry> contents
) {
    public ListObjectsQuery(String bucket, List<ContentEntry> contents) {
        this(bucket, bucket, null, null, null, null, false, contents);
    }

    public record ContentEntry(
        @JacksonXmlProperty(localName = "Key")
        String key,
        @JacksonXmlProperty(localName = "ContentType")
        String contentType,
        @JacksonXmlProperty(localName = "Size")
        long size,
        @JacksonXmlProperty(localName = "ETag")
        String eTag
    ) {}

    /**
     * Builds one bounded lexicographically ordered ListObjects v1 page retaining at most
     * {@code maxKeys + 1} candidate objects in memory.
     */
    public static Mono<ListObjectsQuery> page(
            String bucket,
            Flux<S3Object> candidatesStream,
            String prefix,
            String marker,
            int maxKeys) {
        if (maxKeys < 0 || maxKeys > 1_000) {
            return Mono.error(new IllegalArgumentException("max-keys must be between 0 and 1000"));
        }
        String effectivePrefix = prefix == null ? "" : prefix;
        String effectiveMarker = marker == null ? "" : marker;
        if (maxKeys == 0) {
            return Mono.just(new ListObjectsQuery(
                bucket, bucket, effectivePrefix, effectiveMarker, null, 0, false, List.of()));
        }

        Comparator<S3Object> byKey = Comparator.comparing(
            object -> object.key().key(), S3ObjectKeyOrder.UTF8);
        int candidateLimit = maxKeys + 1;
        return candidatesStream
            .collect(
                () -> new PriorityQueue<>(candidateLimit, byKey.reversed()),
                (heap, object) -> {
                    String key = object.key().key();
                    if (!key.startsWith(effectivePrefix)
                            || S3ObjectKeyOrder.compare(key, effectiveMarker) <= 0) {
                        return;
                    }
                    if (heap.size() < candidateLimit) {
                        heap.add(object);
                    } else if (byKey.compare(object, heap.peek()) < 0) {
                        heap.poll();
                        heap.add(object);
                    }
                })
            .map(heap -> heap.stream().sorted(byKey).toList())
            .map(candidates -> {
                boolean truncated = candidates.size() > maxKeys;
                int pageSize = Math.min(candidates.size(), maxKeys);
                List<S3Object> page = candidates.subList(0, pageSize);
                List<ContentEntry> entries = page.stream()
                    .map(o -> new ContentEntry(
                        o.key().key(),
                        null,
                        o.size(),
                        o.etag() != null && !o.etag().isBlank() ? o.etag() : "\"\""))
                    .toList();
                String nextMarker = truncated && !page.isEmpty()
                    ? page.getLast().key().key()
                    : null;
                return new ListObjectsQuery(
                    bucket,
                    bucket,
                    effectivePrefix,
                    effectiveMarker,
                    nextMarker,
                    maxKeys,
                    truncated,
                    entries);
            });
    }

    /**
     * Legacy reactive helper from Flux<S3Object>.
     */
    public static Mono<ListObjectsQuery> from(String bucket, Flux<S3Object> objects) {
        return objects
            .map(o -> new ContentEntry(
                o.key().key(),
                null,
                o.size(),
                o.etag() != null && !o.etag().isBlank() ? o.etag() : "\"\""
            ))
            .collectList()
            .map(list -> new ListObjectsQuery(bucket, list));
    }

    /**
     * Convenience overload from a List<S3Object> (non-reactive).
     */
    public static ListObjectsQuery from(String bucket, List<S3Object> objects) {
        List<ContentEntry> entries = objects.stream()
            .map(o -> new ContentEntry(
                o.key().key(),
                null,
                o.size(),
                o.etag() != null && !o.etag().isBlank() ? o.etag() : "\"\""
            ))
            .toList();
        return new ListObjectsQuery(bucket, entries);
    }
}
