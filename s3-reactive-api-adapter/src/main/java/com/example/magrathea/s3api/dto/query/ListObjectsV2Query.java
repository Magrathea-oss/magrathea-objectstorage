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

/** S3 ListObjectsV2 page response for GET /{bucket}?list-type=2. */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(
    localName = "ListBucketResult",
    namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record ListObjectsV2Query(
    @JacksonXmlProperty(localName = "Name", namespace = S3_XML_NAMESPACE)
    String name,
    @JacksonXmlProperty(localName = "Prefix", namespace = S3_XML_NAMESPACE)
    String prefix,
    @JacksonXmlProperty(localName = "MaxKeys", namespace = S3_XML_NAMESPACE)
    Integer maxKeys,
    @JacksonXmlProperty(localName = "KeyCount", namespace = S3_XML_NAMESPACE)
    Integer keyCount,
    @JacksonXmlProperty(localName = "IsTruncated", namespace = S3_XML_NAMESPACE)
    Boolean isTruncated,
    @JacksonXmlProperty(localName = "ContinuationToken", namespace = S3_XML_NAMESPACE)
    String continuationToken,
    @JacksonXmlProperty(localName = "NextContinuationToken", namespace = S3_XML_NAMESPACE)
    String nextContinuationToken,
    @JacksonXmlProperty(localName = "StartAfter", namespace = S3_XML_NAMESPACE)
    String startAfter,
    @JacksonXmlElementWrapper(
        localName = "Contents",
        namespace = S3_XML_NAMESPACE,
        useWrapping = false)
    @JacksonXmlProperty(localName = "Contents", namespace = S3_XML_NAMESPACE)
    List<ContentEntry> contents
) {
    private static final String S3_XML_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";

    public record ContentEntry(
        @JacksonXmlProperty(localName = "Key", namespace = S3_XML_NAMESPACE)
        String key,
        @JacksonXmlProperty(localName = "Size", namespace = S3_XML_NAMESPACE)
        long size,
        @JacksonXmlProperty(localName = "ETag", namespace = S3_XML_NAMESPACE)
        String eTag
    ) {}

    /**
     * Builds one lexicographically ordered page from repository-selected candidates.
     * The reverse-order heap retains at most maxKeys + 1 entries. The single-node
     * storage-engine adapter supplies an indexed prefix/cursor range; repositories using
     * the interface fallback may still sort a complete bucket, and cluster/runtime
     * resource certification remains a separate requirement.
     */
    public static Mono<ListObjectsV2Query> page(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec) {
        if (maxKeys < 0 || maxKeys > 1_000) {
            return Mono.error(new IllegalArgumentException("max-keys must be between 0 and 1000"));
        }

        Comparator<S3Object> byKey = Comparator.comparing(
            object -> object.key().key(), S3ObjectKeyOrder.UTF8);
        int candidateLimit = maxKeys + 1;
        return objects
            .collect(
                () -> new PriorityQueue<>(candidateLimit, byKey.reversed()),
                (candidates, object) -> {
                    String key = object.key().key();
                    if (!key.startsWith(prefix)
                            || S3ObjectKeyOrder.compare(key, afterKey) <= 0) {
                        return;
                    }
                    if (candidates.size() < candidateLimit) {
                        candidates.add(object);
                    } else if (byKey.compare(object, candidates.peek()) < 0) {
                        candidates.poll();
                        candidates.add(object);
                    }
                })
            .map(heap -> heap.stream().sorted(byKey).toList())
            .map(candidates -> {
                boolean truncated = candidates.size() > maxKeys;
                int pageSize = Math.min(candidates.size(), maxKeys);
                List<S3Object> page = candidates.subList(0, pageSize);
                List<ContentEntry> entries = page.stream()
                    .map(object -> new ContentEntry(object.key().key(), object.size(), object.etag()))
                    .toList();
                String nextToken = truncated
                    ? tokenCodec.encode(new ListObjectsV2ContinuationToken.Cursor(
                            bucket, prefix, page.isEmpty() ? afterKey : page.getLast().key().key()))
                    : null;
                return new ListObjectsV2Query(
                    bucket,
                    prefix,
                    maxKeys,
                    entries.size(),
                    truncated,
                    continuationToken,
                    nextToken,
                    startAfter,
                    entries);
            });
    }

}
