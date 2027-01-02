package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.TreeMap;

/**
 * Response for GET /{bucket} (ListObjects v1).
 * Uses bounded cursor pagination over {@code prefix}, {@code marker}, {@code delimiter},
 * {@code encoding-type}, and {@code max-keys}.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ListBucketResult", namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record ListObjectsQuery(
    @JacksonXmlProperty(localName = "Bucket", namespace = S3_XML_NAMESPACE)
    String bucket,
    @JacksonXmlProperty(localName = "Name", namespace = S3_XML_NAMESPACE)
    String name,
    @JacksonXmlProperty(localName = "Prefix", namespace = S3_XML_NAMESPACE)
    String prefix,
    @JacksonXmlProperty(localName = "Marker", namespace = S3_XML_NAMESPACE)
    String marker,
    @JacksonXmlProperty(localName = "NextMarker", namespace = S3_XML_NAMESPACE)
    String nextMarker,
    @JacksonXmlProperty(localName = "Delimiter", namespace = S3_XML_NAMESPACE)
    String delimiter,
    @JacksonXmlProperty(localName = "EncodingType", namespace = S3_XML_NAMESPACE)
    String encodingType,
    @JacksonXmlProperty(localName = "MaxKeys", namespace = S3_XML_NAMESPACE)
    Integer maxKeys,
    @JacksonXmlProperty(localName = "IsTruncated", namespace = S3_XML_NAMESPACE)
    Boolean isTruncated,
    @JacksonXmlElementWrapper(localName = "Contents", namespace = S3_XML_NAMESPACE, useWrapping = false)
    @JacksonXmlProperty(localName = "Contents", namespace = S3_XML_NAMESPACE)
    List<ContentEntry> contents,
    @JacksonXmlElementWrapper(localName = "CommonPrefixes", namespace = S3_XML_NAMESPACE, useWrapping = false)
    @JacksonXmlProperty(localName = "CommonPrefixes", namespace = S3_XML_NAMESPACE)
    List<CommonPrefixEntry> commonPrefixes
) {
    private static final String S3_XML_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";

    public ListObjectsQuery(String bucket, List<ContentEntry> contents) {
        this(bucket, bucket, null, null, null, null, null, null, false, contents, null);
    }

    public ListObjectsQuery(
            String bucket,
            String name,
            String prefix,
            String marker,
            String nextMarker,
            Integer maxKeys,
            Boolean isTruncated,
            List<ContentEntry> contents) {
        this(bucket, name, prefix, marker, nextMarker, null, null, maxKeys, isTruncated, contents, null);
    }

    public record OwnerEntry(
        @JacksonXmlProperty(localName = "ID", namespace = S3_XML_NAMESPACE)
        String id,
        @JacksonXmlProperty(localName = "DisplayName", namespace = S3_XML_NAMESPACE)
        String displayName
    ) {}

    public record ContentEntry(
        @JacksonXmlProperty(localName = "Key", namespace = S3_XML_NAMESPACE)
        String key,
        @JacksonXmlProperty(localName = "LastModified", namespace = S3_XML_NAMESPACE)
        String lastModified,
        @JacksonXmlProperty(localName = "ContentType", namespace = S3_XML_NAMESPACE)
        String contentType,
        @JacksonXmlProperty(localName = "Size", namespace = S3_XML_NAMESPACE)
        long size,
        @JacksonXmlProperty(localName = "ETag", namespace = S3_XML_NAMESPACE)
        String eTag,
        @JacksonXmlProperty(localName = "StorageClass", namespace = S3_XML_NAMESPACE)
        String storageClass,
        @JacksonXmlProperty(localName = "Owner", namespace = S3_XML_NAMESPACE)
        OwnerEntry owner
    ) {
        public ContentEntry(String key, String contentType, long size, String eTag) {
            this(key, java.time.Instant.EPOCH.toString(), contentType, size, eTag, "STANDARD",
                new OwnerEntry("testid", "M. Tester"));
        }

        static ContentEntry fromObject(S3Object o, String displayKey) {
            String lm = o.createdAt() != null
                ? java.time.format.DateTimeFormatter.ISO_INSTANT.format(o.createdAt().toInstant())
                : java.time.Instant.EPOCH.toString();
            String sc = (o.storageClass() != null && !o.storageClass().isBlank()) ? o.storageClass() : "STANDARD";
            String etag = o.etag() != null && !o.etag().isBlank() ? o.etag() : "\"\"";
            return new ContentEntry(displayKey, lm, null, o.size(), etag, sc, new OwnerEntry("testid", "M. Tester"));
        }
    }

    public record CommonPrefixEntry(
        @JacksonXmlProperty(localName = "Prefix", namespace = S3_XML_NAMESPACE)
        String prefix
    ) {}

    static String encodeS3Url(String value) {
        if (value == null) {
            return null;
        }
        StringBuilder sb = new StringBuilder(value.length());
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        for (byte b : bytes) {
            int c = b & 0xFF;
            if ((c >= 'A' && c <= 'Z')
                || (c >= 'a' && c <= 'z')
                || (c >= '0' && c <= '9')
                || c == '-' || c == '_' || c == '.' || c == '~' || c == '/') {
                sb.append((char) c);
            } else {
                sb.append('%');
                sb.append(Character.toUpperCase(Character.forDigit((c >> 4) & 0xF, 16)));
                sb.append(Character.toUpperCase(Character.forDigit(c & 0xF, 16)));
            }
        }
        return sb.toString();
    }

    private static String maybeEncode(String value, boolean urlEncode) {
        return urlEncode ? encodeS3Url(value) : value;
    }

    private static String maybeEncodePrefix(String value, boolean urlEncode) {
        if (!urlEncode || value == null || value.isEmpty()) {
            return value;
        }
        if (value.isBlank()) {
            return value;
        }
        return encodeS3Url(value);
    }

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
        return page(bucket, candidatesStream, prefix, marker, maxKeys, null);
    }

    public static Mono<ListObjectsQuery> page(
            String bucket,
            Flux<S3Object> candidatesStream,
            String prefix,
            String marker,
            int maxKeys,
            String encodingType) {
        if (maxKeys < 0 || maxKeys > 1_000) {
            return Mono.error(new IllegalArgumentException("max-keys must be between 0 and 1000"));
        }
        boolean urlEncode = "url".equals(encodingType);
        String effectivePrefix = prefix == null ? "" : prefix;
        String effectiveMarker = marker == null ? "" : marker;
        if (maxKeys == 0) {
            return Mono.just(new ListObjectsQuery(
                bucket, bucket,
                maybeEncodePrefix(effectivePrefix, urlEncode),
                maybeEncode(effectiveMarker, urlEncode),
                null, null, encodingType, 0, false, List.of(), null));
        }

        Comparator<S3Object> byKey = Comparator.comparing(
            object -> com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor
                .decodeBlankKey(object.key().key()),
            S3ObjectKeyOrder.UTF8);
        int candidateLimit = maxKeys + 1;
        return candidatesStream
            .collect(
                () -> new PriorityQueue<>(candidateLimit, byKey.reversed()),
                (heap, object) -> {
                    String key = com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor
                        .decodeBlankKey(object.key().key());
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
                    .map(o -> ContentEntry.fromObject(o, maybeEncode(
                        com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor
                            .decodeBlankKey(o.key().key()),
                        urlEncode)))
                    .toList();
                String nextMarker = truncated && !page.isEmpty()
                    ? maybeEncode(
                        com.example.magrathea.s3api.adapter.web.headers.S3RequestExtractor
                            .decodeBlankKey(page.getLast().key().key()),
                        urlEncode)
                    : null;
                return new ListObjectsQuery(
                    bucket,
                    bucket,
                    maybeEncodePrefix(effectivePrefix, urlEncode),
                    maybeEncode(effectiveMarker, urlEncode),
                    nextMarker,
                    null,
                    encodingType,
                    maxKeys,
                    truncated,
                    entries,
                    null);
            });
    }

    public static Mono<ListObjectsQuery> pageWithDelimiter(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            String delimiter,
            String marker,
            int maxKeys,
            String encodingType) {
        if (delimiter == null || delimiter.isEmpty()) {
            return page(bucket, objects, prefix, marker, maxKeys, encodingType);
        }
        if (maxKeys < 0 || maxKeys > 1_000) {
            return Mono.error(new IllegalArgumentException("max-keys must be between 0 and 1000"));
        }
        boolean urlEncode = "url".equals(encodingType);
        String effPrefix = prefix == null ? "" : prefix;
        String effMarker = marker == null ? "" : marker;
        if (maxKeys == 0) {
            return Mono.just(new ListObjectsQuery(
                bucket, bucket,
                maybeEncodePrefix(effPrefix, urlEncode),
                maybeEncode(effMarker, urlEncode),
                null,
                maybeEncode(delimiter, urlEncode),
                encodingType,
                0, false, null, null));
        }

        return objects
            .filter(obj -> {
                String k = obj.key().key();
                return k.startsWith(effPrefix) && S3ObjectKeyOrder.compare(k, effMarker) > 0;
            })
            .collectList()
            .map(matching -> {
                TreeMap<String, Object> rolled = new TreeMap<>(S3ObjectKeyOrder.UTF8);
                for (S3Object obj : matching) {
                    String k = obj.key().key();
                    int idx = k.indexOf(delimiter, effPrefix.length());
                    if (idx >= 0) {
                        String cp = k.substring(0, idx + delimiter.length());
                        if (S3ObjectKeyOrder.compare(cp, effMarker) > 0) {
                            rolled.putIfAbsent(cp, new CommonPrefixEntry(maybeEncode(cp, urlEncode)));
                        }
                    } else {
                        rolled.put(k, ContentEntry.fromObject(obj, maybeEncode(k, urlEncode)));
                    }
                }
                boolean truncated = rolled.size() > maxKeys;
                List<ContentEntry> pageContents = new ArrayList<>();
                List<CommonPrefixEntry> pagePrefixes = new ArrayList<>();
                String lastEmitted = null;
                int count = 0;
                for (var entry : rolled.entrySet()) {
                    if (count >= maxKeys) break;
                    lastEmitted = entry.getKey();
                    if (entry.getValue() instanceof ContentEntry ce) {
                        pageContents.add(ce);
                    } else if (entry.getValue() instanceof CommonPrefixEntry cpe) {
                        pagePrefixes.add(cpe);
                    }
                    count++;
                }
                String nextMarker = truncated && lastEmitted != null
                    ? maybeEncode(lastEmitted, urlEncode)
                    : null;
                return new ListObjectsQuery(
                    bucket,
                    bucket,
                    maybeEncodePrefix(effPrefix, urlEncode),
                    maybeEncode(effMarker, urlEncode),
                    nextMarker,
                    maybeEncode(delimiter, urlEncode),
                    encodingType,
                    maxKeys,
                    truncated,
                    pageContents.isEmpty() ? null : pageContents,
                    pagePrefixes.isEmpty() ? null : pagePrefixes);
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
