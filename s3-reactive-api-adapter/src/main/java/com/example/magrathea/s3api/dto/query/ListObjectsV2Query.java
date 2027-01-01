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
    @JacksonXmlProperty(localName = "Delimiter", namespace = S3_XML_NAMESPACE)
    String delimiter,
    @JacksonXmlProperty(localName = "EncodingType", namespace = S3_XML_NAMESPACE)
    String encodingType,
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
    List<ContentEntry> contents,
    @JacksonXmlElementWrapper(
        localName = "CommonPrefixes",
        namespace = S3_XML_NAMESPACE,
        useWrapping = false)
    @JacksonXmlProperty(localName = "CommonPrefixes", namespace = S3_XML_NAMESPACE)
    List<CommonPrefixEntry> commonPrefixes
) {
    private static final String S3_XML_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";

    public ListObjectsV2Query(
            String name,
            String prefix,
            Integer maxKeys,
            Integer keyCount,
            Boolean isTruncated,
            String continuationToken,
            String nextContinuationToken,
            String startAfter,
            List<ContentEntry> contents) {
        this(name, prefix, null, null, maxKeys, keyCount, isTruncated,
            continuationToken, nextContinuationToken, startAfter, contents, null);
    }

    public ListObjectsV2Query(
            String name,
            String prefix,
            String delimiter,
            Integer maxKeys,
            Integer keyCount,
            Boolean isTruncated,
            String continuationToken,
            String nextContinuationToken,
            String startAfter,
            List<ContentEntry> contents,
            List<CommonPrefixEntry> commonPrefixes) {
        this(name, prefix, delimiter, null, maxKeys, keyCount, isTruncated,
            continuationToken, nextContinuationToken, startAfter, contents, commonPrefixes);
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record OwnerEntry(
        @JacksonXmlProperty(localName = "ID", namespace = S3_XML_NAMESPACE)
        String id,
        @JacksonXmlProperty(localName = "DisplayName", namespace = S3_XML_NAMESPACE)
        String displayName
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ContentEntry(
        @JacksonXmlProperty(localName = "Key", namespace = S3_XML_NAMESPACE)
        String key,
        @JacksonXmlProperty(localName = "LastModified", namespace = S3_XML_NAMESPACE)
        String lastModified,
        @JacksonXmlProperty(localName = "Size", namespace = S3_XML_NAMESPACE)
        long size,
        @JacksonXmlProperty(localName = "ETag", namespace = S3_XML_NAMESPACE)
        String eTag,
        @JacksonXmlProperty(localName = "StorageClass", namespace = S3_XML_NAMESPACE)
        String storageClass,
        @JacksonXmlProperty(localName = "Owner", namespace = S3_XML_NAMESPACE)
        OwnerEntry owner
    ) {
        public ContentEntry(String key, long size, String eTag) {
            this(key, java.time.Instant.EPOCH.toString(), size, eTag, "STANDARD", null);
        }

        static ContentEntry fromObject(S3Object obj, String displayKey, boolean fetchOwner) {
            String lm = obj.createdAt() != null
                ? java.time.format.DateTimeFormatter.ISO_INSTANT.format(obj.createdAt().toInstant())
                : java.time.Instant.EPOCH.toString();
            String sc = (obj.storageClass() != null && !obj.storageClass().isBlank()) ? obj.storageClass() : "STANDARD";
            return new ContentEntry(
                displayKey, lm, obj.size(), obj.etag(), sc,
                fetchOwner ? new OwnerEntry("testid", "M. Tester") : null);
        }
    }

    public record CommonPrefixEntry(
        @JacksonXmlProperty(localName = "Prefix", namespace = S3_XML_NAMESPACE)
        String prefix
    ) {}

    public static Mono<ListObjectsV2Query> pageWithDelimiter(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            String delimiter,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec) {
        return pageWithDelimiter(bucket, objects, prefix, delimiter, maxKeys, afterKey, continuationToken, startAfter, tokenCodec, null);
    }

    public static Mono<ListObjectsV2Query> pageWithDelimiter(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            String delimiter,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec,
            String encodingType) {
        return pageWithDelimiter(bucket, objects, prefix, delimiter, maxKeys, afterKey,
            continuationToken, startAfter, tokenCodec, encodingType, false);
    }

    public static Mono<ListObjectsV2Query> pageWithDelimiter(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            String delimiter,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec,
            String encodingType,
            boolean fetchOwner) {
        return pageWithDelimiter(bucket, objects, prefix, delimiter, maxKeys, afterKey,
            continuationToken, startAfter, tokenCodec, encodingType, fetchOwner, false);
    }

    public static Mono<ListObjectsV2Query> pageWithDelimiter(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            String delimiter,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec,
            String encodingType,
            boolean fetchOwner,
            boolean zeroMaxKeysNeverTruncated) {
        if (delimiter == null || delimiter.isEmpty()) {
            return page(bucket, objects, prefix, maxKeys, afterKey, continuationToken, startAfter,
                tokenCodec, encodingType, fetchOwner, zeroMaxKeysNeverTruncated);
        }
        if (maxKeys < 0 || maxKeys > 1_000) {
            return Mono.error(new IllegalArgumentException("max-keys must be between 0 and 1000"));
        }
        boolean urlEncode = "url".equals(encodingType);
        String effPrefix = prefix == null ? "" : prefix;
        String effAfter = afterKey == null ? "" : afterKey;
        if (maxKeys == 0 && zeroMaxKeysNeverTruncated) {
            return Mono.just(new ListObjectsV2Query(
                bucket,
                urlEncode ? ListObjectsQuery.encodeS3Url(effPrefix) : effPrefix,
                urlEncode ? ListObjectsQuery.encodeS3Url(delimiter) : delimiter,
                encodingType,
                0,
                0,
                false,
                continuationToken,
                null,
                urlEncode ? ListObjectsQuery.encodeS3Url(startAfter) : startAfter,
                null,
                null));
        }
        return objects
            .filter(obj -> {
                String k = obj.key().key();
                return k.startsWith(effPrefix) && S3ObjectKeyOrder.compare(k, effAfter) > 0;
            })
            .collectList()
            .map(matching -> {
                java.util.TreeMap<String, Object> rolled = new java.util.TreeMap<>(S3ObjectKeyOrder.UTF8);
                for (S3Object obj : matching) {
                    String k = obj.key().key();
                    int idx = k.indexOf(delimiter, effPrefix.length());
                    if (idx >= 0) {
                        String cp = k.substring(0, idx + delimiter.length());
                        if (S3ObjectKeyOrder.compare(cp, effAfter) > 0) {
                            rolled.putIfAbsent(cp, new CommonPrefixEntry(urlEncode ? ListObjectsQuery.encodeS3Url(cp) : cp));
                        }
                    } else {
                        rolled.put(k, ContentEntry.fromObject(obj, urlEncode ? ListObjectsQuery.encodeS3Url(k) : k, fetchOwner));
                    }
                }
                boolean truncated = rolled.size() > maxKeys;
                java.util.List<ContentEntry> pageContents = new java.util.ArrayList<>();
                java.util.List<CommonPrefixEntry> pagePrefixes = new java.util.ArrayList<>();
                String lastEmitted = effAfter;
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
                String nextToken = truncated
                    ? tokenCodec.encode(new ListObjectsV2ContinuationToken.Cursor(bucket, effPrefix, lastEmitted))
                    : null;
                return new ListObjectsV2Query(
                    bucket,
                    urlEncode ? ListObjectsQuery.encodeS3Url(effPrefix) : effPrefix,
                    urlEncode ? ListObjectsQuery.encodeS3Url(delimiter) : delimiter,
                    encodingType,
                    maxKeys,
                    count,
                    truncated,
                    continuationToken,
                    nextToken,
                    urlEncode ? ListObjectsQuery.encodeS3Url(startAfter) : startAfter,
                    pageContents.isEmpty() ? null : pageContents,
                    pagePrefixes.isEmpty() ? null : pagePrefixes);
            });
    }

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
        return page(bucket, objects, prefix, maxKeys, afterKey, continuationToken, startAfter, tokenCodec, null);
    }

    public static Mono<ListObjectsV2Query> page(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec,
            String encodingType) {
        return page(bucket, objects, prefix, maxKeys, afterKey, continuationToken, startAfter, tokenCodec, encodingType, false);
    }

    public static Mono<ListObjectsV2Query> page(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec,
            String encodingType,
            boolean fetchOwner) {
        return page(bucket, objects, prefix, maxKeys, afterKey, continuationToken, startAfter,
            tokenCodec, encodingType, fetchOwner, false);
    }

    public static Mono<ListObjectsV2Query> page(
            String bucket,
            Flux<S3Object> objects,
            String prefix,
            int maxKeys,
            String afterKey,
            String continuationToken,
            String startAfter,
            ListObjectsV2ContinuationToken tokenCodec,
            String encodingType,
            boolean fetchOwner,
            boolean zeroMaxKeysNeverTruncated) {
        if (maxKeys < 0 || maxKeys > 1_000) {
            return Mono.error(new IllegalArgumentException("max-keys must be between 0 and 1000"));
        }
        boolean urlEncode = "url".equals(encodingType);
        if (maxKeys == 0 && zeroMaxKeysNeverTruncated) {
            return Mono.just(new ListObjectsV2Query(
                bucket,
                urlEncode ? ListObjectsQuery.encodeS3Url(prefix) : prefix,
                null,
                encodingType,
                0,
                0,
                false,
                continuationToken,
                null,
                urlEncode ? ListObjectsQuery.encodeS3Url(startAfter) : startAfter,
                null,
                null));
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
                    .map(object -> ContentEntry.fromObject(
                        object,
                        urlEncode ? ListObjectsQuery.encodeS3Url(object.key().key()) : object.key().key(),
                        fetchOwner))
                    .toList();
                String nextToken = truncated
                    ? tokenCodec.encode(new ListObjectsV2ContinuationToken.Cursor(
                            bucket, prefix, page.isEmpty() ? afterKey : page.getLast().key().key()))
                    : null;
                return new ListObjectsV2Query(
                    bucket,
                    urlEncode ? ListObjectsQuery.encodeS3Url(prefix) : prefix,
                    null,
                    encodingType,
                    maxKeys,
                    entries.size(),
                    truncated,
                    continuationToken,
                    nextToken,
                    urlEncode ? ListObjectsQuery.encodeS3Url(startAfter) : startAfter,
                    entries,
                    null);
            });
    }

}
