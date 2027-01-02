package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.fasterxml.jackson.annotation.JsonInclude;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;

/**
 * Response for GET / (ListBuckets).
 * Uses Jackson XML annotations for serialization via JacksonXmlEncoder.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ListAllMyBucketsResult")
public record ListAllMyBucketsResultQuery(
    @JacksonXmlProperty(localName = "Owner")
    OwnerEntry owner,
    @JacksonXmlElementWrapper(localName = "Buckets")
    @JacksonXmlProperty(localName = "Bucket")
    List<BucketEntry> buckets,
    @JacksonXmlProperty(localName = "ContinuationToken")
    String continuationToken,
    @JacksonXmlProperty(localName = "Prefix")
    String prefix,
    @JacksonXmlProperty(localName = "Summary")
    SummaryEntry summary
) {
    public ListAllMyBucketsResultQuery(OwnerEntry owner, List<BucketEntry> buckets) {
        this(owner, buckets, null, null, null);
    }

    public ListAllMyBucketsResultQuery(
            OwnerEntry owner, List<BucketEntry> buckets, String continuationToken, String prefix) {
        this(owner, buckets, continuationToken, prefix, null);
    }

    public ListAllMyBucketsResultQuery withSummary(SummaryEntry summaryEntry) {
        return new ListAllMyBucketsResultQuery(owner, buckets, continuationToken, prefix, summaryEntry);
    }

    public record SummaryEntry(
        @JacksonXmlProperty(localName = "QuotaMaxBytes")
        long quotaMaxBytes,
        @JacksonXmlProperty(localName = "QuotaMaxBuckets")
        long quotaMaxBuckets,
        @JacksonXmlProperty(localName = "QuotaMaxObjCount")
        long quotaMaxObjCount,
        @JacksonXmlProperty(localName = "QuotaMaxBytesPerBucket")
        long quotaMaxBytesPerBucket,
        @JacksonXmlProperty(localName = "QuotaMaxObjCountPerBucket")
        long quotaMaxObjCountPerBucket
    ) {
        public static SummaryEntry rgwDefaults() {
            return new SummaryEntry(-1L, 1000L, -1L, -1L, -1L);
        }
    }

    public record OwnerEntry(
        @JacksonXmlProperty(localName = "ID")
        String id,
        @JacksonXmlProperty(localName = "DisplayName")
        String displayName
    ) {
        public OwnerEntry(String id) {
            this(id, id);
        }
    }

    public record BucketEntry(
        @JacksonXmlProperty(localName = "Name")
        String name,
        @JacksonXmlProperty(localName = "CreationDate")
        String creationDate
    ) {}

    /**
     * Builds ListAllMyBucketsResult reactively from Flux<Bucket>.
     */
    public static Mono<ListAllMyBucketsResultQuery> from(Flux<Bucket> buckets) {
        return fromPage(buckets, null, null, null);
    }

    public static Mono<ListAllMyBucketsResultQuery> fromPage(
            Flux<Bucket> buckets, String prefix, Integer maxBuckets, String continuationToken) {
        return fromPage(buckets, prefix, maxBuckets, continuationToken, new OwnerEntry("testid", "M. Tester"));
    }

    public static Mono<ListAllMyBucketsResultQuery> fromPage(
            Flux<Bucket> buckets, String prefix, Integer maxBuckets, String continuationToken, OwnerEntry owner) {
        OwnerEntry effectiveOwner = owner != null ? owner : new OwnerEntry("testid", "M. Tester");
        return buckets
            .filter(b -> prefix == null || prefix.isEmpty() || b.name().startsWith(prefix))
            .collectList()
            .map(list -> {
                list.sort(Comparator.comparing(Bucket::name));
                List<Bucket> filtered = list;
                if (continuationToken != null && !continuationToken.isEmpty()) {
                    filtered = list.stream()
                        .filter(b -> b.name().compareTo(continuationToken) > 0)
                        .toList();
                }
                String nextToken = null;
                List<Bucket> page = filtered;
                if (maxBuckets != null && filtered.size() > maxBuckets) {
                    page = filtered.subList(0, maxBuckets);
                    nextToken = page.isEmpty() ? null : page.getLast().name();
                }
                List<BucketEntry> entries = page.stream()
                    .map(b -> new BucketEntry(b.name(), Instant.now().toString()))
                    .toList();
                return new ListAllMyBucketsResultQuery(
                    effectiveOwner,
                    entries,
                    nextToken,
                    (prefix != null && !prefix.isEmpty()) ? prefix : null
                );
            });
    }

    /**
     * Convenience overload from a List<Bucket> (non-reactive).
     */
    public static ListAllMyBucketsResultQuery from(List<Bucket> buckets) {
        List<BucketEntry> entries = buckets.stream()
            .map(b -> new BucketEntry(b.name(), Instant.now().toString()))
            .toList();
        return new ListAllMyBucketsResultQuery(
            new OwnerEntry("testid", "M. Tester"),
            entries
        );
    }
}
