package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration;
import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;
import java.util.Optional;

/**
 * Response for GET /{bucket}?lifecycle, compatible with both GetBucketLifecycle and GetBucketLifecycleConfiguration.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "LifecycleConfiguration")
public record BucketLifecycleQuery(
    @JacksonXmlElementWrapper(localName = "Rule", useWrapping = false)
    @JacksonXmlProperty(localName = "Rule")
    List<RuleEntry> rules
) {
    public static BucketLifecycleQuery from(Optional<BucketLifecycleConfiguration> config) {
        var rules = config.map(c -> c.rules().stream()
            .map(r -> new RuleEntry(
                r.id(), r.status(), r.prefix(),
                r.prefix() != null ? new FilterEntry(r.prefix()) : null,
                r.expiration() != null ? new ExpirationEntry(
                    r.expiration().days(), r.expiration().date(), r.expiration().expiredObjectDeleteMarker()) : null,
                r.noncurrentVersionExpiration() != null
                    ? new NoncurrentVersionExpirationEntry(r.noncurrentVersionExpiration().noncurrentDays()) : null,
                r.abortIncompleteMultipartUpload() != null
                    ? new AbortIncompleteMultipartUploadEntry(r.abortIncompleteMultipartUpload().daysAfterInitiation()) : null,
                (r.transitions() != null && !r.transitions().isEmpty())
                    ? r.transitions().stream()
                        .map(t -> new TransitionEntry(t.days(), t.date(), t.storageClass()))
                        .toList()
                    : null))
            .toList()).orElse(List.of());
        return new BucketLifecycleQuery(rules);
    }


    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RuleEntry(
        @JacksonXmlProperty(localName = "ID")
        String id,
        @JacksonXmlProperty(localName = "Status")
        String status,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix,
        @JacksonXmlProperty(localName = "Filter")
        FilterEntry filter,
        @JacksonXmlProperty(localName = "Expiration")
        ExpirationEntry expiration,
        @JacksonXmlProperty(localName = "NoncurrentVersionExpiration")
        NoncurrentVersionExpirationEntry noncurrentVersionExpiration,
        @JacksonXmlProperty(localName = "AbortIncompleteMultipartUpload")
        AbortIncompleteMultipartUploadEntry abortIncompleteMultipartUpload,
        @JacksonXmlElementWrapper(localName = "Transition", useWrapping = false)
        @JacksonXmlProperty(localName = "Transition")
        List<TransitionEntry> transitions
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record TransitionEntry(
        @JacksonXmlProperty(localName = "Days")
        String days,
        @JacksonXmlProperty(localName = "Date")
        String date,
        @JacksonXmlProperty(localName = "StorageClass")
        String storageClass
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record FilterEntry(
        @JacksonXmlProperty(localName = "Prefix")
        String prefix
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ExpirationEntry(
        @JacksonXmlProperty(localName = "Days")
        String days,
        @JacksonXmlProperty(localName = "Date")
        String date,
        @JacksonXmlProperty(localName = "ExpiredObjectDeleteMarker")
        Boolean expiredObjectDeleteMarker
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record NoncurrentVersionExpirationEntry(
        @JacksonXmlProperty(localName = "NoncurrentDays")
        String noncurrentDays
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record AbortIncompleteMultipartUploadEntry(
        @JacksonXmlProperty(localName = "DaysAfterInitiation")
        String daysAfterInitiation
    ) {}
}
