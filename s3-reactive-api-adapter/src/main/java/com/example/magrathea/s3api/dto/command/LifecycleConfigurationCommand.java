package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Command DTO for PutBucketLifecycleConfiguration XML body.
 */
@JacksonXmlRootElement(localName = "LifecycleConfiguration")
public record LifecycleConfigurationCommand(
    @JacksonXmlElementWrapper(localName = "Rule", useWrapping = false)
    @JacksonXmlProperty(localName = "Rule")
    List<Rule> rules
) {
    public record Rule(
        @JacksonXmlProperty(localName = "ID")
        String id,
        @JacksonXmlProperty(localName = "Status")
        String status,
        @JacksonXmlProperty(localName = "Filter")
        Filter filter,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix,
        @JacksonXmlProperty(localName = "Expiration")
        Expiration expiration,
        @JacksonXmlProperty(localName = "NoncurrentVersionExpiration")
        NoncurrentVersionExpiration noncurrentVersionExpiration,
        @JacksonXmlProperty(localName = "AbortIncompleteMultipartUpload")
        AbortIncompleteMultipartUpload abortIncompleteMultipartUpload,
        @JacksonXmlElementWrapper(localName = "Transition", useWrapping = false)
        @JacksonXmlProperty(localName = "Transition")
        List<Transition> transitions
    ) {
        public Rule(
                String id,
                String status,
                Filter filter,
                String prefix,
                Expiration expiration,
                NoncurrentVersionExpiration noncurrentVersionExpiration,
                AbortIncompleteMultipartUpload abortIncompleteMultipartUpload) {
            this(id, status, filter, prefix, expiration, noncurrentVersionExpiration, abortIncompleteMultipartUpload, null);
        }
    }

    public record Transition(
        @JacksonXmlProperty(localName = "Days")
        String days,
        @JacksonXmlProperty(localName = "Date")
        String date,
        @JacksonXmlProperty(localName = "StorageClass")
        String storageClass
    ) {}

    public record Filter(
        @JacksonXmlProperty(localName = "Prefix")
        String prefix
    ) {}

    public record Expiration(
        @JacksonXmlProperty(localName = "Days")
        String days,
        @JacksonXmlProperty(localName = "Date")
        String date,
        @JacksonXmlProperty(localName = "ExpiredObjectDeleteMarker")
        Boolean expiredObjectDeleteMarker
    ) {}

    public record NoncurrentVersionExpiration(
        @JacksonXmlProperty(localName = "NoncurrentDays")
        String noncurrentDays
    ) {}

    public record AbortIncompleteMultipartUpload(
        @JacksonXmlProperty(localName = "DaysAfterInitiation")
        String daysAfterInitiation
    ) {}
}
