package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Command DTO for PutBucketReplication XML body (supports both canonical AWS S3 nested
 * {@code <Destination><Bucket>...</Bucket></Destination>} / {@code <Filter><Prefix>...</Prefix></Filter>}
 * and legacy flat elements).
 */
@JacksonXmlRootElement(localName = "ReplicationConfiguration")
public record ReplicationConfigurationCommand(
    @JacksonXmlProperty(localName = "Role")
    String role,
    @JacksonXmlElementWrapper(localName = "Rule", useWrapping = false)
    @JacksonXmlProperty(localName = "Rule")
    List<Rule> rules
) {
    public record Rule(
        @JacksonXmlProperty(localName = "ID")
        String id,
        @JacksonXmlProperty(localName = "Status")
        String status,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix,
        @JacksonXmlProperty(localName = "Filter")
        Filter filter,
        @JacksonXmlProperty(localName = "Destination")
        Destination destination,
        @JacksonXmlProperty(localName = "DestinationBucket")
        String destinationBucket,
        @JacksonXmlProperty(localName = "DestinationStorageClass")
        String destinationStorageClass
    ) {
        public String effectivePrefix() {
            if (prefix != null && !prefix.isBlank()) {
                return prefix;
            }
            return filter != null ? filter.prefix() : prefix;
        }

        public String effectiveDestinationBucket() {
            if (destination != null && destination.bucket() != null && !destination.bucket().isBlank()) {
                return destination.bucket();
            }
            return destinationBucket;
        }

        public String effectiveDestinationStorageClass() {
            if (destination != null && destination.storageClass() != null && !destination.storageClass().isBlank()) {
                return destination.storageClass();
            }
            return destinationStorageClass;
        }
    }

    public record Filter(
        @JacksonXmlProperty(localName = "Prefix")
        String prefix
    ) {}

    public record Destination(
        @JacksonXmlProperty(localName = "Bucket")
        String bucket,
        @JacksonXmlProperty(localName = "StorageClass")
        String storageClass
    ) {}
}
