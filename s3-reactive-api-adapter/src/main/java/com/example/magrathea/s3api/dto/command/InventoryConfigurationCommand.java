package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Command DTO for PutBucketInventoryConfiguration XML body.
 */
@JacksonXmlRootElement(localName = "InventoryConfiguration")
public record InventoryConfigurationCommand(
    @JacksonXmlProperty(localName = "Id")
    String id,
    @JacksonXmlProperty(localName = "Destination")
    InventoryDestination destination,
    @JacksonXmlProperty(localName = "Schedule")
    InventorySchedule schedule,
    @JacksonXmlProperty(localName = "Enabled")
    String enabled,
    @JacksonXmlProperty(localName = "IsEnabled")
    String isEnabled
) {
    public record InventoryDestination(
        @JacksonXmlProperty(localName = "Format")
        String format,
        @JacksonXmlProperty(localName = "Bucket")
        String bucket,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix,
        @JacksonXmlProperty(localName = "S3BucketDestination")
        S3BucketDestination s3BucketDestination
    ) {}

    public record S3BucketDestination(
        @JacksonXmlProperty(localName = "Format")
        String format,
        @JacksonXmlProperty(localName = "Bucket")
        String bucket,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix,
        @JacksonXmlProperty(localName = "AccountId")
        String accountId
    ) {}

    public record InventorySchedule(
        @JacksonXmlProperty(localName = "Frequency")
        String frequency
    ) {}

    public boolean isEffectiveEnabled() {
        String raw = isEnabled != null && !isEnabled.isBlank() ? isEnabled : enabled;
        return "Enabled".equalsIgnoreCase(raw) || "true".equalsIgnoreCase(raw);
    }

    public String effectiveFormat() {
        if (destination == null) {
            return null;
        }
        if (destination.s3BucketDestination() != null
                && destination.s3BucketDestination().format() != null
                && !destination.s3BucketDestination().format().isBlank()) {
            return destination.s3BucketDestination().format();
        }
        return destination.format();
    }

    public String effectiveDestinationBucket() {
        if (destination == null) {
            return null;
        }
        if (destination.s3BucketDestination() != null
                && destination.s3BucketDestination().bucket() != null
                && !destination.s3BucketDestination().bucket().isBlank()) {
            return destination.s3BucketDestination().bucket();
        }
        return destination.bucket();
    }

    public String effectiveDestinationPrefix() {
        if (destination == null) {
            return null;
        }
        if (destination.s3BucketDestination() != null
                && destination.s3BucketDestination().prefix() != null
                && !destination.s3BucketDestination().prefix().isBlank()) {
            return destination.s3BucketDestination().prefix();
        }
        return destination.prefix();
    }
}
