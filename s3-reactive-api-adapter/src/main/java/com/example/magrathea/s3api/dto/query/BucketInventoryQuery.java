package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.BucketInventoryConfiguration;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.Optional;

/**
 * Response for GET /{bucket}?inventory (GetBucketInventoryConfiguration).
 */
@JacksonXmlRootElement(localName = "InventoryConfiguration")
public record BucketInventoryQuery(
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
        @JacksonXmlProperty(localName = "S3BucketDestination")
        S3BucketDestination s3BucketDestination
    ) {}

    public record S3BucketDestination(
        @JacksonXmlProperty(localName = "Format")
        String format,
        @JacksonXmlProperty(localName = "Bucket")
        String bucket,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix
    ) {}

    public record InventorySchedule(
        @JacksonXmlProperty(localName = "Frequency")
        String frequency
    ) {}

    public static BucketInventoryQuery from(Optional<BucketInventoryConfiguration> config) {
        var c = config.orElseThrow(() -> new IllegalArgumentException("No inventory configuration"));
        S3BucketDestination s3Dest = (c.destinationBucket() != null && !c.destinationBucket().isBlank())
            ? new S3BucketDestination(c.format(), c.destinationBucket(), c.destinationPrefix())
            : null;
        var dest = (c.format() != null || s3Dest != null)
            ? new InventoryDestination(c.format(), s3Dest)
            : null;
        var schedule = c.frequency() != null
            ? new InventorySchedule(c.frequency())
            : null;
        String enabledVal = String.valueOf(c.enabled());
        return new BucketInventoryQuery(
            c.inventoryId(), dest, schedule, enabledVal, enabledVal
        );
    }

}
