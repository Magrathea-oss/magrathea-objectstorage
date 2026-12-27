package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.example.magrathea.objectstore.domain.valueobject.BucketReplicationConfiguration;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;
import java.util.Optional;

/**
 * Canonical AWS S3 response for {@code GET /{bucket}?replication} ({@code GetBucketReplication}).
 */
@JacksonXmlRootElement(localName = "ReplicationConfiguration")
@JsonInclude(JsonInclude.Include.NON_NULL)
public record BucketReplicationQuery(
    @JacksonXmlProperty(localName = "Role")
    String role,
    @JacksonXmlElementWrapper(localName = "Rule", useWrapping = false)
    @JacksonXmlProperty(localName = "Rule")
    List<RuleEntry> rules
) {
    public static BucketReplicationQuery from(Optional<BucketReplicationConfiguration> config) {
        var c = config.orElseThrow(() -> new IllegalArgumentException("No replication configuration"));
        return new BucketReplicationQuery(c.role(), c.rules().stream()
            .map(r -> new RuleEntry(
                r.id(),
                r.status(),
                r.prefix(),
                (r.destinationBucket() != null || r.destinationStorageClass() != null)
                    ? new DestinationEntry(r.destinationBucket(), r.destinationStorageClass())
                    : null))
            .toList());
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RuleEntry(
        @JacksonXmlProperty(localName = "ID")
        String id,
        @JacksonXmlProperty(localName = "Status")
        String status,
        @JacksonXmlProperty(localName = "Prefix")
        String prefix,
        @JacksonXmlProperty(localName = "Destination")
        DestinationEntry destination
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record DestinationEntry(
        @JacksonXmlProperty(localName = "Bucket")
        String bucket,
        @JacksonXmlProperty(localName = "StorageClass")
        String storageClass
    ) {}
}
