package com.example.magrathea.s3api.dto.query;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Response for GET /{bucket}?intelligent-tiering&list-type (ListBucketIntelligentTieringConfigurations).
 */
@JacksonXmlRootElement(localName = "ListIntelligentTieringConfigurationsOutput")
public record BucketIntelligentTieringListQuery(
    @JacksonXmlProperty(localName = "IsTruncated")
    boolean isTruncated,
    @JacksonXmlElementWrapper(localName = "IntelligentTieringConfiguration", useWrapping = false)
    @JacksonXmlProperty(localName = "IntelligentTieringConfiguration")
    List<IntelligentTieringConfigurationEntry> configurations
) {
    public record IntelligentTieringConfigurationEntry(
        @JacksonXmlProperty(localName = "Id")
        String id,
        @JacksonXmlProperty(localName = "Status")
        String status
    ) {}
}
