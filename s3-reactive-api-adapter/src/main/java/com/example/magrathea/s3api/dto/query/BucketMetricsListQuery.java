package com.example.magrathea.s3api.dto.query;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Response for GET /{bucket}?metrics&list-type (ListBucketMetricsConfigurations).
 */
@JacksonXmlRootElement(localName = "ListMetricsConfigurationsResult")
public record BucketMetricsListQuery(
    @JacksonXmlProperty(localName = "IsTruncated")
    boolean isTruncated,
    @JacksonXmlElementWrapper(localName = "MetricsConfiguration", useWrapping = false)
    @JacksonXmlProperty(localName = "MetricsConfiguration")
    List<MetricsConfigurationEntry> configurations
) {
    public record MetricsConfigurationEntry(
        @JacksonXmlProperty(localName = "Id")
        String id
    ) {}
}
