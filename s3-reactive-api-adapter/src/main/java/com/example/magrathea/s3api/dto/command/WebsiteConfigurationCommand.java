package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Command DTO for the S3 PutBucketWebsite XML body.
 */
@JacksonXmlRootElement(localName = "WebsiteConfiguration")
public record WebsiteConfigurationCommand(
    @JacksonXmlProperty(localName = "IndexDocument")
    IndexDocument indexDocument,
    @JacksonXmlProperty(localName = "ErrorDocument")
    ErrorDocument errorDocument,
    @JacksonXmlProperty(localName = "RedirectAllRequestsTo")
    RedirectAllRequestsTo redirectAllRequestsTo
) {
    public record IndexDocument(
        @JacksonXmlProperty(localName = "Suffix")
        String suffix
    ) {}

    public record ErrorDocument(
        @JacksonXmlProperty(localName = "Key")
        String key
    ) {}

    public record RedirectAllRequestsTo(
        @JacksonXmlProperty(localName = "HostName")
        String hostName,
        @JacksonXmlProperty(localName = "Protocol")
        String protocol
    ) {}
}
