package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.valueobject.BucketWebsiteConfiguration;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.Optional;

/**
 * S3 response for GET /{bucket}?website (GetBucketWebsite).
 */
@JacksonXmlRootElement(localName = "WebsiteConfiguration")
public record BucketWebsiteQuery(
    @JacksonXmlProperty(localName = "IndexDocument")
    IndexDocument indexDocument,
    @JacksonXmlProperty(localName = "ErrorDocument")
    ErrorDocument errorDocument,
    @JacksonXmlProperty(localName = "RedirectAllRequestsTo")
    RedirectAllRequestsTo redirectAllRequestsTo
) {
    public static BucketWebsiteQuery from(Optional<BucketWebsiteConfiguration> config) {
        var website = config.orElseThrow(() -> new IllegalArgumentException("No website configuration"));
        return new BucketWebsiteQuery(
            website.indexDocument() == null ? null : new IndexDocument(website.indexDocument()),
            website.errorDocument() == null ? null : new ErrorDocument(website.errorDocument()),
            website.redirectAllRequestsTo() == null ? null
                : new RedirectAllRequestsTo(website.redirectAllRequestsTo(), website.routingRuleRedirectProtocol())
        );
    }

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
