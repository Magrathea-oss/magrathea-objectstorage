package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.valueobject.BucketOwnershipControls;
import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.Optional;

/**
 * Response for GET /{bucket}?ownershipControls (GetBucketOwnershipControls).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "OwnershipControls", namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record BucketOwnershipControlsQuery(
    @JacksonXmlProperty(localName = "Rule", namespace = S3_XML_NS)
    RuleEntry rule
) {
    private static final String S3_XML_NS = "http://s3.amazonaws.com/doc/2006-03-01/";

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record RuleEntry(
        @JacksonXmlProperty(localName = "ObjectOwnership", namespace = S3_XML_NS)
        String objectOwnership
    ) {}

    public static BucketOwnershipControlsQuery from(Optional<BucketOwnershipControls> controls) {
        var c = controls.orElseThrow(() -> new IllegalArgumentException("No ownership controls"));
        return new BucketOwnershipControlsQuery(new RuleEntry(c.ownership()));
    }

}
