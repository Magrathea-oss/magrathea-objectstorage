package com.example.magrathea.s3api.dto.query;

import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Response for GET /{bucket}?policyStatus (GetBucketPolicyStatus).
 */
@JacksonXmlRootElement(localName = "PolicyStatus")
public record BucketPolicyStatusQuery(
    @JacksonXmlProperty(localName = "IsPublic")
    boolean isPublic
) {
}
