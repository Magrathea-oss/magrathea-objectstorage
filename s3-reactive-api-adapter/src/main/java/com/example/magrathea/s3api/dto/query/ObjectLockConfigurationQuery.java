package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Response DTO for GET /{bucket}?object-lock — GetObjectLockConfiguration.
 */
@JacksonXmlRootElement(localName = "ObjectLockConfiguration")
public record ObjectLockConfigurationQuery(
    @JacksonXmlProperty(localName = "ObjectLockEnabled")
    String objectLockEnabled,
    @JacksonXmlProperty(localName = "Rule")
    Rule rule
) {
    public record Rule(
        @JacksonXmlProperty(localName = "DefaultRetention")
        DefaultRetention defaultRetention
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record DefaultRetention(
        @JacksonXmlProperty(localName = "Mode")
        String mode,
        @JacksonXmlProperty(localName = "Days")
        Integer days,
        @JacksonXmlProperty(localName = "Years")
        Integer years
    ) {}

    public static ObjectLockConfigurationQuery from(String mode, int days) {
        return new ObjectLockConfigurationQuery("Enabled",
            new Rule(new DefaultRetention(mode, days, null)));
    }

}
