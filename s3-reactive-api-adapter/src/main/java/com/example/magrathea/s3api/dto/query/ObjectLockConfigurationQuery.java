package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.valueobject.BucketObjectLockConfiguration;
import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Response DTO for GET /{bucket}?object-lock — GetObjectLockConfiguration.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ObjectLockConfiguration")
public record ObjectLockConfigurationQuery(
    @JacksonXmlProperty(localName = "ObjectLockEnabled")
    String objectLockEnabled,
    @JacksonXmlProperty(localName = "Rule")
    Rule rule
) {
    @JsonInclude(JsonInclude.Include.NON_NULL)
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

    public static ObjectLockConfigurationQuery from(BucketObjectLockConfiguration config) {
        if (config == null || !config.hasDefaultRetention()) {
            return new ObjectLockConfigurationQuery("Enabled", null);
        }
        if (config.years() != null && config.years() > 0) {
            return new ObjectLockConfigurationQuery("Enabled",
                new Rule(new DefaultRetention(config.mode(), null, config.years())));
        }
        return new ObjectLockConfigurationQuery("Enabled",
            new Rule(new DefaultRetention(config.mode(), config.days(), null)));
    }

}
