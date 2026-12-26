package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Command DTO for PutBucketOwnershipControls XML body.
 * Accepts both the canonical AWS S3 {@code <Rule><ObjectOwnership>} wrapper and flat fields.
 */
@JacksonXmlRootElement(localName = "OwnershipControls")
public record OwnershipControlsCommand(
    @JacksonXmlProperty(localName = "ID")
    String id,
    @JacksonXmlProperty(localName = "Ownership")
    String ownership,
    @JacksonXmlProperty(localName = "Rule")
    RuleDto rule
) {
    public record RuleDto(
        @JacksonXmlProperty(localName = "ObjectOwnership")
        String objectOwnership
    ) {}

    public String effectiveId() {
        return id != null && !id.isBlank() ? id : "default";
    }

    public String effectiveOwnership() {
        if (ownership != null && !ownership.isBlank()) {
            return ownership;
        }
        return rule != null ? rule.objectOwnership() : null;
    }
}
