package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Command DTO for PutBucketLogging XML body.
 * Accepts both the canonical AWS S3 {@code <LoggingEnabled>} wrapper and flat fields.
 */
@JacksonXmlRootElement(localName = "BucketLoggingStatus")
public record LoggingConfigurationCommand(
    @JacksonXmlProperty(localName = "TargetBucket")
    String targetBucket,
    @JacksonXmlProperty(localName = "TargetPrefix")
    String targetPrefix,
    @JacksonXmlProperty(localName = "LoggingEnabled")
    LoggingEnabledDto loggingEnabled
) {
    public record LoggingEnabledDto(
        @JacksonXmlProperty(localName = "TargetBucket")
        String targetBucket,
        @JacksonXmlProperty(localName = "TargetPrefix")
        String targetPrefix
    ) {}

    public String effectiveTargetBucket() {
        if (targetBucket != null && !targetBucket.isBlank()) {
            return targetBucket;
        }
        return loggingEnabled != null ? loggingEnabled.targetBucket() : null;
    }

    public String effectiveTargetPrefix() {
        if (targetPrefix != null && !targetPrefix.isBlank()) {
            return targetPrefix;
        }
        return loggingEnabled != null ? loggingEnabled.targetPrefix() : null;
    }
}
