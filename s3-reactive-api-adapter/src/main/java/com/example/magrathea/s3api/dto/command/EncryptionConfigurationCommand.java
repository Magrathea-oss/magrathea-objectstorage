package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Command DTO for PutBucketEncryptionConfiguration XML body.
 * Accepts both the canonical AWS S3 {@code <Rule><ApplyServerSideEncryptionByDefault>}
 * structure and the legacy flat fields for backward compatibility.
 */
@JacksonXmlRootElement(localName = "ServerSideEncryptionConfiguration")
public record EncryptionConfigurationCommand(
    @JacksonXmlProperty(localName = "RuleID")
    String ruleId,
    @JacksonXmlProperty(localName = "Algorithm")
    String algorithm,
    @JacksonXmlProperty(localName = "KMSKeyId")
    String kmsKeyId,
    @JacksonXmlProperty(localName = "Rule")
    RuleDto rule
) {
    public record RuleDto(
        @JacksonXmlProperty(localName = "ApplyServerSideEncryptionByDefault")
        DefaultEncryptionDto applyByDefault
    ) {}

    public record DefaultEncryptionDto(
        @JacksonXmlProperty(localName = "SSEAlgorithm")
        String sseAlgorithm,
        @JacksonXmlProperty(localName = "KMSMasterKeyID")
        String kmsMasterKeyId
    ) {}

    public String effectiveRuleId() {
        return ruleId != null && !ruleId.isBlank() ? ruleId : "default";
    }

    public String effectiveAlgorithm() {
        if (algorithm != null && !algorithm.isBlank()) {
            return algorithm;
        }
        if (rule != null && rule.applyByDefault() != null) {
            return rule.applyByDefault().sseAlgorithm();
        }
        return null;
    }

    public String effectiveKmsKeyId() {
        if (kmsKeyId != null && !kmsKeyId.isBlank()) {
            return kmsKeyId;
        }
        if (rule != null && rule.applyByDefault() != null) {
            return rule.applyByDefault().kmsMasterKeyId();
        }
        return null;
    }
}
