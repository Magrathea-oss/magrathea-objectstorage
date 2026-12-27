package com.example.magrathea.s3api.dto.query;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Canonical AWS S3 Express One Zone response for {@code GET /{bucket}?session} ({@code CreateSession}).
 */
@JacksonXmlRootElement(localName = "CreateSessionResult")
public record CreateSessionQuery(
    @JacksonXmlProperty(localName = "Credentials")
    CredentialsEntry credentials
) {

    public record CredentialsEntry(
        @JacksonXmlProperty(localName = "SessionToken")
        String sessionToken,
        @JacksonXmlProperty(localName = "SecretAccessKey")
        String secretAccessKey,
        @JacksonXmlProperty(localName = "AccessKeyId")
        String accessKeyId,
        @JacksonXmlProperty(localName = "Expiration")
        String expiration
    ) {}

    public static CreateSessionQuery from(String token) {
        String normalized = token != null ? token.replace("-", "") : "0000000000000000";
        String suffix = normalized.length() >= 16 ? normalized.substring(0, 16).toUpperCase() : normalized.toUpperCase();
        String accessKeyId = "ASIAS3EX" + suffix;
        String secretKey = "s3express-" + token;
        String expiration = Instant.now().plus(5, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.SECONDS).toString();
        return new CreateSessionQuery(new CredentialsEntry(token, secretKey, accessKeyId, expiration));
    }
}
