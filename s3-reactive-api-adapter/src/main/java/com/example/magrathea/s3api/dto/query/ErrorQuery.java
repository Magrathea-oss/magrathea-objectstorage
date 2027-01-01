package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.UUID;

/**
 * Standard S3 XML error response.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "Error")
public record ErrorQuery(
    @JacksonXmlProperty(localName = "Code")
    String code,

    @JacksonXmlProperty(localName = "Message")
    String message,

    @JacksonXmlProperty(localName = "RequestId")
    String requestId
) {
    public ErrorQuery(String code, String message) {
        this(code, message, UUID.randomUUID().toString().replace("-", "").substring(0, 16));
    }

    public static ErrorQuery from(String code, String message) {
        return new ErrorQuery(code, message);
    }

    public static ErrorQuery from(String code, String message, String requestId) {
        return new ErrorQuery(code, message, requestId);
    }
}
