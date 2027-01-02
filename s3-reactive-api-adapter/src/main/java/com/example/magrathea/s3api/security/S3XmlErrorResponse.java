package com.example.magrathea.s3api.security;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

public final class S3XmlErrorResponse {

    static final String REQUEST_ID_ATTRIBUTE = "magrathea.s3.requestId";

    private S3XmlErrorResponse() {
    }

    static HttpStatus statusForAuthError(String errorCode) {
        if (errorCode == null) {
            return HttpStatus.FORBIDDEN;
        }
        return switch (errorCode) {
            case "MissingContentLength" -> HttpStatus.LENGTH_REQUIRED;
            case "InvalidArgument",
                 "AuthorizationHeaderMalformed",
                 "AuthorizationQueryParametersError",
                 "ExpiredToken",
                 "InvalidToken",
                 "InvalidDigest",
                 "BadDigest",
                 "EntityTooLarge" -> HttpStatus.BAD_REQUEST;
            default -> HttpStatus.FORBIDDEN;
        };
    }

    public static Mono<Void> write(ServerWebExchange exchange, HttpStatus status, String code, String message) {
        var response = exchange.getResponse();
        response.setStatusCode(status);
        response.getHeaders().setContentType(MediaType.APPLICATION_XML);
        String requestId = (String) exchange.getAttributes().computeIfAbsent(
            REQUEST_ID_ATTRIBUTE,
            ignored -> UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        response.getHeaders().set("x-amz-request-id", requestId);
        String body = "<Error><Code>" + escapeXml(code) + "</Code><Message>" + escapeXml(message)
            + "</Message><RequestId>" + escapeXml(requestId) + "</RequestId></Error>";
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        response.getHeaders().set(HttpHeaders.CONTENT_LENGTH, String.valueOf(bytes.length));
        DataBuffer buffer = response.bufferFactory().wrap(bytes);
        return response.writeWith(Mono.just(buffer));
    }

    private static String escapeXml(String value) {
        if (value == null) {
            return "";
        }
        return value.replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;")
            .replace("\"", "&quot;")
            .replace("'", "&apos;");
    }
}
