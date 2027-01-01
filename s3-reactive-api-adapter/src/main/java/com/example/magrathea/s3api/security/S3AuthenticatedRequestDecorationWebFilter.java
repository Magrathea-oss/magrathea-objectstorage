package com.example.magrathea.s3api.security;

import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public final class S3AuthenticatedRequestDecorationWebFilter implements WebFilter, Ordered {

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE - 20;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        return ReactiveSecurityContextHolder.getContext()
            .map(SecurityContext::getAuthentication)
            .filter(authentication -> authentication instanceof S3AuthenticationToken)
            .map(authentication -> securedExchange(exchange, authentication.getName()))
            .defaultIfEmpty(exchange)
            .flatMap(secured -> chain.filter(secured).onErrorResume(
                    S3StreamingPayloadException.class,
                    failure -> secured.getResponse().isCommitted()
                            ? Mono.error(failure)
                            : S3XmlErrorResponse.write(secured,
                                    "XAmzContentSHA256Mismatch".equals(failure.errorCode())
                                        ? HttpStatus.FORBIDDEN : HttpStatus.BAD_REQUEST,
                                    failure.errorCode(), failure.getMessage())));
    }

    public static String stripAwsChunkedContentEncoding(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        StringBuilder out = new StringBuilder();
        for (String token : raw.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty() || "aws-chunked".equalsIgnoreCase(trimmed)) {
                continue;
            }
            if (!out.isEmpty()) {
                out.append(", ");
            }
            out.append(trimmed);
        }
        return out.isEmpty() ? null : out.toString();
    }

    private static ServerWebExchange securedExchange(ServerWebExchange exchange, String principal) {
        byte[] cachedBody = exchange.getAttribute(
                S3SigV4ServerAuthenticationConverter.CACHED_BODY_ATTRIBUTE);
        S3AwsChunkedBodyDecoder.Specification streaming = exchange.getAttribute(
                S3SigV4ServerAuthenticationConverter.AWS_STREAMING_SPEC_ATTRIBUTE);
        S3AwsSignedChunkedBodyDecoder.Specification signedStreaming = exchange.getAttribute(
                S3SigV4ServerAuthenticationConverter.AWS_SIGNED_STREAMING_SPEC_ATTRIBUTE);
        S3ExactPayloadVerifier.Specification exactPayload = exchange.getAttribute(
                S3SigV4ServerAuthenticationConverter.EXACT_PAYLOAD_SPEC_ATTRIBUTE);
        var requestBuilder = exchange.getRequest().mutate()
            .uri(exchange.getRequest().getURI())
            .header("x-magrathea-principal", principal);
        if (cachedBody == null && streaming == null && signedStreaming == null && exactPayload == null) {
            return exchange.mutate().request(requestBuilder.build()).build();
        }
        if (cachedBody != null) {
            requestBuilder.headers(headers -> headers.setContentLength(cachedBody.length));
        } else if (streaming != null) {
            requestBuilder.headers(headers -> {
                headers.setContentLength(streaming.decodedLength());
                String cleaned = stripAwsChunkedContentEncoding(headers.getFirst(HttpHeaders.CONTENT_ENCODING));
                if (cleaned == null) {
                    headers.remove(HttpHeaders.CONTENT_ENCODING);
                } else {
                    headers.set(HttpHeaders.CONTENT_ENCODING, cleaned);
                }
                headers.remove(HttpHeaders.TRANSFER_ENCODING);
            });
        } else if (signedStreaming != null) {
            requestBuilder.headers(headers -> {
                headers.setContentLength(signedStreaming.decodedLength());
                String cleaned = stripAwsChunkedContentEncoding(headers.getFirst(HttpHeaders.CONTENT_ENCODING));
                if (cleaned == null) {
                    headers.remove(HttpHeaders.CONTENT_ENCODING);
                } else {
                    headers.set(HttpHeaders.CONTENT_ENCODING, cleaned);
                }
                headers.remove(HttpHeaders.TRANSFER_ENCODING);
            });
        }
        var originalRequest = requestBuilder.build();
        var decoratedRequest = new ServerHttpRequestDecorator(originalRequest) {
            @Override
            public Flux<DataBuffer> getBody() {
                if (cachedBody != null) {
                    DataBuffer buffer = exchange.getResponse().bufferFactory().wrap(cachedBody);
                    return Flux.just(buffer);
                }
                if (exactPayload != null) {
                    return S3ExactPayloadVerifier.verify(super.getBody(), exactPayload);
                }
                if (signedStreaming != null) {
                    return S3AwsSignedChunkedBodyDecoder.decode(
                            super.getBody(), exchange.getResponse().bufferFactory(), signedStreaming);
                }
                return S3AwsChunkedBodyDecoder.decode(super.getBody(),
                        exchange.getResponse().bufferFactory(), streaming).body();
            }
        };
        return exchange.mutate().request(decoratedRequest).build();
    }
}
