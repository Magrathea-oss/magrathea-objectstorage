package com.example.magrathea.s3api.security;

import org.reactivestreams.Publisher;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequestDecorator;
import org.springframework.http.server.reactive.ServerHttpResponseDecorator;
import org.springframework.security.core.context.ReactiveSecurityContextHolder;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;

public final class S3ServerSideEncryptionWebFilter implements WebFilter, Ordered {

    public static final String PLAINTEXT_MEASUREMENTS_ATTRIBUTE =
        S3ServerSideEncryptionWebFilter.class.getName() + ".plaintextMeasurements";

    private final S3SecurityProperties properties;
    private final S3SecurityAuditSink auditSink;
    private final LocalS3KeyManagementService keyManagementService;

    public S3ServerSideEncryptionWebFilter(S3SecurityProperties properties,
                                           S3SecurityAuditSink auditSink,
                                           LocalS3KeyManagementService keyManagementService) {
        this.properties = properties;
        this.auditSink = auditSink;
        this.keyManagementService = keyManagementService;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE - 10;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        RequestResource resource = RequestResource.from(exchange);
        if (!isEncryptedBucket(resource.bucket())) {
            return chain.filter(exchange);
        }
        boolean objectRoute = !resource.key().isBlank()
            && exchange.getRequest().getURI().getRawQuery() == null;
        if (HttpMethod.PUT.equals(exchange.getRequest().getMethod()) && objectRoute
                && exchange.getRequest().getHeaders().getFirst("x-amz-copy-source") == null) {
            return encryptPut(exchange, chain, resource);
        }
        if (HttpMethod.GET.equals(exchange.getRequest().getMethod()) && objectRoute) {
            return decryptGet(exchange, chain, resource);
        }
        return chain.filter(exchange);
    }

    private Mono<Void> encryptPut(ServerWebExchange exchange, WebFilterChain chain, RequestResource resource) {
        return bufferBody(exchange)
            .flatMap(plainBody -> {
                byte[] encrypted = keyManagementService.encryptObject(resource.bucket(), resource.key(), plainBody);
                writeInspectionCopy(resource, encrypted);
                PlaintextMeasurements measurements = new PlaintextMeasurements(
                    plainBody.length, quotedMd5(plainBody));
                var originalRequest = exchange.getRequest().mutate()
                    .headers(headers -> headers.setContentLength(encrypted.length))
                    .header("x-amz-server-side-encryption", "AES256")
                    .build();
                var decoratedRequest = new ServerHttpRequestDecorator(originalRequest) {
                    @Override
                    public Flux<DataBuffer> getBody() {
                        return Flux.just(exchange.getResponse().bufferFactory().wrap(encrypted));
                    }
                };
                ServerWebExchange securedExchange = exchange.mutate().request(decoratedRequest).build();
                securedExchange.getAttributes().put(PLAINTEXT_MEASUREMENTS_ATTRIBUTE, measurements);
                return chain.filter(securedExchange)
                    .then(recordEncryptionAudit(resource));
            });
    }

    private Mono<Void> decryptGet(ServerWebExchange exchange, WebFilterChain chain,
                                  RequestResource resource) {
        var decoratedResponse = new ServerHttpResponseDecorator(exchange.getResponse()) {
            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                if (getStatusCode() == null || !getStatusCode().is2xxSuccessful()
                        || !"AES256".equalsIgnoreCase(getHeaders().getFirst(
                            "x-amz-server-side-encryption"))) {
                    return super.writeWith(body);
                }
                return DataBufferUtils.join(Flux.from(body))
                    .flatMap(buffer -> {
                        byte[] encrypted = new byte[buffer.readableByteCount()];
                        try {
                            buffer.read(encrypted);
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                        byte[] plaintext = keyManagementService.decryptObject(
                            resource.bucket(), resource.key(), encrypted);
                        getHeaders().setContentLength(plaintext.length);
                        getHeaders().remove(HttpHeaders.TRANSFER_ENCODING);
                        return super.writeWith(Mono.just(bufferFactory().wrap(plaintext)));
                    });
            }
        };
        ServerWebExchange securedExchange = exchange.mutate().response(decoratedResponse).build();
        return chain.filter(securedExchange)
            .onErrorResume(S3EncryptionException.class, failure ->
                securedExchange.getResponse().isCommitted()
                    ? Mono.error(failure)
                    : S3XmlErrorResponse.write(securedExchange, HttpStatus.INTERNAL_SERVER_ERROR,
                        "InvalidObjectState", "Encrypted object authentication failed"));
    }

    private Mono<Void> recordEncryptionAudit(RequestResource resource) {
        return ReactiveSecurityContextHolder.getContext()
            .map(SecurityContext::getAuthentication)
            .filter(authentication -> authentication instanceof S3AuthenticationToken)
            .map(authentication -> authentication.getName())
            .defaultIfEmpty("unknown")
            .flatMap(principal -> auditSink.recordAsync(new S3SecurityAuditSink.AuditEvent(
                Instant.now(),
                java.util.UUID.randomUUID().toString(),
                principal,
                "s3:PutObject",
                resource.bucket(),
                resource.key(),
                "allow",
                "allowing-policy",
                200,
                "SSE-S3"
            )))
            .then();
    }

    private boolean isEncryptedBucket(String bucket) {
        S3SecurityProperties.BucketRule rule = properties.bucketRule(bucket);
        return rule != null && rule.isDefaultSseS3();
    }

    private void writeInspectionCopy(RequestResource resource, byte[] encrypted) {
        if (properties.getEncryptedInspectionRoot() == null || properties.getEncryptedInspectionRoot().isBlank()) {
            return;
        }
        try {
            Path root = Path.of(properties.getEncryptedInspectionRoot());
            Path file = root.resolve(resource.bucket()).resolve(resource.key());
            Files.createDirectories(file.getParent());
            Files.write(file, encrypted, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write encrypted inspection copy", e);
        }
    }

    private static String quotedMd5(byte[] plaintext) {
        try {
            return "\"" + java.util.HexFormat.of().formatHex(
                MessageDigest.getInstance("MD5").digest(plaintext)) + "\"";
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("MD5 unavailable", failure);
        }
    }

    private static Mono<byte[]> bufferBody(ServerWebExchange exchange) {
        return exchange.getRequest().getBody()
            .collectList()
            .map(buffers -> {
                ByteArrayOutputStream output = new ByteArrayOutputStream();
                for (DataBuffer buffer : buffers) {
                    byte[] chunk = new byte[buffer.readableByteCount()];
                    buffer.read(chunk);
                    output.writeBytes(chunk);
                    DataBufferUtils.release(buffer);
                }
                return output.toByteArray();
            });
    }

    public record PlaintextMeasurements(long length, String etag) {
    }

    private record RequestResource(String bucket, String key) {
        static RequestResource from(ServerWebExchange exchange) {
            String[] path = Arrays.stream(exchange.getRequest().getURI().getRawPath().split("/"))
                .filter(segment -> !segment.isBlank())
                .toArray(String[]::new);
            String bucket = path.length > 0 ? path[0] : "";
            String key = path.length > 1 ? String.join("/", Arrays.copyOfRange(path, 1, path.length)) : "";
            return new RequestResource(bucket, key);
        }
    }
}
