package com.example.magrathea.s3api.security;

import com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import org.reactivestreams.Publisher;
import org.springframework.core.Ordered;
import org.springframework.core.io.buffer.DataBuffer;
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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public final class S3ServerSideEncryptionWebFilter implements WebFilter, Ordered {

    public static final String PLAINTEXT_MEASUREMENTS_ATTRIBUTE =
        S3ServerSideEncryptionWebFilter.class.getName() + ".plaintextMeasurements";
    public static final String ENCRYPTED_AT_REST_ATTRIBUTE =
        S3ServerSideEncryptionWebFilter.class.getName() + ".encryptedAtRest";
    public static final String INTERNAL_SSE_METADATA_KEY = "x-magrathea-internal-sse";
    public static final String ALREADY_DECRYPTED_ATTRIBUTE = "magrathea.s3.sse.already-decrypted";

    private final S3SecurityProperties properties;
    private final S3SecurityAuditSink auditSink;
    private final LocalS3KeyManagementService keyManagementService;
    private final ReactiveBucketService bucketService;

    public S3ServerSideEncryptionWebFilter(S3SecurityProperties properties,
                                           S3SecurityAuditSink auditSink,
                                           LocalS3KeyManagementService keyManagementService) {
        this(properties, auditSink, keyManagementService, null);
    }

    public S3ServerSideEncryptionWebFilter(S3SecurityProperties properties,
                                           S3SecurityAuditSink auditSink,
                                           LocalS3KeyManagementService keyManagementService,
                                           ReactiveBucketService bucketService) {
        this.properties = properties;
        this.auditSink = auditSink;
        this.keyManagementService = keyManagementService;
        this.bucketService = bucketService;
    }

    @Override
    public int getOrder() {
        return Ordered.LOWEST_PRECEDENCE - 10;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        exchange.getAttributes().put(S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE, keyManagementService);
        RequestResource resource = RequestResource.from(exchange);
        if (resource.bucket().isBlank() || resource.key().isBlank()) {
            return chain.filter(exchange);
        }
        exchange.getAttributes().put(S3CustomerEncryptionSupport.KMS_SERVICE_ATTRIBUTE, keyManagementService);

        String rawQuery = exchange.getRequest().getURI().getRawQuery();
        java.util.List<String> effectiveQuery = stripPresignedQueryParameters(rawQuery);
        boolean plainObjectRoute = effectiveQuery.isEmpty();
        boolean versionedObjectRoute = effectiveQuery.size() == 1
            && effectiveQuery.get(0).startsWith("versionId=");
        boolean multipartOrAttributesRoute = isMultipartOrAttributesQuery(effectiveQuery);
        boolean partNumberOnlyRoute = effectiveQuery.size() == 1
            && effectiveQuery.get(0).startsWith("partNumber=");

        if (plainObjectRoute || versionedObjectRoute || multipartOrAttributesRoute) {
            S3CustomerEncryptionSupport.HeaderValidationOutcome targetSseC =
                S3CustomerEncryptionSupport.validateTargetHeaders(exchange, properties.isEnabled());
            if (targetSseC.hasError()) {
                return rejectInvalidCustomerEncryption(exchange, targetSseC);
            }
            if (targetSseC.key() != null) {
                exchange.getAttributes().put(
                    S3CustomerEncryptionSupport.REQUEST_CUSTOMER_KEY_ATTRIBUTE, targetSseC.key());
            }
            if (exchange.getRequest().getHeaders().getFirst("x-amz-copy-source") != null) {
                S3CustomerEncryptionSupport.HeaderValidationOutcome sourceSseC =
                    S3CustomerEncryptionSupport.validateCopySourceHeaders(exchange);
                if (sourceSseC.hasError()) {
                    return rejectInvalidCustomerEncryption(exchange, sourceSseC);
                }
                if (sourceSseC.key() != null) {
                    exchange.getAttributes().put(
                        S3CustomerEncryptionSupport.COPY_SOURCE_CUSTOMER_KEY_ATTRIBUTE, sourceSseC.key());
                }
            }

            if (HttpMethod.PUT.equals(exchange.getRequest().getMethod()) && plainObjectRoute
                    && exchange.getRequest().getHeaders().getFirst("x-amz-copy-source") == null) {
                if (targetSseC.key() != null) {
                    if (selectsStoragePolicyCrypt(exchange)) {
                        return S3XmlErrorResponse.write(exchange, HttpStatus.BAD_REQUEST,
                            "InvalidArgument", "SSE-C request combined with storage-policy CRYPT is unsupported");
                    }
                    return resolveBucketBlocksSseC(exchange, resource.bucket())
                        .flatMap(blocked -> blocked
                            ? S3XmlErrorResponse.write(exchange, HttpStatus.FORBIDDEN,
                                "AccessDenied", "SSE-C is blocked on this bucket")
                            : encryptCustomerPut(exchange, chain, resource, targetSseC.key()));
                }
                if (properties.isEnabled()) {
                    String writeSseError = validateExplicitWriteSseHeaders(exchange.getRequest().getHeaders());
                    if (writeSseError != null) {
                        return S3XmlErrorResponse.write(exchange, HttpStatus.BAD_REQUEST,
                            "InvalidArgument", writeSseError);
                    }
                }
                if (!selectsStoragePolicyCrypt(exchange)) {
                    Optional<ResolvedEncryption> explicitSse = properties.isEnabled()
                        ? resolveExplicitWriteEncryption(exchange.getRequest().getHeaders())
                        : Optional.empty();
                    if (explicitSse.isPresent()) {
                        return encryptPut(exchange, chain, resource, explicitSse.get());
                    }
                    return resolveDefaultEncryption(exchange, resource.bucket())
                        .flatMap(resolved -> resolved
                            .map(enc -> encryptPut(exchange, chain, resource, enc))
                            .orElseGet(() -> chain.filter(exchange)));
                }
            }
        }

        if (HttpMethod.GET.equals(exchange.getRequest().getMethod())
                && (plainObjectRoute || versionedObjectRoute || partNumberOnlyRoute)) {
            return decryptGet(exchange, chain, resource);
        }
        return chain.filter(exchange);
    }

    private static boolean isMultipartOrAttributesQuery(java.util.List<String> effectiveQuery) {
        if (effectiveQuery == null || effectiveQuery.isEmpty()) {
            return false;
        }
        for (String pair : effectiveQuery) {
            int eq = pair.indexOf('=');
            String name = eq >= 0 ? pair.substring(0, eq) : pair;
            if ("uploads".equals(name) || "uploadId".equals(name)
                    || "partNumber".equals(name) || "attributes".equals(name)) {
                return true;
            }
        }
        return false;
    }

    private static String validateExplicitWriteSseHeaders(HttpHeaders headers) {
        boolean hasSse = headers.containsHeader("x-amz-server-side-encryption");
        String sseVal = headers.getFirst("x-amz-server-side-encryption");
        boolean hasKmsKey = headers.containsHeader("x-amz-server-side-encryption-aws-kms-key-id");
        if (hasSse) {
            if (sseVal == null || sseVal.isBlank()
                    || (!"AES256".equals(sseVal) && !"aws:kms".equals(sseVal) && !"aws:kms:dsse".equals(sseVal))) {
                return "The Encryption request you specified is not valid. Supported values: AES256, aws:kms, aws:kms:dsse.";
            }
            if ("AES256".equals(sseVal) && hasKmsKey) {
                return "x-amz-server-side-encryption-aws-kms-key-id is only valid when x-amz-server-side-encryption is aws:kms";
            }
        } else if (hasKmsKey) {
            return "x-amz-server-side-encryption-aws-kms-key-id requires x-amz-server-side-encryption: aws:kms";
        }
        return null;
    }

    private static Optional<ResolvedEncryption> resolveExplicitWriteEncryption(HttpHeaders headers) {
        String sseVal = headers.getFirst("x-amz-server-side-encryption");
        if (sseVal == null || sseVal.isBlank()) {
            return Optional.empty();
        }
        String kmsKeyId = headers.getFirst("x-amz-server-side-encryption-aws-kms-key-id");
        if (kmsKeyId != null && kmsKeyId.isBlank()) {
            kmsKeyId = null;
        }
        return Optional.of(new ResolvedEncryption(sseVal, kmsKeyId));
    }

    private Mono<Boolean> resolveBucketBlocksSseC(ServerWebExchange exchange, String bucketName) {
        if (bucketService == null) {
            return Mono.just(false);
        }
        return S3ReactiveAuthorizationManager.resolveMemoizedBucket(exchange, bucketService, bucketName)
            .map(bucketOpt -> bucketOpt
                .map(b -> b.bucketConfig() != null
                    && b.bucketConfig().getEncryptionConfiguration()
                        .map(c -> "blocked:SSE-C".equals(c.ruleId()))
                        .orElse(false))
                .orElse(false));
    }

    static java.util.List<String> stripPresignedQueryParameters(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return java.util.List.of();
        }
        java.util.List<String> remaining = new java.util.ArrayList<>();
        for (String pair : rawQuery.split("&")) {
            if (pair.isBlank()) {
                continue;
            }
            int eq = pair.indexOf('=');
            String name = (eq >= 0 ? pair.substring(0, eq) : pair).toLowerCase(Locale.ROOT);
            if (name.startsWith("x-amz-")
                    || name.equals("x-magrathea-max-content-length")
                    || name.startsWith("response-")) {
                continue;
            }
            remaining.add(pair);
        }
        return remaining;
    }

    private static Mono<Void> rejectInvalidCustomerEncryption(
            ServerWebExchange exchange, S3CustomerEncryptionSupport.HeaderValidationOutcome outcome) {
        if (HttpMethod.HEAD.equals(exchange.getRequest().getMethod())) {
            exchange.getResponse().setStatusCode(HttpStatus.BAD_REQUEST);
            return exchange.getResponse().setComplete();
        }
        return S3XmlErrorResponse.write(
            exchange, HttpStatus.BAD_REQUEST, outcome.errorCode(), outcome.errorMessage());
    }

    private static boolean selectsStoragePolicyCrypt(ServerWebExchange exchange) {
        String storageClass = exchange.getRequest().getHeaders().getFirst("x-amz-storage-class");
        if (storageClass == null || storageClass.isBlank()) {
            return false;
        }
        String upper = storageClass.toUpperCase(Locale.ROOT);
        return upper.contains("CRYPT") || upper.contains("PARANOID");
    }

    private Mono<Optional<ResolvedEncryption>> resolveDefaultEncryption(
            ServerWebExchange exchange, String bucketName) {
        if (isEncryptedBucket(bucketName)) {
            return Mono.just(Optional.of(new ResolvedEncryption("AES256", null)));
        }
        if (bucketService == null) {
            return Mono.just(Optional.empty());
        }
        return S3ReactiveAuthorizationManager.resolveMemoizedBucket(exchange, bucketService, bucketName)
            .map(bucketOpt -> {
                if (bucketOpt.isEmpty() || bucketOpt.get().bucketConfig() == null) {
                    return Optional.<ResolvedEncryption>empty();
                }
                return bucketOpt.get().bucketConfig().getEncryptionConfiguration()
                    .filter(BucketEncryptionConfiguration::hasEncryption)
                    .map(S3ServerSideEncryptionWebFilter::toResolvedEncryption);
            });
    }

    private static ResolvedEncryption toResolvedEncryption(BucketEncryptionConfiguration cfg) {
        String rawAlgo = cfg.algorithm();
        String sseHeader = (rawAlgo != null && ("aws:kms".equalsIgnoreCase(rawAlgo) || "AWS_KMS".equalsIgnoreCase(rawAlgo)))
            ? "aws:kms"
            : "AES256";
        String kmsKeyId = cfg.kmsKeyId() != null && !cfg.kmsKeyId().isBlank() ? cfg.kmsKeyId() : null;
        return new ResolvedEncryption(sseHeader, kmsKeyId);
    }

    private Mono<Void> encryptCustomerPut(
            ServerWebExchange exchange,
            WebFilterChain chain,
            RequestResource resource,
            S3CustomerEncryptionSupport.ValidatedCustomerKey customerKey) {
        PlaintextMeasurements measurements = PlaintextMeasurements.streaming();
        long declaredPlaintextLength = exchange.getRequest().getHeaders().getContentLength();
        long encryptedContentLength = declaredPlaintextLength >= 0
            ? keyManagementService.encryptedCustomerStreamLength(declaredPlaintextLength)
            : -1L;
        var requestBuilder = exchange.getRequest().mutate()
            .uri(exchange.getRequest().getURI())
            .headers(headers -> {
                if (encryptedContentLength >= 0) {
                    headers.setContentLength(encryptedContentLength);
                } else {
                    headers.remove(HttpHeaders.CONTENT_LENGTH);
                }
                // Strip raw customer key from mutated downstream request headers so handlers
                // can never accidentally serialize or log it.
                headers.remove(S3CustomerEncryptionSupport.HDR_KEY);
            });
        var originalRequest = requestBuilder.build();
        Flux<DataBuffer> plaintextBody = exchange.getRequest().getBody();
        var decoratedRequest = new ServerHttpRequestDecorator(originalRequest) {
            @Override
            public Flux<DataBuffer> getBody() {
                return Flux.using(
                    () -> openInspectionChannel(resource),
                    inspectionChannel -> keyManagementService.encryptCustomerObjectStream(
                            resource.bucket(),
                            resource.key(),
                            customerKey.secretKey(),
                            customerKey.md5Bytes(),
                            plaintextBody,
                            exchange.getResponse().bufferFactory(),
                            measurements::update,
                            inspectionChannel == null ? null : chunk -> appendInspectionChunk(inspectionChannel, chunk))
                        .doOnComplete(measurements::finish),
                    S3ServerSideEncryptionWebFilter::closeInspectionChannel);
            }
        };
        ServerWebExchange securedExchange = exchange.mutate().request(decoratedRequest).build();
        securedExchange.getAttributes().put(PLAINTEXT_MEASUREMENTS_ATTRIBUTE, measurements);
        securedExchange.getAttributes().put(
            S3CustomerEncryptionSupport.ENCRYPTED_SSEC_KEY_MD5_ATTRIBUTE, customerKey.md5Base64());
        return chain.filter(securedExchange)
            .then(recordEncryptionAudit(resource, "SSE-C"));
    }

    private Mono<Void> encryptPut(ServerWebExchange exchange, WebFilterChain chain,
                                  RequestResource resource, ResolvedEncryption resolvedEncryption) {
        PlaintextMeasurements measurements = PlaintextMeasurements.streaming();
        long declaredPlaintextLength = exchange.getRequest().getHeaders().getContentLength();
        long encryptedContentLength = declaredPlaintextLength >= 0
            ? keyManagementService.encryptedStreamLength(declaredPlaintextLength)
            : -1L;
        String existingSse = exchange.getRequest().getHeaders().getFirst("x-amz-server-side-encryption");
        String effectiveSse = (existingSse != null && !existingSse.isBlank())
            ? existingSse : resolvedEncryption.sseAlgorithm();
        String existingKms = exchange.getRequest().getHeaders()
            .getFirst("x-amz-server-side-encryption-aws-kms-key-id");
        String effectiveKms = (existingKms != null && !existingKms.isBlank())
            ? existingKms : resolvedEncryption.kmsKeyId();
        var requestBuilder = exchange.getRequest().mutate()
            .uri(exchange.getRequest().getURI())
            .headers(headers -> {
                if (encryptedContentLength >= 0) {
                    headers.setContentLength(encryptedContentLength);
                } else {
                    headers.remove(HttpHeaders.CONTENT_LENGTH);
                }
                headers.set("x-amz-server-side-encryption", effectiveSse);
                if (effectiveKms != null && !effectiveKms.isBlank()) {
                    headers.set("x-amz-server-side-encryption-aws-kms-key-id", effectiveKms);
                }
            });
        var originalRequest = requestBuilder.build();
        Flux<DataBuffer> plaintextBody = exchange.getRequest().getBody();
        var decoratedRequest = new ServerHttpRequestDecorator(originalRequest) {
            @Override
            public Flux<DataBuffer> getBody() {
                return Flux.using(
                    () -> openInspectionChannel(resource),
                    inspectionChannel -> keyManagementService.encryptObjectStream(
                            resource.bucket(),
                            resource.key(),
                            plaintextBody,
                            exchange.getResponse().bufferFactory(),
                            measurements::update,
                            inspectionChannel == null ? null : chunk -> appendInspectionChunk(inspectionChannel, chunk))
                        .doOnComplete(measurements::finish),
                    S3ServerSideEncryptionWebFilter::closeInspectionChannel);
            }
        };
        ServerWebExchange securedExchange = exchange.mutate().request(decoratedRequest).build();
        securedExchange.getAttributes().put(PLAINTEXT_MEASUREMENTS_ATTRIBUTE, measurements);
        securedExchange.getAttributes().put(ENCRYPTED_AT_REST_ATTRIBUTE, Boolean.TRUE);
        return chain.filter(securedExchange)
            .then(recordEncryptionAudit(resource, "SSE-S3"));
    }

    private Mono<Void> decryptGet(ServerWebExchange exchange, WebFilterChain chain,
                                  RequestResource resource) {
        boolean staticEncryptedBucket = isEncryptedBucket(resource.bucket());
        var decoratedResponse = new ServerHttpResponseDecorator(exchange.getResponse()) {
            @Override
            public Mono<Void> writeWith(Publisher<? extends DataBuffer> body) {
                String internalMarker = getHeaders().getFirst(INTERNAL_SSE_METADATA_KEY);
                getHeaders().remove(INTERNAL_SSE_METADATA_KEY);
                if (Boolean.TRUE.equals(exchange.getAttribute(ALREADY_DECRYPTED_ATTRIBUTE))) {
                    return super.writeWith(body);
                }
                boolean markedAtRestEncrypted = "1".equals(internalMarker);
                String sseHeader = getHeaders().getFirst("x-amz-server-side-encryption");
                boolean validSseHeader = "AES256".equalsIgnoreCase(sseHeader)
                    || "aws:kms".equalsIgnoreCase(sseHeader)
                    || "aws:kms:dsse".equalsIgnoreCase(sseHeader);
                if (getStatusCode() == null
                        || (getStatusCode().value() != HttpStatus.OK.value()
                            && getStatusCode().value() != HttpStatus.PARTIAL_CONTENT.value())
                        || !validSseHeader
                        || (!staticEncryptedBucket && !markedAtRestEncrypted)) {
                    return super.writeWith(body);
                }
                Flux<DataBuffer> decryptedStream = keyManagementService.decryptObjectStream(
                    resource.bucket(),
                    resource.key(),
                    Flux.from(body),
                    bufferFactory());
                return super.writeWith(decryptedStream);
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

    private Mono<Void> recordEncryptionAudit(RequestResource resource, String encryptionMode) {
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
                encryptionMode
            )))
            .then();
    }

    private boolean isEncryptedBucket(String bucket) {
        S3SecurityProperties.BucketRule rule = properties.bucketRule(bucket);
        return rule != null && rule.isDefaultSseS3();
    }

    private FileChannel openInspectionChannel(RequestResource resource) {
        if (properties.getEncryptedInspectionRoot() == null || properties.getEncryptedInspectionRoot().isBlank()) {
            return null;
        }
        try {
            Path root = Path.of(properties.getEncryptedInspectionRoot());
            Path file = root.resolve(resource.bucket()).resolve(resource.key());
            Files.createDirectories(file.getParent());
            return FileChannel.open(file,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open encrypted inspection copy", e);
        }
    }

    private static void appendInspectionChunk(FileChannel channel, byte[] chunk) {
        try {
            ByteBuffer buf = ByteBuffer.wrap(chunk);
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write encrypted inspection chunk", e);
        }
    }

    private static void closeInspectionChannel(FileChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close encrypted inspection copy", e);
        }
    }

    public static final class PlaintextMeasurements {
        private final AtomicLong streamedLength = new AtomicLong();
        private final MessageDigest md5;
        private final AtomicBoolean finished = new AtomicBoolean();
        private volatile long finalLength;
        private volatile String finalEtag;

        public PlaintextMeasurements(long length, String etag) {
            this.md5 = null;
            this.finished.set(true);
            this.finalLength = length;
            this.finalEtag = etag;
        }

        private PlaintextMeasurements() {
            try {
                this.md5 = MessageDigest.getInstance("MD5");
            } catch (NoSuchAlgorithmException failure) {
                throw new IllegalStateException("MD5 unavailable", failure);
            }
        }

        public static PlaintextMeasurements streaming() {
            return new PlaintextMeasurements();
        }

        public void update(byte[] chunk) {
            streamedLength.addAndGet(chunk.length);
            md5.update(chunk);
        }

        public void finish() {
            if (finished.compareAndSet(false, true)) {
                finalLength = streamedLength.get();
                finalEtag = "\"" + HexFormat.of().formatHex(md5.digest()) + "\"";
            }
        }

        public long length() {
            return finished.get() ? finalLength : streamedLength.get();
        }

        public String etag() {
            finish();
            return finalEtag;
        }
    }

    private record ResolvedEncryption(String sseAlgorithm, String kmsKeyId) {
    }

    private record RequestResource(String bucket, String key) {
        static RequestResource from(ServerWebExchange exchange) {
            String rawPath = exchange.getRequest().getURI().getRawPath();
            if (rawPath == null || rawPath.isEmpty()) {
                return new RequestResource("", "");
            }
            int len = rawPath.length();
            int start = 0;
            while (start < len && rawPath.charAt(start) == '/') {
                start++;
            }
            if (start >= len) {
                return new RequestResource("", "");
            }
            int slash = rawPath.indexOf('/', start);
            if (slash < 0) {
                return new RequestResource(rawPath.substring(start), "");
            }
            String bucket = rawPath.substring(start, slash);
            int keyStart = slash + 1;
            while (keyStart < len && rawPath.charAt(keyStart) == '/') {
                keyStart++;
            }
            if (keyStart >= len) {
                return new RequestResource(bucket, "");
            }
            return new RequestResource(bucket, rawPath.substring(keyStart));
        }
    }
}
