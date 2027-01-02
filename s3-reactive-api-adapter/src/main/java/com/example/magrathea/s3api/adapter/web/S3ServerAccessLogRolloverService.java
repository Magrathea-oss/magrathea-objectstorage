package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.security.S3AwsQueryIdentityStore;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * S3 Server Access Logging 26-field Standard log formatter and 5-second rollover buffer (Wave G).
 *
 * <p>Buckets configured via Boto3 ({@link S3ObjectAclStore#isBotoRolloverLogging(String)}) batch
 * access-log lines for 5 seconds ({@code expected_object_roll_time = 5}) per
 * {@code (targetBucket, targetPrefix, partition)} and flush them atomically on the first request
 * after the rollover window expires. Non-Boto clients retain immediate delivery.</p>
 */
public final class S3ServerAccessLogRolloverService {

    public static final String REQUEST_ID_ATTR = "magrathea.s3.requestId";
    public static final String ACL_REQUIRED_ATTR = "magrathea.s3.aclRequired";

    private static final long ROLL_TIME_MS = 5_000L;
    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();
    private static final ConditionalWritePrecondition NO_PRECONDITION =
        new ConditionalWritePrecondition(null, null);

    private static final DateTimeFormatter ACCESS_LOG_LINE_TIME =
        DateTimeFormatter.ofPattern("dd/MMM/yyyy:HH:mm:ss '+0000'", Locale.US).withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter KEY_TIMESTAMP_LOCAL =
        DateTimeFormatter.ofPattern("yyyy-MM-dd-HH-mm-ss", Locale.US);
    private static final DateTimeFormatter PARTITION_YMD_LOCAL =
        DateTimeFormatter.ofPattern("yyyy/MM/dd", Locale.US);

    private static final ConcurrentHashMap<String, RolloverBuffer> BUFFERS = new ConcurrentHashMap<>();

    private static final class RolloverBuffer {
        long openedAtMs;
        final List<String> lines = new ArrayList<>();
        String lastSourceBucket;
        String lastRawTargetBucket;
        String lastTargetBucket;
        String lastTargetPrefix;
        String lastKeyFormatXml;
        String lastSourceOwner;
    }

    private S3ServerAccessLogRolloverService() {
    }

    public static String ensureRequestId(ServerWebExchange exchange) {
        if (exchange == null) {
            return UUID.randomUUID().toString().replace("-", "").substring(0, 16).toUpperCase(Locale.ROOT);
        }
        return (String) exchange.getAttributes().computeIfAbsent(
            REQUEST_ID_ATTR,
            k -> UUID.randomUUID().toString().replace("-", "").substring(0, 16).toUpperCase(Locale.ROOT));
    }

    public static void clearForBucket(String bucketName) {
        if (bucketName == null || bucketName.isBlank()) {
            return;
        }
        BUFFERS.entrySet().removeIf(e -> {
            RolloverBuffer b = e.getValue();
            synchronized (b) {
                return bucketName.equals(b.lastSourceBucket) || bucketName.equals(b.lastTargetBucket);
            }
        });
    }

    /**
     * Checks whether {@code sourceBucket} has an expired rollover buffer ready to flush on
     * {@code PutObject}. If the target bucket policy/ACL no longer permits logging delivery,
     * returns {@code Mono.just(true)} (signalling {@code 403 AccessDenied}) while keeping the
     * buffered records intact. Otherwise flushes the expired buffer and returns {@code Mono.just(false)}.
     */
    public static Mono<Boolean> checkAndFlushExpiredOnPut(
            Bucket sourceBucket,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            S3ObjectAclStore aclStore) {
        if (sourceBucket == null || sourceBucket.bucketConfig() == null
                || bucketService == null || objectService == null
                || aclStore == null || !aclStore.isBotoRolloverLogging(sourceBucket.name())) {
            return Mono.just(false);
        }
        var logging = sourceBucket.bucketConfig().getLoggingConfiguration().orElse(null);
        if (logging == null || logging.targetBucket() == null || logging.targetBucket().isBlank()) {
            return Mono.just(false);
        }
        String rawTargetBucket = logging.targetBucket().trim();
        String targetBucketName = S3AclSupport.normalizeTenantedBucketName(rawTargetBucket);
        String targetPrefix = logging.targetPrefix() != null ? logging.targetPrefix() : "";
        String keyFormatXml = aclStore.findLoggingKeyFormat(sourceBucket.name()).orElse("");
        String bufKey = bufferKey(targetBucketName, targetPrefix, sourceBucket.name(), keyFormatXml);
        RolloverBuffer buf = BUFFERS.get(bufKey);
        if (buf == null) {
            return Mono.just(false);
        }
        long nowMs = System.currentTimeMillis();
        boolean expired;
        synchronized (buf) {
            expired = !buf.lines.isEmpty() && (nowMs - buf.openedAtMs >= ROLL_TIME_MS);
        }
        if (!expired) {
            return Mono.just(false);
        }
        String srcOwner = aclStore.findBucketOwner(sourceBucket.name()).orElse(null);
        return bucketService.findByName(targetBucketName)
            .flatMap(targetBucket -> {
                if (!S3BucketConfigHandler.isTargetLoggingPermitted(
                        targetBucket, rawTargetBucket, targetPrefix, sourceBucket.name(), srcOwner, aclStore)) {
                    return Mono.just(true);
                }
                List<String> toFlush;
                synchronized (buf) {
                    if (buf.lines.isEmpty() || (System.currentTimeMillis() - buf.openedAtMs < ROLL_TIME_MS)) {
                        return Mono.just(false);
                    }
                    toFlush = new ArrayList<>(buf.lines);
                    buf.lines.clear();
                    buf.openedAtMs = 0L;
                }
                return writeLogObject(
                        targetBucketName, targetPrefix, sourceBucket.name(), srcOwner,
                        keyFormatXml, toFlush, objectService)
                    .thenReturn(false);
            })
            .defaultIfEmpty(false);
    }

    /**
     * Records a 26-field Standard S3 Server Access Log entry for {@code sourceBucket}.
     */
    public static Mono<Void> record(
            Bucket sourceBucket,
            String s3Operation,
            ServerWebExchange exchange,
            String objectKeyOrNull,
            int httpStatus,
            String errorCodeOrNull,
            long bytesSent,
            long objectSize,
            String versionIdOrNull,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            S3ObjectAclStore aclStore) {
        if (sourceBucket == null || sourceBucket.bucketConfig() == null
                || bucketService == null || objectService == null) {
            return Mono.empty();
        }
        var logging = sourceBucket.bucketConfig().getLoggingConfiguration().orElse(null);
        if (logging == null || logging.targetBucket() == null || logging.targetBucket().isBlank()) {
            return Mono.empty();
        }
        String rawTargetBucket = logging.targetBucket().trim();
        String targetBucketName = S3AclSupport.normalizeTenantedBucketName(rawTargetBucket);
        String targetPrefix = logging.targetPrefix() != null ? logging.targetPrefix() : "";
        if (targetBucketName.equals(sourceBucket.name()) && objectKeyOrNull != null
                && !targetPrefix.isEmpty() && objectKeyOrNull.startsWith(targetPrefix)) {
            return Mono.empty();
        }

        String srcOwner = aclStore != null ? aclStore.findBucketOwner(sourceBucket.name()).orElse(null) : null;
        String keyFormatXml = aclStore != null ? aclStore.findLoggingKeyFormat(sourceBucket.name()).orElse("") : "";
        String logLine = formatStandardLogLine(
            sourceBucket, srcOwner, s3Operation, exchange, objectKeyOrNull,
            httpStatus, errorCodeOrNull, bytesSent, objectSize, versionIdOrNull);

        boolean rollover = aclStore != null && aclStore.isBotoRolloverLogging(sourceBucket.name());
        if (!rollover) {
            return bucketService.findByName(targetBucketName)
                .flatMap(target -> writeLogObject(
                    targetBucketName, targetPrefix, sourceBucket.name(), srcOwner,
                    keyFormatXml, List.of(logLine), objectService))
                .onErrorResume(ignored -> Mono.empty());
        }

        String bufKey = bufferKey(targetBucketName, targetPrefix, sourceBucket.name(), keyFormatXml);
        RolloverBuffer buf = BUFFERS.computeIfAbsent(bufKey, k -> new RolloverBuffer());
        long nowMs = System.currentTimeMillis();
        List<String> toFlush = null;
        synchronized (buf) {
            if (!buf.lines.isEmpty() && (nowMs - buf.openedAtMs >= ROLL_TIME_MS)) {
                toFlush = new ArrayList<>(buf.lines);
                buf.lines.clear();
                buf.openedAtMs = nowMs;
            } else if (buf.lines.isEmpty()) {
                buf.openedAtMs = nowMs;
            }
            buf.lines.add(logLine);
            buf.lastSourceBucket = sourceBucket.name();
            buf.lastRawTargetBucket = rawTargetBucket;
            buf.lastTargetBucket = targetBucketName;
            buf.lastTargetPrefix = targetPrefix;
            buf.lastKeyFormatXml = keyFormatXml;
            buf.lastSourceOwner = srcOwner;
        }
        if (toFlush == null || toFlush.isEmpty()) {
            return Mono.empty();
        }
        final List<String> batch = toFlush;
        return bucketService.findByName(targetBucketName)
            .flatMap(targetBucket -> {
                if (!S3BucketConfigHandler.isTargetLoggingPermitted(
                        targetBucket, rawTargetBucket, targetPrefix, sourceBucket.name(), srcOwner, aclStore)) {
                    return Mono.empty();
                }
                return writeLogObject(
                    targetBucketName, targetPrefix, sourceBucket.name(), srcOwner,
                    keyFormatXml, batch, objectService);
            })
            .onErrorResume(ignored -> Mono.empty());
    }

    private static Mono<Void> writeLogObject(
            String targetBucketName,
            String targetPrefix,
            String sourceBucketName,
            String srcOwner,
            String keyFormatXml,
            List<String> lines,
            ReactiveObjectService objectService) {
        if (lines == null || lines.isEmpty()) {
            return Mono.empty();
        }
        ZonedDateTime flushLocal = ZonedDateTime.now(ZoneId.systemDefault());
        String uniqueId = UUID.randomUUID().toString().replace("-", "").substring(0, 16).toUpperCase(Locale.ROOT);
        String logKey = buildLogObjectKey(targetPrefix, keyFormatXml, sourceBucketName, srcOwner, flushLocal, uniqueId);

        StringBuilder body = new StringBuilder(lines.size() * 160);
        for (String line : lines) {
            body.append(line);
            if (!line.endsWith("\n")) {
                body.append('\n');
            }
        }
        byte[] bytes = body.toString().getBytes(StandardCharsets.UTF_8);
        ObjectKey destKey = ObjectKey.of(targetBucketName, logKey);
        Flux<DataBuffer> content = Flux.defer(() -> Flux.just(BUFFER_FACTORY.wrap(bytes.clone())));
        return objectService.saveVersionedObjectWithContent(
                destKey, "STANDARD", ObjectChecksum.of(Set.of()),
                null, null, bytes.length, Map.of(), content, NO_PRECONDITION)
            .then()
            .onErrorResume(ignored -> Mono.empty());
    }

    private static String buildLogObjectKey(
            String targetPrefix,
            String keyFormatXml,
            String sourceBucketName,
            String srcOwner,
            ZonedDateTime flushLocal,
            String uniqueId) {
        String safePrefix = targetPrefix != null ? targetPrefix : "";
        String ts = KEY_TIMESTAMP_LOCAL.format(flushLocal);
        if (keyFormatXml != null && keyFormatXml.contains("PartitionedPrefix")) {
            String srcAccount = resolveSourceAccount(srcOwner);
            String ymd = PARTITION_YMD_LOCAL.format(flushLocal);
            return safePrefix + srcAccount + "/default/" + sourceBucketName + "/" + ymd + "/" + ts + "-" + uniqueId;
        }
        return safePrefix + ts + "-" + uniqueId;
    }

    private static String resolveSourceAccount(String srcOwner) {
        if (srcOwner == null || srcOwner.isBlank()) {
            return S3AclSupport.MAIN_IDENTITY.id();
        }
        S3AwsQueryIdentityStore idStore = S3AwsQueryIdentityStore.current();
        if (idStore != null) {
            String acct = idStore.resolveAccountIdForPrincipal(srcOwner);
            if (acct != null && !acct.isBlank()) {
                return acct;
            }
        }
        return S3AclSupport.canonicalIdFor(srcOwner);
    }

    private static String bufferKey(
            String targetBucketName, String targetPrefix, String sourceBucketName, String keyFormatXml) {
        boolean partitioned = keyFormatXml != null && keyFormatXml.contains("PartitionedPrefix");
        if (partitioned) {
            return targetBucketName + "\u0000" + targetPrefix + "\u0000" + sourceBucketName + "\u0000" + keyFormatXml;
        }
        return targetBucketName + "\u0000" + targetPrefix + "\u0000simple";
    }

    private static String formatStandardLogLine(
            Bucket sourceBucket,
            String srcOwner,
            String s3Operation,
            ServerWebExchange exchange,
            String objectKeyOrNull,
            int httpStatus,
            String errorCodeOrNull,
            long bytesSent,
            long objectSize,
            String versionIdOrNull) {
        Instant now = Instant.now();
        String bucketOwner = S3AclSupport.canonicalIdFor(srcOwner);
        String bucketName = sourceBucket.name();
        String requestDateTime = "[" + ACCESS_LOG_LINE_TIME.format(now) + "]";
        String remoteIp = "127.0.0.1";
        String requester = "-";
        String requestId = ensureRequestId(exchange);
        String method = "GET";
        String rawUri = "/";
        String referer = "-";
        String userAgent = "-";
        String sigVersion = "-";
        String authType = "-";
        String hostHeader = "-";
        String aclRequired = "-";

        if (exchange != null) {
            ServerHttpRequest req = exchange.getRequest();
            HttpHeaders headers = req.getHeaders();
            if (req.getRemoteAddress() != null && req.getRemoteAddress().getAddress() != null) {
                remoteIp = req.getRemoteAddress().getAddress().getHostAddress();
            }
            if (req.getMethod() != null) {
                method = req.getMethod().name();
            }
            rawUri = req.getURI().getRawPath()
                + (req.getURI().getRawQuery() != null ? "?" + req.getURI().getRawQuery() : "");

            String ref = headers.getFirst(HttpHeaders.REFERER);
            if (ref != null && !ref.isBlank()) {
                referer = ref;
            }
            String ua = headers.getFirst(HttpHeaders.USER_AGENT);
            if (ua != null && !ua.isBlank()) {
                userAgent = ua;
            }
            String host = headers.getFirst(HttpHeaders.HOST);
            if (host != null && !host.isBlank()) {
                hostHeader = host.trim();
            }

            String authHeader = headers.getFirst(HttpHeaders.AUTHORIZATION);
            var qp = req.getQueryParams();
            if (authHeader != null && !authHeader.isBlank()) {
                authType = "AuthHeader";
                if (authHeader.startsWith("AWS4-HMAC-SHA256")) {
                    sigVersion = "SigV4";
                } else if (authHeader.startsWith("AWS ")) {
                    sigVersion = "SigV2";
                }
            } else if (qp.containsKey("X-Amz-Signature")) {
                authType = "QueryString";
                sigVersion = "SigV4";
            } else if (qp.containsKey("Signature")) {
                authType = "QueryString";
                sigVersion = "SigV2";
            }

            Object attrPrincipalArn = exchange.getAttributes().get("magrathea.s3.authPrincipalArn");
            String principalArn = attrPrincipalArn instanceof String s && !s.isBlank()
                ? s : headers.getFirst("x-magrathea-principal-arn");
            Object attrPrincipal = exchange.getAttributes().get("magrathea.s3.authPrincipal");
            String principal = attrPrincipal instanceof String s && !s.isBlank()
                ? s : headers.getFirst("x-magrathea-principal");
            if (principalArn != null && principalArn.contains(":assumed-role/")) {
                requester = principalArn.trim();
            } else if (principal != null && !principal.isBlank() && !"anonymous".equals(principal)) {
                requester = S3AclSupport.canonicalIdFor(principal.trim());
            } else if (!"-".equals(authType) && principalArn != null && !principalArn.isBlank()) {
                requester = principalArn.trim();
            }

            if (Boolean.TRUE.equals(exchange.getAttributes().get(ACL_REQUIRED_ATTR))) {
                aclRequired = "Yes";
            }
        }

        String keyField = (objectKeyOrNull != null && !objectKeyOrNull.isBlank())
            ? sanitizeToken(objectKeyOrNull) : "-";
        String errField = (errorCodeOrNull != null && !errorCodeOrNull.isBlank())
            ? sanitizeToken(errorCodeOrNull) : "-";
        String bytesSentField = bytesSent >= 0 ? Long.toString(bytesSent) : "-";
        String objSizeField = objectSize >= 0 ? Long.toString(objectSize) : "-";
        String verField = (versionIdOrNull != null && !versionIdOrNull.isBlank())
            ? sanitizeToken(versionIdOrNull) : "-";

        return bucketOwner + " "
            + bucketName + " "
            + requestDateTime + " "
            + sanitizeToken(remoteIp) + " "
            + sanitizeToken(requester) + " "
            + sanitizeToken(requestId) + " "
            + sanitizeToken(s3Operation) + " "
            + keyField + " "
            + "\"" + sanitizeQuoted(method + " " + rawUri + " HTTP/1.1") + "\" "
            + httpStatus + " "
            + errField + " "
            + bytesSentField + " "
            + objSizeField + " "
            + "1 1 "
            + "\"" + sanitizeQuoted(referer) + "\" "
            + "\"" + sanitizeQuoted(userAgent) + "\" "
            + verField + " "
            + "- "
            + sigVersion + " "
            + "- "
            + authType + " "
            + sanitizeToken(hostHeader) + " "
            + "- "
            + "- "
            + aclRequired + "\n";
    }

    private static String sanitizeToken(String s) {
        if (s == null || s.isBlank()) {
            return "-";
        }
        return s.trim().replace(' ', '_').replace('\n', '_').replace('\r', '_');
    }

    private static String sanitizeQuoted(String s) {
        if (s == null || s.isBlank()) {
            return "-";
        }
        return s.replace("\"", "'").replace("\n", " ").replace("\r", " ");
    }
}
