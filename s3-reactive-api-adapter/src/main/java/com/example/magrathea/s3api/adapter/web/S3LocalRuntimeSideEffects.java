package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.BucketInventoryConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketInventoryTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketJournalTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetadataConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetadataTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketNotificationConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Local runtime execution for S3 Bucket Event Notifications (HTTP/HTTPS webhooks and local
 * event-sink buckets), S3 Metadata Journal &amp; Inventory Tables, and S3 Bucket Inventory reports.
 */
public final class S3LocalRuntimeSideEffects {

    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();
    private static final ConditionalWritePrecondition UNCONDITIONAL =
        new ConditionalWritePrecondition(null, null);
    private static final int MAX_JOURNAL_BYTES = 4 * 1024 * 1024;
    private static final HttpClient WEBHOOK_CLIENT = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(3))
        .build();

    private S3LocalRuntimeSideEffects() {
    }

    public static Mono<Void> recordObjectMutation(
            Bucket sourceBucket,
            String s3EventName,
            String operation,
            String objectKey,
            String versionId,
            long size,
            String etag,
            String storageClass,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        if (sourceBucket == null || bucketService == null || objectService == null) {
            return Mono.empty();
        }
        if (isInternalArtifactKey(objectKey)) {
            return Mono.empty();
        }
        if (!hasAnyMutationSideEffect(sourceBucket)) {
            return Mono.empty();
        }
        return bucketService.findByName(sourceBucket.name())
            .defaultIfEmpty(sourceBucket)
            .flatMap(freshBucket -> dispatchNotifications(
                    freshBucket, s3EventName, objectKey, versionId, size, etag, bucketService, objectService)
                .then(recordMetadataTables(
                    freshBucket, s3EventName, operation, objectKey, versionId, size, etag, storageClass,
                    bucketService, objectService))
                .then(materializeInventoryForBucket(freshBucket, bucketService, objectService)))
            .onErrorResume(ignored -> Mono.empty());
    }

    private static boolean hasAnyMutationSideEffect(Bucket bucket) {
        BucketConfig cfg = bucket.bucketConfig();
        if (cfg == null) {
            return false;
        }
        BucketNotificationConfiguration notif = cfg.getNotificationConfiguration().orElse(null);
        if (notif != null && notif.hasNotification()) {
            return true;
        }
        if (!activeMetadataTableRules(cfg).isEmpty()
                && (isMetadataJournalActive(cfg) || isMetadataInventoryActive(cfg))) {
            return true;
        }
        for (BucketInventoryConfiguration inv : cfg.getAllInventoryConfigurations().values()) {
            if (inv != null && inv.enabled()) {
                return true;
            }
        }
        return false;
    }

    public static Mono<Void> materializeInventoryForBucket(
            Bucket sourceBucket,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        if (sourceBucket == null || sourceBucket.bucketConfig() == null
                || bucketService == null || objectService == null) {
            return Mono.empty();
        }
        List<BucketInventoryConfiguration> activeConfigs = sourceBucket.bucketConfig()
            .getAllInventoryConfigurations()
            .values()
            .stream()
            .filter(BucketInventoryConfiguration::enabled)
            .toList();
        if (activeConfigs.isEmpty()) {
            return Mono.empty();
        }
        return collectLiveObjects(sourceBucket.name(), objectService)
            .flatMap(objects -> Flux.fromIterable(activeConfigs)
                .concatMap(cfg -> writeSingleInventoryReport(
                    sourceBucket.name(), cfg, objects, bucketService, objectService))
                .then())
            .onErrorResume(ignored -> Mono.empty());
    }

    public static Mono<Void> materializeMetadataInventoryForBucket(
            Bucket sourceBucket,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        if (sourceBucket == null || sourceBucket.bucketConfig() == null
                || bucketService == null || objectService == null) {
            return Mono.empty();
        }
        BucketConfig cfg = sourceBucket.bucketConfig();
        if (!isMetadataInventoryActive(cfg)) {
            return Mono.empty();
        }
        List<BucketMetadataTableConfiguration.MetadataTableRule> tableRules = activeMetadataTableRules(cfg);
        if (tableRules.isEmpty()) {
            return Mono.empty();
        }
        return collectLiveObjects(sourceBucket.name(), objectService)
            .flatMap(objects -> Flux.fromIterable(tableRules)
                .concatMap(rule -> writeMetadataInventorySnapshot(
                    sourceBucket.name(), rule, objects, bucketService, objectService))
                .then())
            .onErrorResume(ignored -> Mono.empty());
    }

    // ─────────────────────────────────────────────────────
    //  1. Bucket Event Notifications (Webhooks & Local Bucket Sinks)
    // ─────────────────────────────────────────────────────

    private static Mono<Void> dispatchNotifications(
            Bucket sourceBucket,
            String s3EventName,
            String objectKey,
            String versionId,
            long size,
            String etag,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        BucketConfig cfg = sourceBucket.bucketConfig();
        if (cfg == null) {
            return Mono.empty();
        }
        BucketNotificationConfiguration notif = cfg.getNotificationConfiguration().orElse(null);
        if (notif == null || !notif.hasNotification()) {
            return Mono.empty();
        }
        List<BucketNotificationConfiguration.NotificationEvent> matches =
            notif.matchingEvents(s3EventName, objectKey);
        if (matches.isEmpty()) {
            return Mono.empty();
        }
        Instant now = Instant.now();
        String cleanEtag = normalizeEtag(etag);
        String payloadJson = buildS3EventV21Json(
            sourceBucket.name(), s3EventName, objectKey, versionId, size, cleanEtag, now);

        List<String> targets = new ArrayList<>();
        for (var ev : matches) {
            if (ev.topicArn() != null && !ev.topicArn().isBlank()) {
                targets.add(ev.topicArn().trim());
            }
            if (ev.queueArn() != null && !ev.queueArn().isBlank()) {
                targets.add(ev.queueArn().trim());
            }
            if (ev.lambdaArn() != null && !ev.lambdaArn().isBlank()) {
                targets.add(ev.lambdaArn().trim());
            }
        }
        return Flux.fromIterable(targets)
            .concatMap(target -> deliverNotificationTarget(
                target, sourceBucket.name(), s3EventName, payloadJson, now, bucketService, objectService))
            .then();
    }

    private static Mono<Void> deliverNotificationTarget(
            String target,
            String sourceBucketName,
            String s3EventName,
            String payloadJson,
            Instant now,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        String webhookUrl = extractWebhookUrl(target);
        if (webhookUrl != null) {
            return Mono.fromCompletionStage(() -> {
                HttpRequest req = HttpRequest.newBuilder(URI.create(webhookUrl))
                    .timeout(Duration.ofSeconds(3))
                    .header("Content-Type", "application/json")
                    .header("X-Magrathea-S3-Event", s3EventName)
                    .POST(HttpRequest.BodyPublishers.ofString(payloadJson, StandardCharsets.UTF_8))
                    .build();
                return WEBHOOK_CLIENT.sendAsync(req, HttpResponse.BodyHandlers.discarding());
            }).then().onErrorResume(ignored -> Mono.empty());
        }

        BucketSinkTarget sink = resolveBucketSink(target);
        if (sink == null) {
            return Mono.empty();
        }
        return bucketService.findByName(sink.bucketName())
            .flatMap(destBucket -> {
                String prefix = sink.prefix().isEmpty() ? "_notifications/" : sink.prefix();
                if (!prefix.endsWith("/")) {
                    prefix = prefix + "/";
                }
                String destKey = prefix + sourceBucketName + "/"
                    + now.toEpochMilli() + "-" + UUID.randomUUID() + ".json";
                return writeInternalBytes(
                    sink.bucketName(),
                    destKey,
                    "application/json",
                    payloadJson.getBytes(StandardCharsets.UTF_8),
                    objectService);
            })
            .onErrorResume(ignored -> Mono.empty());
    }

    private static String extractWebhookUrl(String target) {
        if (target.startsWith("http://") || target.startsWith("https://")) {
            return target;
        }
        int httpIdx = target.indexOf("http://");
        if (httpIdx < 0) {
            httpIdx = target.indexOf("https://");
        }
        return httpIdx > 0 ? target.substring(httpIdx) : null;
    }

    private record BucketSinkTarget(String bucketName, String prefix) {}

    private static BucketSinkTarget resolveBucketSink(String target) {
        String rest = null;
        if (target.startsWith("arn:aws:s3:::")) {
            rest = target.substring("arn:aws:s3:::".length());
        } else if (target.startsWith("arn:magrathea:bucket:::")) {
            rest = target.substring("arn:magrathea:bucket:::".length());
        } else if (target.startsWith("arn:aws:sqs:") || target.startsWith("arn:aws:sns:")) {
            int lastColon = target.lastIndexOf(':');
            if (lastColon > 0 && lastColon + 1 < target.length()) {
                rest = target.substring(lastColon + 1);
            }
        }
        if (rest == null || rest.isBlank()) {
            return null;
        }
        int slash = rest.indexOf('/');
        if (slash < 0) {
            return new BucketSinkTarget(rest.trim(), "");
        }
        return new BucketSinkTarget(rest.substring(0, slash).trim(), rest.substring(slash + 1).trim());
    }

    private static String buildS3EventV21Json(
            String bucketName,
            String eventName,
            String objectKey,
            String versionId,
            long size,
            String etag,
            Instant eventTime) {
        String normalizedEvent = eventName.startsWith("s3:") ? eventName.substring(3) : eventName;
        StringBuilder sb = new StringBuilder(384);
        sb.append("{\"Records\":[{")
            .append("\"eventVersion\":\"2.1\",")
            .append("\"eventSource\":\"aws:s3\",")
            .append("\"awsRegion\":\"us-east-1\",")
            .append("\"eventTime\":\"").append(jsonEscape(eventTime.toString())).append("\",")
            .append("\"eventName\":\"").append(jsonEscape(normalizedEvent)).append("\",")
            .append("\"s3\":{")
            .append("\"s3SchemaVersion\":\"1.0\",")
            .append("\"bucket\":{\"name\":\"").append(jsonEscape(bucketName))
            .append("\",\"arn\":\"arn:aws:s3:::").append(jsonEscape(bucketName)).append("\"},")
            .append("\"object\":{\"key\":\"").append(jsonEscape(objectKey == null ? "" : objectKey)).append("\",")
            .append("\"size\":").append(Math.max(0L, size));
        if (etag != null && !etag.isBlank()) {
            sb.append(",\"eTag\":\"").append(jsonEscape(etag)).append("\"");
        }
        if (versionId != null && !versionId.isBlank()) {
            sb.append(",\"versionId\":\"").append(jsonEscape(versionId)).append("\"");
        }
        sb.append("}}}]}");
        return sb.toString();
    }

    // ─────────────────────────────────────────────────────
    //  2. S3 Metadata Journal & Inventory Tables (+ KA-3 Table-Store Bridge Hook)
    // ─────────────────────────────────────────────────────

    public interface MetadataTableCatalogSink {
        record JournalEvent(
                String sourceBucket,
                String eventName,
                String operation,
                String objectKey,
                String versionId,
                long sizeBytes,
                String etag,
                String storageClass,
                Instant timestamp) {}

        record InventoryRow(
                String sourceBucket,
                String objectKey,
                String versionId,
                boolean isLatest,
                long sizeBytes,
                String etag,
                String storageClass,
                Instant lastModified) {}

        Mono<Void> onJournalRecord(String targetTableBucketOrDatabase, String tableName, JournalEvent event);

        Mono<Void> onInventorySnapshot(
                String targetTableBucketOrDatabase,
                String tableName,
                List<InventoryRow> rows,
                Instant snapshotTime);
    }

    public interface WanReplicationSink {
        Mono<Void> enqueueRemotePut(
                String sourceBucket,
                String objectKey,
                String remoteDestination,
                String destinationStorageClass);

        Mono<Void> enqueueRemoteDelete(
                String sourceBucket,
                String objectKey,
                String remoteDestination);
    }

    public interface ColdTierRehydrationSink {
        Mono<Void> rehydrateIfColdStub(Bucket bucket, S3Object object);
    }

    private static volatile MetadataTableCatalogSink metadataTableCatalogSink;
    private static volatile WanReplicationSink defaultWanReplicationSink;
    private static volatile ColdTierRehydrationSink defaultColdTierRehydrationSink;
    private static final Map<ReactiveObjectService, WanReplicationSink> WAN_SINKS_BY_SERVICE =
        new java.util.concurrent.ConcurrentHashMap<>();
    private static final Map<ReactiveObjectService, ColdTierRehydrationSink> COLD_SINKS_BY_SERVICE =
        new java.util.concurrent.ConcurrentHashMap<>();

    public static void registerMetadataTableCatalogSink(MetadataTableCatalogSink sink) {
        metadataTableCatalogSink = sink;
    }

    public static void registerWanReplicationSink(WanReplicationSink sink) {
        defaultWanReplicationSink = sink;
    }

    public static void registerWanReplicationSink(ReactiveObjectService objectService, WanReplicationSink sink) {
        if (objectService != null) {
            if (sink == null) {
                WAN_SINKS_BY_SERVICE.remove(objectService);
            } else {
                WAN_SINKS_BY_SERVICE.put(objectService, sink);
            }
        }
        defaultWanReplicationSink = sink;
    }

    public static void registerColdTierRehydrationSink(ColdTierRehydrationSink sink) {
        defaultColdTierRehydrationSink = sink;
    }

    public static void registerColdTierRehydrationSink(
            ReactiveObjectService objectService, ColdTierRehydrationSink sink) {
        if (objectService != null) {
            if (sink == null) {
                COLD_SINKS_BY_SERVICE.remove(objectService);
            } else {
                COLD_SINKS_BY_SERVICE.put(objectService, sink);
            }
        }
        defaultColdTierRehydrationSink = sink;
    }

    public static boolean isRemoteWanReplicationDestination(String rawDest) {
        if (rawDest == null) {
            return false;
        }
        String trimmed = rawDest.trim();
        return trimmed.startsWith("http://")
            || trimmed.startsWith("https://")
            || trimmed.startsWith("arn:magrathea:s3-wan::");
    }

    public static Mono<Void> enqueueWanPutIfSinkPresent(
            ReactiveObjectService objectService,
            String sourceBucket,
            String objectKey,
            String remoteDestination,
            String destinationStorageClass) {
        WanReplicationSink sink = objectService != null
            ? WAN_SINKS_BY_SERVICE.getOrDefault(objectService, defaultWanReplicationSink)
            : defaultWanReplicationSink;
        if (sink == null) {
            return Mono.empty();
        }
        return sink.enqueueRemotePut(sourceBucket, objectKey, remoteDestination, destinationStorageClass);
    }

    public static Mono<Void> enqueueWanDeleteIfConfigured(
            ReactiveObjectService objectService,
            Bucket sourceBucket,
            String objectKey,
            boolean incomingWanReplica) {
        if (incomingWanReplica || sourceBucket == null || sourceBucket.bucketConfig() == null) {
            return Mono.empty();
        }
        WanReplicationSink sink = objectService != null
            ? WAN_SINKS_BY_SERVICE.getOrDefault(objectService, defaultWanReplicationSink)
            : defaultWanReplicationSink;
        if (sink == null) {
            return Mono.empty();
        }
        var replOpt = sourceBucket.bucketConfig().getReplicationConfiguration();
        if (replOpt.isEmpty() || replOpt.get().rules() == null) {
            return Mono.empty();
        }
        return Flux.fromIterable(replOpt.get().rules())
            .filter(r -> "Enabled".equalsIgnoreCase(r.status()))
            .filter(r -> r.prefix() == null || r.prefix().isEmpty() || objectKey.startsWith(r.prefix()))
            .filter(r -> isRemoteWanReplicationDestination(r.destinationBucket()))
            .concatMap(r -> sink.enqueueRemoteDelete(sourceBucket.name(), objectKey, r.destinationBucket()))
            .then();
    }

    public static Mono<Void> rehydrateColdStubIfPresent(
            ReactiveObjectService objectService, Bucket bucket, S3Object object) {
        if (object == null || object.userMetadata() == null
                || !"1".equals(object.userMetadata().get("x-magrathea-internal-cold-stub"))) {
            return Mono.empty();
        }
        ColdTierRehydrationSink sink = objectService != null
            ? COLD_SINKS_BY_SERVICE.getOrDefault(objectService, defaultColdTierRehydrationSink)
            : defaultColdTierRehydrationSink;
        if (sink == null) {
            return Mono.empty();
        }
        return sink.rehydrateIfColdStub(bucket, object);
    }

    private static Mono<Void> recordMetadataTables(
            Bucket sourceBucket,
            String s3EventName,
            String operation,
            String objectKey,
            String versionId,
            long size,
            String etag,
            String storageClass,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        BucketConfig cfg = sourceBucket.bucketConfig();
        if (cfg == null) {
            return Mono.empty();
        }
        List<BucketMetadataTableConfiguration.MetadataTableRule> tableRules = activeMetadataTableRules(cfg);
        if (tableRules.isEmpty()) {
            return Mono.empty();
        }
        boolean journalActive = isMetadataJournalActive(cfg);
        boolean inventoryActive = isMetadataInventoryActive(cfg);
        if (!journalActive && !inventoryActive) {
            return Mono.empty();
        }
        Instant now = Instant.now();
        String journalLine = buildJournalLineJson(
            sourceBucket.name(), s3EventName, operation, objectKey, versionId, size, etag, storageClass, now);

        Mono<Void> journalMono = journalActive
            ? Flux.fromIterable(tableRules)
                .concatMap(rule -> appendJournalTableRecord(
                        sourceBucket.name(), rule, journalLine, now, bucketService, objectService)
                    .then(forwardJournalToTableStore(
                        sourceBucket.name(), rule, s3EventName, operation, objectKey,
                        versionId, size, etag, storageClass, now)))
                .then()
            : Mono.empty();

        Mono<Void> inventoryMono = inventoryActive
            ? collectLiveObjects(sourceBucket.name(), objectService)
                .flatMap(objects -> Flux.fromIterable(tableRules)
                    .concatMap(rule -> writeMetadataInventorySnapshot(
                            sourceBucket.name(), rule, objects, bucketService, objectService)
                        .then(forwardInventoryToTableStore(sourceBucket.name(), rule, objects, now)))
                    .then())
            : Mono.empty();

        return journalMono.then(inventoryMono);
    }

    private static Mono<Void> forwardJournalToTableStore(
            String sourceBucketName,
            BucketMetadataTableConfiguration.MetadataTableRule rule,
            String eventName,
            String operation,
            String objectKey,
            String versionId,
            long size,
            String etag,
            String storageClass,
            Instant now) {
        MetadataTableCatalogSink sink = metadataTableCatalogSink;
        if (sink == null || (objectKey != null && isInternalArtifactKey(objectKey))) {
            return Mono.empty();
        }
        String target = (rule.metadataTableDatabase() == null || rule.metadataTableDatabase().isBlank())
            ? sourceBucketName : rule.metadataTableDatabase().trim();
        return sink.onJournalRecord(
                target,
                rule.metadataTableName().trim(),
                new MetadataTableCatalogSink.JournalEvent(
                    sourceBucketName,
                    eventName == null ? "s3:ObjectCreated:Put" : eventName,
                    operation == null ? "PUT" : operation,
                    objectKey == null ? "" : objectKey,
                    versionId == null ? "" : versionId,
                    size,
                    normalizeEtag(etag),
                    storageClass == null ? "STANDARD" : storageClass,
                    now))
            .onErrorResume(ignored -> Mono.empty());
    }

    private static Mono<Void> forwardInventoryToTableStore(
            String sourceBucketName,
            BucketMetadataTableConfiguration.MetadataTableRule rule,
            List<S3Object> liveObjects,
            Instant now) {
        MetadataTableCatalogSink sink = metadataTableCatalogSink;
        if (sink == null) {
            return Mono.empty();
        }
        String target = (rule.metadataTableDatabase() == null || rule.metadataTableDatabase().isBlank())
            ? sourceBucketName : rule.metadataTableDatabase().trim();
        List<MetadataTableCatalogSink.InventoryRow> rows = liveObjects.stream()
            .filter(o -> !isInternalArtifactKey(o.key().key()))
            .map(o -> new MetadataTableCatalogSink.InventoryRow(
                sourceBucketName,
                o.key().key(),
                "",
                true,
                o.size(),
                normalizeEtag(o.etag()),
                o.storageClass() == null ? "STANDARD" : o.storageClass(),
                o.createdAt() == null ? now : o.createdAt().toInstant()))
            .toList();
        return sink.onInventorySnapshot(target, rule.metadataTableName().trim(), rows, now)
            .onErrorResume(ignored -> Mono.empty());
    }

    private static List<BucketMetadataTableConfiguration.MetadataTableRule> activeMetadataTableRules(BucketConfig cfg) {
        var metaCfgOpt = cfg.getMetadataConfiguration();
        if (metaCfgOpt.isPresent() && !metaCfgOpt.get().rules().isEmpty()) {
            boolean anyEnabled = metaCfgOpt.get().rules().stream()
                .anyMatch(r -> r != null && "ENABLED".equalsIgnoreCase(r.status()));
            if (!anyEnabled) {
                return List.of();
            }
        }
        return cfg.getMetadataTableConfiguration()
            .map(BucketMetadataTableConfiguration::rules)
            .orElse(List.of())
            .stream()
            .filter(r -> r != null && (r.status() == null || "ENABLED".equalsIgnoreCase(r.status()))
                && r.metadataTableName() != null && !r.metadataTableName().isBlank())
            .toList();
    }

    private static boolean isMetadataJournalActive(BucketConfig cfg) {
        var jrnOpt = cfg.getJournalTableConfiguration();
        if (jrnOpt.isPresent()) {
            return jrnOpt.get().enabled();
        }
        return cfg.getMetadataConfiguration()
            .map(BucketMetadataConfiguration::rules)
            .orElse(List.of())
            .stream()
            .anyMatch(r -> r != null && "ENABLED".equalsIgnoreCase(r.status())
                && (r.metadataResourceSubtype() == null || "JOURNAL".equalsIgnoreCase(r.metadataResourceSubtype())));
    }

    private static boolean isMetadataInventoryActive(BucketConfig cfg) {
        var invOpt = cfg.getInventoryTableConfiguration();
        if (invOpt.isPresent()) {
            return invOpt.get().enabled();
        }
        return cfg.getMetadataConfiguration()
            .map(BucketMetadataConfiguration::rules)
            .orElse(List.of())
            .stream()
            .anyMatch(r -> r != null && "ENABLED".equalsIgnoreCase(r.status())
                && "INVENTORY".equalsIgnoreCase(r.metadataResourceSubtype()));
    }

    private static String resolveTableBucket(String sourceBucketName, BucketMetadataTableConfiguration.MetadataTableRule rule) {
        String db = rule.metadataTableDatabase();
        if (db == null || db.isBlank()) {
            return sourceBucketName;
        }
        String trimmed = db.trim();
        return trimmed.startsWith("arn:aws:s3:::")
            ? trimmed.substring("arn:aws:s3:::".length())
            : trimmed;
    }

    private static Mono<Void> appendJournalTableRecord(
            String sourceBucketName,
            BucketMetadataTableConfiguration.MetadataTableRule rule,
            String journalLine,
            Instant now,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        String targetBucket = resolveTableBucket(sourceBucketName, rule);
        String tableName = rule.metadataTableName().trim();
        String eventKey = "_metadata-tables/" + tableName + "/journal/events/"
            + now.toEpochMilli() + "-" + UUID.randomUUID() + ".jsonl";
        String latestKey = "_metadata-tables/" + tableName + "/journal/latest.jsonl";

        return bucketService.findByName(targetBucket)
            .flatMap(b -> writeInternalBytes(
                    targetBucket,
                    eventKey,
                    "application/x-ndjson",
                    (journalLine + "\n").getBytes(StandardCharsets.UTF_8),
                    objectService)
                .then(readExistingUtf8(targetBucket, latestKey, objectService))
                .flatMap(existing -> {
                    String combined = existing.isEmpty()
                        ? (journalLine + "\n")
                        : (existing.endsWith("\n") ? existing + journalLine + "\n" : existing + "\n" + journalLine + "\n");
                    return writeInternalBytes(
                        targetBucket,
                        latestKey,
                        "application/x-ndjson",
                        combined.getBytes(StandardCharsets.UTF_8),
                        objectService);
                }))
            .onErrorResume(ignored -> Mono.empty());
    }

    private static Mono<Void> writeMetadataInventorySnapshot(
            String sourceBucketName,
            BucketMetadataTableConfiguration.MetadataTableRule rule,
            List<S3Object> liveObjects,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        String targetBucket = resolveTableBucket(sourceBucketName, rule);
        String tableName = rule.metadataTableName().trim();
        String jsonlKey = "_metadata-tables/" + tableName + "/inventory/latest.jsonl";
        String csvKey = "_metadata-tables/" + tableName + "/inventory/latest.csv";

        StringBuilder jsonl = new StringBuilder();
        StringBuilder csv = new StringBuilder("bucket,key,versionId,isLatest,size,eTag,storageClass\n");
        for (S3Object obj : liveObjects) {
            if (isInternalArtifactKey(obj.key().key())) {
                continue;
            }
            String cleanEtag = normalizeEtag(obj.etag());
            String sc = obj.storageClass() == null ? "STANDARD" : obj.storageClass();
            jsonl.append("{\"recordType\":\"INVENTORY\",")
                .append("\"bucket\":\"").append(jsonEscape(sourceBucketName)).append("\",")
                .append("\"key\":\"").append(jsonEscape(obj.key().key())).append("\",")
                .append("\"isLatest\":true,")
                .append("\"size\":").append(obj.size()).append(",")
                .append("\"eTag\":\"").append(jsonEscape(cleanEtag)).append("\",")
                .append("\"storageClass\":\"").append(jsonEscape(sc)).append("\"}\n");
            csv.append(csvEscape(sourceBucketName)).append(",")
                .append(csvEscape(obj.key().key())).append(",,true,")
                .append(obj.size()).append(",")
                .append(csvEscape(cleanEtag)).append(",")
                .append(csvEscape(sc)).append("\n");
        }
        return bucketService.findByName(targetBucket)
            .flatMap(b -> writeInternalBytes(
                    targetBucket, jsonlKey, "application/x-ndjson",
                    jsonl.toString().getBytes(StandardCharsets.UTF_8), objectService)
                .then(writeInternalBytes(
                    targetBucket, csvKey, "text/csv",
                    csv.toString().getBytes(StandardCharsets.UTF_8), objectService)))
            .onErrorResume(ignored -> Mono.empty());
    }

    private static String buildJournalLineJson(
            String bucketName,
            String eventName,
            String operation,
            String objectKey,
            String versionId,
            long size,
            String etag,
            String storageClass,
            Instant now) {
        return "{\"recordType\":\"JOURNAL\","
            + "\"bucket\":\"" + jsonEscape(bucketName) + "\","
            + "\"key\":\"" + jsonEscape(objectKey == null ? "" : objectKey) + "\","
            + "\"versionId\":\"" + jsonEscape(versionId == null ? "" : versionId) + "\","
            + "\"operation\":\"" + jsonEscape(operation == null ? "" : operation) + "\","
            + "\"eventName\":\"" + jsonEscape(eventName == null ? "" : eventName) + "\","
            + "\"size\":" + Math.max(0L, size) + ","
            + "\"eTag\":\"" + jsonEscape(normalizeEtag(etag)) + "\","
            + "\"storageClass\":\"" + jsonEscape(storageClass == null ? "STANDARD" : storageClass) + "\","
            + "\"eventTime\":\"" + jsonEscape(now.toString()) + "\"}";
    }

    // ─────────────────────────────────────────────────────
    //  3. S3 Bucket Inventory Reports (CSV/JSON + manifest.json + manifest.checksum)
    // ─────────────────────────────────────────────────────

    private static Mono<Void> writeSingleInventoryReport(
            String sourceBucketName,
            BucketInventoryConfiguration cfg,
            List<S3Object> liveObjects,
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService) {
        String destBucket = cfg.resolvedDestinationBucket();
        if (destBucket == null || destBucket.isBlank()) {
            return Mono.empty();
        }
        String rawPrefix = cfg.destinationPrefix() == null ? "_inventory" : cfg.destinationPrefix().trim();
        while (rawPrefix.endsWith("/")) {
            rawPrefix = rawPrefix.substring(0, rawPrefix.length() - 1);
        }
        while (rawPrefix.startsWith("/")) {
            rawPrefix = rawPrefix.substring(1);
        }
        String basePrefix = (rawPrefix.isEmpty() ? "_inventory" : rawPrefix)
            + "/" + sourceBucketName + "/" + cfg.inventoryId();
        boolean jsonFormat = cfg.format() != null && "JSON".equalsIgnoreCase(cfg.format().trim());
        String dataKey = basePrefix + "/data/inventory." + (jsonFormat ? "json" : "csv");
        String manifestKey = basePrefix + "/manifest.json";
        String checksumKey = basePrefix + "/manifest.checksum";

        StringBuilder dataBuf = new StringBuilder();
        for (S3Object obj : liveObjects) {
            if (isInternalArtifactKey(obj.key().key())) {
                continue;
            }
            String cleanEtag = normalizeEtag(obj.etag());
            String sc = obj.storageClass() == null ? "STANDARD" : obj.storageClass();
            String lastMod = obj.createdAt() != null ? obj.createdAt().toString() : Instant.now().toString();
            if (jsonFormat) {
                dataBuf.append("{\"bucket\":\"").append(jsonEscape(sourceBucketName)).append("\",")
                    .append("\"key\":\"").append(jsonEscape(obj.key().key())).append("\",")
                    .append("\"isLatest\":true,")
                    .append("\"size\":").append(obj.size()).append(",")
                    .append("\"lastModifiedDate\":\"").append(jsonEscape(lastMod)).append("\",")
                    .append("\"eTag\":\"").append(jsonEscape(cleanEtag)).append("\",")
                    .append("\"storageClass\":\"").append(jsonEscape(sc)).append("\"}\n");
            } else {
                dataBuf.append(csvEscape(sourceBucketName)).append(",")
                    .append(csvEscape(obj.key().key())).append(",\"true\",")
                    .append(csvEscape(Long.toString(obj.size()))).append(",")
                    .append(csvEscape(lastMod)).append(",")
                    .append(csvEscape(cleanEtag)).append(",")
                    .append(csvEscape(sc)).append("\n");
            }
        }
        byte[] dataBytes = dataBuf.toString().getBytes(StandardCharsets.UTF_8);
        String dataMd5 = md5Hex(dataBytes);
        String manifestJson = "{\n"
            + "  \"sourceBucket\": \"" + jsonEscape(sourceBucketName) + "\",\n"
            + "  \"destinationBucket\": \"arn:aws:s3:::" + jsonEscape(destBucket) + "\",\n"
            + "  \"version\": \"2016-11-30\",\n"
            + "  \"creationTimestamp\": \"" + Instant.now().toEpochMilli() + "\",\n"
            + "  \"fileFormat\": \"" + (jsonFormat ? "JSON" : "CSV") + "\",\n"
            + "  \"fileSchema\": \"Bucket, Key, IsLatest, Size, LastModifiedDate, ETag, StorageClass\",\n"
            + "  \"files\": [\n"
            + "    {\n"
            + "      \"key\": \"" + jsonEscape(dataKey) + "\",\n"
            + "      \"size\": " + dataBytes.length + ",\n"
            + "      \"MD5checksum\": \"" + dataMd5 + "\"\n"
            + "    }\n"
            + "  ]\n"
            + "}\n";
        byte[] manifestBytes = manifestJson.getBytes(StandardCharsets.UTF_8);
        byte[] checksumBytes = (md5Hex(manifestBytes) + "\n").getBytes(StandardCharsets.UTF_8);

        return bucketService.findByName(destBucket)
            .flatMap(b -> writeInternalBytes(
                    destBucket, dataKey, jsonFormat ? "application/x-ndjson" : "text/csv",
                    dataBytes, objectService)
                .then(writeInternalBytes(
                    destBucket, manifestKey, "application/json", manifestBytes, objectService))
                .then(writeInternalBytes(
                    destBucket, checksumKey, "text/plain", checksumBytes, objectService)))
            .onErrorResume(ignored -> Mono.empty());
    }

    // ─────────────────────────────────────────────────────
    //  Shared helpers
    // ─────────────────────────────────────────────────────

    private static boolean isInternalArtifactKey(String key) {
        if (key == null) {
            return false;
        }
        return key.startsWith("_notifications/")
            || key.startsWith("_metadata-tables/")
            || key.startsWith("_inventory/")
            || key.contains("/_notifications/")
            || key.contains("/_metadata-tables/")
            || key.contains("/_inventory/");
    }

    private static Mono<List<S3Object>> collectLiveObjects(String bucketName, ReactiveObjectService objectService) {
        return objectService.findByBucket(bucketName)
            .filter(ActiveS3Object.class::isInstance)
            .sort(Comparator.comparing((S3Object o) -> o.key().key()))
            .collectList();
    }

    private static Mono<String> readExistingUtf8(String bucketName, String key, ReactiveObjectService objectService) {
        ObjectKey objKey = ObjectKey.of(bucketName, key);
        return objectService.findByBucketAndKey(objKey)
            .flatMap(found -> DataBufferUtils.join(objectService.getContent(objKey), MAX_JOURNAL_BYTES)
                .map(buf -> {
                    byte[] bytes = new byte[buf.readableByteCount()];
                    try {
                        buf.read(bytes);
                    } finally {
                        DataBufferUtils.release(buf);
                    }
                    return new String(bytes, StandardCharsets.UTF_8);
                }))
            .defaultIfEmpty("")
            .onErrorResume(ignored -> Mono.just(""));
    }

    private static Mono<Void> writeInternalBytes(
            String bucketName,
            String key,
            String contentType,
            byte[] payload,
            ReactiveObjectService objectService) {
        ObjectKey destKey = ObjectKey.of(bucketName, key);
        Flux<DataBuffer> content = Flux.defer(() ->
            Flux.just(BUFFER_FACTORY.wrap(payload.clone())));
        return objectService.saveVersionedObjectWithContent(
                destKey,
                "STANDARD",
                ObjectChecksum.of(Set.of()),
                null,
                contentType,
                payload.length,
                Map.of(),
                content,
                UNCONDITIONAL)
            .then();
    }

    private static String normalizeEtag(String etag) {
        return etag == null ? "" : etag.replace("\"", "");
    }

    private static String md5Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String jsonEscape(String s) {
        if (s == null) {
            return "";
        }
        StringBuilder out = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.toString();
    }

    private static String csvEscape(String s) {
        String v = s == null ? "" : s;
        return "\"" + v.replace("\"", "\"\"") + "\"";
    }
}
