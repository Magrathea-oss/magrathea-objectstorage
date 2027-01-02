package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Opt-in background S3 Lifecycle expiration engine (Wave G).
 *
 * <p>Activated only when {@code s3.lifecycle.debug-interval-seconds > 0} (default {@code 0} = disabled),
 * treating {@code 1 Day = debugIntervalSeconds} seconds. Executes:</p>
 * <ul>
 *   <li>{@code AbortIncompleteMultipartUpload}</li>
 *   <li>{@code NoncurrentVersionExpiration} (including {@code NewerNoncurrentVersions}, size/tag filters,
 *       and Object Lock legal-hold/retention protection)</li>
 *   <li>{@code Expiration} ({@code Days}, {@code Date}, size/tag filters)</li>
 *   <li>{@code ExpiredObjectDeleteMarker} cleanup once a delete marker is the sole remaining version</li>
 * </ul>
 */
public final class S3LifecycleExpirationEngine implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(S3LifecycleExpirationEngine.class);
    private static final long SWEEP_PERIOD_MS = 400L;

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final ReactiveMultipartUploadService multipartUploadService;
    private final S3MultipartPartStore partStore;
    private final S3ObjectAclStore aclStore;
    private final long debugIntervalSeconds;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final ScheduledExecutorService scheduler;

    public S3LifecycleExpirationEngine(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartUploadService,
            S3MultipartPartStore partStore,
            S3ObjectAclStore aclStore,
            long debugIntervalSeconds) {
        this.bucketService = bucketService;
        this.objectService = objectService;
        this.multipartUploadService = multipartUploadService;
        this.partStore = partStore;
        this.aclStore = aclStore;
        this.debugIntervalSeconds = debugIntervalSeconds;
        if (debugIntervalSeconds > 0) {
            this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "s3-lifecycle-expiration");
                t.setDaemon(true);
                return t;
            });
            this.scheduler.scheduleWithFixedDelay(this::runSweepSafe, SWEEP_PERIOD_MS, SWEEP_PERIOD_MS, TimeUnit.MILLISECONDS);
            log.info("S3LifecycleExpirationEngine started with debugIntervalSeconds={}", debugIntervalSeconds);
        } else {
            this.scheduler = null;
        }
    }

    @Override
    public void destroy() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    private void runSweepSafe() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        try {
            sweepAllBuckets().block(Duration.ofSeconds(10));
        } catch (Throwable ex) {
            log.debug("S3 lifecycle sweep encountered error: {}", ex.toString());
        } finally {
            running.set(false);
        }
    }

    private Mono<Void> sweepAllBuckets() {
        Instant now = Instant.now();
        return bucketService.findAllBuckets()
            .filter(b -> b.bucketConfig() != null
                && b.bucketConfig().getLifecycleConfiguration().isPresent())
            .concatMap(b -> sweepBucket(b, now).onErrorResume(ex -> Mono.empty()))
            .then();
    }

    private Mono<Void> sweepBucket(Bucket bucket, Instant now) {
        var lcOpt = bucket.bucketConfig().getLifecycleConfiguration();
        if (lcOpt.isEmpty() || lcOpt.get().rules() == null || lcOpt.get().rules().isEmpty()) {
            return Mono.empty();
        }
        List<BucketLifecycleConfiguration.LifecycleRule> enabledRules = lcOpt.get().rules().stream()
            .filter(r -> "Enabled".equals(r.status()))
            .toList();
        if (enabledRules.isEmpty()) {
            return Mono.empty();
        }
        Map<String, S3BucketConfigHandler.LifecycleRuleExtra> extrasById = new HashMap<>();
        for (var ex : S3BucketConfigHandler.lifecycleExtrasForBucket(bucket.name())) {
            extrasById.put(ex.id(), ex);
        }
        return expireMultipartUploads(bucket, enabledRules, now)
            .then(expireBucketObjectsAndVersions(bucket, enabledRules, extrasById, now));
    }

    private Mono<Void> expireMultipartUploads(
            Bucket bucket,
            List<BucketLifecycleConfiguration.LifecycleRule> enabledRules,
            Instant now) {
        if (multipartUploadService == null) {
            return Mono.empty();
        }
        List<BucketLifecycleConfiguration.LifecycleRule> mpuRules = enabledRules.stream()
            .filter(r -> r.abortIncompleteMultipartUpload() != null
                && r.abortIncompleteMultipartUpload().daysAfterInitiation() != null)
            .toList();
        if (mpuRules.isEmpty()) {
            return Mono.empty();
        }
        return multipartUploadService.findByBucket(Bucket.Id.of(bucket.name()))
            .filter(MultipartUpload::isActive)
            .concatMap(upload -> {
                String key = upload.key().key();
                Instant initiated = upload.initiated() != null ? upload.initiated() : now;
                long ageSeconds = Duration.between(initiated, now).getSeconds();
                for (var rule : mpuRules) {
                    if (!matchesPrefix(rule, key)) {
                        continue;
                    }
                    long days = parseLongOrNegative(rule.abortIncompleteMultipartUpload().daysAfterInitiation());
                    if (days > 0 && ageSeconds >= days * debugIntervalSeconds) {
                        Mono<Void> cleanup = partStore != null ? partStore.deleteUpload(upload) : Mono.empty();
                        return multipartUploadService.saveUpload(upload.withAborted())
                            .then(cleanup)
                            .onErrorResume(ex -> Mono.empty());
                    }
                }
                return Mono.empty();
            })
            .then();
    }

    private Mono<Void> expireBucketObjectsAndVersions(
            Bucket bucket,
            List<BucketLifecycleConfiguration.LifecycleRule> enabledRules,
            Map<String, S3BucketConfigHandler.LifecycleRuleExtra> extrasById,
            Instant now) {
        return collectAllVersions(bucket.name())
            .flatMap(allEntries -> {
                if (allEntries.isEmpty()) {
                    return Mono.empty();
                }
                Map<String, List<ObjectVersionEntry>> byKey = new LinkedHashMap<>();
                Map<String, java.util.Set<String>> seenVerByKey = new HashMap<>();
                for (var entry : allEntries) {
                    String k = entry.key().key();
                    String vid = entry.versionId() != null ? entry.versionId() : "null";
                    if (seenVerByKey.computeIfAbsent(k, ignored -> new java.util.HashSet<>()).add(vid)) {
                        byKey.computeIfAbsent(k, ignored -> new ArrayList<>()).add(entry);
                    }
                }
                return Flux.fromIterable(byKey.entrySet())
                    .concatMap(kv -> processKeyVersions(bucket, kv.getKey(), kv.getValue(), enabledRules, extrasById, now)
                        .onErrorResume(ex -> Mono.empty()))
                    .then();
            });
    }

    private Mono<List<ObjectVersionEntry>> collectAllVersions(String bucketName) {
        List<ObjectVersionEntry> acc = new ArrayList<>();
        return collectPage(bucketName, "", "", acc);
    }

    private Mono<List<ObjectVersionEntry>> collectPage(
            String bucketName, String keyMarker, String versionIdMarker, List<ObjectVersionEntry> acc) {
        return objectService.listObjectVersionsPage(
                new S3ObjectVersionPageQuery(
                    bucketName, "", keyMarker, versionIdMarker, 1000, List.of(S3InternalObjectKeys.PREFIX)))
            .flatMap(page -> {
                acc.addAll(page.entries());
                if (page.truncated() && page.nextKeyMarker() != null && !page.nextKeyMarker().isEmpty()) {
                    return collectPage(
                        bucketName,
                        page.nextKeyMarker(),
                        page.nextVersionIdMarker() != null ? page.nextVersionIdMarker() : "",
                        acc);
                }
                return Mono.just(acc);
            });
    }

    private Mono<Void> processKeyVersions(
            Bucket bucket,
            String key,
            List<ObjectVersionEntry> rawEntries,
            List<BucketLifecycleConfiguration.LifecycleRule> enabledRules,
            Map<String, S3BucketConfigHandler.LifecycleRuleExtra> extrasById,
            Instant now) {
        List<ObjectVersionEntry> sorted = new ArrayList<>(rawEntries.size());
        for (var e : rawEntries) {
            if (e.latest()) {
                sorted.add(e);
            }
        }
        for (var e : rawEntries) {
            if (!e.latest()) {
                sorted.add(e);
            }
        }

        ObjectVersionEntry current = sorted.getFirst();
        List<ObjectVersionEntry> noncurrent = sorted.size() > 1
            ? new ArrayList<>(sorted.subList(1, sorted.size()))
            : new ArrayList<>();

        List<ObjectVersionEntry> toDeleteNoncurrent = new ArrayList<>();
        List<ObjectVersionEntry> remainingNoncurrent = new ArrayList<>();

        for (int ncIdx = 0; ncIdx < noncurrent.size(); ncIdx++) {
            ObjectVersionEntry entry = noncurrent.get(ncIdx);
            ObjectVersionEntry immediatelyNewer = ncIdx == 0 ? current : noncurrent.get(ncIdx - 1);
            Instant becameNoncurrentAt = immediatelyNewer.lastModified() != null
                ? immediatelyNewer.lastModified().toInstant()
                : (entry.lastModified() != null ? entry.lastModified().toInstant() : now);
            long noncurrentAgeSeconds = Math.max(0L, Duration.between(becameNoncurrentAt, now).getSeconds());

            boolean expired = false;
            for (var rule : enabledRules) {
                if (rule.noncurrentVersionExpiration() == null) {
                    continue;
                }
                if (!matchesPrefix(rule, key)) {
                    continue;
                }
                var extra = extrasById.get(rule.id());
                if (extra != null && extra.newerNoncurrentVersions() != null
                        && ncIdx < extra.newerNoncurrentVersions()) {
                    continue;
                }
                if (!entry.deleteMarker() && !matchesSizeAndTags(entry, extra)) {
                    continue;
                }
                long ncDays = parseLongOrNegative(rule.noncurrentVersionExpiration().noncurrentDays());
                if (ncDays >= 0 && noncurrentAgeSeconds >= ncDays * debugIntervalSeconds) {
                    expired = true;
                    break;
                }
            }
            if (expired) {
                toDeleteNoncurrent.add(entry);
            } else {
                remainingNoncurrent.add(entry);
            }
        }

        // Delete eligible noncurrent versions (respecting Object Lock)
        List<ObjectVersionEntry> actuallyKeptNoncurrent = new ArrayList<>(remainingNoncurrent);
        Mono<Void> noncurrentPhase = Flux.fromIterable(toDeleteNoncurrent)
            .concatMap(entry -> isObjectLockProtected(entry)
                .flatMap(locked -> {
                    if (locked) {
                        actuallyKeptNoncurrent.add(entry);
                        return Mono.empty();
                    }
                    return objectService.deleteObjectVersioned(entry.key(), entry.versionId())
                        .onErrorResume(ex -> Mono.empty())
                        .then();
                }))
            .then();

        return noncurrentPhase.then(Mono.defer(() -> {
            // Current object expiration
            if (!current.deleteMarker()) {
                Instant created = current.lastModified() != null ? current.lastModified().toInstant() : now;
                long ageSeconds = Math.max(0L, Duration.between(created, now).getSeconds());
                for (var rule : enabledRules) {
                    var exp = rule.expiration();
                    if (exp == null || (exp.days() == null && exp.date() == null)) {
                        continue;
                    }
                    if (!matchesPrefix(rule, key)) {
                        continue;
                    }
                    var extra = extrasById.get(rule.id());
                    if (!matchesSizeAndTags(current, extra)) {
                        continue;
                    }
                    boolean due = false;
                    if (exp.days() != null && !exp.days().isBlank()) {
                        long days = parseLongOrNegative(exp.days());
                        if (days > 0 && ageSeconds >= days * debugIntervalSeconds) {
                            due = true;
                        }
                    } else if (exp.date() != null && !exp.date().isBlank()) {
                        Instant targetDate = parseIsoMidnight(exp.date());
                        if (targetDate != null && !now.isBefore(targetDate)) {
                            due = true;
                        }
                    }
                    if (due) {
                        boolean unversioned = !bucket.versioningEnabled()
                            && (aclStore == null || !aclStore.isVersioningConfigured(bucket.name()));
                        Mono<Boolean> lockCheck = unversioned ? isObjectLockProtected(current) : Mono.just(false);
                        return lockCheck.flatMap(locked -> {
                            if (locked) {
                                return Mono.empty();
                            }
                            return objectService.deleteObjectVersioned(current.key(), null)
                                .onErrorResume(ex -> Mono.empty())
                                .then();
                        });
                    }
                }
                return Mono.empty();
            }

            // Sole remaining delete marker cleanup
            if (actuallyKeptNoncurrent.isEmpty()) {
                Instant dmCreated = current.lastModified() != null ? current.lastModified().toInstant() : now;
                long dmAgeSeconds = Math.max(0L, Duration.between(dmCreated, now).getSeconds());
                for (var rule : enabledRules) {
                    var exp = rule.expiration();
                    if (exp == null || !matchesPrefix(rule, key)) {
                        continue;
                    }
                    var extra = extrasById.get(rule.id());
                    boolean hasTagOrSizeFilter = extra != null
                        && ((extra.requiredTags() != null && !extra.requiredTags().isEmpty())
                            || extra.objectSizeGreaterThan() != null
                            || extra.objectSizeLessThan() != null);
                    boolean expireByFlag = Boolean.TRUE.equals(exp.expiredObjectDeleteMarker());
                    boolean expireByDays = false;
                    if (!expireByFlag && exp.days() != null && !exp.days().isBlank() && !hasTagOrSizeFilter) {
                        long days = parseLongOrNegative(exp.days());
                        if (days > 0 && dmAgeSeconds >= days * debugIntervalSeconds) {
                            expireByDays = true;
                        }
                    }
                    if (expireByFlag || expireByDays) {
                        return objectService.deleteObjectVersioned(current.key(), current.versionId())
                            .onErrorResume(ex -> Mono.empty())
                            .then();
                    }
                }
            }
            return Mono.empty();
        }));
    }

    private Mono<Boolean> isObjectLockProtected(ObjectVersionEntry entry) {
        if (entry.deleteMarker()) {
            return Mono.just(false);
        }
        ObjectKey storageKey = entry.versionId() != null && !entry.versionId().isBlank() && !"null".equals(entry.versionId())
            ? S3WebSupport.versionScopedObjectLockKey(entry.key(), entry.versionId())
            : entry.key();
        return objectService.getObjectLegalHold(storageKey.bucket(), storageKey)
            .map(hold -> hold.status())
            .filter(Boolean::booleanValue)
            .switchIfEmpty(Mono.defer(() -> objectService.getObjectLockConfiguration(storageKey.bucket(), storageKey)
                .map(cfg -> cfg.retention().appliedAt().plus(cfg.retention().duration()).isAfter(Instant.now()))))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }

    private static boolean matchesPrefix(BucketLifecycleConfiguration.LifecycleRule rule, String key) {
        String prefix = rule.prefix();
        return prefix == null || prefix.isEmpty() || key.startsWith(prefix);
    }

    private static boolean matchesSizeAndTags(
            ObjectVersionEntry entry, S3BucketConfigHandler.LifecycleRuleExtra extra) {
        if (extra == null) {
            return true;
        }
        if (extra.objectSizeGreaterThan() != null && !(entry.size() > extra.objectSizeGreaterThan())) {
            return false;
        }
        if (extra.objectSizeLessThan() != null && !(entry.size() < extra.objectSizeLessThan())) {
            return false;
        }
        if (extra.requiredTags() != null && !extra.requiredTags().isEmpty()) {
            Map<String, String> tags = entry.objectTags() != null ? entry.objectTags() : Map.of();
            for (var req : extra.requiredTags().entrySet()) {
                if (!req.getValue().equals(tags.get(req.getKey()))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static long parseLongOrNegative(String raw) {
        if (raw == null || raw.isBlank()) {
            return -1L;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException ex) {
            return -1L;
        }
    }

    private static Instant parseIsoMidnight(String raw) {
        if (raw == null || raw.length() < 10) {
            return null;
        }
        try {
            return LocalDate.parse(raw.trim().substring(0, 10))
                .atStartOfDay(ZoneOffset.UTC)
                .toInstant();
        } catch (Exception ex) {
            return null;
        }
    }
}
