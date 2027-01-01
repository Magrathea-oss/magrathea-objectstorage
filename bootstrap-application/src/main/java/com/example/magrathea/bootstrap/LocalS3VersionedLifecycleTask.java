package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.service.LifecycleExpirationPolicy;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration.LifecycleRule;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.reactive.application.service.ReactiveMultipartUploadService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Clock;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Calendar-owned lifecycle maintenance for versioned S3 buckets and incomplete multipart uploads:
 * <ul>
 *   <li>Current-version {@code Expiration} on versioned buckets inserts a Delete Marker instead of permanently erasing bytes.</li>
 *   <li>{@code NoncurrentVersionExpiration} permanently removes noncurrent versions whose age since superseding exceeds {@code NoncurrentDays} (respecting Object Lock).</li>
 *   <li>{@code ExpiredObjectDeleteMarker} removes Delete Markers that are the sole remaining version for a key.</li>
 *   <li>{@code AbortIncompleteMultipartUpload} aborts active multipart uploads exceeding {@code DaysAfterInitiation}.</li>
 * </ul>
 */
public final class LocalS3VersionedLifecycleTask implements SystemHealthTask {

    private static final String TASK_ID = "local-s3-versioned-lifecycle";

    private final BucketQueryRepository buckets;
    private final ReactiveObjectService objectService;
    private final ReactiveMultipartUploadService multipartUploadService;
    private final S3MultipartPartStore partStore;
    private final LifecycleExpirationPolicy policy;
    private final Clock clock;

    public LocalS3VersionedLifecycleTask(
            BucketQueryRepository buckets,
            ReactiveObjectService objectService,
            ReactiveMultipartUploadService multipartUploadService,
            S3MultipartPartStore partStore,
            LifecycleExpirationPolicy policy,
            Clock clock) {
        this.buckets = Objects.requireNonNull(buckets, "buckets must not be null");
        this.objectService = Objects.requireNonNull(objectService, "objectService must not be null");
        this.multipartUploadService = Objects.requireNonNull(multipartUploadService, "multipartUploadService must not be null");
        this.partStore = Objects.requireNonNull(partStore, "partStore must not be null");
        this.policy = Objects.requireNonNull(policy, "policy must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 45;
    }

    @Override
    public Mono<Result> run(Context context) {
        Objects.requireNonNull(context, "context must not be null");
        if (context.foregroundBusy()) {
            return Mono.just(Result.deferred(TASK_ID, "FOREGROUND_PRESSURE"));
        }
        Instant now = clock.instant();
        AtomicLong scanned = new AtomicLong();
        AtomicLong deleted = new AtomicLong();
        AtomicLong skipped = new AtomicLong();
        AtomicLong failed = new AtomicLong();

        return buckets.findAll()
            .concatMap(bucket -> processBucket(bucket, now, scanned, deleted, skipped, failed, context.maximumDeletions()))
            .then(Mono.fromSupplier(() -> new Result(
                TASK_ID,
                failed.get() == 0 ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                scanned.get(), 0, deleted.get(), skipped.get(), 0,
                failed.get(), 0, false,
                failed.get() == 0 ? "NONE" : "VersionedLifecycleFailure",
                "NONE")))
            .onErrorResume(error -> Mono.just(Result.failure(TASK_ID, error)));
    }

    private Mono<Void> processBucket(
            Bucket bucket,
            Instant now,
            AtomicLong scanned,
            AtomicLong deleted,
            AtomicLong skipped,
            AtomicLong failed,
            int maxDeletions) {
        List<LifecycleRule> rules = bucket.bucketConfig() == null
            ? List.of()
            : bucket.bucketConfig().getLifecycleConfiguration()
                .map(cfg -> cfg.rules() == null ? List.<LifecycleRule>of() : cfg.rules())
                .orElseGet(List::of);
        if (rules.isEmpty()) {
            return Mono.empty();
        }
        Mono<Void> versionedPass = bucket.versioningEnabled()
            ? processVersionedObjects(bucket, rules, now, scanned, deleted, skipped, failed, maxDeletions)
            : Mono.empty();
        Mono<Void> multipartPass = processIncompleteMultipartUploads(
            bucket, rules, now, scanned, deleted, skipped, failed, maxDeletions);
        return versionedPass.then(multipartPass);
    }

    private Mono<Void> processVersionedObjects(
            Bucket bucket,
            List<LifecycleRule> rules,
            Instant now,
            AtomicLong scanned,
            AtomicLong deleted,
            AtomicLong skipped,
            AtomicLong failed,
            int maxDeletions) {
        // Stream version entries in bounded pages via listObjectVersions (backed by 1000-entry
        // cursor pages) and flush each key's history as soon as the key transitions, keeping
        // lifecycle memory O(versions-of-one-key) instead of O(versions-of-entire-bucket).
        return Mono.defer(() -> {
            String[] currentKey = new String[]{null};
            List<ObjectVersionEntry> currentHistory = new ArrayList<>();
            return objectService.listObjectVersions(bucket.name(), "")
                .concatMap(entry -> {
                    if (deleted.get() >= maxDeletions) {
                        return Mono.empty();
                    }
                    String key = entry.key().key();
                    if (currentKey[0] == null || currentKey[0].equals(key)) {
                        currentKey[0] = key;
                        currentHistory.add(entry);
                        return Mono.empty();
                    }
                    String finishedKey = currentKey[0];
                    List<ObjectVersionEntry> finishedVersions = List.copyOf(currentHistory);
                    currentKey[0] = key;
                    currentHistory.clear();
                    currentHistory.add(entry);
                    return processKeyHistory(
                        bucket, finishedKey, finishedVersions, rules, now,
                        scanned, deleted, skipped, failed, maxDeletions);
                })
                .then(Mono.defer(() -> {
                    if (currentKey[0] == null || currentHistory.isEmpty() || deleted.get() >= maxDeletions) {
                        return Mono.empty();
                    }
                    return processKeyHistory(
                        bucket, currentKey[0], List.copyOf(currentHistory), rules, now,
                        scanned, deleted, skipped, failed, maxDeletions);
                }));
        });
    }

    private Mono<Void> processKeyHistory(
            Bucket bucket,
            String keyName,
            List<ObjectVersionEntry> versions,
            List<LifecycleRule> rules,
            Instant now,
            AtomicLong scanned,
            AtomicLong deleted,
            AtomicLong skipped,
            AtomicLong failed,
            int maxDeletions) {
        if (versions.isEmpty() || deleted.get() >= maxDeletions) {
            return Mono.empty();
        }
        ObjectKey objectKey = ObjectKey.of(bucket.name(), keyName);

        // 1. ExpiredObjectDeleteMarker: sole remaining version is a Delete Marker.
        if (versions.size() == 1 && versions.get(0).deleteMarker()) {
            scanned.incrementAndGet();
            boolean removeDm = rules.stream()
                .anyMatch(rule -> policy.isExpiredObjectDeleteMarkerRule(rule, keyName));
            if (!removeDm) {
                skipped.incrementAndGet();
                return Mono.empty();
            }
            return objectService.deleteObjectVersioned(objectKey, versions.get(0).versionId())
                .doOnSuccess(ignored -> deleted.incrementAndGet())
                .onErrorResume(err -> {
                    failed.incrementAndGet();
                    return Mono.empty();
                })
                .then();
        }

        // 2. NoncurrentVersionExpiration: permanently remove due noncurrent versions (respecting Object Lock).
        List<String> dueNoncurrentIds = new ArrayList<>();
        for (int i = 1; i < versions.size(); i++) {
            scanned.incrementAndGet();
            ObjectVersionEntry noncurrent = versions.get(i);
            ZonedDateTime becameNoncurrentAt = versions.get(i - 1).lastModified();
            boolean expired = rules.stream().anyMatch(rule ->
                policy.isNoncurrentVersionExpired(rule, keyName, becameNoncurrentAt, now));
            if (expired) {
                dueNoncurrentIds.add(noncurrent.versionId());
            } else {
                skipped.incrementAndGet();
            }
        }

        Mono<Void> deleteNoncurrents = dueNoncurrentIds.isEmpty()
            ? Mono.empty()
            : Flux.fromIterable(dueNoncurrentIds)
                .concatMap(vid -> {
                    if (deleted.get() >= maxDeletions) {
                        return Mono.empty();
                    }
                    return isVersionProtectedByObjectLock(objectKey, vid, now).flatMap(locked -> {
                        if (Boolean.TRUE.equals(locked)) {
                            skipped.incrementAndGet();
                            return Mono.empty();
                        }
                        return objectService.deleteObjectVersioned(objectKey, vid)
                            .doOnSuccess(ignored -> deleted.incrementAndGet())
                            .onErrorResume(err -> {
                                failed.incrementAndGet();
                                return Mono.empty();
                            })
                            .then();
                    });
                })
                .then();

        // 3. Current-version Expiration on versioned bucket -> inserts a Delete Marker.
        ObjectVersionEntry latest = versions.get(0);
        Mono<Void> expireCurrent = Mono.defer(() -> {
            if (latest.deleteMarker() || deleted.get() >= maxDeletions) {
                return Mono.empty();
            }
            scanned.incrementAndGet();
            boolean currentExpired = rules.stream().anyMatch(rule ->
                policy.isExpired(rule, keyName, latest.lastModified(), now));
            if (!currentExpired) {
                skipped.incrementAndGet();
                return Mono.empty();
            }
            return objectService.deleteObjectVersioned(objectKey, null)
                .doOnSuccess(ignored -> deleted.incrementAndGet())
                .onErrorResume(err -> {
                    failed.incrementAndGet();
                    return Mono.empty();
                })
                .then();
        });

        return deleteNoncurrents.then(expireCurrent);
    }

    private Mono<Void> processIncompleteMultipartUploads(
            Bucket bucket,
            List<LifecycleRule> rules,
            Instant now,
            AtomicLong scanned,
            AtomicLong deleted,
            AtomicLong skipped,
            AtomicLong failed,
            int maxDeletions) {
        boolean hasAbortRule = rules.stream()
            .anyMatch(r -> "Enabled".equals(r.status()) && r.abortIncompleteMultipartUpload() != null);
        if (!hasAbortRule) {
            return Mono.empty();
        }
        return multipartUploadService.findByBucket(Bucket.Id.of(bucket.name()))
            .filter(MultipartUpload::isActive)
            .concatMap(upload -> {
                if (deleted.get() >= maxDeletions) {
                    return Mono.empty();
                }
                scanned.incrementAndGet();
                boolean due = rules.stream().anyMatch(rule ->
                    policy.isIncompleteMultipartUploadExpired(
                        rule, upload.key().key(), upload.initiated(), now));
                if (!due) {
                    skipped.incrementAndGet();
                    return Mono.empty();
                }
                return multipartUploadService.saveUpload(upload.withAborted())
                    .then(partStore.deleteUpload(upload))
                    .doOnSuccess(ignored -> deleted.incrementAndGet())
                    .onErrorResume(err -> {
                        failed.incrementAndGet();
                        return Mono.empty();
                    });
            })
            .then();
    }

    private Mono<Boolean> isVersionProtectedByObjectLock(ObjectKey key, String versionId, Instant now) {
        if (versionId != null && !versionId.isBlank() && !"null".equals(versionId)) {
            ObjectKey versionKey = ObjectKey.of(
                key.bucket(), "__magrathea_internal__/ver-lock/" + versionId + "/" + key.key());
            return isProtectedByObjectLock(versionKey, now)
                .flatMap(locked -> Boolean.TRUE.equals(locked)
                    ? Mono.just(true)
                    : isProtectedByObjectLock(key, now));
        }
        return isProtectedByObjectLock(key, now);
    }

    private Mono<Boolean> isProtectedByObjectLock(ObjectKey key, Instant now) {
        return objectService.getObjectLegalHold(key.bucket(), key)
            .map(hold -> hold.status())
            .filter(Boolean::booleanValue)
            .switchIfEmpty(Mono.defer(() -> objectService.getObjectLockConfiguration(key.bucket(), key)
                .map(lock -> lock.retention().appliedAt().plus(lock.retention().duration()).isAfter(now))))
            .defaultIfEmpty(false)
            .onErrorReturn(false);
    }
}
