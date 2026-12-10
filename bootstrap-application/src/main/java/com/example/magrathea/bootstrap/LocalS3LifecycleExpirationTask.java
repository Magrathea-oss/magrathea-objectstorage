package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration.LifecycleRule;
import com.example.magrathea.objectstore.domain.service.LifecycleExpirationPolicy;
import com.example.magrathea.objectstore.reactive.repository.application.BucketQueryRepository;
import com.example.magrathea.storageengine.application.port.S3LifecycleMaintenancePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemDurability;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/** Calendar-owned, bounded lifecycle expiration over current storage-engine references. */
public final class LocalS3LifecycleExpirationTask implements SystemHealthTask {

    private static final String TASK_ID = "local-s3-lifecycle-expiration";
    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME = "s3-lifecycle-expiration.cursor";

    private final S3LifecycleMaintenancePort references;
    private final BucketQueryRepository buckets;
    private final LifecycleExpirationPolicy policy;
    private final Clock clock;
    private final Path cursorPath;
    private final AtomicBoolean cursorPresent;

    public LocalS3LifecycleExpirationTask(
            S3LifecycleMaintenancePort references,
            BucketQueryRepository buckets,
            LifecycleExpirationPolicy policy,
            Clock clock,
            Path storageRoot) {
        this.references = Objects.requireNonNull(references, "references must not be null");
        this.buckets = Objects.requireNonNull(buckets, "buckets must not be null");
        this.policy = Objects.requireNonNull(policy, "policy must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.cursorPath = Objects.requireNonNull(storageRoot, "storageRoot must not be null")
                .resolve("metadata").resolve("system-health").resolve(CURSOR_FILE_NAME);
        this.cursorPresent = new AtomicBoolean(Files.isRegularFile(cursorPath));
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 40;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(true, cursorPresent.get());
    }

    @Override
    public Mono<Result> run(Context context) {
        Objects.requireNonNull(context, "context must not be null");
        return Mono.fromCallable(this::currentCursor)
                .subscribeOn(context.maintenanceScheduler())
                .flatMap(cursor -> {
                    if (context.foregroundBusy()) {
                        return Mono.just(Result.deferred(TASK_ID, "FOREGROUND_PRESSURE"));
                    }
                    return references.findPageAfter(cursor, context.maximumRecords())
                            .flatMap(page -> processPage(cursor, page, context));
                })
                .onErrorResume(failure -> Mono.just(Result.failure(TASK_ID, failure)));
    }

    private Mono<Result> processPage(
            Optional<S3LifecycleMaintenancePort.Coordinate> cursor,
            S3LifecycleMaintenancePort.Page page,
            Context context) {
        PageState state = new PageState(cursor);
        return Flux.fromIterable(page.candidates())
                .concatMap(candidate -> {
                    if (!state.admit(context)) {
                        return Mono.empty();
                    }
                    return process(candidate)
                            .flatMap(disposition -> persistCursor(candidate.coordinate(), context)
                                    .then(Mono.fromRunnable(() -> state.record(
                                            candidate, disposition,
                                            page.candidates().size(),
                                            context.maximumDeletions()))));
                }, 1)
                .then(Mono.fromCallable(() -> finishPage(state, page)))
                .subscribeOn(context.maintenanceScheduler())
                .onErrorResume(failure -> Mono.just(state.failed(failure)));
    }

    private Mono<Disposition> process(S3LifecycleMaintenancePort.Candidate candidate) {
        String bucketName = candidate.coordinate().bucket();
        String key = candidate.coordinate().key();
        return buckets.findByName(bucketName)
                .flatMap(bucket -> {
                    if (bucket.versioningEnabled()
                            || bucket.bucketConfig().getObjectLockConfiguration().isPresent()) {
                        return Mono.just(Disposition.SKIPPED);
                    }
                    List<LifecycleRule> rules = bucket.bucketConfig()
                            .getLifecycleConfiguration()
                            .map(configuration -> configuration.rules() == null
                                    ? List.<LifecycleRule>of() : configuration.rules())
                            .orElseGet(List::of);
                    boolean expired = rules.stream().anyMatch(rule -> policy.isExpired(
                            rule, key, candidate.lastModified(), clock.instant()));
                    if (!expired) {
                        return Mono.just(Disposition.SKIPPED);
                    }
                    return references.deleteIfCurrent(candidate)
                            .map(outcome -> switch (outcome) {
                                case DELETED -> Disposition.DELETED;
                                case STALE_GENERATION, RETAINED -> Disposition.SKIPPED;
                            });
                })
                .switchIfEmpty(Mono.just(Disposition.SKIPPED));
    }

    private Mono<Void> persistCursor(
            S3LifecycleMaintenancePort.Coordinate coordinate,
            Context context) {
        return Mono.<Void>fromRunnable(() -> writeCursor(coordinate))
                .subscribeOn(context.maintenanceScheduler());
    }

    private Result finishPage(PageState state, S3LifecycleMaintenancePort.Page page) {
        boolean moreInPage = state.scanned < page.candidates().size();
        boolean incomplete = state.stopped || moreInPage || page.hasMore();
        String exhaustedBudget = state.stopReason;
        if (incomplete && "NONE".equals(exhaustedBudget)) {
            exhaustedBudget = page.hasMore() ? "RECORD_LIMIT" : "DELETION_LIMIT";
        }
        if (!incomplete) {
            clearCursor();
        } else if (state.lastProcessed.isEmpty() && state.originalCursor.isEmpty()) {
            // A blocked first item has no committed continuation coordinate.
            clearCursor();
        }
        return new Result(TASK_ID,
                state.failed == 0 ? "COMPLETED" : "COMPLETED_WITH_FAILURES",
                state.scanned, 0, state.deleted, state.skipped, state.blocked,
                state.failed, 0, incomplete,
                state.failed == 0 ? "NONE" : "LifecycleMaintenanceFailure",
                incomplete ? exhaustedBudget : "NONE");
    }

    private Optional<S3LifecycleMaintenancePort.Coordinate> currentCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            cursorPresent.set(false);
            return Optional.empty();
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            if (!CURSOR_VERSION.equals(properties.getProperty("version"))) {
                throw new IllegalStateException("Unsupported S3 lifecycle cursor version");
            }
            String bucket = decode(required(properties, "bucket"));
            String key = decode(required(properties, "key"));
            cursorPresent.set(true);
            return Optional.of(new S3LifecycleMaintenancePort.Coordinate(bucket, key));
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to read S3 lifecycle cursor", failure);
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException("Malformed S3 lifecycle cursor", malformed);
        }
    }

    private void writeCursor(S3LifecycleMaintenancePort.Coordinate coordinate) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        String content = "version=" + CURSOR_VERSION + "\n"
                + "bucket=" + encode(coordinate.bucket()) + "\n"
                + "key=" + encode(coordinate.key()) + "\n";
        try {
            FileSystemDurability.createDirectoriesDurably(parent);
            FileSystemDurability.writeAndForceNew(
                    temporary, content.getBytes(StandardCharsets.UTF_8));
            FileSystemDurability.atomicReplaceAndForceParent(temporary, cursorPath);
            cursorPresent.set(true);
        } catch (IOException failure) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw new UncheckedIOException("Failed to persist S3 lifecycle cursor", failure);
        }
    }

    private void clearCursor() {
        try {
            FileSystemDurability.deleteAndForceParent(cursorPath);
            cursorPresent.set(false);
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to clear S3 lifecycle cursor", failure);
        }
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("missing lifecycle cursor field: " + key);
        }
        return value;
    }

    private enum Disposition {
        DELETED,
        SKIPPED
    }

    private static final class PageState {
        private final Optional<S3LifecycleMaintenancePort.Coordinate> originalCursor;
        private Optional<S3LifecycleMaintenancePort.Coordinate> lastProcessed = Optional.empty();
        private long scanned;
        private long deleted;
        private long skipped;
        private long blocked;
        private long failed;
        private boolean stopped;
        private String stopReason = "NONE";

        private PageState(Optional<S3LifecycleMaintenancePort.Coordinate> originalCursor) {
            this.originalCursor = originalCursor;
        }

        private boolean admit(Context context) {
            if (stopped) {
                return false;
            }
            if (context.foregroundBusy()) {
                stop("FOREGROUND_PRESSURE");
                return false;
            }
            if (!Instant.now().isBefore(context.cycleDeadline())) {
                stop("CYCLE_DEADLINE");
                return false;
            }
            if (deleted >= context.maximumDeletions()) {
                stop("DELETION_LIMIT");
                return false;
            }
            return true;
        }

        private void record(
                S3LifecycleMaintenancePort.Candidate candidate,
                Disposition disposition,
                int pageSize,
                int maximumDeletions) {
            scanned++;
            lastProcessed = Optional.of(candidate.coordinate());
            if (disposition == Disposition.DELETED) {
                deleted++;
            } else {
                skipped++;
            }
            if (deleted >= maximumDeletions && scanned < pageSize) {
                stop("DELETION_LIMIT");
            }
        }

        private void stop(String reason) {
            stopped = true;
            stopReason = reason;
        }

        private Result failed(Throwable failure) {
            failed++;
            String category = failure == null ? "UnknownFailure"
                    : failure.getClass().getSimpleName();
            return new Result(TASK_ID, "COMPLETED_WITH_FAILURES", scanned, 0,
                    deleted, skipped, blocked, failed, 0, true, category, "FAILURE");
        }
    }
}
