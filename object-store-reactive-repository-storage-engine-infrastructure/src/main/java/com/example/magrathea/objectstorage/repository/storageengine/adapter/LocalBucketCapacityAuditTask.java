package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Timer-free bounded audit of reference-derived logical usage against capacity observations.
 *
 * <p>Only buckets present in committed latest-object references are inspected. Pages retain at
 * most the offered record count plus one continuation lookahead from the repository's ordered
 * process snapshot. A cursor binds its partial one-bucket accumulator to the exact process epoch
 * and completed logical-reference generation. Reconstruction or any intervening reference
 * mutation discards the accumulator before comparison, so a later calendar due safely restarts
 * from the first bounded page.</p>
 *
 * <p>A stable mismatch is an aggregate finding. This provider never changes used bytes, quota,
 * reservations, rejection telemetry, references, or object data and owns no execution resource.</p>
 */
public final class LocalBucketCapacityAuditTask {

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME =
            "referenced-capacity-audit.cursor";

    private final BucketCapacityAuditRepository repository;
    private final Path cursorPath;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<CapacityAuditPage> lastPage =
            new AtomicReference<>();

    public LocalBucketCapacityAuditTask(
            BucketCapacityAuditRepository repository,
            Path storageRoot) {
        this.repository = Objects.requireNonNull(
                repository, "repository must not be null");
        Path root = Objects.requireNonNull(
                storageRoot, "storageRoot must not be null");
        this.cursorPath = root.resolve("metadata").resolve("system-health")
                .resolve(CURSOR_FILE_NAME);
        this.persistedCursor = new AtomicBoolean(
                Files.isRegularFile(cursorPath));
    }

    public Mono<CapacityAuditPage> runPage(CapacityAuditBudget budget) {
        Objects.requireNonNull(budget, "budget must not be null");
        return Mono.defer(() -> {
            Optional<CapacityAuditCursor> before = currentCursor();
            Optional<BucketCapacityAuditRepository.ReferenceCoordinate> after =
                    before.map(CapacityAuditCursor::afterExclusive);
            return repository.findCapacityAuditPageAfter(
                            after, (long) budget.maximumRecords() + 1L)
                    .map(page -> inspectPage(before, page, budget));
        });
    }

    /** Constant-time evidence for task status; performs no filesystem access. */
    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal restart evidence. Operator status maps only {@link #cursorPresent()}. */
    public Optional<CapacityAuditCursor> currentCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return Optional.empty();
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            if (!CURSOR_VERSION.equals(properties.getProperty("version"))) {
                throw new IllegalStateException(
                        "Unsupported referenced-capacity audit cursor version");
            }
            BucketCapacityAuditRepository.SnapshotIdentity identity =
                    new BucketCapacityAuditRepository.SnapshotIdentity(
                            decode(required(properties, "epochBase64")),
                            nonNegativeLong(properties, "generation"));
            var after = new BucketCapacityAuditRepository.ReferenceCoordinate(
                    decode(required(properties, "afterBucketBase64")),
                    decode(required(properties, "afterKeyBase64")));
            boolean activePresent = Boolean.parseBoolean(
                    required(properties, "activeBucketPresent"));
            Optional<String> activeBucket = activePresent
                    ? Optional.of(decode(required(properties, "activeBucketBase64")))
                    : Optional.empty();
            long accumulated = nonNegativeLong(properties, "accumulatedBytes");
            boolean pendingComparison = Boolean.parseBoolean(
                    required(properties, "pendingComparison"));
            if (pendingComparison && activeBucket.isEmpty()) {
                throw new IllegalStateException(
                        "Capacity audit pending comparison has no active bucket");
            }
            persistedCursor.set(true);
            return Optional.of(new CapacityAuditCursor(
                    identity, after, activeBucket, accumulated,
                    pendingComparison));
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException(
                    "Malformed referenced-capacity audit cursor", malformed);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to read referenced-capacity audit cursor", failure);
        }
    }

    public Optional<CapacityAuditPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    private CapacityAuditPage inspectPage(
            Optional<CapacityAuditCursor> before,
            BucketCapacityAuditRepository.ReferencePage source,
            CapacityAuditBudget budget) {
        Instant startedAt = Instant.now();
        if (!source.stable() || before
                .map(cursor -> !cursor.identity().equals(source.identity()))
                .orElse(false)) {
            deleteCursor();
            CapacityAuditPage invalidated = invalidatedPage(
                    startedAt, List.of(), source.records().size(), 0);
            lastPage.set(invalidated);
            return invalidated;
        }

        PageState state = new PageState(
                source.identity(), before, source.records().size(), budget);
        if (state.pendingComparison) {
            compareActiveBucket(state);
        }

        int index = 0;
        while (index < source.records().size()
                && state.scanned < budget.maximumRecords()
                && !state.stopped()) {
            if (!admit(state)) {
                break;
            }
            BucketCapacityAuditRepository.CommittedLength record =
                    source.records().get(index);
            String bucket = record.coordinate().bucket();
            if (state.activeBucket.isPresent()
                    && !state.activeBucket.orElseThrow().equals(bucket)) {
                state.pendingComparison = true;
                compareActiveBucket(state);
                if (state.stopped()) {
                    break;
                }
            }
            if (state.activeBucket.isEmpty()) {
                state.activeBucket = Optional.of(bucket);
                state.accumulatedBytes = 0;
            }
            state.accumulatedBytes = Math.addExact(
                    state.accumulatedBytes, record.length());
            state.scanned++;
            state.inspectedCoordinates.add(
                    record.coordinate().bucket() + "/"
                            + record.coordinate().objectKey());
            state.afterExclusive = Optional.of(record.coordinate());
            index++;
        }

        boolean hasLookahead = index < source.records().size();
        if (!state.stopped() && state.activeBucket.isPresent()) {
            boolean activeBucketComplete = !hasLookahead
                    || !source.records().get(index).coordinate().bucket()
                            .equals(state.activeBucket.orElseThrow());
            if (activeBucketComplete) {
                state.pendingComparison = true;
                compareActiveBucket(state);
            }
        }
        if (!state.stopped() && hasLookahead) {
            state.stop("RECORD_LIMIT");
        }

        BucketCapacityAuditRepository.SnapshotState terminalSnapshot =
                repository.currentCapacityAuditSnapshot();
        if (!terminalSnapshot.stable()
                || !terminalSnapshot.identity().equals(state.identity)) {
            deleteCursor();
            CapacityAuditPage invalidated = invalidatedPage(
                    startedAt,
                    state.inspectedCoordinates,
                    state.catalogEntriesRead,
                    state.scanned);
            lastPage.set(invalidated);
            return invalidated;
        }

        CapacityAuditPage result = finishPage(state, startedAt);
        lastPage.set(result);
        return result;
    }

    private boolean admit(PageState state) {
        if (state.budget.foregroundPressure().getAsBoolean()) {
            state.stop("FOREGROUND_PRESSURE");
            return false;
        }
        if (!Instant.now().isBefore(state.budget.cycleDeadline())) {
            state.stop("CYCLE_DEADLINE");
            return false;
        }
        return true;
    }

    private void compareActiveBucket(PageState state) {
        if (state.activeBucket.isEmpty() || state.stopped()) {
            return;
        }
        if (!admit(state)) {
            return;
        }
        String bucket = state.activeBucket.orElseThrow();
        Optional<BucketCapacityAuditRepository.CapacityObservation> observed =
                repository.capacityObservation(bucket);
        if (observed.isEmpty()) {
            state.blocked++;
            state.stop("CAPACITY_OBSERVATION_UNAVAILABLE");
            return;
        }
        BucketCapacityAuditRepository.CapacityObservation capacity =
                observed.orElseThrow();
        if (capacity.reservedBytes() != 0) {
            state.blocked++;
            state.stop("FOREGROUND_PRESSURE");
            return;
        }
        state.auditedBuckets++;
        if (capacity.usedBytes() == state.accumulatedBytes) {
            state.matchedBuckets++;
        } else {
            state.driftedBuckets++;
            state.blocked++;
            state.findings.add(new CapacityFinding(
                    bucket, state.accumulatedBytes, capacity.usedBytes()));
        }
        state.activeBucket = Optional.empty();
        state.accumulatedBytes = 0;
        state.pendingComparison = false;
    }

    private static CapacityAuditPage invalidatedPage(
            Instant startedAt,
            List<String> inspectedCoordinates,
            long catalogEntriesRead,
            long scanned) {
        return new CapacityAuditPage(
                startedAt,
                Instant.now(),
                List.copyOf(inspectedCoordinates),
                catalogEntriesRead,
                scanned,
                0, 0, 0, 0, 0,
                true,
                "REFERENCE_CHANGED",
                List.of(),
                Optional.empty());
    }

    private CapacityAuditPage finishPage(PageState state, Instant startedAt) {
        boolean incomplete = state.stopped();
        Optional<String> nextCursor = Optional.empty();
        if (!incomplete) {
            deleteCursor();
        } else if (!"REFERENCE_CHANGED".equals(state.stopReason)
                && state.afterExclusive.isPresent()) {
            CapacityAuditCursor cursor = new CapacityAuditCursor(
                    state.identity,
                    state.afterExclusive.orElseThrow(),
                    state.activeBucket,
                    state.accumulatedBytes,
                    state.pendingComparison);
            writeCursor(cursor);
            nextCursor = Optional.of(
                    cursor.afterExclusive().bucket() + "/"
                            + cursor.afterExclusive().objectKey());
        }
        return new CapacityAuditPage(
                startedAt,
                Instant.now(),
                List.copyOf(state.inspectedCoordinates),
                state.catalogEntriesRead,
                state.scanned,
                state.auditedBuckets,
                state.matchedBuckets,
                state.driftedBuckets,
                state.blocked,
                state.failed,
                incomplete,
                state.stopReason,
                List.copyOf(state.findings),
                nextCursor);
    }

    private void writeCursor(CapacityAuditCursor cursor) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(
                CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        Properties properties = new Properties();
        properties.setProperty("version", CURSOR_VERSION);
        properties.setProperty("epochBase64", encode(
                cursor.identity().processEpoch()));
        properties.setProperty("generation", Long.toString(
                cursor.identity().generation()));
        properties.setProperty("afterBucketBase64", encode(
                cursor.afterExclusive().bucket()));
        properties.setProperty("afterKeyBase64", encode(
                cursor.afterExclusive().objectKey()));
        properties.setProperty("activeBucketPresent", Boolean.toString(
                cursor.activeBucket().isPresent()));
        cursor.activeBucket().ifPresent(bucket ->
                properties.setProperty("activeBucketBase64", encode(bucket)));
        properties.setProperty("accumulatedBytes", Long.toString(
                cursor.accumulatedBytes()));
        properties.setProperty("pendingComparison", Boolean.toString(
                cursor.pendingComparison()));
        byte[] body = deterministicProperties(properties)
                .getBytes(StandardCharsets.UTF_8);
        try {
            createDirectoriesDurably(parent);
            writeAndForceNew(temporary, body);
            Files.move(temporary, cursorPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            forceDirectory(parent);
            persistedCursor.set(true);
        } catch (IOException failure) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // A later storage-root sweep may remove an unpublished cursor temporary.
            }
            throw new UncheckedIOException(
                    "Failed to publish referenced-capacity audit cursor", failure);
        }
    }

    private void deleteCursor() {
        if (!Files.exists(cursorPath)) {
            persistedCursor.set(false);
            return;
        }
        try {
            if (Files.deleteIfExists(cursorPath)) {
                forceDirectory(cursorPath.getParent());
            }
            persistedCursor.set(false);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to remove referenced-capacity audit cursor", failure);
        }
    }

    private static String deterministicProperties(Properties properties) {
        return properties.stringPropertyNames().stream()
                .sorted()
                .map(name -> name + "=" + properties.getProperty(name) + "\n")
                .collect(java.util.stream.Collectors.joining());
    }

    private static void createDirectoriesDurably(Path directory)
            throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (Files.isDirectory(absolute)) {
            return;
        }
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException(
                    "Capacity audit cursor directory has no parent: " + directory);
        }
        createDirectoriesDurably(parent);
        try {
            Files.createDirectory(absolute);
        } catch (FileAlreadyExistsException raced) {
            if (!Files.isDirectory(absolute)) {
                throw raced;
            }
            return;
        }
        forceDirectory(absolute);
        forceDirectory(parent);
    }

    private static void writeAndForceNew(Path file, byte[] content)
            throws IOException {
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer remaining = ByteBuffer.wrap(content);
            while (remaining.hasRemaining()) {
                channel.write(remaining);
            }
            channel.force(true);
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(
                directory.toAbsolutePath().normalize(),
                StandardOpenOption.READ)) {
            channel.force(true);
        } catch (UnsupportedOperationException unsupported) {
            throw new IOException(
                    "Filesystem provider cannot force capacity audit directory "
                            + directory,
                    unsupported);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Referenced-capacity audit cursor field is missing: " + name);
        }
        return value;
    }

    private static long nonNegativeLong(
            Properties properties, String name) {
        long value = Long.parseLong(required(properties, name));
        if (value < 0) {
            throw new IllegalStateException(
                    "Referenced-capacity audit cursor field is negative: " + name);
        }
        return value;
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        return new String(Base64.getUrlDecoder().decode(value),
                StandardCharsets.UTF_8);
    }

    public record CapacityAuditBudget(
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public CapacityAuditBudget {
            if (maximumRecords <= 0) {
                throw new IllegalArgumentException(
                        "capacity audit maximumRecords must be positive");
            }
            Objects.requireNonNull(
                    cycleDeadline, "cycleDeadline must not be null");
            Objects.requireNonNull(
                    foregroundPressure, "foregroundPressure must not be null");
        }
    }

    /** Internal evidence; coordinates and bucket findings are never mapped to operator status. */
    public record CapacityAuditPage(
            Instant startedAt,
            Instant completedAt,
            List<String> inspectedCoordinates,
            long catalogEntriesRead,
            long scanned,
            long auditedBuckets,
            long matchedBuckets,
            long driftedBuckets,
            long blocked,
            long failed,
            boolean incomplete,
            String stopReason,
            List<CapacityFinding> findings,
            Optional<String> nextCursor) {
        public CapacityAuditPage {
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            inspectedCoordinates = List.copyOf(inspectedCoordinates);
            stopReason = Objects.requireNonNull(
                    stopReason, "stopReason must not be null");
            findings = List.copyOf(findings);
            nextCursor = Objects.requireNonNull(
                    nextCursor, "nextCursor must not be null");
            if (catalogEntriesRead < 0 || scanned < 0 || auditedBuckets < 0
                    || matchedBuckets < 0 || driftedBuckets < 0
                    || blocked < 0 || failed < 0
                    || scanned > catalogEntriesRead
                    || matchedBuckets + driftedBuckets > auditedBuckets
                    || driftedBuckets != findings.size()) {
                throw new IllegalArgumentException(
                        "capacity audit page counters are inconsistent");
            }
            if (scanned != inspectedCoordinates.size()) {
                throw new IllegalArgumentException(
                        "capacity audit scanned count and coordinates differ");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "capacity audit state and stop reason must agree");
            }
            if (!incomplete && nextCursor.isPresent()) {
                throw new IllegalArgumentException(
                        "completed capacity audit page cannot retain a cursor");
            }
        }
    }

    public record CapacityFinding(
            String bucket,
            long authoritativeUsedBytes,
            long observedUsedBytes) {
        public CapacityFinding {
            if (bucket == null || bucket.isBlank()
                    || authoritativeUsedBytes < 0 || observedUsedBytes < 0) {
                throw new IllegalArgumentException(
                        "capacity finding is inconsistent");
            }
        }
    }

    public record CapacityAuditCursor(
            BucketCapacityAuditRepository.SnapshotIdentity identity,
            BucketCapacityAuditRepository.ReferenceCoordinate afterExclusive,
            Optional<String> activeBucket,
            long accumulatedBytes,
            boolean pendingComparison) {
        public CapacityAuditCursor {
            Objects.requireNonNull(identity, "identity must not be null");
            Objects.requireNonNull(
                    afterExclusive, "afterExclusive must not be null");
            activeBucket = Objects.requireNonNull(
                    activeBucket, "activeBucket must not be null");
            if (activeBucket.isPresent()
                    && activeBucket.orElseThrow().isBlank()) {
                throw new IllegalArgumentException(
                        "active capacity audit bucket must not be blank");
            }
            if (accumulatedBytes < 0
                    || (pendingComparison && activeBucket.isEmpty())) {
                throw new IllegalArgumentException(
                        "capacity audit cursor accumulator is inconsistent");
            }
        }
    }

    private static final class PageState {
        private final BucketCapacityAuditRepository.SnapshotIdentity identity;
        private final long catalogEntriesRead;
        private final CapacityAuditBudget budget;
        private final List<String> inspectedCoordinates = new ArrayList<>();
        private final List<CapacityFinding> findings = new ArrayList<>();
        private Optional<BucketCapacityAuditRepository.ReferenceCoordinate>
                afterExclusive;
        private Optional<String> activeBucket;
        private long accumulatedBytes;
        private boolean pendingComparison;
        private long scanned;
        private long auditedBuckets;
        private long matchedBuckets;
        private long driftedBuckets;
        private long blocked;
        private long failed;
        private String stopReason = "NONE";

        private PageState(
                BucketCapacityAuditRepository.SnapshotIdentity identity,
                Optional<CapacityAuditCursor> cursor,
                long catalogEntriesRead,
                CapacityAuditBudget budget) {
            this.identity = identity;
            this.catalogEntriesRead = catalogEntriesRead;
            this.budget = budget;
            this.afterExclusive = cursor.map(
                    CapacityAuditCursor::afterExclusive);
            this.activeBucket = cursor.flatMap(
                    CapacityAuditCursor::activeBucket);
            this.accumulatedBytes = cursor.map(
                    CapacityAuditCursor::accumulatedBytes).orElse(0L);
            this.pendingComparison = cursor.map(
                    CapacityAuditCursor::pendingComparison).orElse(false);
        }

        private void stop(String reason) {
            if (!stopped()) {
                stopReason = reason;
            }
        }

        private boolean stopped() {
            return !"NONE".equals(stopReason);
        }
    }
}
