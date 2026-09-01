package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository;
import com.example.magrathea.storageengine.application.port.ConfiguredBucketCapacityAuditSource;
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
 * Timer-free bounded audit of durable capacity entries that have no committed object reference.
 *
 * <p>Each maximum-plus-one page comes from a read-only configured-capacity projection and performs
 * one constant-time reference-membership lookup per scanned bucket. An opaque cursor binds progress
 * to both process-local source identities. Any restart or intervening source mutation discards the
 * cursor and all pending findings before a later independent calendar due restarts the finite pass.</p>
 */
public final class LocalConfiguredEmptyBucketCapacityAuditTask {

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME =
            "configured-empty-capacity-audit.cursor";

    private final BucketCapacityAuditRepository references;
    private final ConfiguredBucketCapacityAuditSource capacities;
    private final Path cursorPath;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<ConfiguredCapacityAuditPage> lastPage =
            new AtomicReference<>();

    public LocalConfiguredEmptyBucketCapacityAuditTask(
            BucketCapacityAuditRepository references,
            ConfiguredBucketCapacityAuditSource capacities,
            Path storageRoot) {
        this.references = Objects.requireNonNull(
                references, "references must not be null");
        this.capacities = Objects.requireNonNull(
                capacities, "capacities must not be null");
        Path root = Objects.requireNonNull(
                storageRoot, "storageRoot must not be null");
        this.cursorPath = root.resolve("metadata").resolve("system-health")
                .resolve(CURSOR_FILE_NAME);
        this.persistedCursor = new AtomicBoolean(
                Files.isRegularFile(cursorPath));
    }

    public Mono<ConfiguredCapacityAuditPage> runPage(
            ConfiguredCapacityAuditBudget budget) {
        Objects.requireNonNull(budget, "budget must not be null");
        return Mono.fromSupplier(() -> {
            Optional<ConfiguredCapacityAuditCursor> before = currentCursor();
            Optional<String> after = before.map(
                    ConfiguredCapacityAuditCursor::afterExclusiveBucket);
            ConfiguredBucketCapacityAuditSource.ConfiguredCapacityPage source =
                    capacities.configuredCapacityAuditPageAfter(
                            after, (long) budget.maximumRecords() + 1L);
            return inspectPage(before, source, budget);
        });
    }

    /** Constant-time evidence for task status; performs no filesystem access. */
    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal restart evidence. Operator status maps only {@link #cursorPresent()}. */
    public Optional<ConfiguredCapacityAuditCursor> currentCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return Optional.empty();
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            if (!CURSOR_VERSION.equals(properties.getProperty("version"))) {
                throw new IllegalStateException(
                        "Unsupported configured-empty capacity audit cursor version");
            }
            var configuredIdentity =
                    new ConfiguredBucketCapacityAuditSource.ConfiguredCapacityIdentity(
                            decode(required(properties, "configuredEpochBase64")),
                            nonNegativeLong(properties, "configuredGeneration"));
            var referenceIdentity =
                    new BucketCapacityAuditRepository.SnapshotIdentity(
                            decode(required(properties, "referenceEpochBase64")),
                            nonNegativeLong(properties, "referenceGeneration"));
            String after = decode(required(properties, "afterBucketBase64"));
            persistedCursor.set(true);
            return Optional.of(new ConfiguredCapacityAuditCursor(
                    new SourceIdentity(configuredIdentity, referenceIdentity),
                    after));
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException(
                    "Malformed configured-empty capacity audit cursor", malformed);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to read configured-empty capacity audit cursor", failure);
        }
    }

    public Optional<ConfiguredCapacityAuditPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    private ConfiguredCapacityAuditPage inspectPage(
            Optional<ConfiguredCapacityAuditCursor> before,
            ConfiguredBucketCapacityAuditSource.ConfiguredCapacityPage source,
            ConfiguredCapacityAuditBudget budget) {
        Instant startedAt = Instant.now();
        BucketCapacityAuditRepository.SnapshotState referenceStart =
                references.currentCapacityAuditSnapshot();
        SourceIdentity identity = new SourceIdentity(
                source.identity(), referenceStart.identity());
        if (!source.stable() || !referenceStart.stable()
                || before.map(cursor -> !cursor.identity().equals(identity))
                        .orElse(false)) {
            deleteCursor();
            return publish(invalidatedPage(
                    startedAt, source.records().size(), 0, 0, List.of()));
        }

        PageState state = new PageState(
                identity, source.records().size(), budget,
                before.map(ConfiguredCapacityAuditCursor::afterExclusiveBucket));
        int index = 0;
        while (index < source.records().size()
                && state.scanned < budget.maximumRecords()
                && !state.stopped()) {
            if (!admit(state)) {
                break;
            }
            ConfiguredBucketCapacityAuditSource.ConfiguredCapacityObservation
                    observation = source.records().get(index);
            BucketCapacityAuditRepository.BucketReferencePresence presence =
                    references.capacityAuditBucketPresence(observation.bucket());
            state.referenceEntriesRead++;
            if (!presence.stable()
                    || !presence.identity().equals(identity.referenceIdentity())) {
                state.sourceChanged = true;
                break;
            }
            if (observation.reservedBytes() != 0) {
                state.blocked++;
                state.stop("FOREGROUND_PRESSURE");
                break;
            }

            state.scanned++;
            state.inspectedBuckets.add(observation.bucket());
            state.afterExclusiveBucket = Optional.of(observation.bucket());
            if (presence.referenced()) {
                state.referencedBuckets++;
            } else {
                state.auditedEmptyBuckets++;
                if (observation.usedBytes() == 0) {
                    state.matchedBuckets++;
                } else {
                    state.driftedBuckets++;
                    state.blocked++;
                    state.findings.add(new ConfiguredCapacityFinding(
                            observation.bucket(), 0, observation.usedBytes()));
                }
            }
            index++;
        }

        if (state.sourceChanged) {
            deleteCursor();
            return publish(invalidatedPage(
                    startedAt, state.catalogEntriesRead, state.scanned,
                    state.referenceEntriesRead, state.inspectedBuckets));
        }
        boolean hasLookahead = index < source.records().size();
        if (!state.stopped() && hasLookahead) {
            state.stop("RECORD_LIMIT");
        }

        ConfiguredBucketCapacityAuditSource.ConfiguredCapacityState
                configuredEnd = capacities.currentConfiguredCapacityAuditState();
        BucketCapacityAuditRepository.SnapshotState referenceEnd =
                references.currentCapacityAuditSnapshot();
        if (!configuredEnd.stable() || !referenceEnd.stable()
                || !configuredEnd.identity().equals(identity.configuredIdentity())
                || !referenceEnd.identity().equals(identity.referenceIdentity())) {
            deleteCursor();
            return publish(invalidatedPage(
                    startedAt, state.catalogEntriesRead, state.scanned,
                    state.referenceEntriesRead, state.inspectedBuckets));
        }

        return publish(finishPage(state, startedAt));
    }

    private ConfiguredCapacityAuditPage publish(
            ConfiguredCapacityAuditPage page) {
        lastPage.set(page);
        return page;
    }

    private static boolean admit(PageState state) {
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

    private static ConfiguredCapacityAuditPage invalidatedPage(
            Instant startedAt,
            long catalogEntriesRead,
            long scanned,
            long referenceEntriesRead,
            List<String> inspectedBuckets) {
        return new ConfiguredCapacityAuditPage(
                startedAt, Instant.now(), List.copyOf(inspectedBuckets),
                catalogEntriesRead, referenceEntriesRead, scanned,
                0, 0, 0, 0, 0, 0,
                true, "SOURCE_CHANGED", List.of(), Optional.empty());
    }

    private ConfiguredCapacityAuditPage finishPage(
            PageState state, Instant startedAt) {
        boolean incomplete = state.stopped();
        Optional<String> nextCursor = Optional.empty();
        if (!incomplete) {
            deleteCursor();
        } else if (state.afterExclusiveBucket.isPresent()) {
            ConfiguredCapacityAuditCursor cursor =
                    new ConfiguredCapacityAuditCursor(
                            state.identity,
                            state.afterExclusiveBucket.orElseThrow());
            writeCursor(cursor);
            nextCursor = Optional.of(cursor.afterExclusiveBucket());
        }
        return new ConfiguredCapacityAuditPage(
                startedAt, Instant.now(),
                List.copyOf(state.inspectedBuckets),
                state.catalogEntriesRead, state.referenceEntriesRead,
                state.scanned, state.auditedEmptyBuckets,
                state.matchedBuckets, state.driftedBuckets,
                state.referencedBuckets, state.blocked, state.failed,
                incomplete, state.stopReason,
                List.copyOf(state.findings), nextCursor);
    }

    private void writeCursor(ConfiguredCapacityAuditCursor cursor) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(
                CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        Properties properties = new Properties();
        properties.setProperty("version", CURSOR_VERSION);
        properties.setProperty("configuredEpochBase64", encode(
                cursor.identity().configuredIdentity().processEpoch()));
        properties.setProperty("configuredGeneration", Long.toString(
                cursor.identity().configuredIdentity().generation()));
        properties.setProperty("referenceEpochBase64", encode(
                cursor.identity().referenceIdentity().processEpoch()));
        properties.setProperty("referenceGeneration", Long.toString(
                cursor.identity().referenceIdentity().generation()));
        properties.setProperty("afterBucketBase64", encode(
                cursor.afterExclusiveBucket()));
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
                    "Failed to publish configured-empty capacity audit cursor",
                    failure);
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
                    "Failed to remove configured-empty capacity audit cursor",
                    failure);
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
                    "Configured capacity cursor directory has no parent: "
                            + directory);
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
                file, StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE)) {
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
                    "Filesystem provider cannot force configured capacity directory "
                            + directory,
                    unsupported);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Configured capacity audit cursor field is missing: " + name);
        }
        return value;
    }

    private static long nonNegativeLong(
            Properties properties, String name) {
        long value = Long.parseLong(required(properties, name));
        if (value < 0) {
            throw new IllegalStateException(
                    "Configured capacity audit cursor field is negative: " + name);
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

    public record ConfiguredCapacityAuditBudget(
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public ConfiguredCapacityAuditBudget {
            if (maximumRecords <= 0) {
                throw new IllegalArgumentException(
                        "configured capacity audit maximumRecords must be positive");
            }
            Objects.requireNonNull(
                    cycleDeadline, "cycleDeadline must not be null");
            Objects.requireNonNull(
                    foregroundPressure, "foregroundPressure must not be null");
        }
    }

    /** Internal evidence; bucket findings are never mapped to operator status. */
    public record ConfiguredCapacityAuditPage(
            Instant startedAt,
            Instant completedAt,
            List<String> inspectedBuckets,
            long catalogEntriesRead,
            long referenceEntriesRead,
            long scanned,
            long auditedEmptyBuckets,
            long matchedBuckets,
            long driftedBuckets,
            long referencedBuckets,
            long blocked,
            long failed,
            boolean incomplete,
            String stopReason,
            List<ConfiguredCapacityFinding> findings,
            Optional<String> nextCursor) {
        public ConfiguredCapacityAuditPage {
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            inspectedBuckets = List.copyOf(inspectedBuckets);
            stopReason = Objects.requireNonNull(
                    stopReason, "stopReason must not be null");
            findings = List.copyOf(findings);
            nextCursor = Objects.requireNonNull(
                    nextCursor, "nextCursor must not be null");
            if (catalogEntriesRead < 0 || referenceEntriesRead < 0
                    || scanned < 0 || auditedEmptyBuckets < 0
                    || matchedBuckets < 0 || driftedBuckets < 0
                    || referencedBuckets < 0 || blocked < 0 || failed < 0
                    || scanned > catalogEntriesRead
                    || referenceEntriesRead < scanned
                    || matchedBuckets + driftedBuckets > auditedEmptyBuckets
                    || driftedBuckets != findings.size()) {
                throw new IllegalArgumentException(
                        "configured capacity audit page counters are inconsistent");
            }
            if (scanned != inspectedBuckets.size()) {
                throw new IllegalArgumentException(
                        "configured capacity scanned count and buckets differ");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "configured capacity state and stop reason must agree");
            }
            if (!incomplete && nextCursor.isPresent()) {
                throw new IllegalArgumentException(
                        "completed configured capacity page cannot retain a cursor");
            }
        }
    }

    public record ConfiguredCapacityFinding(
            String bucket,
            long authoritativeUsedBytes,
            long observedUsedBytes) {
        public ConfiguredCapacityFinding {
            if (bucket == null || bucket.isBlank()
                    || authoritativeUsedBytes < 0 || observedUsedBytes < 0) {
                throw new IllegalArgumentException(
                        "configured capacity finding is inconsistent");
            }
        }
    }

    public record ConfiguredCapacityAuditCursor(
            SourceIdentity identity,
            String afterExclusiveBucket) {
        public ConfiguredCapacityAuditCursor {
            Objects.requireNonNull(identity, "identity must not be null");
            if (afterExclusiveBucket == null
                    || afterExclusiveBucket.isBlank()) {
                throw new IllegalArgumentException(
                        "configured capacity cursor bucket must not be blank");
            }
        }
    }

    public record SourceIdentity(
            ConfiguredBucketCapacityAuditSource.ConfiguredCapacityIdentity
                    configuredIdentity,
            BucketCapacityAuditRepository.SnapshotIdentity
                    referenceIdentity) {
        public SourceIdentity {
            Objects.requireNonNull(
                    configuredIdentity, "configuredIdentity must not be null");
            Objects.requireNonNull(
                    referenceIdentity, "referenceIdentity must not be null");
        }
    }

    private static final class PageState {
        private final SourceIdentity identity;
        private final long catalogEntriesRead;
        private final ConfiguredCapacityAuditBudget budget;
        private final List<String> inspectedBuckets = new ArrayList<>();
        private final List<ConfiguredCapacityFinding> findings =
                new ArrayList<>();
        private Optional<String> afterExclusiveBucket;
        private long referenceEntriesRead;
        private long scanned;
        private long auditedEmptyBuckets;
        private long matchedBuckets;
        private long driftedBuckets;
        private long referencedBuckets;
        private long blocked;
        private long failed;
        private boolean sourceChanged;
        private String stopReason = "NONE";

        private PageState(
                SourceIdentity identity,
                long catalogEntriesRead,
                ConfiguredCapacityAuditBudget budget,
                Optional<String> afterExclusiveBucket) {
            this.identity = identity;
            this.catalogEntriesRead = catalogEntriesRead;
            this.budget = budget;
            this.afterExclusiveBucket = afterExclusiveBucket;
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
