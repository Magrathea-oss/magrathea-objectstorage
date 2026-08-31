package com.example.magrathea.s3api.maintenance;

import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadMaintenanceRepository;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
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
 * Timer-free bounded cleanup of provenance-verified state-free multipart artifacts.
 *
 * <p>Filesystem age and unmarked directories are never candidates. The production part store
 * durably publishes exact provenance before creating a part artifact. A page seeks that canonical
 * catalog, acquires the shared upload cleanup fence without waiting, re-reads the unchanged
 * provenance token, requires a stopped process session and a strict activity cutoff, and asks the
 * multipart repository to prove that neither readable nor unreadable committed state exists.
 * Only then may it remove regular artifacts and the provenance record.</p>
 *
 * <p>The provider owns no timer, scheduler, thread, subscription, listener, retry, state mutation,
 * or request callback. A lost cursor can repeat one finite idempotent page.</p>
 */
public final class LocalMultipartOrphanCleanupTask {

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME =
            "orphan-multipart-cleanup.cursor";

    private final MultipartUploadMaintenanceRepository repository;
    private final S3MultipartPartStore partStore;
    private final MultipartUploadAccessFence fence;
    private final Path cursorPath;
    private final Duration expiryAge;
    private final Clock policyClock;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<OrphanCleanupPage> lastPage =
            new AtomicReference<>();

    public LocalMultipartOrphanCleanupTask(
            MultipartUploadMaintenanceRepository repository,
            S3MultipartPartStore partStore,
            MultipartUploadAccessFence fence,
            Path storageRoot,
            Duration expiryAge,
            Clock policyClock) {
        this.repository = Objects.requireNonNull(
                repository, "repository must not be null");
        this.partStore = Objects.requireNonNull(
                partStore, "partStore must not be null");
        this.fence = Objects.requireNonNull(fence, "fence must not be null");
        Path root = Objects.requireNonNull(
                storageRoot, "storageRoot must not be null");
        this.cursorPath = root.resolve("metadata").resolve("system-health")
                .resolve(CURSOR_FILE_NAME);
        this.expiryAge = requirePositive(expiryAge);
        this.policyClock = Objects.requireNonNull(
                policyClock, "policyClock must not be null");
        this.persistedCursor = new AtomicBoolean(
                Files.isRegularFile(cursorPath));
    }

    public Mono<OrphanCleanupPage> runPage(OrphanCleanupBudget budget) {
        Objects.requireNonNull(budget, "budget must not be null");
        return Mono.defer(() -> {
            Optional<String> before = currentCursor();
            List<S3MultipartPartStore.OrphanProvenance> candidates =
                    partStore.findProvenancePageAfter(
                            before.map(UploadId::of),
                            (long) budget.maximumRecords() + 1L);
            return inspectPage(before, candidates, budget);
        });
    }

    /** Constant-time evidence for task status; performs no filesystem access. */
    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal restart evidence. Operator status maps only {@link #cursorPresent()}. */
    public Optional<String> currentCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return Optional.empty();
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            if (!CURSOR_VERSION.equals(properties.getProperty("version"))) {
                throw new IllegalStateException(
                        "Unsupported orphan-multipart cleanup cursor version");
            }
            String encoded = required(properties, "afterUploadIdBase64");
            String decoded = new String(
                    Base64.getUrlDecoder().decode(encoded),
                    java.nio.charset.StandardCharsets.UTF_8);
            if (decoded.isBlank()) {
                throw new IllegalStateException(
                        "Orphan-multipart cleanup cursor identity is blank");
            }
            UploadId.of(decoded);
            persistedCursor.set(true);
            return Optional.of(decoded);
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException(
                    "Malformed orphan-multipart cleanup cursor", malformed);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to read orphan-multipart cleanup cursor", failure);
        }
    }

    public Optional<OrphanCleanupPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    private Mono<OrphanCleanupPage> inspectPage(
            Optional<String> before,
            List<S3MultipartPartStore.OrphanProvenance> candidates,
            OrphanCleanupBudget budget) {
        PageState state = new PageState(
                before, candidates.size(), budget,
                policyClock.instant().minus(expiryAge));
        return Flux.fromIterable(candidates)
                .concatMap(candidate -> inspectCandidate(state, candidate))
                .then(Mono.fromCallable(() -> finishPage(state)));
    }

    private Mono<Void> inspectCandidate(
            PageState state,
            S3MultipartPartStore.OrphanProvenance candidate) {
        if (state.stopped()) {
            return Mono.empty();
        }
        if (state.budget.foregroundPressure().getAsBoolean()) {
            state.stop("FOREGROUND_PRESSURE");
            return Mono.empty();
        }
        if (!Instant.now().isBefore(state.budget.cycleDeadline())) {
            state.stop("CYCLE_DEADLINE");
            return Mono.empty();
        }
        if (state.scanned >= state.budget.maximumRecords()) {
            state.stop("RECORD_LIMIT");
            return Mono.empty();
        }
        if (state.deleted >= state.budget.maximumDeletions()) {
            state.stop("DELETION_LIMIT");
            return Mono.empty();
        }

        state.scanned++;
        state.inspectedUploadIds.add(candidate.uploadId().value());
        Optional<MultipartUploadAccessFence.CleanupLease> acquired =
                fence.tryAcquireCleanup(candidate.uploadId());
        if (acquired.isEmpty()) {
            state.blocked++;
            state.stop("FOREGROUND_PRESSURE");
            return Mono.empty();
        }

        return Mono.using(
                acquired::orElseThrow,
                ignored -> inspectUnderFence(state, candidate),
                MultipartUploadAccessFence.CleanupLease::close);
    }

    private Mono<Void> inspectUnderFence(
            PageState state,
            S3MultipartPartStore.OrphanProvenance candidate) {
        Optional<S3MultipartPartStore.OrphanProvenance> current =
                partStore.currentProvenance(candidate.uploadId());
        if (current.isEmpty()) {
            state.skipped++;
            state.advance(candidate.uploadId().value());
            return Mono.empty();
        }
        if (!current.orElseThrow().equals(candidate)) {
            state.blocked++;
            state.stop("PROVENANCE_CHANGED");
            return Mono.empty();
        }
        if (candidate.processSession().equals(partStore.processSession())) {
            state.blocked++;
            state.advance(candidate.uploadId().value());
            return Mono.empty();
        }
        if (!candidate.activity().isBefore(state.cutoffExclusive)) {
            state.skipped++;
            state.advance(candidate.uploadId().value());
            return Mono.empty();
        }

        return repository.inspectAuthority(candidate.uploadId())
                .flatMap(evidence -> switch (evidence) {
                    case PRESENT -> {
                        state.skipped++;
                        state.advance(candidate.uploadId().value());
                        yield Mono.empty();
                    }
                    case UNREADABLE -> {
                        state.failed++;
                        state.stop("STATE_AUTHORITY_UNREADABLE");
                        yield Mono.empty();
                    }
                    case ABSENT -> applyCleanup(state, candidate);
                });
    }

    private Mono<Void> applyCleanup(
            PageState state,
            S3MultipartPartStore.OrphanProvenance candidate) {
        int remaining = state.budget.maximumDeletions()
                - Math.toIntExact(state.deleted);
        return partStore.cleanupOrphanPage(
                        candidate,
                        remaining,
                        state.budget.cycleDeadline(),
                        state.budget.foregroundPressure())
                .doOnNext(cleanup -> {
                    state.deleted += cleanup.deleted();
                    state.failed += cleanup.failed();
                    if (cleanup.incomplete()) {
                        if ("PROVENANCE_CHANGED".equals(cleanup.stopReason())) {
                            state.blocked++;
                        }
                        state.stop(cleanup.stopReason());
                    } else {
                        state.advance(candidate.uploadId().value());
                    }
                })
                .then();
    }

    private OrphanCleanupPage finishPage(PageState state) {
        boolean incomplete = state.stopped();
        Optional<String> next = incomplete
                ? state.lastAdvanced : Optional.empty();
        OrphanCleanupPage page = new OrphanCleanupPage(
                state.startedAt,
                Instant.now(),
                List.copyOf(state.inspectedUploadIds),
                state.catalogEntriesRead,
                state.scanned,
                state.deleted,
                state.skipped,
                state.blocked,
                state.failed,
                incomplete,
                state.stopReason,
                next);
        publishCursor(state.before, page);
        lastPage.set(page);
        return page;
    }

    private void publishCursor(
            Optional<String> before,
            OrphanCleanupPage page) {
        if (!page.incomplete()) {
            deleteCursor();
            return;
        }
        Optional<String> after = page.nextCursor();
        if (after.isEmpty() || after.equals(before)) {
            return;
        }
        writeCursor(after.orElseThrow());
    }

    private void writeCursor(String afterUploadId) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(
                CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        String encoded = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(afterUploadId.getBytes(
                        java.nio.charset.StandardCharsets.UTF_8));
        byte[] body = ("version=" + CURSOR_VERSION + "\n"
                + "afterUploadIdBase64=" + encoded + "\n")
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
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
                // A later bounded storage-root task may report the unpublished temporary.
            }
            throw new UncheckedIOException(
                    "Failed to publish orphan-multipart cleanup cursor", failure);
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
                    "Failed to remove orphan-multipart cleanup cursor", failure);
        }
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
                    "Orphan-multipart cursor directory has no parent: " + directory);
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
                    "Filesystem provider cannot force orphan-multipart directory "
                            + directory,
                    unsupported);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Orphan-multipart cleanup cursor field is missing: " + name);
        }
        return value;
    }

    private static Duration requirePositive(Duration value) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(
                    "state-free multipart expiry age must be positive");
        }
        return value;
    }

    public record OrphanCleanupBudget(
            int maximumRecords,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public OrphanCleanupBudget {
            if (maximumRecords <= 0 || maximumDeletions <= 0) {
                throw new IllegalArgumentException(
                        "orphan-multipart cleanup budgets must be positive");
            }
            Objects.requireNonNull(
                    cycleDeadline, "cycleDeadline must not be null");
            Objects.requireNonNull(
                    foregroundPressure, "foregroundPressure must not be null");
        }
    }

    /** Internal evidence; identities and provenance facts are never mapped to operator status. */
    public record OrphanCleanupPage(
            Instant startedAt,
            Instant completedAt,
            List<String> inspectedUploadIds,
            long catalogEntriesRead,
            long scanned,
            long deleted,
            long skipped,
            long blocked,
            long failed,
            boolean incomplete,
            String stopReason,
            Optional<String> nextCursor) {
        public OrphanCleanupPage {
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            inspectedUploadIds = List.copyOf(inspectedUploadIds);
            stopReason = Objects.requireNonNull(
                    stopReason, "stopReason must not be null");
            nextCursor = Objects.requireNonNull(
                    nextCursor, "nextCursor must not be null");
            if (catalogEntriesRead < 0 || scanned < 0 || deleted < 0
                    || skipped < 0 || blocked < 0 || failed < 0
                    || scanned > catalogEntriesRead
                    || skipped + blocked > scanned) {
                throw new IllegalArgumentException(
                        "orphan-multipart cleanup page counters are inconsistent");
            }
            if (scanned != inspectedUploadIds.size()) {
                throw new IllegalArgumentException(
                        "orphan-multipart scanned count and identities differ");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "orphan-multipart state and stop reason must agree");
            }
            if (!incomplete && nextCursor.isPresent()) {
                throw new IllegalArgumentException(
                        "completed orphan-multipart page cannot retain a cursor");
            }
        }
    }

    private static final class PageState {
        private final Optional<String> before;
        private final long catalogEntriesRead;
        private final OrphanCleanupBudget budget;
        private final Instant cutoffExclusive;
        private final Instant startedAt = Instant.now();
        private final List<String> inspectedUploadIds = new ArrayList<>();
        private Optional<String> lastAdvanced;
        private long scanned;
        private long deleted;
        private long skipped;
        private long blocked;
        private long failed;
        private String stopReason = "NONE";

        private PageState(
                Optional<String> before,
                long catalogEntriesRead,
                OrphanCleanupBudget budget,
                Instant cutoffExclusive) {
            this.before = before;
            this.lastAdvanced = before;
            this.catalogEntriesRead = catalogEntriesRead;
            this.budget = budget;
            this.cutoffExclusive = cutoffExclusive;
        }

        private void advance(String uploadId) {
            lastAdvanced = Optional.of(uploadId);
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
