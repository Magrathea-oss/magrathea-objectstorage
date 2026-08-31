package com.example.magrathea.s3api.maintenance;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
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
 * Timer-free bounded cleanup of locally stored multipart part artifacts.
 *
 * <p>Durable multipart state is canonical. Each page seeks by stable upload ID, atomically obtains
 * a process-local cleanup lease, rechecks committed activity, and durably changes an eligible active
 * upload to terminal aborted state before deleting any regular part or temporary file. Foreground
 * operations always use the sibling try-lease and cleanup defers rather than waiting for them.</p>
 *
 * <p>The provider owns no execution resource or retry schedule. Losing its opaque cursor can repeat
 * a finite idempotent page: already-terminal state and missing files remain safe to revisit.</p>
 */
public final class LocalMultipartUploadCleanupTask {

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME =
            "expired-multipart-cleanup.cursor";

    private final MultipartUploadMaintenanceRepository repository;
    private final S3MultipartPartStore partStore;
    private final MultipartUploadAccessFence fence;
    private final Path cursorPath;
    private final Duration expiryAge;
    private final Clock policyClock;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<MultipartCleanupPage> lastPage =
            new AtomicReference<>();

    public LocalMultipartUploadCleanupTask(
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

    public Mono<MultipartCleanupPage> runPage(MultipartCleanupBudget budget) {
        Objects.requireNonNull(budget, "budget must not be null");
        return Mono.defer(() -> {
            Optional<String> before = currentCursor();
            return repository.findMaintenancePageAfter(
                            before.map(UploadId::of),
                            (long) budget.maximumRecords() + 1L)
                    .collectList()
                    .flatMap(candidates -> inspectPage(before, candidates, budget));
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
                        "Unsupported expired-multipart cleanup cursor version");
            }
            String encoded = required(properties, "afterUploadIdBase64");
            String decoded = new String(
                    Base64.getUrlDecoder().decode(encoded),
                    java.nio.charset.StandardCharsets.UTF_8);
            if (decoded.isBlank()) {
                throw new IllegalStateException(
                        "Expired-multipart cleanup cursor identity is blank");
            }
            persistedCursor.set(true);
            return Optional.of(decoded);
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException(
                    "Malformed expired-multipart cleanup cursor", malformed);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to read expired-multipart cleanup cursor", failure);
        }
    }

    public Optional<MultipartCleanupPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    private Mono<MultipartCleanupPage> inspectPage(
            Optional<String> before,
            List<MultipartUpload> candidates,
            MultipartCleanupBudget budget) {
        PageState state = new PageState(
                before, candidates.size(), budget,
                policyClock.instant().minus(expiryAge));
        return Flux.fromIterable(candidates)
                .concatMap(upload -> inspectCandidate(state, upload))
                .then(Mono.fromCallable(() -> finishPage(state)));
    }

    private Mono<Void> inspectCandidate(
            PageState state, MultipartUpload upload) {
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
        state.inspectedUploadIds.add(upload.uploadId().value());
        Optional<MultipartUploadAccessFence.CleanupLease> acquired =
                fence.tryAcquireCleanup(upload.uploadId());
        if (acquired.isEmpty()) {
            state.blocked++;
            state.stop("FOREGROUND_PRESSURE");
            return Mono.empty();
        }

        return Mono.using(
                acquired::orElseThrow,
                ignored -> repository.claimExpired(
                                upload.uploadId(), state.cutoffExclusive)
                        .flatMap(claim -> applyClaim(state, upload, claim)),
                MultipartUploadAccessFence.CleanupLease::close);
    }

    private Mono<Void> applyClaim(
            PageState state,
            MultipartUpload candidate,
            MultipartUploadMaintenanceRepository.ExpiryClaim claim) {
        return switch (claim.outcome()) {
            case NOT_EXPIRED -> {
                state.skipped++;
                state.advance(candidate.uploadId().value());
                yield Mono.empty();
            }
            case NOT_FOUND -> {
                state.skipped++;
                state.advance(candidate.uploadId().value());
                yield Mono.empty();
            }
            case CLAIMED_EXPIRED, TERMINAL -> {
                int remaining = state.budget.maximumDeletions()
                        - Math.toIntExact(state.deleted);
                MultipartUpload authority = claim.upload().orElseThrow();
                yield partStore.cleanupUploadPage(
                                authority.uploadId(),
                                remaining,
                                state.budget.cycleDeadline(),
                                state.budget.foregroundPressure())
                        .doOnNext(cleanup -> {
                            state.deleted += cleanup.deleted();
                            state.failed += cleanup.failed();
                            if (cleanup.incomplete()) {
                                state.stop(cleanup.stopReason());
                            } else {
                                state.advance(authority.uploadId().value());
                            }
                        })
                        .then();
            }
        };
    }

    private MultipartCleanupPage finishPage(PageState state) {
        boolean incomplete = state.stopped();
        Optional<String> next = incomplete
                ? state.lastAdvanced : Optional.empty();
        MultipartCleanupPage page = new MultipartCleanupPage(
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
            MultipartCleanupPage page) {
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
                // A later storage-root sweep may remove an unpublished cursor temporary.
            }
            throw new UncheckedIOException(
                    "Failed to publish expired-multipart cleanup cursor", failure);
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
                    "Failed to remove expired-multipart cleanup cursor", failure);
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
                    "Multipart cleanup cursor directory has no parent: " + directory);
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
                    "Filesystem provider cannot force multipart cleanup directory "
                            + directory,
                    unsupported);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Expired-multipart cleanup cursor field is missing: " + name);
        }
        return value;
    }

    private static Duration requirePositive(Duration value) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(
                    "multipart expiry age must be positive");
        }
        return value;
    }

    public record MultipartCleanupBudget(
            int maximumRecords,
            int maximumDeletions,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public MultipartCleanupBudget {
            if (maximumRecords <= 0 || maximumDeletions <= 0) {
                throw new IllegalArgumentException(
                        "multipart cleanup budgets must be positive");
            }
            Objects.requireNonNull(
                    cycleDeadline, "cycleDeadline must not be null");
            Objects.requireNonNull(
                    foregroundPressure, "foregroundPressure must not be null");
        }
    }

    /** Internal evidence; upload identities are never mapped to operator status. */
    public record MultipartCleanupPage(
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
        public MultipartCleanupPage {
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
                        "multipart cleanup page counters are inconsistent");
            }
            if (scanned != inspectedUploadIds.size()) {
                throw new IllegalArgumentException(
                        "multipart cleanup scanned count and identities differ");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "multipart cleanup state and stop reason must agree");
            }
            if (!incomplete && nextCursor.isPresent()) {
                throw new IllegalArgumentException(
                        "completed multipart cleanup page cannot retain a cursor");
            }
        }
    }

    private static final class PageState {
        private final Optional<String> before;
        private final long catalogEntriesRead;
        private final MultipartCleanupBudget budget;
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
                MultipartCleanupBudget budget,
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
