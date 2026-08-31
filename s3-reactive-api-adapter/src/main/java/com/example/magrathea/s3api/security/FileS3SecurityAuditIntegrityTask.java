package com.example.magrathea.s3api.security;

import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;

/**
 * Timer-free bounded verification of one foreground-published security-audit prefix.
 *
 * <p>Each pass pins the source's lock-free committed byte boundary and chain tail. Later appends
 * remain outside that pass. The durable cursor contains offsets, SHA-256 values, source-session and
 * generation identity, and a path fingerprint only; it contains no audit record field. A source
 * session or content-generation change invalidates partial progress and safely restarts at genesis.
 * The provider never acquires the foreground append monitor and has no append, rotation, retention,
 * truncation, deletion, upload, or repair authority.</p>
 */
public final class FileS3SecurityAuditIntegrityTask {

    public static final int MAXIMUM_RECORD_BYTES = 65_536;
    public static final int READ_WINDOW_BYTES = 256;

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME = "security-audit-integrity.cursor";
    private static final Pattern SHA256 = Pattern.compile("[0-9a-f]{64}");

    private final S3SecurityAuditCommitSource source;
    private final Path cursorPath;
    private final String sourcePathFingerprint;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<AuditIntegrityPage> lastPage = new AtomicReference<>();

    public FileS3SecurityAuditIntegrityTask(
            S3SecurityAuditCommitSource source,
            Path cursorRoot) {
        this.source = Objects.requireNonNull(source, "audit source must not be null");
        Path root = Objects.requireNonNull(cursorRoot, "cursor root must not be null")
                .toAbsolutePath().normalize();
        this.cursorPath = root.resolve("system-health").resolve(CURSOR_FILE_NAME);
        this.sourcePathFingerprint = fingerprint(
                source.committedSnapshot().file().toString());
        this.persistedCursor = new AtomicBoolean(Files.isRegularFile(cursorPath));
    }

    /** Executes one finite page on the subscribing lifecycle-owned maintenance worker. */
    public Mono<AuditIntegrityPage> runPage(AuditIntegrityBudget budget) {
        Objects.requireNonNull(budget, "audit integrity budget must not be null");
        return Mono.fromCallable(() -> inspectPage(budget));
    }

    /** Constant-time evidence for task status. */
    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal test evidence. Operator status exposes cursor presence only. */
    public OptionalLong currentCheckpointOffset() {
        if (!Files.isRegularFile(cursorPath)) {
            return OptionalLong.empty();
        }
        try {
            Properties properties = loadCursorProperties();
            return OptionalLong.of(parseNonNegativeLong(properties, "nextOffset"));
        } catch (IOException | IllegalArgumentException | IllegalStateException invalid) {
            return OptionalLong.empty();
        }
    }

    public Optional<AuditIntegrityPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    public Path cursorPath() {
        return cursorPath;
    }

    private synchronized AuditIntegrityPage inspectPage(AuditIntegrityBudget budget) {
        Instant startedAt = Instant.now();
        S3SecurityAuditCommitSource.AuditCommitSnapshot sourceBefore =
                source.committedSnapshot();
        CursorRead cursor = readCursor(sourceBefore);
        VerificationState state = cursor.state();
        PageAccumulator page = new PageAccumulator(state, cursor.invalidated());

        if (state.targetBytes() == 0) {
            AuditIntegrityPage completed = page.complete(startedAt, "NONE", "NONE");
            deleteCursor();
            lastPage.set(completed);
            return completed;
        }

        BasicFileAttributes attributesBefore;
        try {
            attributesBefore = Files.readAttributes(
                    sourceBefore.file(), BasicFileAttributes.class);
            if (!attributesBefore.isRegularFile()
                    || attributesBefore.size() < state.targetBytes()) {
                AuditIntegrityPage failed = page.failSource(
                        startedAt, "SOURCE_UNAVAILABLE");
                writeCursor(state);
                lastPage.set(failed);
                return failed;
            }
        } catch (IOException | SecurityException unavailable) {
            AuditIntegrityPage failed = page.failSource(
                    startedAt, "SOURCE_UNAVAILABLE");
            writeCursor(state);
            lastPage.set(failed);
            return failed;
        }

        VerificationState advanced = state;
        try (FileChannel channel = FileChannel.open(
                sourceBefore.file(), StandardOpenOption.READ)) {
            advanced = verifyPage(channel, budget, state, page);
        } catch (IOException | SecurityException unavailable) {
            page.failSource("SOURCE_UNAVAILABLE");
            advanced = state;
        }

        if (!page.hasStopped()) {
            if (page.partialRecordBytes() > 0) {
                page.scanFailedRecord();
                page.stopVerification("INCOMPLETE_RECORD");
            } else if (!constantTimeEquals(
                    advanced.previousSha256(), state.targetTailSha256())) {
                page.stopVerification("TAIL_MISMATCH");
            }
        }

        if (sourceChanged(sourceBefore, state, attributesBefore)) {
            page.replaceWithSourceFailure("SOURCE_CHANGED");
            advanced = state;
        }

        AuditIntegrityPage result;
        if (page.hasStopped()) {
            result = page.incomplete(startedAt, advanced);
            writeCursor(advanced);
        } else {
            result = page.complete(startedAt, "NONE", "NONE");
            deleteCursor();
        }
        lastPage.set(result);
        return result;
    }

    private VerificationState verifyPage(
            FileChannel channel,
            AuditIntegrityBudget budget,
            VerificationState initial,
            PageAccumulator page) throws IOException {
        long readPosition = initial.nextOffset();
        long verifiedOffset = initial.nextOffset();
        long recordStart = initial.nextOffset();
        String previousHash = initial.previousSha256();
        byte[] record = new byte[MAXIMUM_RECORD_BYTES];
        int recordLength = 0;
        ByteBuffer window = ByteBuffer.allocate(READ_WINDOW_BYTES);

        while (readPosition < initial.targetBytes() && !page.hasStopped()) {
            if (budget.foregroundPressure().getAsBoolean()) {
                page.stopBound("FOREGROUND_PRESSURE");
                break;
            }
            if (!Instant.now().isBefore(budget.cycleDeadline())) {
                page.stopBound("CYCLE_DEADLINE");
                break;
            }
            if (page.scanned() >= budget.maximumRecords()) {
                page.stopBound("RECORD_LIMIT");
                break;
            }
            long remainingBudget = budget.maximumInspectedBytes()
                    - page.inspectedBytes();
            if (remainingBudget <= 0) {
                page.stopBound("BYTE_LIMIT");
                break;
            }

            int untilOversized = MAXIMUM_RECORD_BYTES + 1 - recordLength;
            int requested = (int) Math.min(
                    Math.min(READ_WINDOW_BYTES, remainingBudget),
                    Math.min(initial.targetBytes() - readPosition,
                            (long) untilOversized));
            window.clear();
            window.limit(requested);
            int read = channel.read(window, readPosition);
            if (read <= 0) {
                page.failSource("SOURCE_CHANGED");
                break;
            }
            page.addInspectedBytes(read);
            window.flip();
            int processed = 0;
            while (window.hasRemaining() && !page.hasStopped()) {
                byte value = window.get();
                processed++;
                if (value == '\n') {
                    page.scanRecord();
                    RecordVerification verified = verifyRecord(
                            record, recordLength, previousHash);
                    if (!verified.valid()) {
                        page.stopVerification(verified.failureReason());
                        break;
                    }
                    if (verified.legacy()) {
                        page.addLegacyFinding();
                    }
                    previousHash = verified.nextSha256();
                    verifiedOffset = readPosition + processed;
                    recordStart = verifiedOffset;
                    page.addVerifiedEndOffset(verifiedOffset);
                    recordLength = 0;
                    if (page.scanned() >= budget.maximumRecords()
                            && verifiedOffset < initial.targetBytes()) {
                        page.stopBound("RECORD_LIMIT");
                    }
                } else if (recordLength == MAXIMUM_RECORD_BYTES) {
                    page.scanFailedRecord();
                    page.stopVerification("RECORD_TOO_LARGE");
                } else {
                    record[recordLength++] = value;
                }
            }
            readPosition += read;
        }

        page.setPartialRecordBytes(recordLength);
        long checkpointOffset = page.verificationFailure()
                ? recordStart : verifiedOffset;
        return new VerificationState(
                initial.sourceSession(),
                initial.contentGeneration(),
                initial.targetBytes(),
                initial.targetTailSha256(),
                checkpointOffset,
                previousHash);
    }

    private boolean sourceChanged(
            S3SecurityAuditCommitSource.AuditCommitSnapshot before,
            VerificationState state,
            BasicFileAttributes attributesBefore) {
        S3SecurityAuditCommitSource.AuditCommitSnapshot after =
                source.committedSnapshot();
        if (!before.sourceSession().equals(after.sourceSession())
                || before.contentGeneration() != after.contentGeneration()
                || after.committedBytes() < state.targetBytes()) {
            return true;
        }
        try {
            BasicFileAttributes attributesAfter = Files.readAttributes(
                    before.file(), BasicFileAttributes.class);
            return !attributesAfter.isRegularFile()
                    || attributesAfter.size() < state.targetBytes()
                    || !Objects.equals(
                            attributesBefore.fileKey(), attributesAfter.fileKey());
        } catch (IOException | SecurityException unavailable) {
            return true;
        }
    }

    private CursorRead readCursor(
            S3SecurityAuditCommitSource.AuditCommitSnapshot snapshot) {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return new CursorRead(newState(snapshot), false);
        }
        try {
            Properties properties = loadCursorProperties();
            String version = required(properties, "version");
            String cursorPathFingerprint = required(properties, "sourcePathSha256");
            UUID sourceSession = UUID.fromString(
                    required(properties, "sourceSession"));
            long generation = parseNonNegativeLong(
                    properties, "contentGeneration");
            long targetBytes = parseNonNegativeLong(properties, "targetBytes");
            String targetTail = requiredHash(properties, "targetTailSha256");
            long nextOffset = parseNonNegativeLong(properties, "nextOffset");
            String previousHash = requiredHash(properties, "previousSha256");
            boolean valid = CURSOR_VERSION.equals(version)
                    && sourcePathFingerprint.equals(cursorPathFingerprint)
                    && sourceSession.equals(snapshot.sourceSession())
                    && generation == snapshot.contentGeneration()
                    && targetBytes <= snapshot.committedBytes()
                    && nextOffset <= targetBytes;
            if (!valid) {
                deleteCursor();
                return new CursorRead(newState(snapshot), true);
            }
            persistedCursor.set(true);
            return new CursorRead(new VerificationState(
                    sourceSession, generation, targetBytes, targetTail,
                    nextOffset, previousHash), false);
        } catch (IOException | IllegalArgumentException | IllegalStateException invalid) {
            deleteCursor();
            return new CursorRead(newState(snapshot), true);
        }
    }

    private VerificationState newState(
            S3SecurityAuditCommitSource.AuditCommitSnapshot snapshot) {
        return new VerificationState(
                snapshot.sourceSession(),
                snapshot.contentGeneration(),
                snapshot.committedBytes(),
                snapshot.committedTailSha256(),
                0,
                S3SecurityAuditCommitSource.GENESIS_SHA256);
    }

    private void writeCursor(VerificationState state) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(
                CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        String body = "version=" + CURSOR_VERSION + "\n"
                + "sourcePathSha256=" + sourcePathFingerprint + "\n"
                + "sourceSession=" + state.sourceSession() + "\n"
                + "contentGeneration=" + state.contentGeneration() + "\n"
                + "targetBytes=" + state.targetBytes() + "\n"
                + "targetTailSha256=" + state.targetTailSha256() + "\n"
                + "nextOffset=" + state.nextOffset() + "\n"
                + "previousSha256=" + state.previousSha256() + "\n";
        try {
            createDirectoriesDurably(parent);
            writeAndForceNew(temporary, body.getBytes(StandardCharsets.UTF_8));
            forceDirectory(parent);
            Files.move(temporary, cursorPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            forceDirectory(parent);
            persistedCursor.set(true);
        } catch (IOException failure) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // An unpublished temporary checkpoint is never verification authority.
            }
            throw new UncheckedIOException(
                    "Failed to publish security-audit integrity cursor", failure);
        }
    }

    private void deleteCursor() {
        if (!Files.exists(cursorPath)) {
            persistedCursor.set(false);
            return;
        }
        try {
            Path parent = cursorPath.getParent();
            forceDirectory(parent);
            Files.deleteIfExists(cursorPath);
            forceDirectory(parent);
            persistedCursor.set(false);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to remove security-audit integrity cursor", failure);
        }
    }

    private Properties loadCursorProperties() throws IOException {
        Properties properties = new Properties();
        properties.load(new StringReader(Files.readString(cursorPath)));
        return properties;
    }

    private static RecordVerification verifyRecord(
            byte[] record,
            int recordLength,
            String previousHash) {
        int normalizedLength = recordLength;
        if (normalizedLength > 0 && record[normalizedLength - 1] == '\r') {
            normalizedLength--;
        }
        int tabCount = 0;
        int lastTab = -1;
        for (int index = 0; index < normalizedLength; index++) {
            if (record[index] == '\t') {
                tabCount++;
                lastTab = index;
            }
        }
        if (tabCount == 9) {
            return RecordVerification.legacy(chainHash(
                    previousHash, record, 0, normalizedLength));
        }
        if (tabCount != 10 || normalizedLength - lastTab - 1 != 64
                || !lowercaseSha256(record, lastTab + 1)) {
            return RecordVerification.failure("MALFORMED_RECORD");
        }
        String expected = chainHash(previousHash, record, 0, lastTab);
        if (!constantTimeAsciiEquals(expected, record, lastTab + 1)) {
            return RecordVerification.failure("CHAIN_MISMATCH");
        }
        return RecordVerification.valid(new String(
                record, lastTab + 1, 64, StandardCharsets.US_ASCII));
    }

    private static String chainHash(
            String previousHash,
            byte[] fields,
            int offset,
            int length) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(previousHash.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) '\n');
            digest.update(fields, offset, length);
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static boolean lowercaseSha256(byte[] value, int offset) {
        for (int index = 0; index < 64; index++) {
            byte candidate = value[offset + index];
            if (!((candidate >= '0' && candidate <= '9')
                    || (candidate >= 'a' && candidate <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    private static boolean constantTimeAsciiEquals(
            String expected,
            byte[] actual,
            int actualOffset) {
        byte[] expectedAscii = expected.getBytes(StandardCharsets.US_ASCII);
        int difference = expectedAscii.length ^ 64;
        for (int index = 0; index < 64; index++) {
            difference |= expectedAscii[index] ^ actual[actualOffset + index];
        }
        return difference == 0;
    }

    private static boolean constantTimeEquals(String first, String second) {
        return MessageDigest.isEqual(
                first.getBytes(StandardCharsets.UTF_8),
                second.getBytes(StandardCharsets.UTF_8));
    }

    private static String fingerprint(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Security-audit integrity cursor field is missing: " + name);
        }
        return value.trim();
    }

    private static String requiredHash(Properties properties, String name) {
        String value = required(properties, name);
        if (!SHA256.matcher(value).matches()) {
            throw new IllegalStateException(
                    "Security-audit integrity cursor hash is invalid: " + name);
        }
        return value;
    }

    private static long parseNonNegativeLong(Properties properties, String name) {
        long value = Long.parseLong(required(properties, name));
        if (value < 0) {
            throw new IllegalStateException(
                    "Security-audit integrity cursor value is negative: " + name);
        }
        return value;
    }

    private static void createDirectoriesDurably(Path directory) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        if (Files.isDirectory(absolute)) {
            return;
        }
        Path parent = absolute.getParent();
        if (parent == null) {
            throw new IOException("Cursor directory has no parent: " + directory);
        }
        createDirectoriesDurably(parent);
        try {
            Files.createDirectory(absolute);
        } catch (java.nio.file.FileAlreadyExistsException concurrent) {
            if (!Files.isDirectory(absolute)) {
                throw concurrent;
            }
            return;
        }
        forceDirectory(absolute);
        forceDirectory(parent);
    }

    private static void writeAndForceNew(Path file, byte[] bytes) throws IOException {
        try (FileChannel channel = FileChannel.open(
                file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer remaining = ByteBuffer.wrap(bytes);
            while (remaining.hasRemaining()) {
                channel.write(remaining);
            }
            channel.force(true);
        }
    }

    private static void forceDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(
                directory.toAbsolutePath().normalize(), StandardOpenOption.READ)) {
            channel.force(true);
        } catch (UnsupportedOperationException unsupported) {
            throw new IOException(
                    "Filesystem provider cannot force cursor directory " + directory,
                    unsupported);
        }
    }

    public record AuditIntegrityBudget(
            int maximumRecords,
            long maximumInspectedBytes,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public AuditIntegrityBudget {
            if (maximumRecords <= 0) {
                throw new IllegalArgumentException(
                        "audit integrity maximum records must be positive");
            }
            if (maximumInspectedBytes <= 0) {
                throw new IllegalArgumentException(
                        "audit integrity maximum inspected bytes must be positive");
            }
            Objects.requireNonNull(cycleDeadline,
                    "audit integrity cycle deadline must not be null");
            Objects.requireNonNull(foregroundPressure,
                    "audit integrity foreground pressure must not be null");
        }
    }

    /** Internal page evidence. Audit record fields never enter operator task status. */
    public record AuditIntegrityPage(
            Instant startedAt,
            Instant completedAt,
            List<Long> verifiedRecordEndOffsets,
            long targetCommittedBytes,
            long startingOffset,
            long endingOffset,
            long scanned,
            long inspectedBytes,
            long blocked,
            long failed,
            boolean incomplete,
            String stopReason,
            String failureCategory,
            boolean cursorInvalidated,
            int maximumRetainedRecordBytes,
            int readWindowBytes) {
        public AuditIntegrityPage {
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            verifiedRecordEndOffsets = List.copyOf(verifiedRecordEndOffsets);
            stopReason = Objects.requireNonNull(stopReason, "stopReason must not be null");
            failureCategory = Objects.requireNonNull(
                    failureCategory, "failureCategory must not be null");
            if (targetCommittedBytes < 0 || startingOffset < 0 || endingOffset < 0
                    || startingOffset > targetCommittedBytes
                    || endingOffset > targetCommittedBytes
                    || scanned < 0 || inspectedBytes < 0 || blocked < 0 || failed < 0
                    || failed > blocked || verifiedRecordEndOffsets.size() > scanned) {
                throw new IllegalArgumentException(
                        "audit integrity page counters are inconsistent");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "audit integrity incomplete state and stop reason must agree");
            }
            if (failed > 0 && "NONE".equals(failureCategory)) {
                throw new IllegalArgumentException(
                        "audit integrity failures require a category");
            }
            if (failed == 0 && !"NONE".equals(failureCategory)) {
                throw new IllegalArgumentException(
                        "audit integrity category requires a failure");
            }
            if (maximumRetainedRecordBytes != MAXIMUM_RECORD_BYTES
                    || readWindowBytes != READ_WINDOW_BYTES) {
                throw new IllegalArgumentException(
                        "audit integrity memory bounds must remain fixed");
            }
        }
    }

    private record CursorRead(VerificationState state, boolean invalidated) {
    }

    private record VerificationState(
            UUID sourceSession,
            long contentGeneration,
            long targetBytes,
            String targetTailSha256,
            long nextOffset,
            String previousSha256) {
    }

    private record RecordVerification(
            boolean valid,
            boolean legacy,
            String nextSha256,
            String failureReason) {
        private static RecordVerification valid(String nextSha256) {
            return new RecordVerification(true, false, nextSha256, "NONE");
        }

        private static RecordVerification legacy(String nextSha256) {
            return new RecordVerification(true, true, nextSha256, "NONE");
        }

        private static RecordVerification failure(String reason) {
            return new RecordVerification(false, false, "", reason);
        }
    }

    private static final class PageAccumulator {
        private final VerificationState initial;
        private final boolean cursorInvalidated;
        private final List<Long> verifiedEnds = new ArrayList<>();
        private long scanned;
        private long inspectedBytes;
        private long blocked;
        private long failed;
        private int partialRecordBytes;
        private String stopReason = "NONE";
        private String failureCategory = "NONE";
        private boolean verificationFailure;

        private PageAccumulator(
                VerificationState initial,
                boolean cursorInvalidated) {
            this.initial = initial;
            this.cursorInvalidated = cursorInvalidated;
        }

        private long scanned() {
            return scanned;
        }

        private long inspectedBytes() {
            return inspectedBytes;
        }

        private int partialRecordBytes() {
            return partialRecordBytes;
        }

        private boolean hasStopped() {
            return !"NONE".equals(stopReason);
        }

        private boolean verificationFailure() {
            return verificationFailure;
        }

        private void addInspectedBytes(long bytes) {
            inspectedBytes += bytes;
        }

        private void scanRecord() {
            scanned++;
        }

        private void scanFailedRecord() {
            scanned++;
        }

        private void addVerifiedEndOffset(long offset) {
            verifiedEnds.add(offset);
        }

        private void addLegacyFinding() {
            blocked++;
        }

        private void setPartialRecordBytes(int bytes) {
            partialRecordBytes = bytes;
        }

        private void stopBound(String reason) {
            stopReason = reason;
        }

        private void stopVerification(String reason) {
            blocked++;
            failed++;
            stopReason = reason;
            failureCategory = "AuditIntegrityVerificationFailure";
            verificationFailure = true;
        }

        private void failSource(String reason) {
            blocked++;
            failed++;
            stopReason = reason;
            failureCategory = "AuditIntegritySourceFailure";
        }

        private AuditIntegrityPage failSource(Instant startedAt, String reason) {
            failSource(reason);
            return incomplete(startedAt, initial);
        }

        private void replaceWithSourceFailure(String reason) {
            verifiedEnds.clear();
            scanned = 0;
            blocked = 1;
            failed = 1;
            stopReason = reason;
            failureCategory = "AuditIntegritySourceFailure";
            verificationFailure = false;
        }

        private AuditIntegrityPage incomplete(
                Instant startedAt,
                VerificationState advanced) {
            return result(startedAt, advanced.nextOffset(), true,
                    stopReason, failureCategory);
        }

        private AuditIntegrityPage complete(
                Instant startedAt,
                String stopReason,
                String failureCategory) {
            return result(startedAt, initial.targetBytes(), false,
                    stopReason, failureCategory);
        }

        private AuditIntegrityPage result(
                Instant startedAt,
                long endingOffset,
                boolean incomplete,
                String reason,
                String category) {
            return new AuditIntegrityPage(
                    startedAt,
                    Instant.now(),
                    List.copyOf(verifiedEnds),
                    initial.targetBytes(),
                    initial.nextOffset(),
                    endingOffset,
                    scanned,
                    inspectedBytes,
                    blocked,
                    failed,
                    incomplete,
                    reason,
                    category,
                    cursorInvalidated,
                    MAXIMUM_RECORD_BYTES,
                    READ_WINDOW_BYTES);
        }
    }
}
