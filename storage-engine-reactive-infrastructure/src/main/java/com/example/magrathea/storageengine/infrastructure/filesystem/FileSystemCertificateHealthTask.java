package com.example.magrathea.storageengine.infrastructure.filesystem;

import reactor.core.publisher.Mono;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;

/**
 * Timer-free bounded observation of configured public X.509 certificate files.
 *
 * <p>The supplied bindings are an immutable process-start configuration snapshot. Each page seeks
 * in canonical stable-role order and retains at most the offered records plus one continuation.
 * Certificate bytes are read one file at a time, up to both the offered byte budget and the hard
 * one-mebibyte per-file ceiling. The provider never receives key paths and cannot rotate material,
 * modify trust, reload a transport, or change readiness.</p>
 *
 * <p>The durable cursor contains only a base64 role identity and a SHA-256 configuration
 * fingerprint. A changed role/path configuration, malformed cursor, or lost cursor restarts from
 * the first finite read-only page. Status adapters expose only aggregate counters and cursor
 * presence.</p>
 */
public final class FileSystemCertificateHealthTask {

    public static final long MAXIMUM_CERTIFICATE_FILE_BYTES = 1_048_576L;

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME = "certificate-health.cursor";
    private static final Pattern STABLE_ID = Pattern.compile("[a-z0-9][a-z0-9-]{0,63}");

    private final List<CertificateBinding> bindings;
    private final Path cursorPath;
    private final Duration expiryWarning;
    private final Clock validityClock;
    private final String configurationFingerprint;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<CertificateHealthPage> lastPage = new AtomicReference<>();

    public FileSystemCertificateHealthTask(
            List<CertificateBinding> bindings,
            Path cursorRoot,
            Duration expiryWarning,
            Clock validityClock) {
        Objects.requireNonNull(bindings, "bindings must not be null");
        if (bindings.isEmpty()) {
            throw new IllegalArgumentException("certificate-health bindings must not be empty");
        }
        List<CertificateBinding> canonical = bindings.stream()
                .map(binding -> Objects.requireNonNull(binding,
                        "certificate-health binding must not be null"))
                .sorted(Comparator.comparing(CertificateBinding::stableId))
                .toList();
        for (int index = 1; index < canonical.size(); index++) {
            if (canonical.get(index - 1).stableId().equals(canonical.get(index).stableId())) {
                throw new IllegalArgumentException(
                        "duplicate certificate-health stable identity");
            }
        }
        this.bindings = List.copyOf(canonical);
        Path root = Objects.requireNonNull(cursorRoot, "cursorRoot must not be null")
                .toAbsolutePath().normalize();
        this.cursorPath = root.resolve("system-health").resolve(CURSOR_FILE_NAME);
        this.expiryWarning = Objects.requireNonNull(
                expiryWarning, "expiryWarning must not be null");
        if (expiryWarning.isNegative()) {
            throw new IllegalArgumentException(
                    "certificate-health expiry warning must not be negative");
        }
        this.validityClock = Objects.requireNonNull(
                validityClock, "validityClock must not be null");
        this.configurationFingerprint = fingerprint(this.bindings);
        this.persistedCursor = new AtomicBoolean(Files.isRegularFile(cursorPath));
    }

    /** Executes one finite page on the subscribing lifecycle-owned maintenance worker. */
    public Mono<CertificateHealthPage> runPage(CertificateHealthBudget budget) {
        Objects.requireNonNull(budget, "budget must not be null");
        return Mono.fromCallable(() -> inspectPage(budget));
    }

    /** Constant-time evidence for task status. */
    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal restart evidence. Operator status exposes only cursor presence. */
    public Optional<String> currentCursor() {
        return readCursor().afterStableId();
    }

    public Optional<CertificateHealthPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    private synchronized CertificateHealthPage inspectPage(
            CertificateHealthBudget budget) {
        Instant startedAt = Instant.now();
        CursorRead cursor = readCursor();
        Optional<String> before = cursor.afterStableId();
        int start = seekAfter(before);
        long requestedEnd = (long) start + budget.maximumRecords() + 1L;
        int offeredEnd = (int) Math.min(bindings.size(), requestedEnd);
        List<CertificateBinding> offered = bindings.subList(start, offeredEnd);

        List<String> inspected = new ArrayList<>();
        Map<String, Long> categories = new LinkedHashMap<>();
        Optional<String> lastStable = before;
        long inspectedBytes = 0;
        long blocked = 0;
        long failed = 0;
        String stopReason = "NONE";

        for (CertificateBinding binding : offered) {
            if (budget.foregroundPressure().getAsBoolean()) {
                stopReason = "FOREGROUND_PRESSURE";
                break;
            }
            if (!Instant.now().isBefore(budget.cycleDeadline())) {
                stopReason = "CYCLE_DEADLINE";
                break;
            }
            if (inspected.size() >= budget.maximumRecords()) {
                stopReason = "RECORD_LIMIT";
                break;
            }

            long remainingBytes = budget.maximumInspectedBytes() - inspectedBytes;
            FileInspection observation = inspect(binding, remainingBytes);
            if (observation.byteBudgetExhausted()) {
                stopReason = "BYTE_LIMIT";
                break;
            }

            inspected.add(binding.stableId());
            inspectedBytes += observation.inspectedBytes();
            if (observation.blocked()) {
                blocked++;
            }
            if (observation.failed()) {
                failed++;
            }
            observation.category().ifPresent(category ->
                    categories.merge(category, 1L, Long::sum));
            if (observation.sourceChanged()) {
                stopReason = "SOURCE_CHANGED";
                break;
            }
            lastStable = Optional.of(binding.stableId());
        }

        boolean incomplete = !"NONE".equals(stopReason);
        CertificateHealthPage page = new CertificateHealthPage(
                startedAt,
                Instant.now(),
                List.copyOf(inspected),
                offered.size(),
                inspected.size(),
                inspectedBytes,
                blocked,
                failed,
                incomplete,
                stopReason,
                Map.copyOf(categories),
                incomplete ? lastStable : Optional.empty(),
                cursor.invalidated(),
                1);
        publishCursor(before, page);
        lastPage.set(page);
        return page;
    }

    private FileInspection inspect(
            CertificateBinding binding,
            long remainingBytes) {
        BasicFileAttributes before;
        try {
            before = Files.readAttributes(
                    binding.certificatePath(), BasicFileAttributes.class);
        } catch (IOException | SecurityException failure) {
            return FileInspection.failure("CERTIFICATE_UNREADABLE", 0);
        }
        if (!before.isRegularFile()) {
            return FileInspection.failure(
                    "CERTIFICATE_MISSING_OR_NOT_REGULAR", 0);
        }
        if (before.size() > MAXIMUM_CERTIFICATE_FILE_BYTES) {
            return FileInspection.failure("CERTIFICATE_FILE_TOO_LARGE", 0);
        }
        if (before.size() > remainingBytes) {
            return FileInspection.byteLimit();
        }

        byte[] bytes = new byte[(int) before.size()];
        int consumed = 0;
        try (FileChannel channel = FileChannel.open(
                binding.certificatePath(), StandardOpenOption.READ)) {
            ByteBuffer target = ByteBuffer.wrap(bytes);
            while (target.hasRemaining()) {
                int read = channel.read(target);
                if (read < 0) {
                    break;
                }
                if (read == 0) {
                    break;
                }
                consumed += read;
            }
        } catch (IOException | SecurityException failure) {
            return FileInspection.failure("CERTIFICATE_UNREADABLE", consumed);
        }

        BasicFileAttributes after;
        try {
            after = Files.readAttributes(
                    binding.certificatePath(), BasicFileAttributes.class);
        } catch (IOException | SecurityException failure) {
            return FileInspection.changed(consumed);
        }
        if (consumed != bytes.length || changed(before, after)) {
            return FileInspection.changed(consumed);
        }

        try {
            Collection<? extends java.security.cert.Certificate> parsed =
                    CertificateFactory.getInstance("X.509")
                            .generateCertificates(new ByteArrayInputStream(bytes));
            if (parsed.isEmpty()) {
                return FileInspection.failure("CERTIFICATE_INVALID", consumed);
            }
            String finding = classify(parsed, validityClock.instant(), expiryWarning);
            return finding == null
                    ? FileInspection.healthy(consumed)
                    : FileInspection.finding(finding, consumed);
        } catch (CertificateException | RuntimeException invalid) {
            return FileInspection.failure("CERTIFICATE_INVALID", consumed);
        }
    }

    private static String classify(
            Collection<? extends java.security.cert.Certificate> parsed,
            Instant now,
            Duration warning) throws CertificateException {
        boolean expiring = false;
        boolean notYetValid = false;
        for (java.security.cert.Certificate certificate : parsed) {
            if (!(certificate instanceof X509Certificate x509)) {
                throw new CertificateException("configured certificate is not X.509");
            }
            Instant notBefore = x509.getNotBefore().toInstant();
            Instant notAfter = x509.getNotAfter().toInstant();
            if (!now.isBefore(notAfter)) {
                return "EXPIRED";
            }
            if (now.isBefore(notBefore)) {
                notYetValid = true;
            } else if (!notAfter.isAfter(warningBoundary(now, warning))) {
                expiring = true;
            }
        }
        if (notYetValid) {
            return "NOT_YET_VALID";
        }
        return expiring ? "EXPIRING" : null;
    }

    private static Instant warningBoundary(Instant now, Duration warning) {
        try {
            return now.plus(warning);
        } catch (ArithmeticException overflow) {
            return Instant.MAX;
        }
    }

    private static boolean changed(
            BasicFileAttributes before,
            BasicFileAttributes after) {
        return before.size() != after.size()
                || !before.lastModifiedTime().equals(after.lastModifiedTime())
                || !Objects.equals(before.fileKey(), after.fileKey())
                || !after.isRegularFile();
    }

    private int seekAfter(Optional<String> afterStableId) {
        if (afterStableId.isEmpty()) {
            return 0;
        }
        String value = afterStableId.orElseThrow();
        int low = 0;
        int high = bindings.size();
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (bindings.get(middle).stableId().compareTo(value) <= 0) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    private CursorRead readCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return CursorRead.empty(false);
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            String version = required(properties, "version");
            String fingerprint = required(properties, "configurationSha256");
            String encoded = required(properties, "afterStableIdBase64");
            String decoded = new String(
                    Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
            if (!CURSOR_VERSION.equals(version)
                    || !configurationFingerprint.equals(fingerprint)
                    || bindings.stream().noneMatch(binding ->
                            binding.stableId().equals(decoded))) {
                invalidateCursor();
                return CursorRead.empty(true);
            }
            persistedCursor.set(true);
            return new CursorRead(Optional.of(decoded), false);
        } catch (IllegalArgumentException | IllegalStateException malformed) {
            invalidateCursor();
            return CursorRead.empty(true);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to read certificate-health cursor", failure);
        }
    }

    private void publishCursor(
            Optional<String> before,
            CertificateHealthPage page) {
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

    private void writeCursor(String afterStableId) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(
                CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        String encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(
                afterStableId.getBytes(StandardCharsets.UTF_8));
        String body = "version=" + CURSOR_VERSION + "\n"
                + "configurationSha256=" + configurationFingerprint + "\n"
                + "afterStableIdBase64=" + encoded + "\n";
        try {
            FileSystemDurability.createDirectoriesDurably(parent);
            FileSystemDurability.writeAndForceNew(
                    temporary, body.getBytes(StandardCharsets.UTF_8));
            FileSystemDurability.atomicReplaceAndForceParent(temporary, cursorPath);
            persistedCursor.set(true);
        } catch (IOException failure) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // A later storage-root sweep may remove an unpublished temporary cursor.
            }
            throw new UncheckedIOException(
                    "Failed to publish certificate-health cursor", failure);
        }
    }

    private void invalidateCursor() {
        deleteCursor();
    }

    private void deleteCursor() {
        if (!Files.exists(cursorPath)) {
            persistedCursor.set(false);
            return;
        }
        try {
            FileSystemDurability.deleteAndForceParent(cursorPath);
            persistedCursor.set(false);
        } catch (IOException failure) {
            throw new UncheckedIOException(
                    "Failed to remove certificate-health cursor", failure);
        }
    }

    private static String fingerprint(List<CertificateBinding> bindings) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (CertificateBinding binding : bindings) {
                digest.update(binding.stableId().getBytes(StandardCharsets.UTF_8));
                digest.update((byte) 0);
                digest.update(binding.certificatePath().toString()
                        .getBytes(StandardCharsets.UTF_8));
                digest.update((byte) 0xff);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Certificate-health cursor field is missing: " + name);
        }
        return value;
    }

    public record CertificateBinding(String stableId, Path certificatePath) {
        public CertificateBinding {
            stableId = Objects.requireNonNull(
                    stableId, "stableId must not be null").trim();
            if (!STABLE_ID.matcher(stableId).matches()) {
                throw new IllegalArgumentException(
                        "certificate-health stable identity is invalid");
            }
            certificatePath = Objects.requireNonNull(
                    certificatePath, "certificatePath must not be null")
                    .toAbsolutePath().normalize();
        }
    }

    public record CertificateHealthBudget(
            int maximumRecords,
            long maximumInspectedBytes,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public CertificateHealthBudget {
            if (maximumRecords <= 0) {
                throw new IllegalArgumentException(
                        "certificate-health maximum records must be positive");
            }
            if (maximumInspectedBytes <= 0) {
                throw new IllegalArgumentException(
                        "certificate-health maximum inspected bytes must be positive");
            }
            Objects.requireNonNull(cycleDeadline,
                    "cycleDeadline must not be null");
            Objects.requireNonNull(foregroundPressure,
                    "foregroundPressure must not be null");
        }
    }

    /** Internal page evidence. Configured role identities never enter operator status. */
    public record CertificateHealthPage(
            Instant startedAt,
            Instant completedAt,
            List<String> inspectedRoleIds,
            long catalogEntriesRead,
            long scanned,
            long inspectedBytes,
            long blocked,
            long failed,
            boolean incomplete,
            String stopReason,
            Map<String, Long> findingCategories,
            Optional<String> nextCursor,
            boolean cursorInvalidated,
            int maximumRetainedCertificateFiles) {
        public CertificateHealthPage {
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            inspectedRoleIds = List.copyOf(inspectedRoleIds);
            stopReason = Objects.requireNonNull(
                    stopReason, "stopReason must not be null");
            findingCategories = Map.copyOf(findingCategories);
            nextCursor = Objects.requireNonNull(
                    nextCursor, "nextCursor must not be null");
            if (catalogEntriesRead < 0 || scanned < 0 || inspectedBytes < 0
                    || blocked < 0 || failed < 0 || scanned > catalogEntriesRead
                    || blocked > scanned || failed > blocked) {
                throw new IllegalArgumentException(
                        "certificate-health page counters are inconsistent");
            }
            if (scanned != inspectedRoleIds.size()) {
                throw new IllegalArgumentException(
                        "certificate-health scanned count and identities differ");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "certificate-health incomplete state and stop reason must agree");
            }
            if (!incomplete && nextCursor.isPresent()) {
                throw new IllegalArgumentException(
                        "completed certificate-health page cannot retain a cursor");
            }
            if (maximumRetainedCertificateFiles != 1) {
                throw new IllegalArgumentException(
                        "certificate-health must retain at most one file at a time");
            }
        }
    }

    private record CursorRead(
            Optional<String> afterStableId,
            boolean invalidated) {
        private static CursorRead empty(boolean invalidated) {
            return new CursorRead(Optional.empty(), invalidated);
        }
    }

    private record FileInspection(
            long inspectedBytes,
            boolean blocked,
            boolean failed,
            boolean byteBudgetExhausted,
            boolean sourceChanged,
            Optional<String> category) {
        private static FileInspection healthy(long bytes) {
            return new FileInspection(bytes, false, false,
                    false, false, Optional.empty());
        }

        private static FileInspection finding(String category, long bytes) {
            return new FileInspection(bytes, true, false,
                    false, false, Optional.of(category));
        }

        private static FileInspection failure(String category, long bytes) {
            return new FileInspection(bytes, true, true,
                    false, false, Optional.of(category));
        }

        private static FileInspection byteLimit() {
            return new FileInspection(0, false, false,
                    true, false, Optional.empty());
        }

        private static FileInspection changed(long bytes) {
            return new FileInspection(bytes, true, false,
                    false, true, Optional.of("CERTIFICATE_SOURCE_CHANGED"));
        }
    }
}
