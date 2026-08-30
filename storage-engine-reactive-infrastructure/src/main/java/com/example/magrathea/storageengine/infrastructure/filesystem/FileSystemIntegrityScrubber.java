package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.function.BooleanSupplier;

/**
 * Verifies the final persisted representation of manifest-owned artifacts.
 *
 * <p>The calendar-facing API is {@link #scrubPage(Path, RepairPolicy, Optional, ScrubBudget)}.
 * It owns no timer, thread, executor, listener, or subscription. Every page cooperatively checks
 * record, payload-byte, repair, deadline, and foreground-pressure bounds. Its opaque cursor points
 * at the next candidate and can therefore be persisted by the lifecycle-owned task adapter.</p>
 *
 * <p>The scrubber hashes bytes before read-time decompression or decryption. Compressed bytes and
 * authenticated ciphertext are consequently protected without loading plaintext or encryption
 * keys into this background process.</p>
 */
@Component
public class FileSystemIntegrityScrubber {

    private static final Logger log = LoggerFactory.getLogger(FileSystemIntegrityScrubber.class);
    private static final String CHECKSUM_SUFFIX = ".sha256";
    private static final long MAXIMUM_MANIFEST_BYTES = 1_048_576L;
    private static final int HASH_BLOCK_BYTES = 64 * 1024;

    private final Clock clock;

    public FileSystemIntegrityScrubber() {
        this(Clock.systemUTC());
    }

    public FileSystemIntegrityScrubber(Clock clock) {
        this.clock = java.util.Objects.requireNonNull(clock, "clock must not be null");
    }

    /**
     * Compatibility entry point for explicit mechanism tests and operator tools.
     * Production calendar composition uses bounded {@link #scrubPage} calls instead.
     */
    public ScrubReport scrub(Path storageRoot, RepairPolicy repairPolicy) {
        java.util.Objects.requireNonNull(storageRoot, "storageRoot must not be null");
        java.util.Objects.requireNonNull(repairPolicy, "repairPolicy must not be null");
        Instant startedAt = clock.instant();
        List<ScrubFinding> findings = new ArrayList<>();
        long[] inspected = {0};

        Path manifestsRoot = manifestsRoot(storageRoot);
        if (Files.isDirectory(manifestsRoot)) {
            try (var manifests = Files.list(manifestsRoot)) {
                manifests.filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS))
                        .filter(path -> isManifestName(path.getFileName().toString()))
                        .sorted()
                        .forEach(path -> {
                            try {
                                inspectManifest(storageRoot, path, findings, inspected);
                            } catch (RuntimeException error) {
                                log.warn("Skipping invalid manifest during artifact scrub", error);
                            }
                        });
            } catch (IOException error) {
                throw new UncheckedIOException("Failed to list manifests for integrity scrubbing", error);
            }
        }

        if (repairPolicy == RepairPolicy.QUARANTINE) {
            findings.forEach(finding -> quarantine(storageRoot, finding));
        }
        ScrubReport report = new ScrubReport(
                startedAt, clock.instant(), inspected[0], List.copyOf(findings));
        log.info("Storage integrity scrub completed inspectedArtifacts={} findingCount={} repairPolicy={}",
                report.inspectedArtifacts(), report.findings().size(), repairPolicy);
        return report;
    }

    /** Runs one finite page and returns a cursor for the next not-yet-completed candidate. */
    public ScrubPage scrubPage(
            Path storageRoot,
            RepairPolicy repairPolicy,
            Optional<ScrubCursor> requestedCursor,
            ScrubBudget budget) {
        java.util.Objects.requireNonNull(storageRoot, "storageRoot must not be null");
        java.util.Objects.requireNonNull(repairPolicy, "repairPolicy must not be null");
        java.util.Objects.requireNonNull(requestedCursor, "requestedCursor must not be null");
        java.util.Objects.requireNonNull(budget, "budget must not be null");

        Instant startedAt = clock.instant();
        PageAccumulator accumulated = new PageAccumulator();
        ScrubCursor cursor = requestedCursor.orElse(null);
        String initialStop = stopReason(budget);
        if (initialStop != null) {
            return accumulated.finish(startedAt, clock.instant(), cursor, true, initialStop);
        }

        Path manifestsRoot = manifestsRoot(storageRoot);
        if (!Files.isDirectory(manifestsRoot)) {
            return accumulated.finish(startedAt, clock.instant(), null, false, "COMPLETE");
        }

        if (cursor == null) {
            Discovery discovery = discoverNextManifest(manifestsRoot, null, budget);
            if (discovery.stopReason() != null) {
                return accumulated.finish(
                        startedAt, clock.instant(), null, true, discovery.stopReason());
            }
            if (discovery.manifestFileName() == null) {
                return accumulated.finish(startedAt, clock.instant(), null, false, "COMPLETE");
            }
            cursor = new ScrubCursor(discovery.manifestFileName(), 0, 0);
        }

        while (true) {
            String stop = stopReason(budget);
            if (stop != null) {
                return accumulated.finish(startedAt, clock.instant(), cursor, true, stop);
            }
            if (accumulated.inspectedRecords >= budget.maximumRecords()) {
                return accumulated.finish(
                        startedAt, clock.instant(), cursor, true, "RECORD_LIMIT");
            }

            Path manifestFile = manifestsRoot.resolve(cursor.manifestFileName());
            ManifestView manifest;
            try {
                manifest = readManifest(manifestFile);
            } catch (RuntimeException invalidManifest) {
                accumulated.inspectedRecords++;
                accumulated.failed++;
                accumulated.failure("INVALID_MANIFEST");
                log.warn("Skipping invalid manifest during bounded artifact scrub category={}",
                        invalidManifest.getClass().getSimpleName());
                CursorAdvance advance = nextManifest(
                        manifestsRoot, cursor.manifestFileName(), budget);
                if (advance.stopReason() != null) {
                    return accumulated.finish(startedAt, clock.instant(),
                            new ScrubCursor(cursor.manifestFileName(), Integer.MAX_VALUE, 0),
                            true, advance.stopReason());
                }
                if (advance.cursor() == null) {
                    return accumulated.finish(
                            startedAt, clock.instant(), null, false, "COMPLETE");
                }
                cursor = advance.cursor();
                continue;
            }

            if (cursor.artifactOrdinal() >= manifest.artifactCount()) {
                CursorAdvance advance = nextManifest(
                        manifestsRoot, cursor.manifestFileName(), budget);
                if (advance.stopReason() != null) {
                    return accumulated.finish(
                            startedAt, clock.instant(), cursor, true, advance.stopReason());
                }
                if (advance.cursor() == null) {
                    return accumulated.finish(
                            startedAt, clock.instant(), null, false, "COMPLETE");
                }
                cursor = advance.cursor();
                continue;
            }

            ArtifactCandidate candidate;
            try {
                candidate = candidate(storageRoot, manifest, cursor);
            } catch (RuntimeException invalidManifest) {
                accumulated.inspectedRecords++;
                accumulated.failed++;
                accumulated.failure("INVALID_MANIFEST");
                cursor = new ScrubCursor(
                        cursor.manifestFileName(), manifest.artifactCount(), 0);
                continue;
            }

            if (cursor.locationOrdinal() >= candidate.locations().size()) {
                cursor = new ScrubCursor(
                        cursor.manifestFileName(), cursor.artifactOrdinal() + 1, 0);
                continue;
            }

            Path artifact = candidate.artifactAt(cursor.locationOrdinal());
            Path quarantined = quarantinePath(storageRoot, artifact);
            if (!Files.isRegularFile(artifact, LinkOption.NOFOLLOW_LINKS)
                    && Files.isRegularFile(quarantined, LinkOption.NOFOLLOW_LINKS)) {
                accumulated.inspectedRecords++;
                accumulated.skipped++;
                cursor = advanceWithinManifest(cursor, candidate.locations().size());
                continue;
            }

            long remainingBytes = budget.maximumInspectedBytes() - accumulated.inspectedBytes;
            long artifactLength = regularFileLength(artifact);
            if (artifactLength > remainingBytes) {
                accumulated.blocked++;
                accumulated.failure("BYTE_LIMIT_BLOCKED");
                return accumulated.finish(
                        startedAt, clock.instant(), cursor, true, "BYTE_LIMIT");
            }

            Verification verification = verifyFinalRepresentationBounded(
                    artifact,
                    candidate.expectedChecksum(),
                    candidate.checksumAlgorithm(),
                    artifactLength,
                    remainingBytes,
                    budget);
            accumulated.inspectedBytes += verification.inspectedBytes();
            if (verification.stopReason() != null) {
                return accumulated.finish(startedAt, clock.instant(), cursor, true,
                        verification.stopReason());
            }

            accumulated.inspectedRecords++;
            if (verification.failure() != null) {
                ScrubFinding finding = new ScrubFinding(
                        candidate.kind(),
                        candidate.artifactId(),
                        manifest.manifestId(),
                        artifact,
                        candidate.transformations(),
                        verification.failure());
                accumulated.findings.add(finding);
                accumulated.failure(failureCategory(verification.failure()));
                if (repairPolicy == RepairPolicy.QUARANTINE) {
                    if (accumulated.quarantined >= budget.maximumRepairs()) {
                        accumulated.blocked++;
                        accumulated.failure("REPAIR_LIMIT_BLOCKED");
                        return accumulated.finish(
                                startedAt, clock.instant(), cursor, true, "REPAIR_LIMIT");
                    }
                    quarantine(storageRoot, finding);
                    accumulated.quarantined++;
                }
            }
            cursor = advanceWithinManifest(cursor, candidate.locations().size());
        }
    }

    private void inspectManifest(
            Path storageRoot,
            Path manifestFile,
            List<ScrubFinding> findings,
            long[] inspected) {
        ManifestView manifest = readManifest(manifestFile);
        for (int ordinal = 0; ordinal < manifest.artifactCount(); ordinal++) {
            ScrubCursor cursor = new ScrubCursor(
                    manifestFile.getFileName().toString(), ordinal, 0);
            ArtifactCandidate candidate = candidate(storageRoot, manifest, cursor);
            for (Path artifact : candidate.artifacts()) {
                inspected[0]++;
                Path quarantined = quarantinePath(storageRoot, artifact);
                if (!Files.isRegularFile(artifact, LinkOption.NOFOLLOW_LINKS)
                        && Files.isRegularFile(quarantined, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                String failure = verifyFinalRepresentation(
                        artifact, candidate.expectedChecksum(), candidate.checksumAlgorithm());
                if (failure != null) {
                    findings.add(new ScrubFinding(
                            candidate.kind(),
                            candidate.artifactId(),
                            manifest.manifestId(),
                            artifact,
                            candidate.transformations(),
                            failure));
                }
            }
        }
    }

    private ManifestView readManifest(Path manifestFile) {
        try {
            if (!Files.isRegularFile(manifestFile, LinkOption.NOFOLLOW_LINKS)) {
                throw new IllegalArgumentException("manifest is not a regular file");
            }
            if (Files.size(manifestFile) > MAXIMUM_MANIFEST_BYTES) {
                throw new IllegalArgumentException("manifest exceeds the scrub metadata limit");
            }
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(manifestFile)));
            int schemaVersion = Integer.parseInt(
                    properties.getProperty("manifest.schemaVersion", "0"));
            String countKey = schemaVersion >= 2 ? "artifactCount" : "chunkCount";
            int artifactCount = Integer.parseInt(properties.getProperty(countKey, "0"));
            if (artifactCount < 0) {
                throw new IllegalArgumentException("manifest artifact count must not be negative");
            }
            return new ManifestView(
                    manifestFile,
                    properties,
                    schemaVersion,
                    artifactCount,
                    properties.getProperty("manifestId", manifestIdentifier(manifestFile)));
        } catch (IOException error) {
            throw new UncheckedIOException("failed to read manifest", error);
        }
    }

    private ArtifactCandidate candidate(
            Path storageRoot, ManifestView manifest, ScrubCursor cursor) {
        int ordinal = cursor.artifactOrdinal();
        String prefix = (manifest.schemaVersion() >= 2 ? "artifact." : "chunk.")
                + ordinal + ".";
        StorageArtifactKind kind = manifest.schemaVersion() >= 2
                ? StorageArtifactKind.valueOf(required(manifest.properties(), prefix + "kind"))
                : StorageArtifactKind.LEGACY_CHUNK;
        String idKey = manifest.schemaVersion() >= 2 ? "artifactId" : "chunkId";
        UUID artifactId = UUID.fromString(required(
                manifest.properties(), prefix + idKey));
        String expectedChecksum = required(
                manifest.properties(), prefix + "finalChecksum.value");
        String checksumAlgorithm = required(
                manifest.properties(), prefix + "finalChecksum.algorithm");
        List<StepId> transformations = appliedTransformations(
                manifest.properties(), prefix);
        List<String> locations = locations(
                manifest.properties().getProperty(prefix + "locations", "node-001"));
        List<Path> artifacts = locations.stream()
                .map(location -> artifactPath(storageRoot, location, kind, artifactId))
                .toList();
        return new ArtifactCandidate(
                kind, artifactId, expectedChecksum, checksumAlgorithm,
                transformations, locations, artifacts);
    }

    private Verification verifyFinalRepresentationBounded(
            Path artifact,
            String expectedChecksum,
            String checksumAlgorithm,
            long expectedArtifactLength,
            long remainingBytes,
            ScrubBudget budget) {
        if (!Files.isRegularFile(artifact, LinkOption.NOFOLLOW_LINKS)) {
            return Verification.failure("persisted artifact is missing", 0);
        }
        if (!"SHA256".equals(checksumAlgorithm)) {
            return Verification.failure(
                    "unsupported final checksum algorithm: " + checksumAlgorithm, 0);
        }
        Path sidecar = artifact.resolveSibling(artifact.getFileName() + CHECKSUM_SUFFIX);
        if (!Files.isRegularFile(sidecar, LinkOption.NOFOLLOW_LINKS)) {
            return Verification.failure("checksum sidecar is missing", 0);
        }
        DigestResult digest = sha256HexBounded(
                artifact, expectedArtifactLength, remainingBytes, budget);
        if (digest.stopReason() != null) {
            return Verification.stopped(digest.stopReason(), digest.inspectedBytes());
        }
        if (digest.failure() != null) {
            return Verification.failure(digest.failure(), digest.inspectedBytes());
        }
        try {
            String sidecarChecksum = Files.readString(sidecar).trim();
            if (!expectedChecksum.equals(digest.checksum())) {
                return Verification.failure(
                        "final persisted SHA-256 mismatch", digest.inspectedBytes());
            }
            if (!sidecarChecksum.equals(digest.checksum())) {
                return Verification.failure(
                        "checksum sidecar SHA-256 mismatch", digest.inspectedBytes());
            }
            return Verification.success(digest.inspectedBytes());
        } catch (IOException error) {
            return Verification.failure(
                    "failed to read checksum sidecar", digest.inspectedBytes());
        }
    }

    private DigestResult sha256HexBounded(
            Path path,
            long expectedLength,
            long maximumBytes,
            ScrubBudget budget) {
        long inspected = 0;
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream input = Files.newInputStream(path)) {
                byte[] block = new byte[HASH_BLOCK_BYTES];
                while (inspected < expectedLength) {
                    String stop = stopReason(budget);
                    if (stop != null) {
                        return DigestResult.stopped(stop, inspected);
                    }
                    long remainingBudget = maximumBytes - inspected;
                    if (remainingBudget <= 0) {
                        return DigestResult.stopped("BYTE_LIMIT", inspected);
                    }
                    int requested = (int) Math.min(
                            block.length,
                            Math.min(remainingBudget, expectedLength - inspected));
                    int read = input.read(block, 0, requested);
                    if (read < 0) {
                        return DigestResult.failure(
                                "artifact length changed during scrub", inspected);
                    }
                    digest.update(block, 0, read);
                    inspected += read;
                }
            }
            if (Files.size(path) != expectedLength) {
                return DigestResult.failure(
                        "artifact length changed during scrub", inspected);
            }
            return DigestResult.success(
                    HexFormat.of().formatHex(digest.digest()), inspected);
        } catch (IOException error) {
            return DigestResult.failure(
                    "failed to hash final persisted representation", inspected);
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private static String verifyFinalRepresentation(
            Path artifact,
            String expectedChecksum,
            String checksumAlgorithm) {
        if (!Files.isRegularFile(artifact, LinkOption.NOFOLLOW_LINKS)) {
            return "persisted artifact is missing";
        }
        if (!"SHA256".equals(checksumAlgorithm)) {
            return "unsupported final checksum algorithm: " + checksumAlgorithm;
        }
        Path sidecar = artifact.resolveSibling(artifact.getFileName() + CHECKSUM_SUFFIX);
        if (!Files.isRegularFile(sidecar, LinkOption.NOFOLLOW_LINKS)) {
            return "checksum sidecar is missing";
        }
        try {
            String computed = sha256Hex(artifact);
            String sidecarChecksum = Files.readString(sidecar).trim();
            if (!expectedChecksum.equals(computed)) {
                return "final persisted SHA-256 mismatch";
            }
            if (!sidecarChecksum.equals(computed)) {
                return "checksum sidecar SHA-256 mismatch";
            }
            return null;
        } catch (IOException error) {
            return "failed to hash final persisted representation";
        }
    }

    private CursorAdvance nextManifest(
            Path manifestsRoot, String currentManifest, ScrubBudget budget) {
        Discovery discovery = discoverNextManifest(manifestsRoot, currentManifest, budget);
        if (discovery.stopReason() != null) {
            return new CursorAdvance(null, discovery.stopReason());
        }
        return new CursorAdvance(
                discovery.manifestFileName() == null ? null
                        : new ScrubCursor(discovery.manifestFileName(), 0, 0),
                null);
    }

    private Discovery discoverNextManifest(
            Path manifestsRoot, String after, ScrubBudget budget) {
        String selected = null;
        try (DirectoryStream<Path> manifests = Files.newDirectoryStream(manifestsRoot)) {
            for (Path path : manifests) {
                String stop = stopReason(budget);
                if (stop != null) {
                    return new Discovery(null, stop);
                }
                String name = path.getFileName().toString();
                if (!isManifestName(name)
                        || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                        || after != null && name.compareTo(after) <= 0) {
                    continue;
                }
                if (selected == null || name.compareTo(selected) < 0) {
                    selected = name;
                }
            }
            return new Discovery(selected, null);
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to discover manifests for bounded scrub", error);
        }
    }

    private String stopReason(ScrubBudget budget) {
        if (budget.foregroundBusy()) {
            return "FOREGROUND_PRESSURE";
        }
        return !clock.instant().isBefore(budget.deadline()) ? "DEADLINE" : null;
    }

    private static ScrubCursor advanceWithinManifest(
            ScrubCursor cursor, int locationCount) {
        int nextLocation = cursor.locationOrdinal() + 1;
        return nextLocation < locationCount
                ? new ScrubCursor(
                        cursor.manifestFileName(), cursor.artifactOrdinal(), nextLocation)
                : new ScrubCursor(
                        cursor.manifestFileName(), cursor.artifactOrdinal() + 1, 0);
    }

    private static long regularFileLength(Path path) {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) {
            return 0;
        }
        try {
            return Files.size(path);
        } catch (IOException error) {
            return 0;
        }
    }

    private static List<StepId> appliedTransformations(
            Properties properties, String prefix) {
        int count = Integer.parseInt(properties.getProperty(
                prefix + "stepChecksumCount", "0"));
        List<StepId> transformations = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            String stepPrefix = prefix + "stepChecksum." + index + ".";
            StepId step = StepId.valueOf(required(properties, stepPrefix + "stepId"));
            String input = required(properties, stepPrefix + "input.value");
            String output = required(properties, stepPrefix + "output.value");
            if ((step == StepId.COMPRESS || step == StepId.CRYPT) && !input.equals(output)) {
                transformations.add(step);
            }
        }
        return List.copyOf(transformations);
    }

    private static Path artifactPath(
            Path storageRoot,
            String location,
            StorageArtifactKind kind,
            UUID artifactId) {
        String safeLocation = safeSegment(location, "artifact location");
        String namespace = kind == StorageArtifactKind.WHOLE_OBJECT
                ? "whole-objects" : "chunks";
        return storageRoot.resolve("nodes").resolve(safeLocation)
                .resolve(namespace).resolve(artifactId.toString());
    }

    private static Path quarantinePath(Path storageRoot, Path artifact) {
        return storageRoot.resolve("quarantine").resolve(storageRoot.relativize(artifact));
    }

    private static void quarantine(Path storageRoot, ScrubFinding finding) {
        Path artifact = finding.artifactPath();
        if (!Files.exists(artifact)) {
            return;
        }
        Path destination = quarantinePath(storageRoot, artifact);
        try {
            Files.createDirectories(destination.getParent());
            Files.move(artifact, destination, StandardCopyOption.REPLACE_EXISTING);
            Path sidecar = artifact.resolveSibling(artifact.getFileName() + CHECKSUM_SUFFIX);
            if (Files.exists(sidecar)) {
                Path sidecarDestination = destination.resolveSibling(
                        destination.getFileName() + CHECKSUM_SUFFIX);
                Files.move(sidecar, sidecarDestination, StandardCopyOption.REPLACE_EXISTING);
            }
            log.warn("Storage integrity scrub quarantined artifact artifactKind={} transformations={}",
                    finding.artifactKind(), finding.transformations());
        } catch (IOException error) {
            throw new UncheckedIOException("Failed to quarantine corrupt storage artifact", error);
        }
    }

    private static List<String> locations(String value) {
        if (value == null || value.isBlank()) {
            return List.of("node-001");
        }
        List<String> parsed = java.util.Arrays.stream(value.split(","))
                .map(String::trim)
                .filter(location -> !location.isEmpty())
                .map(location -> safeSegment(location, "artifact location"))
                .toList();
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException("artifact locations must not be empty");
        }
        return parsed;
    }

    private static String safeSegment(String value, String description) {
        if (value == null || value.isBlank()
                || value.contains("/") || value.contains("\\")
                || ".".equals(value) || "..".equals(value)) {
            throw new IllegalArgumentException(description + " must be one safe path segment");
        }
        return value;
    }

    private static String required(Properties properties, String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Required manifest property is missing: " + key);
        }
        return value;
    }

    private static Path manifestsRoot(Path storageRoot) {
        return storageRoot.resolve("metadata").resolve("manifests");
    }

    private static boolean isManifestName(String value) {
        return value != null && value.endsWith(".properties")
                && !value.contains("/") && !value.contains("\\");
    }

    private static String manifestIdentifier(Path manifestFile) {
        String fileName = manifestFile.getFileName().toString();
        return fileName.substring(0, fileName.indexOf('.'));
    }

    private static String sha256Hex(Path path) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (InputStream input = Files.newInputStream(path)) {
                byte[] block = new byte[HASH_BLOCK_BYTES];
                int read;
                while ((read = input.read(block)) >= 0) {
                    digest.update(block, 0, read);
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 is unavailable", error);
        }
    }

    private static String failureCategory(String failure) {
        if (failure.startsWith("persisted artifact is missing")) return "ARTIFACT_MISSING";
        if (failure.startsWith("unsupported final checksum")) return "CHECKSUM_ALGORITHM_UNSUPPORTED";
        if (failure.startsWith("checksum sidecar is missing")) return "CHECKSUM_SIDECAR_MISSING";
        if (failure.startsWith("final persisted SHA-256 mismatch")) return "FINAL_CHECKSUM_MISMATCH";
        if (failure.startsWith("checksum sidecar SHA-256 mismatch")) return "SIDECAR_CHECKSUM_MISMATCH";
        return "ARTIFACT_READ_FAILURE";
    }

    public enum RepairPolicy {
        REPORT_ONLY,
        QUARANTINE
    }

    /** Opaque restart cursor. It contains storage metadata identity but no client namespace. */
    public record ScrubCursor(
            String manifestFileName,
            int artifactOrdinal,
            int locationOrdinal) {
        public ScrubCursor {
            if (!isManifestName(manifestFileName)) {
                throw new IllegalArgumentException("scrub cursor manifest name is invalid");
            }
            if (artifactOrdinal < 0 || locationOrdinal < 0) {
                throw new IllegalArgumentException("scrub cursor ordinals must not be negative");
            }
        }
    }

    public record ScrubBudget(
            int maximumRecords,
            long maximumInspectedBytes,
            int maximumRepairs,
            Instant deadline,
            BooleanSupplier foregroundPressure) {
        public ScrubBudget {
            if (maximumRecords <= 0 || maximumInspectedBytes <= 0 || maximumRepairs <= 0) {
                throw new IllegalArgumentException("scrub budgets must be positive");
            }
            java.util.Objects.requireNonNull(deadline, "deadline must not be null");
            java.util.Objects.requireNonNull(
                    foregroundPressure, "foregroundPressure must not be null");
        }

        public boolean foregroundBusy() {
            return foregroundPressure.getAsBoolean();
        }
    }

    public record ScrubFinding(
            StorageArtifactKind artifactKind,
            UUID artifactId,
            String manifestId,
            Path artifactPath,
            List<StepId> transformations,
            String failure) {
        public ScrubFinding {
            transformations = List.copyOf(transformations);
        }
    }

    public record ScrubReport(
            Instant startedAt,
            Instant completedAt,
            long inspectedArtifacts,
            List<ScrubFinding> findings) {
        public ScrubReport {
            findings = List.copyOf(findings);
        }

        public boolean isClean() {
            return findings.isEmpty();
        }
    }

    public record ScrubPage(
            Instant startedAt,
            Instant completedAt,
            long inspectedRecords,
            long inspectedBytes,
            long quarantinedArtifacts,
            long skipped,
            long blocked,
            long failed,
            List<ScrubFinding> findings,
            Map<String, Long> failureCategories,
            Optional<ScrubCursor> nextCursor,
            boolean incomplete,
            String stopReason) {
        public ScrubPage {
            findings = List.copyOf(findings);
            failureCategories = Map.copyOf(failureCategories);
            nextCursor = java.util.Objects.requireNonNull(
                    nextCursor, "nextCursor must not be null");
        }

        public long findingCount() {
            return findings.size();
        }
    }

    private record ManifestView(
            Path path,
            Properties properties,
            int schemaVersion,
            int artifactCount,
            String manifestId) {
    }

    private record ArtifactCandidate(
            StorageArtifactKind kind,
            UUID artifactId,
            String expectedChecksum,
            String checksumAlgorithm,
            List<StepId> transformations,
            List<String> locations,
            List<Path> artifacts) {
        private Path artifactAt(int locationOrdinal) {
            return artifacts.get(locationOrdinal);
        }
    }

    private record Discovery(String manifestFileName, String stopReason) {
    }

    private record CursorAdvance(ScrubCursor cursor, String stopReason) {
    }

    private record Verification(
            String failure, String stopReason, long inspectedBytes) {
        private static Verification success(long bytes) {
            return new Verification(null, null, bytes);
        }

        private static Verification failure(String failure, long bytes) {
            return new Verification(failure, null, bytes);
        }

        private static Verification stopped(String reason, long bytes) {
            return new Verification(null, reason, bytes);
        }
    }

    private record DigestResult(
            String checksum, String stopReason, String failure, long inspectedBytes) {
        private static DigestResult success(String checksum, long bytes) {
            return new DigestResult(checksum, null, null, bytes);
        }

        private static DigestResult stopped(String reason, long bytes) {
            return new DigestResult(null, reason, null, bytes);
        }

        private static DigestResult failure(String failure, long bytes) {
            return new DigestResult(null, null, failure, bytes);
        }
    }

    private static final class PageAccumulator {
        private long inspectedRecords;
        private long inspectedBytes;
        private long quarantined;
        private long skipped;
        private long blocked;
        private long failed;
        private final List<ScrubFinding> findings = new ArrayList<>();
        private final Map<String, Long> failureCategories = new LinkedHashMap<>();

        private void failure(String category) {
            failureCategories.merge(category, 1L, Long::sum);
        }

        private ScrubPage finish(
                Instant startedAt,
                Instant completedAt,
                ScrubCursor cursor,
                boolean incomplete,
                String stopReason) {
            return new ScrubPage(
                    startedAt,
                    completedAt,
                    inspectedRecords,
                    inspectedBytes,
                    quarantined,
                    skipped,
                    blocked,
                    failed,
                    findings,
                    failureCategories,
                    Optional.ofNullable(cursor),
                    incomplete,
                    stopReason);
        }
    }
}
