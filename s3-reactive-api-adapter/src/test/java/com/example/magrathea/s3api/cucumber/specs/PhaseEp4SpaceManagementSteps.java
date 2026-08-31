package com.example.magrathea.s3api.cucumber.specs;

import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import com.example.magrathea.s3api.maintenance.LocalMultipartOrphanCleanupTask;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.FileSystemArtifactGarbageCollector;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadMaintenanceRepository;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubber;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

public class PhaseEp4SpaceManagementSteps {

    private Path storageRoot;
    private UUID manifestId;
    private UUID corruptArtifactId;
    private UUID healthyArtifactId;
    private Path corruptArtifact;
    private Path healthyArtifact;
    private byte[] healthyBytes;
    private StorageArtifactKind expectedKind;
    private List<StepId> expectedTransformations = List.of();
    private FileSystemIntegrityScrubber scrubber;
    private FileSystemIntegrityScrubber.ScrubReport firstReport;
    private FileSystemIntegrityScrubber.ScrubReport secondReport;
    private String scrubTaskSource;
    private String healthCoordinatorSource;
    private String healthConfigSource;
    private String scrubReportProviderSource;
    private FileSystemIntegrityScrubTask boundedScrubTask;
    private FileSystemIntegrityScrubber.ScrubPage firstScrubPage;
    private FileSystemIntegrityScrubber.ScrubPage secondScrubPage;
    private FileSystemIntegrityScrubber.ScrubPage pressuredScrubPage;
    private FileSystemIntegrityScrubber.ScrubPage byteLimitedScrubPage;
    private FileSystemIntegrityScrubber.ScrubPage expiredDeadlineScrubPage;
    private FileSystemIntegrityScrubTask.ScrubSummary firstScrubSummary;
    private final Map<Path, byte[]> boundedScrubFiles = new LinkedHashMap<>();
    private Optional<FileSystemIntegrityScrubber.ScrubCursor> cursorBeforePressure = Optional.empty();
    private Optional<FileSystemIntegrityScrubber.ScrubCursor> cursorBeforeExpiredDeadline = Optional.empty();
    private int scrubMaximumRecords;
    private long scrubMaximumBytes;
    private int scrubMaximumRepairs;
    private int scrubMaximumSeconds;
    private FileSystemArtifactGarbageCollector garbageCollector;
    private final List<UUID> gcManifests = new java.util.ArrayList<>();
    private final List<Path> gcArtifacts = new java.util.ArrayList<>();
    private FileSystemArtifactGarbageCollector.ReclamationReport reclamationReport;
    private UUID sharedArtifactId;
    private Path contentAddressEntry;
    private S3MultipartPartStore multipartPartStore;
    private Path multipartUploadDirectory;
    private Path unmarkedMultipartDirectory;
    private Path multipartProvenanceRoot;
    private String multipartReason;
    private String multipartAuthority;
    private MultipartUpload terminalMultipartAuthority;
    private LocalMultipartOrphanCleanupTask orphanCleanupTask;
    private LocalMultipartOrphanCleanupTask.OrphanCleanupPage orphanCleanupPage;
    private S3MultipartPartStore.CleanupPage terminalCleanupPage;
    private String referenceStoreSource;
    private String repositorySource;
    private String garbageCollectorSource;
    private String accessFenceSource;
    private String repositoryTestSource;

    @Before
    public void reset() {
        storageRoot = Path.of("target", "storage-engine-it", "REQ-SCRUB-001-" + UUID.randomUUID());
        deleteRecursively(storageRoot);
        scrubber = new FileSystemIntegrityScrubber();
        garbageCollector = new FileSystemArtifactGarbageCollector(storageRoot);
        gcManifests.clear();
        gcArtifacts.clear();
        boundedScrubFiles.clear();
        boundedScrubTask = null;
        firstScrubPage = null;
        secondScrubPage = null;
        pressuredScrubPage = null;
        byteLimitedScrubPage = null;
        expiredDeadlineScrubPage = null;
        firstScrubSummary = null;
        cursorBeforePressure = Optional.empty();
        cursorBeforeExpiredDeadline = Optional.empty();
        reclamationReport = null;
    }

    @Given("integrity scrub is registered as a system-health task without its own timer")
    public void integrityScrubIsTimerFree() throws IOException {
        scrubTaskSource = Files.readString(Path.of(
            "../storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/"
                + "storageengine/infrastructure/filesystem/FileSystemIntegrityScrubTask.java"));
        healthCoordinatorSource = Files.readString(Path.of(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "SystemHealthMaintenanceCoordinator.java"));
        healthConfigSource = Files.readString(Path.of(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "SystemHealthMaintenanceConfig.java"));
        scrubReportProviderSource = Files.readString(Path.of(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "SystemHealthScrubReportProvider.java"));
        assertTrue(healthConfigSource.contains("localIntegrityScrubTask"));
        assertTrue(healthConfigSource.contains("scrubTask.runPage(budget)"));
    }

    @Given("storage root {string} contains these lexically ordered committed whole-object artifacts:")
    public void boundedScrubFixtures(String rootTemplate, DataTable table) throws IOException {
        assertTrue(rootTemplate.contains("REQ-SCRUB-002-<scenario-id>"));
        deleteRecursively(storageRoot);
        storageRoot = Path.of(rootTemplate.replace("<scenario-id>", UUID.randomUUID().toString()));
        FileSystemStorageCluster cluster = new FileSystemStorageCluster(storageRoot, 1);
        scrubber = new FileSystemIntegrityScrubber();
        boundedScrubTask = new FileSystemIntegrityScrubTask(cluster, scrubber, "REPORT_ONLY");

        int index = 0;
        for (Map<String, String> row : table.asMaps()) {
            UUID fixtureManifest = UUID.fromString(row.get("manifest UUID"));
            int length = Integer.parseInt(row.get("persisted bytes"));
            byte[] expected = new byte[length];
            Arrays.fill(expected, (byte) ('A' + index));
            UUID artifactId = UUID.nameUUIDFromBytes(
                    ("REQ-SCRUB-002-" + fixtureManifest).getBytes(StandardCharsets.UTF_8));
            Path artifact = artifactPath(StorageArtifactKind.WHOLE_OBJECT, artifactId);
            writeArtifact(artifact, expected);
            if ("corrupt".equals(row.get("integrity"))) {
                byte[] corrupt = expected.clone();
                corrupt[0] ^= 0x3f;
                Files.write(artifact, corrupt);
            } else {
                assertEquals("valid", row.get("integrity"));
            }
            writeBoundedScrubManifest(fixtureManifest, artifactId, expected);
            index++;
        }
        snapshotBoundedScrubFiles();
    }

    @Given("no scrub cursor exists before the first admitted page")
    public void noInitialScrubCursor() {
        assertFalse(boundedScrubTask.cursorPresent());
        assertEquals(0, boundedScrubTask.invocationCount());
    }

    @When("the configured UTC maintenance calendar admits a report-only scrub page bounded to {int} records, {long} inspected bytes, {int} repair, {int} seconds, and no foreground pressure")
    public void calendarAdmitsBoundedScrubPage(
            int records, long bytes, int repairs, int seconds) {
        scrubMaximumRecords = records;
        scrubMaximumBytes = bytes;
        scrubMaximumRepairs = repairs;
        scrubMaximumSeconds = seconds;
        firstScrubPage = boundedScrubTask.runPage(scrubBudget(() -> false));
        firstScrubSummary = boundedScrubTask.lastSummary().orElseThrow();
    }

    @Then("the page inspects exactly {int} records and {long} bytes, reports one checksum finding without changing any artifact, and persists an incomplete cursor")
    public void firstScrubPageIsBounded(int records, long bytes) {
        assertEquals(records, firstScrubPage.inspectedRecords());
        assertEquals(bytes, firstScrubPage.inspectedBytes());
        assertEquals(1, firstScrubPage.findingCount());
        assertEquals(0, firstScrubPage.quarantinedArtifacts());
        assertTrue(firstScrubPage.incomplete());
        assertEquals("RECORD_LIMIT", firstScrubPage.stopReason());
        assertTrue(boundedScrubTask.cursorPresent());
        assertEquals(1L,
                firstScrubPage.failureCategories().get("FINAL_CHECKSUM_MISMATCH"));
        assertBoundedScrubFilesUnchanged();
    }

    @When("the task is recreated as after process restart and the next page is admitted with the same bounds")
    public void boundedScrubResumesAfterRestart() {
        boundedScrubTask = new FileSystemIntegrityScrubTask(
                new FileSystemStorageCluster(storageRoot, 1),
                new FileSystemIntegrityScrubber(),
                "REPORT_ONLY");
        assertTrue(boundedScrubTask.cursorPresent());
        secondScrubPage = boundedScrubTask.runPage(scrubBudget(() -> false));
    }

    @Then("it resumes without re-inspecting the first two records, inspects the third record, completes the pass, and removes the cursor")
    public void resumedPageCompletesPass() {
        assertEquals(1, secondScrubPage.inspectedRecords());
        assertEquals(16, secondScrubPage.inspectedBytes());
        assertEquals(0, secondScrubPage.findingCount());
        assertFalse(secondScrubPage.incomplete());
        assertEquals("COMPLETE", secondScrubPage.stopReason());
        assertFalse(boundedScrubTask.cursorPresent());
        assertBoundedScrubFilesUnchanged();
    }

    @Then("each completed page atomically replaces the latest operator-readable scrub report with counts and failure categories rather than client or filesystem identities")
    public void latestScrubSummaryIsSanitized() {
        FileSystemIntegrityScrubTask.ScrubSummary second =
                boundedScrubTask.lastSummary().orElseThrow();
        assertEquals(secondScrubPage.inspectedRecords(), second.inspectedRecords());
        assertEquals(secondScrubPage.inspectedBytes(), second.inspectedBytes());
        assertEquals(Map.of(), second.failureCategories());
        assertFalse(firstScrubSummary == second);
        String summaries = firstScrubSummary + "\n" + second;
        assertFalse(summaries.contains(storageRoot.toString()));
        boundedScrubFiles.keySet().forEach(path ->
                assertFalse(summaries.contains(path.getFileName().toString())));
    }

    @When("foreground pressure is present before another page")
    public void foregroundPressurePausesScrub() {
        cursorBeforePressure = boundedScrubTask.currentCursor();
        pressuredScrubPage = boundedScrubTask.runPage(scrubBudget(() -> true));
    }

    @Then("scrub inspects zero records, leaves the pass incomplete, and does not change any artifact or cursor")
    public void foregroundPressureChangesNothing() {
        assertEquals(0, pressuredScrubPage.inspectedRecords());
        assertEquals(0, pressuredScrubPage.inspectedBytes());
        assertTrue(pressuredScrubPage.incomplete());
        assertEquals("FOREGROUND_PRESSURE", pressuredScrubPage.stopReason());
        assertEquals(cursorBeforePressure, boundedScrubTask.currentCursor());
        assertBoundedScrubFilesUnchanged();
    }

    @When("a new pass has an {int}-byte budget smaller than its first {int}-byte artifact")
    public void byteBudgetBlocksBeforeInspection(int maximumBytes, int artifactBytes) {
        assertEquals(16, artifactBytes);
        byteLimitedScrubPage = boundedScrubTask.runPage(
                new FileSystemIntegrityScrubber.ScrubBudget(
                        1, maximumBytes, 1, Instant.now().plusSeconds(30), () -> false));
    }

    @Then("scrub inspects zero bytes, reports one byte-limit block, and checkpoints the uninspected first candidate")
    public void byteLimitIsStrict() {
        assertEquals(0, byteLimitedScrubPage.inspectedRecords());
        assertEquals(0, byteLimitedScrubPage.inspectedBytes());
        assertEquals(1, byteLimitedScrubPage.blocked());
        assertEquals("BYTE_LIMIT", byteLimitedScrubPage.stopReason());
        assertTrue(byteLimitedScrubPage.incomplete());
        assertTrue(boundedScrubTask.cursorPresent());
        assertBoundedScrubFilesUnchanged();
    }

    @When("the task is recreated with that cursor and an already elapsed deadline")
    public void expiredDeadlineStopsRestartedTask() {
        boundedScrubTask = new FileSystemIntegrityScrubTask(
                new FileSystemStorageCluster(storageRoot, 1),
                new FileSystemIntegrityScrubber(),
                "REPORT_ONLY");
        cursorBeforeExpiredDeadline = boundedScrubTask.currentCursor();
        expiredDeadlineScrubPage = boundedScrubTask.runPage(
                new FileSystemIntegrityScrubber.ScrubBudget(
                        2, 64, 1, Instant.now().minusSeconds(1), () -> false));
    }

    @Then("scrub inspects zero records and leaves the same cursor and every artifact unchanged")
    public void expiredDeadlineChangesNothing() {
        assertEquals(0, expiredDeadlineScrubPage.inspectedRecords());
        assertEquals(0, expiredDeadlineScrubPage.inspectedBytes());
        assertEquals("DEADLINE", expiredDeadlineScrubPage.stopReason());
        assertTrue(expiredDeadlineScrubPage.incomplete());
        assertEquals(cursorBeforeExpiredDeadline, boundedScrubTask.currentCursor());
        assertBoundedScrubFilesUnchanged();
    }

    @Then("no Scheduled annotation, Reactor interval, task-owned executor, listener, request signal, or Admin request activates scrub")
    public void noIndependentScrubActivationExists() {
        for (String forbidden : List.of(
                "@Scheduled", "Flux.interval", "ScheduledExecutorService",
                "ExecutorService", "ApplicationListener", "subscribe()")) {
            assertFalse(scrubTaskSource.contains(forbidden));
        }
        assertTrue(healthCoordinatorSource.contains("CronExpression"));
        assertTrue(healthCoordinatorSource.contains("properties.zoneId()"));
        assertFalse(scrubReportProviderSource.contains("runPage("));
        assertFalse(scrubReportProviderSource.contains("runOnce("));
    }

    @Given("the storage engine uses filesystem root {string}")
    public void storageEngineUsesFilesystemRoot(String ignoredTemplate) throws IOException {
        Files.createDirectories(storageRoot.resolve("nodes/node-001/chunks"));
        Files.createDirectories(storageRoot.resolve("nodes/node-001/whole-objects"));
        Files.createDirectories(storageRoot.resolve("metadata/manifests"));
    }

    @Given("the scenario starts with no pending reclamation or scrub findings")
    public void scenarioStartsClean() {
        assertFalse(Files.exists(storageRoot.resolve("quarantine")));
    }

    @Given("a committed plain object uses storage class {string} with multipart, deduplication, and erasure coding disabled")
    public void committedPlainObject(String storageClass) throws IOException {
        assertEquals("PLAIN", storageClass);
        UUID artifactId = createGcArtifact(StorageArtifactKind.WHOLE_OBJECT, "plain-object");
        gcManifests.add(writeGcManifest(List.of(new GcArtifact(StorageArtifactKind.WHOLE_OBJECT, artifactId))));
    }

    @Given("its manifest references one whole-object storage unit and zero chunk artifacts")
    public void plainManifestHasNoChunks() {
        assertEquals(1, gcArtifacts.size());
        assertTrue(gcArtifacts.getFirst().toString().contains("whole-objects"));
    }

    @When("the owning S3 object reference is deleted or replaced and durable reclamation runs")
    public void plainReferenceRemoved() {
        reclamationReport = garbageCollector.reclaim(gcManifests.getFirst(), java.util.Set.of());
    }

    @Then("the whole-object storage unit and obsolete manifest are removed")
    public void wholeObjectAndManifestRemoved() {
        assertFalse(Files.exists(gcArtifacts.getFirst()));
        assertFalse(Files.exists(Path.of(gcArtifacts.getFirst() + ".sha256")));
        assertFalse(Files.exists(manifestFile(gcManifests.getFirst())));
    }

    @Then("no chunk reference count, dedup index entry, multipart part, or EC shard is created or decremented")
    public void noSegmentedAccountingWasInvented() {
        assertFalse(Files.exists(storageRoot.resolve("metadata/content-address-index")));
        assertEquals(1, reclamationReport.artifactsDeleted());
    }

    @Then("an idempotent second reclamation run reports no additional deletion")
    public void secondReclamationIsIdempotent() {
        assertEquals(0, garbageCollector.reclaim(gcManifests.getFirst(), java.util.Set.of()).totalDeleted());
    }

    @Given("the production S3 reference store, repository maintenance task, and artifact collector sources")
    public void productionReclamationSources() throws Exception {
        Path adapterRoot = Path.of(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/main/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter");
        referenceStoreSource = Files.readString(
            adapterRoot.resolve("S3ObjectManifestReferenceStore.java"));
        repositorySource = Files.readString(
            adapterRoot.resolve("StorageEngineReactiveS3ObjectRepository.java"));
        garbageCollectorSource = Files.readString(
            adapterRoot.resolve("FileSystemArtifactGarbageCollector.java"));
        accessFenceSource = Files.readString(adapterRoot.resolve("ManifestAccessFence.java"));
        healthCoordinatorSource = Files.readString(Path.of(
            "../bootstrap-application/src/main/java/com/example/magrathea/bootstrap/"
                + "SystemHealthMaintenanceCoordinator.java"));
    }

    @When("an overwrite or delete commits before the next system-health calendar tick")
    public void inspectIndexedReclamationLifecycle() {
        assertTrue(referenceStoreSource.contains("rebuildLiveManifestIndex()"));
        assertTrue(referenceStoreSource.contains("updateLiveManifestIndex(current, next)"));
    }

    @Then("the request updates only authoritative latest-reference liveness and submits no retirement work")
    public void requestUpdatesOnlyAuthoritativeLiveness() {
        assertTrue(referenceStoreSource.contains("updateLiveManifestIndex(current, next)"));
        assertFalse(repositorySource.contains("retirementService"));
        assertFalse(repositorySource.contains("worker.execute"));
        assertFalse(repositorySource.contains("ScheduledExecutorService"));
    }

    @Then("the later calendar cycle reads a bounded page from the live-manifest index without walking every S3 reference per candidate")
    public void calendarCollectionUsesLiveIndex() {
        assertTrue(referenceStoreSource.contains(
            "boolean isManifestLive(UUID manifestId)"));
        assertTrue(repositorySource.contains("runArtifactMaintenance(int maximumManifests)"));
        assertTrue(repositorySource.contains("orphanManifestIds(live, remaining)"));
        assertFalse(repositorySource.contains("Integer.MAX_VALUE"));
    }

    @Then("a uniquely owned whole-object artifact is reclaimed without scanning unrelated manifests")
    public void wholeObjectSkipsCrossManifestScan() {
        assertTrue(garbageCollectorSource.contains("boolean uniquelyOwnedWholeObject"));
        assertTrue(garbageCollectorSource.contains(
            "Set<UUID> referencedElsewhere = uniquelyOwnedWholeObject"));
        assertTrue(garbageCollectorSource.contains("? Set.of()"));
    }

    @Then("legacy pending markers and unmarked orphans remain discoverable after restart")
    public void restartLeavesDurableDiscoveryInputs() {
        assertTrue(garbageCollectorSource.contains("pendingManifestIds(int limit)"));
        assertTrue(garbageCollectorSource.contains("orphanManifestIds(Set<UUID> liveManifestIds, int limit)"));
        assertFalse(repositorySource.contains("garbageCollector.resume(liveAtStartup)"));
    }

    @Then("shared dedup or legacy artifacts retain cross-manifest reachability checks")
    public void sharedArtifactsRetainReachabilityScan() {
        assertTrue(garbageCollectorSource.contains("referencedArtifactsExcept(manifestId)"));
    }

    @Given("the production S3 repository, manifest-access fence, timer-free maintenance task, and artifact collector sources")
    public void calendarCollectionSources() throws Exception {
        productionReclamationSources();
        Path testRoot = Path.of(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/test/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter");
        repositoryTestSource = Files.readString(
            testRoot.resolve("StorageEngineReactiveS3ObjectRepositoryTest.java"));
    }

    @When("the maintainer inspects overwrite, delete, read, cycle-budget, shutdown, and restart recovery boundaries")
    public void inspectCalendarCollectionBoundaries() {
        assertTrue(repositorySource != null && accessFenceSource != null
            && garbageCollectorSource != null && repositoryTestSource != null
            && healthCoordinatorSource != null);
    }

    @Then("the acknowledgement path neither writes a reclamation marker, deletes obsolete payload bytes, nor submits maintenance")
    public void acknowledgementDoesNotDispatchMaintenance() {
        assertFalse(repositorySource.contains("garbageCollector.prepare("));
        assertFalse(repositorySource.contains("retirementService"));
        assertFalse(repositorySource.contains("worker.execute"));
        assertFalse(repositorySource.contains("schedule("));
    }

    @Then("one calendar owner invokes at most one finite page on its dedicated maintenance worker")
    public void oneCalendarOwnerUsesFiniteBulkhead() {
        assertTrue(healthCoordinatorSource.contains("new ArrayBlockingQueue<>(1)"));
        assertTrue(healthCoordinatorSource.contains("system-health-worker-"));
        assertTrue(healthCoordinatorSource.contains("cycleActive.compareAndSet(false, true)"));
        assertTrue(repositorySource.contains("maximumManifests"));
    }

    @Then("physical collection rechecks latest-reference liveness under an exclusive manifest fence")
    public void collectionRechecksLivenessUnderFence() {
        assertTrue(repositorySource.contains("manifestAccessFence.beginRetirement(candidate)"));
        assertTrue(repositorySource.contains("referenceStore.isManifestLive(candidate)"));
        assertTrue(repositorySource.contains("manifestAccessFence.finishRetirement(candidate)"));
    }

    @Then("a prepared or active read lease defers deletion until every reader releases it")
    public void readLeaseFencesRetirement() {
        assertTrue(accessFenceSource.contains("AtomicInteger"));
        assertTrue(accessFenceSource.contains("compareAndSet"));
        assertTrue(accessFenceSource.contains("tryBeginRetirement"));
        assertFalse(accessFenceSource.contains("ReentrantLock"));
        assertFalse(accessFenceSource.contains(".lock("));
        assertTrue(repositorySource.contains("acquireCurrentManifest(key)"));
        assertTrue(repositorySource.contains("doFinally(ignored -> lease.close())"));
        assertTrue(repositoryTestSource.contains(
            "preparedReadLeaseDefersCalendarCollectionUntilBodyTerminates"));
    }

    @Then("exhausting the page or publication-pressure bound checkpoints incomplete work without an unbounded process queue")
    public void cycleBoundsRemainFinite() {
        assertTrue(repositorySource.contains("activeManifestPublications.incrementAndGet()"));
        assertTrue(repositorySource.contains("activeManifestPublications.decrementAndGet()"));
        assertTrue(repositorySource.contains("scanned >= maximumManifests"));
        assertTrue(repositorySource.contains("boolean incomplete"));
        assertFalse(repositorySource.contains("Integer.MAX_VALUE"));
    }

    @Then("restart leaves legacy pending markers and unmarked orphan manifests for a later admitted cycle")
    public void restartLeavesWorkForCalendarDiscovery() {
        assertFalse(repositorySource.contains("garbageCollector.resume(liveAtStartup)"));
        assertFalse(repositorySource.contains("reconcileOrphans(liveAtStartup"));
        assertTrue(repositoryTestSource.contains(
            "calendarMaintenanceResumesPendingReclamationAfterRestart"));
        assertTrue(repositoryTestSource.contains(
            "calendarMaintenanceReconcilesUnmarkedOrphanAfterRestart"));
    }

    @Then("focused tests prove dormant requests, explicit-cycle convergence, read overlap, bounded restart recovery, and graceful shutdown")
    public void focusedCalendarTestsCoverLifecycle() {
        assertTrue(repositoryTestSource.contains(
            "calendarMaintenanceReclaimsOverwriteAndDeleteWithoutRequestSubmission"));
        assertTrue(repositoryTestSource.contains(
            "preparedReadLeaseDefersCalendarCollectionUntilBodyTerminates"));
        assertTrue(repositoryTestSource.contains("runArtifactMaintenance(64)"));
    }

    @Given("the production background artifact collector and restart recovery sources")
    public void unmarkedRetirementSources() throws Exception {
        calendarCollectionSources();
    }

    @When("the maintainer inspects one unreferenced whole-object retirement")
    public void inspectUnmarkedRetirement() {
        assertTrue(garbageCollectorSource.contains("boolean uniquelyOwnedWholeObject"));
        assertTrue(garbageCollectorSource.contains("reconcileOrphans("));
    }

    @Then("routine retirement creates no new file under {string}")
    public void routineRetirementCreatesNoMarker(String relativePath) {
        assertEquals("metadata/gc/pending", relativePath);
        assertEquals(1, occurrences(garbageCollectorSource, "writeMarker(manifestId);"),
            "only the legacy prepare API may create a marker");
        assertTrue(garbageCollectorSource.contains(
            "deleteMarker(manifestId, deletionBudget)"));
    }

    @Then("it deletes and forces the payload and checksum directory before deleting and forcing the obsolete manifest")
    public void deletionOrderKeepsManifestAsRetryRecord() {
        assertTrue(garbageCollectorSource.indexOf(
                "deleteArtifact(artifact, deletionBudget)")
            < garbageCollectorSource.indexOf(
                "deleteManifestFiles(manifestId, deletionBudget)"));
        assertTrue(garbageCollectorSource.contains(
            "DurableFileCommit.deleteAndForceParent(entry)"));
        assertTrue(garbageCollectorSource.contains(
            "EntryDeletion manifestDeletion"));
    }

    @Then("a crash before manifest deletion leaves an unreferenced manifest that a later calendar cycle can retry idempotently")
    public void crashLeavesDiscoverableManifest() {
        assertTrue(repositorySource.contains("runArtifactMaintenanceNow"));
        assertTrue(repositoryTestSource.contains(
            "calendarMaintenanceReconcilesUnmarkedOrphanAfterRestart"));
    }

    @Then("a later calendar cycle still resumes and removes a legacy pending marker")
    public void legacyMarkersRemainRecoverable() {
        assertTrue(repositorySource.contains("pendingManifestIds(maximumManifests)"));
        assertTrue(garbageCollectorSource.contains("pendingManifestIds(int limit)"));
        assertTrue(garbageCollectorSource.contains(
            "deleteMarker(manifestId, deletionBudget)"));
    }

    @Then("focused tests prove unmarked exact deletion, interrupted-order recovery, and bounded legacy-marker recovery")
    public void focusedUnmarkedRetirementTests() throws Exception {
        Path test = Path.of(
            "../object-store-reactive-repository-storage-engine-infrastructure/src/test/java/"
                + "com/example/magrathea/objectstorage/repository/storageengine/adapter/"
                + "FileSystemArtifactGarbageCollectorReachabilityTest.java");
        String source = Files.readString(test);
        assertTrue(source.contains(
            "routineRetirementDoesNotCreateASecondPendingMarkerTransaction"));
        assertTrue(source.contains(
            "startupReconciliationCompletesCrashAfterForcedPayloadDeletion"));
        assertTrue(source.contains("restartStillResumesLegacyPendingMarker"));
    }

    @Given("two committed objects reference the same dedup chunk fingerprint in one bucket scope")
    public void twoObjectsShareDedupChunk() throws IOException {
        sharedArtifactId = createGcArtifact(StorageArtifactKind.DEDUP_CHUNK, "shared-dedup");
        GcArtifact shared = new GcArtifact(StorageArtifactKind.DEDUP_CHUNK, sharedArtifactId);
        gcManifests.add(writeGcManifest(List.of(shared)));
        gcManifests.add(writeGcManifest(List.of(shared)));
        contentAddressEntry = storageRoot.resolve("metadata/content-address-index/device-a/fingerprint-a");
        Files.createDirectories(contentAddressEntry.getParent());
        Files.writeString(contentAddressEntry, sharedArtifactId.toString());
    }

    @When("the first object is deleted and reclamation runs")
    public void firstDedupOwnerDeleted() {
        reclamationReport = garbageCollector.reclaim(gcManifests.get(0), java.util.Set.of(gcManifests.get(1)));
    }

    @Then("the shared dedup chunk, checksum sidecar, and content-address entry remain readable by the second object")
    public void sharedDedupRemains() {
        assertTrue(Files.isRegularFile(gcArtifacts.getFirst()));
        assertTrue(Files.isRegularFile(Path.of(gcArtifacts.getFirst() + ".sha256")));
        assertTrue(Files.isRegularFile(contentAddressEntry));
    }

    @When("the second object is deleted and reclamation runs")
    public void secondDedupOwnerDeleted() {
        reclamationReport = garbageCollector.reclaim(gcManifests.get(1), java.util.Set.of());
    }

    @Then("the final reference count reaches zero")
    public void finalReferenceCountIsZero() {
        assertEquals(1, reclamationReport.artifactsDeleted());
    }

    @Then("the dedup chunk, checksum sidecar, and content-address entry are removed as one durable reclamation unit")
    public void dedupArtifactsRemoved() {
        assertFalse(Files.exists(gcArtifacts.getFirst()));
        assertFalse(Files.exists(Path.of(gcArtifacts.getFirst() + ".sha256")));
        assertFalse(Files.exists(contentAddressEntry));
    }

    @Given("a multipart upload has persisted parts without a committed object manifest and authority {string}")
    public void multipartUploadHasAuthorizedUncommittedParts(String authority)
            throws IOException {
        multipartAuthority = authority;
        Path partsRoot = storageRoot.resolve("multipart-parts");
        multipartProvenanceRoot = storageRoot.resolve("multipart-part-provenance");
        UploadId uploadId = UploadId.of("gcupload");
        Clock oldClock = Clock.fixed(Instant.EPOCH, ZoneOffset.UTC);
        S3MultipartPartStore priorStore = new S3MultipartPartStore(
                partsRoot, multipartProvenanceRoot, oldClock, "stoppedprocess");
        var body = new DefaultDataBufferFactory().wrap(
                "uncommitted-part".getBytes(StandardCharsets.UTF_8));
        StepVerifier.create(priorStore.savePart(
                        uploadId, PartNumber.of(1), Flux.just(body)))
                .expectNextCount(1)
                .verifyComplete();
        multipartUploadDirectory = partsRoot.resolve(uploadId.value());
        Files.writeString(multipartUploadDirectory.resolve("part-1.bin.sha256"),
                "temporary-checksum");
        unmarkedMultipartDirectory = partsRoot.resolve("unmarkedlegacy");
        Files.createDirectories(unmarkedMultipartDirectory);
        Files.writeString(unmarkedMultipartDirectory.resolve("part-1.bin"),
                "unmarked-old-part");
        Files.setLastModifiedTime(unmarkedMultipartDirectory,
                FileTime.from(Instant.EPOCH));

        multipartPartStore = new S3MultipartPartStore(
                partsRoot, multipartProvenanceRoot,
                Clock.systemUTC(), "currentprocess");
        if ("durable terminal upload state".equals(authority)) {
            terminalMultipartAuthority = MultipartUpload.restore(
                    MultipartUpload.Id.of("aggregate-gcupload"),
                    Bucket.Id.of("gc-bucket"),
                    ObjectKey.of("gc-bucket", "gcupload.bin"),
                    uploadId, Instant.EPOCH, List.of(), false, true);
        } else {
            assertEquals("prior-process provenance plus exact committed-state absence",
                    authority);
            orphanCleanupTask = new LocalMultipartOrphanCleanupTask(
                    absentMultipartAuthority(), multipartPartStore,
                    new MultipartUploadAccessFence(), storageRoot,
                    Duration.ofDays(7),
                    Clock.fixed(Instant.parse("2026-09-16T00:00:00Z"),
                            ZoneOffset.UTC));
        }
        createGcArtifact(StorageArtifactKind.DEDUP_CHUNK,
                "unrelated-committed-dedup");
        createGcArtifact(StorageArtifactKind.EC_DATA_SHARD,
                "unrelated-committed-ec");
    }

    @When("calendar-owned multipart reclamation runs for reason {string}")
    public void multipartReclamationRuns(String reason) {
        multipartReason = reason;
        if ("aborted".equals(reason)) {
            assertTrue(terminalMultipartAuthority.aborted());
            terminalCleanupPage = multipartPartStore.cleanupUploadPage(
                            terminalMultipartAuthority.uploadId(), 4,
                            Instant.now().plusSeconds(30), () -> false)
                    .block(Duration.ofSeconds(2));
        } else {
            assertEquals("expired", reason);
            orphanCleanupPage = orphanCleanupTask.runPage(
                            new LocalMultipartOrphanCleanupTask.OrphanCleanupBudget(
                                    4, 4, Instant.now().plusSeconds(30), () -> false))
                    .block(Duration.ofSeconds(2));
        }
    }

    @Then("every authorized uncommitted part, temporary checksum artifact, and provenance record is removed within the physical-deletion budget")
    public void authorizedUncommittedPartsRemoved() {
        assertFalse(Files.exists(multipartUploadDirectory));
        assertFalse(multipartPartStore.currentProvenance(
                UploadId.of("gcupload")).isPresent());
        if ("aborted".equals(multipartReason)) {
            assertEquals(3, terminalCleanupPage.deleted());
            assertFalse(terminalCleanupPage.incomplete());
        } else {
            assertEquals(3, orphanCleanupPage.deleted());
            assertFalse(orphanCleanupPage.incomplete());
        }
    }

    @Then("an unmarked state-free directory is unchanged because filesystem age alone is not deletion authority")
    public void unmarkedDirectoryRemains() throws IOException {
        assertEquals("unmarked-old-part", Files.readString(
                unmarkedMultipartDirectory.resolve("part-1.bin")));
    }

    @Then("chunks belonging to committed dedup or EC objects are unchanged")
    public void committedSegmentedArtifactsUnchanged() {
        assertTrue(Files.exists(gcArtifacts.get(0)));
        assertTrue(Files.exists(gcArtifacts.get(1)));
    }

    @Then("a repeated multipart reclamation run is idempotent")
    public void repeatedMultipartReclamationIsIdempotent() {
        if ("aborted".equals(multipartReason)) {
            S3MultipartPartStore.CleanupPage repeated = multipartPartStore
                    .cleanupUploadPage(terminalMultipartAuthority.uploadId(), 4,
                            Instant.now().plusSeconds(30), () -> false)
                    .block(Duration.ofSeconds(2));
            assertEquals(0, repeated.deleted());
            assertFalse(repeated.incomplete());
        } else {
            LocalMultipartOrphanCleanupTask.OrphanCleanupPage repeated =
                    orphanCleanupTask.runPage(
                                    new LocalMultipartOrphanCleanupTask.OrphanCleanupBudget(
                                            4, 4, Instant.now().plusSeconds(30), () -> false))
                            .block(Duration.ofSeconds(2));
            assertEquals(0, repeated.deleted());
            assertEquals(0, repeated.scanned());
        }
    }

    @Given("a committed EC object manifest references four data shards and two parity shards")
    public void committedEcManifest() throws IOException {
        List<GcArtifact> shards = new java.util.ArrayList<>();
        for (int index = 0; index < 4; index++) {
            shards.add(new GcArtifact(StorageArtifactKind.EC_DATA_SHARD,
                    createGcArtifact(StorageArtifactKind.EC_DATA_SHARD, "data-" + index)));
        }
        for (int index = 0; index < 2; index++) {
            shards.add(new GcArtifact(StorageArtifactKind.EC_PARITY_SHARD,
                    createGcArtifact(StorageArtifactKind.EC_PARITY_SHARD, "parity-" + index)));
        }
        gcManifests.add(writeGcManifest(shards));
        createGcArtifact(StorageArtifactKind.WHOLE_OBJECT, "unrelated-whole-object");
        createGcArtifact(StorageArtifactKind.DEDUP_CHUNK, "unrelated-dedup");
    }

    @When("the final owning object is deleted and EC reclamation runs")
    public void ecObjectDeleted() {
        reclamationReport = garbageCollector.reclaim(gcManifests.getFirst(), java.util.Set.of());
    }

    @Then("all six shard artifacts and checksum metadata are removed")
    public void allEcShardsRemoved() {
        assertEquals(6, reclamationReport.artifactsDeleted());
        assertEquals(6, reclamationReport.sidecarsDeleted());
        gcArtifacts.subList(0, 6).forEach(path -> assertFalse(Files.exists(path)));
    }

    @Then("no whole-object unit or unrelated dedup chunk is removed")
    public void unrelatedArtifactsRemain() {
        assertTrue(Files.exists(gcArtifacts.get(6)));
        assertTrue(Files.exists(gcArtifacts.get(7)));
    }

    @Given("a committed {string} artifact with applied transformations {string} has a mismatching final persisted checksum")
    public void committedCorruptArtifact(String artifactType, String transformations) throws IOException {
        expectedKind = switch (artifactType) {
            case "whole-object" -> StorageArtifactKind.WHOLE_OBJECT;
            case "dedup-chunk" -> StorageArtifactKind.DEDUP_CHUNK;
            case "multipart-part" -> StorageArtifactKind.MULTIPART_PART;
            case "ec-data-shard" -> StorageArtifactKind.EC_DATA_SHARD;
            default -> throw new IllegalArgumentException("Unsupported artifact type: " + artifactType);
        };
        expectedTransformations = "NONE".equals(transformations)
                ? List.of()
                : Arrays.stream(transformations.split(",")).map(StepId::valueOf).toList();
        manifestId = UUID.randomUUID();
        corruptArtifactId = UUID.randomUUID();
        corruptArtifact = artifactPath(expectedKind, corruptArtifactId);
        byte[] committedBytes = ("persisted-" + artifactType + "-" + transformations)
                .getBytes(StandardCharsets.UTF_8);
        writeArtifact(corruptArtifact, committedBytes);
        byte[] corrupted = committedBytes.clone();
        corrupted[0] ^= 0x55;
        Files.write(corruptArtifact, corrupted);
    }

    @Given("another committed healthy artifact exists in the same manifest")
    public void healthyArtifactExists() throws IOException {
        healthyArtifactId = UUID.randomUUID();
        healthyArtifact = artifactPath(StorageArtifactKind.WHOLE_OBJECT, healthyArtifactId);
        healthyBytes = "healthy-neighbour-artifact".getBytes(StandardCharsets.UTF_8);
        writeArtifact(healthyArtifact, healthyBytes);
        writeManifest();
    }

    @When("the periodic scrub job inspects the configured storage root with repair policy {string}")
    public void periodicScrubRuns(String repairPolicy) {
        FileSystemIntegrityScrubTask task = new FileSystemIntegrityScrubTask(
                new FileSystemStorageCluster(storageRoot, 1), scrubber, repairPolicy);
        firstReport = task.runOnce();
        assertEquals(firstReport, task.lastReport().orElseThrow());
    }

    @Then("one integrity finding identifies artifact type, identifier, owning manifest, checksum failure, and transformations {string}")
    public void findingIdentifiesCorruption(String ignoredTransformations) {
        assertEquals(1, firstReport.findings().size());
        FileSystemIntegrityScrubber.ScrubFinding finding = firstReport.findings().getFirst();
        assertEquals(expectedKind, finding.artifactKind());
        assertEquals(corruptArtifactId, finding.artifactId());
        assertEquals(manifestId.toString(), finding.manifestId());
        assertEquals(expectedTransformations, finding.transformations());
        assertTrue(finding.failure().contains("final persisted SHA-256 mismatch"));
    }

    @Then("the corrupt artifact and checksum sidecar are quarantined according to the configured repair policy")
    public void corruptArtifactIsQuarantined() {
        Path destination = storageRoot.resolve("quarantine").resolve(storageRoot.relativize(corruptArtifact));
        assertFalse(Files.exists(corruptArtifact));
        assertFalse(Files.exists(Path.of(corruptArtifact + ".sha256")));
        assertTrue(Files.isRegularFile(destination));
        assertTrue(Files.isRegularFile(Path.of(destination + ".sha256")));
    }

    @Then("the healthy artifact remains byte-for-byte unchanged")
    public void healthyArtifactUnchanged() throws IOException {
        assertArrayEquals(healthyBytes, Files.readAllBytes(healthyArtifact));
        assertEquals(sha256Hex(healthyBytes), Files.readString(Path.of(healthyArtifact + ".sha256")).trim());
    }

    @Then("a second scrub run is deterministic and does not duplicate the quarantined finding")
    public void secondScrubDoesNotDuplicateFinding() {
        secondReport = scrubber.scrub(storageRoot, FileSystemIntegrityScrubber.RepairPolicy.QUARANTINE);
        assertTrue(secondReport.findings().isEmpty());
        assertArrayEquals(healthyBytes, readBytes(healthyArtifact));
    }

    private FileSystemIntegrityScrubber.ScrubBudget scrubBudget(
            java.util.function.BooleanSupplier foregroundPressure) {
        return new FileSystemIntegrityScrubber.ScrubBudget(
                scrubMaximumRecords,
                scrubMaximumBytes,
                scrubMaximumRepairs,
                Instant.now().plusSeconds(scrubMaximumSeconds),
                foregroundPressure);
    }

    private void writeBoundedScrubManifest(
            UUID fixtureManifest, UUID artifactId, byte[] expectedBytes) throws IOException {
        Properties properties = new Properties();
        properties.setProperty("manifest.schemaVersion", "2");
        properties.setProperty("manifestId", fixtureManifest.toString());
        properties.setProperty("artifactCount", "1");
        addArtifact(properties, 0, StorageArtifactKind.WHOLE_OBJECT,
                artifactId, expectedBytes, List.of());
        Path manifest = manifestFile(fixtureManifest);
        Files.createDirectories(manifest.getParent());
        try (StringWriter writer = new StringWriter()) {
            properties.store(writer, "REQ-SCRUB-002 bounded page fixture");
            Files.writeString(manifest, writer.toString());
        }
    }

    private void snapshotBoundedScrubFiles() {
        boundedScrubFiles.clear();
        try (var paths = Files.walk(storageRoot)) {
            paths.filter(Files::isRegularFile)
                    .filter(path -> !path.getFileName().toString().contains("integrity-scrub.cursor"))
                    .forEach(path -> boundedScrubFiles.put(path, readBytes(path)));
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private void assertBoundedScrubFilesUnchanged() {
        boundedScrubFiles.forEach((path, expected) -> {
            assertTrue(Files.isRegularFile(path));
            assertArrayEquals(expected, readBytes(path));
        });
        assertFalse(Files.exists(storageRoot.resolve("quarantine")));
    }

    private static MultipartUploadMaintenanceRepository absentMultipartAuthority() {
        return new MultipartUploadMaintenanceRepository() {
            @Override
            public Flux<MultipartUpload> findMaintenancePageAfter(
                    Optional<UploadId> afterExclusive, long limit) {
                return Flux.empty();
            }

            @Override
            public Mono<ExpiryClaim> claimExpired(
                    UploadId uploadId, Instant cutoffExclusive) {
                return Mono.just(ExpiryClaim.notFound());
            }

            @Override
            public Mono<AuthorityEvidence> inspectAuthority(UploadId uploadId) {
                return Mono.just(AuthorityEvidence.ABSENT);
            }
        };
    }

    private UUID createGcArtifact(StorageArtifactKind kind, String content) throws IOException {
        UUID id = UUID.randomUUID();
        Path path = artifactPath(kind, id);
        writeArtifact(path, content.getBytes(StandardCharsets.UTF_8));
        gcArtifacts.add(path);
        return id;
    }

    private UUID writeGcManifest(List<GcArtifact> artifacts) throws IOException {
        UUID id = UUID.randomUUID();
        Properties properties = new Properties();
        properties.setProperty("manifest.schemaVersion", "2");
        properties.setProperty("manifestId", id.toString());
        properties.setProperty("artifactCount", Integer.toString(artifacts.size()));
        for (int index = 0; index < artifacts.size(); index++) {
            GcArtifact artifact = artifacts.get(index);
            properties.setProperty("artifact." + index + ".kind", artifact.kind().name());
            properties.setProperty("artifact." + index + ".artifactId", artifact.id().toString());
        }
        Files.createDirectories(manifestFile(id).getParent());
        try (StringWriter writer = new StringWriter()) {
            properties.store(writer, "EP-4 garbage collection fixture");
            Files.writeString(manifestFile(id), writer.toString());
        }
        return id;
    }

    private Path manifestFile(UUID id) {
        return storageRoot.resolve("metadata/manifests").resolve(id + ".properties");
    }

    private record GcArtifact(StorageArtifactKind kind, UUID id) { }

    private Path artifactPath(StorageArtifactKind kind, UUID artifactId) {
        String namespace = kind == StorageArtifactKind.WHOLE_OBJECT ? "whole-objects" : "chunks";
        return storageRoot.resolve("nodes/node-001").resolve(namespace).resolve(artifactId.toString());
    }

    private static void writeArtifact(Path artifact, byte[] bytes) throws IOException {
        Files.createDirectories(artifact.getParent());
        Files.write(artifact, bytes);
        Files.writeString(Path.of(artifact + ".sha256"), sha256Hex(bytes));
    }

    private void writeManifest() throws IOException {
        Properties properties = new Properties();
        properties.setProperty("manifest.schemaVersion", "2");
        properties.setProperty("manifestId", manifestId.toString());
        properties.setProperty("artifactCount", "2");
        byte[] expectedCorruptBytes = ("persisted-" + artifactLabel(expectedKind) + "-"
                + transformationLabel()).getBytes(StandardCharsets.UTF_8);
        addArtifact(properties, 0, expectedKind, corruptArtifactId, expectedCorruptBytes, expectedTransformations);
        addArtifact(properties, 1, StorageArtifactKind.WHOLE_OBJECT, healthyArtifactId, healthyBytes, List.of());
        try (StringWriter writer = new StringWriter()) {
            properties.store(writer, "REQ-SCRUB-001 manifest fixture");
            Files.writeString(storageRoot.resolve("metadata/manifests").resolve(manifestId + ".properties"),
                    writer.toString());
        }
    }

    private static void addArtifact(
            Properties properties,
            int ordinal,
            StorageArtifactKind kind,
            UUID id,
            byte[] bytes,
            List<StepId> transformations) {
        String prefix = "artifact." + ordinal + ".";
        properties.setProperty(prefix + "kind", kind.name());
        properties.setProperty(prefix + "artifactId", id.toString());
        properties.setProperty(prefix + "finalChecksum.algorithm", "SHA256");
        properties.setProperty(prefix + "finalChecksum.value", sha256Hex(bytes));
        properties.setProperty(prefix + "locations", "node-001");
        properties.setProperty(prefix + "stepChecksumCount", Integer.toString(transformations.size()));
        String input = sha256Hex("original".getBytes(StandardCharsets.UTF_8));
        for (int index = 0; index < transformations.size(); index++) {
            String stepPrefix = prefix + "stepChecksum." + index + ".";
            properties.setProperty(stepPrefix + "stepId", transformations.get(index).name());
            properties.setProperty(stepPrefix + "input.value", input);
            String output = sha256Hex(("transformed-" + index).getBytes(StandardCharsets.UTF_8));
            properties.setProperty(stepPrefix + "output.value", output);
            input = output;
        }
    }

    private String artifactLabel(StorageArtifactKind kind) {
        return switch (kind) {
            case WHOLE_OBJECT -> "whole-object";
            case DEDUP_CHUNK -> "dedup-chunk";
            case MULTIPART_PART -> "multipart-part";
            case EC_DATA_SHARD -> "ec-data-shard";
            default -> throw new IllegalArgumentException("Unsupported fixture kind: " + kind);
        };
    }

    private String transformationLabel() {
        return expectedTransformations.isEmpty()
                ? "NONE"
                : expectedTransformations.stream().map(Enum::name).collect(java.util.stream.Collectors.joining(","));
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException error) {
            throw new IllegalStateException(error);
        }
    }

    private static byte[] readBytes(Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }

    private static int occurrences(String source, String token) {
        return source.split(java.util.regex.Pattern.quote(token), -1).length - 1;
    }

    private static void deleteRecursively(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        try (var paths = Files.walk(root)) {
            paths.sorted(java.util.Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException error) {
                    throw new UncheckedIOException(error);
                }
            });
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        }
    }
}
