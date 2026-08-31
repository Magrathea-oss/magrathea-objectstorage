package com.example.magrathea.bootstrap.healthaudit;

import com.example.magrathea.bootstrap.AuditIntegritySystemTask;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.s3api.security.FileS3SecurityAuditIntegrityTask;
import com.example.magrathea.s3api.security.FileS3SecurityAuditSink;
import com.example.magrathea.s3api.security.S3SecurityAuditCommitSource;
import com.example.magrathea.s3api.security.S3SecurityAuditSink;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthAuditIntegritySteps {

    private static final String TASK_ID = AuditIntegritySystemTask.TASK_ID;
    private static final Instant EVENT_TIME = Instant.parse("2026-09-01T00:00:00Z");

    private final List<ProcessOutcome> outcomes = new ArrayList<>();
    private final List<FaultFixture> faultFixtures = new ArrayList<>();
    private final List<ProcessOutcome> faultOutcomes = new ArrayList<>();
    private final List<ProcessOutcome> recoveryOutcomes = new ArrayList<>();
    private final Map<Long, String> requestIdByEndOffset = new LinkedHashMap<>();

    private Path fixtureRoot;
    private Path auditFile;
    private Path cursorRoot;
    private FileS3SecurityAuditSink auditSink;
    private SystemHealthProperties healthProperties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private byte[] initialCommittedPrefix;
    private byte[] valid318;
    private String valid318Tail;
    private boolean noWorkBeforeFirstDue;
    private ProcessOutcome restartBefore;
    private ProcessOutcome restartAfter;
    private UUID restartOriginalSession;

    @After
    public void cleanup() throws IOException {
        if (coordinator != null) {
            coordinator.close();
        }
        if (auditSink != null) {
            auditSink.close();
        }
        if (fixtureRoot != null && Files.exists(fixtureRoot)) {
            try (var paths = Files.walk(fixtureRoot)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    @Given("validation mode {string} is selected for the audit-integrity slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, production file-backed audit sink, lock-free committed-prefix snapshot, durable opaque verification cursor, component reconstruction, and sanitized atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("production audit file {string} contains these committed hash-chained records in order:")
    public void committedAuditRecords(String relativePath, DataTable table) throws IOException {
        fixtureRoot = Files.createTempDirectory("req-health-003-audit-integrity-");
        auditFile = fixtureRoot.resolve(relativePath);
        cursorRoot = auditFile.getParent();
        auditSink = new FileS3SecurityAuditSink(auditFile);

        int sequence = 0;
        for (Map<String, String> row : table.asMaps()) {
            String requestId = row.get("request id");
            auditSink.record(new S3SecurityAuditSink.AuditEvent(
                    EVENT_TIME.plusSeconds(sequence++),
                    requestId,
                    row.get("principal"),
                    row.get("action"),
                    row.get("bucket"),
                    row.get("object key"),
                    row.get("decision"),
                    "allowed".equals(row.get("decision"))
                            ? "policy-allow" : "explicit-deny",
                    Integer.parseInt(row.get("response status")),
                    "NONE"));
            requestIdByEndOffset.put(Files.size(auditFile), requestId);
        }
        assertThat(requestIdByEndOffset.values())
                .containsExactly("audit-r1", "audit-r2", "audit-r3");
        assertThat(auditSink.verifyIntegrity()).isTrue();
        initialCommittedPrefix = Files.readAllBytes(auditFile);
        var snapshot = auditSink.committedSnapshot();
        assertThat(snapshot.committedBytes()).isEqualTo(initialCommittedPrefix.length);
        assertThat(snapshot.file()).isEqualTo(auditFile.toAbsolutePath().normalize());
    }

    @Given("each audit-integrity page admits at most {int} complete records, {long} inspected bytes, and a hard {int}-byte record ceiling with no request notification")
    public void configureMainPage(int records, long bytes, int recordCeiling) {
        assertThat(records).isEqualTo(2);
        assertThat(bytes).isEqualTo(8192L);
        assertThat(recordCeiling)
                .isEqualTo(FileS3SecurityAuditIntegrityTask.MAXIMUM_RECORD_BYTES);
        healthProperties = properties(records, bytes);
    }

    @When("the first coordinator starts between due instants and one real calendar due runs")
    public void firstPageRuns() throws Exception {
        outcomes.add(runOneProcess(
                auditSink, cursorRoot, healthProperties,
                "audit-integrity-main", true));
    }

    @Then("no audit-integrity work ran before that due instant")
    public void noWorkBeforeDue() {
        assertThat(noWorkBeforeFirstDue).isTrue();
    }

    @Then("the first page verifies only {string}, stops at {string}, and durably records an opaque checkpoint after {string} for the pinned {int}-record prefix")
    public void firstPageIsBounded(
            String requestIds,
            String stopReason,
            String afterRequestId,
            int pinnedRecords) throws IOException {
        ProcessOutcome first = outcomes.getFirst();
        assertVerified(first, requestIds);
        assertThat(first.page().scanned()).isEqualTo(2);
        assertThat(first.page().stopReason()).isEqualTo(stopReason);
        assertThat(first.page().incomplete()).isTrue();
        assertThat(first.page().targetCommittedBytes())
                .isEqualTo(initialCommittedPrefix.length);
        assertThat(requestIdByEndOffset).hasSize(pinnedRecords);
        assertThat(first.provider().currentCheckpointOffset())
                .hasValue(endOffset(afterRequestId));
        assertOpaqueCursor(first.provider().cursorPath());
    }

    @When("the foreground audit sink commits record {string} for action {string} after that page without a maintenance signal")
    public void foregroundAppend(String requestId, String action) throws IOException {
        assertThat(requestId).isEqualTo("audit-r4");
        auditSink.record(new S3SecurityAuditSink.AuditEvent(
                EVENT_TIME.plusSeconds(3),
                requestId,
                "tenant-c-reader",
                action,
                "audit-bucket",
                null,
                "allowed",
                "policy-allow",
                200,
                "NONE"));
        requestIdByEndOffset.put(Files.size(auditFile), requestId);
        byte[] after = Files.readAllBytes(auditFile);
        assertThat(Arrays.copyOf(after, initialCommittedPrefix.length))
                .containsExactly(initialCommittedPrefix);
        assertThat(auditSink.verifyIntegrity()).isTrue();
    }

    @When("provider, task adapter, and coordinator reconstruct with the same source session and checkpoint intact")
    public void reconstructSameSession() {
        assertThat(auditSink.committedSnapshot().sourceSession()).isNotNull();
        assertThat(Files.isRegularFile(cursorRoot.resolve(
                "system-health/security-audit-integrity.cursor"))).isTrue();
    }

    @Then("the next independent due verifies only {string}, completes the pinned {int}-record prefix, and removes the checkpoint without reading {string}")
    public void completePinnedPrefix(
            String verifiedRequest,
            int pinnedRecords,
            String excludedRequest) throws Exception {
        outcomes.add(runOneProcess(
                auditSink, cursorRoot, healthProperties,
                "audit-integrity-main", false));
        ProcessOutcome second = outcomes.get(1);
        assertVerified(second, verifiedRequest);
        assertThat(second.page().scanned()).isEqualTo(1);
        assertThat(second.page().targetCommittedBytes())
                .isEqualTo(endOffset("audit-r" + pinnedRecords));
        assertThat(second.page().incomplete()).isFalse();
        assertThat(second.provider().cursorPresent()).isFalse();
        assertThat(idsFor(second)).doesNotContain(excludedRequest);
    }

    @When("a fresh verification pass runs for {int} more independent due pages")
    public void freshPass(int pages) throws Exception {
        assertThat(pages).isEqualTo(2);
        outcomes.add(runOneProcess(
                auditSink, cursorRoot, healthProperties,
                "audit-integrity-main", false));
        outcomes.add(runOneProcess(
                auditSink, cursorRoot, healthProperties,
                "audit-integrity-main", false));
    }

    @Then("those pages verify {string} followed by {string}, complete the {int}-record committed prefix, and retain no checkpoint")
    public void completeFreshPass(String firstIds, String secondIds, int records) {
        ProcessOutcome third = outcomes.get(2);
        ProcessOutcome fourth = outcomes.get(3);
        assertVerified(third, firstIds);
        assertVerified(fourth, secondIds);
        assertThat(third.page().incomplete()).isTrue();
        assertThat(third.page().stopReason()).isEqualTo("RECORD_LIMIT");
        assertThat(fourth.page().incomplete()).isFalse();
        assertThat(fourth.page().targetCommittedBytes())
                .isEqualTo(endOffset("audit-r" + records));
        assertThat(fourth.provider().cursorPresent()).isFalse();
    }

    @Then("the {int} pages cumulatively verify exactly {int} records while every pre-append source byte and all {int} foreground audit records remain unchanged")
    public void cumulativeReadOnlyEvidence(int pages, int scans, int records) {
        assertThat(outcomes).hasSize(pages);
        assertThat(outcomes.stream().mapToLong(
                outcome -> outcome.page().scanned()).sum()).isEqualTo(scans);
        for (ProcessOutcome outcome : outcomes) {
            assertThat(outcome.sourceAfter())
                    .containsExactly(outcome.sourceBefore());
        }
        byte[] current;
        try {
            current = Files.readAllBytes(auditFile);
        } catch (IOException failure) {
            throw new AssertionError(failure);
        }
        assertThat(Arrays.copyOf(current, initialCommittedPrefix.length))
                .containsExactly(initialCommittedPrefix);
        assertThat(auditSink.events())
                .extracting(S3SecurityAuditSink.AuditEvent::requestId)
                .containsExactly("audit-r1", "audit-r2", "audit-r3", "audit-r4");
        assertThat(auditSink.events()).hasSize(records);
        assertThat(auditSink.verifyIntegrity()).isTrue();
    }

    @Then("no page inspects more than {long} bytes or retains more than one {int}-byte record plus one fixed read window")
    public void mainBounds(long maximumBytes, int maximumRecordBytes) {
        for (ProcessOutcome outcome : outcomes) {
            assertThat(outcome.page().inspectedBytes())
                    .isLessThanOrEqualTo(maximumBytes);
            assertThat(outcome.page().maximumRetainedRecordBytes())
                    .isEqualTo(maximumRecordBytes);
            assertThat(outcome.page().readWindowBytes())
                    .isEqualTo(FileS3SecurityAuditIntegrityTask.READ_WINDOW_BYTES);
        }
    }

    @Then("task status exposes only provider availability, cursor presence, aggregate record and byte counts, blocked or failed counts, exhausted budget, and sanitized outcome without request id, principal, action, bucket, object key, decision reason, response content, source path, chain hash, credential, or secret")
    public void mainStatusIsSanitized() {
        for (int index = 0; index < outcomes.size(); index++) {
            ProcessOutcome outcome = outcomes.get(index);
            Map<String, Object> task = taskStatus(outcome.status());
            boolean incomplete = index == 0 || index == 2;
            assertThat(task)
                    .containsEntry("providerAvailability", "available")
                    .containsEntry("cursorSupported", true)
                    .containsEntry("cursorPresent", incomplete)
                    .containsEntry("backlogEstimate", "not-estimated")
                    .containsEntry("executionState", "observed")
                    .containsEntry("outcome", incomplete ? "INCOMPLETE" : "COMPLETED")
                    .containsEntry("scanned", outcome.page().scanned())
                    .containsEntry("inspectedBytes", outcome.page().inspectedBytes())
                    .containsEntry("blocked", 0L)
                    .containsEntry("failed", 0L)
                    .containsEntry("incomplete", incomplete)
                    .containsEntry("lastFailureCategory", "NONE")
                    .containsEntry("exhaustedBudget", incomplete
                            ? "RECORD_LIMIT" : "NONE");
            assertSanitized(task.toString());
        }
    }

    @Then("the provider owns no timer, scheduler, thread, subscription, listener, retry, append queue, rotation, retention, truncation, audit-record deletion, upload, repair, request callback, or automatic readiness transition")
    public void providerArchitecture() throws IOException {
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("audit-integrity-"));
        Path root = reactorRoot();
        String providerSource = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/security/FileS3SecurityAuditIntegrityTask.java"));
        String sinkSource = Files.readString(root.resolve(
                "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/security/FileS3SecurityAuditSink.java"));
        assertThat(providerSource)
                .doesNotContain("Schedulers.", "ExecutorService", "ThreadPoolExecutor",
                        ".subscribe(", "Mono.delay", "Flux.interval", "@Scheduled",
                        "retryWhen", "recordAsync(", "queuedAppends", "writerMonitor",
                        "channel.truncate(", "auditSink.clear(");
        assertThat(sinkSource)
                .contains("public AuditCommitSnapshot committedSnapshot()",
                        "return committedSnapshot.get();")
                .contains("publishCommittedSnapshot();");
    }

    @Given("validation mode {string} is selected for the audit-integrity bounds slice of requirement {string}")
    public void boundsValidationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, committed audit-prefix fault fixtures, exact record and byte limits, durable opaque verification cursor, source-session restart boundary, and sanitized atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("the configured audit-integrity fault sources are:")
    public void configuredFaultSources(DataTable table) throws IOException {
        fixtureRoot = Files.createTempDirectory("req-health-003-audit-bounds-");
        valid318 = validRecordWithExactLength(318);
        valid318Tail = tailHash(valid318);
        assertThat(valid318).hasSize(318);

        int index = 0;
        for (Map<String, String> row : table.asMaps()) {
            String fact = row.get("source fact");
            Path root = fixtureRoot.resolve("fault-" + index++);
            Path file = root.resolve("security-audit.tsv");
            Path stateRoot = root.resolve("runtime");
            Files.createDirectories(root);
            long committedBytes;
            if (fact.equals("missing committed source")) {
                committedBytes = valid318.length;
            } else if (fact.equals("directory instead of regular file")) {
                Files.createDirectory(file);
                committedBytes = valid318.length;
            } else if (fact.equals(
                    "one encoded field byte changes without updating chain hash")) {
                byte[] tampered = valid318.clone();
                tampered[0] = tampered[0] == 'A' ? (byte) 'B' : (byte) 'A';
                Files.write(file, tampered);
                committedBytes = tampered.length;
            } else if (fact.equals(
                    "first record exceeds 65536 bytes before newline")) {
                byte[] oversized = new byte[
                        FileS3SecurityAuditIntegrityTask.MAXIMUM_RECORD_BYTES + 2];
                Arrays.fill(oversized, 0, oversized.length - 1, (byte) 'x');
                oversized[oversized.length - 1] = '\n';
                Files.write(file, oversized);
                committedBytes = oversized.length;
            } else if (fact.equals(
                    "committed prefix ends inside its first record")) {
                byte[] incomplete = Arrays.copyOf(valid318, valid318.length - 1);
                Files.write(file, incomplete);
                committedBytes = incomplete.length;
            } else if (fact.equals(
                    "valid 318-byte record with only one inspected byte offered")) {
                Files.write(file, valid318);
                committedBytes = valid318.length;
            } else {
                throw new AssertionError("unexpected fault source " + fact);
            }
            MutableCommitSource source = new MutableCommitSource(
                    file, committedBytes, valid318Tail);
            SystemHealthProperties properties = properties(
                    Integer.parseInt(row.get("page record budget")),
                    Long.parseLong(row.get("page byte budget")));
            faultFixtures.add(new FaultFixture(
                    fact,
                    file,
                    stateRoot,
                    source,
                    properties,
                    Long.parseLong(row.get("expected scanned")),
                    Long.parseLong(row.get("expected inspected bytes")),
                    row.get("expected failure category"),
                    row.get("expected stop reason")));
        }
        assertThat(faultFixtures).hasSize(6);
    }

    @When("each fault source is observed by a separately reconstructed real calendar process")
    public void observeFaultSources() throws Exception {
        int index = 0;
        for (FaultFixture fixture : faultFixtures) {
            faultOutcomes.add(runOneProcess(
                    fixture.source(), fixture.cursorRoot(), fixture.properties(),
                    "audit-fault-" + index++, false));
        }
    }

    @Then("every page matches its exact scanned, inspected-byte, failure-category, and stop-reason evidence")
    public void faultEvidenceMatches() {
        assertThat(faultOutcomes).hasSameSizeAs(faultFixtures);
        for (int index = 0; index < faultFixtures.size(); index++) {
            FaultFixture fixture = faultFixtures.get(index);
            ProcessOutcome outcome = faultOutcomes.get(index);
            assertThat(outcome.page().scanned()).isEqualTo(fixture.expectedScanned());
            assertThat(outcome.page().inspectedBytes())
                    .isEqualTo(fixture.expectedInspectedBytes());
            assertThat(outcome.page().failureCategory())
                    .isEqualTo(fixture.expectedFailureCategory());
            assertThat(outcome.page().stopReason())
                    .isEqualTo(fixture.expectedStopReason());
            assertThat(outcome.page().incomplete()).isTrue();
            assertThat(outcome.provider().cursorPresent()).isTrue();
            if ("NONE".equals(fixture.expectedFailureCategory())) {
                assertThat(outcome.page().failed()).isZero();
                assertThat(outcome.page().blocked()).isZero();
            } else {
                assertThat(outcome.page().failed()).isEqualTo(1);
                assertThat(outcome.page().blocked()).isEqualTo(1);
            }
        }
    }

    @Then("no page advances beyond an unavailable, oversized, incomplete, or byte-starved candidate or mutates any source byte")
    public void faultsDoNotAdvanceOrMutate() {
        for (ProcessOutcome outcome : faultOutcomes) {
            assertThat(outcome.page().endingOffset()).isZero();
            assertThat(outcome.provider().currentCheckpointOffset()).hasValue(0L);
            assertThat(outcome.sourceAfter()).containsExactly(outcome.sourceBefore());
        }
    }

    @When("each source is remediated to the same valid {int}-byte committed record and components reconstruct with an {long}-byte budget")
    public void remediateSources(int bytes, long budget) throws Exception {
        assertThat(bytes).isEqualTo(valid318.length);
        assertThat(budget).isEqualTo(8192L);
        int index = 0;
        for (FaultFixture fixture : faultFixtures) {
            if (Files.isDirectory(fixture.file())) {
                Files.delete(fixture.file());
            }
            Files.write(fixture.file(), valid318);
            fixture.source().replace(valid318.length, valid318Tail);
            fixture.properties().setMaximumInspectedBytes(budget);
            recoveryOutcomes.add(runOneProcess(
                    fixture.source(), fixture.cursorRoot(), fixture.properties(),
                    "audit-recovery-" + index++, false));
        }
    }

    @Then("every later independent due verifies one record, completes, removes its checkpoint, and reports no finding or failure")
    public void recoveriesComplete() {
        assertThat(recoveryOutcomes).hasSize(6);
        for (ProcessOutcome outcome : recoveryOutcomes) {
            assertThat(outcome.page().scanned()).isEqualTo(1);
            assertThat(outcome.page().inspectedBytes()).isEqualTo(318L);
            assertThat(outcome.page().verifiedRecordEndOffsets()).containsExactly(318L);
            assertThat(outcome.page().blocked()).isZero();
            assertThat(outcome.page().failed()).isZero();
            assertThat(outcome.page().incomplete()).isFalse();
            assertThat(outcome.page().cursorInvalidated()).isTrue();
            assertThat(outcome.provider().cursorPresent()).isFalse();
            assertThat(outcome.sourceAfter()).containsExactly(outcome.sourceBefore());
        }
    }

    @When("a valid partial checkpoint is created and the production audit sink is closed and reopened over the unchanged file")
    public void restartProductionSource() throws Exception {
        Path root = fixtureRoot.resolve("restart-source");
        Path file = root.resolve("security-audit.tsv");
        Path state = root.resolve("runtime");
        auditSink = new FileS3SecurityAuditSink(file);
        auditSink.record(event("restart-r1", "s3:PutObject"));
        auditSink.record(event("restart-r2", "s3:GetObject"));
        SystemHealthProperties oneRecord = properties(1, 8192);
        restartBefore = runOneProcess(
                auditSink, state, oneRecord, "audit-restart", false);
        assertThat(restartBefore.page().scanned()).isEqualTo(1);
        assertThat(restartBefore.page().incomplete()).isTrue();
        restartOriginalSession = auditSink.committedSnapshot().sourceSession();
        byte[] before = Files.readAllBytes(file);
        auditSink.close();
        auditSink = new FileS3SecurityAuditSink(file);
        assertThat(auditSink.committedSnapshot().sourceSession())
                .isNotEqualTo(restartOriginalSession);
        assertThat(Files.readAllBytes(file)).containsExactly(before);
        restartAfter = runOneProcess(
                auditSink, state, oneRecord, "audit-restart", false);
    }

    @Then("the next independent due invalidates the prior source-session checkpoint, safely restarts from the first record, and exposes only aggregate invalidation evidence")
    public void sourceRestartInvalidatesCheckpoint() {
        assertThat(restartAfter.page().cursorInvalidated()).isTrue();
        assertThat(restartAfter.page().startingOffset()).isZero();
        assertThat(restartAfter.page().scanned()).isEqualTo(1);
        assertThat(restartAfter.page().incomplete()).isTrue();
        assertThat(restartAfter.page().stopReason()).isEqualTo("RECORD_LIMIT");
        assertThat(restartAfter.page().verifiedRecordEndOffsets().getFirst())
                .isEqualTo(restartBefore.page().verifiedRecordEndOffsets().getFirst());
        assertSanitized(taskStatus(restartAfter.status()).toString());
    }

    @Then("every fault and recovery status remains free of request metadata, source path, chain hash, credential, or secret material")
    public void faultStatusesAreSanitized() {
        List<ProcessOutcome> all = new ArrayList<>();
        all.addAll(faultOutcomes);
        all.addAll(recoveryOutcomes);
        all.add(restartBefore);
        all.add(restartAfter);
        for (ProcessOutcome outcome : all) {
            Map<String, Object> task = taskStatus(outcome.status());
            assertThat(task)
                    .containsKeys("providerAvailability", "cursorPresent", "outcome",
                            "scanned", "inspectedBytes", "blocked", "failed",
                            "incomplete", "lastFailureCategory", "exhaustedBudget");
            assertSanitized(task.toString());
        }
    }

    @Then("no source observation acquires the foreground audit append monitor or creates a provider-owned executor, timer, queue, listener, subscription, retry, rotation, retention, truncation, audit-record deletion, upload, or repair path")
    public void boundsProviderArchitecture() throws IOException {
        providerArchitecture();
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("audit-fault-")
                        || name.startsWith("audit-recovery-"));
    }

    private ProcessOutcome runOneProcess(
            S3SecurityAuditCommitSource source,
            Path stateRoot,
            SystemHealthProperties properties,
            String identity,
            boolean assertDormant) throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        FileS3SecurityAuditIntegrityTask provider =
                new FileS3SecurityAuditIntegrityTask(source, stateRoot);
        SystemHealthTask task = new AuditIntegritySystemTask(provider);
        byte[] before = regularBytes(source.committedSnapshot().file());
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), identity);
        awaitStartWindow();
        assertThat(provider.lastPage()).isEmpty();
        coordinator.start();
        if (assertDormant) {
            noWorkBeforeFirstDue = provider.lastPage().isEmpty()
                    && cycleCount("cyclesStarted") == 0;
        }
        await(() -> cycleCount("cyclesCompleted")
                        + cycleCount("cyclesFailed") == 1,
                Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        FileS3SecurityAuditIntegrityTask.AuditIntegrityPage page =
                provider.lastPage().orElseThrow();
        coordinator.stop();
        await(() -> noCoordinatorThreads(identity), Duration.ofSeconds(5));
        byte[] after = regularBytes(source.committedSnapshot().file());
        return new ProcessOutcome(provider, page, status, before, after);
    }

    private void assertVerified(ProcessOutcome outcome, String csvRequestIds) {
        assertThat(idsFor(outcome)).containsExactly(csvRequestIds.split(","));
        assertThat(outcome.page().verifiedRecordEndOffsets())
                .allMatch(offset -> requestIdByEndOffset.containsKey(offset));
    }

    private List<String> idsFor(ProcessOutcome outcome) {
        return outcome.page().verifiedRecordEndOffsets().stream()
                .map(requestIdByEndOffset::get)
                .toList();
    }

    private long endOffset(String requestId) {
        return requestIdByEndOffset.entrySet().stream()
                .filter(entry -> entry.getValue().equals(requestId))
                .mapToLong(Map.Entry::getKey)
                .findFirst()
                .orElseThrow();
    }

    private void assertOpaqueCursor(Path path) throws IOException {
        assertThat(Files.isRegularFile(path)).isTrue();
        String cursor = Files.readString(path);
        assertThat(cursor).isNotBlank()
                .doesNotContain("audit-r", "tenant-", "s3:", "audit-bucket",
                        "incoming", "rejected", auditFile.toString(),
                        "policy-allow", "explicit-deny", "credential", "secret");
    }

    private void assertSanitized(String rendered) {
        assertThat(rendered)
                .doesNotContain("audit-r1", "audit-r2", "audit-r3", "audit-r4",
                        "restart-r1", "restart-r2", "tenant-a", "tenant-b",
                        "tenant-c", "s3:PutObject", "s3:GetObject",
                        "s3:DeleteObject", "s3:ListBucket", "audit-bucket",
                        "incoming/alpha.bin", "rejected/obsolete.bin",
                        "policy-allow", "explicit-deny", "credential", "secret");
        if (auditFile != null) {
            assertThat(rendered).doesNotContain(auditFile.toString());
        }
        if (valid318Tail != null) {
            assertThat(rendered).doesNotContain(valid318Tail);
        }
    }

    private static SystemHealthProperties properties(int records, long bytes) {
        SystemHealthProperties properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(records);
        properties.setMaximumInspectedBytes(bytes);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        properties.setReadinessRequired(false);
        return properties;
    }

    private static S3SecurityAuditSink.AuditEvent event(
            String requestId, String action) {
        return new S3SecurityAuditSink.AuditEvent(
                EVENT_TIME,
                requestId,
                "restart-principal",
                action,
                "restart-bucket",
                "restart-key",
                "allowed",
                "policy-allow",
                200,
                "NONE");
    }

    private static byte[] validRecordWithExactLength(int expectedLength) {
        for (int padding = 0; padding < 4096; padding++) {
            String fields = String.join("\t",
                    encode(EVENT_TIME.toString()),
                    encode("fixture-r1"),
                    encode("fixture-principal"),
                    encode("s3:GetObject"),
                    encode("fixture-bucket"),
                    encode("k".repeat(padding)),
                    encode("allowed"),
                    encode("policy-allow"),
                    "200",
                    encode("NONE"));
            String hash = chainHash(
                    S3SecurityAuditCommitSource.GENESIS_SHA256, fields);
            byte[] line = (fields + "\t" + hash + "\n")
                    .getBytes(StandardCharsets.UTF_8);
            if (line.length == expectedLength) {
                return line;
            }
        }
        throw new AssertionError(
                "could not construct exact " + expectedLength + "-byte audit record");
    }

    private static String tailHash(byte[] record) {
        String line = new String(record, StandardCharsets.UTF_8).stripTrailing();
        String[] parts = line.split("\t", -1);
        assertThat(parts).hasSize(11);
        return parts[10];
    }

    private static String chainHash(String previousHash, String fields) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(previousHash.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) '\n');
            digest.update(fields.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static String encode(String value) {
        return Base64.getEncoder().encodeToString(
                value.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] regularBytes(Path path) throws IOException {
        return Files.isRegularFile(path) ? Files.readAllBytes(path) : new byte[0];
    }

    private static Path reactorRoot() {
        return Path.of(System.getProperty(
                "maven.multiModuleProjectDirectory", ".."))
                .toAbsolutePath().normalize();
    }

    private long cycleCount(String field) {
        return ((Number) coordinator.status().get(field)).longValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(Map<String, Object> status) {
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks"))
                .get(TASK_ID);
    }

    private static void await(BooleanSupplier condition, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    private static void awaitStartWindow() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.currentTimeMillis() % 1000L > 100L
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertThat(System.currentTimeMillis() % 1000L)
                .isLessThanOrEqualTo(150L);
    }

    private static Set<String> liveThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .collect(Collectors.toSet());
    }

    private static boolean noCoordinatorThreads(String identity) {
        return liveThreadNames().stream().noneMatch(name ->
                name.startsWith("system-health-calendar-" + identity + "-")
                        || name.startsWith("system-health-worker-" + identity + "-"));
    }

    private record ProcessOutcome(
            FileS3SecurityAuditIntegrityTask provider,
            FileS3SecurityAuditIntegrityTask.AuditIntegrityPage page,
            Map<String, Object> status,
            byte[] sourceBefore,
            byte[] sourceAfter) {
        private ProcessOutcome {
            sourceBefore = sourceBefore.clone();
            sourceAfter = sourceAfter.clone();
        }
    }

    private record FaultFixture(
            String fact,
            Path file,
            Path cursorRoot,
            MutableCommitSource source,
            SystemHealthProperties properties,
            long expectedScanned,
            long expectedInspectedBytes,
            String expectedFailureCategory,
            String expectedStopReason) {
    }

    private static final class MutableCommitSource
            implements S3SecurityAuditCommitSource {
        private final AtomicReference<AuditCommitSnapshot> snapshot;

        private MutableCommitSource(
                Path file,
                long committedBytes,
                String committedTail) {
            snapshot = new AtomicReference<>(new AuditCommitSnapshot(
                    file, UUID.randomUUID(), 0, committedBytes, committedTail));
        }

        @Override
        public AuditCommitSnapshot committedSnapshot() {
            return snapshot.get();
        }

        private void replace(long committedBytes, String committedTail) {
            AuditCommitSnapshot before = snapshot.get();
            snapshot.set(new AuditCommitSnapshot(
                    before.file(),
                    before.sourceSession(),
                    before.contentGeneration() + 1,
                    committedBytes,
                    committedTail));
        }
    }
}
