package com.example.magrathea.bootstrap.healthcertificate;

import com.example.magrathea.bootstrap.CertificateHealthSystemTask;
import com.example.magrathea.bootstrap.ClusterCertificateHealthCatalog;
import com.example.magrathea.bootstrap.ClusterProfileProperties;
import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemCertificateHealthTask;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthCertificateSteps {

    private static final String TASK_ID = "local-cluster-certificate-health";
    private static final String FIXTURE_PREFIX = "fixtures/health-certificates/";
    private static final Instant OBSERVATION_TIME = Instant.parse("2026-09-01T00:00:00Z");

    private final List<ProcessOutcome> outcomes = new ArrayList<>();
    private final Map<String, Path> mountedByRole = new LinkedHashMap<>();
    private Path fixtureRoot;
    private Path mountedRoot;
    private Path runtimeRoot;
    private Path cursorPath;
    private Path controlLeafRotated;
    private Path dataLeafRotatedFixture;
    private Path dataTrustRotatedFixture;
    private Path malformedFixture;
    private ClusterProfileProperties clusterProperties;
    private SystemHealthProperties healthProperties;
    private Duration warningHorizon;
    private Clock clock;
    private SystemHealthMaintenanceCoordinator coordinator;

    @After
    public void cleanup() throws IOException {
        if (coordinator != null) {
            coordinator.close();
        }
        if (fixtureRoot != null && Files.exists(fixtureRoot)) {
            try (var paths = Files.walk(fixtureRoot)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
    }

    @Given("validation mode {string} is selected for the certificate-health slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real lifecycle coordinator, mounted cluster X.509 files, controlled process-local UTC clock, configuration-bound durable cursor, component restart boundary, and sanitized atomic status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-003");
    }

    @Given("controlled process-local UTC clock {string} applies inclusive certificate-expiry warning horizon {string}")
    public void controlledClock(String instant, String warning) {
        assertThat(instant).isEqualTo(OBSERVATION_TIME.toString());
        warningHorizon = Duration.parse(warning);
        assertThat(warningHorizon).isEqualTo(Duration.ofDays(14));
        clock = Clock.fixed(Instant.parse(instant), ZoneOffset.UTC);
    }

    @Given("fixed node mTLS configuration declares these canonical certificate roles:")
    public void configuredCertificateRoles(DataTable table) throws Exception {
        fixtureRoot = Files.createTempDirectory("req-health-003-certificate-");
        mountedRoot = fixtureRoot.resolve("target/health-certificate-catalog/mounted");
        runtimeRoot = fixtureRoot.resolve("target/health-certificate-catalog/runtime");
        cursorPath = runtimeRoot.resolve("system-health/certificate-health.cursor");
        Files.createDirectories(mountedRoot);
        Files.createDirectories(runtimeRoot);

        clusterProperties = new ClusterProfileProperties();
        clusterProperties.getRoots().setRuntime(runtimeRoot);
        ClusterProfileProperties.Material control = clusterProperties.getTls().getControl();
        ClusterProfileProperties.Material data = clusterProperties.getTls().getData();

        for (Map<String, String> row : table.asMaps()) {
            String role = row.get("role");
            String resource = row.get("mounted public certificate fixture");
            assertThat(resource).startsWith(FIXTURE_PREFIX);
            Path mounted = mountedRoot.resolve(role + ".pem");
            Files.write(mounted, resourceBytes(resource));
            mountedByRole.put(role, mounted);
            switch (role) {
                case "cluster-control-leaf" -> control.setCertificate(mounted);
                case "cluster-control-trust" -> control.setTrustCertificate(mounted);
                case "cluster-data-leaf" -> data.setCertificate(mounted);
                case "cluster-data-trust" -> data.setTrustCertificate(mounted);
                default -> throw new AssertionError("unexpected certificate role " + role);
            }
            X509Certificate certificate = parseCertificate(mounted);
            assertValidityInterval(certificate, row.get("half-open validity interval"));
            assertThat(classification(certificate)).isEqualTo(row.get("initial observation"));
        }
        assertThat(mountedByRole.keySet()).containsExactly(
                "cluster-control-leaf", "cluster-control-trust",
                "cluster-data-leaf", "cluster-data-trust");

        // These configured path canaries intentionally do not exist. Mapping certificate-health
        // bindings must neither validate nor open private-key material.
        control.setPrivateKey(fixtureRoot.resolve("private-control-key-canary-not-a-file"));
        data.setPrivateKey(fixtureRoot.resolve("private-data-key-canary-not-a-file"));

        controlLeafRotated = mountedRoot.resolve("cluster-control-leaf-rotated.pem");
        Files.write(controlLeafRotated, resourceBytes(FIXTURE_PREFIX + "control-leaf-rotated.pem"));
        dataLeafRotatedFixture = materializePublicFixture("data-leaf-rotated.pem");
        dataTrustRotatedFixture = materializePublicFixture("data-trust-rotated.pem");
        malformedFixture = materializePublicFixture("malformed-certificate.pem");

        assertThat(ClusterCertificateHealthCatalog.bindings(clusterProperties))
                .extracting(FileSystemCertificateHealthTask.CertificateBinding::stableId)
                .containsExactly(
                        "cluster-control-leaf", "cluster-control-trust",
                        "cluster-data-leaf", "cluster-data-trust");
    }

    @Given("each certificate-health page admits at most {int} configured roles, {long} inspected bytes, one continuation lookahead, and one mebibyte per certificate file with no request notification")
    public void configurePage(int maximumRecords, long maximumInspectedBytes) {
        assertThat(maximumRecords).isEqualTo(2);
        assertThat(maximumInspectedBytes).isEqualTo(8192L);
        healthProperties = new SystemHealthProperties();
        healthProperties.setCron("*/1 * * * * *");
        healthProperties.setJitter(Duration.ZERO);
        healthProperties.setMaximumRecords(maximumRecords);
        healthProperties.setMaximumInspectedBytes(maximumInspectedBytes);
        healthProperties.setMaximumCycleDuration(Duration.ofSeconds(5));
        healthProperties.setCertificateExpiryWarning(warningHorizon);
        healthProperties.setReadinessRequired(false);
    }

    @When("the first coordinator starts between due instants and one real calendar due runs")
    public void firstPageRuns() throws Exception {
        outcomes.add(runOneReconstructedProcess());
    }

    @Then("its first certificate-health page scans {string}, reports no finding or failure, stops at {string}, and durably records an opaque cursor after {string}")
    public void firstPageIsBounded(String roles, String stopReason, String cursor) throws IOException {
        assertPage(outcomes.getFirst(), roles, 0, 0, true, stopReason, false);
        assertThat(outcomes.getFirst().provider().currentCursor()).contains(cursor);
        assertOpaqueCursor();
    }

    @When("those components stop and the configured control-leaf path changes to equally valid fixture {string} before reconstruction")
    public void changeConfiguredControlLeaf(String resource) throws Exception {
        assertThat(resource).isEqualTo(FIXTURE_PREFIX + "control-leaf-rotated.pem");
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(classification(parseCertificate(controlLeafRotated))).isEqualTo("valid");
        clusterProperties.getTls().getControl().setCertificate(controlLeafRotated);
        mountedByRole.put("cluster-control-leaf", controlLeafRotated);
    }

    @Then("the next real due invalidates the old configuration fingerprint before inspection, safely rescans only {string}, and records a new opaque cursor after {string}")
    public void configurationChangeInvalidatesCursor(String roles, String cursor) throws Exception {
        outcomes.add(runOneReconstructedProcess());
        assertPage(outcomes.get(1), roles, 0, 0, true, "RECORD_LIMIT", true);
        assertThat(outcomes.get(1).provider().currentCursor()).contains(cursor);
        assertOpaqueCursor();
    }

    @When("provider, task adapter, and coordinator reconstruct again with that cursor intact")
    public void reconstructWithCursor() {
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
    }

    @Then("the next independent due scans only {string}, reports one expiring and one expired finding at the inclusive boundaries, completes, and removes the cursor")
    public void validityFindingsAreReported(String roles) throws Exception {
        outcomes.add(runOneReconstructedProcess());
        ProcessOutcome outcome = outcomes.get(2);
        assertPage(outcome, roles, 2, 0, false, "NONE", false);
        assertThat(outcome.page().findingCategories())
                .containsEntry("EXPIRING", 1L)
                .containsEntry("EXPIRED", 1L);
        assertThat(outcome.provider().currentCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
    }

    @When("an operator replaces the mounted data-leaf bytes with valid fixture {string} and the data-trust bytes with malformed public fixture {string} without an S3, Admin, or maintenance signal")
    public void replaceDataMaterial(String leafResource, String trustResource) throws IOException {
        assertThat(leafResource).isEqualTo(FIXTURE_PREFIX + "data-leaf-rotated.pem");
        assertThat(trustResource).isEqualTo(FIXTURE_PREFIX + "malformed-certificate.pem");
        Files.copy(dataLeafRotatedFixture, mountedByRole.get("cluster-data-leaf"),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        Files.copy(malformedFixture, mountedByRole.get("cluster-data-trust"),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    @Then("the next {int} independent due pages scan the control roles followed by the data roles, report the rotated leaf as valid and the malformed trust as one sanitized inspection failure, and leave every mounted byte unchanged")
    public void malformedTrustFailsClosed(int pageCount) throws Exception {
        assertThat(pageCount).isEqualTo(2);
        outcomes.add(runOneReconstructedProcess());
        outcomes.add(runOneReconstructedProcess());
        assertPage(outcomes.get(3), "cluster-control-leaf,cluster-control-trust",
                0, 0, true, "RECORD_LIMIT", false);
        ProcessOutcome dataPage = outcomes.get(4);
        assertPage(dataPage, "cluster-data-leaf,cluster-data-trust",
                1, 1, false, "NONE", false);
        assertThat(dataPage.page().findingCategories())
                .containsExactly(Map.entry("CERTIFICATE_INVALID", 1L));
        assertEveryRunReadOnly(outcomes.subList(3, 5));
    }

    @When("the operator replaces only that malformed trust with valid fixture {string} without signalling maintenance")
    public void restoreTrust(String resource) throws IOException {
        assertThat(resource).isEqualTo(FIXTURE_PREFIX + "data-trust-rotated.pem");
        Files.copy(dataTrustRotatedFixture, mountedByRole.get("cluster-data-trust"),
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
    }

    @Then("the final {int} independent due pages scan the control roles followed by the data roles, report all {int} configured roles valid, complete, and retain no cursor")
    public void finalPagesAreHealthy(int pageCount, int roles) throws Exception {
        assertThat(pageCount).isEqualTo(2);
        assertThat(roles).isEqualTo(4);
        outcomes.add(runOneReconstructedProcess());
        outcomes.add(runOneReconstructedProcess());
        assertPage(outcomes.get(5), "cluster-control-leaf,cluster-control-trust",
                0, 0, true, "RECORD_LIMIT", false);
        assertPage(outcomes.get(6), "cluster-data-leaf,cluster-data-trust",
                0, 0, false, "NONE", false);
        assertThat(outcomes.get(6).provider().currentCursor()).isEmpty();
        assertThat(Files.exists(cursorPath)).isFalse();
        assertEveryRunReadOnly(outcomes.subList(5, 7));
    }

    @Then("the {int} pages cumulatively scan exactly {int} configured roles without reading or changing any private key, certificate, trust, listener, or cluster identity authority")
    public void cumulativeReadOnlyEvidence(int pages, int scans) {
        assertThat(outcomes).hasSize(pages);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().scanned()).sum())
                .isEqualTo(scans);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().blocked()).sum())
                .isEqualTo(3);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().failed()).sum())
                .isEqualTo(1);
        assertThat(outcomes.stream().mapToLong(outcome -> outcome.page().inspectedBytes()).sum())
                .isEqualTo(8400L);
        assertEveryRunReadOnly(outcomes);
        assertThat(Files.exists(clusterProperties.getTls().getControl().getPrivateKey())).isFalse();
        assertThat(Files.exists(clusterProperties.getTls().getData().getPrivateKey())).isFalse();
    }

    @Then("no page reads or retains more than {int} canonical role entries, {long} certificate bytes, or one certificate file at a time including its continuation lookahead")
    public void pageBounds(int maximumEntries, long maximumBytes) {
        List<Long> catalogReads = outcomes.stream()
                .map(outcome -> outcome.page().catalogEntriesRead()).toList();
        List<Long> inspectedBytes = outcomes.stream()
                .map(outcome -> outcome.page().inspectedBytes()).toList();
        assertThat(catalogReads)
                .containsExactly(3L, 3L, 2L, 3L, 2L, 3L, 2L)
                .allSatisfy(entries -> assertThat(entries)
                        .isLessThanOrEqualTo((long) maximumEntries));
        assertThat(inspectedBytes)
                .allSatisfy(bytes -> assertThat(bytes)
                        .isLessThanOrEqualTo(maximumBytes));
        assertThat(outcomes.stream()
                .map(outcome -> outcome.page().maximumRetainedCertificateFiles()).toList())
                .containsOnly(1);
    }

    @Then("task status exposes only provider availability, cursor presence, aggregate counters, byte counts, and sanitized outcomes without role, path, subject, issuer, serial, SAN, fingerprint, certificate bytes, private-key identity, credential, or secret")
    public void statusIsSanitized() {
        List<String> expectedOutcomes = List.of(
                "INCOMPLETE", "INCOMPLETE", "COMPLETED_WITH_FINDINGS",
                "INCOMPLETE", "COMPLETED_WITH_FAILURES", "INCOMPLETE", "COMPLETED");
        List<Long> expectedBlocked = List.of(0L, 0L, 2L, 0L, 1L, 0L, 0L);
        List<Long> expectedFailed = List.of(0L, 0L, 0L, 0L, 1L, 0L, 0L);
        for (int index = 0; index < outcomes.size(); index++) {
            ProcessOutcome outcome = outcomes.get(index);
            Map<String, Object> task = taskStatus(outcome.status());
            assertThat(task)
                    .containsEntry("providerAvailability", "available")
                    .containsEntry("cursorSupported", true)
                    .containsEntry("cursorPresent", index == 0 || index == 1 || index == 3 || index == 5)
                    .containsEntry("backlogEstimate", "not-estimated")
                    .containsEntry("executionState", "observed")
                    .containsEntry("outcome", expectedOutcomes.get(index))
                    .containsEntry("scanned", 2L)
                    .containsEntry("blocked", expectedBlocked.get(index))
                    .containsEntry("failed", expectedFailed.get(index))
                    .containsEntry("inspectedBytes", outcome.page().inspectedBytes())
                    .containsEntry("incomplete", index == 0 || index == 1 || index == 3 || index == 5)
                    .containsEntry("lastFailureCategory", index == 4
                            ? "CertificateHealthInspectionFailure" : "NONE")
                    .containsEntry("exhaustedBudget", index == 0 || index == 1 || index == 3 || index == 5
                            ? "RECORD_LIMIT" : "NONE");
            String rendered = task.toString();
            assertThat(rendered)
                    .doesNotContain("cluster-control-leaf", "cluster-control-trust",
                            "cluster-data-leaf", "cluster-data-trust")
                    .doesNotContain(mountedRoot.toString(), runtimeRoot.toString())
                    .doesNotContain("Magrathea Test Fixtures", ".pem", "private-key",
                            "serial", "subject", "issuer", "fingerprint");
        }
    }

    @Then("the provider owns no timer, scheduler, thread, subscription, listener, retry, rotation, reload, trust mutation, request callback, or automatic readiness transition")
    public void providerArchitecture() throws IOException {
        assertThat(liveThreadNames())
                .noneMatch(name -> name.startsWith("certificate-health-"));
        Path root = Path.of(System.getProperty(
                "maven.multiModuleProjectDirectory", "..")).toAbsolutePath().normalize();
        String providerSource = Files.readString(root.resolve(
                "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemCertificateHealthTask.java"));
        String catalogSource = Files.readString(root.resolve(
                "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/ClusterCertificateHealthCatalog.java"));
        assertThat(providerSource)
                .doesNotContain("Schedulers.", ".subscribe(", "Mono.delay", "Flux.interval",
                        "scheduleAtFixedRate", "scheduleWithFixedDelay", "@Scheduled", "retryWhen",
                        "privateKey", "PrivateKey", "KeyStore");
        assertThat(catalogSource)
                .doesNotContain("getPrivateKey", "privateKey", "PrivateKey", "KeyStore");
    }

    private ProcessOutcome runOneReconstructedProcess() throws Exception {
        if (coordinator != null) {
            coordinator.close();
        }
        List<FileSystemCertificateHealthTask.CertificateBinding> bindings =
                ClusterCertificateHealthCatalog.bindings(clusterProperties);
        Map<Path, byte[]> before = snapshotConfiguredPublicFiles(bindings);
        FileSystemCertificateHealthTask provider = new FileSystemCertificateHealthTask(
                bindings, runtimeRoot, healthProperties.getCertificateExpiryWarning(), clock);
        SystemHealthTask task = new CertificateHealthSystemTask(provider);
        coordinator = new SystemHealthMaintenanceCoordinator(
                healthProperties, List.of(task), "certificate-health-proof");
        awaitStartWindow();
        coordinator.start();
        await(() -> cycleCount("cyclesCompleted") == 1, Duration.ofSeconds(3));
        Map<String, Object> status = coordinator.status();
        FileSystemCertificateHealthTask.CertificateHealthPage page =
                provider.lastPage().orElseThrow();
        coordinator.stop();
        await(SystemHealthCertificateSteps::noCoordinatorThreads, Duration.ofSeconds(5));
        Map<Path, byte[]> after = snapshotConfiguredPublicFiles(bindings);
        return new ProcessOutcome(provider, page, status, before, after);
    }

    private void assertPage(ProcessOutcome outcome, String commaSeparatedRoles,
                            long blocked, long failed, boolean incomplete,
                            String stopReason, boolean cursorInvalidated) {
        assertThat(outcome.page().inspectedRoleIds())
                .containsExactly(commaSeparatedRoles.split(","));
        assertThat(outcome.page().scanned()).isEqualTo(2);
        assertThat(outcome.page().blocked()).isEqualTo(blocked);
        assertThat(outcome.page().failed()).isEqualTo(failed);
        assertThat(outcome.page().incomplete()).isEqualTo(incomplete);
        assertThat(outcome.page().stopReason()).isEqualTo(stopReason);
        assertThat(outcome.page().cursorInvalidated()).isEqualTo(cursorInvalidated);
    }

    private void assertOpaqueCursor() throws IOException {
        assertThat(Files.isRegularFile(cursorPath)).isTrue();
        String cursor = Files.readString(cursorPath);
        assertThat(cursor).isNotBlank()
                .doesNotContain("cluster-control", "cluster-data", mountedRoot.toString(),
                        runtimeRoot.toString(), ".pem", "Magrathea Test Fixtures");
    }

    private static void assertEveryRunReadOnly(List<ProcessOutcome> selected) {
        for (ProcessOutcome outcome : selected) {
            assertThat(outcome.after().keySet()).containsExactlyInAnyOrderElementsOf(outcome.before().keySet());
            for (Map.Entry<Path, byte[]> entry : outcome.before().entrySet()) {
                assertThat(outcome.after().get(entry.getKey()))
                        .as("configured public certificate bytes at %s", entry.getKey().getFileName())
                        .containsExactly(entry.getValue());
            }
        }
    }

    private static Map<Path, byte[]> snapshotConfiguredPublicFiles(
            List<FileSystemCertificateHealthTask.CertificateBinding> bindings) throws IOException {
        Map<Path, byte[]> snapshot = new LinkedHashMap<>();
        for (FileSystemCertificateHealthTask.CertificateBinding binding : bindings) {
            snapshot.put(binding.certificatePath(), Files.readAllBytes(binding.certificatePath()));
        }
        return snapshot;
    }

    private Path materializePublicFixture(String fileName) throws IOException {
        Path target = mountedRoot.resolve("fixture-" + fileName);
        Files.write(target, resourceBytes(FIXTURE_PREFIX + fileName));
        return target;
    }

    private static byte[] resourceBytes(String resource) throws IOException {
        try (InputStream input = Thread.currentThread().getContextClassLoader()
                .getResourceAsStream(resource)) {
            if (input == null) {
                throw new IOException("missing public certificate fixture " + resource);
            }
            return input.readAllBytes();
        }
    }

    private static X509Certificate parseCertificate(Path path) throws Exception {
        try (InputStream input = Files.newInputStream(path)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509")
                    .generateCertificate(input);
        }
    }

    private static void assertValidityInterval(X509Certificate certificate, String interval) {
        assertThat(interval).startsWith("[").endsWith(")");
        String[] endpoints = interval.substring(1, interval.length() - 1).split(",", -1);
        assertThat(certificate.getNotBefore().toInstant()).isEqualTo(Instant.parse(endpoints[0]));
        assertThat(certificate.getNotAfter().toInstant()).isEqualTo(Instant.parse(endpoints[1]));
    }

    private String classification(X509Certificate certificate) {
        Instant notBefore = certificate.getNotBefore().toInstant();
        Instant notAfter = certificate.getNotAfter().toInstant();
        if (OBSERVATION_TIME.isBefore(notBefore)) {
            return "not-yet-valid";
        }
        if (!OBSERVATION_TIME.isBefore(notAfter)) {
            return "expired";
        }
        if (!notAfter.isAfter(OBSERVATION_TIME.plus(warningHorizon))) {
            return "expiring";
        }
        return "valid";
    }

    private long cycleCount(String field) {
        return ((Number) coordinator.status().get(field)).longValue();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> taskStatus(Map<String, Object> status) {
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks")).get(TASK_ID);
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
        assertThat(System.currentTimeMillis() % 1000L).isLessThanOrEqualTo(150L);
    }

    private static Set<String> liveThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .collect(Collectors.toSet());
    }

    private static boolean noCoordinatorThreads() {
        return liveThreadNames().stream().noneMatch(name ->
                name.startsWith("system-health-calendar-certificate-health-proof-")
                        || name.startsWith("system-health-worker-certificate-health-proof-"));
    }

    private record ProcessOutcome(
            FileSystemCertificateHealthTask provider,
            FileSystemCertificateHealthTask.CertificateHealthPage page,
            Map<String, Object> status,
            Map<Path, byte[]> before,
            Map<Path, byte[]> after) {
        ProcessOutcome {
            before = copyBytes(before);
            after = copyBytes(after);
        }

        private static Map<Path, byte[]> copyBytes(Map<Path, byte[]> source) {
            Map<Path, byte[]> copy = new LinkedHashMap<>();
            source.forEach((path, bytes) -> copy.put(path, Arrays.copyOf(bytes, bytes.length)));
            return Map.copyOf(copy);
        }
    }
}
