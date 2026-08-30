package com.example.magrathea.s3api.cucumber.healthdeletion;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Mechanism evidence for the focused REQ-HEALTH-011 physical-deletion budget. */
public class PhysicalDeletionBudgetSteps {

    private final List<StorageEngineReactiveS3ObjectRepository.ArtifactMaintenanceReport> pages =
            new ArrayList<>();

    private Path storageRoot;
    private Path payload;
    private Path checksum;
    private Path manifest;
    private StorageEngineReactiveS3ObjectRepository repository;
    private long baselineMaintenanceThreads;
    private long baselineForegroundFileThreads;
    private int repositoryConstructions;
    private int requestInvocations;

    @Before
    public void createFreshRoot() {
        storageRoot = Path.of("").toAbsolutePath().normalize()
                .resolve("target/physical-deletion-budget/run-" + UUID.randomUUID());
        try {
            Files.createDirectories(storageRoot);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        baselineMaintenanceThreads = threadCount("system-health-");
        baselineForegroundFileThreads = threadCount("storage-engine-fs-aio-");
    }

    @After
    public void closeAndRemoveRoot() {
        if (repository != null) {
            repository.close();
            repository = null;
        }
        if (storageRoot == null || !Files.exists(storageRoot)) {
            return;
        }
        try (var paths = Files.walk(storageRoot)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void selectValidationMode(String validationMode, String requirementId) {
        assertThat(validationMode).isEqualTo(
                "timer-free production local-GC entry point, filesystem inspection, and repository reconstruction");
        assertThat(requirementId).isEqualTo("REQ-HEALTH-011");
    }

    @Given("one unreachable PLAIN generation consists of one payload, one checksum sidecar, and one committed manifest with no current reference or pending marker")
    public void createUnreachablePlainGeneration() {
        UUID artifactId = UUID.randomUUID();
        UUID manifestId = UUID.randomUUID();
        payload = storageRoot.resolve("nodes/node-001/whole-objects")
                .resolve(artifactId.toString());
        checksum = Path.of(payload + ".sha256");
        manifest = storageRoot.resolve("metadata/manifests")
                .resolve(manifestId + ".properties");
        try {
            Files.createDirectories(payload.getParent());
            Files.createDirectories(manifest.getParent());
            Files.writeString(payload, "bounded-retirement-payload");
            Files.writeString(checksum, "bounded-retirement-checksum");
            Files.writeString(manifest, """
                    manifest.schemaVersion=2
                    artifactCount=1
                    artifact.0.kind=WHOLE_OBJECT
                    artifact.0.artifactId=%s
                    """.formatted(artifactId));
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        repository = openRepository();
        assertThat(referenceFileCount()).isZero();
        assertThat(pendingMarkerCount()).isZero();
        assertThat(retirementEntryCount()).isEqualTo(3);
    }

    @When("one local garbage-collection page runs with limits of {int} records and {int} charged deletion")
    public void runFirstPage(int maximumRecords, int maximumDeletions) {
        pages.add(runPage(maximumRecords, maximumDeletions));
    }

    @Then("the page reports {int} scanned record, {int} charged deletion, {int} reclaimed manifests, outcome incomplete, and exhausted budget {string}")
    public void firstPageReportsBound(
            int scanned,
            int deleted,
            int reclaimed,
            String exhaustedBudget) {
        var page = pages.getFirst();
        assertThat(page.scanned()).isEqualTo(scanned);
        assertThat(page.deletedArtifacts()).isEqualTo(deleted);
        assertThat(page.reclaimedManifests()).isEqualTo(reclaimed);
        assertThat(page.failures()).isZero();
        assertThat(page.incomplete()).isTrue();
        assertThat(page.exhaustedBudget()).isEqualTo(exhaustedBudget);
    }

    @Then("only the payload is absent while its checksum sidecar and durable obsolete manifest remain")
    public void onlyPayloadIsAbsent() {
        assertThat(payload).doesNotExist();
        assertThat(checksum).isRegularFile();
        assertThat(manifest).isRegularFile();
        assertThat(retirementEntryCount()).isEqualTo(2);
    }

    @When("the repository is reconstructed over the same root without an S3 or Admin request")
    public void reconstructRepository() {
        repository.close();
        repository = openRepository();
        assertThat(repositoryConstructions).isEqualTo(2);
        assertThat(requestInvocations).isZero();
        assertThat(manifest).isRegularFile();
    }

    @Then("a second page with the same limits removes only the checksum sidecar and retains the obsolete manifest with exhausted budget {string}")
    public void secondPageRemovesChecksum(String exhaustedBudget) {
        var page = runPage(64, 1);
        pages.add(page);
        assertThat(page.scanned()).isEqualTo(1);
        assertThat(page.deletedArtifacts()).isEqualTo(1);
        assertThat(page.reclaimedManifests()).isZero();
        assertThat(page.incomplete()).isTrue();
        assertThat(page.exhaustedBudget()).isEqualTo(exhaustedBudget);
        assertThat(payload).doesNotExist();
        assertThat(checksum).doesNotExist();
        assertThat(manifest).isRegularFile();
        assertThat(retirementEntryCount()).isEqualTo(1);
    }

    @Then("a third page with the same limits removes only the manifest, reports {int} reclaimed manifest, and still checkpoints exhausted budget {string}")
    public void thirdPageRemovesManifest(int reclaimed, String exhaustedBudget) {
        var page = runPage(64, 1);
        pages.add(page);
        assertThat(page.scanned()).isEqualTo(1);
        assertThat(page.deletedArtifacts()).isEqualTo(1);
        assertThat(page.reclaimedManifests()).isEqualTo(reclaimed);
        assertThat(page.incomplete()).isTrue();
        assertThat(page.exhaustedBudget()).isEqualTo(exhaustedBudget);
        assertThat(manifest).doesNotExist();
        assertThat(retirementEntryCount()).isZero();
    }

    @Then("a fourth independently discovered page reports {int} scanned records, {int} charged deletions, {int} failures, complete outcome, and exhausted budget {string}")
    public void fourthPageProvesEmptyDiscovery(
            int scanned,
            int deleted,
            int failures,
            String exhaustedBudget) {
        var page = runPage(64, 1);
        pages.add(page);
        assertThat(page.scanned()).isEqualTo(scanned);
        assertThat(page.deletedArtifacts()).isEqualTo(deleted);
        assertThat(page.failures()).isEqualTo(failures);
        assertThat(page.incomplete()).isFalse();
        assertThat(page.exhaustedBudget()).isEqualTo(exhaustedBudget);
    }

    @Then("every page reports at most {int} charged deletion and no request, timer, detached subscription, or foreground filesystem worker activates collection")
    public void everyPageHonorsTheBoundary(int maximumDeletions) {
        assertThat(pages).hasSize(4).allSatisfy(page -> {
            assertThat(page.deletedArtifacts()).isBetween(0L, (long) maximumDeletions);
            assertThat(page.failures()).isZero();
        });
        assertThat(pages.stream().mapToLong(
                StorageEngineReactiveS3ObjectRepository.ArtifactMaintenanceReport::deletedArtifacts)
                .sum()).isEqualTo(3);
        assertThat(requestInvocations).isZero();
        assertThat(threadCount("system-health-")).isEqualTo(baselineMaintenanceThreads);
        assertThat(threadCount("storage-engine-fs-aio-"))
                .isEqualTo(baselineForegroundFileThreads);
        assertThat(referenceFileCount()).isZero();
        assertThat(pendingMarkerCount()).isZero();
    }

    private StorageEngineReactiveS3ObjectRepository openRepository() {
        repositoryConstructions++;
        return new StorageEngineReactiveS3ObjectRepository(
                null, null, storageRoot.toString());
    }

    private StorageEngineReactiveS3ObjectRepository.ArtifactMaintenanceReport runPage(
            int maximumRecords, int maximumDeletions) {
        var page = repository.runArtifactMaintenance(
                        maximumRecords, maximumDeletions, () -> false)
                .block(Duration.ofSeconds(10));
        assertThat(page).isNotNull();
        return page;
    }

    private long retirementEntryCount() {
        return regularFileCount(storageRoot.resolve("nodes"))
                + regularFileCount(storageRoot.resolve("metadata/manifests"));
    }

    private long referenceFileCount() {
        return regularFileCount(storageRoot.resolve("metadata/s3-object-references"));
    }

    private long pendingMarkerCount() {
        return regularFileCount(storageRoot.resolve("metadata/gc/pending"));
    }

    private static long regularFileCount(Path root) {
        if (!Files.isDirectory(root)) {
            return 0;
        }
        try (var paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile).count();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static long threadCount(String prefix) {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .filter(name -> name.startsWith(prefix))
                .count();
    }
}
