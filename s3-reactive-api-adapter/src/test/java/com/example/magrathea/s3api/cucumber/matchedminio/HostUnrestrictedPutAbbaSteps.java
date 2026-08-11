package com.example.magrathea.s3api.cucumber.matchedminio;

import io.cucumber.java.en.And;
import io.cucumber.java.en.But;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class HostUnrestrictedPutAbbaSteps {
    private HostUnrestrictedPutAbbaValidation.Result result;

    private HostUnrestrictedPutAbbaValidation.Result result() throws Exception {
        if (result == null) {
            result = HostUnrestrictedPutAbbaValidation.result();
        }
        return result;
    }

    @Given("the exact Magrathea candidate and pinned MinIO run sequentially alone from clean roots on the same authorized host and filesystem")
    public void exactCandidateAndPinnedMinio() throws Exception {
        assertTrue(result().sourceRevision().matches("[0-9a-f]{40}"));
        assertEquals(MatchedMinioComparisonValidation.MINIO_DIGEST, result().minioDigest());
        assertEquals(result().sourceRevision(), result().magratheaFirst().sourceRevision());
        assertEquals(result().sourceRevision(), result().minioFirst().sourceRevision());
    }

    @And("neither product has a CPU, memory, swap, PID, heap, garbage-collector, or JVM active-processor limit while host interference is sampled")
    public void naturalResourceEnvelope() throws Exception {
        assertTrue(result().limitsAbsent());
        for (var pair : List.of(result().magratheaFirst(), result().minioFirst())) {
            for (var product : List.of(pair.magrathea(), pair.minio())) {
                assertEquals(0L, product.resources().nanoCpus());
                assertEquals(0L, product.resources().memoryLimitBytes());
                assertEquals(0L, product.resources().pidsLimit());
            }
            String packet = Files.readString(pair.resultDirectory().resolve("result.json"));
            assertTrue(packet.contains("\"llamaServerObservedSamples\" : 0"));
            assertTrue(Files.isRegularFile(pair.resultDirectory()
                .resolve("host-interference.tsv")));
        }
    }

    @And("Magrathea calendar maintenance is disabled during timing without changing foreground PutObject durability")
    public void maintenanceOutsideTiming() throws Exception {
        for (var pair : List.of(result().magratheaFirst(), result().minioFirst())) {
            assertFalse(pair.magratheaRetirementEnabled());
            assertTrue((long) pair.magrathea().representation()
                .get("convergenceMillisAfterMeasuredPhases") >= 0);
            assertEquals(pair.magrathea().logicalCleanup().createdObjects(),
                pair.magrathea().logicalCleanup().successfulDeletes());
        }
    }

    @When("the same signed client executes products in Magrathea, MinIO, MinIO, Magrathea order")
    public void counterbalancedOrder() throws Exception {
        assertEquals(List.of("MAGRATHEA", "MINIO", "MINIO", "MAGRATHEA"),
            result().productOrder());
    }

    @And("each product execution uses a {int} second warm-up followed by three {int} second unique-key one-MiB PUT repetitions at concurrency 1, 4, 8, and 16")
    public void exactPutCurve(int warmupSeconds, int phaseSeconds) throws Exception {
        assertEquals(MatchedS3Curve.WARMUP_SECONDS, warmupSeconds);
        assertEquals(MatchedS3Curve.PHASE_SECONDS, phaseSeconds);
        for (var pair : List.of(result().magratheaFirst(), result().minioFirst())) {
            for (var product : List.of(pair.magrathea(), pair.minio())) {
                assertEquals(12, product.curve().phases().size());
                assertEquals(12, product.phaseResources().size());
                assertTrue(product.curve().phases().stream().allMatch(phase ->
                    phase.operation() == MatchedS3Curve.Operation.PUT));
            }
        }
    }

    @Then("every phase remains byte-exact with zero unexpected response, timeout, admission rejection, corruption, OOM, or restart")
    public void everyPhaseIsHealthy() throws Exception {
        for (var pair : List.of(result().magratheaFirst(), result().minioFirst())) {
            for (var product : List.of(pair.magrathea(), pair.minio())) {
                assertFalse(product.resources().oomKilled());
                assertEquals(0, product.resources().restartCount());
                for (var phase : product.curve().phases()) {
                    assertTrue(phase.successfulOperations() > 0, phase.phaseId());
                    assertEquals(0, phase.unexpectedResponses(), phase.phaseId());
                    assertEquals(0, phase.timeouts(), phase.phaseId());
                    assertEquals(0, phase.admissionRejections(), phase.phaseId());
                    assertEquals(0, phase.corruptions(), phase.phaseId());
                    assertTrue(phase.failures().isEmpty(), phase.phaseId());
                }
            }
        }
    }

    @And("Magrathea leads all six matched repetition ratios at each concurrency, giving a one-sided exact sign probability no greater than 0.015625 per concurrency")
    public void predeclaredThroughputCriterion() throws Exception {
        assertTrue(result().throughputSuperiority(),
            () -> "predeclared verdicts: " + result.verdicts());
        assertEquals(4, result().verdicts().size());
        result().verdicts().forEach(verdict -> {
            assertEquals(6, verdict.observationCount());
            assertEquals(6, verdict.wins(), "concurrency " + verdict.concurrency());
            assertTrue(verdict.oneSidedExactSignProbability() <= 0.015625,
                "concurrency " + verdict.concurrency());
            assertTrue(verdict.passesPredeclaredCriterion(),
                "concurrency " + verdict.concurrency());
        });
    }

    @And("phase and concurrency reports include throughput, p50, p95, p99, maximum latency, CPU, RSS, operating-system tasks, block I\\/O, and CPU per successful PUT")
    public void completePhaseEvidence() throws Exception {
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"));
        for (String field : List.of(
                "operationsPerSecond", "p50Millis", "p95Millis", "p99Millis",
                "maximumMillis", "cpuUsageMicros", "cpuMicrosPerSuccessfulPut",
                "memoryBytesAfter", "maximumOperatingSystemTasks", "blockReadBytes",
                "blockWriteBytes", "blockReadOperations", "blockWriteOperations")) {
            assertTrue(evidence.contains("\"" + field + "\""), field);
        }
    }

    @And("resource observations remain separate from the throughput criterion and make no resource-efficiency, lower-footprint, saturation, Rust-parity, or production-sizing claim")
    public void resourceClaimsRemainBounded() throws Exception {
        assertTrue(result().disclaimer().contains("not a universal"));
        assertTrue(result().disclaimer().contains("resource-efficiency"));
        assertTrue(result().disclaimer().contains("production-sizing"));
    }

    @And("signed cleanup runs only after timing, Magrathea bounded production maintenance reaches exact physical convergence, and both disposable roots are removed")
    public void cleanupAndPhysicalConvergence() throws Exception {
        assertTrue(result().cleanupComplete());
        for (var pair : List.of(result().magratheaFirst(), result().minioFirst())) {
            for (var product : List.of(pair.magrathea(), pair.minio())) {
                assertTrue(product.logicalCleanup().requested());
                assertEquals(product.logicalCleanup().createdObjects(),
                    product.logicalCleanup().successfulDeletes());
                assertEquals(0L, product.logicalCleanup().failures());
                assertEquals(0L,
                    product.logicalCleanup().authoritativeObjectsAfterCleanup());
            }
        }
    }

    @And("checksummed evidence records the exact revisions, pinned image digest, product order, host-interference samples, all phase observations, the predeclared verdict, and cleanup")
    public void checksummedEvidence() throws Exception {
        var directory = result().resultDirectory();
        assertTrue(Files.isRegularFile(directory.resolve("result.json")));
        assertTrue(Files.isRegularFile(directory.resolve("summary.md")));
        assertTrue(Files.isRegularFile(directory.resolve("evidence.sha256")));
        String evidence = Files.readString(directory.resolve("result.json"));
        assertTrue(evidence.contains(result().sourceRevision()));
        assertTrue(evidence.contains(result().minioDigest()));
        assertTrue(evidence.contains("throughputSuperiorityForDeclaredWorkload"));
        assertTrue(evidence.contains("host-interference.tsv"));
        assertFalse(evidence.contains("Authorization:"));
    }

    @But("superiority is limited to this signed one-MiB PUT-only workload and is not a universal product-performance claim")
    public void workloadSpecificDisclaimer() throws Exception {
        assertEquals(HostUnrestrictedPutAbbaValidation.DISCLAIMER, result().disclaimer());
        assertTrue(Files.readString(result().resultDirectory().resolve("summary.md"))
            .contains(result().disclaimer()));
    }
}
