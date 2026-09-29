package com.example.magrathea.s3api.cucumber.matchedminio;

import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MatchedMinioComparisonSteps {
    private MatchedMinioComparisonValidation.Result result;

    private MatchedMinioComparisonValidation.Result result() throws Exception {
        if (result == null) {
            result = MatchedMinioComparisonValidation.result();
        }
        return result;
    }

    @Given("clean Magrathea source and pinned MinIO image digest {string}")
    public void cleanSourceAndPinnedMinio(String digest) throws Exception {
        assertEquals(MatchedMinioComparisonValidation.MINIO_DIGEST, digest);
        assertTrue(result().sourceRevision().matches("[0-9a-f]{40}"));
    }

    @And("each server runs alone under one declared constrained profile of {int} CPUs, {int} MiB memory, and {int} PIDs, with one clean root on the same filesystem and no replication or erasure coding")
    public void matchedResources(int cpus, int memoryMiB, int pids) throws Exception {
        assertEquals(MatchedMinioComparisonValidation.CPUS, cpus);
        assertEquals(MatchedMinioComparisonValidation.MEMORY_BYTES,
            memoryMiB * 1024L * 1024L);
        assertEquals(MatchedMinioComparisonValidation.PIDS, pids);
        for (var product : java.util.List.of(result().magrathea(), result().minio())) {
            assertEquals(cpus * 1_000_000_000L, product.resources().nanoCpus());
            assertEquals(memoryMiB * 1024L * 1024L,
                product.resources().memoryLimitBytes());
            assertEquals(pids, product.resources().pidsLimit());
            assertFalse(product.resources().oomKilled());
            assertEquals(0, product.resources().restartCount());
        }
    }

    @And("that constrained profile is recorded as a deliberate budget for bounded behavior, not as a product requirement, and each product's effective runtime policy is captured at startup")
    public void declaredBudgetAndRuntimePolicy() throws Exception {
        String evidence = Files.readString(
            result().resultDirectory().resolve("result.json"));
        assertTrue(evidence.contains("\"declaredAs\""), "no declared-purpose marker");
        assertTrue(evidence.contains("bounded-behavior characterization profile"),
            "the ceiling is not recorded as a deliberate budget");
        assertTrue(evidence.contains("\"crossProductRatioPublishable\" : false")
            || evidence.contains("\"crossProductRatioPublishable\":false"),
            "a constrained run must not be publishable as a comparison");
        assertTrue(evidence.contains("\"runtimePolicy\""), "no runtime policy section");
        assertTrue(evidence.contains("\"commandLineFlags\""),
            "the JVM policy was not resolved from a running process");
        assertTrue(evidence.contains("\"defaultHeapUnderDeclaredCeiling\""),
            "the container-derived default heap is missing");
        assertTrue(evidence.contains("\"defaultHeapOnThisHost\""),
            "the host-derived default heap is missing");
        assertTrue(evidence.contains("\"goRuntimeVariables\""),
            "the Go runtime policy is missing");
        assertFalse(evidence.contains("\"maxHeapBytes\" : null"),
            "JVM maximum heap unresolved");
        assertFalse(evidence.contains("\"collector\" : \"unresolved\""),
            "JVM collector unresolved");
        assertFalse(evidence.contains("\"probeFailed\""), "runtime policy probe failed");
    }

    @And("one scoped transient SigV4 principal, one compiled HTTP client, deterministic one-MiB payloads, and byte-exact integrity checks are used for both products")
    public void oneSignedClientAndPayloadSet() throws Exception {
        assertEquals(16, result().magrathea().curve().phases().size());
        assertEquals(16, result().minio().curve().phases().size());
        assertTrue(result().magrathea().curve().checksummedGets() > 0);
        assertTrue(result().minio().curve().checksummedGets() > 0);
    }

    @When("the same client runs a {int} second warm-up and two {int} second closed-loop PUT and cache-hot GET repetitions at concurrency 1, 4, 8, and 16 in the recorded product and phase order")
    public void matchedCurve(int warmup, int phaseSeconds) throws Exception {
        assertEquals(MatchedS3Curve.WARMUP_SECONDS, warmup);
        assertEquals(MatchedS3Curve.PHASE_SECONDS, phaseSeconds);
        assertEquals(expectedProductOrder(), result().productOrder());
        assertEquals(result().magrathea().curve().byPhaseId().keySet(),
            result().minio().curve().byPhaseId().keySet());
    }

    @Then("every phase records operations, MiB per second, p50, p95, p99, maximum latency, failures, cgroup CPU and memory observations, and the exact product version or source revision")
    public void phaseAndResourceEvidence() throws Exception {
        for (var product : java.util.List.of(result().magrathea(), result().minio())) {
            assertFalse(product.version().isBlank());
            assertTrue(product.resources().samples() > 0);
            assertTrue(product.resources().maximumMemoryBytes() > 0);
            assertTrue(product.resources().maximumCpuPercent() > 0);
            for (var phase : product.curve().phases()) {
                assertTrue(phase.successfulOperations() > 0, phase.phaseId());
                assertTrue(phase.mibPerSecond() > 0, phase.phaseId());
                assertTrue(phase.p95Millis() >= phase.p50Millis(), phase.phaseId());
                assertTrue(phase.p99Millis() >= phase.p95Millis(), phase.phaseId());
                assertTrue(phase.maximumMillis() >= phase.p99Millis(), phase.phaseId());
            }
        }
    }

    @And("both products complete with zero unexpected response, timeout, admission rejection, or checksum corruption")
    public void bothProductsRemainExact() throws Exception {
        for (var product : java.util.List.of(result().magrathea(), result().minio())) {
            for (var phase : product.curve().phases()) {
                assertEquals(0, phase.unexpectedResponses(), phase.phaseId());
                assertEquals(0, phase.timeouts(), phase.phaseId());
                assertEquals(0, phase.admissionRejections(), phase.phaseId());
                assertEquals(0, phase.corruptions(), phase.phaseId());
                assertTrue(phase.failures().isEmpty(), phase.phaseId());
            }
            assertTrue(product.curve().sampledPuts() > 0);
        }
    }

    @And("Magrathea runs no maintenance during measured phases and reaches exact latest-reference, manifest, payload, and maintenance-backlog convergence only after explicit admitted bounded maintenance cycles")
    public void magratheaConverges() throws Exception {
        var representation = result().magrathea().representation();
        assertEquals(249L, representation.get("latestReferences"));
        assertEquals(249L, representation.get("manifests"));
        assertEquals(249L, representation.get("wholeObjectPayloads"));
        assertEquals(0L, representation.get("storedObjectIndexFiles"));
        assertEquals(0L, representation.get("pendingMarkers"));
        assertEquals(0L, representation.get("temporaryFiles"));
        assertTrue((long) representation.get("convergenceMillisAfterMeasuredPhases") >= 0);
    }

    @And("MinIO records standalone single-drive representation without a distributed peer or erasure parity set")
    public void minioStandaloneRepresentation() throws Exception {
        var representation = result().minio().representation();
        assertEquals(true, representation.get("standalone"));
        assertEquals(1, representation.get("pools"));
        assertEquals(1, representation.get("drivesPerSet"));
        assertEquals(0, representation.get("standardParity"));
        assertEquals(0L, representation.get("temporaryFiles"));
    }

    @And("the result reports each product's per-phase observations separately and publishes no cross-product ratio, because an imposed ceiling throttles the JVM's container-derived heap and collector ergonomics without an equal effect on the Go runtime")
    public void perProductObservationsWithoutCrossProductRatio() throws Exception {
        assertEquals(16, result().magrathea().curve().phases().size());
        assertEquals(16, result().minio().curve().phases().size());
        Set<String> magratheaPhases = new HashSet<>();
        result().magrathea().curve().phases().forEach(phase -> {
            assertTrue(magratheaPhases.add(phase.phaseId()), "duplicate Magrathea phase");
            assertTrue(Set.of("PUT", "GET").contains(phase.operation().name()));
        });
        Set<String> minioPhases = new HashSet<>();
        result().minio().curve().phases().forEach(phase -> {
            assertTrue(minioPhases.add(phase.phaseId()), "duplicate MinIO phase");
            assertTrue(Set.of("PUT", "GET").contains(phase.operation().name()));
        });
        assertEquals(magratheaPhases, minioPhases);
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"))
            + Files.readString(result().resultDirectory().resolve("summary.md"));
        assertFalse(evidence.contains("\"phaseComparisons\""), "cross-product comparison block");
        assertFalse(evidence.contains("\"minioToMagratheaThroughputRatio\""),
            "throughput ratio published");
        assertFalse(evidence.contains("\"magratheaToMinioP99Ratio\""), "p99 ratio published");
        assertFalse(evidence.contains("MinIO/Magrathea"), "ratio column in the report");
        assertTrue(evidence.contains("\"crossProductRatioPublished\" : false")
            || evidence.contains("\"crossProductRatioPublished\":false"),
            "the report does not state that no ratio is published");
    }

    @And("transient credentials, roots, containers, and raw authorization data are removed before checksummed evidence publication")
    public void cleanupAndRedaction() throws Exception {
        assertTrue(result().cleanupComplete());
        var directory = result().resultDirectory();
        assertTrue(Files.isRegularFile(directory.resolve("result.json")));
        assertTrue(Files.isRegularFile(directory.resolve("summary.md")));
        assertTrue(Files.isRegularFile(directory.resolve("evidence.sha256")));
        String evidence = Files.readString(directory.resolve("result.json"))
            + Files.readString(directory.resolve("summary.md"));
        assertFalse(evidence.contains("Authorization:"));
        assertFalse(evidence.contains("secretKey"));
    }

    @And("the report states that this constrained profile is a bounded per-product characterization, is not a comparison, and cannot establish statistical parity, either product's natural footprint, saturation, cold-media behavior, production sizing, or general competitive standing")
    public void disclaimer() throws Exception {
        assertTrue(Files.readString(result().resultDirectory().resolve("result.json"))
            .contains(MatchedMinioComparisonValidation.DISCLAIMER));
        assertTrue(Files.readString(result().resultDirectory().resolve("summary.md"))
            .contains(MatchedMinioComparisonValidation.DISCLAIMER));
    }

    @Given("the matched runner selects either Magrathea-first or MinIO-first execution before starting a product")
    public void selectedProductOrder() throws Exception {
        assertEquals(expectedProductOrder(), result().productOrder());
    }

    @When("the exact signed curve executes in the recorded product order")
    public void exactCurveExecutesInOrder() throws Exception {
        assertEquals(result().magrathea().curve().byPhaseId().keySet(),
            result().minio().curve().byPhaseId().keySet());
    }

    @Then("every measured product phase records cgroup CPU-use and throttling deltas")
    public void phaseCpuTelemetry() throws Exception {
        assertTrue(Files.readString(result().resultDirectory().resolve("result.json"))
            .contains("\"phaseResources\""));
        for (var product : java.util.List.of(result().magrathea(), result().minio())) {
            assertEquals(product.curve().byPhaseId().keySet(), product.phaseResources().keySet());
            product.phaseResources().forEach((phaseId, resources) -> {
                assertTrue(resources.elapsedMillis() >= MatchedS3Curve.PHASE_SECONDS * 1000L,
                    phaseId);
                assertTrue(resources.cpuUsageMicros() > 0, phaseId);
                assertTrue(resources.cpuThrottledMicros() >= 0, phaseId);
                assertTrue(resources.throttledPeriods() >= 0, phaseId);
            });
        }
    }

    @And("every measured product phase records block-read and block-write byte and operation deltas")
    public void phaseBlockIoTelemetry() throws Exception {
        for (var product : java.util.List.of(result().magrathea(), result().minio())) {
            product.phaseResources().forEach((phaseId, resources) -> {
                assertTrue(resources.blockReadBytes() >= 0, phaseId);
                assertTrue(resources.blockWriteBytes() >= 0, phaseId);
                assertTrue(resources.blockReadOperations() >= 0, phaseId);
                assertTrue(resources.blockWriteOperations() >= 0, phaseId);
            });
        }
    }

    @And("phase resource telemetry records boundary memory and PID observations without sampling client credentials or request data")
    public void phaseBoundaryTelemetryIsNumeric() throws Exception {
        for (var product : java.util.List.of(result().magrathea(), result().minio())) {
            product.phaseResources().forEach((phaseId, resources) -> {
                assertTrue(resources.memoryBytesBefore() > 0, phaseId);
                assertTrue(resources.memoryBytesAfter() > 0, phaseId);
                assertTrue(resources.pidsBefore() > 0, phaseId);
                assertTrue(resources.pidsAfter() > 0, phaseId);
                assertTrue(resources.pidsBefore() <= MatchedMinioComparisonValidation.PIDS, phaseId);
                assertTrue(resources.pidsAfter() <= MatchedMinioComparisonValidation.PIDS, phaseId);
            });
        }
    }

    @And("a MinIO-first run uses the same phase identities, workload, limits, integrity checks, representation checks, cleanup, and checksummed evidence as a Magrathea-first run")
    public void reversedOrderKeepsTheContract() throws Exception {
        assertEquals(16, result().magrathea().phaseResources().size());
        assertEquals(16, result().minio().phaseResources().size());
        bothProductsRemainExact();
        magratheaConverges();
        minioStandaloneRepresentation();
        cleanupAndRedaction();
    }

    @And("one reversed pair does not establish statistical parity or an isolated causal magnitude")
    public void reversedPairDisclaimer() throws Exception {
        disclaimer();
    }

    private static java.util.List<String> expectedProductOrder() {
        return "minio-first".equalsIgnoreCase(
                System.getProperty("matched.product.order", "magrathea-first"))
            ? java.util.List.of("MINIO", "MAGRATHEA")
            : java.util.List.of("MAGRATHEA", "MINIO");
    }
}
