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
            assertTrue(packet.contains("\"foreignCpuActiveSamples\""),
                "the packet does not report how many interference samples named a foreign "
                    + "CPU-active process");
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
            assertEquals(6, verdict.validObservations());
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

    @Given("the host-unrestricted signed PUT comparison runs both products with no imposed CPU, memory, swap, PID, heap, collector, or active-processor limit")
    public void unrestrictedComparisonEnvelope() throws Exception {
        assertTrue(result().limitsAbsent(), "a ceiling was imposed");
        assertEquals("host-unrestricted comparison of record",
            result().runtimePolicy().get("declaredAs"));
        assertEquals(Boolean.TRUE, result().runtimePolicy().get("crossProductRatioPublishable"));
        for (String product : List.of("magrathea", "minio")) {
            java.util.Map<String, Object> policy = policy(product);
            assertEquals(List.of(), policy.getOrDefault("cgroupLimits", List.of()),
                product + " carries cgroup limits");
            assertEquals(List.of(), policy.getOrDefault("requestedOptions", List.of()),
                product + " carries JVM ceiling options");
        }
    }

    @When("the comparison records its environment identity")
    public void environmentIdentity() throws Exception {
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"));
        assertTrue(result().sourceRevision().matches("[0-9a-f]{40}"));
        assertEquals(List.of("MAGRATHEA", "MINIO", "MINIO", "MAGRATHEA"),
            result().productOrder());
        for (String field : List.of("\"sourceRevision\"", "\"minioDigest\"",
            "\"productOrder\"", "\"dockerVersion\"", "\"hostMemory\"",
            "\"MemTotal\"", "\"MemAvailable\"")) {
            assertTrue(evidence.contains(field), field);
        }
    }

    @Then("the evidence records the JVM's effective maximum heap, the collector actually selected, and the container-derived default heap for the host memory, resolved from the running process rather than assumed")
    public void jvmRuntimePolicyResolved() throws Exception {
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"));
        assertFalse(evidence.contains("\"probeFailed\""), "a JVM policy probe failed");
        assertFalse(evidence.contains("\"unresolved\""), "a JVM policy value was unresolved");
        assertFalse(evidence.contains("\"maxHeapBytes\" : null"), "maximum heap unresolved");
        assertTrue(evidence.contains("\"heapResolvedFromRunningProcess\" : true"),
            "the JVM policy was not read from a running process");
        java.util.Map<String, Object> policy = policy("magrathea");
        assertEquals(Boolean.TRUE, policy.get("heapResolvedFromRunningProcess"));
        assertTrue(policy.get("maxHeapBytes") instanceof Number, "effective maximum heap");
        assertTrue(((Number) policy.get("maxHeapBytes")).longValue() > 0,
            "effective maximum heap is not positive");
        assertTrue(String.valueOf(policy.get("collector")).startsWith("Use"),
            "collector actually selected");
        assertTrue(policy.get("defaultHeapOnThisHost") instanceof Number,
            "host-derived default heap unresolved");
        assertTrue(policy.get("defaultHeapUnderDeclaredCeiling") instanceof Number,
            "ceiling-derived default heap unresolved");
    }

    @And("the evidence records the Go runtime's effective memory-target and garbage-collection percentage settings, including defaults, as the counterpart of a heap ceiling")
    public void goRuntimePolicyResolved() throws Exception {
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"));
        assertTrue(evidence.contains("\"goRuntimeVariables\""), "no Go runtime policy section");
        assertFalse(evidence.contains("\"goRuntimeVariables\" : null"), "Go policy unresolved");
        assertTrue(evidence.contains("\"credentialVariablesExcluded\" : true"),
            "credential variables must be excluded from the recorded environment");
        java.util.Map<String, Object> variables =
            (java.util.Map<String, Object>) policy("minio").get("goRuntimeVariables");
        assertTrue(variables != null, "Go runtime variables missing");
        for (String name : List.of("GOMEMLIMIT", "GOGC", "GOMAXPROCS")) {
            assertTrue(variables.containsKey(name), name);
            String recorded = String.valueOf(variables.get(name));
            assertTrue(recorded.startsWith("unset -> ") || recorded.matches("[-\\doff]+"),
                name + " recorded without a value or its default: " + recorded);
        }
    }

    @And("the absence of an imposed ceiling is recorded together with the runtime values it produced, so neither an implicit multi-gibibyte heap nor an implicit low heap remains unexplained")
    public void absentCeilingRecordedWithItsValues() throws Exception {
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"));
        assertTrue(evidence.contains("\"recordedWithRuntimeValuesProduced\" : true"),
            "the absent ceiling is not tied to the values it produced");
        assertTrue(evidence.contains("\"heapLimit\" : 0"), "the absent ceiling is not recorded");
        java.util.Map<String, Object> policy = policy("magrathea");
        Object effective = policy.get("maxHeapBytes");
        Object hostDerived = policy.get("defaultHeapOnThisHost");
        assertTrue(effective instanceof Number, "effective maximum heap unresolved");
        assertTrue(java.util.Objects.equals(effective, hostDerived),
            () -> "without an explicit -Xmx the effective heap must equal the host-derived "
                + "default, effective=" + effective + " default=" + hostDerived);
        java.util.Map<?, ?> hostMemory = (java.util.Map<?, ?>)
            result().runtimePolicy().get("hostMemory");
        assertTrue(hostMemory != null && hostMemory.get("MemTotal") instanceof Number,
            "host memory total unresolved");
        long memTotal = ((Number) hostMemory.get("MemTotal")).longValue();
        assertTrue(memTotal > 0, "host memory total is not positive");
        assertTrue(((Number) effective).longValue() <= memTotal,
            "an effective heap larger than host memory is not explained");
    }

    private java.util.Map<String, Object> policy(String product) throws Exception {
        return (java.util.Map<String, Object>) result().runtimePolicy().get(product);
    }
    @And("every interference sample taken during timing names each CPU-active userland process that "
        + "is not the product under test, its client, or the harness")
    public void interferenceSamplesNameForeignProcesses() throws Exception {
        for (var packet : List.of(result().magratheaFirstPacket(), result().minioFirstPacket())) {
            String text = Files.readString(packet.resolve("result.json"));
            int samples = count(text, "\"epochMillis\" :");
            assertTrue(samples > 0, "no interference sample was recorded during timing");
            assertEquals(samples, count(text, "\"foreignProcesses\" :"));
            int namedNonEmpty = count(text, "\"foreignProcesses\" : [")
                - count(text, "\"foreignProcesses\" : []");
            java.util.regex.Matcher declared = java.util.regex.Pattern
                .compile("\"foreignCpuActiveSamples\" : (\\d+)").matcher(text);
            assertTrue(declared.find(), "the packet does not declare CPU-active foreign samples");
            assertEquals(namedNonEmpty, Integer.parseInt(declared.group(1)));
            String tsv = Files.readString(packet.resolve("host-interference.tsv"));
            assertTrue(tsv.contains("foreignProcesses"),
                "the retained sampler file must declare the process-naming column");
        }
    }

    @And("a measured phase is invalidated only when a named foreign userland process reaches at "
        + "least half of one CPU core in a sample overlapping that phase, or when the named "
        + "foreign total averages at least one whole CPU core across that phase, both limits "
        + "being fixed before any observation is taken")
    public void materialInterferenceInvalidatesTheAffectedPhaseRatio() throws Exception {
        String evidence = Files.readString(
            result().resultDirectory().resolve("result.json"));
        assertTrue(evidence.contains("\"thresholdFixedBeforeObservation\" : true"));
        assertTrue(evidence.contains("\"materialityDefinition\""),
            "the predeclared interference materiality is not recorded in the evidence");
        assertTrue(evidence.contains("\"singleProcessCoreSharePercent\" : 50.0")
                && evidence.contains("\"phaseTotalCoreSharePercent\" : 100.0"),
            "the interference materiality limits are not recorded as declared before observation");
        assertTrue(evidence.contains("\"vetoedPhaseIds\""));
        for (var verdict : result().verdicts()) {
            if (verdict.vetoedObservations() > 0) {
                assertFalse(verdict.passesPredeclaredCriterion(),
                    "a vetoed observation cannot satisfy the predeclared criterion");
                assertFalse(result().throughputSuperiority(),
                    "an invalidated observation cannot support throughput superiority");
            }
        }
    }

    @And("an invalidated phase is excluded from the paired ratio, sign probability, and geometric "
        + "mean instead of being reported as a passing observation")
    public void invalidatedPhaseIsExcludedFromTheComputedVerdict() throws Exception {
        String evidence = Files.readString(
            result().resultDirectory().resolve("result.json"));
        boolean anyVeto = result().verdicts().stream()
            .anyMatch(verdict -> verdict.vetoedObservations() > 0);
        if (anyVeto) {
            assertTrue(evidence.contains(
                "\"geometricMeanMagratheaToMinio\" : \"notApplicable"),
                "a verdict with vetoed observations still publishes a geometric mean");
        }
        for (var verdict : result().verdicts()) {
            if (verdict.vetoedObservations() > 0) {
                assertFalse(verdict.passesPredeclaredCriterion(),
                    "a vetoed observation cannot satisfy the predeclared criterion");
                assertFalse(result().throughputSuperiority(),
                    "an invalidated observation cannot support throughput superiority");
            }
        }
    }

    @And("the verdict remains valid only when every phase of a concurrency survives that "
        + "interference test and the runtime policy records are complete")
    public void verdictRequiresCompleteVetoesAndPolicyRecords() throws Exception {
        String evidence = Files.readString(
            result().resultDirectory().resolve("result.json"));
        assertTrue(evidence.contains("\"allSixObservationsValidPerConcurrency\" : true"));
        assertTrue(evidence.contains("\"runtimePolicyComplete\" : true"));
        assertTrue(evidence.contains("\"throughputSuperiorityForDeclaredWorkload\" : "
            + result().throughputSuperiority()));
    }

    private static int count(String text, String needle) {
        int found = 0;
        for (int cursor = text.indexOf(needle); cursor >= 0;
                cursor = text.indexOf(needle, cursor + needle.length())) {
            found++;
        }
        return found;
    }
}
