package com.example.magrathea.s3api.cucumber.noecperformance;

import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SingleNodeNoEcPerformanceSteps {
    private SingleNodeNoEcPerformanceValidation.Result result;

    private SingleNodeNoEcPerformanceValidation.Result result() throws Exception {
        if (result == null) result = SingleNodeNoEcPerformanceValidation.result();
        return result;
    }

    @Given("one fresh-root storage-engine S3 child uses real loopback TCP with runtime retirement disabled")
    public void noRetirementChildProcess() throws Exception {
        assertEquals("single-node-no-ec-no-retirement-diagnostic", result().mode());
        assertFalse(result().runtimeRetirementEnabled());
    }

    @When("the diagnostic completes a {int} second warm-up and two {int} second closed-loop PutObject and cache-hot GetObject repetitions at concurrency 1, 4, 8, and 16")
    public void noRetirementCurve(int warmupSeconds, int phaseSeconds) throws Exception {
        assertEquals(SingleNodeNoEcPerformanceValidation.WARMUP_SECONDS, warmupSeconds);
        assertEquals(SingleNodeNoEcPerformanceValidation.PHASE_SECONDS, phaseSeconds);
        assertEquals(16, result().phases().size());
    }

    @Then("every phase remains byte-exact without unexpected response, timeout, admission rejection, or corruption")
    public void noRetirementPhasesRemainExact() throws Exception {
        phaseOutcomes(12);
        integrity();
    }

    @And("exactly {int} latest references remain while complete manifest and whole-object generations exceed that latest count")
    public void obsoleteGenerationsRemain(int latestReferences) throws Exception {
        var representation = result().representation();
        assertEquals(latestReferences, representation.latestReferences());
        assertTrue(representation.manifestCount() > latestReferences);
        assertEquals(representation.manifestCount(),
            representation.physicalWholeObjectFiles());
        assertEquals(representation.manifestCount(),
            representation.wholeObjectReferences());
    }

    @And("no runtime retirement worker, pending marker, chunk payload, EC layout, or temporary file is present")
    public void noRetirementWorkerOrTransientArtifact() throws Exception {
        var representation = result().representation();
        assertEquals(0, result().retirementWorkerThreads());
        assertEquals(0, representation.pendingMarkers());
        assertEquals(0, representation.chunkPayloadFiles());
        assertEquals(0, representation.ecLayoutReferences());
        assertEquals(0, representation.temporaryFiles());
    }

    @And("evidence records disabled runtime retirement, retained obsolete generation count, complete root cleanup, and the foreground-only disclaimer")
    public void noRetirementEvidenceIsExplicit() throws Exception {
        String manifest = Files.readString(
            result().resultDirectory().resolve("result.json"));
        String summary = Files.readString(
            result().resultDirectory().resolve("summary.md"));
        assertTrue(manifest.contains("\"runtimeEnabled\" : false"));
        assertTrue(manifest.contains("\"retainedObsoleteGenerations\""));
        assertTrue(result().credentialsRemoved());
        assertTrue(result().storageRootRemoved());
        assertTrue(manifest.contains(SingleNodeNoEcPerformanceValidation.DISCLAIMER));
        assertTrue(summary.contains(SingleNodeNoEcPerformanceValidation.DISCLAIMER));
    }

    @Given("one storage-engine S3 child process uses real loopback TCP with {string} and JVM active processor count {int}")
    public void childProcess(String maximumHeap, int processors) throws Exception {
        assertEquals("-Xmx512m", maximumHeap);
        assertEquals(4, processors);
        assertEquals(SingleNodeNoEcPerformanceValidation.MODE, result().mode());
    }

    @And("storage class {string} uses replication factor {int} with deduplication, compression, encryption, and erasure coding disabled")
    public void plainPolicy(String storageClass, int replicationFactor) throws Exception {
        assertEquals("PLAIN", storageClass);
        assertEquals(1, replicationFactor);
        var representation = result().representation();
        assertEquals(representation.artifactReferences(), representation.wholeObjectReferences());
        assertEquals(0, representation.ecLayoutReferences());
        assertEquals(0, representation.chunkPayloadFiles());
    }

    @And("transient SigV4 credentials authorize only the performance bucket while a transient file-backed tamper-evident audit records signed decisions without a per-event disk synchronization contract, and both are removed before evidence publication")
    public void transientCredentials() throws Exception {
        assertTrue(result().credentialsRemoved());
        String evidence = Files.readString(result().resultDirectory().resolve("result.json"));
        assertTrue(evidence.contains("\"mode\" : \"AWS SigV4\""));
        assertTrue(evidence.contains("\"credentialValuesRecorded\" : false"));
        assertTrue(evidence.contains("\"auditMode\" : \"tamper-evident-buffered-file-append\""));
        assertTrue(result().auditEvents() > 0);
        assertTrue(result().auditBytes() > 0);
    }

    @When("the runner completes a {int} second warm-up and two {int} second closed-loop repetitions of one-MiB PutObject and cache-hot GetObject at concurrency 1, 4, 8, and 16")
    public void executeCurve(int warmupSeconds, int phaseSeconds) throws Exception {
        assertEquals(SingleNodeNoEcPerformanceValidation.WARMUP_SECONDS, warmupSeconds);
        assertEquals(SingleNodeNoEcPerformanceValidation.PHASE_SECONDS, phaseSeconds);
        assertEquals(16, result().phases().size());
        assertEquals(List.of(1, 4, 8, 16), SingleNodeNoEcPerformanceValidation.CONCURRENCY);
    }

    @Then("every measured phase completes at least {int} successful operations without an unexpected response, timeout, or admission rejection")
    public void phaseOutcomes(int minimumOperations) throws Exception {
        for (var phase : result().phases()) {
            assertTrue(phase.successfulOperations() >= minimumOperations, phase.phaseId());
            assertEquals(0, phase.unexpectedResponses(), phase.phaseId());
            assertEquals(0, phase.timeouts(), phase.phaseId());
            assertEquals(0, phase.admissionRejections(), phase.phaseId());
            assertTrue(phase.failures().isEmpty(), phase.phaseId() + " " + phase.failures());
        }
    }

    @And("every GetObject body and every sampled acknowledged PutObject remains byte-exact")
    public void integrity() throws Exception {
        assertTrue(result().checksummedGets() > 0);
        assertTrue(result().checksummedPuts() > 0);
        assertTrue(result().phases().stream().allMatch(phase -> phase.corruptions() == 0));
    }

    @And("each phase records operation count, payload bytes, elapsed time, operations per second, MiB per second, p50, p95, p99, and maximum latency")
    public void phaseMetrics() throws Exception {
        for (var phase : result().phases()) {
            assertTrue(phase.successfulOperations() > 0);
            assertTrue(phase.payloadBytes() > 0);
            assertTrue(phase.elapsedMillis() >= 12_000);
            assertTrue(phase.operationsPerSecond() > 0);
            assertTrue(phase.mibPerSecond() > 0);
            assertTrue(phase.p50Millis() >= 0);
            assertTrue(phase.p95Millis() >= phase.p50Millis());
            assertTrue(phase.p99Millis() >= phase.p95Millis());
            assertTrue(phase.maximumMillis() >= phase.p99Millis());
        }
    }

    @And("committed manifests identify storage class {string} and only {string} artifacts with no EC layout or chunk artifact")
    public void physicalRepresentation(String storageClass, String artifactKind) throws Exception {
        assertEquals("PLAIN", storageClass);
        assertEquals("WHOLE_OBJECT", artifactKind);
        var evidence = result().representation();
        assertTrue(evidence.manifestCount() > 0);
        assertEquals(evidence.artifactReferences(), evidence.wholeObjectReferences());
        assertEquals(0, evidence.ecLayoutReferences());
        assertEquals(0, evidence.chunkPayloadFiles());
        assertEquals(0, evidence.temporaryFiles());
        assertTrue(evidence.physicalWholeObjectFiles() > 0);
    }

    @And("the child process remains alive without an out-of-memory error or forced restart and reports the configured heap bound plus sampled process RSS observations")
    public void resourceObservations() throws Exception {
        assertTrue(result().observedHeapMaximumBytes() > 0);
        assertTrue(result().observedHeapMaximumBytes() <= 512L * 1024 * 1024);
        assertTrue(result().postGcHeapBytes() > 0);
        assertTrue(result().observedRssMaximumBytes() > 0);
        assertFalse(result().rssSamples().isEmpty());
    }

    @And("the machine-readable manifest records {int} filesystem read threads and queue capacity {int}")
    public void filesystemReadExecutor(int threads, int queueCapacity) throws Exception {
        String manifest = Files.readString(result().resultDirectory().resolve("result.json"));
        assertTrue(manifest.contains("\"filesystemReadThreads\" : " + threads));
        assertTrue(manifest.contains(
            "\"filesystemReadQueueCapacity\" : " + queueCapacity));
    }

    @And("it records {int} retirement threads, queue capacity {int}, plus physical convergence after the measured phases")
    public void retirementConvergence(int threads, int queueCapacity) throws Exception {
        String manifest = Files.readString(result().resultDirectory().resolve("result.json"));
        assertTrue(manifest.contains("\"filesystemRetirementThreads\" : " + threads));
        assertTrue(manifest.contains(
            "\"filesystemRetirementQueueCapacity\" : " + queueCapacity));
        assertTrue(result().retirementConvergenceMillis() >= 0);
        assertTrue(manifest.contains("\"pendingMarkersAfterConvergence\" : 0"));
    }

    @And("a machine-readable manifest records source revision, dirty-tree state, seed, JVM and host envelope, security mode, no-EC policy checksum, phase order, per-phase results, physical representation counts, resource observations, artifact checksums, and cleanup disposition")
    public void manifestFields() throws Exception {
        String manifest = Files.readString(result().resultDirectory().resolve("result.json"));
        for (String field : List.of("sourceRevision", "dirtyTree", "seed", "runtime", "security",
                "storagePolicy", "phaseOrder", "phases", "physicalRepresentation", "resources",
                "artifactChecksumsSha256", "cleanup")) {
            assertTrue(manifest.contains("\"" + field + "\""), field);
        }
        assertTrue(result().credentialsRemoved());
        assertTrue(result().storageRootRemoved());
    }

    @And("the result states that the loopback closed-loop observation is not saturation proof, production sizing guidance, cold-read evidence, or a comparative benchmark")
    public void disclaimer() throws Exception {
        String manifest = Files.readString(result().resultDirectory().resolve("result.json"));
        String summary = Files.readString(result().resultDirectory().resolve("summary.md"));
        assertTrue(manifest.contains(SingleNodeNoEcPerformanceValidation.DISCLAIMER));
        assertTrue(summary.contains(SingleNodeNoEcPerformanceValidation.DISCLAIMER));
    }
}
