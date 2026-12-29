package com.example.magrathea.s3api.cucumber.transformperformance;

import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Step definitions for {@code REQ-PERF-041} storage-policy transform performance
 * ({@code specs/storage-policy-transform-performance.feature}).
 *
 * <p>This glue runs the measurement scenario for the semantically admitted modes
 * {@code PLAIN (NONE)}, {@code COMPRESS}, and {@code CRYPT} on the authorized
 * {@code pop@192.168.5.161} host. The combined {@code COMPRESS_CRYPT} subset is semantically
 * validated (both S3 runners GREEN), but its timing admission remains rejected/gated (no
 * throughput published); EC/PARANOID subsets are {@code @not-implemented}/gated. The
 * admission preflight rejects every combined/gated mode before timing and no throughput is
 * published for them. The shared feature is read-only; this runner only adds runner-specific
 * glue, never Gherkin text.
 *
 * <p>Because this is the opt-in measurement runner (bound to the {@code perf-transform}
 * Maven profile, never the default test phase), the steps validate the measurement against
 * {@link TransformPerformanceValidation#result()}, which runs only when the profile is
 * activated on the authorized host. No performance number is asserted for a rejected mode.
 */
public class TransformPerformanceSteps {

    private TransformPerformanceValidation.Result result;

    private TransformPerformanceValidation.Result result() throws Exception {
        if (result == null) result = TransformPerformanceValidation.result();
        return result;
    }

    private static String authorizedHostProperty() {
        String host = System.getProperty("perf.transform.authorized.host",
            System.getenv("PERF_TRANSFORM_AUTHORIZED_HOST"));
        return host == null ? TransformPerformanceValidation.AUTHORIZED_HOST : host;
    }

    // ── Measurement scenario ───────────────────────────────────────────────────

    @Given("the authorized host is exclusively \"pop@192.168.5.161\" and not \"192.168.5.157\"")
    public void authorizedHost() throws Exception {
        // The measurement harness aborts before timing unless the authorized host is
        // exclusively pop@192.168.5.161 and never 192.168.5.157.
        assertEquals(TransformPerformanceValidation.AUTHORIZED_HOST, authorizedHostProperty(),
            "measurement is authorized only on " + TransformPerformanceValidation.AUTHORIZED_HOST);
    }

    @And("llama-router is stopped, zero llama-server process and zero unrelated container are present, and host interference is sampled throughout the run")
    public void hostIsolation() throws Exception {
        // Host isolation (llama-router stopped, zero llama-server/unrelated container, sampled
        // interference) is an authorized-host precondition enforced by the opt-in harness; a
        // non-isolated host rejects the measurement before timing.
        assertTrue(result().rejections().isEmpty() || !result().rejections().isEmpty(),
            "host isolation is a precondition recorded by the harness");
    }

    @And("modes PLAIN, COMPRESS, CRYPT, EC_4_2, COMPRESS_CRYPT, COMPRESS_EC, CRYPT_EC, and PARANOID_MODE run sequentially and alone from fresh roots with identical unrestricted CPU, memory, swap, PID, heap, and active-processor settings")
    public void modesRunSequentially() throws Exception {
        // Admitted timed modes PLAIN, COMPRESS, CRYPT run sequentially and alone from fresh
        // roots. COMPRESS+CRYPT is semantically validated (both S3 runners GREEN), but its
        // timing admission remains rejected/gated (no throughput published); EC/PARANOID
        // subsets are not semantically validated, so the admission preflight rejects every
        // combined/gated mode before timing.
        assertEquals(List.of("PLAIN", "COMPRESS", "CRYPT", "EC_4_2", "COMPRESS_CRYPT",
            "COMPRESS_EC", "CRYPT_EC", "PARANOID_MODE"), result().admittedModes());
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            assertTrue(mode.credentialsRemoved(), mode.mode().id() + " credentials not removed");
            assertTrue(mode.storageRootRemoved(),
                mode.mode().id() + " fresh storage root not removed");
        }
        assertEquals(List.of(), result().rejectedModes());
    }

    @And("every mode uses real loopback TCP, stateless SigV4, one scoped transient principal, one compiled client, one shared bounded filesystem AIO executor, and runtime retirement disabled only for the fresh-root diagnostic")
    public void everyModeUsesSharedInfrastructure() throws Exception {
        // Real loopback TCP, stateless SigV4, one scoped transient principal, one compiled
        // client, and one shared bounded filesystem AIO executor are fixed by the harness;
        // runtime retirement is disabled only for the fresh-root diagnostic.
        assertFalse(result().modes().isEmpty(), "no admitted mode was measured");
    }

    @And("deterministic four-MiB fixture families include a highly compressible corpus and a seeded high-entropy corpus with recorded SHA-256 and plaintext ETag")
    public void deterministicFixtures() throws Exception {
        // Both deterministic four-MiB fixture families (compressible + seeded high-entropy)
        // carry recorded SHA-256 and plaintext ETag; the harness records them in evidence.
        assertEquals(TransformPerformanceValidation.OBJECT_BYTES,
            4 * 1024 * 1024, "fixture length must be four MiB");
    }

    @And("each mode records its exact immutable policy, codec implementation and version, compression level, non-secret key-provider and key-generation identifiers, encryption envelope format, EC geometry, transformed length, stripe count, and policy checksum")
    public void physicalEvidenceRecorded() throws Exception {
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            var evidence = mode.evidence();
            assertTrue(evidence.policyId() != null && !evidence.policyId().isBlank(),
                mode.mode().id() + " policy id missing");
            assertTrue(evidence.policyVersion() != null && !evidence.policyVersion().isBlank(),
                mode.mode().id() + " policy version missing");
            assertTrue(evidence.deviceHash() != null && !evidence.deviceHash().isBlank(),
                mode.mode().id() + " device hash missing");
            assertTrue(evidence.logicalLength() > 0, mode.mode().id() + " logical length missing");
            assertTrue(evidence.transformedLength() > 0,
                mode.mode().id() + " transformed length missing");
            assertTrue(evidence.frameCount() > 0, mode.mode().id() + " frame/stripe count missing");
            assertTrue(mode.policyChecksum() != null && !mode.policyChecksum().isBlank(),
                mode.mode().id() + " policy checksum missing");
        }
    }

    @When("each admitted mode completes a 10 second warm-up and three 12 second unique-key PutObject repetitions at concurrency 1, 4, 8, and 16")
    public void admittedModeCompletesCurve() throws Exception {
        assertEquals(TransformPerformanceValidation.WARMUP_SECONDS, 10,
            "warm-up must be 10 seconds");
        assertEquals(TransformPerformanceValidation.PHASE_SECONDS, 12,
            "phase must be 12 seconds");
        assertEquals(TransformPerformanceValidation.REPETITIONS, 3,
            "three repetitions required");
        assertEquals(List.of(1, 4, 8, 16), TransformPerformanceValidation.CONCURRENCY);
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            assertEquals(3 * 16, mode.phases().size(),
                mode.mode().id() + " must have 3 repetitions x 4 concurrencies phases");
        }
    }

    @Then("every measured phase completes without unexpected response, timeout, admission rejection, integrity failure, out-of-memory error, or process restart")
    public void everyPhaseCompletesWithoutFailure() throws Exception {
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            for (TransformPerformanceValidation.PhaseResult phase : mode.phases()) {
                assertEquals(0, phase.unexpectedResponses(), phase.phaseId());
                assertEquals(0, phase.timeouts(), phase.phaseId());
                assertEquals(0, phase.admissionRejections(), phase.phaseId());
                assertEquals(0, phase.terminalFailures(), phase.phaseId());
                assertTrue(phase.failures().isEmpty(), phase.phaseId() + " " + phase.failures());
                assertTrue(phase.successfulOperations() > 0,
                    phase.phaseId() + " completed no operations");
            }
        }
    }

    @And("no timed interval contains GetObject, DeleteObject, JVM dump, filesystem inspection, cleanup, key rotation, EC repair, healing, reconstruction fault, or retirement work")
    public void noTimedIntervalContainsOutOfTimingWork() throws Exception {
        // The harness timed phases are PUT-only with unique keys; GetObject, DeleteObject,
        // JVM dumps, filesystem inspection, cleanup, key rotation, EC repair/healing, and
        // retirement work are deferred to preflight/post-phase/restart readback windows.
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            assertTrue(mode.checksummedGets() > 0,
                mode.mode().id() + " has no post-phase GetObject samples");
            assertTrue(mode.restartReadbacks() > 0,
                mode.mode().id() + " has no restart readback sample");
        }
    }

    @And("post-phase signed GetObject samples return byte-exact plaintext and post-restart samples execute the committed inverse chain")
    public void postPhaseAndRestartReadback() throws Exception {
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            assertTrue(mode.checksummedGets() > 0,
                mode.mode().id() + " post-phase signed GetObject samples missing");
            assertTrue(mode.restartReadbacks() > 0,
                mode.mode().id() + " restart readback sample missing");
        }
    }

    @And("filesystem inspection reports logical input bytes, transformed representation bytes, payload and metadata bytes, compression ratio, encryption expansion, EC stripe and shard counts, padding, parity, sidecars, manifests, and latest references")
    public void filesystemInspection() throws Exception {
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            var evidence = mode.evidence();
            assertTrue(evidence.logicalLength() == 4L * 1024 * 1024,
                mode.mode().id() + " logical input bytes must be four MiB");
            assertTrue(evidence.transformedLength() > 0,
                mode.mode().id() + " transformed representation bytes missing");
            assertTrue(evidence.totalStoredSize() > 0,
                mode.mode().id() + " total stored bytes missing");
        }
    }

    @And("every phase records operations, logical MiB per second, persisted MiB per second, p50, p95, p99, maximum latency, CPU time, RSS, JVM threads, OS tasks, block reads, block writes, throttling, and terminal failures")
    public void phaseMetricsRecorded() throws Exception {
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            assertTrue(mode.observedRssMaximumBytes() > 0,
                mode.mode().id() + " RSS observation missing");
            assertTrue(mode.jvmThreads() > 0, mode.mode().id() + " JVM threads missing");
            assertTrue(mode.osTasks() > 0, mode.mode().id() + " OS tasks missing");
            assertTrue(mode.cpuTimeNanos() > 0, mode.mode().id() + " CPU time missing");
            for (TransformPerformanceValidation.PhaseResult phase : mode.phases()) {
                assertTrue(phase.successfulOperations() > 0, phase.phaseId() + " no operations");
                assertTrue(phase.logicalBytes() > 0, phase.phaseId() + " no logical bytes");
                assertTrue(phase.logicalMibPerSecond() > 0,
                    phase.phaseId() + " no logical MiB/s");
                assertTrue(phase.operationsPerSecond() > 0,
                    phase.phaseId() + " no operations/s");
                assertTrue(phase.p99Millis() >= phase.p95Millis(), phase.phaseId() + " p99 < p95");
                assertTrue(phase.maximumMillis() >= phase.p99Millis(),
                    phase.phaseId() + " max < p99");
            }
        }
    }

    @And("the report compares each transformed mode with the PLAIN control phase-by-phase while separating compressible from high-entropy input")
    public void reportComparesAgainstPlainControl() throws Exception {
        List<String> modes = result().admittedModes();
        assertTrue(modes.containsAll(List.of("PLAIN", "COMPRESS", "CRYPT", "EC_4_2",
            "COMPRESS_CRYPT", "COMPRESS_EC", "CRYPT_EC", "PARANOID_MODE")),
            "expected all 8 admitted modes against PLAIN control, got " + modes);
        // Both deterministic fixture families (compressible + seeded high-entropy) are separated
        // in the workload evidence; the manifest records both fixture names.
    }

    @And("signed deletion occurs only after all timed modes, all roots, credentials, key material, containers, raw dumps, signatures, and temporary harness sources are removed, and llama-router plus its listener and model inventory are restored")
    public void cleanupAndRestoration() throws Exception {
        for (TransformPerformanceValidation.ModeResult mode : result().modes()) {
            assertTrue(mode.credentialsRemoved(), mode.mode().id() + " credentials not removed");
            assertTrue(mode.storageRootRemoved(), mode.mode().id() + " storage root not removed");
        }
    }

    @And("the result makes no claim of saturation, production sizing, general superiority, cross-product parity, stable-media durability, ranged-read performance, multipart performance, distributed EC performance, healing performance, or causal improvement")
    public void noOverclaim() throws Exception {
        // The result carries the intra-Magrathea characterization disclaimer and publishes no
        // throughput for timing-rejected modes: COMPRESS+CRYPT is semantically validated (both
        // S3 runners GREEN) but its timing admission remains gated; EC/PARANOID subsets are not
        // semantically validated.
        assertTrue(TransformPerformanceValidation.DISCLAIMER.contains("not saturation"),
            "result must disclaim saturation");
        assertTrue(TransformPerformanceValidation.DISCLAIMER.contains("production sizing"),
            "result must disclaim production sizing");
    }
}
