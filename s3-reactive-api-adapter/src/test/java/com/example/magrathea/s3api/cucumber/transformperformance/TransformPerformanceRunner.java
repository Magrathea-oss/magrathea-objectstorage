package com.example.magrathea.s3api.cucumber.transformperformance;

import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Locale;

/**
 * Direct harness launcher for the {@code REQ-PERF-041} storage-policy transform performance
 * characterization ({@code specs/storage-policy-transform-performance.feature}).
 *
 * <p>This launcher bypasses the broken Cucumber scenario discovery on the authorized
 * {@code pop@192.168.5.161} remote tree (all Cucumber runners there discover zero scenarios)
 * and invokes {@link TransformPerformanceValidation#result()} directly from a {@code main}
 * method on the full test classpath. Measurement logic, {@code TransformMode}, the rejected
 * modes, timings, fixtures, the authorized-host gate, and the disclaimer are all unchanged;
 * this class only opens the measurement and prints the observable evidence (result.json path
 * + SHA-256 + the measured throughput numbers). It is not a Cucumber runner and never touches
 * the shared Gherkin feature or the runner glue.
 *
 * <p>The measurement is an opt-in observation on the authorized {@code pop@192.168.5.161}
 * host. It aborts before timing unless {@code PERF_TRANSFORM_AUTHORIZED_HOST} (or
 * {@code -Dperf.transform.authorized.host}) resolves to {@code pop@192.168.5.161} or is
 * unset, mirroring the validation's own host gate so a non-authorized host never reaches a
 * timed phase.
 */
public final class TransformPerformanceRunner {

    private TransformPerformanceRunner() {
    }

    public static void main(String[] args) throws Exception {
        String host = System.getProperty("perf.transform.authorized.host",
            System.getenv("PERF_TRANSFORM_AUTHORIZED_HOST"));
        if (host != null && !TransformPerformanceValidation.AUTHORIZED_HOST.equals(host)) {
            throw new IllegalStateException("authorized host must be "
                + TransformPerformanceValidation.AUTHORIZED_HOST + ", not " + host);
        }
        // Mirror the validation's own gate so the measurement sees a deterministic host.
        if (host == null) {
            System.setProperty("perf.transform.authorized.host",
                TransformPerformanceValidation.AUTHORIZED_HOST);
        }

        System.out.println("REQ-PERF-041 storage-policy transform performance measurement");
        System.out.println("authorized host: " + TransformPerformanceValidation.AUTHORIZED_HOST);
        long startedNanos = System.nanoTime();
        TransformPerformanceValidation.Result result =
            TransformPerformanceValidation.result();
        long wallSeconds = (System.nanoTime() - startedNanos) / 1_000_000_000L;

        System.out.println();
        System.out.println("admitted modes: " + result.admittedModes());
        System.out.println("rejected before timing: " + result.rejectedModes());
        for (TransformPerformanceValidation.ModeResult mode : result.modes()) {
            var evidence = mode.evidence();
            System.out.println();
            System.out.println("mode " + mode.mode().id()
                + " policy=" + evidence.policyId()
                + " v" + evidence.policyVersion()
                + " storageClass=" + evidence.storageClassId()
                + " checksum=" + mode.policyChecksum()
                + " logicalMiB=" + (evidence.logicalLength() / 1024.0 / 1024.0)
                + " transformedMiB=" + (evidence.transformedLength() / 1024.0 / 1024.0)
                + " frames=" + evidence.frameCount()
                + " checksummedGets=" + mode.checksummedGets()
                + " restartReadbacks=" + mode.restartReadbacks()
                + " rssPeakBytes=" + mode.observedRssMaximumBytes());
            for (TransformPerformanceValidation.PhaseResult phase : mode.phases()) {
                System.out.printf(Locale.ROOT,
                    "  %s concurrency=%d repetition=%d elapsedMs=%d ops=%d "
                        + "logicalMiB/s=%.2f persistedMiB/s=%.2f ops/s=%.2f "
                        + "p50=%d p95=%d p99=%d max=%d cpu=%.1f%%%n",
                    phase.phaseId(), phase.concurrency(), phase.repetition(),
                    phase.elapsedMillis(), phase.successfulOperations(),
                    phase.logicalMibPerSecond(), phase.persistedMibPerSecond(),
                    phase.operationsPerSecond(), phase.p50Millis(), phase.p95Millis(),
                    phase.p99Millis(), phase.maximumMillis(), phase.processCpuPercent());
            }
        }

        java.nio.file.Path resultFile = result.resultRoot().resolve("result.json");
        byte[] jsonBytes = Files.readAllBytes(resultFile);
        String sha256 = sha256Hex(jsonBytes);
        System.out.println();
        System.out.println("result.json: "
            + resultFile.toAbsolutePath().normalize());
        System.out.println("result.json SHA-256: " + sha256);
        System.out.println("measurement wall time: " + wallSeconds + " s");
        System.out.println("disclaimer: " + TransformPerformanceValidation.DISCLAIMER);
    }

    private static String sha256Hex(byte[] value) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(value));
    }
}
