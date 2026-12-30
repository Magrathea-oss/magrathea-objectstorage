package com.example.magrathea.bootstrap.ha3webclient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Guards the predeclared-profile gate that keeps a capacity run interpretable. A soak run that
 * cannot show what its host actually offered proves nothing, so it must be refused before
 * destructive setup rather than after twenty minutes of load, and no bound may be relaxed
 * afterwards to explain a failure away.
 */
class Ha3ResourceProfileTest {

    private static final long GIB = 1024L * 1024 * 1024;

    private static final String COMPLETE = """
            {
              "schemaVersion": 1,
              "profileId": "ha3-soak-host-unrestricted",
              "profileVersion": "1.0.0",
              "workload": {"seed": "ha3-soak-0.1.x", "workers": 8, "durationSeconds": 900,
                           "restartAfterSeconds": 300},
              "hostCapacity": {"minimumFreeHostMemoryBytes": 42949672960},
              "deployment": {"composeFile": "deploy/ha3/docker-compose.host-validation.yml",
                             "volumeNamePrefix": "magrathea-ha3-soak"},
              "nodeAllocation": {"cpuQuota": {"mode": "host-unrestricted",
                                                  "timeQuotaMicrosPerPeriod": 0,
                                                  "periodMicros": 100000},
                                 "cpuSet": "", "memoryLimitBytes": 0,
                                 "memorySwapLimitBytes": 0, "pidLimit": 0},
              "jvmPolicy": {"heapOption": "host-default", "collectorOption": "default",
                            "activeProcessorCountOption": "unset", "expectedJavaToolOptions": ""},
              "observationPolicy": {"cgroupVersion": 2, "samplingIntervalSeconds": 5, "windows": [
                  {"windowId": "startup", "startSeconds": 0, "endSeconds": 10},
                  {"windowId": "steady-state-before-restart", "startSeconds": 10, "endSeconds": 300},
                  {"windowId": "node-b-restart", "startSeconds": 300, "endSeconds": 360},
                  {"windowId": "post-recovery", "startSeconds": 360, "endSeconds": 900}]},
              "acceptanceBounds": {"maximumWindowMemoryGrowthRatio": 1.5,
                                   "minimumHeadroomRatio": 0.25, "maximumRetainedTaskGrowth": 0,
                                   "maximumConvergenceSeconds": 60,
                                   "memoryGrowthAppliesTo": "cgroup memory usage; JVM heap/native tracked under SB-27",
                                   "throughputComparisonPublished": false}
            }""";

    /** A constrained profile declares a ceiling and a processor cap, which is what ADR 0109 rejects. */
    private static String withBudget(String json, String limit, String processors) {
        return json.replace("\"mode\": \"host-unrestricted\"", "\"mode\": \"constrained\"")
                .replace("\"memoryLimitBytes\": 0", "\"memoryLimitBytes\": " + limit)
                .replace("\"heapOption\": \"host-default\"", "\"heapOption\": \"-Xmx192m\"")
                .replace("\"activeProcessorCountOption\": \"unset\"",
                        "\"activeProcessorCountOption\": \"" + processors + "\"");
    }

    private static Path projectRoot(Path directory) throws Exception {
        Path root = directory.resolve("project");
        Files.createDirectories(root.resolve(Path.of("deploy", "ha3")));
        Files.writeString(root.resolve(Ha3ResourceProfile.SOURCE_RESOURCE), COMPLETE);
        return root;
    }

    @Test
    void completeProfileDeclaresNoCeilingAndLeavesHeapSelectionToTheRunningProcess(
            @TempDir Path directory) throws Exception {
        Ha3ResourceProfile profile = Ha3ResourceProfile.load(projectRoot(directory));

        assertTrue(profile.limitsAbsent(), "a host-unrestricted profile must declare no ceiling");
        assertEquals("host-unrestricted", profile.allocationMode());
        assertEquals("", profile.cpuSet());
        assertTrue(profile.jvmDefaultsUnrestricted(),
                "a host-unrestricted profile must leave heap selection to the runtime");
        assertTrue(profile.missingDeclarations().isEmpty(),
                () -> "complete profile reported missing: " + profile.missingDeclarations());
        assertEquals(64, profile.sourceSha256().length());
        assertEquals("deploy/ha3/docker-compose.host-validation.yml", profile.composeFile());
        assertEquals("magrathea-ha3-soak", profile.volumeNamePrefix());
        assertFalse(profile.crossProductRatioPublishable(),
                "a single-product capacity run must not publish a cross-product ratio");
        assertEquals("host-unrestricted capacity characterization; not a comparison condition",
                profile.declaredAs());
        assertEquals("node-b-restart", profile.windowAt(330));
        assertEquals("post-recovery", profile.windowAt(360));
        assertEquals("post-recovery", profile.windowAt(400));
        assertEquals("steady-state-before-restart", profile.windowAt(200));
        assertEquals("steady-state-before-restart", profile.windowAt(10));
        assertEquals("outside-declared-window", profile.windowAt(901));
    }

    @Test
    void declaredCeilingIsStillABudgetAndIsRefusedWhenItCannotBeMeasuredAsNeutral(
            @TempDir Path directory) throws Exception {
        // 192 MiB leaves three quarters of the host idle, yet the ceiling still decides the
        // outcome, so it is a budget and not a neutral condition, and a declared four-processor
        // ceiling has no reference-service counterpart to compare with.
        String constrained = withBudget(COMPLETE, "201326592", "4");
        Ha3ResourceProfile profile = Ha3ResourceProfile.load(writeProfile(directory, constrained));

        assertFalse(profile.limitsAbsent(), "a declared budget must not be recorded as unrestricted");
        assertFalse(profile.jvmDefaultsUnrestricted(),
                "a declared ceiling is not the default runtime policy");
        assertTrue(profile.insufficientHeadroom(125 * GIB, 118 * GIB).isEmpty(),
                "a feasible declared budget must not be refused for feasibility alone");
        assertTrue(profile.insufficientHeadroom(4 * GIB, 1 * GIB).size() >= 1,
                "three budgets larger than the available memory must refuse the run");
    }

    @Test
    void unrestrictedRunIsRefusedWhenTheDeclaredHostHeadroomIsUnavailable(
            @TempDir Path directory) throws Exception {
        Ha3ResourceProfile profile = Ha3ResourceProfile.load(projectRoot(directory));

        assertTrue(profile.insufficientHeadroom(125 * GIB, 118 * GIB).isEmpty(),
                "the designated host exceeds both predeclared headroom bounds");
        assertTrue(profile.insufficientHeadroom(125 * GIB, 30 * GIB).size() >= 1,
                "host memory below the declared 40 GiB minimum must refuse the run");
        assertTrue(profile.insufficientHeadroom(125 * GIB, 0)
                        .contains("host memory facts unavailable"),
                "an unmeasurable host must be refused instead of trusted");
    }

    @Test
    void incompleteOrMissingProfileIsRefusedBeforeTheWorkloadStarts(@TempDir Path directory)
            throws Exception {
        Path root = projectRoot(directory);
        String stripped = """
                {
                  "profileId": "",
                  "profileVersion": "",
                  "workload": {"seed": "", "workers": 8, "durationSeconds": 900},
                  "hostCapacity": {"minimumFreeHostMemoryBytes": 42949672960},
                  "deployment": {"composeFile": "", "volumeNamePrefix": ""},
                  "nodeAllocation": {"mode": "", "memoryLimitBytes": 0, "pidLimit": 0},
                  "jvmPolicy": {"heapOption": "host-default", "collectorOption": "default",
                                "activeProcessorCountOption": "unset", "expectedJavaToolOptions": ""},
                  "observationPolicy": {"cgroupVersion": 0, "samplingIntervalSeconds": 0, "windows": []},
                  "acceptanceBounds": {}
                }""";
        Files.writeString(root.resolve(Ha3ResourceProfile.SOURCE_RESOURCE), stripped);
        Ha3ResourceProfile incomplete = Ha3ResourceProfile.load(root);

        assertTrue(incomplete.missingDeclarations().containsAll(
                        java.util.List.of("supported versioned profile identity",
                                "the declared eight-worker 900-second workflow and node restart point",
                                "node allocation limits or their explicit absence",
                                "isolated deployment and valid disposable volume namespace",
                                "observation windows",
                                "supported cgroup v2 observation mode",
                                "complete numerical cgroup-memory, headroom, task and convergence bounds")),
                () -> "undeclared profile accepted: " + incomplete.missingDeclarations());
        assertThrows(IOException.class, () -> Ha3ResourceProfile.load(directory.resolve("absent")),
                "a run without any profile file must be refused, not run on assumptions");
    }

    @Test
    void repositorySoakProfileDeclaresCompleteV2BoundedJvmContract() throws Exception {
        Path checkoutRoot = Path.of("").toAbsolutePath().normalize();
        if (!Files.isRegularFile(checkoutRoot.resolve(Ha3ResourceProfile.SOURCE_RESOURCE))
                && checkoutRoot.getParent() != null
                && Files.isRegularFile(checkoutRoot.getParent()
                        .resolve(Ha3ResourceProfile.SOURCE_RESOURCE))) {
            checkoutRoot = checkoutRoot.getParent();
        }
        Ha3ResourceProfile profile = Ha3ResourceProfile.load(checkoutRoot);

        assertEquals("ha3-soak-bounded-jvm-v2", profile.identifier());
        assertEquals("2.0.0", profile.version());
        assertTrue(profile.missingDeclarations().isEmpty(),
                () -> "repository profile reported missing: " + profile.missingDeclarations());
        assertTrue(profile.limitsAbsent(),
                "host-unrestricted cgroup limits remain explicitly absent");
        assertFalse(profile.jvmDefaultsUnrestricted(),
                "v2 profile explicitly declares fixed pre-touched G1 heap and active processor ergonomics");
        assertEquals("-Xmx1536m", profile.heapOption());
        assertEquals("-XX:+UseG1GC", profile.collectorOption());
        assertEquals("8", profile.activeProcessorCountOption());
        assertEquals(1.50, profile.maximumWindowMemoryGrowthRatio(), 0.0001);
        assertEquals(0.25, profile.minimumHeadroomRatio(), 0.0001);
        assertEquals(16L, profile.maximumRetainedTaskGrowth());
        assertEquals(60L, profile.maximumConvergenceSeconds());
    }

    private static Path writeProfile(Path directory, String json) throws Exception {
        Path root = projectRoot(directory);
        Files.writeString(root.resolve(Ha3ResourceProfile.SOURCE_RESOURCE), json);
        return root;
    }
}
