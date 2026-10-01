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
              "hostCapacity": {"minimumFreeHostMemoryBytes": 42949672960,
                               "hostMemoryReservationPercent": 25},
              "nodeAllocation": {"mode": "host-unrestricted",
                                 "cpuQuota": {"timeQuotaMicrosPerPeriod": 0, "periodMicros": 100000},
                                 "memoryLimitBytes": 0, "memorySwapLimitBytes": 0, "pidLimit": 0},
              "jvmPolicy": {"heapOption": "host-default", "collectorOption": "default",
                            "activeProcessorCountOption": "unset", "expectedJavaToolOptions": ""},
              "observationPolicy": {"samplingIntervalSeconds": 5, "windows": [
                  {"windowId": "startup", "startSeconds": 0, "endSeconds": 15},
                  {"windowId": "post-recovery", "startSeconds": 330, "endSeconds": 900}]},
              "acceptanceBounds": {"maximumWindowMemoryGrowthRatio": 1.5,
                                   "minimumHeadroomRatio": 0.25, "maximumRetainedTaskGrowth": 0,
                                   "maximumConvergenceSeconds": 60,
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
        assertTrue(profile.jvmDefaultsUnrestricted(),
                "a host-unrestricted profile must leave heap selection to the runtime");
        assertTrue(profile.missingDeclarations().isEmpty(),
                () -> "complete profile reported missing: " + profile.missingDeclarations());
        assertFalse(profile.crossProductRatioPublishable(),
                "a single-product capacity run must not publish a cross-product ratio");
        assertEquals("host-unrestricted capacity characterization; not a comparison condition",
                profile.declaredAs());
        assertEquals("post-recovery", profile.windowAt(400));
        assertEquals("outside-declared-window", profile.windowAt(200));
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
        assertTrue(profile.insufficientHeadroom(125 * GIB, 118 * GIB, 32 * GIB).isEmpty(),
                "a feasible declared budget must not be refused for feasibility alone");
        assertTrue(profile.insufficientHeadroom(4 * GIB, 1 * GIB, 32 * GIB).size() >= 1,
                "three budgets larger than the available memory must refuse the run");
    }

    @Test
    void unrestrictedRunIsRefusedWhenTheDefaultHeapCannotFitInAvailableMemory(
            @TempDir Path directory) throws Exception {
        Ha3ResourceProfile profile = Ha3ResourceProfile.load(projectRoot(directory));

        // A quiet host is not the problem; three multi-gibibyte default heaps on a small host are.
        assertTrue(profile.insufficientHeadroom(125 * GIB, 118 * GIB, 8 * GIB).isEmpty(),
                "a resolvable default heap that fits beside the reservation must be accepted");
        assertTrue(profile.insufficientHeadroom(125 * GIB, 118 * GIB, 32 * GIB).size() >= 1,
                "three host-default heaps of 32 GiB cannot fit in 118 GiB available");
        assertTrue(profile.insufficientHeadroom(125 * GIB, 0, 8 * GIB)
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
                  "hostCapacity": {"minimumFreeHostMemoryBytes": 42949672960,
                                   "hostMemoryReservationPercent": 25},
                  "nodeAllocation": {"mode": "", "memoryLimitBytes": 0, "pidLimit": 0},
                  "jvmPolicy": {"heapOption": "host-default", "collectorOption": "default",
                                "activeProcessorCountOption": "unset", "expectedJavaToolOptions": ""},
                  "observationPolicy": {"samplingIntervalSeconds": 0, "windows": []},
                  "acceptanceBounds": {}
                }""";
        Files.writeString(root.resolve(Ha3ResourceProfile.SOURCE_RESOURCE), stripped);
        Ha3ResourceProfile incomplete = Ha3ResourceProfile.load(root);

        assertTrue(incomplete.missingDeclarations().containsAll(
                        java.util.List.of("profile identity", "intended workload",
                                "node allocation limits or their explicit absence",
                                "observation windows", "numerical acceptance bounds")),
                () -> "undeclared profile accepted: " + incomplete.missingDeclarations());
        assertThrows(IOException.class, () -> Ha3ResourceProfile.load(directory.resolve("absent")),
                "a run without any profile file must be refused, not run on assumptions");
    }

    private static Path writeProfile(Path directory, String json) throws Exception {
        Path root = projectRoot(directory);
        Files.writeString(root.resolve(Ha3ResourceProfile.SOURCE_RESOURCE), json);
        return root;
    }
}
