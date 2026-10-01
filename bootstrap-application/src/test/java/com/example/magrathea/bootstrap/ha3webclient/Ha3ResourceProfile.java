package com.example.magrathea.bootstrap.ha3webclient;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Versioned HA capacity profile for the packaged soak, together with the measurement contract a
 * soak execution must satisfy.
 *
 * <p>A profile is a requirement input and not a report: requirement {@code REQ-CLUSTER-055} fixes
 * it before node startup, so a run whose declarations, measurements, or declared host headroom are
 * missing or insufficient is rejected before destructive setup instead of after twenty minutes of
 * load. Both a declared budget and a declared absence of budget are representable, because an
 * imposed ceiling is a profile choice and not a neutral measurement condition: a JVM derives its
 * heap from a cgroup memory limit and changes collector and thread ergonomics under a processor
 * ceiling, while the reference service compares as delivered on the host.</p>
 */
record Ha3ResourceProfile(
        String identifier,
        String version,
        String workloadSeed,
        int workers,
        int durationSeconds,
        int restartAfterSeconds,
        long minimumFreeHostMemoryBytes,
        int hostMemoryReservationPercent,
        String allocationMode,
        long memoryLimitBytes,
        long memorySwapLimitBytes,
        long pidLimit,
        long cpuQuotaMicros,
        long cpuPeriodMicros,
        String heapOption,
        String collectorOption,
        String activeProcessorCountOption,
        String expectedJavaToolOptions,
        long samplingIntervalSeconds,
        Map<String, long[]> windows,
        Map<String, String> acceptanceBounds,
        String declaredAs,
        boolean crossProductRatioPublishable) {

    /** Versioned profile source, copied into the evidence directory by the soak runner. */
    static final String SOURCE_RESOURCE = "deploy/ha3/ha3-soak-resource-profile.json";

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int NODES = 3;

    static Ha3ResourceProfile load(Path projectRoot) throws IOException {
        Path source = projectRoot.resolve(SOURCE_RESOURCE);
        if (!Files.isRegularFile(source)) {
            throw new IOException("HA capacity profile is missing: " + SOURCE_RESOURCE
                    + "; a soak run without a predeclared profile has no acceptance bounds");
        }
        JsonNode root = JSON.readTree(Files.readString(source));
        JsonNode workload = root.path("workload");
        JsonNode host = root.path("hostCapacity");
        JsonNode allocation = root.path("nodeAllocation");
        JsonNode jvm = root.path("jvmPolicy");
        JsonNode observation = root.path("observationPolicy");
        Map<String, long[]> windows = new LinkedHashMap<>();
        for (JsonNode window : observation.path("windows").valueStream().toList()) {
            windows.put(window.path("windowId").asText(""), new long[] {
                    window.path("startSeconds").asLong(-1), window.path("endSeconds").asLong(-1)});
        }
        Map<String, String> bounds = new LinkedHashMap<>();
        root.path("acceptanceBounds").properties().forEach(
                entry -> bounds.put(entry.getKey(), entry.getValue().asText("")));
        return new Ha3ResourceProfile(
                root.path("profileId").asText(""), root.path("profileVersion").asText(""),
                workload.path("seed").asText(""), workload.path("workers").asInt(0),
                workload.path("durationSeconds").asInt(0),
                workload.path("restartAfterSeconds").asInt(0),
                host.path("minimumFreeHostMemoryBytes").asLong(0),
                host.path("hostMemoryReservationPercent").asInt(0),
                allocation.path("mode").asText(""),
                allocation.path("memoryLimitBytes").asLong(0),
                allocation.path("memorySwapLimitBytes").asLong(0),
                allocation.path("pidLimit").asLong(0),
                allocation.path("cpuQuota").path("timeQuotaMicrosPerPeriod").asLong(0),
                allocation.path("cpuQuota").path("periodMicros").asLong(0),
                jvm.path("heapOption").asText(""), jvm.path("collectorOption").asText(""),
                jvm.path("activeProcessorCountOption").asText(""),
                jvm.path("expectedJavaToolOptions").asText(""),
                observation.path("samplingIntervalSeconds").asLong(0), Map.copyOf(windows),
                Map.copyOf(bounds),
                "host-unrestricted".equals(allocation.path("mode").asText(""))
                        ? "host-unrestricted capacity characterization; not a comparison condition"
                        : "bounded-behavior characterization profile; not a comparison condition",
                false);
    }

    /** True when no CPU, memory, swap, or PID ceiling is imposed, which is the host-unrestricted case. */
    boolean limitsAbsent() {
        return memoryLimitBytes == 0 && memorySwapLimitBytes == 0 && pidLimit == 0
                && cpuQuotaMicros == 0;
    }

    /**
     * True when neither a heap ceiling nor a processor ceiling is imposed, so each JVM selects its
     * own heap, collector and thread ergonomics from the host. A declared processor ceiling counts
     * as an imposed ceiling: the reference service has no comparable option, so declaring one for
     * one product only measures throttled behaviour instead of a matched footprint.
     */
    boolean jvmDefaultsUnrestricted() {
        boolean heapUnrestricted = blank(heapOption) || "host-default".equals(heapOption);
        boolean processorsUnrestricted = blank(activeProcessorCountOption)
                || "unset".equals(activeProcessorCountOption);
        return heapUnrestricted && processorsUnrestricted;
    }

    /**
     * Declarations the requirement demands before a run may start. A blank measurement is a defect
     * in the profile, not a permission: an unrecorded multi-gibibyte heap is as uninterpretable as
     * a 192 MiB one.
     */
    List<String> missingDeclarations() {
        List<String> missing = new ArrayList<>();
        if (blank(identifier) || blank(version)) {
            missing.add("profile identity");
        }
        if (blank(workloadSeed) || workers <= 0 || durationSeconds <= 0) {
            missing.add("intended workload");
        }
        if (minimumFreeHostMemoryBytes <= 0 || hostMemoryReservationPercent <= 0) {
            missing.add("host capacity and minimum free host memory");
        }
        if (blank(allocationMode)) {
            missing.add("node allocation limits or their explicit absence");
        }
        if (windows.isEmpty() || windows.values().stream()
                .anyMatch(window -> window[1] <= window[0] || window[0] < 0)) {
            // Windows that cover no time, or cover the whole run, record nothing comparable.
            missing.add("observation windows");
        }
        if (acceptanceBounds.isEmpty() || acceptanceBounds.values().stream().allMatch(String::isBlank)) {
            missing.add("numerical acceptance bounds");
        }
        if (samplingIntervalSeconds <= 0) {
            missing.add("sampling cadence");
        }
        return List.copyOf(missing);
    }

    /**
     * Reasons why the declared host headroom cannot carry this profile, given live host facts.
     *
     * <p>Under absent limits each node may reserve about a quarter of host memory as heap plus an
     * unrecorded native and thread stack, so the run is rejected unless the free memory can offer
     * the full default-heap demand of all three nodes plus the declared reservation. A single
     * multi-gibibyte default heap on every node is exactly what the host-unrestricted condition
     * produces, and it must be declared and measured rather than assumed harmless.</p>
     */
    List<String> insufficientHeadroom(long hostMemoryTotalBytes, long hostMemoryAvailableBytes,
            long hostDefaultHeapBytes) {
        List<String> reasons = new ArrayList<>();
        if (hostMemoryTotalBytes <= 0 || hostMemoryAvailableBytes <= 0) {
            reasons.add("host memory facts unavailable");
            return List.copyOf(reasons);
        }
        if (hostMemoryAvailableBytes < minimumFreeHostMemoryBytes) {
            reasons.add("available host memory is below the declared minimum of "
                    + minimumFreeHostMemoryBytes + " bytes");
        }
        long reservation = hostMemoryTotalBytes / 100 * Math.max(hostMemoryReservationPercent, 0);
        if (limitsAbsent()) {
            long heapDemand = NODES * Math.max(hostDefaultHeapBytes, 0);
            if (hostDefaultHeapBytes <= 0) {
                reasons.add("host-default heap could not be resolved from a running process");
            } else if (hostMemoryAvailableBytes < heapDemand + reservation) {
                reasons.add("available host memory cannot offer three host-default heaps of "
                        + hostDefaultHeapBytes + " bytes plus the declared reservation");
            }
            return List.copyOf(reasons);
        }
        long imposed = NODES * memoryLimitBytes;
        if (hostMemoryTotalBytes < imposed + reservation) {
            reasons.add("declared per-node memory limit of " + memoryLimitBytes
                    + " bytes leaves no room for the declared host reservation");
        }
        return List.copyOf(reasons);
    }

    /** Window identifier covering an elapsed second, or a marker outside every declared window. */
    String windowAt(long elapsedSeconds) {
        return windows.entrySet().stream()
                .filter(entry -> elapsedSeconds >= entry.getValue()[0]
                        && elapsedSeconds <= entry.getValue()[1])
                .map(Map.Entry::getKey).findFirst().orElse("outside-declared-window");
    }

    Map<String, Object> manifestEntry() {
        Map<String, Object> profile = new LinkedHashMap<>();
        profile.put("profileId", identifier);
        profile.put("profileVersion", version);
        profile.put("declaredAs", declaredAs);
        profile.put("crossProductRatioPublishable", crossProductRatioPublishable);
        profile.put("allocationMode", allocationMode);
        profile.put("observedCgroupLimits", Map.of(
                "cpuQuotaMicrosPerPeriod", cpuQuotaMicros,
                "memoryLimitBytes", memoryLimitBytes,
                "memorySwapLimitBytes", memorySwapLimitBytes,
                "pidLimit", pidLimit));
        profile.put("limitsAbsent", limitsAbsent());
        profile.put("hostDefaultHeapBytesUnrestricted", limitsAbsent());
        profile.put("jvmPolicy", Map.of(
                "heapOption", heapOption,
                "garbageCollectorOption", collectorOption,
                "activeProcessorCountOption", activeProcessorCountOption,
                "expectedJavaToolOptions", expectedJavaToolOptions));
        profile.put("observationWindows", Map.copyOf(windows));
        profile.put("acceptanceBounds", Map.copyOf(acceptanceBounds));
        return Map.copyOf(profile);
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }
}
