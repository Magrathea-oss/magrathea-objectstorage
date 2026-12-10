package com.example.magrathea.bootstrap.ha3webclient;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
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
        int schemaVersion,
        String identifier,
        String version,
        String composeFile,
        String volumeNamePrefix,
        String sourceSha256,
        String workloadSeed,
        int workers,
        int durationSeconds,
        int restartAfterSeconds,
        long minimumFreeHostMemoryBytes,
        String allocationMode,
        long memoryLimitBytes,
        long memorySwapLimitBytes,
        long pidLimit,
        long cpuQuotaMicros,
        long cpuPeriodMicros,
        String cpuSet,
        String heapOption,
        String collectorOption,
        String activeProcessorCountOption,
        String expectedJavaToolOptions,
        int cgroupVersion,
        long samplingIntervalSeconds,
        double minimumHeadroomRatio,
        double maximumWindowMemoryGrowthRatio,
        long maximumRetainedTaskGrowth,
        long maximumConvergenceSeconds,
        Map<String, long[]> windows,
        Map<String, String> acceptanceBounds,
        String declaredAs,
        boolean crossProductRatioPublishable) {

    /** Versioned profile source, copied into the evidence directory by the soak runner. */
    static final String SOURCE_RESOURCE = "deploy/ha3/ha3-soak-resource-profile.json";

    private static final ObjectMapper JSON = new ObjectMapper();

    static Ha3ResourceProfile load(Path projectRoot) throws IOException {
        Path source = projectRoot.resolve(SOURCE_RESOURCE);
        if (!Files.isRegularFile(source)) {
            throw new IOException("HA capacity profile is missing: " + SOURCE_RESOURCE
                    + "; a soak run without a predeclared profile has no acceptance bounds");
        }
        byte[] sourceBytes = Files.readAllBytes(source);
        JsonNode root = JSON.readTree(sourceBytes);
        JsonNode deployment = root.path("deployment");
        JsonNode acceptance = root.path("acceptanceBounds");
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
                root.path("schemaVersion").asInt(0),
                root.path("profileId").asText(""), root.path("profileVersion").asText(""),
                deployment.path("composeFile").asText(""),
                deployment.path("volumeNamePrefix").asText(""),
                java.util.HexFormat.of().formatHex(sha256(sourceBytes)),
                workload.path("seed").asText(""), workload.path("workers").asInt(0),
                workload.path("durationSeconds").asInt(0),
                workload.path("restartAfterSeconds").asInt(0),
                host.path("minimumFreeHostMemoryBytes").asLong(0),
                allocation.path("cpuQuota").path("mode")
                        .asText(allocation.path("mode").asText("")),
                allocation.path("memoryLimitBytes").asLong(-1),
                allocation.path("memorySwapLimitBytes").asLong(-1),
                allocation.path("pidLimit").asLong(-1),
                allocation.path("cpuQuota").path("timeQuotaMicrosPerPeriod").asLong(-1),
                allocation.path("cpuQuota").path("periodMicros").asLong(-1),
                allocation.path("cpuSet").asText("UNDECLARED"),
                jvm.path("heapOption").asText(""), jvm.path("collectorOption").asText(""),
                jvm.path("activeProcessorCountOption").asText(""),
                jvm.path("expectedJavaToolOptions").asText("UNDECLARED"),
                observation.path("cgroupVersion").asInt(0),
                observation.path("samplingIntervalSeconds").asLong(0),
                acceptance.path("minimumHeadroomRatio").asDouble(0),
                acceptance.path("maximumWindowMemoryGrowthRatio").asDouble(0),
                acceptance.path("maximumRetainedTaskGrowth").asLong(-1),
                acceptance.path("maximumConvergenceSeconds").asLong(0),
                Map.copyOf(windows), Map.copyOf(bounds),
                "host-unrestricted".equals(allocation.path("cpuQuota").path("mode")
                                .asText(allocation.path("mode").asText("")))
                        ? "host-unrestricted capacity characterization; not a comparison condition"
                        : "bounded-behavior characterization profile; not a comparison condition",
                false);
    }

    /** True when no CPU, memory, swap, or PID ceiling is imposed, which is the host-unrestricted case. */
    boolean limitsAbsent() {
        return memoryLimitBytes == 0 && memorySwapLimitBytes == 0 && pidLimit == 0
                && cpuQuotaMicros == 0 && cpuSet.isBlank();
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
        if (schemaVersion != 1 || blank(identifier) || blank(version)) {
            missing.add("supported versioned profile identity");
        }
        if (blank(workloadSeed) || workers != 8 || durationSeconds != 900
                || restartAfterSeconds <= 0 || restartAfterSeconds >= durationSeconds) {
            missing.add("the declared eight-worker 900-second workflow and node restart point");
        }
        if (minimumFreeHostMemoryBytes <= 0 || minimumHeadroomRatio <= 0) {
            missing.add("host capacity, minimum free memory and headroom");
        }
        if (blank(allocationMode)) {
            missing.add("node allocation limits or their explicit absence");
        }
        if ("UNDECLARED".equals(cpuSet)) {
            missing.add("node CPU-set limits or their explicit absence");
        }
        if (memoryLimitBytes < 0 || memorySwapLimitBytes < 0 || pidLimit < 0
                || cpuQuotaMicros < 0 || cpuPeriodMicros <= 0) {
            missing.add("explicit cgroup memory, swap, PID and CPU quota declarations");
        }
        if (blank(heapOption) || blank(collectorOption) || blank(activeProcessorCountOption)
                || "UNDECLARED".equals(expectedJavaToolOptions)) {
            missing.add("explicit JVM heap, collector, processor and argument policy");
        }
        if (blank(composeFile) || blank(volumeNamePrefix)
                || !volumeNamePrefix.matches("[A-Za-z0-9][A-Za-z0-9_.-]{2,45}")) {
            missing.add("isolated deployment and valid disposable volume namespace");
        }
        if (sourceSha256.length() != 64) {
            missing.add("SHA-256 profile identity");
        }
        if (!observationWindowsCoverRun()) {
            // Windows that cover no time, or cover the whole run, record nothing comparable.
            missing.add("observation windows");
        }
        if (acceptanceBounds.isEmpty() || minimumHeadroomRatio <= 0 || minimumHeadroomRatio >= 1
                || maximumWindowMemoryGrowthRatio <= 1 || maximumRetainedTaskGrowth < 0
                || maximumConvergenceSeconds <= 0
                || !acceptanceBounds.containsKey("throughputComparisonPublished")
                || !acceptanceBounds.containsKey("memoryGrowthAppliesTo")) {
            missing.add("complete numerical cgroup-memory, headroom, task and convergence bounds");
        }
        if (cgroupVersion != 2) {
            missing.add("supported cgroup v2 observation mode");
        }
        if (samplingIntervalSeconds <= 0) {
            missing.add("sampling cadence");
        }
        return List.copyOf(missing);
    }

    /**
     * Reasons why the declared host headroom cannot carry this cgroup-observable soak profile,
     * given host memory facts captured before startup. JVM heap and native-memory measurements are
     * explicitly assigned to SB-27 by the accepted A scope decision; they are not guessed here.
     */
    List<String> insufficientHeadroom(long hostMemoryTotalBytes, long hostMemoryAvailableBytes) {
        List<String> reasons = new ArrayList<>();
        if (hostMemoryTotalBytes <= 0 || hostMemoryAvailableBytes <= 0) {
            reasons.add("host memory facts unavailable");
            return List.copyOf(reasons);
        }
        if (hostMemoryAvailableBytes < minimumFreeHostMemoryBytes) {
            reasons.add("available host memory is below the declared minimum of "
                    + minimumFreeHostMemoryBytes + " bytes");
        }
        double headroom = (double) hostMemoryAvailableBytes / hostMemoryTotalBytes;
        if (headroom < minimumHeadroomRatio) {
            reasons.add("available host memory headroom " + headroom
                    + " is below the predeclared minimum ratio " + minimumHeadroomRatio);
        }
        return List.copyOf(reasons);
    }

    /** Verify ordered, contiguous, non-overlapping windows cover the full declared soak duration. */
    private boolean observationWindowsCoverRun() {
        if (!windows.keySet().equals(java.util.Set.of("startup",
                "steady-state-before-restart", "node-b-restart", "post-recovery"))) return false;
        List<long[]> ordered = windows.values().stream()
                .sorted(java.util.Comparator.comparingLong(window -> window[0])).toList();
        if (ordered.isEmpty() || ordered.get(0)[0] != 0
                || ordered.get(ordered.size() - 1)[1] != durationSeconds) return false;
        long expectedStart = 0;
        for (long[] window : ordered) {
            if (window[0] != expectedStart || window[1] <= window[0]) return false;
            if (samplingIntervalSeconds > 0 && (window[0] % samplingIntervalSeconds != 0
                    || window[1] % samplingIntervalSeconds != 0)) return false;
            expectedStart = window[1];
        }
        long[] startup = windows.get("startup");
        long[] steady = windows.get("steady-state-before-restart");
        long[] restart = windows.get("node-b-restart");
        long[] recovery = windows.get("post-recovery");
        return expectedStart == durationSeconds
                && startup[0] == 0 && startup[1] == steady[0]
                && steady[1] == restartAfterSeconds
                && restart[0] == restartAfterSeconds
                && restart[1] - restart[0] >= maximumConvergenceSeconds
                && restart[1] == recovery[0]
                && recovery[1] == durationSeconds;
    }

    /** Window identifier covering an elapsed second, or a marker outside every declared window. */
    String windowAt(long elapsedSeconds) {
        return windows.entrySet().stream()
                .filter(entry -> elapsedSeconds >= entry.getValue()[0]
                        && (elapsedSeconds < entry.getValue()[1]
                            || elapsedSeconds == durationSeconds
                                && entry.getValue()[1] == durationSeconds))
                .map(Map.Entry::getKey).findFirst().orElse("outside-declared-window");
    }

    /** Facts captured from the host and backing filesystem before the packaged cluster starts. */
    record HostFacts(int effectiveCpuCount, long memoryTotalBytes, long memoryAvailableBytes,
            long swapTotalBytes, long swapFreeBytes, String filesystemName, String filesystemType,
            long filesystemTotalBytes, long filesystemUsableBytes) {
        Map<String, Object> manifestEntry() {
            return Map.of(
                    "effectiveCpuCount", effectiveCpuCount,
                    "memoryTotalBytes", memoryTotalBytes,
                    "memoryAvailableBytes", memoryAvailableBytes,
                    "swapTotalBytes", swapTotalBytes,
                    "swapFreeBytes", swapFreeBytes,
                    "filesystemName", filesystemName,
                    "filesystemType", filesystemType,
                    "filesystemTotalBytes", filesystemTotalBytes,
                    "filesystemUsableBytes", filesystemUsableBytes);
        }
    }

    static HostFacts captureHostFacts(Path projectRoot) throws IOException {
        Map<String, Long> memory = new LinkedHashMap<>();
        for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
            int separator = line.indexOf(':');
            if (separator < 0) continue;
            String key = line.substring(0, separator).trim();
            String value = line.substring(separator + 1).trim();
            if (value.endsWith("kB")) {
                String number = value.substring(0, value.length() - 2).trim();
                if (number.chars().allMatch(Character::isDigit)) {
                    memory.put(key, Long.parseLong(number) * 1024L);
                }
            }
        }
        FileStore store = Files.getFileStore(projectRoot);
        return new HostFacts(Runtime.getRuntime().availableProcessors(),
                memory.getOrDefault("MemTotal", -1L), memory.getOrDefault("MemAvailable", -1L),
                memory.getOrDefault("SwapTotal", -1L), memory.getOrDefault("SwapFree", -1L),
                store.name(), store.type(), store.getTotalSpace(), store.getUsableSpace());
    }

    List<String> insufficientHeadroom(HostFacts host) {
        List<String> reasons = insufficientHeadroom(host.memoryTotalBytes(), host.memoryAvailableBytes());
        List<String> all = new ArrayList<>(reasons);
        if (host.effectiveCpuCount() <= 0 || host.swapTotalBytes() < 0 || host.swapFreeBytes() < 0
                || host.filesystemTotalBytes() <= 0 || host.filesystemUsableBytes() <= 0
                || blank(host.filesystemName()) || blank(host.filesystemType())) {
            all.add("required CPU, swap, filesystem or backing-device facts are unavailable");
        }
        return List.copyOf(all);
    }

    Path writeRunArtifact(Path projectRoot, HostFacts host, String runId,
            Ha3SoakValidation.SourceIdentity sourceIdentity) throws IOException {
        Path source = projectRoot.resolve(SOURCE_RESOURCE);
        Path artifact = projectRoot.resolve("target/ep10/production-ha/evidence/ha3-soak/resource-profile.json");
        Files.createDirectories(artifact.getParent());
        Map<String, Object> runProfile = new LinkedHashMap<>();
        runProfile.put("sourceProfile", JSON.readTree(Files.readAllBytes(source)));
        runProfile.put("profileSha256", sourceSha256);
        runProfile.put("sourceRevision", sourceIdentity.revision());
        runProfile.put("sourceManifestSha256", sourceIdentity.manifestSha256());
        runProfile.put("hostFactsAtPreflight", host.manifestEntry());
        runProfile.put("isolatedDeployment", Map.of(
                "composeProjectName", "magrathea-ha3-soak-" + runId,
                "volumeNamePrefix", volumeNamePrefix + "-" + runId,
                "composeFile", composeFile));
        runProfile.put("observedAt", java.time.Instant.now().toString());
        JSON.writeValue(artifact.toFile(), runProfile);
        return artifact;
    }

    Map<String, Object> manifestEntry() {
        Map<String, Object> profile = new LinkedHashMap<>();
        profile.put("profileId", identifier);
        profile.put("profileVersion", version);
        profile.put("profileSourceSha256", sourceSha256);
        profile.put("composeFile", composeFile);
        profile.put("volumeNamePrefix", volumeNamePrefix);
        profile.put("declaredAs", declaredAs);
        profile.put("crossProductRatioPublishable", crossProductRatioPublishable);
        profile.put("allocationMode", allocationMode);
        profile.put("observedCgroupLimits", Map.of(
                "cpuQuotaMicrosPerPeriod", cpuQuotaMicros,
                "cpuSet", cpuSet,
                "memoryLimitBytes", memoryLimitBytes,
                "memorySwapLimitBytes", memorySwapLimitBytes,
                "pidLimit", pidLimit));
        profile.put("limitsAbsent", limitsAbsent());
        profile.put("jvmHeapNativeObservability", "tracked under SB-27; not asserted by this cgroup-observable soak");
        profile.put("jvmPolicy", Map.of(
                "heapOption", heapOption,
                "garbageCollectorOption", collectorOption,
                "activeProcessorCountOption", activeProcessorCountOption,
                "expectedJavaToolOptions", expectedJavaToolOptions));
        profile.put("cgroupVersion", cgroupVersion);
        profile.put("observationWindows", Map.copyOf(windows));
        profile.put("acceptanceBounds", Map.of(
                "minimumHeadroomRatio", minimumHeadroomRatio,
                "maximumWindowMemoryGrowthRatio", maximumWindowMemoryGrowthRatio,
                "maximumRetainedTaskGrowth", maximumRetainedTaskGrowth,
                "maximumConvergenceSeconds", maximumConvergenceSeconds,
                "sourceDeclarations", Map.copyOf(acceptanceBounds)));
        return Map.copyOf(profile);
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("Java runtime does not provide SHA-256", impossible);
        }
    }

    private static boolean blank(String value) {
        return value == null || value.isBlank();
    }
}
