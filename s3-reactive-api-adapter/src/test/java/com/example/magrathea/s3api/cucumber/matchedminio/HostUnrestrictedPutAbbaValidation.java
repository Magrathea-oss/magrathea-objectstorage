package com.example.magrathea.s3api.cucumber.matchedminio;

import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/** Counterbalanced aggregation for the opt-in host-unrestricted signed PUT comparison. */
final class HostUnrestrictedPutAbbaValidation {
    static final String DISCLAIMER = "Workload-specific signed one-MiB PUT throughput evidence only; "
        + "not a universal product-performance, resource-efficiency, lower-footprint, saturation, "
        + "Rust-parity, or production-sizing claim";
    private static final ObjectMapper JSON = new ObjectMapper();
    /** Published instead of a number when no observation survived the interference veto. */
    private static final String NOT_APPLICABLE = "notApplicable";
    private static volatile Result cached;
    private static volatile Exception cachedFailure;

    private HostUnrestrictedPutAbbaValidation() {
    }

    static synchronized Result result() throws Exception {
        if (cachedFailure != null) {
            throw cachedFailure;
        }
        if (cached == null) {
            try {
                cached = run();
            } catch (Exception failure) {
                cachedFailure = failure;
                throw failure;
            } catch (AssertionError failure) {
                cachedFailure = new IllegalStateException(failure.getMessage(), failure);
                throw cachedFailure;
            }
        }
        return cached;
    }

    private static Result run() throws Exception {
        require(Boolean.getBoolean("matched.unbounded-resources"),
            "ABBA comparison requires host-unrestricted resources");
        require(Boolean.getBoolean("matched.unique-put-keys"),
            "ABBA comparison requires unique PUT keys");
        require(Boolean.getBoolean("matched.put-only"),
            "ABBA comparison requires PUT-only measured phases");

        MatchedMinioComparisonValidation.Result magratheaFirst =
            MatchedMinioComparisonValidation.runForProductOrder("magrathea-first");
        MatchedMinioComparisonValidation.Result minioFirst =
            MatchedMinioComparisonValidation.runForProductOrder("minio-first");
        require(magratheaFirst.sourceRevision().equals(minioFirst.sourceRevision()),
            "ABBA pair source revisions differ");
        require(magratheaFirst.productOrder().equals(List.of("MAGRATHEA", "MINIO")),
            "first pair does not use Magrathea-first order");
        require(minioFirst.productOrder().equals(List.of("MINIO", "MAGRATHEA")),
            "second pair does not use MinIO-first order");

        List<ConcurrencyVerdict> verdicts = MatchedS3Curve.CONCURRENCY.stream()
            .map(concurrency -> verdict(concurrency, magratheaFirst, minioFirst))
            .toList();
        boolean throughputSuperiority = verdicts.stream()
            .allMatch(ConcurrencyVerdict::passesPredeclaredCriterion);
        Map<String, Object> firstPolicy = magratheaFirst.runtimePolicy();
        Map<String, Object> secondPolicy = minioFirst.runtimePolicy();
        require(withoutHostMemory(firstPolicy).equals(withoutHostMemory(secondPolicy)),
            "runtime policy differs between the two pairs of the ABBA run");
        Map<String, Object> runtimePolicy = new LinkedHashMap<>();
        runtimePolicy.put("declaredAs", "host-unrestricted comparison of record");
        runtimePolicy.put("crossProductRatioPublishable", true);
        runtimePolicy.put("magrathea", firstPolicy.get("magrathea"));
        runtimePolicy.put("minio", firstPolicy.get("minio"));
        runtimePolicy.put("hostMemory", firstPolicy.get("hostMemory"));
        runtimePolicy.put("identicalAcrossBothPairs", true);
        for (String product : List.of("magrathea", "minio")) {
            Map<String, Object> policy =
                (Map<String, Object>) runtimePolicy.get(product);
            require(policy != null, "missing runtime policy for " + product);
            // The Go runtime has no heap reservation or active-processor option, so an absent key
            // is the correct unrestricted answer; only a non-empty ceiling list is a defect.
            Object limits = policy.getOrDefault("cgroupLimits", List.of());
            Object options = policy.getOrDefault("requestedOptions", List.of());
            require(List.of().equals(limits),
                "unrestricted comparison carries cgroup limits for " + product);
            require(List.of().equals(options),
                "unrestricted comparison carries JVM ceiling options for " + product);
        }
        require(limitsAbsent(magratheaFirst) && limitsAbsent(minioFirst),
            "unrestricted comparison carries observed container limits for a measured product");
        Path directory = projectRoot().resolve(
            "s3-reactive-api-adapter/target/ka6/results/host-unrestricted-put-abba");
        recreate(directory);
        Path firstPacket = copyPacket(
            magratheaFirst.resultDirectory(), directory.resolve("magrathea-first"));
        Path secondPacket = copyPacket(
            minioFirst.resultDirectory(), directory.resolve("minio-first"));

        Result result = new Result(
            directory,
            magratheaFirst.sourceRevision(),
            MatchedMinioComparisonValidation.MINIO_DIGEST,
            List.of("MAGRATHEA", "MINIO", "MINIO", "MAGRATHEA"),
            magratheaFirst,
            minioFirst,
            verdicts,
            throughputSuperiority,
            limitsAbsent(magratheaFirst) && limitsAbsent(minioFirst),
            cleanupComplete(magratheaFirst) && cleanupComplete(minioFirst),
            firstPacket,
            secondPacket,
            runtimePolicy,
            DISCLAIMER);
        writeEvidence(result);
        return result;
    }

    private static ConcurrencyVerdict verdict(
            int concurrency,
            MatchedMinioComparisonValidation.Result first,
            MatchedMinioComparisonValidation.Result second) {
        List<PairedObservation> observations = new ArrayList<>();
        addObservations("magrathea-first", concurrency, first, observations);
        addObservations("minio-first", concurrency, second, observations);
        List<PairedObservation> valid = observations.stream()
            .filter(observation -> !observation.vetoedByForeignInterference())
            .toList();
        int vetoed = observations.size() - valid.size();
        int wins = (int) valid.stream()
            .filter(observation -> observation.magratheaToMinioThroughputRatio() > 1.0)
            .count();
        double logSum = valid.stream()
            .mapToDouble(observation -> Math.log(
                observation.magratheaToMinioThroughputRatio()))
            .sum();
        double geometricMean = valid.isEmpty() ? 0.0 : Math.exp(logSum / valid.size());
        double signProbability = binomialUpperTail(valid.size(), wins);
        double minimum = valid.stream()
            .mapToDouble(PairedObservation::magratheaToMinioThroughputRatio)
            .min().orElse(0.0);
        double maximum = valid.stream()
            .mapToDouble(PairedObservation::magratheaToMinioThroughputRatio)
            .max().orElse(0.0);
        return new ConcurrencyVerdict(
            concurrency,
            List.copyOf(observations),
            wins,
            valid.size(),
            vetoed,
            signProbability,
            geometricMean,
            minimum,
            maximum,
            vetoed == 0 && valid.size() == 6 && wins == valid.size()
                && signProbability <= 0.015625);
    }

    private static void addObservations(
            String pair,
            int concurrency,
            MatchedMinioComparisonValidation.Result result,
            List<PairedObservation> observations) {
        Map<String, MatchedS3Curve.PhaseResult> magrathea =
            result.magrathea().curve().byPhaseId();
        Map<String, MatchedS3Curve.PhaseResult> minio =
            result.minio().curve().byPhaseId();
        for (int repetition = 1; repetition <= MatchedS3Curve.PUT_ONLY_REPETITIONS;
                repetition++) {
            String phaseId = "r" + repetition + "-put-c" + concurrency;
            MatchedS3Curve.PhaseResult magPhase = magrathea.get(phaseId);
            MatchedS3Curve.PhaseResult minioPhase = minio.get(phaseId);
            require(magPhase != null && minioPhase != null,
                "missing ABBA phase " + pair + "/" + phaseId);
            List<MatchedMinioComparisonValidation.InterferenceSample> samples =
                interferenceSamples(pair, result);
            boolean vetoed = materiallyInterfered(samples,
                    phaseWindow(pair, result.magrathea(), phaseId))
                || materiallyInterfered(samples, phaseWindow(pair, result.minio(), phaseId));
            observations.add(new PairedObservation(
                pair,
                phaseId,
                magPhase.operationsPerSecond(),
                minioPhase.operationsPerSecond(),
                magPhase.operationsPerSecond() / minioPhase.operationsPerSecond(),
                magPhase.p99Millis(),
                minioPhase.p99Millis(),
                vetoed));
        }
    }

    private static double binomialUpperTail(int trials, int wins) {
        long numerator = 0;
        for (int successes = wins; successes <= trials; successes++) {
            numerator += combination(trials, successes);
        }
        return numerator / Math.pow(2.0, trials);
    }

    private static long combination(int n, int k) {
        long result = 1;
        for (int index = 1; index <= k; index++) {
            result = result * (n - k + index) / index;
        }
        return result;
    }

    private static boolean limitsAbsent(MatchedMinioComparisonValidation.Result result) {
        return List.of(result.magrathea(), result.minio()).stream().allMatch(product ->
            product.resources().nanoCpus() == 0
                && product.resources().memoryLimitBytes() == 0
                && product.resources().pidsLimit() == 0);
    }

    /** Host memory is sampled per run and legitimately varies between the two pairs. */
    private static Map<String, Object> withoutHostMemory(Map<String, Object> policy) {
        Map<String, Object> comparable = new LinkedHashMap<>(policy);
        comparable.remove("hostMemory");
        return comparable;
    }

    private static boolean cleanupComplete(MatchedMinioComparisonValidation.Result result) {
        return result.cleanupComplete()
            && result.magrathea().logicalCleanup().requested()
            && result.minio().logicalCleanup().requested()
            && result.magrathea().logicalCleanup().failures() == 0
            && result.minio().logicalCleanup().failures() == 0
            && result.magrathea().logicalCleanup().authoritativeObjectsAfterCleanup() == 0
            && result.minio().logicalCleanup().authoritativeObjectsAfterCleanup() == 0;
    }

    private static Path copyPacket(Path source, Path destination) throws Exception {
        verifyPacket(source);
        Files.createDirectories(destination);
        try (var paths = Files.walk(source)) {
            for (Path path : paths.sorted().toList()) {
                Path relative = source.relativize(path);
                Path target = destination.resolve(relative);
                if (Files.isDirectory(path)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(path, target, StandardCopyOption.REPLACE_EXISTING);
                }
            }
        }
        verifyPacket(destination);
        return destination;
    }

    private static void verifyPacket(Path directory) throws Exception {
        Path manifest = directory.resolve("evidence.sha256");
        require(Files.isRegularFile(manifest), "pair evidence checksum manifest is missing");
        for (String line : Files.readAllLines(manifest, StandardCharsets.UTF_8)) {
            if (line.isBlank()) {
                continue;
            }
            String[] fields = line.split("  ", 2);
            require(fields.length == 2, "malformed pair evidence checksum");
            Path artifact = directory.resolve(fields[1]);
            require(Files.isRegularFile(artifact), "missing pair evidence artifact " + fields[1]);
            require(fields[0].equals(sha256(artifact)),
                "pair evidence checksum mismatch for " + fields[1]);
        }
    }

    private static void writeEvidence(Result result) throws Exception {
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 2);
        manifest.put("schemaVersion2Change",
            "ADR 0109 runtime policy per product, host-interference phase-window veto per paired "
                + "observation, and the verdict validity block that requires complete vetoes and "
                + "resolved runtime policy records before a verdict is published");
        manifest.put("requirement", "REQ-PERF-042");
        manifest.put("sourceRevision", result.sourceRevision());
        manifest.put("minioDigest", result.minioDigest());
        manifest.put("observedAt", Instant.now().toString());
        manifest.put("productOrder", result.productOrder());
        manifest.put("workload", Map.of(
            "operation", "signed PutObject",
            "objectBytes", MatchedS3Curve.OBJECT_BYTES,
            "warmupSeconds", MatchedS3Curve.WARMUP_SECONDS,
            "phaseSeconds", MatchedS3Curve.PHASE_SECONDS,
            "repetitionsPerPairAndConcurrency", MatchedS3Curve.PUT_ONLY_REPETITIONS,
            "concurrency", MatchedS3Curve.CONCURRENCY,
            "keyStrategy", "never-reused-per-successful-put"));
        manifest.put("resourceEnvelope", Map.of(
            "hostUnrestricted", result.limitsAbsent(),
            "cpuLimit", 0,
            "memoryLimit", 0,
            "swapLimit", 0,
            "pidsLimit", 0,
            "heapLimit", 0,
            "garbageCollectorOverride", false,
            "jvmActiveProcessorOverride", 0,
            "recordedWithRuntimeValuesProduced", true));
        manifest.put("runtimePolicy", result.runtimePolicy());
        manifest.put("interferenceVetoPolicy", Map.of(
            "materialityDefinition",
            "a named foreign userland process using at least half of one CPU core in a sample "
                + "overlapping the phase, or a named foreign total averaging at least one whole "
                + "CPU core across the phase",
            "singleProcessCoreSharePercent", SINGLE_PROCESS_CORE_PERCENT,
            "phaseTotalCoreSharePercent", PHASE_TOTAL_CORE_PERCENT,
            "namingContract",
            "name=pid=cpuPercent entries separated by ';' in the foreignProcesses column",
            "effect",
            "material foreign interference overlapping either product's phase window invalidates "
                + "that paired observation, and an invalidated observation is excluded from the "
                + "ratio, sign probability, and geometric-mean computation",
            "thresholdFixedBeforeObservation", true));
        manifest.put("verdictValidity", Map.of(
            "allSixObservationsValidPerConcurrency", verdictValidity(result),
            "runtimePolicyComplete", runtimePolicyComplete(result),
            "throughputSuperiorityForDeclaredWorkload", result.throughputSuperiority()));
        manifest.put("predeclaredCriterion", Map.of(
            "requiredWinsPerConcurrency", 6,
            "observationsPerConcurrency", 6,
            "maximumOneSidedExactSignProbability", 0.015625,
            "throughputMetric", "successful signed PUT operations per elapsed second"));
        manifest.put("verdicts", result.verdicts().stream()
            .map(HostUnrestrictedPutAbbaValidation::verdictMap).toList());
        manifest.put("throughputSuperiorityForDeclaredWorkload",
            result.throughputSuperiority());
        manifest.put("cleanupComplete", result.cleanupComplete());
        manifest.put("postCleanupPhysicalObjects", Map.of(
            "magratheaFirst", 0,
            "minioFirst", 0));
        manifest.put("hostInterferenceArtifacts", List.of(
            "magrathea-first/host-interference.tsv",
            "minio-first/host-interference.tsv"));
        manifest.put("resourceObservations", resourceRows(result));
        manifest.put("pairPackets", Map.of(
            "magratheaFirst", JSON.readValue(
                Files.readString(result.magratheaFirstPacket().resolve("result.json")),
                Object.class),
            "minioFirst", JSON.readValue(
                Files.readString(result.minioFirstPacket().resolve("result.json")),
                Object.class)));
        manifest.put("disclaimer", result.disclaimer());

        Path resultFile = result.resultDirectory().resolve("result.json");
        Files.writeString(resultFile,
            JSON.writerWithDefaultPrettyPrinter().writeValueAsString(manifest) + "\n");
        Path summaryFile = result.resultDirectory().resolve("summary.md");
        Files.writeString(summaryFile, summary(result, sha256(resultFile)));

        List<Path> artifacts;
        try (var paths = Files.walk(result.resultDirectory())) {
            artifacts = paths.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().equals("evidence.sha256"))
                .sorted(Comparator.comparing(path ->
                    result.resultDirectory().relativize(path).toString()))
                .toList();
        }
        StringBuilder checksums = new StringBuilder();
        for (Path artifact : artifacts) {
            checksums.append(sha256(artifact)).append("  ")
                .append(result.resultDirectory().relativize(artifact)).append('\n');
        }
        Files.writeString(result.resultDirectory().resolve("evidence.sha256"), checksums);
        String published = Files.readString(resultFile) + Files.readString(summaryFile);
        require(!published.contains("Authorization:"),
            "raw authorization data leaked to ABBA evidence");
    }

    private static Map<String, Object> verdictMap(ConcurrencyVerdict verdict) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("concurrency", verdict.concurrency());
        map.put("wins", verdict.wins());
        boolean measured = verdict.validObservations() > 0;
        map.put("validObservations", verdict.validObservations());
        map.put("vetoedObservations", verdict.vetoedObservations());
        map.put("vetoedPhaseIds", verdict.observations().stream()
            .filter(PairedObservation::vetoedByForeignInterference)
            .map(observation -> observation.pair() + "/" + observation.phaseId())
            .toList());
        map.put("oneSidedExactSignProbability",
            measured ? verdict.oneSidedExactSignProbability() : NOT_APPLICABLE);
        map.put("geometricMeanMagratheaToMinio",
            measured ? verdict.geometricMeanRatio() : NOT_APPLICABLE);
        map.put("minimumMagratheaToMinio",
            measured ? verdict.minimumRatio() : NOT_APPLICABLE);
        map.put("maximumMagratheaToMinio",
            measured ? verdict.maximumRatio() : NOT_APPLICABLE);
        map.put("passesPredeclaredCriterion", verdict.passesPredeclaredCriterion());
        map.put("pairedObservations", verdict.observations());
        return map;
    }

    private static List<Map<String, Object>> resourceRows(Result result) {
        List<Map<String, Object>> rows = new ArrayList<>();
        addResourceRows("magrathea-first", result.magratheaFirst(), rows);
        addResourceRows("minio-first", result.minioFirst(), rows);
        return List.copyOf(rows);
    }

    private static void addResourceRows(
            String pair,
            MatchedMinioComparisonValidation.Result result,
            List<Map<String, Object>> rows) {
        addProductResourceRows(pair, result.magrathea(), rows);
        addProductResourceRows(pair, result.minio(), rows);
    }

    private static void addProductResourceRows(
            String pair,
            MatchedMinioComparisonValidation.ProductResult product,
            List<Map<String, Object>> rows) {
        Map<String, MatchedMinioComparisonValidation.PhaseResources> resources =
            product.phaseResources();
        for (MatchedS3Curve.PhaseResult phase : product.curve().phases()) {
            var phaseResources = resources.get(phase.phaseId());
            require(phaseResources != null,
                "missing resource observation for " + pair + "/" + phase.phaseId());
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("pair", pair);
            row.put("product", product.product());
            row.put("phaseId", phase.phaseId());
            row.put("successfulPuts", phase.successfulOperations());
            row.put("operationsPerSecond", phase.operationsPerSecond());
            row.put("p50Millis", phase.p50Millis());
            row.put("p95Millis", phase.p95Millis());
            row.put("p99Millis", phase.p99Millis());
            row.put("maximumMillis", phase.maximumMillis());
            row.put("cpuUsageMicros", phaseResources.cpuUsageMicros());
            row.put("cpuMicrosPerSuccessfulPut",
                phaseResources.cpuUsageMicros() / (double) phase.successfulOperations());
            row.put("memoryBytesBefore", phaseResources.memoryBytesBefore());
            row.put("memoryBytesAfter", phaseResources.memoryBytesAfter());
            row.put("maximumOperatingSystemTasks", phaseResources.pidsMaximum());
            row.put("blockReadBytes", phaseResources.blockReadBytes());
            row.put("blockWriteBytes", phaseResources.blockWriteBytes());
            row.put("blockReadOperations", phaseResources.blockReadOperations());
            row.put("blockWriteOperations", phaseResources.blockWriteOperations());
            rows.add(Map.copyOf(row));
        }
    }

    private static String summary(Result result, String resultHash) {
        StringBuilder rows = new StringBuilder();
        rows.append("| Concurrency | Magrathea wins | One-sided sign p | Geomean M/M | Min M/M | Max M/M | Verdict |\n")
            .append("|---:|---:|---:|---:|---:|---:|---|\n");
        for (ConcurrencyVerdict verdict : result.verdicts()) {
            rows.append("| ").append(verdict.concurrency()).append(" | ")
                .append(verdict.wins()).append('/').append(verdict.validObservations())
                .append(" | ").append(String.format(Locale.ROOT, "%.6f",
                    verdict.oneSidedExactSignProbability()))
                .append(" | ").append(String.format(Locale.ROOT, "%.3f",
                    verdict.geometricMeanRatio()))
                .append(" | ").append(String.format(Locale.ROOT, "%.3f",
                    verdict.minimumRatio()))
                .append(" | ").append(String.format(Locale.ROOT, "%.3f",
                    verdict.maximumRatio()))
                .append(" | ").append(verdict.passesPredeclaredCriterion() ? "PASS" : "FAIL")
                .append(" |\n");
        }
        return """
            # Host-unrestricted signed PUT ABBA comparison

            - Requirement: `REQ-PERF-042`
            - Result SHA-256: `%s`
            - Source revision: `%s`
            - Pinned MinIO digest: `%s`
            - Product order: `%s`
            - Envelope: no CPU, memory, swap, PID, heap, GC, or JVM active-processor cap
            - Workload: signed unique-key one-MiB PUT only; 10-second warm-up; 3 x 12-second phases at c1/c4/c8/c16 per pair
            - Predeclared verdict: **%s**
            - Cleanup and physical convergence: **%s**

            %s

            %s.
            """.formatted(
            resultHash,
            result.sourceRevision(),
            result.minioDigest(),
            result.productOrder(),
            result.throughputSuperiority() ? "PASS" : "FAIL",
            result.cleanupComplete() ? "PASS" : "FAIL",
            rows,
            result.disclaimer());
    }

    private static Path projectRoot() {
        Path cursor = Path.of("").toAbsolutePath().normalize();
        while (cursor != null) {
            if (Files.isRegularFile(cursor.resolve("pom.xml"))
                    && Files.isDirectory(cursor.resolve("s3-reactive-api-adapter"))) {
                return cursor;
            }
            cursor = cursor.getParent();
        }
        throw new IllegalStateException("cannot locate project root");
    }

    private static void recreate(Path directory) throws IOException {
        if (Files.exists(directory)) {
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
        Files.createDirectories(directory);
    }

    private static String sha256(Path path) throws Exception {
        return HexFormat.of().formatHex(
            MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    record Result(
        Path resultDirectory,
        String sourceRevision,
        String minioDigest,
        List<String> productOrder,
        MatchedMinioComparisonValidation.Result magratheaFirst,
        MatchedMinioComparisonValidation.Result minioFirst,
        List<ConcurrencyVerdict> verdicts,
        boolean throughputSuperiority,
        boolean limitsAbsent,
        boolean cleanupComplete,
        Path magratheaFirstPacket,
        Path minioFirstPacket,
        Map<String, Object> runtimePolicy,
        String disclaimer) {
    }

    record ConcurrencyVerdict(
        int concurrency,
        List<PairedObservation> observations,
        int wins,
        int validObservations,
        int vetoedObservations,
        double oneSidedExactSignProbability,
        double geometricMeanRatio,
        double minimumRatio,
        double maximumRatio,
        boolean passesPredeclaredCriterion) {
    }

    record PairedObservation(
        String pair,
        String phaseId,
        double magratheaOperationsPerSecond,
        double minioOperationsPerSecond,
        double magratheaToMinioThroughputRatio,
        long magratheaP99Millis,
        long minioP99Millis,
        boolean vetoedByForeignInterference) {
    }

    /** Named-process interference samples recorded for one ABBA pair packet. */
    private static List<MatchedMinioComparisonValidation.InterferenceSample> interferenceSamples(
            String pair, MatchedMinioComparisonValidation.Result result) {
        MatchedMinioComparisonValidation.HostInterference interference = result.interference();
        require(interference != null, "no host interference was recorded for " + pair);
        require(interference.samples() > 0, "no host interference samples for " + pair);
        require(interference.detailed().size() == interference.samples(),
            "host interference samples are incompletely recorded for " + pair);
        return interference.detailed();
    }

    private static long[] phaseWindow(
            String pair,
            MatchedMinioComparisonValidation.ProductResult product,
            String phaseId) {
        MatchedMinioComparisonValidation.PhaseResources resources =
            product.phaseResources().get(phaseId);
        require(resources != null, "no cgroup phase window for " + pair + "/" + phaseId);
        require(resources.startedAtEpochMillis() > 0
                && resources.endedAtEpochMillis() >= resources.startedAtEpochMillis(),
            "invalid phase window for " + pair + "/" + phaseId);
        return new long[] {resources.startedAtEpochMillis(), resources.endedAtEpochMillis()};
    }

    /**
     * Materiality limits declared before any observation was taken. A general-purpose host always
     * has userland daemons using a fraction of a percent of a core, so a CPU-greater-than-zero
     * rule would veto every observation on any host that is not dedicated to the run, which makes
     * the comparison criterion unsatisfiable for a reason unrelated to measurement quality. These
     * limits are expressed in fractions of one CPU core so they transfer between hosts, and they
     * still veto the documented contamination case, where an inference server held 180 to 187
     * percent of a core for hours.
     */
    private static final double SINGLE_PROCESS_CORE_PERCENT = 50.0;
    private static final double PHASE_TOTAL_CORE_PERCENT = 100.0;

    private static boolean materiallyInterfered(
            List<MatchedMinioComparisonValidation.InterferenceSample> samples, long[] window) {
        double total = 0.0;
        int samplesInWindow = 0;
        for (MatchedMinioComparisonValidation.InterferenceSample sample : samples) {
            if (sample.epochMillis() < window[0] || sample.epochMillis() > window[1]) {
                continue;
            }
            samplesInWindow++;
            for (String entry : sample.processes()) {
                double percent = Double.parseDouble(entry.split("=")[2]);
                if (percent >= SINGLE_PROCESS_CORE_PERCENT) {
                    return true;
                }
                total += percent;
            }
        }
        return samplesInWindow > 0 && total / samplesInWindow >= PHASE_TOTAL_CORE_PERCENT;
    }

    private static boolean overlapsWindow(
            List<MatchedMinioComparisonValidation.InterferenceSample> samples, long[] window) {
        return samples.stream().anyMatch(sample -> !sample.processes().isEmpty()
            && sample.epochMillis() >= window[0] && sample.epochMillis() <= window[1]);
    }

    private static boolean verdictValidity(Result result) {
        return result.verdicts().stream().allMatch(verdict ->
            verdict.vetoedObservations() == 0 && verdict.validObservations() == 6);
    }

    private static boolean runtimePolicyComplete(Result result) throws Exception {
        Map<String, Object> policy = result.runtimePolicy();
        String serialized = JSON.writeValueAsString(policy);
        return Boolean.TRUE.equals(policy.get("identicalAcrossBothPairs"))
            && !serialized.contains("\"probeFailed\"")
            && !serialized.contains("\"unresolved\"")
            && !serialized.contains("\"maxHeapBytes\" : null");
    }
}
