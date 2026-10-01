package com.example.magrathea.bootstrap.ha3webclient;

import tools.jackson.databind.ObjectMapper;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Deterministic signed fixed-HA3 soak validator.
 *
 * <p>This is a bounded capacity/regression harness, not a benchmark or sizing tool.</p>
 */
final class Ha3SoakValidation {
    static final String SEED = "ha3-soak-0.1.x";
    static final String DISCLAIMER =
            "Capacity validation only; not production sizing, comparative, or competitive benchmark evidence";
    static final int WORKERS = 8;
    static final int DURATION_SECONDS = 900;
    static final int RESTART_AFTER_SECONDS = 300;
    static final long NODE_MEMORY_LIMIT_BYTES = 768L * 1024 * 1024;
    static final long NODE_CPU_LIMIT_NANOS = 2_000_000_000L;
    static final long NODE_PID_LIMIT = 512L;
    static final String JVM_HEAP = "512m";

    private static final byte[] EMPTY = new byte[0];
    private static final byte[] ONE_MIB = deterministicBytes(1024 * 1024, 0x31);
    private static final byte[] TWO_MIB = deterministicBytes(2 * 1024 * 1024, 0x52);
    private static final byte[] FIVE_MIB = deterministicBytes(5 * 1024 * 1024, 0x73);
    private static final byte[] ONE_MIB_PART = deterministicBytes(1024 * 1024, 0x14);
    private static final byte[] MULTIPART_EXPECTED = concatenate(FIVE_MIB, ONE_MIB_PART);
    private static final Pattern UPLOAD_ID = Pattern.compile("<UploadId>([^<]+)</UploadId>");
    private static final int MAX_REQUEST_ATTEMPTS = 61;
    private static final long NORMAL_PERIOD_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final long MULTIPART_PERIOD_NANOS = TimeUnit.SECONDS.toNanos(10);
    private static final ObjectMapper JSON = new ObjectMapper();

    private Ha3SoakValidation() {
    }

    static Result run(Ha3PackagedEnvironment environment, SignedS3WebTestClient client)
            throws Exception {
        Path resultDirectory = environment.root().resolve(
                "target/ep10/production-ha/evidence/ha3-soak");
        recreate(resultDirectory);
        Stats stats = new Stats();
        Map<String, WriteRecord> sampledWrites = new ConcurrentHashMap<>();
        List<ResourceSample> resourceSamples = java.util.Collections.synchronizedList(new ArrayList<>());
        Map<String, ResourcePeak> resourcePeaks = new ConcurrentHashMap<>();
        AtomicReference<Throwable> restartFailure = new AtomicReference<>();
        AtomicLong restartStartedMillis = new AtomicLong(-1);
        AtomicLong restartCompletedMillis = new AtomicLong(-1);

        // Requirement gate, applied before any load is issued: a profile that declares no
        // ceilings is still a declaration, and a run that cannot show what its host offered
        // proves nothing about either product. Both checks run here rather than after the
        // workload so that a misdeclared or infeasible profile costs seconds instead of the
        // twenty minutes that a full soak would otherwise consume.
        Ha3ResourceProfile profile = Ha3ResourceProfile.load(environment.root());
        if (!profile.missingDeclarations().isEmpty()) {
            throw new IllegalStateException("undeclared HA capacity profile: "
                    + profile.missingDeclarations());
        }
        long hostMemoryTotal = hostMemoryKilobytes("MemTotal") * 1024L;
        long hostMemoryAvailable = hostMemoryKilobytes("MemAvailable") * 1024L;
        long hostDefaultHeap = hostDefaultHeapBytes(environment.root());
        java.util.List<String> headroom = profile.insufficientHeadroom(
                hostMemoryTotal, hostMemoryAvailable, hostDefaultHeap);
        if (!headroom.isEmpty()) {
            throw new IllegalStateException("declared host headroom cannot carry the profile: "
                    + headroom);
        }

        setup(client, stats);
        sampleResources(environment.root(), 0, resourceSamples, resourcePeaks, stats);

        long startedEpochMillis = System.currentTimeMillis();
        long startedNanos = System.nanoTime();
        long deadlineNanos = startedNanos + TimeUnit.SECONDS.toNanos(DURATION_SECONDS);
        Thread restart = Thread.ofVirtual().name("ha3-soak-node-b-restart").start(() -> {
            try {
                sleepUntil(startedNanos + TimeUnit.SECONDS.toNanos(RESTART_AFTER_SECONDS));
                restartStartedMillis.set(System.currentTimeMillis());
                environment.stop("magrathea-b");
                environment.start("magrathea-b");
                environment.waitAllConverged();
                restartCompletedMillis.set(System.currentTimeMillis());
            } catch (Throwable failure) {
                restartFailure.set(failure);
            }
        });

        var workers = Executors.newFixedThreadPool(WORKERS);
        List<Future<?>> workerTasks = new ArrayList<>();
        for (int worker = 1; worker <= WORKERS; worker++) {
            int assignedWorker = worker;
            workerTasks.add(workers.submit(() -> workerLoop(assignedWorker, deadlineNanos,
                    client, stats, sampledWrites)));
        }

        long nextSample = startedNanos + TimeUnit.SECONDS.toNanos(5);
        boolean aborted = false;
        while (System.nanoTime() < deadlineNanos) {
            if (stats.classifiedFailures.sum() > 0) {
                aborted = true;
                break;
            }
            if (System.nanoTime() >= nextSample) {
                long elapsed = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startedNanos);
                sampleResources(environment.root(), elapsed, resourceSamples, resourcePeaks, stats);
                nextSample += TimeUnit.SECONDS.toNanos(5);
            }
            Thread.sleep(200);
        }

        if (aborted) {
            workerTasks.forEach(task -> task.cancel(true));
            restart.interrupt();
        }
        for (Future<?> worker : workerTasks) {
            try {
                worker.get(2, TimeUnit.MINUTES);
            } catch (java.util.concurrent.CancellationException cancelled) {
                if (!aborted) stats.terminalFailure("worker-future", cancelled);
            } catch (Exception failure) {
                stats.terminalFailure("worker-future", failure);
            }
        }
        workers.shutdownNow();
        workers.awaitTermination(10, TimeUnit.SECONDS);
        restart.join(Duration.ofMinutes(7));
        if (restart.isAlive()) {
            restart.interrupt();
            stats.terminalFailure("node-b-restart-timeout",
                    new IllegalStateException("node B restart thread did not terminate"));
        }
        if (restartFailure.get() != null) {
            stats.terminalFailure("node-b-restart", restartFailure.get());
        }

        int checkedWrites = verifySampledWrites(client, sampledWrites, stats);
        try {
            environment.waitAllConverged();
        } catch (Exception failure) {
            stats.terminalFailure("final-admin-convergence", failure);
        }
        sampleResources(environment.root(),
                TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startedNanos),
                resourceSamples, resourcePeaks, stats);

        Map<String, ContainerState> containerStates = inspectContainerStates(environment.root(), stats);
        long elapsedMillis = System.currentTimeMillis() - startedEpochMillis;
        Result result = new Result(
                DURATION_SECONDS,
                elapsedMillis,
                stats.completedCycles.sum(),
                stats.requestAttempts.sum(),
                stats.retries.sum(),
                stats.classifiedFailures.sum(),
                stats.corruptions.sum(),
                checkedWrites,
                percentile(stats.latencies, 50),
                percentile(stats.latencies, 95),
                percentile(stats.latencies, 99),
                restartStartedMillis.get() - startedEpochMillis,
                restartCompletedMillis.get() < 0 || restartStartedMillis.get() < 0
                        ? -1 : restartCompletedMillis.get() - restartStartedMillis.get(),
                immutableCounts(stats.operationAttempts),
                immutableCounts(stats.outcomes),
                immutableCounts(stats.retryReasons),
                immutableCounts(stats.failureReasons),
                immutablePeaks(resourcePeaks),
                Map.copyOf(containerStates),
                List.copyOf(stats.failureMessages),
                resultDirectory);
        writeEvidence(environment.root(), result, resourceSamples, profile,
                hostMemoryTotal, hostMemoryAvailable, hostDefaultHeap);
        return result;
    }

    private static void setup(SignedS3WebTestClient client, Stats stats) throws Exception {
        expect(client, stats, "CreateBucket", HttpMethod.PUT, "prod-ha-soak", null,
                Map.of(), EMPTY, null, Map.of(), Set.of(200));
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak",
                "fixtures/read-2m.bin", Map.of(), TWO_MIB,
                MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak",
                "fixtures/head-1m.bin", Map.of(), ONE_MIB,
                MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        stats.resetMeasuredCounters();
    }

    private static void workerLoop(int worker, long deadlineNanos,
            SignedS3WebTestClient client, Stats stats, Map<String, WriteRecord> sampledWrites) {
        int iteration = 0;
        long period = worker == 7 ? MULTIPART_PERIOD_NANOS : NORMAL_PERIOD_NANOS;
        while (System.nanoTime() < deadlineNanos) {
            long cycleStarted = System.nanoTime();
            try {
                switch (worker) {
                    case 1, 2 -> put(worker, iteration, client, stats, sampledWrites);
                    case 3, 4 -> getFixture(client, stats);
                    case 5 -> headFixture(client, stats);
                    case 6 -> rangedGet(client, stats);
                    case 7 -> multipart(iteration, client, stats, sampledWrites);
                    case 8 -> delete(iteration, client, stats);
                    default -> throw new IllegalStateException("unknown worker " + worker);
                }
                stats.completedCycles.increment();
            } catch (Throwable failure) {
                stats.terminalFailure("worker-" + worker + "-cycle", failure);
            }
            iteration++;
            long remaining = period - (System.nanoTime() - cycleStarted);
            if (remaining > 0) {
                try {
                    TimeUnit.NANOSECONDS.sleep(remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private static void put(int worker, int iteration, SignedS3WebTestClient client,
            Stats stats, Map<String, WriteRecord> sampledWrites) throws Exception {
        byte[] body = ONE_MIB.clone();
        ByteBuffer.wrap(body).putInt(worker).putInt(iteration);
        String key = "workload/put/w" + worker + "/object-" + iteration + ".bin";
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak", key,
                Map.of(), body, MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        if (iteration % 25 == 0) sampledWrites.put(key, new WriteRecord(sha256(body), body.length));
    }

    private static void getFixture(SignedS3WebTestClient client, Stats stats) throws Exception {
        SignedS3WebTestClient.Response response = expect(client, stats, "GetObject",
                HttpMethod.GET, "prod-ha-soak", "fixtures/read-2m.bin", Map.of(), EMPTY,
                null, Map.of(), Set.of(200));
        if (!MessageDigest.isEqual(sha256(TWO_MIB), sha256(response.body()))) {
            stats.corruptions.increment();
            throw new IllegalStateException("GetObject fixture checksum mismatch");
        }
    }

    private static void headFixture(SignedS3WebTestClient client, Stats stats) throws Exception {
        SignedS3WebTestClient.Response response = expect(client, stats, "HeadObject",
                HttpMethod.HEAD, "prod-ha-soak", "fixtures/head-1m.bin", Map.of(), EMPTY,
                null, Map.of(), Set.of(200));
        if (!Long.toString(ONE_MIB.length).equals(response.header("Content-Length"))) {
            throw new IllegalStateException("HeadObject returned wrong content length");
        }
    }

    private static void rangedGet(SignedS3WebTestClient client, Stats stats) throws Exception {
        SignedS3WebTestClient.Response response = expect(client, stats, "GetObjectRange",
                HttpMethod.GET, "prod-ha-soak", "fixtures/read-2m.bin", Map.of(), EMPTY,
                null, Map.of("Range", "bytes=262144-786431"), Set.of(206));
        byte[] expected = java.util.Arrays.copyOfRange(TWO_MIB, 262_144, 786_432);
        if (!MessageDigest.isEqual(sha256(expected), sha256(response.body()))) {
            stats.corruptions.increment();
            throw new IllegalStateException("ranged GetObject checksum mismatch");
        }
    }

    private static void multipart(int iteration, SignedS3WebTestClient client,
            Stats stats, Map<String, WriteRecord> sampledWrites) throws Exception {
        String key = "workload/multipart/object-" + iteration + ".bin";
        SignedS3WebTestClient.Response initiated = expect(client, stats,
                "CreateMultipartUpload", HttpMethod.POST, "prod-ha-soak", key,
                Map.of("uploads", ""), EMPTY, null, Map.of(), Set.of(200));
        String uploadId = xml(initiated.bodyText(), UPLOAD_ID, "UploadId");
        String firstEtag = requiredHeader(expect(client, stats, "UploadPart", HttpMethod.PUT,
                "prod-ha-soak", key, Map.of("partNumber", "1", "uploadId", uploadId),
                FIVE_MIB, MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200)), "ETag");
        String secondEtag = requiredHeader(expect(client, stats, "UploadPart", HttpMethod.PUT,
                "prod-ha-soak", key, Map.of("partNumber", "2", "uploadId", uploadId),
                ONE_MIB_PART, MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200)), "ETag");
        String completion = "<CompleteMultipartUpload>"
                + "<Part><PartNumber>1</PartNumber><ETag>" + firstEtag + "</ETag></Part>"
                + "<Part><PartNumber>2</PartNumber><ETag>" + secondEtag + "</ETag></Part>"
                + "</CompleteMultipartUpload>";
        expect(client, stats, "CompleteMultipartUpload", HttpMethod.POST, "prod-ha-soak",
                key, Map.of("uploadId", uploadId), completion.getBytes(StandardCharsets.UTF_8),
                MediaType.APPLICATION_XML, Map.of(), Set.of(200));
        if (iteration % 10 == 0) {
            sampledWrites.put(key, new WriteRecord(sha256(MULTIPART_EXPECTED),
                    MULTIPART_EXPECTED.length));
        }
    }

    private static void delete(int iteration, SignedS3WebTestClient client, Stats stats)
            throws Exception {
        String key = "workload/delete/owned-" + iteration + ".bin";
        byte[] body = ByteBuffer.allocate(Long.BYTES).putLong(iteration).array();
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak", key,
                Map.of(), body, MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        expect(client, stats, "DeleteObject", HttpMethod.DELETE, "prod-ha-soak", key,
                Map.of(), EMPTY, null, Map.of(), Set.of(204));
        expect(client, stats, "HeadDeletedObject", HttpMethod.HEAD, "prod-ha-soak", key,
                Map.of(), EMPTY, null, Map.of(), Set.of(404));
    }

    private static SignedS3WebTestClient.Response expect(SignedS3WebTestClient client,
            Stats stats, String operation, HttpMethod method, String bucket, String key,
            Map<String, String> query, byte[] body, MediaType contentType,
            Map<String, String> headers, Set<Integer> expectedStatuses) throws Exception {
        Throwable lastFailure = null;
        for (int attempt = 1; attempt <= MAX_REQUEST_ATTEMPTS; attempt++) {
            long started = System.nanoTime();
            int active = stats.activeRequests.incrementAndGet();
            stats.peakActiveRequests.accumulateAndGet(active, Math::max);
            stats.requestAttempts.increment();
            stats.operationAttempts.computeIfAbsent(operation, ignored -> new LongAdder()).increment();
            try {
                SignedS3WebTestClient.Response response = client.request(method, bucket, key,
                        query, body, contentType, headers);
                stats.latencies.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
                stats.outcomes.computeIfAbsent("http-" + response.status(), ignored -> new LongAdder())
                        .increment();
                if (expectedStatuses.contains(response.status())) return response;
                if (!retryable(response.status())) {
                    throw new NonRetryableResponseException(operation + " returned HTTP "
                            + response.status() + " instead of " + expectedStatuses + ": "
                            + bounded(response.bodyText()));
                }
                lastFailure = new IllegalStateException(operation + " transient HTTP "
                        + response.status());
                retry(stats, "http-" + response.status(), attempt);
            } catch (NonRetryableResponseException nonRetryable) {
                throw nonRetryable;
            } catch (RuntimeException transportFailure) {
                lastFailure = transportFailure;
                retry(stats, "transport-" + transportFailure.getClass().getSimpleName(), attempt);
            } finally {
                stats.activeRequests.decrementAndGet();
            }
        }
        throw new IllegalStateException(operation + " exhausted " + MAX_REQUEST_ATTEMPTS
                + " attempts", lastFailure);
    }

    private static void retry(Stats stats, String reason, int attempt) throws InterruptedException {
        stats.retries.increment();
        stats.retryReasons.computeIfAbsent(reason, ignored -> new LongAdder()).increment();
        if (attempt < MAX_REQUEST_ATTEMPTS) Thread.sleep(Math.min(1000L, 100L + attempt * 25L));
    }

    private static boolean retryable(int status) {
        return status == 408 || status == 425 || status == 429 || status == 500
                || status == 502 || status == 503 || status == 504;
    }

    private static int verifySampledWrites(SignedS3WebTestClient client,
            Map<String, WriteRecord> sampledWrites, Stats stats) {
        int checked = 0;
        for (Map.Entry<String, WriteRecord> entry : new TreeMap<>(sampledWrites).entrySet()) {
            try {
                SignedS3WebTestClient.Response response = expect(client, stats, "VerifyGetObject",
                        HttpMethod.GET, "prod-ha-soak", entry.getKey(), Map.of(), EMPTY,
                        null, Map.of(), Set.of(200));
                WriteRecord expected = entry.getValue();
                if (response.body().length != expected.length()
                        || !MessageDigest.isEqual(expected.sha256(), sha256(response.body()))) {
                    stats.corruptions.increment();
                    stats.terminalFailure("sample-checksum",
                            new IllegalStateException("sample checksum mismatch"));
                }
                checked++;
            } catch (Exception failure) {
                stats.terminalFailure("sample-read", failure);
            }
        }
        if (checked == 0) {
            stats.terminalFailure("sample-read",
                    new IllegalStateException("no acknowledged writes were sampled"));
        }
        return checked;
    }

    private static void sampleResources(Path root, long elapsedSeconds,
            List<ResourceSample> samples, Map<String, ResourcePeak> peaks, Stats stats) {
        try {
            CommandResult output = command(root, Duration.ofSeconds(30), "docker", "stats",
                    "--no-stream", "--format",
                    "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}|{{.PIDs}}");
            if (output.exitCode() != 0) throw new IOException(output.output());
            for (String line : output.output().split("\\R")) {
                String[] fields = line.split("\\|", -1);
                if (fields.length != 4) continue;
                String node = nodeName(fields[0]);
                if (node == null) continue;
                String used = fields[1].split(" / ", 2)[0].trim();
                long memoryBytes = parseBytes(used);
                double cpuPercent = Double.parseDouble(fields[2].replace("%", "").trim());
                long pids = Long.parseLong(fields[3].trim());
                samples.add(new ResourceSample(elapsedSeconds, node, memoryBytes, cpuPercent, pids));
                peaks.computeIfAbsent(node, ignored -> new ResourcePeak())
                        .observe(memoryBytes, cpuPercent, pids);
            }
        } catch (Exception failure) {
            stats.retryReasons.computeIfAbsent("resource-sample", ignored -> new LongAdder()).increment();
        }
    }

    private static Map<String, ContainerState> inspectContainerStates(Path root, Stats stats) {
        Map<String, ContainerState> states = new TreeMap<>();
        String composeFile = environment("MAGRATHEA_COMPOSE_FILE", "docker-compose.yml");
        for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
            try {
                CommandResult idResult = command(root, Duration.ofSeconds(30), "docker", "compose",
                        "-f", composeFile, "ps", "-q", service);
                if (idResult.exitCode() != 0 || idResult.output().isBlank()) {
                    throw new IOException("missing container for " + service + ": " + idResult.output());
                }
                String id = idResult.output().trim();
                CommandResult inspected = command(root, Duration.ofSeconds(30), "docker", "inspect",
                        "--format", "{{.Image}}|{{.RestartCount}}|{{.State.OOMKilled}}|"
                                + "{{.HostConfig.Memory}}|{{.HostConfig.PidsLimit}}|"
                                + "{{.HostConfig.NanoCpus}}|{{range .Config.Env}}{{println .}}{{end}}",
                        id);
                if (inspected.exitCode() != 0) throw new IOException(inspected.output());
                String[] fields = inspected.output().split("\\|", 7);
                if (fields.length != 7) throw new IOException("unexpected inspect output");
                states.put(nodeName(service), new ContainerState(fields[0].trim(),
                        Long.parseLong(fields[1].trim()), Boolean.parseBoolean(fields[2].trim()),
                        Long.parseLong(fields[3].trim()), Long.parseLong(fields[4].trim()),
                        Long.parseLong(fields[5].trim()),
                        fields[6].contains("JAVA_TOOL_OPTIONS=-Xms128m -Xmx512m -XX:+ExitOnOutOfMemoryError")));
            } catch (Exception failure) {
                stats.terminalFailure("container-inspection", failure);
            }
        }
        return states;
    }

    /** Host memory facts are read from the host, because a container limit hides the truth. */
    private static long hostMemoryKilobytes(String key) {
        try {
            for (String line : java.nio.file.Files.readString(
                    java.nio.file.Path.of("/proc/meminfo")).split("\\R")) {
                if (line.startsWith(key + ":")) {
                    return Long.parseLong(line.split("\\s+")[1].trim());
                }
            }
        } catch (Exception unavailable) {
            return -1;
        }
        return -1;
    }

    /**
     * Resolves the maximum heap a JVM actually selects on this host, from a throwaway container
     * that carries no resource limits. In the host-unrestricted condition each node reserves this
     * much heap by default, so the demand has to be measured and compared with the memory the
     * host can really offer; neither product's own process is observed here, which is why this
     * probe stays outside the measurement path.
     */
    private static long hostDefaultHeapBytes(Path root) {
        String digest = environment("MAGRATHEA_JVM_IMAGE_DIGEST", "");
        if (digest.isEmpty()) {
            return -1;
        }
        try {
            CommandResult probe = command(root, Duration.ofMinutes(2), "docker", "run", "--rm",
                    "--network", "none", digest, "java", "-XX:+PrintCommandLineFlags", "-version");
            java.util.regex.Matcher resolved =
                    java.util.regex.Pattern.compile("-XX:MaxHeapSize=(\\d+)").matcher(probe.output());
            return probe.exitCode() == 0 && resolved.find() ? Long.parseLong(resolved.group(1)) : -1;
        } catch (Exception unavailable) {
            return -1;
        }
    }


    private static void writeEvidence(Path root, Result result, List<ResourceSample> samples,
            Ha3ResourceProfile profile, long hostMemoryTotalBytes,
            long hostMemoryAvailableBytes, long hostDefaultHeapBytes)
            throws Exception {
        Path sampleFile = result.resultDirectory().resolve("resource-samples.jsonl");
        StringBuilder sampleJson = new StringBuilder();
        for (ResourceSample sample : samples) {
            sampleJson.append(JSON.writeValueAsString(Map.of(
                    "elapsedSeconds", sample.elapsedSeconds(),
                    "node", sample.node(),
                    "memoryBytes", sample.memoryBytes(),
                    "cpuPercent", sample.cpuPercent(),
                    "pids", sample.pids()))).append('\n');
        }
        Files.writeString(sampleFile, sampleJson, StandardCharsets.UTF_8);
        Path failuresFile = result.resultDirectory().resolve("classified-failures.txt");
        Files.writeString(failuresFile, String.join("\n", result.failureMessages())
                + (result.failureMessages().isEmpty() ? "" : "\n"), StandardCharsets.UTF_8);

        Map<String, String> artifactChecksums = new TreeMap<>();
        artifactChecksums.put(sampleFile.getFileName().toString(), sha256Hex(sampleFile));
        artifactChecksums.put(failuresFile.getFileName().toString(), sha256Hex(failuresFile));

        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 1);
        manifest.put("sourceRevision", sourceRevision(root));
        manifest.put("sourceManifestSha256", environment("MAGRATHEA_SOURCE_MANIFEST_SHA256", "not-provided"));
        manifest.put("imageIdentity", result.containerStates().values().stream()
                .map(ContainerState::imageId).findFirst().orElse("unknown"));
        manifest.put("releaseLine", "0.1.x");
        manifest.put("validationMode", "packaged-ha-soak");
        manifest.put("seed", SEED);
        manifest.put("workerCount", WORKERS);
        manifest.put("durationSeconds", result.durationSeconds());
        manifest.put("elapsedMillis", result.elapsedMillis());
        manifest.put("restartAfterSeconds", RESTART_AFTER_SECONDS);
        manifest.put("restartStartedMillisFromLoadStart", result.restartStartedMillisFromLoadStart());
        manifest.put("restartDurationMillis", result.restartDurationMillis());
        manifest.put("endpoint", "one TLS load-balanced S3 endpoint");
        manifest.put("configuration", Map.of(
                "topology", "fixed-A-B-C",
                "replicaPolicy", "N=3/W=2",
                "nodeMemoryLimitBytes", NODE_MEMORY_LIMIT_BYTES,
                "nodeCpuLimit", 2,
                "nodePidLimit", NODE_PID_LIMIT,
                "jvmMaximumHeap", JVM_HEAP));
        manifest.put("counts", Map.of(
                "completedCycles", result.completedCycles(),
                "requestAttempts", result.requestAttempts(),
                "retries", result.retries(),
                "classifiedTerminalFailures", result.classifiedFailures(),
                "corruptions", result.corruptions(),
                "checksummedAcknowledgedWrites", result.checksummedWrites()));
        manifest.put("operationAttempts", result.operationAttempts());
        manifest.put("outcomes", result.outcomes());
        manifest.put("retryReasons", result.retryReasons());
        manifest.put("failureReasons", result.failureReasons());
        manifest.put("latencyMillis", Map.of("p50", result.p50Millis(),
                "p95", result.p95Millis(), "p99", result.p99Millis()));
        manifest.put("resourcePeaks", result.resourcePeaks());
        manifest.put("resourceProfile", profile.manifestEntry());
        manifest.put("hostMemory", java.util.Map.of(
                "hostTotalBytes", hostMemoryTotalBytes,
                "hostAvailableBytesAtPreflight", hostMemoryAvailableBytes,
                "hostDefaultHeapBytes", hostDefaultHeapBytes,
                "hostDefaultHeapSource", "resolved from a throwaway container on this host"));
        manifest.put("crossProductRatioPublishable", false);
        manifest.put("comparisonScopeNote", "single-product capacity run; the reference service was "
                + "not measured in this execution, so no cross-product ratio is publishable");
        manifest.put("containerStates", result.containerStates());
        manifest.put("artifactChecksumsSha256", artifactChecksums);
        manifest.put("telemetryLabelPolicy", Map.of(
                "allowed", List.of("operation", "outcome", "retryReason", "node"),
                "forbidden", List.of("accessKey", "authorization", "signature", "body",
                        "metadata", "bucket", "objectKey")));
        manifest.put("disclaimer", DISCLAIMER);

        Path manifestFile = result.resultDirectory().resolve("result.json");
        Files.writeString(manifestFile,
                JSON.writerWithDefaultPrettyPrinter().writeValueAsString(manifest) + "\n",
                StandardCharsets.UTF_8);
        String manifestChecksum = sha256Hex(manifestFile);
        String summary = """
                # Fixed-HA3 15-minute soak validation

                - Manifest: `result.json` — SHA-256 `%s`
                - Source revision: `%s`
                - Image: `%s`
                - Workload: %,d completed cycles / %,d signed request attempts / %,d retries
                - Integrity: %,d sampled acknowledged writes / %,d corruptions / %,d terminal failures
                - Latency: p50 %,d ms / p95 %,d ms / p99 %,d ms
                - Restart: node B at %,d ms from load start; convergence completed in %,d ms
                - Limits: each node 768 MiB memory, 2 CPUs, 512 PIDs, `-Xmx512m`

                %s.

                This result is not production sizing guidance and is not a comparison with another object store.
                """.formatted(manifestChecksum, sourceRevision(root),
                result.containerStates().values().stream().map(ContainerState::imageId)
                        .findFirst().orElse("unknown"),
                result.completedCycles(), result.requestAttempts(), result.retries(),
                result.checksummedWrites(), result.corruptions(), result.classifiedFailures(),
                result.p50Millis(), result.p95Millis(), result.p99Millis(),
                result.restartStartedMillisFromLoadStart(), result.restartDurationMillis(), DISCLAIMER);
        Files.writeString(result.resultDirectory().resolve("summary.md"), summary,
                StandardCharsets.UTF_8);
    }

    private static String sourceRevision(Path root) {
        String configured = System.getenv("MAGRATHEA_SOURCE_REVISION");
        if (configured != null && configured.matches("[0-9a-f]{40}")) return configured;
        try {
            CommandResult revision = command(root, Duration.ofSeconds(10),
                    "git", "rev-parse", "HEAD");
            if (revision.exitCode() == 0 && revision.output().trim().matches("[0-9a-f]{40}")) {
                return revision.output().trim();
            }
        } catch (Exception ignored) {
            // Explicit remote source identity is preferred where .git is intentionally absent.
        }
        return "unknown";
    }

    private static CommandResult command(Path root, Duration timeout, String... command)
            throws Exception {
        ProcessBuilder builder = new ProcessBuilder(command).directory(root.toFile())
                .redirectErrorStream(true);
        // `docker compose ps` re-interpolates the Compose file, which requires the S3
        // credential variables even for read-only container inspection. Inject the same
        // defaults Ha3PackagedEnvironment uses so the soak is self-sufficient and does not
        // depend on the caller exporting them in the shell.
        Map<String, String> procEnv = builder.environment();
        procEnv.putIfAbsent("MAGRATHEA_S3_ACCESS_KEY",
                environment("MAGRATHEA_S3_ACCESS_KEY", "ha3-webtest-access"));
        procEnv.putIfAbsent("MAGRATHEA_S3_SECRET_KEY", environment("MAGRATHEA_S3_SECRET_KEY",
                "ha3-webtest-secret-value-at-least-32"));
        Process process = builder.start();
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        Thread reader = Thread.ofVirtual().start(() -> {
            try {
                process.getInputStream().transferTo(output);
            } catch (IOException failure) {
                throw new IllegalStateException(failure);
            }
        });
        boolean exited = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!exited) {
            process.destroyForcibly();
            reader.join(Duration.ofSeconds(5));
            throw new IOException("command timed out: " + String.join(" ", command));
        }
        reader.join();
        return new CommandResult(process.exitValue(), output.toString(StandardCharsets.UTF_8));
    }

    private static void sleepUntil(long targetNanos) throws InterruptedException {
        while (System.nanoTime() < targetNanos) {
            long remaining = targetNanos - System.nanoTime();
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.SECONDS.toNanos(1)));
        }
    }

    private static String requiredHeader(SignedS3WebTestClient.Response response, String name) {
        String value = response.header(name);
        if (value == null || value.isBlank()) throw new IllegalStateException("missing " + name);
        return value;
    }

    private static String xml(String body, Pattern pattern, String label) {
        Matcher matcher = pattern.matcher(body);
        if (!matcher.find()) throw new IllegalStateException("missing " + label + " in " + bounded(body));
        return matcher.group(1);
    }

    private static String bounded(String value) {
        if (value == null) return "";
        String redacted = value.replaceAll("(?i)Authorization[^<\\s]*", "Authorization:[redacted]");
        return redacted.length() <= 512 ? redacted : redacted.substring(0, 512);
    }

    private static String nodeName(String value) {
        if (value == null) return null;
        if (value.equals("magrathea-a") || value.contains("-magrathea-a-")) return "A";
        if (value.equals("magrathea-b") || value.contains("-magrathea-b-")) return "B";
        if (value.equals("magrathea-c") || value.contains("-magrathea-c-")) return "C";
        return null;
    }

    private static long parseBytes(String value) {
        Matcher matcher = Pattern.compile("([0-9.]+)\\s*([KMGT]?i?B)", Pattern.CASE_INSENSITIVE)
                .matcher(value.trim());
        if (!matcher.matches()) throw new IllegalArgumentException("unknown memory value " + value);
        double amount = Double.parseDouble(matcher.group(1));
        String unit = matcher.group(2).toUpperCase(Locale.ROOT);
        long multiplier = switch (unit) {
            case "B" -> 1L;
            case "KB", "KIB" -> 1024L;
            case "MB", "MIB" -> 1024L * 1024;
            case "GB", "GIB" -> 1024L * 1024 * 1024;
            case "TB", "TIB" -> 1024L * 1024 * 1024 * 1024;
            default -> throw new IllegalArgumentException("unknown memory unit " + unit);
        };
        return (long) (amount * multiplier);
    }

    private static long percentile(ConcurrentLinkedQueue<Long> values, int percentile) {
        List<Long> sorted = values.stream().sorted().toList();
        if (sorted.isEmpty()) return 0;
        int index = Math.max(0, (int) Math.ceil(percentile / 100.0 * sorted.size()) - 1);
        return sorted.get(Math.min(index, sorted.size() - 1));
    }

    private static byte[] deterministicBytes(int size, int seed) {
        byte[] bytes = new byte[size];
        for (int offset = 0; offset < size; offset++) {
            bytes[offset] = (byte) ((offset * 31 + seed * 17) & 0xff);
        }
        return bytes;
    }

    private static byte[] concatenate(byte[] first, byte[] second) {
        byte[] joined = new byte[first.length + second.length];
        System.arraycopy(first, 0, joined, 0, first.length);
        System.arraycopy(second, 0, joined, first.length, second.length);
        return joined;
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static String sha256Hex(Path file) throws Exception {
        return HexFormat.of().formatHex(sha256(Files.readAllBytes(file)));
    }

    private static void recreate(Path root) throws Exception {
        if (Files.exists(root)) {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
        }
        Files.createDirectories(root);
    }

    private static Map<String, Long> immutableCounts(Map<String, LongAdder> source) {
        Map<String, Long> values = new TreeMap<>();
        source.forEach((key, value) -> values.put(key, value.sum()));
        return Map.copyOf(values);
    }

    private static Map<String, ResourcePeakView> immutablePeaks(
            Map<String, ResourcePeak> source) {
        Map<String, ResourcePeakView> values = new TreeMap<>();
        source.forEach((key, value) -> values.put(key, value.view()));
        return Map.copyOf(values);
    }

    private static String environment(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    record Result(int durationSeconds, long elapsedMillis, long completedCycles,
            long requestAttempts, long retries, long classifiedFailures, long corruptions,
            int checksummedWrites, long p50Millis, long p95Millis, long p99Millis,
            long restartStartedMillisFromLoadStart, long restartDurationMillis,
            Map<String, Long> operationAttempts, Map<String, Long> outcomes,
            Map<String, Long> retryReasons, Map<String, Long> failureReasons,
            Map<String, ResourcePeakView> resourcePeaks,
            Map<String, ContainerState> containerStates, List<String> failureMessages,
            Path resultDirectory) {
        Result {
            operationAttempts = Map.copyOf(operationAttempts);
            outcomes = Map.copyOf(outcomes);
            retryReasons = Map.copyOf(retryReasons);
            failureReasons = Map.copyOf(failureReasons);
            resourcePeaks = Map.copyOf(resourcePeaks);
            containerStates = Map.copyOf(containerStates);
            failureMessages = List.copyOf(failureMessages);
        }
    }

    record ResourcePeakView(long memoryBytes, double cpuPercent, long pids, long samples) {
    }

    record ContainerState(String imageId, long restartCount, boolean oomKilled,
            long memoryLimitBytes, long pidLimit, long nanoCpus, boolean expectedJavaToolOptions) {
    }

    private record ResourceSample(long elapsedSeconds, String node, long memoryBytes,
            double cpuPercent, long pids) {
    }

    private record WriteRecord(byte[] sha256, int length) {
        private WriteRecord {
            sha256 = sha256.clone();
        }
        @Override public byte[] sha256() { return sha256.clone(); }
    }

    private record CommandResult(int exitCode, String output) {
    }

    private static final class NonRetryableResponseException extends RuntimeException {
        private NonRetryableResponseException(String message) {
            super(message);
        }
    }

    private static final class ResourcePeak {
        private final AtomicLong memoryBytes = new AtomicLong();
        private final AtomicLong cpuBasisPoints = new AtomicLong();
        private final AtomicLong pids = new AtomicLong();
        private final LongAdder samples = new LongAdder();

        void observe(long memory, double cpu, long observedPids) {
            memoryBytes.accumulateAndGet(memory, Math::max);
            cpuBasisPoints.accumulateAndGet(Math.round(cpu * 100), Math::max);
            pids.accumulateAndGet(observedPids, Math::max);
            samples.increment();
        }

        ResourcePeakView view() {
            return new ResourcePeakView(memoryBytes.get(), cpuBasisPoints.get() / 100.0,
                    pids.get(), samples.sum());
        }
    }

    private static final class Stats {
        private final LongAdder completedCycles = new LongAdder();
        private final LongAdder requestAttempts = new LongAdder();
        private final LongAdder retries = new LongAdder();
        private final LongAdder classifiedFailures = new LongAdder();
        private final LongAdder corruptions = new LongAdder();
        private final AtomicInteger activeRequests = new AtomicInteger();
        private final AtomicInteger peakActiveRequests = new AtomicInteger();
        private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        private final Map<String, LongAdder> operationAttempts = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> outcomes = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> retryReasons = new ConcurrentHashMap<>();
        private final Map<String, LongAdder> failureReasons = new ConcurrentHashMap<>();
        private final ConcurrentLinkedQueue<String> failureMessages = new ConcurrentLinkedQueue<>();

        void terminalFailure(String reason, Throwable failure) {
            classifiedFailures.increment();
            failureReasons.computeIfAbsent(reason, ignored -> new LongAdder()).increment();
            if (failureMessages.size() < 200) {
                failureMessages.add(reason + ": " + failure.getClass().getSimpleName() + ": "
                        + bounded(failure.getMessage()));
            }
        }

        void resetMeasuredCounters() {
            completedCycles.reset();
            requestAttempts.reset();
            retries.reset();
            classifiedFailures.reset();
            corruptions.reset();
            latencies.clear();
            operationAttempts.clear();
            outcomes.clear();
            retryReasons.clear();
            failureReasons.clear();
            failureMessages.clear();
            activeRequests.set(0);
            peakActiveRequests.set(0);
        }
    }
}
