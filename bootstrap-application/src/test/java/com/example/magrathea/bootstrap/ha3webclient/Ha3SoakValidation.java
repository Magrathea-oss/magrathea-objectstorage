package com.example.magrathea.bootstrap.ha3webclient;

import tools.jackson.databind.JsonNode;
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
import java.util.TreeSet;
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
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] ONE_MIB = deterministicBytes(1024 * 1024, 0x31);
    private static final byte[] TWO_MIB = deterministicBytes(2 * 1024 * 1024, 0x52);
    private static final byte[] FIVE_MIB = deterministicBytes(5 * 1024 * 1024, 0x73);
    private static final byte[] ONE_MIB_PART = deterministicBytes(1024 * 1024, 0x14);
    private static final byte[] MULTIPART_EXPECTED = concatenate(FIVE_MIB, ONE_MIB_PART);
    private static final Pattern UPLOAD_ID = Pattern.compile("<UploadId>([^<]+)</UploadId>");
    private static final Pattern LIST_KEY = Pattern.compile("<Key>(.*?)</Key>", Pattern.DOTALL);
    private static final Pattern NEXT_TOKEN = Pattern.compile(
            "<NextContinuationToken>([^<]+)</NextContinuationToken>");
    private static final int MAX_REQUEST_ATTEMPTS = 61;
    private static final long NORMAL_PERIOD_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final long MULTIPART_PERIOD_NANOS = TimeUnit.SECONDS.toNanos(10);
    private static final ObjectMapper JSON = new ObjectMapper();

    private Ha3SoakValidation() {
    }

    static Result run(Ha3PackagedEnvironment environment, SignedS3WebTestClient client,
            Ha3ResourceProfile profile, Ha3ResourceProfile.HostFacts hostFacts, String runId,
            SourceIdentity sourceIdentity) throws Exception {
        Path resultDirectory = environment.root().resolve(
                "target/ep10/production-ha/evidence/ha3-soak");
        Path preflightArtifact = resultDirectory.resolve("resource-profile.json");
        if (!Files.isRegularFile(preflightArtifact)) {
            throw new IOException("the pre-start profile artifact is missing: " + preflightArtifact);
        }
        byte[] retainedProfileArtifact = Files.readAllBytes(preflightArtifact);
        recreate(resultDirectory);
        Files.write(preflightArtifact, retainedProfileArtifact);
        Stats stats = new Stats();
        Map<String, WriteRecord> retainedWrites = new ConcurrentHashMap<>();
        List<ResourceSample> resourceSamples = java.util.Collections.synchronizedList(new ArrayList<>());
        Map<String, ResourcePeak> resourcePeaks = new ConcurrentHashMap<>();
        Map<String, ResourcePeak> windowResourcePeaks = new ConcurrentHashMap<>();
        AtomicReference<Throwable> restartFailure = new AtomicReference<>();
        AtomicLong restartStartedMillis = new AtomicLong(-1);
        AtomicLong restartCompletedMillis = new AtomicLong(-1);

        setup(client, stats, retainedWrites);
        sampleResources(environment, 0, profile, hostFacts, resourceSamples,
                resourcePeaks, windowResourcePeaks, stats);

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
                    client, stats, retainedWrites)));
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
                sampleResources(environment, elapsed, profile, hostFacts, resourceSamples,
                        resourcePeaks, windowResourcePeaks, stats);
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

        try {
            environment.waitAllConverged();
        } catch (Exception failure) {
            stats.terminalFailure("final-admin-convergence", failure);
        }
        sampleResources(environment,
                Math.min(profile.durationSeconds(),
                        TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startedNanos)),
                profile, hostFacts, resourceSamples, resourcePeaks, windowResourcePeaks, stats);

        WriteReconciliation reconciliation = verifyRetainedWrites(
                client, retainedWrites, stats);
        Map<String, ContainerState> containerStates =
                inspectContainerStates(environment, profile, stats);
        long elapsedMillis = System.currentTimeMillis() - startedEpochMillis;
        long restartDurationMillis = restartCompletedMillis.get() < 0
                || restartStartedMillis.get() < 0 ? -1
                : restartCompletedMillis.get() - restartStartedMillis.get();
        ResourceAcceptance resourceAcceptance = evaluateResourceAcceptance(
                profile, resourceSamples, restartDurationMillis);
        resourceAcceptance = resourceAcceptance.withContainerStateVerdicts(containerStates,
                sourceIdentity.revision()).withWriteReconciliation(reconciliation);
        Result result = new Result(
                DURATION_SECONDS,
                elapsedMillis,
                stats.completedCycles.sum(),
                stats.requestAttempts.sum(),
                stats.retries.sum(),
                stats.classifiedFailures.sum(),
                stats.corruptions.sum(),
                reconciliation.verifiedRetainedObjects(),
                percentile(stats.latencies, 50),
                percentile(stats.latencies, 95),
                percentile(stats.latencies, 99),
                restartStartedMillis.get() - startedEpochMillis,
                restartDurationMillis,
                immutableCounts(stats.operationAttempts),
                immutableCounts(stats.outcomes),
                immutableCounts(stats.retryReasons),
                immutableCounts(stats.failureReasons),
                immutablePeaks(resourcePeaks),
                immutablePeaks(windowResourcePeaks),
                resourceAcceptance,
                reconciliation,
                Map.copyOf(containerStates),
                List.copyOf(stats.failureMessages),
                resultDirectory);
        writeEvidence(environment.root(), result, resourceSamples, profile, hostFacts, runId,
                sourceIdentity);
        return result;
    }

    private static void setup(SignedS3WebTestClient client, Stats stats,
            Map<String, WriteRecord> retainedWrites) throws Exception {
        expect(client, stats, "CreateBucket", HttpMethod.PUT, "prod-ha-soak", null,
                Map.of(), EMPTY, null, Map.of(), Set.of(200));
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak",
                "fixtures/read-2m.bin", Map.of(), TWO_MIB,
                MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        recordAcknowledgedWrite(stats, retainedWrites, "fixtures/read-2m.bin", TWO_MIB);
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak",
                "fixtures/head-1m.bin", Map.of(), ONE_MIB,
                MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        recordAcknowledgedWrite(stats, retainedWrites, "fixtures/head-1m.bin", ONE_MIB);
        stats.resetMeasuredCounters();
    }

    private static void workerLoop(int worker, long deadlineNanos,
            SignedS3WebTestClient client, Stats stats, Map<String, WriteRecord> retainedWrites) {
        int iteration = 0;
        long period = worker == 7 ? MULTIPART_PERIOD_NANOS : NORMAL_PERIOD_NANOS;
        while (System.nanoTime() < deadlineNanos) {
            long cycleStarted = System.nanoTime();
            try {
                switch (worker) {
                    case 1, 2 -> put(worker, iteration, client, stats, retainedWrites);
                    case 3, 4 -> getFixture(client, stats);
                    case 5 -> headFixture(client, stats);
                    case 6 -> rangedGet(client, stats);
                    case 7 -> multipart(iteration, client, stats, retainedWrites);
                    case 8 -> delete(iteration, client, stats, retainedWrites);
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
            Stats stats, Map<String, WriteRecord> retainedWrites) throws Exception {
        byte[] body = ONE_MIB.clone();
        ByteBuffer.wrap(body).putInt(worker).putInt(iteration);
        String key = "workload/put/w" + worker + "/object-" + iteration + ".bin";
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak", key,
                Map.of(), body, MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        recordAcknowledgedWrite(stats, retainedWrites, key, body);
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
            Stats stats, Map<String, WriteRecord> retainedWrites) throws Exception {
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
        recordAcknowledgedWrite(stats, retainedWrites, key, MULTIPART_EXPECTED);
    }

    private static void delete(int iteration, SignedS3WebTestClient client, Stats stats,
            Map<String, WriteRecord> retainedWrites) throws Exception {
        String key = "workload/delete/owned-" + iteration + ".bin";
        byte[] body = ByteBuffer.allocate(Long.BYTES).putLong(iteration).array();
        expect(client, stats, "PutObject", HttpMethod.PUT, "prod-ha-soak", key,
                Map.of(), body, MediaType.APPLICATION_OCTET_STREAM, Map.of(), Set.of(200));
        recordAcknowledgedWrite(stats, retainedWrites, key, body);
        expect(client, stats, "DeleteObject", HttpMethod.DELETE, "prod-ha-soak", key,
                Map.of(), EMPTY, null, Map.of(), Set.of(204));
        recordAcknowledgedDelete(stats, retainedWrites, key);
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

    private static void recordAcknowledgedWrite(Stats stats,
            Map<String, WriteRecord> retainedWrites, String key, byte[] body) {
        WriteRecord previous = retainedWrites.put(key, new WriteRecord(sha256(body), body.length));
        stats.acknowledgedObjectWrites.increment();
        if (previous != null) stats.overwrittenObjectWrites.increment();
    }

    private static void recordAcknowledgedDelete(Stats stats,
            Map<String, WriteRecord> retainedWrites, String key) {
        if (retainedWrites.remove(key) != null) stats.deletedObjectWrites.increment();
    }

    private static WriteReconciliation verifyRetainedWrites(SignedS3WebTestClient client,
            Map<String, WriteRecord> retainedWrites, Stats stats) {
        Map<String, WriteRecord> expectedWrites = new TreeMap<>(retainedWrites);
        int verified = 0;
        for (Map.Entry<String, WriteRecord> entry : expectedWrites.entrySet()) {
            try {
                SignedS3WebTestClient.Response response = expect(client, stats, "VerifyGetObject",
                        HttpMethod.GET, "prod-ha-soak", entry.getKey(), Map.of(), EMPTY,
                        null, Map.of(), Set.of(200));
                WriteRecord expected = entry.getValue();
                if (response.body().length != expected.length()
                        || !MessageDigest.isEqual(expected.sha256(), sha256(response.body()))) {
                    stats.corruptions.increment();
                    stats.terminalFailure("retained-write-checksum",
                            new IllegalStateException("retained object checksum mismatch"));
                    continue;
                }
                verified++;
            } catch (Exception failure) {
                stats.terminalFailure("retained-write-read", failure);
            }
        }
        TreeSet<String> listedKeys = new TreeSet<>();
        String continuationToken = null;
        try {
            do {
                Map<String, String> query = continuationToken == null
                        ? Map.of("list-type", "2")
                        : Map.of("list-type", "2", "continuation-token", continuationToken);
                SignedS3WebTestClient.Response response = expect(client, stats,
                        "ReconcileListObjectsV2", HttpMethod.GET, "prod-ha-soak", null,
                        query, EMPTY, null, Map.of(), Set.of(200));
                Matcher keys = LIST_KEY.matcher(response.bodyText());
                while (keys.find()) listedKeys.add(unescapeXml(keys.group(1)));
                Matcher next = NEXT_TOKEN.matcher(response.bodyText());
                continuationToken = next.find() ? unescapeXml(next.group(1)) : null;
                if (response.bodyText().contains("<IsTruncated>true</IsTruncated>")
                        && continuationToken == null) {
                    throw new IOException("ListObjectsV2 omitted the continuation token");
                }
            } while (continuationToken != null);
        } catch (Exception failure) {
            stats.terminalFailure("retained-write-list-reconciliation", failure);
        }
        boolean listingMatches = listedKeys.equals(expectedWrites.keySet());
        if (!listingMatches) {
            stats.terminalFailure("retained-write-list-reconciliation",
                    new IllegalStateException("listed object set differs from retained-write ledger"));
        }
        long acknowledged = stats.acknowledgedObjectWrites.sum();
        long overwritten = stats.overwrittenObjectWrites.sum();
        long deleted = stats.deletedObjectWrites.sum();
        boolean countsReconcile = acknowledged == expectedWrites.size() + overwritten + deleted;
        if (!countsReconcile) {
            stats.terminalFailure("retained-write-count-reconciliation",
                    new IllegalStateException("acknowledged-write ledger counts do not reconcile"));
        }
        if (verified != expectedWrites.size()) {
            stats.terminalFailure("retained-write-verification-coverage",
                    new IllegalStateException("not every retained acknowledged write was verified"));
        }
        return new WriteReconciliation(acknowledged, expectedWrites.size(), verified,
                overwritten, deleted, listedKeys.size(), listingMatches, countsReconcile);
    }

    private static String unescapeXml(String value) {
        return value.replace("&amp;", "&").replace("&lt;", "<")
                .replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'");
    }

    private static long hostMemoryKilobytes(String key) throws IOException {
        for (String line : Files.readAllLines(Path.of("/proc/meminfo"))) {
            int separator = line.indexOf(':');
            if (separator < 0 || !line.substring(0, separator).trim().equals(key)) continue;
            String value = line.substring(separator + 1).trim();
            int unit = value.indexOf(' ');
            if (unit <= 0 || !value.substring(unit).trim().equals("kB")) {
                throw new IOException("unexpected /proc/meminfo unit for " + key);
            }
            return Long.parseLong(value.substring(0, unit).trim());
        }
        throw new IOException("/proc/meminfo lacks " + key);
    }

    private static void sampleResources(Ha3PackagedEnvironment environment, long elapsedSeconds,
            Ha3ResourceProfile profile, Ha3ResourceProfile.HostFacts hostFacts,
            List<ResourceSample> samples, Map<String, ResourcePeak> peaks,
            Map<String, ResourcePeak> windowPeaks, Stats stats) {
        try {
            CommandResult output = command(environment.root(), Duration.ofSeconds(30),
                    environment.containerCli(), "stats",
                    "--no-stream", "--format",
                    "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}|{{.PIDs}}");
            if (output.exitCode() != 0) throw new IOException(output.output());
            long hostAvailable = hostMemoryKilobytes("MemAvailable") * 1024L;
            long hostTotal = hostFacts.memoryTotalBytes();
            if (hostAvailable <= 0 || hostTotal <= 0) {
                throw new IOException("host memory headroom measurement is unavailable");
            }
            String window = profile.windowAt(elapsedSeconds);
            if ("outside-declared-window".equals(window)) {
                throw new IOException("resource sample fell outside the declared windows at "
                        + elapsedSeconds + " seconds");
            }
            double headroomRatio = (double) hostAvailable / hostTotal;
            Set<String> observedNodes = new java.util.HashSet<>();
            for (String line : output.output().split("\\R")) {
                String[] fields = line.split("\\|", -1);
                if (fields.length != 4) continue;
                String node = nodeName(fields[0], environment.composeProjectName());
                if (node == null) continue;
                String used = fields[1].split(" / ", 2)[0].trim();
                long memoryBytes = parseBytes(used);
                double cpuPercent = Double.parseDouble(fields[2].replace("%", "").trim());
                long pids = Long.parseLong(fields[3].trim());
                JsonNode jvm = environment.jvmRuntimeMetrics(
                        "magrathea-" + node.toLowerCase(Locale.ROOT));
                long jvmHeapUsed = jvm == null ? 0L : jvm.path("heapUsedBytes").asLong(0L);
                long jvmHeapCommitted = jvm == null ? 0L : jvm.path("heapCommittedBytes").asLong(0L);
                long jvmNonHeapUsed = jvm == null ? 0L : jvm.path("nonHeapUsedBytes").asLong(0L);
                long jvmDirectUsed = jvm == null ? 0L : jvm.path("directBufferUsedBytes").asLong(0L);
                long jvmThreads = jvm == null ? 0L : jvm.path("liveThreadCount").asLong(0L);
                ResourceSample sample = new ResourceSample(elapsedSeconds, window, node,
                        memoryBytes, cpuPercent, pids, hostAvailable, headroomRatio, true,
                        jvmHeapUsed, jvmHeapCommitted, jvmNonHeapUsed, jvmDirectUsed, jvmThreads);
                samples.add(sample);
                observedNodes.add(node);
                peaks.computeIfAbsent(node, ignored -> new ResourcePeak())
                        .observe(memoryBytes, cpuPercent, pids);
                windowPeaks.computeIfAbsent(node + "/" + window, ignored -> new ResourcePeak())
                        .observe(memoryBytes, cpuPercent, pids);
            }
            if (!observedNodes.containsAll(Set.of("A", "C"))
                    || !observedNodes.contains("B") && !"node-b-restart".equals(window)) {
                throw new IOException("required node resource sample incomplete at " + elapsedSeconds
                        + " seconds in " + window + ": " + observedNodes);
            }
            if (!observedNodes.contains("B")) {
                ResourceSample stoppedB = new ResourceSample(elapsedSeconds, window, "B",
                        0, 0, 0, hostAvailable, headroomRatio, false, 0, 0, 0, 0, 0);
                samples.add(stoppedB);
                peaks.computeIfAbsent("B", ignored -> new ResourcePeak()).observe(0, 0, 0);
                windowPeaks.computeIfAbsent("B/" + window, ignored -> new ResourcePeak())
                        .observe(0, 0, 0);
            }
        } catch (Exception failure) {
            stats.terminalFailure("resource-sample", failure);
        }
    }

    private static ResourceAcceptance evaluateResourceAcceptance(Ha3ResourceProfile profile,
            List<ResourceSample> samples, long restartDurationMillis) {
        Map<String, Boolean> criteria = new LinkedHashMap<>();
        Map<String, Object> measurements = new LinkedHashMap<>();
        List<String> windows = profile.windows().entrySet().stream()
                .sorted(java.util.Comparator.comparingLong(entry -> entry.getValue()[0]))
                .map(Map.Entry::getKey).toList();
        boolean coverageComplete = true;
        boolean memoryGrowthWithinBound = true;
        boolean resourceEnvelopeWithinBounds = true;
        boolean allWindowBoundsPass = true;
        Map<String, Long> startupBaselineMemory = new LinkedHashMap<>();
        Map<String, Long> steadyBaselineMemory = new LinkedHashMap<>();
        Map<String, Long> steadyBaselinePids = new LinkedHashMap<>();
        Map<String, Long> finalPids = new LinkedHashMap<>();
        for (String node : List.of("A", "B", "C")) {
            samples.stream().filter(sample -> sample.node().equals(node)
                            && "startup".equals(sample.windowId()))
                    .min(java.util.Comparator.comparingLong(ResourceSample::elapsedSeconds))
                    .ifPresent(sample -> startupBaselineMemory.put(node, sample.memoryBytes()));
            samples.stream().filter(sample -> sample.node().equals(node)
                            && "steady-state-before-restart".equals(sample.windowId()))
                    .min(java.util.Comparator.comparingLong(ResourceSample::elapsedSeconds))
                    .ifPresent(sample -> {
                        steadyBaselineMemory.put(node, sample.memoryBytes());
                        steadyBaselinePids.put(node, sample.pids());
                    });
            samples.stream().filter(sample -> sample.node().equals(node)
                            && "post-recovery".equals(sample.windowId()))
                    .max(java.util.Comparator.comparingLong(ResourceSample::elapsedSeconds))
                    .ifPresent(sample -> finalPids.put(node, sample.pids()));
        }
        Map<String, Object> byWindow = new LinkedHashMap<>();
        for (String window : windows) {
            Map<String, Object> byNode = new LinkedHashMap<>();
            boolean windowMemoryGrowthPasses = true;
            boolean windowCgroupLimitsPass = true;
            for (String node : List.of("A", "B", "C")) {
                List<ResourceSample> nodeSamples = samples.stream()
                        .filter(sample -> sample.node().equals(node)
                                && sample.windowId().equals(window)).toList();
                if (nodeSamples.isEmpty()) {
                    coverageComplete = false;
                    memoryGrowthWithinBound = false;
                    windowMemoryGrowthPasses = false;
                    windowCgroupLimitsPass = false;
                    byNode.put(node, Map.of("samples", 0, "verdict", "missing"));
                    continue;
                }
                long maximumMemory = nodeSamples.stream()
                        .mapToLong(ResourceSample::memoryBytes).max().orElse(0);
                double maximumCpu = nodeSamples.stream()
                        .mapToDouble(ResourceSample::cpuPercent).max().orElse(0);
                long maximumPids = nodeSamples.stream()
                        .mapToLong(ResourceSample::pids).max().orElse(0);
                long baseline = "startup".equals(window)
                        ? startupBaselineMemory.getOrDefault(node, 0L)
                        : steadyBaselineMemory.getOrDefault(node, 0L);
                double growthRatio = baseline <= 0 ? Double.NaN : (double) maximumMemory / baseline;
                boolean growthPasses = Double.isFinite(growthRatio)
                        && growthRatio <= profile.maximumWindowMemoryGrowthRatio();
                boolean memoryLimitPasses = profile.memoryLimitBytes() == 0
                        || maximumMemory <= profile.memoryLimitBytes();
                boolean pidLimitPasses = profile.pidLimit() == 0 || maximumPids <= profile.pidLimit();
                boolean cpuLimitPasses = profile.cpuQuotaMicros() == 0
                        || maximumCpu <= 100.0 * profile.cpuQuotaMicros()
                                / profile.cpuPeriodMicros() + 1.0;
                memoryGrowthWithinBound &= growthPasses;
                windowMemoryGrowthPasses &= growthPasses;
                windowCgroupLimitsPass &= memoryLimitPasses && pidLimitPasses && cpuLimitPasses;
                resourceEnvelopeWithinBounds &= memoryLimitPasses && pidLimitPasses && cpuLimitPasses;
                byNode.put(node, Map.<String, Object>ofEntries(
                        Map.entry("sampleCount", nodeSamples.size()),
                        Map.entry("maximumCgroupMemoryBytes", maximumMemory),
                        Map.entry("maximumCpuPercent", maximumCpu),
                        Map.entry("maximumPids", maximumPids),
                        Map.entry("baselineCgroupMemoryBytes", baseline),
                        Map.entry("memoryGrowthRatio", Double.isFinite(growthRatio)
                                ? growthRatio : "notApplicable"),
                        Map.entry("memoryGrowthPasses", growthPasses),
                        Map.entry("memoryLimitDeclared", profile.memoryLimitBytes() > 0),
                        Map.entry("memoryLimitRespected", memoryLimitPasses),
                        Map.entry("cpuQuotaDeclared", profile.cpuQuotaMicros() > 0),
                        Map.entry("cpuQuotaRespected", cpuLimitPasses),
                        Map.entry("pidLimitDeclared", profile.pidLimit() > 0),
                        Map.entry("pidLimitRespected", pidLimitPasses)));
            }
            List<ResourceSample> windowSamples = samples.stream()
                    .filter(sample -> sample.windowId().equals(window)).toList();
            double windowMinimumHeadroom = windowSamples.stream()
                    .mapToDouble(ResourceSample::hostHeadroomRatio).min().orElse(0);
            long windowMinimumAvailable = windowSamples.stream()
                    .mapToLong(ResourceSample::hostAvailableBytes).min().orElse(0);
            boolean windowHeadroomPasses = !windowSamples.isEmpty()
                    && windowMinimumHeadroom >= profile.minimumHeadroomRatio();
            boolean windowFreeMemoryPasses = windowMinimumAvailable
                    >= profile.minimumFreeHostMemoryBytes();
            boolean windowPasses = windowHeadroomPasses && windowFreeMemoryPasses
                    && windowMemoryGrowthPasses && windowCgroupLimitsPass;
            allWindowBoundsPass &= windowPasses;
            byWindow.put(window, Map.of(
                    "nodes", byNode,
                    "minimumObservedHostHeadroomRatio", windowMinimumHeadroom,
                    "minimumObservedHostAvailableBytes", windowMinimumAvailable,
                    "hostHeadroomPasses", windowHeadroomPasses,
                    "minimumFreeHostMemoryPasses", windowFreeMemoryPasses,
                    "cgroupMemoryGrowthPasses", windowMemoryGrowthPasses,
                    "allNodeCgroupResourceLimitsRespected", windowCgroupLimitsPass,
                    "windowAcceptancePasses", windowPasses));
        }
        boolean headroomPasses = !samples.isEmpty() && samples.stream()
                .allMatch(sample -> sample.hostHeadroomRatio() >= profile.minimumHeadroomRatio());
        long minimumAvailableBytes = samples.stream().mapToLong(ResourceSample::hostAvailableBytes)
                .min().orElse(0);
        boolean freeMemoryPasses = minimumAvailableBytes >= profile.minimumFreeHostMemoryBytes();
        boolean taskRetentionPasses = !steadyBaselinePids.isEmpty() && !finalPids.isEmpty()
                && List.of("A", "B", "C").stream().allMatch(node ->
                        steadyBaselinePids.containsKey(node) && finalPids.containsKey(node)
                            && finalPids.get(node) - steadyBaselinePids.get(node)
                                <= profile.maximumRetainedTaskGrowth());
        Map<String, Long> taskGrowth = new LinkedHashMap<>();
        for (String node : List.of("A", "B", "C")) {
            if (steadyBaselinePids.containsKey(node) && finalPids.containsKey(node)) {
                taskGrowth.put(node, finalPids.get(node) - steadyBaselinePids.get(node));
            }
        }
        double minimumHeadroom = samples.stream().mapToDouble(ResourceSample::hostHeadroomRatio)
                .min().orElse(0);
        double convergenceSeconds = restartDurationMillis > 0
                ? restartDurationMillis / 1000.0 : Double.POSITIVE_INFINITY;
        boolean convergencePasses = Double.isFinite(convergenceSeconds)
                && convergenceSeconds <= profile.maximumConvergenceSeconds();
        boolean sb27JvmTelemetryObserved = List.of("A", "B", "C").stream().allMatch(node ->
                samples.stream().anyMatch(sample -> sample.node().equals(node)
                        && "post-recovery".equals(sample.windowId())
                        && sample.jvmHeapCommittedBytes() > 0
                        && sample.jvmLiveThreads() > 0));
        Map<String, Object> sb27JvmPeaks = new LinkedHashMap<>();
        for (String node : List.of("A", "B", "C")) {
            List<ResourceSample> nodeSamples = samples.stream()
                    .filter(sample -> sample.node().equals(node)).toList();
            sb27JvmPeaks.put(node, Map.of(
                    "peakJvmHeapUsedBytes", nodeSamples.stream()
                            .mapToLong(ResourceSample::jvmHeapUsedBytes).max().orElse(0L),
                    "peakJvmHeapCommittedBytes", nodeSamples.stream()
                            .mapToLong(ResourceSample::jvmHeapCommittedBytes).max().orElse(0L),
                    "peakJvmNonHeapUsedBytes", nodeSamples.stream()
                            .mapToLong(ResourceSample::jvmNonHeapUsedBytes).max().orElse(0L),
                    "peakJvmDirectBufferUsedBytes", nodeSamples.stream()
                            .mapToLong(ResourceSample::jvmDirectBufferUsedBytes).max().orElse(0L),
                    "peakJvmLiveThreads", nodeSamples.stream()
                            .mapToLong(ResourceSample::jvmLiveThreads).max().orElse(0L)));
        }
        criteria.put("allNodesSampledInEveryWindow", coverageComplete);
        criteria.put("cgroupMemoryGrowthWithinBound", memoryGrowthWithinBound);
        criteria.put("allDeclaredCgroupResourceLimitsRespected", resourceEnvelopeWithinBounds);
        criteria.put("everyWindowAcceptanceBoundsPass", allWindowBoundsPass);
        criteria.put("minimumHostHeadroomMaintained", headroomPasses);
        criteria.put("minimumHostAvailableMemoryMaintained", freeMemoryPasses);
        criteria.put("retainedTaskGrowthWithinBound", taskRetentionPasses);
        criteria.put("nodeBConvergenceWithinBound", convergencePasses);
        criteria.put("sb27JvmTelemetryObserved", sb27JvmTelemetryObserved);
        measurements.put("samplingSource", "Docker/Podman cgroup v2 statistics plus SB-27 /admin/reports/metrics JVM heap, non-heap, direct-buffer, and thread MXBean observations");
        measurements.put("observedSb27JvmPeaksByNode", sb27JvmPeaks);
        measurements.put("samplingIntervalSeconds", profile.samplingIntervalSeconds());
        measurements.put("minimumObservedHostHeadroomRatio", minimumHeadroom);
        measurements.put("minimumObservedHostAvailableBytes", minimumAvailableBytes);
        measurements.put("minimumFreeHostMemoryBytes", profile.minimumFreeHostMemoryBytes());
        measurements.put("maximumWindowMemoryGrowthRatio", profile.maximumWindowMemoryGrowthRatio());
        measurements.put("observedWindowMetrics", byWindow);
        measurements.put("maximumRetainedTaskGrowth", profile.maximumRetainedTaskGrowth());
        measurements.put("observedRetainedTaskGrowthByNode", taskGrowth);
        measurements.put("nodeBConvergenceSeconds", Double.isFinite(convergenceSeconds)
                ? convergenceSeconds : "notApplicable");
        measurements.put("maximumConvergenceSeconds", profile.maximumConvergenceSeconds());
        return new ResourceAcceptance(criteria.values().stream().allMatch(Boolean::booleanValue),
                Map.copyOf(criteria), Map.copyOf(measurements));
    }

    static Map<String, ContainerState> captureContainerStates(
            Ha3PackagedEnvironment environment, Ha3ResourceProfile profile) throws Exception {
        Map<String, ContainerState> states = new TreeMap<>();
        Path root = environment.root();
        String cli = environment.containerCli();
        for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
            String id;
            if (environment.isDirectPodmanHostMode()) {
                CommandResult idResult = command(root, Duration.ofSeconds(30),
                        cli, "inspect", "--format", "{{.Id}}",
                        environment.containerNameForService(service));
                if (idResult.exitCode() != 0 || idResult.output().isBlank()) {
                    throw new IOException("missing container for " + service + ": " + idResult.output());
                }
                id = idResult.output().trim();
            } else {
                CommandResult idResult = command(root, Duration.ofSeconds(30),
                        Map.of("MAGRATHEA_HA3_VOLUME_PREFIX", environment.volumeNamePrefix()),
                        cli, "compose", "-p", environment.composeProjectName(), "-f",
                        environment.composeFile(), "ps", "-q", service);
                if (idResult.exitCode() != 0 || idResult.output().isBlank()) {
                    throw new IOException("missing container for " + service + ": " + idResult.output());
                }
                id = idResult.output().trim();
            }
            CommandResult inspected = command(root, Duration.ofSeconds(30), cli, "inspect", id);
            if (inspected.exitCode() != 0) throw new IOException(inspected.output());
            JsonNode containers = JSON.readTree(inspected.output());
            if (!containers.isArray() || containers.size() != 1) {
                throw new IOException("docker inspect returned no unique container for " + service);
            }
            JsonNode container = containers.get(0);
            JsonNode host = container.path("HostConfig");
            JsonNode config = container.path("Config");
            Map<String, String> environmentValues = new LinkedHashMap<>();
            for (JsonNode item : config.path("Env").valueStream().toList()) {
                String value = item.asText();
                int separator = value.indexOf('=');
                if (separator >= 0) environmentValues.put(value.substring(0, separator),
                        value.substring(separator + 1));
            }
            String javaToolOptions = environmentValues.getOrDefault("JAVA_TOOL_OPTIONS", "");
            String commandLine = container.path("Path").asText("") + " "
                    + container.path("Args").valueStream().map(JsonNode::asText)
                            .collect(java.util.stream.Collectors.joining(" "));
            long memory = host.path("Memory").asLong(-1);
            long memorySwap = host.path("MemorySwap").asLong(-1);
            long pids = host.path("PidsLimit").asLong(-1);
            long nanoCpus = host.path("NanoCpus").asLong(-1);
            long cpuQuota = host.path("CpuQuota").asLong(-1);
            long cpuPeriod = host.path("CpuPeriod").asLong(-1);
            String cpuSet = host.path("CpusetCpus").asText("");
            CgroupObservation effective = inspectCgroupLimits(root, cli, id);
            long expectedSwapLimit = profile.memorySwapLimitBytes() == 0
                    ? -1 : profile.memorySwapLimitBytes();
            boolean cgroupLimitsMatch = memory == profile.memoryLimitBytes()
                    && memorySwap == profile.memorySwapLimitBytes()
                    && normalizeUnlimited(pids) == profile.pidLimit()
                    && nanoCpus == 0 && cpuQuota == profile.cpuQuotaMicros()
                    && (profile.cpuQuotaMicros() == 0 || cpuPeriod == profile.cpuPeriodMicros())
                    && cpuSet.equals(profile.cpuSet())
                    && effective.memoryLimitBytes() == profile.memoryLimitBytes()
                    && effective.memorySwapLimitBytes() == expectedSwapLimit
                    && effective.pidLimit() == profile.pidLimit()
                    && effective.cpuQuotaMicros() == profile.cpuQuotaMicros()
                    && (profile.cpuQuotaMicros() == 0
                            || effective.cpuPeriodMicros() == profile.cpuPeriodMicros())
                    && effective.configuredCpuSet().equals(profile.cpuSet());
            JvmObservation jvm = inspectJvmArguments(profile, javaToolOptions, commandLine);
            states.put(nodeName(service), new ContainerState(container.path("Image").asText(""),
                    config.path("Labels").path("org.opencontainers.image.revision")
                            .asText("unknown"),
                    container.path("RestartCount").asLong(-1),
                    container.path("State").path("OOMKilled").asBoolean(true),
                    memory, memorySwap, pids, nanoCpus, cpuQuota, cpuPeriod, cpuSet,
                    effective.memoryLimitBytes(), effective.memorySwapLimitBytes(),
                    effective.pidLimit(), effective.cpuQuotaMicros(), effective.cpuPeriodMicros(),
                    effective.configuredCpuSet(), effective.effectiveCpuSet(),
                    jvm.toolOptionsSha256(), jvm.processArgumentsSha256(),
                    jvm.toolOptionsMatch(), jvm.heapOptionMatch(), jvm.collectorOptionMatch(),
                    jvm.activeProcessorCountMatch(), cgroupLimitsMatch, jvm.policyMatches()));
        }
        return Map.copyOf(states);
    }

    private static Map<String, ContainerState> inspectContainerStates(
            Ha3PackagedEnvironment environment, Ha3ResourceProfile profile, Stats stats) {
        try {
            return captureContainerStates(environment, profile);
        } catch (Exception failure) {
            stats.terminalFailure("container-inspection", failure);
            return Map.of();
        }
    }

    private static long normalizeUnlimited(long value) {
        return value <= 0 ? 0 : value;
    }

    private static CgroupObservation inspectCgroupLimits(Path root, String cli, String containerId)
            throws Exception {
        String script = "for name in memory.max memory.swap.max pids.max cpu.max; do "
                + "printf '%s=' \"$name\"; cat \"/sys/fs/cgroup/$name\"; printf '\\n'; done; "
                + "printf 'cpuset.cpus='; if [ -r /sys/fs/cgroup/cpuset.cpus ]; then cat /sys/fs/cgroup/cpuset.cpus; else printf '\\n'; fi; "
                + "printf 'cpuset.cpus.effective='; if [ -r /sys/fs/cgroup/cpuset.cpus.effective ]; then cat /sys/fs/cgroup/cpuset.cpus.effective; "
                + "else sed -n 's/^Cpus_allowed_list:[[:space:]]*//p' /proc/self/status; fi";
        CommandResult result = command(root, Duration.ofSeconds(30), cli, "exec",
                containerId, "sh", "-ec", script);
        if (result.exitCode() != 0) {
            throw new IOException("cannot observe the node's effective cgroup v2 limits: "
                    + result.output());
        }
        Map<String, String> values = new LinkedHashMap<>();
        for (String line : result.output().split("\\R")) {
            int separator = line.indexOf('=');
            if (separator > 0) values.put(line.substring(0, separator),
                    line.substring(separator + 1).trim());
        }
        for (String required : List.of("memory.max", "memory.swap.max", "pids.max",
                "cpu.max", "cpuset.cpus", "cpuset.cpus.effective")) {
            if (!values.containsKey(required)) {
                throw new IOException("effective cgroup observation omitted " + required);
            }
        }
        String[] cpu = values.get("cpu.max").split("\\s+");
        if (cpu.length != 2) throw new IOException("invalid effective cgroup cpu.max: " + cpu.length);
        return new CgroupObservation(parseCgroupLimit(values.get("memory.max"), 0),
                parseCgroupLimit(values.get("memory.swap.max"), -1),
                parseCgroupLimit(values.get("pids.max"), 0), parseCgroupLimit(cpu[0], 0),
                Long.parseLong(cpu[1]), values.get("cpuset.cpus"),
                values.get("cpuset.cpus.effective"));
    }

    private static long parseCgroupLimit(String value, long unlimitedValue) throws IOException {
        if ("max".equals(value)) return unlimitedValue;
        try {
            long parsed = Long.parseLong(value);
            if (parsed < 0) throw new NumberFormatException("negative cgroup limit");
            return parsed;
        } catch (NumberFormatException invalid) {
            throw new IOException("invalid cgroup limit: " + value, invalid);
        }
    }

    private static JvmObservation inspectJvmArguments(Ha3ResourceProfile profile,
            String toolOptions, String commandLine) {
        String all = toolOptions + " " + commandLine;
        String[] arguments = all.trim().split("\\s+");
        boolean heapMatches = "host-default".equals(profile.heapOption())
                ? java.util.Arrays.stream(arguments).noneMatch(argument ->
                        argument.startsWith("-Xmx") || argument.startsWith("-Xms"))
                : java.util.Arrays.asList(arguments).contains(profile.heapOption());
        boolean collectorMatches = "default".equals(profile.collectorOption())
                ? java.util.Arrays.stream(arguments).noneMatch(argument ->
                        argument.matches("-XX:[+-]Use[A-Za-z]+GC"))
                : java.util.Arrays.asList(arguments).contains(profile.collectorOption());
        boolean processorsMatch = "unset".equals(profile.activeProcessorCountOption())
                ? java.util.Arrays.stream(arguments).noneMatch(argument ->
                        argument.startsWith("-XX:ActiveProcessorCount="))
                : java.util.Arrays.asList(arguments).contains("-XX:ActiveProcessorCount="
                        + profile.activeProcessorCountOption());
        boolean toolOptionsMatch = toolOptions.equals(profile.expectedJavaToolOptions());
        return new JvmObservation(sha256Hex(toolOptions.getBytes(StandardCharsets.UTF_8)),
                sha256Hex(commandLine.getBytes(StandardCharsets.UTF_8)), toolOptionsMatch,
                heapMatches, collectorMatches, processorsMatch,
                toolOptionsMatch && heapMatches && collectorMatches && processorsMatch);
    }

    private static String sha256Hex(byte[] bytes) {
        return HexFormat.of().formatHex(sha256(bytes));
    }

    /** Host memory facts are read from the host, because a container limit hides the truth. */
    private static void writeEvidence(Path root, Result result, List<ResourceSample> samples,
            Ha3ResourceProfile profile, Ha3ResourceProfile.HostFacts hostFacts, String runId,
            SourceIdentity sourceIdentity) throws Exception {
        Path sampleFile = result.resultDirectory().resolve("resource-samples.jsonl");
        StringBuilder sampleJson = new StringBuilder();
        for (ResourceSample sample : samples) {
            Map<String, Object> sampleEntry = new LinkedHashMap<>();
            sampleEntry.put("elapsedSeconds", sample.elapsedSeconds());
            sampleEntry.put("windowId", sample.windowId());
            sampleEntry.put("node", sample.node());
            sampleEntry.put("containerRunning", sample.containerRunning());
            sampleEntry.put("cgroupMemoryBytes", sample.memoryBytes());
            sampleEntry.put("cpuPercent", sample.cpuPercent());
            sampleEntry.put("pids", sample.pids());
            sampleEntry.put("hostAvailableBytes", sample.hostAvailableBytes());
            sampleEntry.put("hostHeadroomRatio", sample.hostHeadroomRatio());
            sampleEntry.put("jvmHeapUsedBytes", sample.jvmHeapUsedBytes());
            sampleEntry.put("jvmHeapCommittedBytes", sample.jvmHeapCommittedBytes());
            sampleEntry.put("jvmNonHeapUsedBytes", sample.jvmNonHeapUsedBytes());
            sampleEntry.put("jvmDirectBufferUsedBytes", sample.jvmDirectBufferUsedBytes());
            sampleEntry.put("jvmLiveThreads", sample.jvmLiveThreads());
            sampleJson.append(JSON.writeValueAsString(sampleEntry)).append('\n');
        }
        Files.writeString(sampleFile, sampleJson, StandardCharsets.UTF_8);
        Path failuresFile = result.resultDirectory().resolve("classified-failures.txt");
        Files.writeString(failuresFile, String.join("\n", result.failureMessages())
                + (result.failureMessages().isEmpty() ? "" : "\n"), StandardCharsets.UTF_8);

        Map<String, String> artifactChecksums = new TreeMap<>();
        artifactChecksums.put(sampleFile.getFileName().toString(), sha256Hex(sampleFile));
        artifactChecksums.put(failuresFile.getFileName().toString(), sha256Hex(failuresFile));
        Path profileArtifact = root.resolve("target/ep10/production-ha/evidence/ha3-soak/resource-profile.json");
        if (!Files.isRegularFile(profileArtifact)) {
            throw new IOException("preflight resource profile artifact was not retained");
        }
        artifactChecksums.put(profileArtifact.getFileName().toString(), sha256Hex(profileArtifact));

        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 1);
        manifest.put("sourceRevision", sourceIdentity.revision());
        manifest.put("sourceManifestSha256", sourceIdentity.manifestSha256());
        manifest.put("sourceManifestAlgorithm", "SHA-256 of deterministic git archive --format=tar HEAD");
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
                "nodeAllocationMode", profile.allocationMode(),
                "nodeMemoryLimitBytes", profile.memoryLimitBytes(),
                "nodeMemorySwapLimitBytes", profile.memorySwapLimitBytes(),
                "nodePidLimit", profile.pidLimit(),
                "nodeCpuQuotaMicrosPerPeriod", profile.cpuQuotaMicros(),
                "crossProductRatioPublishable", profile.crossProductRatioPublishable()));
        manifest.put("counts", Map.of(
                "completedCycles", result.completedCycles(),
                "requestAttempts", result.requestAttempts(),
                "retries", result.retries(),
                "classifiedTerminalFailures", result.classifiedFailures(),
                "corruptions", result.corruptions(),
                "verifiedRetainedObjects", result.verifiedRetainedObjects()));
        manifest.put("retainedWriteReconciliation", result.writeReconciliation());
        manifest.put("operationAttempts", result.operationAttempts());
        manifest.put("outcomes", result.outcomes());
        manifest.put("retryReasons", result.retryReasons());
        manifest.put("failureReasons", result.failureReasons());
        manifest.put("latencyMillis", Map.of("p50", result.p50Millis(),
                "p95", result.p95Millis(), "p99", result.p99Millis()));
        manifest.put("resourcePeaks", result.resourcePeaks());
        manifest.put("resourcePeaksByWindow", result.windowResourcePeaks());
        manifest.put("acceptanceVerdict", Map.of(
                "passes", result.resourceAcceptance().passes(),
                "criteria", result.resourceAcceptance().criteria(),
                "measurements", result.resourceAcceptance().measurements()));
        manifest.put("resourceProfile", profile.manifestEntry());
        manifest.put("profileSha256", profile.sourceSha256());
        manifest.put("resourceProfileArtifact", "target/ep10/production-ha/evidence/ha3-soak/resource-profile.json");
        manifest.put("hostCapacityAtPreflight", hostFacts.manifestEntry());
        manifest.put("isolatedDeployment", Map.of(
                "composeFile", profile.composeFile(),
                "composeProjectName", "magrathea-ha3-soak-" + runId,
                "volumeNamePrefix", profile.volumeNamePrefix() + "-" + runId,
                "runId", runId));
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
                - Integrity: %,d retained objects verified / %,d corruptions / %,d terminal failures
                - Latency: p50 %,d ms / p95 %,d ms / p99 %,d ms
                - Restart: node B at %,d ms from load start; convergence completed in %,d ms
                - Resource acceptance: %s
                - Declared profile: SHA-256 `%s`
                - Resource settings are from the declared cgroup profile; JVM heap/native measurements remain tracked under SB-27.

                %s.

                This result is not production sizing guidance and is not a comparison with another object store.
                """.formatted(manifestChecksum, sourceIdentity.revision(),
                result.containerStates().values().stream().map(ContainerState::imageId)
                        .findFirst().orElse("unknown"),
                result.completedCycles(), result.requestAttempts(), result.retries(),
                result.verifiedRetainedObjects(), result.corruptions(), result.classifiedFailures(),
                result.p50Millis(), result.p95Millis(), result.p99Millis(),
                result.restartStartedMillisFromLoadStart(), result.restartDurationMillis(),
                result.resourceAcceptance().passes() ? "PASS" : "FAIL", profile.sourceSha256(), DISCLAIMER);
        Files.writeString(result.resultDirectory().resolve("summary.md"), summary,
                StandardCharsets.UTF_8);
    }

    static SourceIdentity captureSourceIdentity(Path root) throws Exception {
        CommandResult status = command(root, Duration.ofSeconds(30), "git", "status",
                "--porcelain", "--untracked-files=all");
        if (status.exitCode() != 0 || !status.output().isBlank()) {
            throw new IllegalStateException("the packaged soak requires a clean source tree before "
                    + "profile preflight; status=" + bounded(status.output()));
        }
        CommandResult revisionResult = command(root, Duration.ofSeconds(10),
                "git", "rev-parse", "HEAD");
        String revision = revisionResult.output().trim();
        if (revisionResult.exitCode() != 0 || !revision.matches("[0-9a-f]{40}")) {
            throw new IOException("cannot capture an exact source revision");
        }
        String manifestSha256 = archiveSha256(root);
        String configuredRevision = System.getenv("MAGRATHEA_SOURCE_REVISION");
        if (configuredRevision != null && !configuredRevision.isBlank()
                && !configuredRevision.equals(revision)) {
            throw new IllegalStateException("configured source revision does not match the clean checkout");
        }
        String configuredManifest = System.getenv("MAGRATHEA_SOURCE_MANIFEST_SHA256");
        if (configuredManifest != null && !configuredManifest.isBlank()
                && !configuredManifest.equals(manifestSha256)) {
            throw new IllegalStateException("configured source manifest does not match git archive HEAD");
        }
        return new SourceIdentity(revision, manifestSha256);
    }

    private static String archiveSha256(Path root) throws Exception {
        Process process = new ProcessBuilder("git", "archive", "--format=tar", "HEAD")
                .directory(root.toFile()).start();
        ByteArrayOutputStream errors = new ByteArrayOutputStream();
        Thread errorReader = Thread.ofVirtual().start(() -> {
            try {
                process.getErrorStream().transferTo(errors);
            } catch (IOException failure) {
                throw new IllegalStateException(failure);
            }
        });
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        try (var archive = process.getInputStream()) {
            byte[] buffer = new byte[32 * 1024];
            int read;
            while ((read = archive.read(buffer)) >= 0) digest.update(buffer, 0, read);
        }
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IOException("git archive timed out while binding the tested source");
        }
        errorReader.join();
        if (process.exitValue() != 0) {
            throw new IOException("git archive failed: " + errors.toString(StandardCharsets.UTF_8));
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static CommandResult command(Path root, Duration timeout, String... command)
            throws Exception {
        return command(root, timeout, Map.of(), command);
    }

    private static CommandResult command(Path root, Duration timeout,
            Map<String, String> overrides, String... command) throws Exception {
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
        procEnv.putAll(overrides);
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
        if ("magrathea-a".equals(value)) return "A";
        if ("magrathea-b".equals(value)) return "B";
        if ("magrathea-c".equals(value)) return "C";
        return null;
    }

    private static String nodeName(String containerName, String projectName) {
        if (containerName == null) return null;
        String prefix = projectName + "-magrathea-";
        if (containerName.startsWith(prefix + "a-")) return "A";
        if (containerName.startsWith(prefix + "b-")) return "B";
        if (containerName.startsWith(prefix + "c-")) return "C";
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

    record SourceIdentity(String revision, String manifestSha256) {
        SourceIdentity {
            if (revision == null || !revision.matches("[0-9a-f]{40}")) {
                throw new IllegalArgumentException("source revision must be a full Git object id");
            }
            if (manifestSha256 == null || !manifestSha256.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("source manifest must be a SHA-256 digest");
            }
        }
    }

    record Result(int durationSeconds, long elapsedMillis, long completedCycles,
            long requestAttempts, long retries, long classifiedFailures, long corruptions,
            int verifiedRetainedObjects, long p50Millis, long p95Millis, long p99Millis,
            long restartStartedMillisFromLoadStart, long restartDurationMillis,
            Map<String, Long> operationAttempts, Map<String, Long> outcomes,
            Map<String, Long> retryReasons, Map<String, Long> failureReasons,
            Map<String, ResourcePeakView> resourcePeaks,
            Map<String, ResourcePeakView> windowResourcePeaks,
            ResourceAcceptance resourceAcceptance,
            WriteReconciliation writeReconciliation,
            Map<String, ContainerState> containerStates, List<String> failureMessages,
            Path resultDirectory) {
        Result {
            operationAttempts = Map.copyOf(operationAttempts);
            outcomes = Map.copyOf(outcomes);
            retryReasons = Map.copyOf(retryReasons);
            failureReasons = Map.copyOf(failureReasons);
            resourcePeaks = Map.copyOf(resourcePeaks);
            windowResourcePeaks = Map.copyOf(windowResourcePeaks);
            containerStates = Map.copyOf(containerStates);
            failureMessages = List.copyOf(failureMessages);
        }
    }

    record WriteReconciliation(long acknowledgedObjectWrites, int expectedRetainedObjects,
            int verifiedRetainedObjects, long overwrittenWrites, long deletedWrites,
            int listedObjectCount, boolean listingMatchesLedger, boolean countsReconcile) {
        boolean complete() {
            return acknowledgedObjectWrites == expectedRetainedObjects + overwrittenWrites + deletedWrites
                    && verifiedRetainedObjects == expectedRetainedObjects
                    && listedObjectCount == expectedRetainedObjects
                    && listingMatchesLedger && countsReconcile;
        }
    }

    record ResourceAcceptance(boolean passes, Map<String, Boolean> criteria,
            Map<String, Object> measurements) {
        ResourceAcceptance {
            criteria = Map.copyOf(criteria);
            measurements = Map.copyOf(measurements);
        }

        ResourceAcceptance withContainerStateVerdicts(Map<String, ContainerState> states,
                String expectedImageRevision) {
            Map<String, Boolean> verdicts = new LinkedHashMap<>(criteria);
            boolean complete = states.keySet().equals(Set.of("A", "B", "C"));
            verdicts.put("allNodeCgroupSettingsMatchProfile", complete && states.values().stream()
                    .allMatch(ContainerState::cgroupLimitsMatchProfile));
            verdicts.put("allNodeJvmArgumentsMatchProfile", complete && states.values().stream()
                    .allMatch(ContainerState::jvmPolicyMatchesProfile));
            verdicts.put("allImageRevisionsMatchSource", complete && states.values().stream()
                    .allMatch(state -> expectedImageRevision.equals(state.imageRevision())));
            Map<String, Object> values = new LinkedHashMap<>(measurements);
            values.put("containerStates", states);
            return new ResourceAcceptance(verdicts.values().stream().allMatch(Boolean::booleanValue),
                    verdicts, values);
        }

        ResourceAcceptance withWriteReconciliation(WriteReconciliation reconciliation) {
            Map<String, Boolean> verdicts = new LinkedHashMap<>(criteria);
            verdicts.put("allAcknowledgedWritesReconciledAndVerified", reconciliation.complete());
            Map<String, Object> values = new LinkedHashMap<>(measurements);
            values.put("retainedWriteReconciliation", reconciliation);
            return new ResourceAcceptance(verdicts.values().stream().allMatch(Boolean::booleanValue),
                    verdicts, values);
        }
    }

    record ResourcePeakView(long memoryBytes, double cpuPercent, long pids, long samples) {
    }

    private record CgroupObservation(long memoryLimitBytes, long memorySwapLimitBytes,
            long pidLimit, long cpuQuotaMicros, long cpuPeriodMicros, String configuredCpuSet,
            String effectiveCpuSet) {
    }

    record ContainerState(String imageId, String imageRevision, long restartCount, boolean oomKilled,
            long memoryLimitBytes, long memorySwapLimitBytes, long pidLimit, long nanoCpus,
            long cpuQuotaMicros, long cpuPeriodMicros, String cpuSet,
            long effectiveMemoryLimitBytes, long effectiveMemorySwapLimitBytes,
            long effectivePidLimit, long effectiveCpuQuotaMicros, long effectiveCpuPeriodMicros,
            String effectiveConfiguredCpuSet, String effectiveCpuSet,
            String javaToolOptionsSha256, String processArgumentsSha256,
            boolean javaToolOptionsMatchProfile, boolean heapOptionMatchesProfile,
            boolean collectorOptionMatchesProfile, boolean activeProcessorCountMatchesProfile,
            boolean cgroupLimitsMatchProfile, boolean jvmPolicyMatchesProfile) {
    }

    private record JvmObservation(String toolOptionsSha256, String processArgumentsSha256,
            boolean toolOptionsMatch, boolean heapOptionMatch, boolean collectorOptionMatch,
            boolean activeProcessorCountMatch, boolean policyMatches) {
    }

    private record ResourceSample(long elapsedSeconds, String windowId, String node,
            long memoryBytes, double cpuPercent, long pids, long hostAvailableBytes,
            double hostHeadroomRatio, boolean containerRunning,
            long jvmHeapUsedBytes, long jvmHeapCommittedBytes,
            long jvmNonHeapUsedBytes, long jvmDirectBufferUsedBytes,
            long jvmLiveThreads) {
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
        private final LongAdder acknowledgedObjectWrites = new LongAdder();
        private final LongAdder overwrittenObjectWrites = new LongAdder();
        private final LongAdder deletedObjectWrites = new LongAdder();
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
