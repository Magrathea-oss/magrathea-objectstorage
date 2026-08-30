package com.example.magrathea.s3api.cucumber.noecperformance;

import com.example.magrathea.s3api.cucumber.ep4.Ep4CapacityTestSupport;
import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import com.example.magrathea.s3api.cucumber.support.ChildProcessSupport;
import com.example.magrathea.s3api.security.FileS3SecurityAuditSink;
import tools.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Real-TCP, signed, single-node whole-object performance characterization.
 *
 * <p>The fixed closed-loop curve is an opt-in observation, not a portable benchmark or
 * production-sizing claim. The runner deliberately proves that PLAIN resolves to whole-object
 * persistence and never to an EC or chunk representation.</p>
 */
final class SingleNodeNoEcPerformanceValidation {
    // ADR 0098 forbids maintenance during every measured foreground phase.
    private static final boolean RUNTIME_RETIREMENT_ENABLED = false;
    private static final boolean FOREGROUND_ONLY_DIAGNOSTIC =
            Boolean.getBoolean("noec.runtime-retirement-disabled");
    static final String DISCLAIMER = FOREGROUND_ONLY_DIAGNOSTIC
            ? "Foreground-only diagnostic with calendar maintenance disabled; not S3 versioning, "
                + "Object Lock enforcement, physical convergence, production sizing, or a "
                + "fair comparative benchmark"
            : "Loopback closed-loop characterization with calendar maintenance disabled during "
                + "measurement; not saturation proof, production sizing guidance, cold-read "
                + "evidence, or a comparative benchmark";
    static final String MODE = FOREGROUND_ONLY_DIAGNOSTIC
            ? "single-node-no-ec-no-maintenance-diagnostic"
            : "single-node-no-ec-performance";
    static final String SEED = "ep6-single-node-no-ec-0.1.x";
    static final String BUCKET = "ep6-no-ec-performance";
    static final int OBJECT_BYTES = 1024 * 1024;
    static final int WARMUP_SECONDS = 10;
    static final int PHASE_SECONDS = 12;
    static final List<Integer> CONCURRENCY = List.of(1, 4, 8, 16);
    static final int REPETITIONS = 2;

    private static final int ACTIVE_PROCESSORS = 4;
    private static final int MINIMUM_PHASE_OPERATIONS = 12;
    private static final int PUT_SLOTS_PER_WORKER = 4;
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] GET_FIXTURE = deterministicBytes(OBJECT_BYTES, 0x5a);
    private static final byte[][][] PUT_PAYLOADS = putPayloads();
    private static final String GET_FIXTURE_SHA256 = sha256Hex(GET_FIXTURE);
    private static final Pattern USED_HEAP = Pattern.compile("used (\\d+)([KMG])", Pattern.CASE_INSENSITIVE);
    private static final Pattern RSS = Pattern.compile("VmRSS:\\s+(\\d+)\\s+kB", Pattern.CASE_INSENSITIVE);
    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final ObjectMapper JSON = new ObjectMapper();

    private static volatile Result cached;

    private SingleNodeNoEcPerformanceValidation() {
    }

    static synchronized Result result() throws Exception {
        if (cached == null) cached = run();
        return cached;
    }

    private static Result run() throws Exception {
        Path resultDirectory = Path.of("target/ep6/results", MODE).toAbsolutePath().normalize();
        Path storageRoot = Path.of("target/ep6", MODE).toAbsolutePath().normalize();
        Path runtimeSecurity = Path.of("target/ep6/runtime", MODE).toAbsolutePath().normalize();
        recreate(resultDirectory);
        recreate(storageRoot);
        recreate(runtimeSecurity);

        Path policies = Ep4CapacityTestSupport.extractCatalog(
                "ep6-no-ec-performance", "storage-policies", "plain-streaming.yaml");
        Path devices = Ep4CapacityTestSupport.extractCatalog(
                "ep6-no-ec-performance", "storage-devices", "local-disk-0.yaml");
        Path diskSets = Ep4CapacityTestSupport.extractCatalog(
                "ep6-no-ec-performance", "disk-sets", "default-diskset.yaml");
        List<Path> catalogRoots = List.of(policies.getParent(), devices.getParent(), diskSets.getParent());
        Path policyFile = policies.resolve("plain-streaming.yaml");
        String policyChecksum = sha256Hex(Files.readAllBytes(policyFile));
        SecurityMaterial security = createSecurityMaterial(runtimeSecurity);
        Path log = resultDirectory.resolve("child.log");
        int port = availablePort();
        FileStore fileStore = Files.getFileStore(storageRoot);
        long usableBytesAtStart = fileStore.getUsableSpace();
        List<String> command = childCommand(port, storageRoot, policies, devices, diskSets, security);

        List<PhaseResult> phases = new ArrayList<>();
        List<Long> heapSamples = new ArrayList<>();
        List<RssSample> rssSamples = new ArrayList<>();
        AtomicLong peakRss = new AtomicLong();
        long checksummedGets = 0;
        long checksummedPuts = 0;
        long auditEvents = 0;
        long auditBytes = 0;
        RepresentationEvidence representation;
        long retirementConvergenceMillis = RUNTIME_RETIREMENT_ENABLED ? 0 : -1;
        long retirementWorkerThreads = -1;
        Result observed = null;
        boolean successful = false;
        try {
            try (ChildProcessSupport child = ChildProcessSupport.start(command, log)) {
                child.awaitLog("Netty started on port " + port, Duration.ofSeconds(60));
                long observationStartedNanos = System.nanoTime();
                SignedClient client = new SignedClient(port, security.accessKey(), security.secretKey());
                expect(client.request("PUT", "/" + BUCKET, EMPTY, Map.of()), 200, "CreateBucket");
                expect(client.request("PUT", "/" + BUCKET + "/perf/read-1m.bin", GET_FIXTURE,
                        Map.of("x-amz-storage-class", "PLAIN")), 200, "fixture PutObject");
                SignedResponse fixture = client.request("GET", "/" + BUCKET + "/perf/read-1m.bin",
                        EMPTY, Map.of());
                expect(fixture, 200, "fixture GetObject");
                require(MessageDigest.isEqual(sha256(GET_FIXTURE), sha256(fixture.body())),
                        "initial GET fixture checksum mismatch");

                // Exactly ten seconds of warm-up: five seconds for the cache-hot read path and
                // five seconds for durable whole-object writes, both at concurrency four.
                PhaseExecution warmGet = executePhase(child, client, Operation.GET, 0, 4,
                        WARMUP_SECONDS / 2, observationStartedNanos, peakRss, rssSamples);
                requireHealthy(warmGet.result(), false);
                PhaseExecution warmPut = executePhase(child, client, Operation.PUT, 0, 4,
                        WARMUP_SECONDS / 2, observationStartedNanos, peakRss, rssSamples);
                requireHealthy(warmPut.result(), false);
                checksummedGets += warmGet.checksummedGets();
                checksummedPuts += verifyPutSamples(client, warmPut.writtenObjects());
                heapSamples.add(heapUsed(child.pid(), false));

                for (int repetition = 1; repetition <= REPETITIONS; repetition++) {
                    List<Operation> operations = repetition == 1
                            ? List.of(Operation.GET, Operation.PUT)
                            : List.of(Operation.PUT, Operation.GET);
                    List<Integer> concurrencies = repetition == 1
                            ? CONCURRENCY
                            : CONCURRENCY.reversed();
                    for (Operation operation : operations) {
                        for (int concurrency : concurrencies) {
                            PhaseExecution execution = executePhase(child, client, operation,
                                    repetition, concurrency, PHASE_SECONDS, observationStartedNanos,
                                    peakRss, rssSamples);
                            requireHealthy(execution.result(), true);
                            phases.add(execution.result());
                            checksummedGets += execution.checksummedGets();
                            if (operation == Operation.PUT) {
                                checksummedPuts += verifyPutSamples(client, execution.writtenObjects());
                            }
                            heapSamples.add(heapUsed(child.pid(), false));
                        }
                    }
                }

                require(child.process().isAlive(), "single-node child exited during the measured curve");
                heapSamples.add(heapUsed(child.pid(), true));
                long postGcHeap = heapUsed(child.pid(), false);
                heapSamples.add(postGcHeap);
                sampleRss(child.pid(), TimeUnit.NANOSECONDS.toSeconds(
                        System.nanoTime() - observationStartedNanos), peakRss, rssSamples);
                retirementWorkerThreads = threadCount(
                    child.pid(), "system-health-worker-");
                if (RUNTIME_RETIREMENT_ENABLED) {
                    RetirementConvergence convergence = awaitRetirementConvergence(
                        storageRoot, Duration.ofMinutes(3));
                    representation = convergence.representation();
                    retirementConvergenceMillis = convergence.elapsedMillis();
                } else {
                    representation = inspectRepresentation(storageRoot);
                    require(representation.latestReferences() == 249,
                        "foreground diagnostic did not retain exactly 249 latest references");
                    require(representation.manifestCount()
                            > representation.latestReferences(),
                        "disabled calendar maintenance retained no obsolete manifests");
                    require(representation.physicalWholeObjectFiles()
                            == representation.manifestCount(),
                        "retained manifest and physical whole-object generations differ");
                    require(retirementWorkerThreads == 0,
                        "disabled calendar maintenance started a maintenance worker");
                }
                require(representation.manifestCount() > 0, "no committed manifests were inspected");
                require(representation.wholeObjectReferences() == representation.artifactReferences(),
                        "a committed manifest used a non-whole-object artifact");
                require(representation.ecLayoutReferences() == 0,
                        "a committed manifest carried an EC layout");
                require(representation.chunkPayloadFiles() == 0,
                        "the no-EC run published a chunk or EC payload");
                require(representation.temporaryFiles() == 0,
                        "the no-EC run left temporary filesystem artifacts");
                require(representation.physicalWholeObjectFiles() > 0,
                        "the no-EC run published no physical whole-object payload");

                require(Files.isRegularFile(security.auditFile()),
                        "signed requests produced no durable security audit file");
                try (var auditVerifier = new FileS3SecurityAuditSink(security.auditFile())) {
                    require(auditVerifier.verifyIntegrity(),
                            "tamper-evident security audit chain is invalid");
                }
                try (var lines = Files.lines(security.auditFile(), StandardCharsets.UTF_8)) {
                    auditEvents = lines.filter(line -> !line.isBlank()).count();
                }
                auditBytes = Files.size(security.auditFile());
                require(auditEvents > 0 && auditBytes > 0,
                        "durable security audit observations are empty");

                String childLog = child.readLog();
                require(!childLog.contains("OutOfMemoryError"), "child log contains OutOfMemoryError");
                require(!childLog.contains(security.accessKey()), "access key leaked to child log");
                require(!childLog.contains(security.secretKey()), "secret key leaked to child log");

                long elapsedMillis = phases.stream().mapToLong(PhaseResult::elapsedMillis).sum();
                observed = new Result(MODE, SEED, resultDirectory, phases,
                        checksummedGets, checksummedPuts, auditEvents, auditBytes,
                        heapSamples.stream().max(Comparator.naturalOrder()).orElse(0L),
                        postGcHeap, peakRss.get(), List.copyOf(rssSamples), representation,
                        policyChecksum, elapsedMillis, RUNTIME_RETIREMENT_ENABLED,
                        retirementWorkerThreads, retirementConvergenceMillis, false, false);
            }

            deleteRecursively(runtimeSecurity);
            require(!Files.exists(runtimeSecurity),
                    "runtime credentials or local key material remain before evidence publication");
            deleteRecursively(storageRoot);
            require(!Files.exists(storageRoot), "performance storage root was not removed after inspection");
            require(observed != null, "performance observation was not completed");

            Result finalResult = observed.withCleanup(true, true);
            writeEvidence(finalResult, log, policyFile, usableBytesAtStart, security);
            catalogRoots.forEach(SingleNodeNoEcPerformanceValidation::deleteRecursivelyUnchecked);
            successful = true;
            return finalResult;
        } finally {
            deleteRecursivelyUnchecked(runtimeSecurity);
            catalogRoots.forEach(SingleNodeNoEcPerformanceValidation::deleteRecursivelyUnchecked);
            if (!successful) deleteRecursivelyUnchecked(storageRoot);
        }
    }

    private static List<String> childCommand(int port, Path storageRoot, Path policies,
            Path devices, Path diskSets, SecurityMaterial security) {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("surefire.test.class.path",
                System.getProperty("java.class.path"));
        List<String> command = new ArrayList<>(List.of(
                java, "-Xms128m", "-Xmx512m", "-XX:ActiveProcessorCount=" + ACTIVE_PROCESSORS,
                "-XX:+ExitOnOutOfMemoryError", "-cp", classpath,
                RequirementsTestApp.class.getName(),
                "--spring.profiles.active=storage-engine",
                "--magrathea.object-store.backend=storage-engine",
                "--storage.engine.filesystem.root=" + storageRoot,
                "--storage.engine.policies.dir=" + policies,
                "--storage.engine.devices.dir=" + devices,
                "--storage.engine.disksets.dir=" + diskSets,
                "--storage.engine.filesystem.read-threads=4",
                "--storage.engine.filesystem.read-queue-capacity=128",
                "--storage.health.enabled=false",
                "--storage.health.readiness-required=false",
                "--server.port=" + port,
                "--spring.main.banner-mode=off",
                "--test.phase3.storage-event-recorder.enabled=false",
                "--s3.security.enabled=true",
                "--s3.security.region=us-east-1",
                "--s3.security.credential-file=" + security.credentialFile(),
                "--s3.security.key-file=" + security.keyFile(),
                "--s3.security.audit-file=" + security.auditFile(),
                "--s3.capacity.enabled=true",
                "--s3.capacity.max-concurrent-requests=32",
                "--s3.capacity.request-timeout=30s",
                "--s3.capacity.rate-limit-per-second=10000",
                "--s3.capacity.rate-limit-burst=20000",
                "--s3.capacity.max-tcp-connections=128"));
        addAllowRule(command, 0, "s3:CreateBucket", "");
        addAllowRule(command, 1, "s3:PutObject", "perf/");
        addAllowRule(command, 2, "s3:GetObject", "perf/");
        return List.copyOf(command);
    }

    private static void addAllowRule(List<String> command, int index, String action,
            String keyPrefix) {
        String prefix = "--s3.security.allow-rules[" + index + "].";
        command.add(prefix + "principal=no-ec-performance-runner");
        command.add(prefix + "action=" + action);
        command.add(prefix + "bucket=" + BUCKET);
        if (!keyPrefix.isEmpty()) command.add(prefix + "key-prefix=" + keyPrefix);
    }

    private static PhaseExecution executePhase(ChildProcessSupport child, SignedClient client,
            Operation operation, int repetition, int concurrency, int seconds,
            long observationStartedNanos, AtomicLong peakRss, List<RssSample> rssSamples)
            throws Exception {
        PhaseStats stats = new PhaseStats();
        CountDownLatch start = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean();
        Map<String, byte[]> writtenObjects = new ConcurrentHashMap<>();
        ProcessSnapshot before = processSnapshot(child.pid());
        long started = System.nanoTime();
        long deadline = started + TimeUnit.SECONDS.toNanos(seconds);
        var workers = Executors.newFixedThreadPool(concurrency);
        List<Future<?>> futures = new ArrayList<>();
        for (int worker = 0; worker < concurrency; worker++) {
            int assignedWorker = worker;
            futures.add(workers.submit(() -> {
                try {
                    start.await();
                    int sequence = 0;
                    while (!stop.get() && System.nanoTime() < deadline) {
                        executeOne(client, operation, repetition, concurrency, assignedWorker,
                                sequence++, stats, writtenObjects, stop);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    stats.failure("worker interrupted");
                    stop.set(true);
                } catch (Throwable failure) {
                    stats.failure(failure.getClass().getSimpleName() + ": " + bounded(failure.getMessage()));
                    stop.set(true);
                }
            }));
        }
        start.countDown();
        while (System.nanoTime() < deadline && !stop.get()) {
            require(child.process().isAlive(), "single-node child exited during " + operation);
            sampleRss(child.pid(), TimeUnit.NANOSECONDS.toSeconds(
                    System.nanoTime() - observationStartedNanos), peakRss, rssSamples);
            Thread.sleep(250);
        }
        for (Future<?> future : futures) future.get(45, TimeUnit.SECONDS);
        workers.shutdownNow();
        require(workers.awaitTermination(10, TimeUnit.SECONDS), "phase workers did not terminate");
        long elapsedNanos = System.nanoTime() - started;
        ProcessSnapshot after = processSnapshot(child.pid());
        PhaseResult result = stats.result(operation, repetition, concurrency, seconds,
                elapsedNanos, before, after);
        return new PhaseExecution(result, Map.copyOf(writtenObjects), stats.checksummedGets.sum());
    }

    private static void executeOne(SignedClient client, Operation operation, int repetition,
            int concurrency, int worker, int sequence, PhaseStats stats,
            Map<String, byte[]> writtenObjects, AtomicBoolean stop) throws Exception {
        byte[] body;
        String path;
        Map<String, String> headers;
        if (operation == Operation.GET) {
            body = EMPTY;
            path = "/" + BUCKET + "/perf/read-1m.bin";
            headers = Map.of();
        } else {
            int slot = Math.floorMod(sequence, PUT_SLOTS_PER_WORKER);
            body = PUT_PAYLOADS[worker][slot];
            path = "/" + BUCKET + "/perf/put/r" + repetition + "/c" + concurrency
                    + "/w" + worker + "/slot-" + slot + ".bin";
            headers = Map.of("x-amz-storage-class", "PLAIN");
        }

        long before = System.nanoTime();
        try {
            SignedResponse response = client.request(operation.name(), path, body, headers);
            long latency = System.nanoTime() - before;
            if (response.status() == 429 || response.status() == 503) {
                stats.rejections.increment();
                stats.failure(operation + " admission rejection " + response.status());
                stop.set(true);
                return;
            }
            if (response.status() != 200) {
                stats.unexpected.increment();
                stats.failure(operation + " returned " + response.status() + ": "
                        + bounded(new String(response.body(), StandardCharsets.UTF_8)));
                stop.set(true);
                return;
            }
            if (operation == Operation.GET) {
                if (response.body().length != OBJECT_BYTES
                        || !GET_FIXTURE_SHA256.equals(sha256Hex(response.body()))) {
                    stats.corruptions.increment();
                    stats.failure("GET checksum mismatch");
                    stop.set(true);
                    return;
                }
                stats.checksummedGets.increment();
            } else {
                writtenObjects.put(path, body);
            }
            stats.successes.increment();
            stats.payloadBytes.add(OBJECT_BYTES);
            stats.latencies.add(latency);
        } catch (java.net.http.HttpTimeoutException timeout) {
            stats.timeouts.increment();
            stats.failure(operation + " timed out");
            stop.set(true);
        }
    }

    private static long verifyPutSamples(SignedClient client, Map<String, byte[]> writtenObjects)
            throws Exception {
        long checked = 0;
        for (Map.Entry<String, byte[]> entry : new TreeMap<>(writtenObjects).entrySet()) {
            SignedResponse response = client.request("GET", entry.getKey(), EMPTY, Map.of());
            expect(response, 200, "sampled acknowledged PutObject");
            require(response.body().length == entry.getValue().length
                            && MessageDigest.isEqual(sha256(entry.getValue()), sha256(response.body())),
                    "sampled acknowledged PutObject checksum mismatch");
            checked++;
        }
        require(checked > 0, "a PUT phase produced no sampled acknowledged write");
        return checked;
    }

    private static void requireHealthy(PhaseResult result, boolean measured) {
        require(result.unexpectedResponses() == 0, "unexpected phase responses: " + result.failures());
        require(result.timeouts() == 0, "phase timeouts: " + result.failures());
        require(result.admissionRejections() == 0, "phase admission rejections: " + result.failures());
        require(result.corruptions() == 0, "phase corruptions: " + result.failures());
        require(result.failures().isEmpty(), "phase failures: " + result.failures());
        if (measured) {
            require(result.successfulOperations() >= MINIMUM_PHASE_OPERATIONS,
                    result.operation() + " repetition " + result.repetition() + " concurrency "
                            + result.concurrency() + " completed only "
                            + result.successfulOperations() + " operations");
        }
    }

    private static RetirementConvergence awaitRetirementConvergence(
            Path root, Duration timeout) throws Exception {
        long started = System.nanoTime();
        long deadline = started + timeout.toNanos();
        long expectedReferences = latestReferenceCount(root);
        RepresentationEvidence last = null;
        long pendingMarkers = -1;
        while (System.nanoTime() < deadline) {
            try {
                last = inspectRepresentation(root);
                pendingMarkers = pendingMarkerCount(root);
            } catch (java.nio.file.NoSuchFileException concurrentRetirement) {
                Thread.sleep(100);
                continue;
            } catch (UncheckedIOException concurrentRetirement) {
                if (!(concurrentRetirement.getCause()
                        instanceof java.nio.file.NoSuchFileException)) {
                    throw concurrentRetirement;
                }
                Thread.sleep(100);
                continue;
            }
            if (last.manifestCount() == expectedReferences
                    && last.artifactReferences() == expectedReferences
                    && last.wholeObjectReferences() == expectedReferences
                    && last.physicalWholeObjectFiles() == expectedReferences
                    && last.temporaryFiles() == 0
                    && pendingMarkers == 0) {
                return new RetirementConvergence(last,
                    TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
            }
            Thread.sleep(100);
        }
        throw new AssertionError("background retirement did not converge: references="
            + expectedReferences + ", representation=" + last + ", pendingMarkers="
            + pendingMarkers);
    }

    private static long latestReferenceCount(Path root) throws IOException {
        Path references = root.resolve("metadata/s3-object-references");
        if (!Files.isDirectory(references)) {
            return 0;
        }
        try (var paths = Files.walk(references)) {
            return paths.filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".properties"))
                .count();
        }
    }

    private static long pendingMarkerCount(Path root) throws IOException {
        Path pending = root.resolve("metadata/gc/pending");
        if (!Files.isDirectory(pending)) {
            return 0;
        }
        try (var paths = Files.list(pending)) {
            return paths.filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".pending"))
                .count();
        }
    }

    private static RepresentationEvidence inspectRepresentation(Path root) throws Exception {
        Path manifestsRoot = root.resolve("metadata/manifests");
        List<Path> manifests;
        try (var paths = Files.exists(manifestsRoot) ? Files.list(manifestsRoot) : java.util.stream.Stream.<Path>empty()) {
            manifests = paths.filter(path -> path.getFileName().toString().endsWith(".properties"))
                    .sorted().toList();
        }
        long references = 0;
        long wholeObjectReferences = 0;
        long ecLayouts = 0;
        for (Path manifest : manifests) {
            Properties properties = new Properties();
            try (var reader = Files.newBufferedReader(manifest, StandardCharsets.UTF_8)) {
                properties.load(reader);
            }
            require("PLAIN".equals(properties.getProperty("storageClassId")),
                    "manifest did not record PLAIN storage class");
            int artifactCount = Integer.parseInt(properties.getProperty("artifactCount", "0"));
            require(artifactCount > 0, "manifest has no typed artifacts");
            for (int index = 0; index < artifactCount; index++) {
                String prefix = "artifact." + index + ".";
                references++;
                if ("WHOLE_OBJECT".equals(properties.getProperty(prefix + "kind"))) {
                    wholeObjectReferences++;
                }
                if (Boolean.parseBoolean(properties.getProperty(prefix + "ecLayout.present", "false"))) {
                    ecLayouts++;
                }
            }
        }

        long wholeObjectFiles = 0;
        long chunkFiles = 0;
        long temporaryFiles = 0;
        if (Files.exists(root)) {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.filter(Files::isRegularFile).toList()) {
                    String relative = root.relativize(path).toString().replace('\\', '/');
                    String name = path.getFileName().toString();
                    if (name.contains(".tmp.") || name.endsWith(".tmp") || name.endsWith(".part")) {
                        temporaryFiles++;
                    }
                    if (relative.contains("/whole-objects/") && !name.endsWith(".sha256")) {
                        wholeObjectFiles++;
                    }
                    if (relative.contains("/chunks/")) chunkFiles++;
                }
            }
        }
        return new RepresentationEvidence(latestReferenceCount(root), manifests.size(),
                references, wholeObjectReferences, ecLayouts, wholeObjectFiles,
                chunkFiles, temporaryFiles, pendingMarkerCount(root));
    }

    private static void writeEvidence(Result result, Path log, Path extractedPolicy,
            long usableBytesAtStart, SecurityMaterial security) throws Exception {
        Path directory = result.resultDirectory();
        Path rssFile = directory.resolve("rss-samples.jsonl");
        StringBuilder rssJson = new StringBuilder();
        for (RssSample sample : result.rssSamples()) {
            rssJson.append(JSON.writeValueAsString(Map.of(
                    "elapsedSeconds", sample.elapsedSeconds(),
                    "rssBytes", sample.rssBytes()))).append('\n');
        }
        Files.writeString(rssFile, rssJson, StandardCharsets.UTF_8);

        Path representationFile = directory.resolve("representation-evidence.json");
        Map<String, Object> representation = new LinkedHashMap<>();
        representation.put("storageClass", "PLAIN");
        representation.put("replicationFactor", 1);
        representation.put("deduplicationEnabled", false);
        representation.put("compressionEnabled", false);
        representation.put("encryptionEnabled", false);
        representation.put("erasureCodingEnabled", false);
        representation.put("latestReferences", result.representation().latestReferences());
        representation.put("manifestCount", result.representation().manifestCount());
        representation.put("artifactReferences", result.representation().artifactReferences());
        representation.put("wholeObjectReferences", result.representation().wholeObjectReferences());
        representation.put("ecLayoutReferences", result.representation().ecLayoutReferences());
        representation.put("physicalWholeObjectFiles", result.representation().physicalWholeObjectFiles());
        representation.put("chunkPayloadFiles", result.representation().chunkPayloadFiles());
        representation.put("temporaryFiles", result.representation().temporaryFiles());
        representation.put("pendingMarkers", result.representation().pendingMarkers());
        representation.put("policySha256", result.policyChecksum());
        Files.writeString(representationFile,
                JSON.writerWithDefaultPrettyPrinter().writeValueAsString(representation) + "\n",
                StandardCharsets.UTF_8);

        Map<String, String> checksums = new TreeMap<>();
        checksums.put("child.log", sha256Hex(Files.readAllBytes(log)));
        checksums.put("representation-evidence.json", sha256Hex(Files.readAllBytes(representationFile)));
        checksums.put("rss-samples.jsonl", sha256Hex(Files.readAllBytes(rssFile)));

        List<Map<String, Object>> phaseResults = result.phases().stream()
                .map(SingleNodeNoEcPerformanceValidation::phaseMap).toList();
        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 1);
        manifest.put("sourceRevision", command(List.of("git", "rev-parse", "HEAD"), Duration.ofSeconds(10)).trim());
        manifest.put("dirtyTree", !command(List.of("git", "status", "--porcelain"), Duration.ofSeconds(10)).isBlank());
        manifest.put("releaseLine", "0.1.x");
        manifest.put("validationMode", MODE);
        manifest.put("seed", SEED);
        manifest.put("endpoint", "real loopback TCP");
        manifest.put("workload", Map.of(
                "objectBytes", OBJECT_BYTES,
                "warmupSeconds", WARMUP_SECONDS,
                "phaseSeconds", PHASE_SECONDS,
                "repetitions", REPETITIONS,
                "concurrency", CONCURRENCY,
                "model", "closed-loop-no-pacing",
                "getMode", "cache-hot"));
        manifest.put("runtime", Map.ofEntries(
                Map.entry("javaVendor", System.getProperty("java.vendor")),
                Map.entry("javaVersion", System.getProperty("java.version")),
                Map.entry("maximumHeap", "512m"),
                Map.entry("jvmActiveProcessorCount", ACTIVE_PROCESSORS),
                Map.entry("scenarioEventRecorderEnabled", false),
                Map.entry("filesystemReadThreads", 4),
                Map.entry("filesystemReadQueueCapacity", 128),
                Map.entry("filesystemRetirementEnabled",
                    result.runtimeRetirementEnabled()),
                Map.entry("filesystemRetirementThreads",
                    result.runtimeRetirementEnabled() ? 4 : 0),
                Map.entry("filesystemRetirementWorkerThreadsObserved",
                    result.retirementWorkerThreads()),
                Map.entry("filesystemRetirementQueueCapacity",
                    result.runtimeRetirementEnabled() ? 256 : 0),
                Map.entry("hostProcessorCount", Runtime.getRuntime().availableProcessors()),
                Map.entry("operatingSystem", System.getProperty("os.name") + " " + System.getProperty("os.arch")),
                Map.entry("kernel", command(List.of("uname", "-srmo"), Duration.ofSeconds(10)).trim()),
                Map.entry("cpuModel", cpuModel())));
        manifest.put("filesystem", Map.of(
                "type", Files.getFileStore(directory).type(),
                "name", Files.getFileStore(directory).name(),
                "usableBytesAtStart", usableBytesAtStart));
        manifest.put("security", Map.of(
                "mode", "AWS SigV4",
                "credentialScope", "one test bucket",
                "auditMode", "tamper-evident-buffered-file-append",
                "auditEvents", result.auditEvents(),
                "auditBytes", result.auditBytes(),
                "transientCredentialsAndAuditRemoved", result.credentialsRemoved(),
                "credentialValuesRecorded", false));
        manifest.put("storagePolicy", Map.of(
                "id", "plain-streaming",
                "storageClass", "PLAIN",
                "replicationFactor", 1,
                "deduplication", false,
                "compression", false,
                "encryption", false,
                "erasureCoding", false,
                "sha256", result.policyChecksum()));
        manifest.put("phaseOrder", phaseResults.stream()
                .map(phase -> phase.get("phaseId")).toList());
        manifest.put("phases", phaseResults);
        manifest.put("integrity", Map.of(
                "checksummedGetResponses", result.checksummedGets(),
                "sampledAcknowledgedPuts", result.checksummedPuts(),
                "corruptions", 0));
        manifest.put("resources", Map.of(
                "observedHeapMaximumBytes", result.observedHeapMaximumBytes(),
                "postGcHeapBytes", result.postGcHeapBytes(),
                "observedProcessRssMaximumBytes", result.observedRssMaximumBytes(),
                "rssSampleCount", result.rssSamples().size(),
                "containerMemoryLimit", "not-applied-child-jvm"));
        manifest.put("physicalRepresentation", representation);
        manifest.put("retirement", Map.of(
                "runtimeEnabled", result.runtimeRetirementEnabled(),
                "workerThreadsObserved", result.retirementWorkerThreads(),
                "retainedObsoleteGenerations", Math.max(0,
                    result.representation().manifestCount()
                        - result.representation().latestReferences()),
                "convergenceMillisAfterMeasuredPhases",
                    result.retirementConvergenceMillis(),
                "pendingMarkersAfterObservation",
                    result.representation().pendingMarkers(),
                "pendingMarkersAfterConvergence",
                    result.representation().pendingMarkers()));
        manifest.put("cleanup", Map.of(
                "runtimeCredentialsAndKeyRemoved", result.credentialsRemoved(),
                "storageRootRemovedAfterInspection", result.storageRootRemoved()));
        manifest.put("artifactChecksumsSha256", checksums);
        manifest.put("telemetryPolicy", Map.of(
                "forbidden", List.of("accessKey", "secretKey", "authorization", "signature",
                        "objectBody", "objectKey"),
                "credentialScanPassed", true));
        manifest.put("disclaimer", DISCLAIMER);

        Path resultFile = directory.resolve("result.json");
        Files.writeString(resultFile,
                JSON.writerWithDefaultPrettyPrinter().writeValueAsString(manifest) + "\n",
                StandardCharsets.UTF_8);
        String resultChecksum = sha256Hex(Files.readAllBytes(resultFile));
        String summary = """
                # Single-node no-EC performance characterization

                - Manifest: [`result.json`](result.json) — SHA-256 `%s`
                - Source revision: `%s`
                - Mode: signed S3 over real loopback TCP; `PLAIN` whole-object persistence
                - Curve: two repetitions of one-MiB PUT and cache-hot GET at concurrency 1, 4, 8, and 16
                - Integrity: %,d checked GET responses and %,d sampled acknowledged PUTs; zero corruption
                - Security audit: %,d buffered file-backed tamper-evident decisions / %,d bytes; runtime file removed
                - Resources: observed heap %,d B; post-GC heap %,d B; observed process RSS %,d B
                - Representation: %,d latest references / %,d manifests / %,d whole-object references / 0 EC layouts / 0 chunk payload files
                - Retirement: runtime enabled `%s`; %,d worker threads observed; convergence observation %,d ms; retained obsolete generations %,d
                - Cleanup: transient credentials, local key material, and inspected payload root removed

                %s.
                """.formatted(resultChecksum, manifest.get("sourceRevision"),
                result.checksummedGets(), result.checksummedPuts(),
                result.auditEvents(), result.auditBytes(),
                result.observedHeapMaximumBytes(), result.postGcHeapBytes(),
                result.observedRssMaximumBytes(),
                result.representation().latestReferences(),
                result.representation().manifestCount(),
                result.representation().wholeObjectReferences(),
                result.runtimeRetirementEnabled(), result.retirementWorkerThreads(),
                result.retirementConvergenceMillis(), Math.max(0,
                    result.representation().manifestCount()
                        - result.representation().latestReferences()),
                DISCLAIMER);
        Files.writeString(directory.resolve("summary.md"), summary, StandardCharsets.UTF_8);

        String evidence = Files.readString(resultFile) + Files.readString(representationFile)
                + Files.readString(rssFile) + Files.readString(log)
                + Files.readString(directory.resolve("summary.md"));
        require(!evidence.contains(security.accessKey()), "access key leaked to performance evidence");
        require(!evidence.contains(security.secretKey()), "secret key leaked to performance evidence");
        require(!evidence.contains("Authorization:"), "Authorization header leaked to performance evidence");
        require(!Files.exists(security.credentialFile()), "credential file survived evidence publication");
        require(!Files.exists(security.keyFile()), "local key file survived evidence publication");
        require(!Files.exists(security.auditFile()), "security audit file survived evidence publication");
        require(result.policyChecksum().equals(sha256Hex(Files.readAllBytes(extractedPolicy))),
                "recorded policy checksum changed before evidence publication");
    }

    private static Map<String, Object> phaseMap(PhaseResult phase) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("phaseId", phase.phaseId());
        result.put("operation", phase.operation().name());
        result.put("repetition", phase.repetition());
        result.put("concurrency", phase.concurrency());
        result.put("configuredSeconds", phase.configuredSeconds());
        result.put("elapsedMillis", phase.elapsedMillis());
        result.put("successfulOperations", phase.successfulOperations());
        result.put("payloadBytes", phase.payloadBytes());
        result.put("operationsPerSecond", phase.operationsPerSecond());
        result.put("mibPerSecond", phase.mibPerSecond());
        result.put("p50Millis", phase.p50Millis());
        result.put("p95Millis", phase.p95Millis());
        result.put("p99Millis", phase.p99Millis());
        result.put("maximumMillis", phase.maximumMillis());
        result.put("processCpuPercent", phase.processCpuPercent());
        result.put("processReadBytes", phase.processReadBytes());
        result.put("processWriteBytes", phase.processWriteBytes());
        result.put("unexpectedResponses", phase.unexpectedResponses());
        result.put("timeouts", phase.timeouts());
        result.put("admissionRejections", phase.admissionRejections());
        result.put("corruptions", phase.corruptions());
        return result;
    }

    private static SecurityMaterial createSecurityMaterial(Path runtime) throws Exception {
        SecureRandom random = new SecureRandom();
        byte[] accessRandom = new byte[10];
        byte[] secretRandom = new byte[32];
        random.nextBytes(accessRandom);
        random.nextBytes(secretRandom);
        String accessKey = "AKIA" + HexFormat.of().withUpperCase().formatHex(accessRandom);
        String secretKey = Base64.getUrlEncoder().withoutPadding().encodeToString(secretRandom);
        Path credentials = runtime.resolve("credentials.tsv");
        Path key = runtime.resolve("s3-master.key");
        Path audit = runtime.resolve("security-audit.log");
        Files.createDirectories(runtime);
        String line = String.join("\t",
                encodeCredential(accessKey), encodeCredential(secretKey),
                encodeCredential("no-ec-performance-runner"), "active") + "\n";
        Files.writeString(credentials, line, StandardCharsets.UTF_8);
        tighten(credentials);
        return new SecurityMaterial(accessKey, secretKey, credentials, key, audit);
    }

    private static String encodeCredential(String value) {
        return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void tighten(Path file) throws IOException {
        try {
            Files.setPosixFilePermissions(file, EnumSet.of(
                    PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
        } catch (UnsupportedOperationException ignored) {
            require(file.toFile().setReadable(false, false) && file.toFile().setWritable(false, false)
                            && file.toFile().setReadable(true, true) && file.toFile().setWritable(true, true),
                    "cannot restrict runtime credential file");
        }
    }

    private static ProcessSnapshot processSnapshot(long pid) {
        long cpuNanos = ProcessHandle.of(pid).flatMap(handle -> handle.info().totalCpuDuration())
                .map(Duration::toNanos).orElse(0L);
        long readBytes = 0;
        long writeBytes = 0;
        Path io = Path.of("/proc", Long.toString(pid), "io");
        if (Files.isRegularFile(io)) {
            try {
                for (String line : Files.readAllLines(io, StandardCharsets.UTF_8)) {
                    if (line.startsWith("read_bytes:")) readBytes = parseLongSuffix(line);
                    if (line.startsWith("write_bytes:")) writeBytes = parseLongSuffix(line);
                }
            } catch (IOException ignored) {
                // Process-level I/O counters are optional observations; zero means unavailable.
            }
        }
        return new ProcessSnapshot(cpuNanos, readBytes, writeBytes);
    }

    private static long parseLongSuffix(String line) {
        return Long.parseLong(line.substring(line.indexOf(':') + 1).trim());
    }

    private static void sampleRss(long pid, long elapsedSeconds, AtomicLong peak,
            List<RssSample> samples) {
        Path status = Path.of("/proc", Long.toString(pid), "status");
        if (!Files.isRegularFile(status)) return;
        try {
            Matcher matcher = RSS.matcher(Files.readString(status, StandardCharsets.UTF_8));
            if (!matcher.find()) return;
            long bytes = Long.parseLong(matcher.group(1)) * 1024L;
            peak.accumulateAndGet(bytes, Math::max);
            synchronized (samples) {
                if (samples.isEmpty()
                        || samples.getLast().elapsedSeconds() != elapsedSeconds) {
                    samples.add(new RssSample(elapsedSeconds, bytes));
                }
            }
        } catch (IOException ignored) {
            // Linux RSS is an observation, not an authorization or correctness oracle.
        }
    }

    private static long threadCount(long pid, String prefix) throws Exception {
        String output = command(
            List.of(jcmd(), Long.toString(pid), "Thread.print"),
            Duration.ofSeconds(30));
        String quotedPrefix = "\"" + prefix;
        return output.lines().filter(line -> line.startsWith(quotedPrefix)).count();
    }

    private static long heapUsed(long pid, boolean forceGc) throws Exception {
        if (forceGc) command(List.of(jcmd(), Long.toString(pid), "GC.run"), Duration.ofSeconds(30));
        String output = command(List.of(jcmd(), Long.toString(pid), "GC.heap_info"), Duration.ofSeconds(30));
        Matcher matcher = USED_HEAP.matcher(output);
        require(matcher.find(), "cannot parse child heap observation: " + bounded(output));
        long value = Long.parseLong(matcher.group(1));
        return value * switch (matcher.group(2).toUpperCase(Locale.ROOT)) {
            case "K" -> 1024L;
            case "M" -> 1024L * 1024;
            case "G" -> 1024L * 1024 * 1024;
            default -> throw new IllegalStateException("unknown heap unit");
        };
    }

    private static String jcmd() {
        return Path.of(System.getProperty("java.home"), "bin", "jcmd").toString();
    }

    private static String command(List<String> command, Duration timeout) throws Exception {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        boolean finished = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!finished) {
            process.destroyForcibly();
            throw new IOException("command timed out: " + command.getFirst());
        }
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (process.exitValue() != 0) {
            throw new IOException("command failed " + process.exitValue() + ": " + bounded(output));
        }
        return output;
    }

    private static String cpuModel() {
        Path cpuInfo = Path.of("/proc/cpuinfo");
        if (!Files.isRegularFile(cpuInfo)) return "unavailable";
        try {
            return Files.readAllLines(cpuInfo, StandardCharsets.UTF_8).stream()
                    .filter(line -> line.toLowerCase(Locale.ROOT).startsWith("model name"))
                    .map(line -> line.substring(line.indexOf(':') + 1).trim())
                    .findFirst().orElse("unavailable");
        } catch (IOException ignored) {
            return "unavailable";
        }
    }

    private static int availablePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    private static void expect(SignedResponse response, int status, String operation) {
        require(response.status() == status, operation + " returned " + response.status() + ": "
                + bounded(new String(response.body(), StandardCharsets.UTF_8)));
    }

    private static byte[][][] putPayloads() {
        byte[][][] payloads = new byte[16][PUT_SLOTS_PER_WORKER][];
        for (int worker = 0; worker < payloads.length; worker++) {
            for (int slot = 0; slot < payloads[worker].length; slot++) {
                byte[] value = deterministicBytes(OBJECT_BYTES, 0x21 + worker * 7 + slot * 13);
                value[0] = (byte) worker;
                value[1] = (byte) slot;
                payloads[worker][slot] = value;
            }
        }
        return payloads;
    }

    private static byte[] deterministicBytes(int size, int seed) {
        byte[] result = new byte[size];
        for (int offset = 0; offset < result.length; offset++) {
            result[offset] = (byte) ((offset * 31 + seed * 17) & 0xff);
        }
        return result;
    }

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (Exception failure) {
            throw new IllegalStateException("SHA-256 unavailable", failure);
        }
    }

    private static String sha256Hex(byte[] value) {
        return HexFormat.of().formatHex(sha256(value));
    }

    private static String bounded(String value) {
        if (value == null) return "";
        String redacted = value.replaceAll("(?i)Authorization[^\\s<]*", "Authorization:[redacted]");
        return redacted.length() <= 512 ? redacted : redacted.substring(0, 512);
    }

    private static void recreate(Path path) throws IOException {
        deleteRecursively(path);
        Files.createDirectories(path);
    }

    private static void deleteRecursivelyUnchecked(Path path) {
        try {
            deleteRecursively(path);
        } catch (IOException ignored) {
            // Best-effort cleanup is followed by explicit successful-path assertions.
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) return;
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    enum Operation { PUT, GET }

    record PhaseResult(String phaseId, Operation operation, int repetition, int concurrency,
                       int configuredSeconds, long elapsedMillis, long successfulOperations,
                       long payloadBytes, double operationsPerSecond, double mibPerSecond,
                       long p50Millis, long p95Millis, long p99Millis, long maximumMillis,
                       double processCpuPercent, long processReadBytes, long processWriteBytes,
                       long unexpectedResponses, long timeouts, long admissionRejections,
                       long corruptions, List<String> failures) {
    }

    record RepresentationEvidence(long latestReferences, long manifestCount,
                                  long artifactReferences, long wholeObjectReferences,
                                  long ecLayoutReferences, long physicalWholeObjectFiles,
                                  long chunkPayloadFiles, long temporaryFiles,
                                  long pendingMarkers) {
    }

    record RssSample(long elapsedSeconds, long rssBytes) {
    }

    record RetirementConvergence(RepresentationEvidence representation, long elapsedMillis) {
    }

    record Result(String mode, String seed, Path resultDirectory, List<PhaseResult> phases,
                  long checksummedGets, long checksummedPuts,
                  long auditEvents, long auditBytes,
                  long observedHeapMaximumBytes, long postGcHeapBytes,
                  long observedRssMaximumBytes, List<RssSample> rssSamples,
                  RepresentationEvidence representation, String policyChecksum,
                  long measuredElapsedMillis, boolean runtimeRetirementEnabled,
                  long retirementWorkerThreads, long retirementConvergenceMillis,
                  boolean credentialsRemoved, boolean storageRootRemoved) {
        Result {
            phases = List.copyOf(phases);
            rssSamples = List.copyOf(rssSamples);
        }

        Result withCleanup(boolean credentials, boolean storageRemoved) {
            return new Result(mode, seed, resultDirectory, phases, checksummedGets,
                    checksummedPuts, auditEvents, auditBytes,
                    observedHeapMaximumBytes, postGcHeapBytes,
                    observedRssMaximumBytes, rssSamples, representation, policyChecksum,
                    measuredElapsedMillis, runtimeRetirementEnabled,
                    retirementWorkerThreads, retirementConvergenceMillis,
                    credentials, storageRemoved);
        }
    }

    private record SecurityMaterial(String accessKey, String secretKey,
                                    Path credentialFile, Path keyFile, Path auditFile) {
    }

    private record SignedResponse(int status, byte[] body) {
        SignedResponse {
            body = body == null ? EMPTY : body.clone();
        }

        @Override public byte[] body() { return body.clone(); }
    }

    private record PhaseExecution(PhaseResult result, Map<String, byte[]> writtenObjects,
                                  long checksummedGets) {
    }

    private record ProcessSnapshot(long cpuNanos, long readBytes, long writeBytes) {
    }

    private static final class PhaseStats {
        private final LongAdder successes = new LongAdder();
        private final LongAdder payloadBytes = new LongAdder();
        private final LongAdder unexpected = new LongAdder();
        private final LongAdder timeouts = new LongAdder();
        private final LongAdder rejections = new LongAdder();
        private final LongAdder corruptions = new LongAdder();
        private final LongAdder checksummedGets = new LongAdder();
        private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();

        void failure(String failure) {
            if (failures.size() < 20) failures.add(bounded(failure));
        }

        PhaseResult result(Operation operation, int repetition, int concurrency,
                int configuredSeconds, long elapsedNanos, ProcessSnapshot before,
                ProcessSnapshot after) {
            List<Long> sorted = latencies.stream().sorted().toList();
            double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
            long operations = successes.sum();
            long bytes = payloadBytes.sum();
            double cpu = elapsedNanos == 0 ? 0
                    : Math.max(0, after.cpuNanos() - before.cpuNanos()) * 100.0 / elapsedNanos;
            String phaseId = "r" + repetition + "-" + operation.name().toLowerCase(Locale.ROOT)
                    + "-c" + concurrency;
            return new PhaseResult(phaseId, operation, repetition, concurrency,
                    configuredSeconds, TimeUnit.NANOSECONDS.toMillis(elapsedNanos),
                    operations, bytes, operations / elapsedSeconds,
                    bytes / 1024.0 / 1024.0 / elapsedSeconds,
                    percentileMillis(sorted, 50), percentileMillis(sorted, 95),
                    percentileMillis(sorted, 99), percentileMillis(sorted, 100),
                    cpu, Math.max(0, after.readBytes() - before.readBytes()),
                    Math.max(0, after.writeBytes() - before.writeBytes()),
                    unexpected.sum(), timeouts.sum(), rejections.sum(), corruptions.sum(),
                    List.copyOf(failures));
        }
    }

    private static long percentileMillis(List<Long> sortedNanos, int percentile) {
        if (sortedNanos.isEmpty()) return 0;
        int index = Math.max(0, (int) Math.ceil(percentile / 100.0 * sortedNanos.size()) - 1);
        return TimeUnit.NANOSECONDS.toMillis(sortedNanos.get(Math.min(index, sortedNanos.size() - 1)));
    }

    private static final class SignedClient {
        private final int port;
        private final String host;
        private final String accessKey;
        private final String secretKey;
        private final HttpClient http;

        SignedClient(int port, String accessKey, String secretKey) {
            this.port = port;
            this.host = "127.0.0.1:" + port;
            this.accessKey = accessKey;
            this.secretKey = secretKey;
            this.http = HttpClient.newBuilder()
                    .version(HttpClient.Version.HTTP_1_1)
                    .connectTimeout(Duration.ofSeconds(10))
                    .build();
        }

        SignedResponse request(String method, String rawPath, byte[] body,
                Map<String, String> additionalHeaders) throws Exception {
            byte[] payload = body == null ? EMPTY : body;
            Instant now = Instant.now();
            String amzDate = AMZ_DATE.format(now);
            String shortDate = SHORT_DATE.format(now);
            String payloadHash = sha256Hex(payload);
            TreeMap<String, String> signed = new TreeMap<>();
            signed.put("host", host);
            signed.put("x-amz-content-sha256", payloadHash);
            signed.put("x-amz-date", amzDate);
            additionalHeaders.forEach((name, value) -> signed.put(
                    name.toLowerCase(Locale.ROOT), value.trim().replaceAll("\\s+", " ")));
            String signedHeaders = String.join(";", signed.keySet());
            StringBuilder canonicalHeaders = new StringBuilder();
            signed.forEach((name, value) -> canonicalHeaders.append(name).append(':')
                    .append(value).append('\n'));
            String canonicalRequest = method + "\n" + rawPath + "\n\n"
                    + canonicalHeaders + "\n" + signedHeaders + "\n" + payloadHash;
            String scope = shortDate + "/us-east-1/s3/aws4_request";
            String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
                    + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
            byte[] signingKey = hmac(hmac(hmac(hmac(
                    ("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), shortDate),
                    "us-east-1"), "s3"), "aws4_request");
            String authorization = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
                    + ", SignedHeaders=" + signedHeaders + ", Signature="
                    + HexFormat.of().formatHex(hmac(signingKey, stringToSign));

            HttpRequest.Builder request = HttpRequest.newBuilder(
                            URI.create("http://" + host + rawPath))
                    .timeout(Duration.ofSeconds(30))
                    .header("x-amz-date", amzDate)
                    .header("x-amz-content-sha256", payloadHash)
                    .header("Authorization", authorization);
            additionalHeaders.forEach(request::header);
            request.method(method, payload.length == 0
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofByteArray(payload));
            HttpResponse<byte[]> response = http.send(request.build(),
                    HttpResponse.BodyHandlers.ofByteArray());
            return new SignedResponse(response.statusCode(), response.body());
        }
    }

    private static byte[] hmac(byte[] key, String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
        } catch (Exception failure) {
            throw new IllegalStateException("cannot calculate SigV4 HMAC", failure);
        }
    }
}
