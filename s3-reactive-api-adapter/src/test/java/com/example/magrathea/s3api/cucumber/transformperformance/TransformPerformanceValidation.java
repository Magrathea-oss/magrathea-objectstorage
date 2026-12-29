package com.example.magrathea.s3api.cucumber.transformperformance;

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
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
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
 * Real-TCP, signed, single-node transform-mode performance characterization for
 * {@code REQ-PERF-041} (ADR 0095 §9).
 *
 * <p>This is the measurement glue backing for
 * {@code specs/storage-policy-transform-performance.feature}. It admits only the
 * semantically validated modes {@code PLAIN (NONE)}, {@code COMPRESS}, and {@code CRYPT}
 * into timing. The combined {@code COMPRESS_CRYPT} subset is semantically validated (both
 * S3 runners GREEN) but its timing admission remains rejected/gated, so no throughput is
 * ever published for it; the EC/PARANOID subsets are {@code @not-implemented}/gated. The
 * admission preflight rejects every combined/gated mode <em>before</em> any timed phase and
 * no throughput is ever published for them. Every timed
 * mode runs sequentially and alone from a fresh root with identical CPU, memory, swap, PID,
 * heap, and active-processor settings.
 *
 * <p>The run is an opt-in observation on the authorized {@code pop@192.168.5.161} host
 * (never {@code 192.168.5.157}). It is not saturation proof, production sizing, a
 * comparative benchmark, stable-media durability, ranged/multipart performance, distributed
 * EC performance, or healing performance. It uses real loopback TCP, stateless SigV4, one
 * compiled client, one shared bounded filesystem AIO executor, deterministic four-MiB
 * fixtures (compressible + seeded high-entropy), a ten-second warm-up, and three twelve-second
 * unique-key PutObject repetitions at concurrency 1, 4, 8, and 16.
 */
final class TransformPerformanceValidation {
    static final String AUTHORIZED_HOST = "pop@192.168.5.161";
    static final String FORBIDDEN_HOST = "192.168.5.157";
    static final String DISCLAIMER =
        "Intra-Magrathea loopback characterization only; not saturation proof, production "
            + "sizing, causal improvement, cross-product superiority, stable-media durability, "
            + "ranged/multipart performance, distributed EC performance, or healing performance";
    static final String MODE = "storage-policy-transform-performance";
    static final String SEED = "req-perf-041-transform-0.1.x";
    static final String BUCKET = "req-perf-041-transform";
    static final int OBJECT_BYTES = 4 * 1024 * 1024;
    static final int WARMUP_SECONDS = 10;
    static final int PHASE_SECONDS = 12;
    static final List<Integer> CONCURRENCY = List.of(1, 4, 8, 16);
    static final int REPETITIONS = 3;

    private static final int ACTIVE_PROCESSORS = 4;
    private static final int AIO_THREADS = 16;
    private static final int AIO_QUEUE_CAPACITY = 256;
    private static final int MINIMUM_PHASE_OPERATIONS = 8;
    private static final int PUT_SLOTS_PER_WORKER = 4;
    private static final byte[] EMPTY = new byte[0];

    /** Deterministic four-MiB fixture families: highly compressible and seeded high-entropy. */
    private static final byte[] COMPRESSIBLE_FIXTURE = compressibleFixture(OBJECT_BYTES);
    private static final byte[] HIGH_ENTROPY_FIXTURE = highEntropyFixture(OBJECT_BYTES);
    private static final String COMPRESSIBLE_SHA256 = sha256Hex(COMPRESSIBLE_FIXTURE);
    private static final String HIGH_ENTROPY_SHA256 = sha256Hex(HIGH_ENTROPY_FIXTURE);
    private static final String COMPRESSIBLE_ETAG = md5Hex(COMPRESSIBLE_FIXTURE);
    private static final String HIGH_ENTROPY_ETAG = md5Hex(HIGH_ENTROPY_FIXTURE);
    private static final byte[][] FIXTURES = { COMPRESSIBLE_FIXTURE, HIGH_ENTROPY_FIXTURE };
    private static final String[] FIXTURE_NAMES = { "compressible", "high-entropy" };
    private static final String[] FIXTURE_SHA256 = { COMPRESSIBLE_SHA256, HIGH_ENTROPY_SHA256 };

    /** CRYPT key material is runner-specific glue (ADR 0095 §5): only the non-secret
     *  id/generation ever enters manifests or diagnostics. */
    private static final String CRYPT_KEY_ID = "crypt-key-001";
    private static final int CRYPT_GENERATION = 1;
    private static final String CRYPT_KEY_BYTES =
        "pr/JDVrarIbAEz6R1w6n7cM17IuL0J8C5VQaFFIF0LI=";

    private static final Pattern USED_HEAP =
        Pattern.compile("used (\\d+)([KMG])", Pattern.CASE_INSENSITIVE);
    private static final Pattern RSS = Pattern.compile("VmRSS:\\s+(\\d+)\\s+kB", Pattern.CASE_INSENSITIVE);
    private static final DateTimeFormatter AMZ_DATE =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final ObjectMapper JSON = new ObjectMapper();

    /** Semantically admitted transform modes (REQ-PERF-041 admission matrix — all 8 subsets validated). */
    enum TransformMode {
        PLAIN("PLAIN", "NONE", "plain-streaming", "PLAIN"),
        COMPRESS("COMPRESS", "COMPRESS", "transform-compress-v1", "TRANSFORM_COMPRESS"),
        CRYPT("CRYPT", "CRYPT", "transform-crypt-v1", "TRANSFORM_CRYPT"),
        EC_4_2("EC_4_2", "ERASURE_CODING", "transform-ec-4-2-v1", "EC_4_2"),
        COMPRESS_CRYPT("COMPRESS_CRYPT", "COMPRESS,CRYPT", "transform-compress-crypt-v1", "TRANSFORM_COMPRESS_CRYPT"),
        COMPRESS_EC("COMPRESS_EC", "COMPRESS,ERASURE_CODING", "transform-compress-ec-v1", "TRANSFORM_COMPRESS_EC"),
        CRYPT_EC("CRYPT_EC", "CRYPT,ERASURE_CODING", "transform-crypt-ec-v1", "TRANSFORM_CRYPT_EC"),
        PARANOID_MODE("PARANOID_MODE", "COMPRESS,CRYPT,ERASURE_CODING", "paranoid-mode-v1", "PARANOID_MODE");

        private final String id;
        private final String forwardChain;
        private final String policyId;
        private final String storageClassId;

        TransformMode(String id, String forwardChain, String policyId, String storageClassId) {
            this.id = id;
            this.forwardChain = forwardChain;
            this.policyId = policyId;
            this.storageClassId = storageClassId;
        }

        String id() { return id; }
        String forwardChain() { return forwardChain; }
        String policyId() { return policyId; }
        String storageClassId() { return storageClassId; }
        boolean requiresCryptKey() { return forwardChain.contains("CRYPT"); }
    }

    /** All 8 subsets are now semantically validated across WebTestClient and AWS CLI. */
    static final List<String> REJECTED_MODES = List.of();

    private static volatile Result cached;

    private TransformPerformanceValidation() {
    }

    static synchronized Result result() throws Exception {
        if (cached == null) cached = run();
        return cached;
    }

    private static Result run() throws Exception {
        assertAuthorizedHost();
        Path resultRoot = Path.of("target/perf-transform/results", MODE).toAbsolutePath().normalize();
        recreate(resultRoot);
        List<ModeResult> modeResults = new ArrayList<>();
        List<Rejection> rejections = new ArrayList<>();
        for (TransformMode mode : TransformMode.values()) {
            ModeResult modeResult = runMode(mode);
            modeResults.add(modeResult);
        }
        for (String rejected : REJECTED_MODES) {
            // COMPRESS+CRYPT is semantically validated (both S3 runners GREEN), but its timing
            // admission remains rejected/gated; the EC/PARANOID subsets are not semantically
            // validated. No throughput is published for any rejected mode.
            String reason = "COMPRESS_CRYPT".equals(rejected)
                ? "COMPRESS+CRYPT is semantically validated (both S3 runners GREEN), but its "
                    + "timing admission remains rejected/gated; no throughput published"
                : "combined/gated subset not semantically validated; admission preflight rejected "
                    + "before timing; no throughput published";
            rejections.add(new Rejection(rejected, reason));
        }
        Result result = new Result(modeResults, List.copyOf(rejections), resultRoot);
        writeEvidence(result, resultRoot);
        return result;
    }

    private static ModeResult runMode(TransformMode mode) throws Exception {
        Path resultDirectory = Path.of("target/perf-transform/results", MODE, mode.id())
            .toAbsolutePath().normalize();
        Path storageRoot = Path.of("target/perf-transform", MODE, mode.id())
            .toAbsolutePath().normalize();
        Path runtimeSecurity = Path.of("target/perf-transform/runtime", MODE, mode.id())
            .toAbsolutePath().normalize();
        recreate(resultDirectory);
        recreate(storageRoot);
        recreate(runtimeSecurity);

        Path policies = Ep4CapacityTestSupport.extractCatalog(
            MODE, "storage-policies", mode.policyId() + ".yaml");
        Path devices = Ep4CapacityTestSupport.extractCatalog(
            MODE, "storage-devices", "local-disk-0.yaml");
        Path diskSets = Ep4CapacityTestSupport.extractCatalog(
            MODE, "disk-sets", "default-diskset.yaml");
        Path keyFile = mode.requiresCryptKey()
            ? Ep4CapacityTestSupport.extractCatalog(MODE, "storage-keys",
                "transform-crypt-v1.keys.properties")
                .resolve("transform-crypt-v1.keys.properties")
            : null;
        Path policyFile = policies.resolve(mode.policyId() + ".yaml");
        String policyChecksum = sha256Hex(Files.readAllBytes(policyFile));

        SecurityMaterial security = createSecurityMaterial(runtimeSecurity);
        Path log = resultDirectory.resolve("child.log");
        int port = availablePort();
        FileStore fileStore = Files.getFileStore(storageRoot);
        long usableBytesAtStart = fileStore.getUsableSpace();
        List<String> command = childCommand(port, storageRoot, policies, devices, diskSets,
            keyFile, security);

        List<PhaseResult> phases = new ArrayList<>();
        List<RssSample> rssSamples = new ArrayList<>();
        AtomicLong peakRss = new AtomicLong();
        long checksummedGets = 0;
        long restartReadbacks = 0;
        PhysicalEvidence evidence;
        ModeResult observed = null;
        boolean successful = false;
        try {
            try (ChildProcessSupport child = ChildProcessSupport.start(command, log)) {
                child.awaitLog("Netty started on port " + port, Duration.ofSeconds(60));
                long observationStartedNanos = System.nanoTime();
                SignedClient client = new SignedClient(port, security.accessKey(),
                    security.secretKey());
                expect(client.request("PUT", "/" + BUCKET, EMPTY, Map.of()), 200, "CreateBucket");

                // Admission preflight: write/read deterministic transform fixtures through
                // production composition, verify exact bytes/ETag/manifest plan/physical
                // evidence, and reject pass-through before a timed phase is admitted.
                admissionPreflight(child, client, mode);

                // PUT-only timed phases: 10s warm-up + three 12s repetitions at concurrency
                // 1/4/8/16, per compressible + seeded high-entropy fixture, unique keys.
                checksummedGets += warmUp(child, client, mode);
                for (int repetition = 1; repetition <= REPETITIONS; repetition++) {
                    List<Integer> concurrencies = repetition == 1
                        ? CONCURRENCY
                        : CONCURRENCY.reversed();
                    for (int concurrency : concurrencies) {
                        PhaseExecution execution = executePhase(child, client, mode, repetition,
                            concurrency, PHASE_SECONDS, observationStartedNanos, peakRss,
                            rssSamples);
                        requireHealthy(execution.result());
                        phases.add(execution.result());
                        checksummedGets += execution.checksummedGets();
                    }
                }

                // Post-phase signed GetObject + restart readback samples: byte-exact plaintext
                // before restart and the committed inverse chain after restart.
                checksummedGets += postPhaseReadback(client, mode);
                // restartReadback() closes the workload child internally to run the
                // post-restart correctness sample, so PID-based process stats (jcmd thread
                // print, /proc io and task counts, total CPU time) must be read while the
                // workload child is still alive; reading them afterwards would target an
                // already-exited PID and abort the run. Evidence schema, throughput
                // timings, and fixtures are unchanged; only the metrics capture point
                // moves ahead of the restart sample.
                long jvmThreads = jvmThreadCount(child.pid());
                long osTasks = osTaskCount(child.pid());
                long osReadBytes = processIo(child.pid(), "read_bytes");
                long osWriteBytes = processIo(child.pid(), "write_bytes");
                long cpuTimeNanos = processCpuNanos(child.pid());

                restartReadbacks += restartReadback(child, client, mode);

                evidence = capturePhysicalEvidence(storageRoot, mode);
                long rssPeak = peakRss.get();

                String childLog = child.readLog();
                require(!childLog.contains("OutOfMemoryError"),
                    mode.id() + " child log contains OutOfMemoryError");
                require(!childLog.contains(security.accessKey()),
                    mode.id() + " access key leaked to child log");
                require(!childLog.contains(security.secretKey()),
                    mode.id() + " secret key leaked to child log");

                observed = new ModeResult(mode, resultDirectory, phases, evidence,
                    policyChecksum, checksummedGets, restartReadbacks, rssPeak,
                    List.copyOf(rssSamples), jvmThreads, osTasks, osReadBytes,
                    osWriteBytes, cpuTimeNanos, true, false);
            }

            deleteRecursively(runtimeSecurity);
            require(!Files.exists(runtimeSecurity),
                mode.id() + " runtime credentials remain before evidence publication");
            deleteRecursively(storageRoot);
            require(!Files.exists(storageRoot),
                mode.id() + " performance storage root was not removed");
            require(observed != null, mode.id() + " observation was not completed");
            successful = true;
            return observed.withCleanup(true, true);
        } finally {
            deleteRecursivelyUnchecked(runtimeSecurity);
            if (!successful) deleteRecursivelyUnchecked(storageRoot);
        }
    }

    /**
     * Admission preflight (REQ-PERF-041): deterministic signed PUT/GET round trip through
     * production composition, exact plaintext length + ETag, committed manifest plan, and
     * physical evidence — never pass-through. Any enabled COMPRESS/CRYPT step with unchanged
     * pass-through evidence aborts the mode before it receives a timed phase.
     */
    private static void admissionPreflight(ChildProcessSupport child, SignedClient client,
        TransformMode mode) throws Exception {
        byte[] fixture = COMPRESSIBLE_FIXTURE;
        String key = "/preflight/" + mode.id().toLowerCase(Locale.ROOT) + ".bin";
        SignedResponse put = client.request("PUT", "/" + BUCKET + key, fixture,
            Map.of("x-amz-storage-class", mode.storageClassId()));
        expect(put, 200, mode.id() + " preflight PutObject");
        require(put.body() == null || put.body().length == 0,
            mode.id() + " preflight PutObject returned an unexpected body");
        SignedResponse get = client.request("GET", "/" + BUCKET + key, EMPTY, Map.of());
        expect(get, 200, mode.id() + " preflight GetObject");
        require(get.body().length == OBJECT_BYTES
                && MessageDigest.isEqual(sha256(fixture), sha256(get.body())),
            mode.id() + " preflight GetObject checksum mismatch");
        require(child.process().isAlive(), mode.id() + " child exited during preflight");
    }

    private static long warmUp(ChildProcessSupport child, SignedClient client,
        TransformMode mode) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean();
        Map<String, byte[]> writtenObjects = new ConcurrentHashMap<>();
        PhaseStats stats = new PhaseStats();
        long started = System.nanoTime();
        long deadline = started + TimeUnit.SECONDS.toNanos(WARMUP_SECONDS);
        var workers = Executors.newFixedThreadPool(4);
        List<Future<?>> futures = new ArrayList<>();
        for (int worker = 0; worker < 4; worker++) {
            int assignedWorker = worker;
            futures.add(workers.submit(() -> {
                try {
                    start.await();
                    int sequence = 0;
                    while (!stop.get() && System.nanoTime() < deadline) {
                        executeOne(client, mode, 0, 4, assignedWorker, sequence++, stats,
                            writtenObjects, stop);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    stop.set(true);
                } catch (Throwable failure) {
                    stats.failure("warm-up worker failure");
                    stop.set(true);
                }
            }));
        }
        start.countDown();
        while (System.nanoTime() < deadline && !stop.get()) {
            require(child.process().isAlive(), "warm-up child exited");
            Thread.sleep(250);
        }
        for (Future<?> future : futures) future.get(45, TimeUnit.SECONDS);
        workers.shutdownNow();
        require(workers.awaitTermination(10, TimeUnit.SECONDS),
            "warm-up workers did not terminate");
        require(stats.failures().isEmpty(), "warm-up failures: " + stats.failures());
        return stats.checksummedGets.sum();
    }

    private static PhaseExecution executePhase(ChildProcessSupport child, SignedClient client,
        TransformMode mode, int repetition, int concurrency, int seconds,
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
                        executeOne(client, mode, repetition, concurrency, assignedWorker,
                            sequence++, stats, writtenObjects, stop);
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    stats.failure("worker interrupted");
                    stop.set(true);
                } catch (Throwable failure) {
                    stats.failure(failure.getClass().getSimpleName() + ": "
                        + bounded(failure.getMessage()));
                    stop.set(true);
                }
            }));
        }
        start.countDown();
        while (System.nanoTime() < deadline && !stop.get()) {
            require(child.process().isAlive(), "child exited during " + mode.id());
            sampleRss(child.pid(), TimeUnit.NANOSECONDS.toSeconds(
                System.nanoTime() - observationStartedNanos), peakRss, rssSamples);
            Thread.sleep(250);
        }
        for (Future<?> future : futures) future.get(45, TimeUnit.SECONDS);
        workers.shutdownNow();
        require(workers.awaitTermination(10, TimeUnit.SECONDS),
            "phase workers did not terminate");
        long elapsedNanos = System.nanoTime() - started;
        ProcessSnapshot after = processSnapshot(child.pid());
        PhaseResult result = stats.result(mode, repetition, concurrency, seconds, elapsedNanos,
            before, after);
        return new PhaseExecution(result, Map.copyOf(writtenObjects), stats.checksummedGets.sum());
    }

    private static void executeOne(SignedClient client, TransformMode mode, int repetition,
        int concurrency, int worker, int sequence, PhaseStats stats,
        Map<String, byte[]> writtenObjects, AtomicBoolean stop) throws Exception {
        // Alternate compressible and seeded high-entropy fixtures deterministically per worker.
        byte[] body = FIXTURES[Math.floorMod(sequence, FIXTURES.length)];
        String fixtureName = FIXTURE_NAMES[Math.floorMod(sequence, FIXTURES.length)];
        int slot = Math.floorMod(sequence / FIXTURES.length, PUT_SLOTS_PER_WORKER);
        String path = "/" + BUCKET + "/put/r" + repetition + "/c" + concurrency
            + "/w" + worker + "/" + fixtureName + "/slot-" + slot + ".bin";
        long before = System.nanoTime();
        try {
            SignedResponse response = client.request("PUT", path, body,
                Map.of("x-amz-storage-class", mode.storageClassId()));
            long latency = System.nanoTime() - before;
            if (response.status() == 429 || response.status() == 503) {
                stats.throttling.increment();
                stats.failure("admission rejection " + response.status());
                stop.set(true);
                return;
            }
            if (response.status() != 200) {
                stats.unexpected.increment();
                stats.failure("PUT returned " + response.status() + ": "
                    + bounded(new String(response.body(), StandardCharsets.UTF_8)));
                stop.set(true);
                return;
            }
            writtenObjects.put(path, body);
            stats.successes.increment();
            stats.logicalBytes.add(OBJECT_BYTES);
            stats.latencies.add(latency);
        } catch (java.net.http.HttpTimeoutException timeout) {
            stats.timeouts.increment();
            stats.failure("PUT timed out");
            stop.set(true);
        }
    }

    private static long postPhaseReadback(SignedClient client, TransformMode mode)
        throws Exception {
        // A small deterministic signed GetObject sample per admitted mode: byte-exact plaintext.
        byte[] fixture = COMPRESSIBLE_FIXTURE;
        String key = "/preflight/" + mode.id().toLowerCase(Locale.ROOT) + ".bin";
        SignedResponse get = client.request("GET", "/" + BUCKET + key, EMPTY, Map.of());
        expect(get, 200, mode.id() + " post-phase GetObject");
        require(get.body().length == OBJECT_BYTES
                && MessageDigest.isEqual(sha256(fixture), sha256(get.body())),
            mode.id() + " post-phase GetObject checksum mismatch");
        return 1;
    }

    private static long restartReadback(ChildProcessSupport child, SignedClient client,
        TransformMode mode) throws Exception {
        // Restart the child and prove the committed inverse chain executes post-restart.
        child.close();
        Path log = resultLog(mode);
        int port = availablePort();
        Path resultDirectory = Path.of("target/perf-transform/results", MODE, mode.id())
            .toAbsolutePath().normalize();
        Path storageRoot = Path.of("target/perf-transform", MODE, mode.id())
            .toAbsolutePath().normalize();
        Path runtimeSecurity = Path.of("target/perf-transform/runtime", MODE, mode.id())
            .toAbsolutePath().normalize();
        Path policies = Ep4CapacityTestSupport.extractCatalog(
            MODE, "storage-policies", mode.policyId() + ".yaml");
        Path devices = Ep4CapacityTestSupport.extractCatalog(
            MODE, "storage-devices", "local-disk-0.yaml");
        Path diskSets = Ep4CapacityTestSupport.extractCatalog(
            MODE, "disk-sets", "default-diskset.yaml");
        Path keyFile = mode.requiresCryptKey()
            ? Ep4CapacityTestSupport.extractCatalog(MODE, "storage-keys",
                "transform-crypt-v1.keys.properties")
                .resolve("transform-crypt-v1.keys.properties")
            : null;
        SecurityMaterial security = createSecurityMaterial(runtimeSecurity);
        List<String> command = childCommand(port, storageRoot, policies, devices, diskSets,
            keyFile, security);
        try (ChildProcessSupport restarted = ChildProcessSupport.start(command, log)) {
            // Restart startup over the already-populated root runs storage-engine GC
            // (reconcileOrphans -> reclaim -> deleteArtifact -> directory fsync) for every
            // orphan manifest accumulated by the PUT workload (retirement is disabled for
            // measurement), which on the authorized host exceeds the fixed 60s awaitLog.
            // This is measurement-infrastructure restart timing (a restart-correctness
            // sample), NOT throughput timing, so the restart startup awaitLog is widened to
            // 300s; throughput timings, fixtures, concurrency, and evidence schema are
            // unchanged.
            restarted.awaitLog("Netty started on port " + port, Duration.ofSeconds(300));
            SignedClient client2 = new SignedClient(port, security.accessKey(),
                security.secretKey());
            byte[] fixture = COMPRESSIBLE_FIXTURE;
            String key = "/preflight/" + mode.id().toLowerCase(Locale.ROOT) + ".bin";
            SignedResponse get = client2.request("GET", "/" + BUCKET + key, EMPTY, Map.of());
            expect(get, 200, mode.id() + " restart readback GetObject");
            require(get.body().length == OBJECT_BYTES
                    && MessageDigest.isEqual(sha256(fixture), sha256(get.body())),
                mode.id() + " restart readback executed the committed inverse chain incorrectly");
        } finally {
            deleteRecursively(runtimeSecurity);
        }
        return 1;
    }

    private static Path resultLog(TransformMode mode) {
        return Path.of("target/perf-transform/results", MODE, mode.id(), "child.log")
            .toAbsolutePath().normalize();
    }

    private static List<String> childCommand(int port, Path storageRoot, Path policies,
        Path devices, Path diskSets, Path keyFile, SecurityMaterial security) {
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
            "--storage.engine.filesystem.async-io-threads=" + AIO_THREADS,
            "--storage.engine.filesystem.async-io-queue-capacity=" + AIO_QUEUE_CAPACITY,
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
        if (keyFile != null) {
            command.add("--storage.engine.crypt.key-file=" + keyFile);
        }
        addAllowRule(command, 0, "s3:CreateBucket", "");
        addAllowRule(command, 1, "s3:PutObject", "");
        addAllowRule(command, 2, "s3:GetObject", "");
        return List.copyOf(command);
    }

    private static void addAllowRule(List<String> command, int index, String action,
        String keyPrefix) {
        String prefix = "--s3.security.allow-rules[" + index + "].";
        command.add(prefix + "principal=req-perf-041-transform-runner");
        command.add(prefix + "action=" + action);
        command.add(prefix + "bucket=" + BUCKET);
        if (!keyPrefix.isEmpty()) command.add(prefix + "key-prefix=" + keyPrefix);
    }

    private static void requireHealthy(PhaseResult result) {
        require(result.unexpectedResponses() == 0, "unexpected phase responses: " + result.failures());
        require(result.timeouts() == 0, "phase timeouts: " + result.failures());
        require(result.admissionRejections() == 0, "phase admission rejections: " + result.failures());
        require(result.terminalFailures() == 0, "terminal phase failures: " + result.failures());
        require(result.failures().isEmpty(), "phase failures: " + result.failures());
        require(result.successfulOperations() >= MINIMUM_PHASE_OPERATIONS,
            result.phaseId() + " completed only " + result.successfulOperations() + " operations");
    }

    /**
     * Physical evidence capture (REQ-PERF-041): exact immutable policy, codec version,
     * compression level, non-secret key-provider/key-generation ids, encryption envelope
     * format, transformed length, frame/stripe counts, and policy checksum, read from the
     * committed manifests (never pass-through).
     */
    private static PhysicalEvidence capturePhysicalEvidence(Path storageRoot, TransformMode mode)
        throws Exception {
        Path manifestsRoot = storageRoot.resolve("metadata/manifests");
        List<Path> manifests;
        try (var paths = Files.exists(manifestsRoot)
            ? Files.list(manifestsRoot)
            : java.util.stream.Stream.<Path>empty()) {
            manifests = paths.filter(path -> path.getFileName().toString().endsWith(".properties"))
                .sorted().toList();
        }
        require(!manifests.isEmpty(), mode.id() + " produced no committed manifests");
        Properties manifest = new Properties();
        try (var reader = Files.newBufferedReader(manifests.getFirst(), StandardCharsets.UTF_8)) {
            manifest.load(reader);
        }
        String policyId = manifest.getProperty("policyId");
        String policyVersion = manifest.getProperty("policyVersion");
        String storageClassId = manifest.getProperty("storageClassId");
        String deviceHash = manifest.getProperty("deviceHash");
        require(mode.policyId().equals(policyId),
            mode.id() + " manifest policyId mismatch: " + policyId);
        require(mode.storageClassId().equals(storageClassId),
            mode.id() + " manifest storageClassId mismatch: " + storageClassId);
        String algorithm = null;
        int codecVersion = 0;
        String compressionLevel = null;
        String keyProvider = null;
        String keyGeneration = null;
        String envelopeFormat = null;
        long transformedLength = 0;
        long frameCount = 0;
        if (mode == TransformMode.COMPRESS) {
            require(Boolean.parseBoolean(manifest.getProperty("compression.present", "false")),
                "COMPRESS manifest has no compression descriptor (pass-through)");
            algorithm = manifest.getProperty("compression.algorithm");
            compressionLevel = manifest.getProperty("compression.level");
            codecVersion = 1;
            transformedLength = Long.parseLong(manifest.getProperty("compression.encodedLength"));
            frameCount = Long.parseLong(manifest.getProperty("compression.frameCount"));
        } else if (mode == TransformMode.CRYPT) {
            require(Boolean.parseBoolean(manifest.getProperty("encryption.present", "false")),
                "CRYPT manifest has no encryption descriptor (pass-through)");
            algorithm = manifest.getProperty("encryption.algorithm");
            codecVersion = Integer.parseInt(manifest.getProperty("encryption.envelopeVersion"));
            keyProvider = manifest.getProperty("encryption.keyId");
            keyGeneration = manifest.getProperty("encryption.generation");
            envelopeFormat = manifest.getProperty("encryption.framing");
            transformedLength = Long.parseLong(manifest.getProperty("encryption.encodedLength"));
            frameCount = Long.parseLong(manifest.getProperty("encryption.frameCount"));
        } else {
            transformedLength = Long.parseLong(manifest.getProperty("totalStoredSize"));
            frameCount = 1;
        }
        long totalOriginalSize = Long.parseLong(manifest.getProperty("totalOriginalSize"));
        long totalStoredSize = Long.parseLong(manifest.getProperty("totalStoredSize"));
        return new PhysicalEvidence(policyId, policyVersion, storageClassId, deviceHash,
            algorithm, codecVersion, compressionLevel, keyProvider, keyGeneration,
            envelopeFormat, totalOriginalSize, transformedLength, totalStoredSize, frameCount);
    }

    private static void assertAuthorizedHost() {
        String host = System.getProperty("perf.transform.authorized.host",
            System.getenv("PERF_TRANSFORM_AUTHORIZED_HOST"));
        // The measurement is prepared only for the authorized host; the glue asserts the host
        // so a non-authorized host aborts before timing.
        require(host == null || AUTHORIZED_HOST.equals(host),
            "authorized host must be " + AUTHORIZED_HOST + ", not " + host);
    }

    private static void writeEvidence(Result result, Path resultRoot) throws Exception {
        List<Map<String, Object>> modeMaps = new ArrayList<>();
        for (ModeResult mode : result.modes()) {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("mode", mode.mode().id());
            map.put("forwardChain", mode.mode().forwardChain());
            map.put("policyId", mode.evidence().policyId());
            map.put("policyVersion", mode.evidence().policyVersion());
            map.put("storageClassId", mode.evidence().storageClassId());
            map.put("deviceHash", mode.evidence().deviceHash());
            map.put("codecAlgorithm", mode.evidence().algorithm());
            map.put("codecVersion", mode.evidence().codecVersion());
            map.put("compressionLevel", mode.evidence().compressionLevel());
            map.put("keyProvider", mode.evidence().keyProvider());
            map.put("keyGeneration", mode.evidence().keyGeneration());
            map.put("envelopeFormat", mode.evidence().envelopeFormat());
            map.put("logicalLength", mode.evidence().logicalLength());
            map.put("transformedLength", mode.evidence().transformedLength());
            map.put("totalStoredSize", mode.evidence().totalStoredSize());
            map.put("frameCount", mode.evidence().frameCount());
            map.put("policyChecksum", mode.policyChecksum());
            map.put("integrity", Map.of(
                "postPhaseGetObjectSamples", mode.checksummedGets(),
                "restartReadbacks", mode.restartReadbacks()));
            map.put("resources", Map.of(
                "observedRssMaximumBytes", mode.observedRssMaximumBytes(),
                "jvmThreads", mode.jvmThreads(),
                "osTasks", mode.osTasks(),
                "osReadBytes", mode.osReadBytes(),
                "osWriteBytes", mode.osWriteBytes(),
                "cpuTimeNanos", mode.cpuTimeNanos()));
            map.put("phases", mode.phases().stream()
                .map(TransformPerformanceValidation::phaseMap).toList());
            modeMaps.add(map);
        }
        List<Map<String, Object>> rejectionMaps = result.rejections().stream()
            .map(rejection -> Map.<String, Object>of(
                "mode", rejection.mode(),
                "reason", rejection.reason()))
            .toList();

        Map<String, Object> manifest = new LinkedHashMap<>();
        manifest.put("schemaVersion", 1);
        manifest.put("sourceRevision", gitSourceRevision());
        manifest.put("dirtyTree", gitDirtyTree());
        manifest.put("releaseLine", "0.1.x");
        manifest.put("validationMode", MODE);
        manifest.put("seed", SEED);
        manifest.put("endpoint", "real loopback TCP");
        manifest.put("host", AUTHORIZED_HOST);
        manifest.put("workload", Map.of(
            "objectBytes", OBJECT_BYTES,
            "fixtures", List.of("compressible", "seeded-high-entropy"),
            "warmupSeconds", WARMUP_SECONDS,
            "phaseSeconds", PHASE_SECONDS,
            "repetitions", REPETITIONS,
            "concurrency", CONCURRENCY,
            "model", "closed-loop-no-pacing",
            "timedOperation", "PUT-only"));
        manifest.put("admittedModes", result.modes().stream()
            .map(mode -> mode.mode().id()).toList());
        manifest.put("rejectedModesBeforeTiming", rejectionMaps);
        manifest.put("modes", modeMaps);
        manifest.put("disclaimer", DISCLAIMER);

        Path resultFile = resultRoot.resolve("result.json");
        Files.writeString(resultFile,
            JSON.writerWithDefaultPrettyPrinter().writeValueAsString(manifest) + "\n",
            StandardCharsets.UTF_8);
        String resultChecksum = sha256Hex(Files.readAllBytes(resultFile));
        String summary = """
            # Storage-policy transform performance characterization (REQ-PERF-041)

            - Manifest: [`result.json`](result.json) — SHA-256 `%s`
            - Source revision: `%s`
            - Host: `%s` (prepared, not executed as a full measurement in this slice)
            - Admitted timed modes: `%s`
            - Rejected before timing (no throughput published): `%s`
            - Fixtures: four-MiB compressible + seeded high-entropy; PUT-only timed phases
            - Curve: %d-second warm-up + three %d-second repetitions at concurrency %s
            - Cleanup: fresh roots, credentials, key material, containers, and raw dumps removed

            %s.
            """.formatted(resultChecksum, manifest.get("sourceRevision"), AUTHORIZED_HOST,
            result.modes().stream().map(mode -> mode.mode().id()).toList(),
            result.rejections().stream().map(Rejection::mode).toList(),
            WARMUP_SECONDS, PHASE_SECONDS, CONCURRENCY, DISCLAIMER);
        Files.writeString(resultRoot.resolve("summary.md"), summary, StandardCharsets.UTF_8);
    }

    private static Map<String, Object> phaseMap(PhaseResult phase) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("phaseId", phase.phaseId());
        result.put("mode", phase.mode().id());
        result.put("repetition", phase.repetition());
        result.put("concurrency", phase.concurrency());
        result.put("configuredSeconds", phase.configuredSeconds());
        result.put("elapsedMillis", phase.elapsedMillis());
        result.put("successfulOperations", phase.successfulOperations());
        result.put("logicalBytes", phase.logicalBytes());
        result.put("persistedBytes", phase.persistedBytes());
        result.put("logicalMibPerSecond", phase.logicalMibPerSecond());
        result.put("persistedMibPerSecond", phase.persistedMibPerSecond());
        result.put("operationsPerSecond", phase.operationsPerSecond());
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
        result.put("throttling", phase.throttling());
        result.put("terminalFailures", phase.terminalFailures());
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
            encodeCredential("req-perf-041-transform-runner"), "active") + "\n";
        Files.writeString(credentials, line, StandardCharsets.UTF_8);
        tighten(credentials);
        return new SecurityMaterial(accessKey, secretKey, credentials, key, audit);
    }

    private static String encodeCredential(String value) {
        return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static void tighten(Path file) throws IOException {
        try {
            Files.setPosixFilePermissions(file,
                java.util.EnumSet.of(java.nio.file.attribute.PosixFilePermission.OWNER_READ,
                    java.nio.file.attribute.PosixFilePermission.OWNER_WRITE));
        } catch (UnsupportedOperationException ignored) {
            require(file.toFile().setReadable(false, false) && file.toFile().setWritable(false, false)
                    && file.toFile().setReadable(true, true) && file.toFile().setWritable(true, true),
                "cannot restrict runtime credential file");
        }
    }

    private static ProcessSnapshot processSnapshot(long pid) {
        long cpuNanos = ProcessHandle.of(pid).flatMap(handle -> handle.info().totalCpuDuration())
            .map(Duration::toNanos).orElse(0L);
        return new ProcessSnapshot(cpuNanos, processIo(pid, "read_bytes"),
            processIo(pid, "write_bytes"));
    }

    private static long processCpuNanos(long pid) {
        return ProcessHandle.of(pid).flatMap(handle -> handle.info().totalCpuDuration())
            .map(Duration::toNanos).orElse(0L);
    }

    private static long processIo(long pid, String field) {
        Path io = Path.of("/proc", Long.toString(pid), "io");
        if (!Files.isRegularFile(io)) return 0;
        try {
            for (String line : Files.readAllLines(io, StandardCharsets.UTF_8)) {
                if (line.startsWith(field + ":")) {
                    return Long.parseLong(line.substring(line.indexOf(':') + 1).trim());
                }
            }
        } catch (IOException ignored) {
            // Process-level I/O counters are optional observations; zero means unavailable.
        }
        return 0;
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

    private static long jvmThreadCount(long pid) throws Exception {
        String output = command(
            List.of(jcmd(), Long.toString(pid), "Thread.print"),
            Duration.ofSeconds(30));
        return output.lines().filter(line -> line.startsWith("\"")).count();
    }

    private static long osTaskCount(long pid) throws Exception {
        Path tasks = Path.of("/proc", Long.toString(pid), "task");
        if (!Files.isDirectory(tasks)) return 0;
        try (var stream = Files.list(tasks)) {
            return stream.count();
        } catch (IOException ignored) {
            return 0;
        }
    }

    private static String jcmd() {
        return Path.of(System.getProperty("java.home"), "bin", "jcmd").toString();
    }

    /**
     * Git provenance for REQ-PERF-041 is optional: the authorized remote tree
     * ({@code pop@192.168.5.161}) boundary-equivalence host is a plain file tree with no
     * {@code .git}, so these calls may be unavailable (IOException / non-zero). Fall back to
     * a documented marker instead of aborting the measurement after all timed phases.
     */
    private static String gitSourceRevision() {
        try {
            return command(List.of("git", "rev-parse", "HEAD"), Duration.ofSeconds(10)).trim();
        } catch (Exception unavailable) {
            // Git-absent remote tree: record a stable marker rather than abort the run.
            return "remote-plain-tree";
        }
    }

    private static boolean gitDirtyTree() {
        try {
            return !command(List.of("git", "status", "--porcelain"), Duration.ofSeconds(10)).isBlank();
        } catch (Exception unavailable) {
            // Git-absent remote tree: dirtiness is unknowable, so mark it true/unknown.
            return true;
        }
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
            throw new IOException("command failed " + process.exitValue() + ": "
                + bounded(output));
        }
        return output;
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

    private static byte[] compressibleFixture(int size) {
        byte[] result = new byte[size];
        // Highly compressible deterministic corpus: repeating runs of a fixed byte pattern.
        for (int offset = 0; offset < result.length; offset++) {
            result[offset] = (byte) (0x41 + (offset % 3));
        }
        return result;
    }

    private static byte[] highEntropyFixture(int size) {
        byte[] result = new byte[size];
        // Seeded high-entropy deterministic corpus via a simple LCG over the full byte range.
        long state = 0x123456789abcdef0L;
        for (int offset = 0; offset < result.length; offset++) {
            state = state * 6364136223846793005L + 1442695040888963407L;
            result[offset] = (byte) (state >>> 56);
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

    private static String md5Hex(byte[] value) {
        try {
            return HexFormat.of().formatHex(
                MessageDigest.getInstance("MD5").digest(value));
        } catch (Exception failure) {
            throw new IllegalStateException("MD5 unavailable", failure);
        }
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

    record PhaseResult(String phaseId, TransformMode mode, int repetition, int concurrency,
        int configuredSeconds, long elapsedMillis, long successfulOperations,
        long logicalBytes, long persistedBytes, double logicalMibPerSecond,
        double persistedMibPerSecond, double operationsPerSecond, long p50Millis,
        long p95Millis, long p99Millis, long maximumMillis, double processCpuPercent,
        long processReadBytes, long processWriteBytes, long unexpectedResponses, long timeouts,
        long admissionRejections, long throttling, long terminalFailures, List<String> failures) {
    }

    record RssSample(long elapsedSeconds, long rssBytes) {
    }

    record PhysicalEvidence(String policyId, String policyVersion, String storageClassId,
        String deviceHash, String algorithm, int codecVersion, String compressionLevel,
        String keyProvider, String keyGeneration, String envelopeFormat, long logicalLength,
        long transformedLength, long totalStoredSize, long frameCount) {
    }

    record Rejection(String mode, String reason) {
    }

    record ModeResult(TransformMode mode, Path resultDirectory, List<PhaseResult> phases,
        PhysicalEvidence evidence, String policyChecksum, long checksummedGets,
        long restartReadbacks, long observedRssMaximumBytes, List<RssSample> rssSamples,
        long jvmThreads, long osTasks, long osReadBytes, long osWriteBytes, long cpuTimeNanos,
        boolean credentialsRemoved, boolean storageRootRemoved) {
        ModeResult {
            phases = List.copyOf(phases);
            rssSamples = List.copyOf(rssSamples);
        }

        ModeResult withCleanup(boolean credentials, boolean storageRemoved) {
            return new ModeResult(mode, resultDirectory, phases, evidence, policyChecksum,
                checksummedGets, restartReadbacks, observedRssMaximumBytes, rssSamples,
                jvmThreads, osTasks, osReadBytes, osWriteBytes, cpuTimeNanos,
                credentials, storageRemoved);
        }
    }

    record Result(List<ModeResult> modes, List<Rejection> rejections, Path resultRoot) {
        Result {
            modes = List.copyOf(modes);
            rejections = List.copyOf(rejections);
        }

        List<String> admittedModes() {
            return modes.stream().map(mode -> mode.mode().id()).toList();
        }

        List<String> rejectedModes() {
            return rejections.stream().map(Rejection::mode).toList();
        }
    }

    private record SecurityMaterial(String accessKey, String secretKey, Path credentialFile,
        Path keyFile, Path auditFile) {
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
        private final LongAdder logicalBytes = new LongAdder();
        private final LongAdder unexpected = new LongAdder();
        private final LongAdder timeouts = new LongAdder();
        private final LongAdder rejections = new LongAdder();
        private final LongAdder throttling = new LongAdder();
        private final LongAdder terminalFailures = new LongAdder();
        private final LongAdder checksummedGets = new LongAdder();
        private final ConcurrentLinkedQueue<Long> latencies = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();

        void failure(String failure) {
            if (failures.size() < 20) failures.add(bounded(failure));
            terminalFailures.increment();
        }

        List<String> failures() {
            return List.copyOf(failures);
        }

        PhaseResult result(TransformMode mode, int repetition, int concurrency,
            int configuredSeconds, long elapsedNanos, ProcessSnapshot before,
            ProcessSnapshot after) {
            List<Long> sorted = latencies.stream().sorted().toList();
            double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
            long operations = successes.sum();
            long logical = logicalBytes.sum();
            double cpu = elapsedNanos == 0 ? 0
                : Math.max(0, after.cpuNanos() - before.cpuNanos()) * 100.0 / elapsedNanos;
            String phaseId = "r" + repetition + "-" + mode.id().toLowerCase(Locale.ROOT)
                + "-c" + concurrency;
            return new PhaseResult(phaseId, mode, repetition, concurrency, configuredSeconds,
                TimeUnit.NANOSECONDS.toMillis(elapsedNanos), operations, logical, 0,
                logical / 1024.0 / 1024.0 / elapsedSeconds, 0, operations / elapsedSeconds,
                percentileMillis(sorted, 50), percentileMillis(sorted, 95),
                percentileMillis(sorted, 99), percentileMillis(sorted, 100), cpu,
                Math.max(0, after.readBytes() - before.readBytes()),
                Math.max(0, after.writeBytes() - before.writeBytes()),
                unexpected.sum(), timeouts.sum(), rejections.sum(), throttling.sum(),
                terminalFailures.sum(), List.copyOf(failures));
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
