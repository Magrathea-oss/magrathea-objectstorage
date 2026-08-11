package com.example.magrathea.s3api.cucumber.matchedminio;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;

/** One exact signed workload shared by both sides of the matched comparison. */
final class MatchedS3Curve {
    static final String BUCKET = "matched-minio-curve";
    static final int OBJECT_BYTES = 1024 * 1024;
    static final int WARMUP_SECONDS = 10;
    static final int PHASE_SECONDS = 12;
    static final int REPETITIONS = 2;
    static final int PUT_ONLY_REPETITIONS = 3;
    static final List<Integer> CONCURRENCY = List.of(1, 4, 8, 16);
    private static final int PUT_SLOTS_PER_WORKER = 4;
    private static final byte[] EMPTY = new byte[0];
    private static final byte[] GET_FIXTURE = deterministicBytes(OBJECT_BYTES, 0x5a);
    private static final byte[][][] PUT_PAYLOADS = putPayloads();
    private static final String GET_FIXTURE_SHA256 = sha256Hex(GET_FIXTURE);
    private static final DateTimeFormatter AMZ_DATE =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

    private MatchedS3Curve() {
    }

    static CurveExecution run(
            Target target,
            BooleanSupplier serverAlive,
            PhaseObserver phaseObserver) throws Exception {
        SignedClient client = new SignedClient(target.endpoint(), target.accessKey(), target.secretKey());
        Set<String> createdObjects = ConcurrentHashMap.newKeySet();
        if (target.createBucket()) {
            expect(client.request("PUT", "/" + BUCKET, EMPTY, Map.of()), 200, "CreateBucket");
        }
        Map<String, String> storageClass = Map.of(
            "x-amz-storage-class", target.storageClass());
        long checksummedGets = 0;
        long sampledPuts = 0;
        if (!target.putOnly()) {
            String fixturePath = "/" + BUCKET + "/perf/read-1m.bin";
            expect(client.request("PUT", fixturePath, GET_FIXTURE,
                storageClass), 200, "fixture PutObject");
            createdObjects.add(fixturePath);
            SignedResponse fixture = client.request(
                "GET", fixturePath, EMPTY, Map.of());
            expect(fixture, 200, "fixture GetObject");
            require(fixture.body().length == GET_FIXTURE.length
                    && GET_FIXTURE_SHA256.equals(sha256Hex(fixture.body())),
                "initial fixture checksum mismatch");
            checksummedGets++;
            PhaseExecution warmGet = executePhase(
                client, Operation.GET, 0, 4, WARMUP_SECONDS / 2, storageClass, serverAlive,
                PhaseObserver.noop(), target.uniquePutKeys(), createdObjects);
            requireHealthy(warmGet.result(), false);
            checksummedGets += warmGet.checksummedGets();
        }
        PhaseExecution warmPut = executePhase(
            client, Operation.PUT, 0, 4,
            target.putOnly() ? WARMUP_SECONDS : WARMUP_SECONDS / 2,
            storageClass, serverAlive, PhaseObserver.noop(),
            target.uniquePutKeys(), createdObjects);
        requireHealthy(warmPut.result(), false);
        sampledPuts += verifyPutSamples(client, warmPut.writtenObjects());
        phaseObserver.afterWarmup();

        List<PhaseResult> phases = new ArrayList<>();
        Map<String, WrittenObject> deferredPutSamples = new java.util.LinkedHashMap<>();
        int repetitions = target.putOnly() ? PUT_ONLY_REPETITIONS : REPETITIONS;
        for (int repetition = 1; repetition <= repetitions; repetition++) {
            List<Operation> operations = target.putOnly()
                ? List.of(Operation.PUT)
                : repetition == 1
                    ? List.of(Operation.GET, Operation.PUT)
                    : List.of(Operation.PUT, Operation.GET);
            List<Integer> concurrencies = repetition % 2 == 1
                ? CONCURRENCY : CONCURRENCY.reversed();
            for (Operation operation : operations) {
                for (int concurrency : concurrencies) {
                    PhaseExecution execution = executePhase(client, operation, repetition,
                        concurrency, PHASE_SECONDS, storageClass, serverAlive, phaseObserver,
                        target.uniquePutKeys(), createdObjects);
                    requireHealthy(execution.result(), true);
                    phases.add(execution.result());
                    checksummedGets += execution.checksummedGets();
                    if (operation == Operation.PUT) {
                        execution.writtenObjects().forEach((sampleId, written) ->
                            deferredPutSamples.put(
                                execution.result().phaseId() + ":" + sampleId, written));
                    }
                }
            }
        }
        sampledPuts += verifyPutSamples(client, deferredPutSamples);
        require(serverAlive.getAsBoolean(), "server exited after the matched curve");
        return new CurveExecution(
            new CurveResult(List.copyOf(phases), checksummedGets, sampledPuts),
            client, createdObjects);
    }

    private static PhaseExecution executePhase(
            SignedClient client,
            Operation operation,
            int repetition,
            int concurrency,
            int seconds,
            Map<String, String> storageClass,
            BooleanSupplier serverAlive,
            PhaseObserver phaseObserver,
            boolean uniquePutKeys,
            Set<String> createdObjects) throws Exception {
        String phaseId = phaseId(operation, repetition, concurrency);
        phaseObserver.before(phaseId);
        PhaseStats stats = new PhaseStats();
        CountDownLatch start = new CountDownLatch(1);
        AtomicBoolean stop = new AtomicBoolean();
        Map<String, WrittenObject> writtenObjects = new ConcurrentHashMap<>();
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
                            sequence++, storageClass, stats, writtenObjects, stop,
                            uniquePutKeys, createdObjects);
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
            require(serverAlive.getAsBoolean(), "server exited during " + operation);
            Thread.sleep(100);
        }
        for (Future<?> future : futures) {
            future.get(45, TimeUnit.SECONDS);
        }
        workers.shutdownNow();
        require(workers.awaitTermination(10, TimeUnit.SECONDS),
            "phase workers did not terminate");
        long elapsedNanos = System.nanoTime() - started;
        phaseObserver.after(phaseId);
        PhaseResult result = stats.result(
            operation, repetition, concurrency, seconds, elapsedNanos);
        return new PhaseExecution(result, Map.copyOf(writtenObjects),
            stats.checksummedGets.sum());
    }

    private static String phaseId(Operation operation, int repetition, int concurrency) {
        return "r" + repetition + "-"
            + operation.name().toLowerCase(Locale.ROOT) + "-c" + concurrency;
    }

    private static void executeOne(
            SignedClient client,
            Operation operation,
            int repetition,
            int concurrency,
            int worker,
            int sequence,
            Map<String, String> storageClass,
            PhaseStats stats,
            Map<String, WrittenObject> writtenObjects,
            AtomicBoolean stop,
            boolean uniquePutKeys,
            Set<String> createdObjects) throws Exception {
        byte[] body;
        String path;
        Map<String, String> headers;
        int slot = Math.floorMod(sequence, PUT_SLOTS_PER_WORKER);
        if (operation == Operation.GET) {
            body = EMPTY;
            path = "/" + BUCKET + "/perf/read-1m.bin";
            headers = Map.of();
        } else {
            body = PUT_PAYLOADS[worker][slot];
            path = "/" + BUCKET + "/perf/put/r" + repetition + "/c" + concurrency
                + "/w" + worker + (uniquePutKeys
                    ? "/object-" + sequence + ".bin"
                    : "/slot-" + slot + ".bin");
            headers = storageClass;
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
                writtenObjects.put("w" + worker + "-slot-" + slot,
                    new WrittenObject(path, body));
                createdObjects.add(path);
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

    private static long verifyPutSamples(
            SignedClient client, Map<String, WrittenObject> writtenObjects) throws Exception {
        long checked = 0;
        for (WrittenObject written : new TreeMap<>(writtenObjects).values()) {
            SignedResponse response = client.request("GET", written.path(), EMPTY, Map.of());
            expect(response, 200, "sampled acknowledged PutObject");
            require(response.body().length == written.body().length
                    && MessageDigest.isEqual(sha256(written.body()), sha256(response.body())),
                "sampled acknowledged PutObject checksum mismatch");
            checked++;
        }
        require(checked > 0, "PUT phase produced no sampled acknowledged write");
        return checked;
    }

    private static void requireHealthy(PhaseResult result, boolean measured) {
        require(result.unexpectedResponses() == 0,
            "unexpected responses: " + result.failures());
        require(result.timeouts() == 0, "timeouts: " + result.failures());
        require(result.admissionRejections() == 0,
            "admission rejections: " + result.failures());
        require(result.corruptions() == 0, "corruptions: " + result.failures());
        require(result.failures().isEmpty(), "phase failures: " + result.failures());
        if (measured) {
            require(result.successfulOperations() >= 12,
                result.phaseId() + " completed only " + result.successfulOperations());
        }
    }

    private static void expect(SignedResponse response, int status, String operation) {
        require(response.status() == status,
            operation + " returned " + response.status() + ": "
                + bounded(new String(response.body(), StandardCharsets.UTF_8)));
    }

    private static long percentileMillis(List<Long> sortedNanos, int percentile) {
        if (sortedNanos.isEmpty()) {
            return 0;
        }
        int index = Math.max(0,
            (int) Math.ceil(percentile / 100.0 * sortedNanos.size()) - 1);
        return TimeUnit.NANOSECONDS.toMillis(
            sortedNanos.get(Math.min(index, sortedNanos.size() - 1)));
    }

    private static byte[][][] putPayloads() {
        byte[][][] payloads = new byte[16][PUT_SLOTS_PER_WORKER][];
        for (int worker = 0; worker < payloads.length; worker++) {
            for (int slot = 0; slot < payloads[worker].length; slot++) {
                byte[] value = deterministicBytes(
                    OBJECT_BYTES, 0x21 + worker * 7 + slot * 13);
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

    private static byte[] hmac(byte[] key, String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
        } catch (Exception failure) {
            throw new IllegalStateException("cannot calculate SigV4 HMAC", failure);
        }
    }

    private static String bounded(String value) {
        if (value == null) {
            return "";
        }
        return value.length() <= 512 ? value : value.substring(0, 512);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    enum Operation { PUT, GET }

    interface PhaseObserver {
        void before(String phaseId) throws Exception;

        void after(String phaseId) throws Exception;

        default void afterWarmup() throws Exception {
        }

        static PhaseObserver noop() {
            return new PhaseObserver() {
                @Override
                public void before(String phaseId) {
                }

                @Override
                public void after(String phaseId) {
                }
            };
        }
    }

    record Target(
        URI endpoint,
        String accessKey,
        String secretKey,
        String storageClass,
        boolean createBucket,
        boolean uniquePutKeys,
        boolean putOnly) {
    }

    static final class CurveExecution {
        private static final int DELETE_CONCURRENCY = 4;
        private static final int DELETE_MAX_ATTEMPTS = 40;
        private final CurveResult result;
        private final SignedClient client;
        private final List<String> createdObjects;

        private CurveExecution(
                CurveResult result,
                SignedClient client,
                Set<String> createdObjects) {
            this.result = result;
            this.client = client;
            this.createdObjects = createdObjects.stream().sorted().toList();
        }

        CurveResult result() {
            return result;
        }

        long createdObjectCount() {
            return createdObjects.size();
        }

        LogicalCleanup deleteCreatedObjects() throws Exception {
            require(!createdObjects.isEmpty(), "no created objects available for logical cleanup");
            AtomicInteger next = new AtomicInteger();
            LongAdder deleted = new LongAdder();
            LongAdder retries = new LongAdder();
            ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();
            var workers = Executors.newFixedThreadPool(
                Math.min(DELETE_CONCURRENCY, createdObjects.size()));
            List<Future<?>> futures = new ArrayList<>();
            for (int worker = 0;
                    worker < Math.min(DELETE_CONCURRENCY, createdObjects.size());
                    worker++) {
                futures.add(workers.submit(() -> {
                    int index;
                    while ((index = next.getAndIncrement()) < createdObjects.size()) {
                        String path = createdObjects.get(index);
                        boolean complete = false;
                        String lastFailure = "unknown cleanup failure";
                        for (int attempt = 1;
                                attempt <= DELETE_MAX_ATTEMPTS && !complete;
                                attempt++) {
                            try {
                                SignedResponse response = client.request(
                                    "DELETE", path, EMPTY, Map.of());
                                if (response.status() == 204) {
                                    deleted.increment();
                                    complete = true;
                                } else {
                                    lastFailure = "returned " + response.status();
                                    if (response.status() != 429 && response.status() != 503) {
                                        break;
                                    }
                                }
                            } catch (Exception failure) {
                                lastFailure = "failed: " + failure.getClass().getSimpleName();
                            }
                            if (!complete && attempt < DELETE_MAX_ATTEMPTS) {
                                retries.increment();
                                try {
                                    Thread.sleep(Math.min(250L, attempt * 10L));
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    lastFailure = "interrupted during retry";
                                    break;
                                }
                            }
                        }
                        if (!complete && failures.size() < 20) {
                            failures.add(path + " " + lastFailure);
                        }
                    }
                }));
            }
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.MINUTES);
            }
            workers.shutdownNow();
            require(workers.awaitTermination(10, TimeUnit.SECONDS),
                "logical cleanup workers did not terminate");
            require(failures.isEmpty(), "logical cleanup failures: " + failures);
            require(deleted.sum() == createdObjects.size(),
                "logical cleanup count differs from created objects");

            long notFoundChecks = 0;
            for (int index : cleanupSampleIndexes(createdObjects.size())) {
                SignedResponse response = client.request(
                    "GET", createdObjects.get(index), EMPTY, Map.of());
                require(response.status() == 404,
                    "deleted object remained readable: " + response.status());
                notFoundChecks++;
            }
            return new LogicalCleanup(
                createdObjects.size(), deleted.sum(), notFoundChecks, retries.sum(), 0);
        }

        private static List<Integer> cleanupSampleIndexes(int size) {
            return java.util.stream.IntStream.of(0, size / 2, size - 1)
                .distinct().boxed().toList();
        }
    }

    record LogicalCleanup(
        long createdObjects,
        long successfulDeletes,
        long sampledNotFoundChecks,
        long retries,
        long failures) {
    }

    record CurveResult(
        List<PhaseResult> phases,
        long checksummedGets,
        long sampledPuts) {
        CurveResult {
            phases = List.copyOf(phases);
        }

        long successfulOperations() {
            return phases.stream().mapToLong(PhaseResult::successfulOperations).sum();
        }

        long payloadBytes() {
            return phases.stream().mapToLong(PhaseResult::payloadBytes).sum();
        }

        Map<String, PhaseResult> byPhaseId() {
            Map<String, PhaseResult> result = new LinkedHashMap<>();
            phases.forEach(phase -> result.put(phase.phaseId(), phase));
            return Map.copyOf(result);
        }
    }

    record PhaseResult(
        String phaseId,
        Operation operation,
        int repetition,
        int concurrency,
        int configuredSeconds,
        long elapsedMillis,
        long successfulOperations,
        long payloadBytes,
        double operationsPerSecond,
        double mibPerSecond,
        long p50Millis,
        long p95Millis,
        long p99Millis,
        long maximumMillis,
        long unexpectedResponses,
        long timeouts,
        long admissionRejections,
        long corruptions,
        List<String> failures) {
        PhaseResult {
            failures = List.copyOf(failures);
        }
    }

    private record SignedResponse(int status, byte[] body) {
        SignedResponse {
            body = body == null ? EMPTY : body.clone();
        }

        @Override
        public byte[] body() {
            return body.clone();
        }
    }

    private record PhaseExecution(
        PhaseResult result,
        Map<String, WrittenObject> writtenObjects,
        long checksummedGets) {
    }

    private record WrittenObject(String path, byte[] body) {
    }

    private static final class PhaseStats {
        private final LongAdder successes = new LongAdder();
        private final LongAdder payloadBytes = new LongAdder();
        private final LongAdder unexpected = new LongAdder();
        private final LongAdder timeouts = new LongAdder();
        private final LongAdder rejections = new LongAdder();
        private final LongAdder corruptions = new LongAdder();
        private final LongAdder checksummedGets = new LongAdder();
        private final ConcurrentLinkedQueue<Long> latencies =
            new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<String> failures =
            new ConcurrentLinkedQueue<>();

        void failure(String failure) {
            if (failures.size() < 20) {
                failures.add(bounded(failure));
            }
        }

        PhaseResult result(
                Operation operation,
                int repetition,
                int concurrency,
                int configuredSeconds,
                long elapsedNanos) {
            List<Long> sorted = latencies.stream().sorted().toList();
            double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
            long operations = successes.sum();
            long bytes = payloadBytes.sum();
            return new PhaseResult(phaseId(operation, repetition, concurrency),
                operation, repetition, concurrency,
                configuredSeconds, TimeUnit.NANOSECONDS.toMillis(elapsedNanos),
                operations, bytes, operations / elapsedSeconds,
                bytes / 1024.0 / 1024.0 / elapsedSeconds,
                percentileMillis(sorted, 50), percentileMillis(sorted, 95),
                percentileMillis(sorted, 99), percentileMillis(sorted, 100),
                unexpected.sum(), timeouts.sum(), rejections.sum(), corruptions.sum(),
                List.copyOf(failures));
        }
    }

    private static final class SignedClient {
        private final URI endpoint;
        private final String host;
        private final String accessKey;
        private final String secretKey;
        private final HttpClient http;

        SignedClient(URI endpoint, String accessKey, String secretKey) {
            this.endpoint = endpoint;
            this.host = endpoint.getHost() + ":" + endpoint.getPort();
            this.accessKey = accessKey;
            this.secretKey = secretKey;
            this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        }

        SignedResponse request(
                String method,
                String rawPath,
                byte[] body,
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

            HttpRequest.Builder request = HttpRequest.newBuilder(endpoint.resolve(rawPath))
                .timeout(Duration.ofSeconds(30))
                .header("x-amz-date", amzDate)
                .header("x-amz-content-sha256", payloadHash)
                .header("Authorization", authorization);
            additionalHeaders.forEach(request::header);
            request.method(method, payload.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(payload));
            HttpResponse<byte[]> response = http.send(
                request.build(), HttpResponse.BodyHandlers.ofByteArray());
            return new SignedResponse(response.statusCode(), response.body());
        }
    }
}
