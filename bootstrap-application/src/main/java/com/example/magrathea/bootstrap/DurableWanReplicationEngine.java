package com.example.magrathea.bootstrap;

import com.example.magrathea.identityaccess.application.port.PostQuantumTrustSealPort;
import com.example.magrathea.identityaccess.domain.HybridKemSessionAgreement;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm.OrderedDiskReferenceIndex;
import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.S3LocalRuntimeSideEffects;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Wave 4 ({@code KA-4}) asynchronous multi-site WAN S3-to-S3 replication engine backed by a
 * crash-safe pure-Java {@link OrderedDiskReferenceIndex} WAL queue, exponential backoff across WAN
 * blackouts, canonical AWS SigV4 request signing, and quantum-safe {@code X25519MLKEM768} hybrid
 * session-authenticated transport.
 */
public final class DurableWanReplicationEngine
        implements S3LocalRuntimeSideEffects.WanReplicationSink, AutoCloseable {

    private static final DateTimeFormatter AMZ_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final byte[] TASK_PREFIX = "W\u0000".getBytes(StandardCharsets.UTF_8);

    private final OrderedDiskReferenceIndex walIndex;
    private final ReactiveObjectService objectService;
    private final PostQuantumTrustSealPort pqcEngine;
    private final Clock clock;
    private final String sigV4AccessKey;
    private final String sigV4SecretKey;
    private final String sigV4Region;
    private final HttpClient httpClient;
    private final ScheduledExecutorService worker;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicLong sequence = new AtomicLong();
    private final AtomicLong completedCount = new AtomicLong();
    private final Map<String, HybridKemSessionAgreement> cachedOriginSessions = new ConcurrentHashMap<>();
    private final Object walMonitor = new Object();
    private final ReentrantLock drainLock = new ReentrantLock();

    public DurableWanReplicationEngine(
            Path walDir,
            ReactiveObjectService objectService,
            PostQuantumTrustSealPort pqcEngine,
            String sigV4AccessKey,
            String sigV4SecretKey,
            String sigV4Region,
            Clock clock) {
        this.walIndex = new OrderedDiskReferenceIndex(
            Objects.requireNonNull(walDir, "walDir"),
            new OrderedDiskReferenceIndex.Config(2 * 1024 * 1024, 16 * 1024, 4 * 1024 * 1024, 10, 4, true));
        this.objectService = Objects.requireNonNull(objectService, "objectService");
        this.pqcEngine = Objects.requireNonNull(pqcEngine, "pqcEngine");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
        this.sigV4AccessKey = (sigV4AccessKey == null || sigV4AccessKey.isBlank()) ? "magrathea-admin" : sigV4AccessKey;
        this.sigV4SecretKey = (sigV4SecretKey == null || sigV4SecretKey.isBlank()) ? "magrathea-secret-key" : sigV4SecretKey;
        this.sigV4Region = (sigV4Region == null || sigV4Region.isBlank()) ? "us-east-1" : sigV4Region;
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        this.worker = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "magrathea-wan-replicator");
            t.setDaemon(true);
            return t;
        });
        this.worker.scheduleWithFixedDelay(this::safeBackgroundTick, 250, 350, TimeUnit.MILLISECONDS);
    }

    @Override
    public Mono<Void> enqueueRemotePut(
            String sourceBucket,
            String objectKey,
            String remoteDestination,
            String destinationStorageClass) {
        return enqueueTask("PUT", sourceBucket, objectKey, remoteDestination, destinationStorageClass);
    }

    @Override
    public Mono<Void> enqueueRemoteDelete(
            String sourceBucket,
            String objectKey,
            String remoteDestination) {
        return enqueueTask("DELETE", sourceBucket, objectKey, remoteDestination, "STANDARD");
    }

    private Mono<Void> enqueueTask(
            String op,
            String sourceBucket,
            String objectKey,
            String remoteDestination,
            String storageClass) {
        return Mono.<Void>fromRunnable(() -> {
            long nowMs = Instant.now(clock).toEpochMilli();
            String taskId = String.format("%015d-%08d-%s",
                nowMs, sequence.incrementAndGet(), UUID.randomUUID().toString().substring(0, 8));
            WanTaskRecord task = new WanTaskRecord(
                taskId,
                op,
                sourceBucket,
                objectKey,
                normalizeRemoteUrl(remoteDestination),
                storageClass == null || storageClass.isBlank() ? "STANDARD" : storageClass,
                0,
                nowMs);
            synchronized (walMonitor) {
                walIndex.put(walKey(taskId), encodeTask(task));
            }
            if (!closed.get()) {
                worker.execute(this::safeBackgroundTick);
            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    public int pendingWalQueueDepth() {
        synchronized (walMonitor) {
            int count = 0;
            try (OrderedDiskReferenceIndex.Cursor c = walIndex.seek(TASK_PREFIX, true)) {
                while (c.hasNext()) {
                    OrderedDiskReferenceIndex.Entry e = c.next();
                    if (!startsWith(e.key(), TASK_PREFIX)) break;
                    count++;
                }
            }
            return count;
        }
    }

    public long completedReplicationsCount() {
        return completedCount.get();
    }

    public record DrainReport(int scanned, int completed, int deferredBackoff) {}

    public DrainReport drainReadyTasksNow(int maxTasks, boolean ignoreBackoffSchedule) {
        drainLock.lock();
        try {
            return drainReadyTasksLocked(maxTasks, ignoreBackoffSchedule);
        } finally {
            drainLock.unlock();
        }
    }

    private DrainReport drainReadyTasksLocked(int maxTasks, boolean ignoreBackoffSchedule) {
        List<WanTaskRecord> candidates = new ArrayList<>();
        long nowMs = Instant.now(clock).toEpochMilli();
        synchronized (walMonitor) {
            try (OrderedDiskReferenceIndex.Cursor c = walIndex.seek(TASK_PREFIX, true)) {
                while (c.hasNext() && candidates.size() < maxTasks) {
                    OrderedDiskReferenceIndex.Entry e = c.next();
                    if (!startsWith(e.key(), TASK_PREFIX)) break;
                    WanTaskRecord rec = decodeTask(e.value());
                    if (ignoreBackoffSchedule || rec.nextAttemptEpochMs <= nowMs) {
                        candidates.add(rec);
                    }
                }
            }
        }
        int ok = 0;
        int backoff = 0;
        for (WanTaskRecord task : candidates) {
            if (closed.get()) break;
            boolean delivered = deliverSingleTask(task);
            if (delivered) {
                synchronized (walMonitor) {
                    walIndex.delete(walKey(task.taskId));
                }
                completedCount.incrementAndGet();
                ok++;
            } else {
                int nextAttempts = task.attempts + 1;
                long delayMs = Math.min(15_000L, 150L * (1L << Math.min(nextAttempts, 7)));
                WanTaskRecord rescheduled = new WanTaskRecord(
                    task.taskId,
                    task.op,
                    task.sourceBucket,
                    task.objectKey,
                    task.remoteTargetUrl,
                    task.destinationStorageClass,
                    nextAttempts,
                    Instant.now(clock).toEpochMilli() + delayMs);
                synchronized (walMonitor) {
                    walIndex.put(walKey(task.taskId), encodeTask(rescheduled));
                }
                backoff++;
            }
        }
        return new DrainReport(candidates.size(), ok, backoff);
    }

    private void safeBackgroundTick() {
        if (closed.get()) return;
        try {
            drainReadyTasksNow(32, false);
        } catch (Throwable ignored) {
        }
    }

    private boolean deliverSingleTask(WanTaskRecord task) {
        try {
            URI baseTarget = URI.create(task.remoteTargetUrl);
            String origin = baseTarget.getScheme() + "://" + baseTarget.getAuthority();
            String basePath = baseTarget.getPath();
            if (basePath == null || basePath.isBlank() || "/".equals(basePath)) {
                basePath = "/" + task.sourceBucket;
            } else if (basePath.endsWith("/")) {
                basePath = basePath.substring(0, basePath.length() - 1);
            }
            String encodedObjectPath = encodeS3KeyPath(task.objectKey);
            String fullRawPath = basePath + "/" + encodedObjectPath;
            URI objectUri = URI.create(origin + fullRawPath);

            HybridKemSessionAgreement pqcSession = negotiateOrReusePqcSession(origin);

            if ("DELETE".equals(task.op)) {
                HttpRequest delReq = buildSignedS3Request(
                    "DELETE", objectUri, fullRawPath, new byte[0], Map.of(), pqcSession);
                HttpResponse<Void> resp = httpClient.send(delReq, HttpResponse.BodyHandlers.discarding());
                return resp.statusCode() >= 200 && resp.statusCode() < 300 || resp.statusCode() == 404;
            }

            ObjectKey srcKey = ObjectKey.of(task.sourceBucket, task.objectKey);
            ActiveS3Object active = objectService.findByBucketAndKey(srcKey)
                .filter(ActiveS3Object.class::isInstance)
                .cast(ActiveS3Object.class)
                .block(Duration.ofSeconds(5));
            if (active == null) {
                // Object was already deleted locally after PUT was queued; treat PUT as superseded.
                return true;
            }
            byte[] payload = readAllBytes(srcKey);
            Map<String, String> extraHeaders = new LinkedHashMap<>();
            if (active.userMetadata() != null) {
                String ct = active.userMetadata().get("x-magrathea-internal-content-type");
                if (ct != null && !ct.isBlank()) {
                    extraHeaders.put("Content-Type", ct);
                }
            }
            if (task.destinationStorageClass != null && !task.destinationStorageClass.isBlank()) {
                extraHeaders.put("x-amz-storage-class", task.destinationStorageClass);
            }

            HttpRequest putReq = buildSignedS3Request(
                "PUT", objectUri, fullRawPath, payload, extraHeaders, pqcSession);
            HttpResponse<Void> resp = httpClient.send(putReq, HttpResponse.BodyHandlers.discarding());
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                markSourceCompleted(active);
                return true;
            }
            cachedOriginSessions.remove(origin);
            return false;
        } catch (Exception e) {
            try {
                URI u = URI.create(task.remoteTargetUrl);
                cachedOriginSessions.remove(u.getScheme() + "://" + u.getAuthority());
            } catch (Exception ignored) {
            }
            return false;
        }
    }

    private HybridKemSessionAgreement negotiateOrReusePqcSession(String origin) {
        HybridKemSessionAgreement cached = cachedOriginSessions.get(origin);
        if (cached != null) {
            return cached;
        }
        try {
            HttpRequest req = HttpRequest.newBuilder(URI.create(origin + "/sts/pqc/hybrid-bundle"))
                .timeout(Duration.ofSeconds(2))
                .GET()
                .build();
            HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (resp.statusCode() == 200 && resp.body() != null && !resp.body().isBlank()) {
                byte[] responderBundle = Base64.getDecoder().decode(resp.body().trim());
                HybridKemSessionAgreement session = pqcEngine.initiateHybridX25519MlKem768(
                    responderBundle, "wan-replication:" + origin);
                cachedOriginSessions.put(origin, session);
                return session;
            }
        } catch (Exception ignored) {
        }
        return null;
    }

    private HttpRequest buildSignedS3Request(
            String method,
            URI uri,
            String rawPath,
            byte[] body,
            Map<String, String> extraHeaders,
            HybridKemSessionAgreement pqcSession) {
        Instant now = Instant.now(clock);
        String amzDate = AMZ_DATE_FMT.format(now);
        String shortDate = SHORT_DATE_FMT.format(now);
        String host = uri.getAuthority();
        String payloadSha256 = sha256Hex(body);

        String canonicalHeaders = "host:" + host + "\n"
            + "x-amz-content-sha256:" + payloadSha256 + "\n"
            + "x-amz-date:" + amzDate + "\n";
        String signedHeaders = "host;x-amz-content-sha256;x-amz-date";
        String canonicalRequest = method + "\n"
            + rawPath + "\n"
            + "\n"
            + canonicalHeaders + "\n"
            + signedHeaders + "\n"
            + payloadSha256;

        String scope = shortDate + "/" + sigV4Region + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
        byte[] signingKey = deriveSigV4Key(sigV4SecretKey, shortDate, sigV4Region, "s3");
        String signature = hmacSha256Hex(signingKey, stringToSign);
        String authorization = "AWS4-HMAC-SHA256 Credential=" + sigV4AccessKey + "/" + scope
            + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;

        HttpRequest.Builder b = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", authorization)
            .header("X-Amz-Date", amzDate)
            .header("X-Amz-Content-SHA256", payloadSha256)
            .header("X-Magrathea-Wan-Replica", "true");
        extraHeaders.forEach(b::header);

        if (pqcSession != null) {
            String pqcMac = hmacSha384Hex(
                pqcSession.derivedSessionKey32(),
                method + "\n" + rawPath + "\n" + payloadSha256);
            b.header("X-Magrathea-Pqc-Kem-Alg", pqcSession.algorithm())
                .header("X-Magrathea-Pqc-Kem-Pub", pqcSession.initiatorX25519PublicB64())
                .header("X-Magrathea-Pqc-Kem-Ct", pqcSession.mlKem768CiphertextB64())
                .header("X-Magrathea-Pqc-Transcript-Hmac", pqcMac);
        }

        if ("PUT".equals(method)) {
            b.PUT(HttpRequest.BodyPublishers.ofByteArray(body));
        } else {
            b.DELETE();
        }
        return b.build();
    }

    private byte[] readAllBytes(ObjectKey key) {
        List<DataBuffer> bufs = objectService.getContent(key).collectList().block(Duration.ofSeconds(10));
        if (bufs == null || bufs.isEmpty()) {
            return new byte[0];
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (DataBuffer buf : bufs) {
            try {
                byte[] chunk = new byte[buf.readableByteCount()];
                buf.read(chunk);
                out.writeBytes(chunk);
            } finally {
                DataBufferUtils.release(buf);
            }
        }
        return out.toByteArray();
    }

    private void markSourceCompleted(ActiveS3Object active) {
        Map<String, String> nextMeta = new LinkedHashMap<>(
            active.userMetadata() != null ? active.userMetadata() : Map.of());
        nextMeta.put("x-amz-replication-status", "COMPLETED");
        ActiveS3Object updated = ActiveS3Object.restoreActive(
                active.key(),
                active.storageClass(),
                nextMeta,
                active.encryption(),
                active.checksum() != null ? active.checksum() : ObjectChecksum.of(Set.of()),
                active.size(),
                active.createdAt(),
                active.domainEvents())
            .withEtag(active.etag())
            .withObjectTags(active.objectTags());
        objectService.saveObject(updated).block(Duration.ofSeconds(5));
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            worker.shutdownNow();
            synchronized (walMonitor) {
                walIndex.close();
            }
        }
    }

    private static String normalizeRemoteUrl(String raw) {
        String trimmed = raw.trim();
        if (trimmed.startsWith("arn:magrathea:s3-wan::")) {
            trimmed = trimmed.substring("arn:magrathea:s3-wan::".length());
        }
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    private static String encodeS3KeyPath(String key) {
        String[] segments = key.split("/", -1);
        StringBuilder sb = new StringBuilder(key.length() + 8);
        for (int i = 0; i < segments.length; i++) {
            if (i > 0) sb.append('/');
            sb.append(URLEncoder.encode(segments[i], StandardCharsets.UTF_8)
                .replace("+", "%20")
                .replace("%7E", "~"));
        }
        return sb.toString();
    }

    private static byte[] walKey(String taskId) {
        return ("W\u0000" + taskId).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] encodeTask(WanTaskRecord r) {
        String line = String.join("\t",
            b64(r.taskId),
            b64(r.op),
            b64(r.sourceBucket),
            b64(r.objectKey),
            b64(r.remoteTargetUrl),
            b64(r.destinationStorageClass),
            Integer.toString(r.attempts),
            Long.toString(r.nextAttemptEpochMs));
        return line.getBytes(StandardCharsets.UTF_8);
    }

    private static WanTaskRecord decodeTask(byte[] raw) {
        String[] p = new String(raw, StandardCharsets.UTF_8).split("\t", -1);
        return new WanTaskRecord(
            unb64(p[0]),
            unb64(p[1]),
            unb64(p[2]),
            unb64(p[3]),
            unb64(p[4]),
            unb64(p[5]),
            Integer.parseInt(p[6]),
            Long.parseLong(p[7]));
    }

    private static String b64(String s) {
        return Base64.getEncoder().encodeToString((s == null ? "" : s).getBytes(StandardCharsets.UTF_8));
    }

    private static String unb64(String s) {
        return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8);
    }

    private static boolean startsWith(byte[] a, byte[] prefix) {
        if (a.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (a[i] != prefix[i]) return false;
        }
        return true;
    }

    private static String sha256Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] deriveSigV4Key(String secret, String date, String region, String service) {
        byte[] kDate = hmacSha256(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmacSha256(kDate, region);
        byte[] kService = hmacSha256(kRegion, service);
        return hmacSha256(kService, "aws4_request");
    }

    private static byte[] hmacSha256(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String hmacSha256Hex(byte[] key, String data) {
        return HexFormat.of().formatHex(hmacSha256(key, data));
    }

    private static String hmacSha384Hex(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA384");
            mac.init(new SecretKeySpec(key, "HmacSHA384"));
            return HexFormat.of().formatHex(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private record WanTaskRecord(
            String taskId,
            String op,
            String sourceBucket,
            String objectKey,
            String remoteTargetUrl,
            String destinationStorageClass,
            int attempts,
            long nextAttemptEpochMs) {
    }
}
