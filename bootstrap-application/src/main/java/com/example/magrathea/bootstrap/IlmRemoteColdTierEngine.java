package com.example.magrathea.bootstrap;

import com.example.magrathea.identityaccess.application.port.PostQuantumTrustSealPort;
import com.example.magrathea.identityaccess.domain.PostQuantumSealReceipt;
import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.s3api.adapter.web.S3LocalRuntimeSideEffects;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Wave 4 ({@code KA-4}) Information Lifecycle Management (ILM) Remote Cold-Tiering Engine
 * ({@code REQ-TIER-*}).
 *
 * <p>Evaluates {@code <Transition>} rules on {@link BucketLifecycleConfiguration}, moves cold
 * objects out of hot NVMe storage into a remote S3 cold endpoint or local/NAS cold-tier archive
 * volume, leaves a 0-byte verified stub sealed with {@code Ed25519 + ML-DSA-65}
 * ({@link PostQuantumTrustSealPort}), and transparently verifies &amp; rehydrates objects on
 * {@code RestoreObject} ({@code POST /{bucket}/{key}?restore}).</p>
 */
public final class IlmRemoteColdTierEngine implements S3LocalRuntimeSideEffects.ColdTierRehydrationSink {

    public static final String META_COLD_STUB = "x-magrathea-internal-cold-stub";
    public static final String META_COLD_LOGICAL_SIZE = "x-magrathea-internal-cold-logical-size";
    public static final String META_COLD_SHA256 = "x-magrathea-internal-cold-sha256";
    public static final String META_COLD_LOCATION = "x-magrathea-internal-cold-location";
    public static final String META_COLD_PQC_SEAL = "x-magrathea-internal-cold-pqc-seal";

    private static final Set<String> COLD_TIER_CLASSES = Set.of(
        "GLACIER", "DEEP_ARCHIVE", "COLD_REMOTE");
    private static final DefaultDataBufferFactory BUFFER_FACTORY = new DefaultDataBufferFactory();

    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final PostQuantumTrustSealPort pqcEngine;
    private final Path localColdArchiveRoot;
    private final String remoteColdS3BaseUrl;
    private final Clock clock;
    private final HttpClient httpClient;

    public IlmRemoteColdTierEngine(
            ReactiveBucketService bucketService,
            ReactiveObjectService objectService,
            PostQuantumTrustSealPort pqcEngine,
            Path localColdArchiveRoot,
            String remoteColdS3BaseUrl,
            Clock clock) {
        this.bucketService = Objects.requireNonNull(bucketService, "bucketService");
        this.objectService = Objects.requireNonNull(objectService, "objectService");
        this.pqcEngine = Objects.requireNonNull(pqcEngine, "pqcEngine");
        this.localColdArchiveRoot = Objects.requireNonNull(localColdArchiveRoot, "localColdArchiveRoot");
        this.remoteColdS3BaseUrl = remoteColdS3BaseUrl == null ? "" : remoteColdS3BaseUrl.trim();
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    }

    public record ColdTierSweepReport(int scanned, int transitioned, long bytesOffloaded) {}

    public Mono<ColdTierSweepReport> runTransitionSweep(int maxObjects) {
        Instant now = Instant.now(clock);
        return bucketService.findAllBuckets()
            .filter(b -> b.bucketConfig() != null && b.bucketConfig().getLifecycleConfiguration().isPresent())
            .collectList()
            .flatMap(buckets -> Mono.fromCallable(() -> executeSweepBlocking(buckets, now, maxObjects))
                .subscribeOn(Schedulers.boundedElastic()));
    }

    private ColdTierSweepReport executeSweepBlocking(List<Bucket> buckets, Instant now, int maxObjects) {
        int scanned = 0;
        int transitioned = 0;
        long bytesOffloaded = 0L;

        for (Bucket bucket : buckets) {
            if (scanned >= maxObjects) break;
            BucketLifecycleConfiguration lifecycle = bucket.bucketConfig().getLifecycleConfiguration().orElse(null);
            if (lifecycle == null || lifecycle.rules() == null) continue;

            List<S3Object> objects = objectService.findByBucket(bucket.name())
                .collectList()
                .block(Duration.ofSeconds(10));
            if (objects == null) continue;

            for (S3Object s3Obj : objects) {
                if (scanned >= maxObjects) break;
                if (!(s3Obj instanceof ActiveS3Object active)) continue;
                scanned++;
                if (active.userMetadata() != null && "1".equals(active.userMetadata().get(META_COLD_STUB))) {
                    continue;
                }
                BucketLifecycleConfiguration.Transition matched = matchTransition(lifecycle, active, now);
                if (matched == null) continue;

                long movedBytes = offloadObjectToColdTier(bucket, active, matched.storageClass().trim().toUpperCase(Locale.ROOT));
                transitioned++;
                bytesOffloaded += movedBytes;
            }
        }
        return new ColdTierSweepReport(scanned, transitioned, bytesOffloaded);
    }

    private static BucketLifecycleConfiguration.Transition matchTransition(
            BucketLifecycleConfiguration lifecycle,
            ActiveS3Object active,
            Instant now) {
        for (BucketLifecycleConfiguration.LifecycleRule rule : lifecycle.rules()) {
            if (!"Enabled".equalsIgnoreCase(rule.status())) continue;
            if (rule.prefix() != null && !rule.prefix().isEmpty()
                    && !active.key().key().startsWith(rule.prefix())) {
                continue;
            }
            if (rule.transitions() == null) continue;
            for (BucketLifecycleConfiguration.Transition t : rule.transitions()) {
                if (t.storageClass() == null) continue;
                String targetClass = t.storageClass().trim().toUpperCase(Locale.ROOT);
                if (!COLD_TIER_CLASSES.contains(targetClass)) continue;
                if (t.days() != null && !t.days().isBlank()) {
                    int days = Integer.parseInt(t.days().trim());
                    Instant created = active.createdAt() != null ? active.createdAt().toInstant() : Instant.EPOCH;
                    long ageDays = Math.max(0L, Duration.between(created, now).toDays());
                    if (ageDays >= days) {
                        return t;
                    }
                } else if (t.date() != null && !t.date().isBlank()) {
                    Instant cutoff = Instant.parse(t.date().trim());
                    if (!now.isBefore(cutoff)) {
                        return t;
                    }
                }
            }
        }
        return null;
    }

    private long offloadObjectToColdTier(Bucket bucket, ActiveS3Object active, String targetStorageClass) {
        byte[] payload = readObjectBytes(active.key());
        String sha256 = sha256Hex(payload);
        String subjectId = bucket.name() + "/" + active.key().key();
        PostQuantumSealReceipt seal = pqcEngine.seal(
            "ilm-cold-tier-stub",
            subjectId,
            sha256.getBytes(StandardCharsets.US_ASCII),
            false);

        String locationUri = writeColdPayload(bucket.name(), active.key().key(), sha256, payload);
        String effectiveS3StorageClass = "COLD_REMOTE".equals(targetStorageClass) ? "GLACIER" : targetStorageClass;

        Map<String, String> stubMeta = new LinkedHashMap<>(
            active.userMetadata() != null ? active.userMetadata() : Map.of());
        stubMeta.put(META_COLD_STUB, "1");
        stubMeta.put(META_COLD_LOGICAL_SIZE, Long.toString(payload.length));
        stubMeta.put(META_COLD_SHA256, sha256);
        stubMeta.put(META_COLD_LOCATION, locationUri);
        stubMeta.put(META_COLD_PQC_SEAL, encodeSeal(seal));

        ActiveS3Object stubObject = ActiveS3Object.restoreActive(
                active.key(),
                effectiveS3StorageClass,
                stubMeta,
                active.encryption(),
                active.checksum() != null ? active.checksum() : ObjectChecksum.of(Set.of()),
                0L,
                active.createdAt(),
                active.domainEvents())
            .withEtag(active.etag() != null ? active.etag() : "\"\"")
            .withObjectTags(active.objectTags());

        objectService.saveObjectWithContent(stubObject, Flux.empty(), effectiveS3StorageClass)
            .block(Duration.ofSeconds(10));
        return payload.length;
    }

    @Override
    public Mono<Void> rehydrateIfColdStub(Bucket bucket, S3Object object) {
        if (!(object instanceof ActiveS3Object active)
                || active.userMetadata() == null
                || !"1".equals(active.userMetadata().get(META_COLD_STUB))) {
            return Mono.empty();
        }
        return Mono.<Void>fromRunnable(() -> rehydrateBlocking(active))
            .subscribeOn(Schedulers.boundedElastic());
    }

    private void rehydrateBlocking(ActiveS3Object stub) {
        Map<String, String> meta = stub.userMetadata();
        String expectedSha256 = meta.get(META_COLD_SHA256);
        String location = meta.get(META_COLD_LOCATION);
        String encodedSeal = meta.get(META_COLD_PQC_SEAL);
        if (expectedSha256 == null || location == null || encodedSeal == null) {
            throw new IllegalStateException("Corrupted cold-tier stub metadata for " + stub.key());
        }

        PostQuantumSealReceipt seal = decodeSeal(encodedSeal);
        pqcEngine.verifySealFailClosed(seal, expectedSha256.getBytes(StandardCharsets.US_ASCII));

        byte[] coldBytes = readColdPayload(location);
        String actualSha256 = sha256Hex(coldBytes);
        if (!MessageDigest.isEqual(
                expectedSha256.getBytes(StandardCharsets.US_ASCII),
                actualSha256.getBytes(StandardCharsets.US_ASCII))) {
            throw new IllegalStateException("Cold-tier payload SHA-256 mismatch during RestoreObject rehydration");
        }

        Map<String, String> restoredMeta = new LinkedHashMap<>(meta);
        restoredMeta.remove(META_COLD_STUB);
        restoredMeta.remove(META_COLD_LOGICAL_SIZE);
        restoredMeta.remove(META_COLD_SHA256);
        restoredMeta.remove(META_COLD_LOCATION);
        restoredMeta.remove(META_COLD_PQC_SEAL);

        String sc = stub.storageClass() != null ? stub.storageClass() : "GLACIER";
        ActiveS3Object rehydrated = ActiveS3Object.restoreActive(
                stub.key(),
                sc,
                restoredMeta,
                stub.encryption(),
                stub.checksum() != null ? stub.checksum() : ObjectChecksum.of(Set.of()),
                coldBytes.length,
                stub.createdAt(),
                stub.domainEvents())
            .withEtag(stub.etag() != null ? stub.etag() : "\"\"")
            .withObjectTags(stub.objectTags());

        Flux<DataBuffer> content = Flux.defer(() -> Flux.just(BUFFER_FACTORY.wrap(coldBytes)));
        objectService.saveObjectWithContent(rehydrated, content, sc).block(Duration.ofSeconds(10));
    }

    private String writeColdPayload(String bucketName, String objectKey, String sha256, byte[] payload) {
        if (!remoteColdS3BaseUrl.isEmpty()) {
            String base = remoteColdS3BaseUrl.endsWith("/")
                ? remoteColdS3BaseUrl.substring(0, remoteColdS3BaseUrl.length() - 1)
                : remoteColdS3BaseUrl;
            String remoteObjectUrl = base + "/" + URLEncoder.encode(bucketName + "__" + sha256, StandardCharsets.UTF_8);
            try {
                HttpRequest req = HttpRequest.newBuilder(URI.create(remoteObjectUrl))
                    .timeout(Duration.ofSeconds(5))
                    .PUT(HttpRequest.BodyPublishers.ofByteArray(payload))
                    .build();
                HttpResponse<Void> resp = httpClient.send(req, HttpResponse.BodyHandlers.discarding());
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    return remoteObjectUrl;
                }
            } catch (Exception e) {
                throw new IllegalStateException("Remote S3 cold-tier offload failed: " + e.getMessage(), e);
            }
        }
        try {
            Path bucketDir = localColdArchiveRoot.resolve(bucketName);
            Files.createDirectories(bucketDir);
            String safeFile = sha256 + ".cold";
            Path target = bucketDir.resolve(safeFile);
            Files.write(target, payload, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            return target.toUri().toString();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write cold-tier archive object", e);
        }
    }

    private byte[] readColdPayload(String locationUri) {
        try {
            if (locationUri.startsWith("http://") || locationUri.startsWith("https://")) {
                HttpRequest req = HttpRequest.newBuilder(URI.create(locationUri))
                    .timeout(Duration.ofSeconds(5))
                    .GET()
                    .build();
                HttpResponse<byte[]> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    throw new IllegalStateException("Remote S3 cold-tier read returned HTTP " + resp.statusCode());
                }
                return resp.body();
            }
            return Files.readAllBytes(Path.of(URI.create(locationUri)));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read cold-tier archive object", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted reading cold-tier archive", e);
        }
    }

    private byte[] readObjectBytes(ObjectKey key) {
        List<DataBuffer> bufs = objectService.getContent(key).collectList().block(Duration.ofSeconds(10));
        if (bufs == null || bufs.isEmpty()) {
            return new byte[0];
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (DataBuffer b : bufs) {
            try {
                byte[] chunk = new byte[b.readableByteCount()];
                b.read(chunk);
                out.writeBytes(chunk);
            } finally {
                DataBufferUtils.release(b);
            }
        }
        return out.toByteArray();
    }

    private static String encodeSeal(PostQuantumSealReceipt r) {
        return String.join("|",
            r.sealDomain(),
            r.subjectId(),
            r.payloadSha384Hex(),
            r.hybridSignatureAlgorithm(),
            r.classicalEd25519SigB64(),
            r.pqcMlDsaSigB64(),
            r.slhDsaAnchorSigB64() == null ? "" : r.slhDsaAnchorSigB64(),
            Integer.toString(r.keyGeneration()),
            r.sealedAt().toString());
    }

    private static PostQuantumSealReceipt decodeSeal(String encoded) {
        String[] p = encoded.split("\\|", -1);
        return new PostQuantumSealReceipt(
            p[0], p[1], p[2], p[3], p[4], p[5],
            p[6].isEmpty() ? null : p[6],
            Integer.parseInt(p[7]),
            Instant.parse(p[8]));
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
