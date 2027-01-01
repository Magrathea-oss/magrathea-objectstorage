package com.example.magrathea.bootstrap.wave4;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.sambagateway.HmacDelegatedContextVerifier;
import com.example.magrathea.sambagateway.SambaVfsBinarySocketServer;
import com.example.magrathea.sambagateway.SambaVfsGatewayGrpcServer;
import com.example.magrathea.sambagateway.protocol.v1.*;
import com.example.magrathea.timemachine.TimeMachineBonjourDescriptor;
import com.example.magrathea.timemachine.TimeMachineSmbServer;
import com.google.protobuf.ByteString;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end Gherkin acceptance steps for {@code REQ-WAVE4-001..004} (ADR 0136):
 * <ul>
 *   <li>Strict hexagonal peer sibling isolation across S3, WebDAV, and Samba VFS over
 *       {@code object-store-reactive-application};</li>
 *   <li>Concrete 3-pass macOS Time Machine {@code MacBookPro.sparsebundle} backup executed by a
 *       compiled native C binary dynamically linked against {@code libmagrathea_vfs.so} over live
 *       TCP ({@code MVFS1}) with 8 MiB S3 Multipart bands, {@code O_CREAT|O_EXCL} lock contention,
 *       Apple {@code com.apple.FinderInfo} xattr, {@code O(1)} {@code pread}, sub-range
 *       {@code UploadPartCopy} delta patching, and band compaction;</li>
 *   <li>WebDAV {@code PROPPATCH}, {@code COPY}, zero-copy collection {@code MOVE}, and
 *       {@code Depth: infinity} collection {@code LOCK};</li>
 *   <li>Samba gRPC {@code WriteObjectStream} and {@code O(1)} {@code ReadRange} across
 *       {@code PLAIN}, {@code STANDARD} (EC 4+2), and Schema-4 {@code PARANOID_MODE} v2.</li>
 * </ul>
 */
public final class Wave4TimeMachineAndPeerAdaptersSteps {

    private static final String REGION = "us-east-1";
    private static final String ACCESS_KEY = "AKIAWAVE4TMKEY";
    private static final String SECRET_KEY = "wave4-timemachine-secret-signing-key";
    private static final String PRINCIPAL_ALICE = "alice";
    private static final String GATEWAY_ID = "samba-tm-gw-1";
    private static final String GATEWAY_CRED = "tm-gw-mtls-cred-1";
    private static final String ALICE_DELEGATION_SECRET = "alice-tm-delegation-secret";

    private static final int BAND_BYTES = 8 * 1024 * 1024;
    private static final int DELTA_OFFSET = 2 * 1024 * 1024;
    private static final int DELTA_BYTES = 512 * 1024;

    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
            DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC);

    private Path tempRoot;
    private Path catalogRoot;
    private Path nativeBuildDir;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private Path cryptKeyFile;

    private ConfigurableApplicationContext activeContext;
    private int httpPort;
    private int grpcPort;
    private int binaryTcpPort;
    private int timeMachineSmbPort;
    private ManagedChannel channel;
    private SambaVfsGatewayServiceGrpc.SambaVfsGatewayServiceBlockingStub blockingStub;
    private SambaVfsGatewayServiceGrpc.SambaVfsGatewayServiceStub asyncStub;
    private HttpClient httpClient;

    private String tmBucket;
    private String nativeClientStdout;
    private String collectionLockToken;
    private Map<String, byte[]> streamedPayloadsByClass;
    private byte[] nativeTmBand0;
    private byte[] nativeTmBand1;
    private byte[] nativeTmUpdatedPlist;
    private int configuredInlineMaxBytes = 65536;
    private long configuredAutoMultipartThresholdBytes = 5L * 1024L * 1024L;
    private long configuredAutoMultipartPartSizeBytes = 5L * 1024L * 1024L;
    private int configuredNodeCount = 6;
    private byte[] autoMpWebDavLarge;
    private byte[] autoMpSambaLarge;
    private byte[] autoMpSmall;
    private byte[] inlineSmallS3;
    private byte[] inlineSmallWebDav;
    private byte[] inlineOverflow80k;
    private byte[] hybridSambaBand0;
    private byte[] hybridResumedBand1;
    private byte[] hybridInfoPlist;
    private int mdnsDiscoveredSmbPort;

    @After
    public void cleanup() throws IOException {
        stopServer();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
        deleteRecursively(nativeBuildDir);
    }

    // ── Given setups ──

    @Given("a live Object Storage server with all 4 peer adapters \\(S3, WebDAV, Samba VFS, and Time Machine\\) enabled over untouched object-store-reactive-application")
    public void bootPeerServer() throws Exception {
        initDirectories(false);
        startServer();
    }

    @Given("a live Object Storage server with peer S3, WebDAV, and Samba VFS gRPC and binary TCP listeners enabled for Time Machine share {string}")
    public void bootTimeMachineServer(String shareBucket) throws Exception {
        this.tmBucket = shareBucket;
        initDirectories(false);
        startServer();
        HttpResponse<byte[]> created = signedS3Request("PUT", "/" + shareBucket, "", new byte[0], Map.of());
        assertEquals(200, created.statusCode(), "CreateBucket for Time Machine share");
    }

    @Given("a live Object Storage server with peer S3, WebDAV, and Samba VFS adapters and a 4-step PARANOID_MODE v2 catalog")
    public void bootParanoidV2PeerServer() throws Exception {
        initDirectories(true);
        startServer();
        HttpResponse<byte[]> created = signedS3Request("PUT", "/wave4-stream-bucket", "", new byte[0], Map.of());
        assertEquals(200, created.statusCode());
    }

    @Given("a live Object Storage server configured with a 1 MiB application auto-multipart threshold and 512 KiB part size")
    public void bootAutoMultipartServer() throws Exception {
        initDirectories(false);
        this.configuredAutoMultipartThresholdBytes = 1024L * 1024L;
        this.configuredAutoMultipartPartSizeBytes = 512L * 1024L;
        startServer();
    }

    @Given("a live Object Storage server with a PLAIN default storage policy and 64 KiB single-file inline packing enabled")
    public void bootPlainInlinePackingServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-wave4-inline-root-");
        catalogRoot = Files.createTempDirectory("magrathea-wave4-inline-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("plain-streaming.yaml"));
        Files.writeString(policiesDir.resolve("plain-default.yaml"), """
                policyId: "plain-default"
                version: "1.0"
                storageClassId: "STANDARD"
                dedup:
                  enabled: false
                compression:
                  enabled: false
                  algorithm: "GZIP"
                  level: 0
                encryption:
                  enabled: false
                  mode: "NONE"
                replication:
                  factor: 1
                erasureCoding:
                  enabled: false
                  dataBlocks: 1
                  parityBlocks: 0
                """);
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        cryptKeyFile = tempRoot.resolve("crypt/paranoid.key");
        Files.createDirectories(cryptKeyFile.getParent());
        Files.writeString(cryptKeyFile,
                "crypt.key.wave4-crypt-key.gen.1="
                        + Base64.getEncoder().encodeToString(new byte[32]) + "\n");
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        this.configuredNodeCount = 1;
        this.configuredInlineMaxBytes = 65536;
        startServer();
    }

    @When("a chunked WebDAV PUT and an unknown-length Samba VFS WriteObjectStream each upload 1450 KiB payloads alongside a 300 KiB WebDAV PUT into bucket {string}")
    public void uploadLargeStreamsAcrossWebDavAndSamba(String bucket) throws Exception {
        assertEquals(200, signedS3Request("PUT", "/" + bucket, "", new byte[0], Map.of()).statusCode());

        autoMpWebDavLarge = deterministicPayload(1450 * 1024, 0x41);
        autoMpSambaLarge = deterministicPayload(1450 * 1024, 0x73);
        autoMpSmall = deterministicPayload(300 * 1024, 0x19);

        // 1. Chunked WebDAV PUT (unknown Content-Length -> HTTP Transfer-Encoding: chunked via InputStream publisher!)
        String basicAuth = "Basic " + Base64.getEncoder().encodeToString(
                (ACCESS_KEY + ":" + SECRET_KEY).getBytes(StandardCharsets.UTF_8));
        HttpRequest chunkedDavPut = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + httpPort + "/webdav/" + bucket + "/webdav-large.bin"))
                .header("Authorization", basicAuth)
                .header("X-Forwarded-Proto", "https")
                .PUT(HttpRequest.BodyPublishers.ofInputStream(() -> new java.io.ByteArrayInputStream(autoMpWebDavLarge)))
                .build();
        HttpResponse<byte[]> davLargeResp = httpClient.send(chunkedDavPut, HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(201, davLargeResp.statusCode(), "Chunked WebDAV PUT > 1 MiB should succeed via auto-multipart");

        // 2. Small WebDAV PUT (300 KiB <= 1 MiB threshold -> remains single PutObject)
        HttpRequest smallDavPut = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + httpPort + "/webdav/" + bucket + "/webdav-small.bin"))
                .header("Authorization", basicAuth)
                .header("X-Forwarded-Proto", "https")
                .PUT(HttpRequest.BodyPublishers.ofByteArray(autoMpSmall))
                .build();
        HttpResponse<byte[]> davSmallResp = httpClient.send(smallDavPut, HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(201, davSmallResp.statusCode());

        // 3. Unknown-length (declaredLength = 0) Samba VFS gRPC WriteObjectStream > 1 MiB
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<WriteObjectResponse> sambaRes = new AtomicReference<>();
        AtomicReference<Throwable> sambaErr = new AtomicReference<>();
        StreamObserver<WriteObjectStreamChunk> reqObs = asyncStub.writeObjectStream(new StreamObserver<>() {
            @Override
            public void onNext(WriteObjectResponse value) {
                sambaRes.set(value);
            }

            @Override
            public void onError(Throwable t) {
                sambaErr.set(t);
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        });
        reqObs.onNext(WriteObjectStreamChunk.newBuilder()
                .setHeader(WriteObjectStreamHeader.newBuilder()
                        .setDelegation(env)
                        .setBucket(bucket)
                        .setKey("samba-large.bin")
                        .setDeclaredLength(0L)
                        .setStorageClass("PLAIN")
                        .build())
                .build());
        int step = 48 * 1024;
        for (int off = 0; off < autoMpSambaLarge.length; off += step) {
            int len = Math.min(step, autoMpSambaLarge.length - off);
            reqObs.onNext(WriteObjectStreamChunk.newBuilder()
                    .setChunkData(ByteString.copyFrom(autoMpSambaLarge, off, len))
                    .build());
        }
        reqObs.onCompleted();
        assertTrue(latch.await(15, TimeUnit.SECONDS), "Samba WriteObjectStream timed out");
        assertNull(sambaErr.get(), () -> "Samba auto-multipart stream failed: " + sambaErr.get());
        assertEquals(autoMpSambaLarge.length, sambaRes.get().getBytesWritten());
    }

    @Then("the 1450 KiB WebDAV and Samba objects commit via internal S3 Multipart Upload with 3-part {string} composite ETags while the 300 KiB object retains a single-PUT MD5 ETag, and all three read back bit-for-bit across S3, WebDAV, and Samba VFS")
    public void verifyAutoMultipartEtgsAndCrossProtocolReads(String expectedPartSuffix) throws Exception {
        String bucket = "wave4-auto-mp";
        // 1450 KiB / 512 KiB = 3 parts (512 + 512 + 426 KiB) -> ETag ends with "-3""
        HttpResponse<byte[]> headDavLarge = signedS3Request("HEAD", "/" + bucket + "/webdav-large.bin", "", new byte[0], Map.of());
        assertEquals(200, headDavLarge.statusCode());
        String davLargeEtag = headDavLarge.headers().firstValue("ETag").orElse("");
        assertTrue(davLargeEtag.endsWith(expectedPartSuffix + "\""),
                "Expected WebDAV 1450 KiB ETag ending with " + expectedPartSuffix + "\", got: " + davLargeEtag);

        HttpResponse<byte[]> headSambaLarge = signedS3Request("HEAD", "/" + bucket + "/samba-large.bin", "", new byte[0], Map.of());
        assertEquals(200, headSambaLarge.statusCode());
        String sambaLargeEtag = headSambaLarge.headers().firstValue("ETag").orElse("");
        assertTrue(sambaLargeEtag.endsWith(expectedPartSuffix + "\""),
                "Expected Samba 1450 KiB ETag ending with " + expectedPartSuffix + "\", got: " + sambaLargeEtag);

        HttpResponse<byte[]> headSmall = signedS3Request("HEAD", "/" + bucket + "/webdav-small.bin", "", new byte[0], Map.of());
        assertEquals(200, headSmall.statusCode());
        String smallEtag = headSmall.headers().firstValue("ETag").orElse("");
        assertFalse(smallEtag.contains("-"),
                "Expected single-PUT MD5 ETag without multipart suffix for 300 KiB object, got: " + smallEtag);

        // Verify bit-for-bit reads across S3, WebDAV, and Samba ReadRange!
        HttpResponse<byte[]> getDavLargeS3 = signedS3Request("GET", "/" + bucket + "/webdav-large.bin", "", new byte[0], Map.of());
        assertEquals(200, getDavLargeS3.statusCode());
        assertArrayEquals(autoMpWebDavLarge, getDavLargeS3.body());

        CurlResult getSambaViaWebDav = runCurl("GET", "/webdav/" + bucket + "/samba-large.bin", null, Map.of());
        assertEquals(200, getSambaViaWebDav.status());
        assertArrayEquals(autoMpSambaLarge, getSambaViaWebDav.body());

        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        ReadRangeResponse slice = blockingStub.readRange(ReadRangeRequest.newBuilder()
                .setDelegation(env)
                .setBucket(bucket)
                .setKey("webdav-large.bin")
                .setOffset(500 * 1024L)
                .setLength(128 * 1024)
                .build());
        assertArrayEquals(
                Arrays.copyOfRange(autoMpWebDavLarge, 500 * 1024, 628 * 1024),
                slice.getData().toByteArray(),
                "Cross-part boundary ReadRange across part 1 -> part 2 must match bit-for-bit");
    }

    @When("4 KiB binary objects are uploaded via S3 and WebDAV, zero-copy renamed, and accompanied by an 80 KiB overflow object in bucket {string}")
    public void exerciseInlinePackingAndOverflow(String bucket) throws Exception {
        assertEquals(200, signedS3Request("PUT", "/" + bucket, "", new byte[0], Map.of()).statusCode());

        inlineSmallS3 = deterministicPayload(4096, 0xA7);
        // Ensure non-UTF8 raw binary bytes (0xFF, 0x80, 0x00) are included in the 4 KiB payload
        inlineSmallS3[0] = (byte) 0xFF;
        inlineSmallS3[1] = (byte) 0x80;
        inlineSmallS3[2] = (byte) 0x00;

        inlineSmallWebDav = deterministicPayload(4096, 0x5C);
        inlineOverflow80k = deterministicPayload(80 * 1024, 0x3E);

        assertEquals(200, signedS3Request("PUT", "/" + bucket + "/s3-4k.bin", "", inlineSmallS3, Map.of()).statusCode());

        CurlResult davPut = runCurl("PUT", "/webdav/" + bucket + "/dav-orig-4k.bin", inlineSmallWebDav, Map.of());
        assertEquals(201, davPut.status());

        // Zero-copy WebDAV MOVE (renameObject) on the inline object!
        CurlResult davMove = runCurl("MOVE", "/webdav/" + bucket + "/dav-orig-4k.bin", null, Map.of(
                "Destination", "https://127.0.0.1:" + httpPort + "/webdav/" + bucket + "/dav-renamed-4k.bin"));
        assertEquals(201, davMove.status());

        // Before uploading the 80 KiB overflow object, verify ZERO files exist in whole-objects, chunks, or manifests!
        assertEquals(0L, countRegularFiles(tempRoot.resolve("nodes/node-001/whole-objects")),
                "4 KiB inline objects must create zero files in whole-objects/");
        assertEquals(0L, countRegularFiles(tempRoot.resolve("nodes/node-001/chunks")),
                "4 KiB inline objects must create zero files in chunks/");
        assertEquals(0L, countRegularFiles(tempRoot.resolve("metadata/manifests")),
                "4 KiB inline objects must create zero files in metadata/manifests/");

        // Now upload an 80 KiB chunked WebDAV PUT (> 64 KiB inlineMaxBytes) to prove overflow works cleanly!
        String basicAuth = "Basic " + Base64.getEncoder().encodeToString(
                (ACCESS_KEY + ":" + SECRET_KEY).getBytes(StandardCharsets.UTF_8));
        HttpRequest overflowPut = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + httpPort + "/webdav/" + bucket + "/overflow-80k.bin"))
                .header("Authorization", basicAuth)
                .header("X-Forwarded-Proto", "https")
                .PUT(HttpRequest.BodyPublishers.ofInputStream(() -> new java.io.ByteArrayInputStream(inlineOverflow80k)))
                .build();
        assertEquals(201, httpClient.send(overflowPut, HttpResponse.BodyHandlers.ofByteArray()).statusCode());
    }

    @Then("the 4 KiB inline objects create zero files in whole-objects, chunks, or manifests, survive cold restart with SHA-256 verification bit-for-bit, and the 80 KiB object overflows cleanly to whole-objects and manifests")
    public void verifyInlinePackingPostRestart() throws Exception {
        String bucket = "wave4-inline-bucket";
        // Only the 1 overflow object (80 KiB) should have created 1 whole-object (+ .sha256 sidecar) and 1 manifest!
        assertEquals(1L, countNonSidecarFiles(tempRoot.resolve("nodes/node-001/whole-objects")),
                "Only the 80 KiB overflow object should reside in whole-objects/");
        assertEquals(1L, countRegularFiles(tempRoot.resolve("metadata/manifests")),
                "Only the 80 KiB overflow object should reside in metadata/manifests/");

        HttpResponse<byte[]> s3Get4k = signedS3Request("GET", "/" + bucket + "/s3-4k.bin", "", new byte[0], Map.of());
        assertEquals(200, s3Get4k.statusCode());
        assertArrayEquals(inlineSmallS3, s3Get4k.body());

        HttpResponse<byte[]> s3GetRenamed = signedS3Request("GET", "/" + bucket + "/dav-renamed-4k.bin", "", new byte[0], Map.of());
        assertEquals(200, s3GetRenamed.statusCode());
        assertArrayEquals(inlineSmallWebDav, s3GetRenamed.body());

        HttpResponse<byte[]> s3Get80k = signedS3Request("GET", "/" + bucket + "/overflow-80k.bin", "", new byte[0], Map.of());
        assertEquals(200, s3Get80k.statusCode());
        assertArrayEquals(inlineOverflow80k, s3Get80k.body());
    }

    private static byte[] deterministicPayload(int length, int seed) {
        byte[] out = new byte[length];
        int x = seed;
        for (int i = 0; i < length; i++) {
            x = (x * 1103515245 + 12345) & 0x7fffffff;
            out[i] = (byte) ((x >>> 16) & 0xff);
        }
        return out;
    }

    private static long countRegularFiles(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) {
            return 0L;
        }
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(Files::isRegularFile).count();
        }
    }

    private static long countNonSidecarFiles(Path dir) throws IOException {
        if (!Files.isDirectory(dir)) {
            return 0L;
        }
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().endsWith(".sha256"))
                    .count();
        }
    }

    // ── Scenario 1: Hexagonal Peer Sibling Isolation & S3 LegalHold Lock Counterpart ──

    @When("the architecture boundary and cross-protocol S3 lock counterpart are inspected on bucket {string}")
    public void inspectPeerIsolationAndS3Lock(String bucket) throws Exception {
        assertEquals(200, signedS3Request("PUT", "/" + bucket, "", new byte[0],
                Map.of("x-amz-bucket-object-lock-enabled", "true")).statusCode());
        byte[] data = "peer-sibling-s3-counterpart".getBytes(StandardCharsets.UTF_8);
        assertEquals(200, signedS3Request("PUT", "/" + bucket + "/doc.txt", "", data, Map.of()).statusCode());
    }

    @Then("all 4 sibling inbound adapters declare zero dependencies on each other and object-store-reactive-application remains untouched")
    public void verifyPomPeerIsolation() throws Exception {
        Path repoRoot = locateRepoRoot();
        String webdavPom = Files.readString(repoRoot.resolve("webdav-reactive-api-adapter/pom.xml"));
        String sambaPom = Files.readString(repoRoot.resolve("samba-vfs-gateway-grpc-adapter/pom.xml"));
        String tmPom = Files.readString(repoRoot.resolve("timemachine-reactive-api-adapter/pom.xml"));
        String s3Pom = Files.readString(repoRoot.resolve("s3-reactive-api-adapter/pom.xml"));
        String appPom = Files.readString(repoRoot.resolve("object-store-reactive-application/pom.xml"));

        for (String nonS3Pom : List.of(webdavPom, sambaPom, tmPom)) {
            assertFalse(nonS3Pom.contains("<artifactId>s3-reactive-api-adapter</artifactId>"));
            assertTrue(nonS3Pom.contains("<artifactId>object-store-reactive-application</artifactId>"));
        }
        assertFalse(webdavPom.contains("samba-vfs-gateway"));
        assertFalse(webdavPom.contains("timemachine-reactive-api-adapter"));
        assertFalse(sambaPom.contains("webdav-reactive-api-adapter"));
        assertFalse(sambaPom.contains("timemachine-reactive-api-adapter"));
        assertFalse(tmPom.contains("webdav-reactive-api-adapter"));
        assertFalse(tmPom.contains("samba-vfs-gateway"));
        assertFalse(s3Pom.contains("webdav-reactive-api-adapter"));
        assertFalse(s3Pom.contains("samba-vfs-gateway"));
        assertFalse(s3Pom.contains("timemachine-reactive-api-adapter"));

        // Verify object-store-reactive-application is untouched (no protocol/security leak, only 3 S3 services)
        assertFalse(appPom.contains("magrathea-security"));
        assertFalse(appPom.contains("webdav"));
        assertFalse(appPom.contains("samba"));
        assertFalse(appPom.contains("timemachine"));
        try (Stream<Path> appJava = Files.walk(repoRoot.resolve("object-store-reactive-application/src/main/java"))) {
            List<String> names = appJava.filter(Files::isRegularFile)
                    .map(p -> p.getFileName().toString())
                    .sorted()
                    .toList();
            assertEquals(List.of(
                    "ReactiveBucketService.java",
                    "ReactiveMultipartUploadService.java",
                    "ReactiveObjectService.java"), names);
        }
        String layeringOut = runCheckedProcess(repoRoot, List.of(
                repoRoot.resolve("scripts/check-module-layering.sh").toString()));
        assertTrue(layeringOut.contains("Module layering guard passed."));
    }

    @Then("a cooperative lock acquired through Samba VFS or WebDAV is persisted as an S3 metadata lease visible to S3 HeadObject without mutating regulatory WORM LegalHold, while an active S3 LegalHold blocks cross-protocol writes and survives UNLOCK")
    public void verifyS3MetadataLeaseAndRegulatoryLegalHoldSeparation() throws Exception {
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        AcquireLockResponse lock = blockingStub.acquireLock(AcquireLockRequest.newBuilder()
                .setDelegation(env)
                .setBucket("wave4-peer-bucket")
                .setKey("doc.txt")
                .setTtlSeconds(180)
                .build());
        assertTrue(lock.getLockToken().startsWith("opaquelocktoken:"));

        // 1. S3 HeadObject exposes the cooperative lock token metadata, while regulatory S3 LegalHold remains untouched!
        HttpResponse<byte[]> headDuringLease = signedS3Request(
                "HEAD", "/wave4-peer-bucket/doc.txt", "", new byte[0], Map.of());
        assertEquals(200, headDuringLease.statusCode());
        assertEquals(lock.getLockToken(),
                headDuringLease.headers().firstValue("x-amz-meta-magrathea-lock-token").orElse(""));

        HttpResponse<byte[]> lhDuringLease = signedS3Request(
                "GET", "/wave4-peer-bucket/doc.txt", "legal-hold=", new byte[0], Map.of());
        if (lhDuringLease.statusCode() == 200) {
            assertFalse(new String(lhDuringLease.body(), StandardCharsets.UTF_8).contains("<Status>ON</Status>"),
                    "Cooperative Samba/WebDAV lock must never mutate regulatory S3 WORM LegalHold");
        }

        // 2. WebDAV PUT without lock token fails with 423 Locked
        CurlResult blocked = runCurl("PUT", "/webdav/wave4-peer-bucket/doc.txt",
                "blocked".getBytes(StandardCharsets.UTF_8), Map.of());
        assertEquals(423, blocked.status());

        // 3. Release cooperative lock via Samba
        blockingStub.releaseLock(ReleaseLockRequest.newBuilder()
                .setDelegation(env)
                .setBucket("wave4-peer-bucket")
                .setKey("doc.txt")
                .setLockToken(lock.getLockToken())
                .build());

        // 4. Apply an authentic regulatory S3 WORM PutObjectLegalHold ON: WebDAV PUT is blocked (423) and UNLOCK cannot clear it!
        byte[] holdOnXml = "<LegalHold><Status>ON</Status></LegalHold>".getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> putHold = signedS3Request(
                "PUT", "/wave4-peer-bucket/doc.txt", "legal-hold=", holdOnXml, Map.of("Content-Type", "application/xml"));
        assertEquals(200, putHold.statusCode());

        CurlResult wormBlocked = runCurl("PUT", "/webdav/wave4-peer-bucket/doc.txt",
                "worm-blocked".getBytes(StandardCharsets.UTF_8), Map.of());
        assertEquals(423, wormBlocked.status());

        HttpResponse<byte[]> lhStillOn = signedS3Request(
                "GET", "/wave4-peer-bucket/doc.txt", "legal-hold=", new byte[0], Map.of());
        assertEquals(200, lhStillOn.statusCode());
        assertTrue(new String(lhStillOn.body(), StandardCharsets.UTF_8).contains("<Status>ON</Status>"));

        // Clear regulatory LegalHold cleanly via S3 PutObjectLegalHold OFF
        byte[] holdOffXml = "<LegalHold><Status>OFF</Status></LegalHold>".getBytes(StandardCharsets.UTF_8);
        assertEquals(200, signedS3Request(
                "PUT", "/wave4-peer-bucket/doc.txt", "legal-hold=", holdOffXml, Map.of("Content-Type", "application/xml")).statusCode());
    }

    // ── Scenario 2: Concrete macOS Time Machine .sparsebundle Backup via Native C libmagrathea_vfs.so ──

    @When("the compiled native C client linked against {string} runs a 3-pass Time Machine {string} backup with 8 MiB multipart bands, exclusive lock contention, Apple FinderInfo xattr, O\\(1\\) pread, sub-range UploadPartCopy delta patching on band 1, and snapshot band compaction")
    public void compileAndRunNativeCTimeMachineBackup(String sharedLibName, String bundleName) throws Exception {
        Path repoRoot = locateRepoRoot();
        Path nativeSrcDir = repoRoot.resolve("native/samba-vfs-magrathea");
        nativeBuildDir = Files.createTempDirectory("magrathea-wave4-native-build-");

        // Compile libmagrathea_vfs.so (-shared -fPIC) and timemachine_vfs_backup_client dynamically linked against it
        runCheckedProcess(nativeBuildDir, List.of(
                "cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O1", "-fPIC", "-shared",
                "-I" + nativeSrcDir.toAbsolutePath(),
                nativeSrcDir.resolve("magrathea_vfs_bridge.c").toString(),
                nativeSrcDir.resolve("vfs_magrathea.c").toString(),
                "-o", nativeBuildDir.resolve(sharedLibName).toString()));
        assertTrue(Files.isRegularFile(nativeBuildDir.resolve(sharedLibName)));

        Path clientBin = nativeBuildDir.resolve("timemachine_vfs_backup_client");
        runCheckedProcess(nativeBuildDir, List.of(
                "cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "-O1",
                "-I" + nativeSrcDir.toAbsolutePath(),
                nativeSrcDir.resolve("timemachine_vfs_backup_client.c").toString(),
                "-L" + nativeBuildDir.toAbsolutePath(),
                "-lmagrathea_vfs",
                "-Wl,-rpath," + nativeBuildDir.toAbsolutePath(),
                "-o", clientBin.toString()));

        // Execute the real native C Time Machine backup process over TCP against SambaVfsBinarySocketServer!
        nativeClientStdout = runCheckedProcess(nativeBuildDir, List.of(
                clientBin.toString(),
                "127.0.0.1",
                Integer.toString(binaryTcpPort),
                tmBucket,
                GATEWAY_ID,
                GATEWAY_CRED,
                PRINCIPAL_ALICE,
                ALICE_DELEGATION_SECRET));
        assertTrue(nativeClientStdout.contains("TIMEMACHINE_SPARSEBUNDLE_BACKUP_OK"),
                "Unexpected native C Time Machine output: " + nativeClientStdout);
    }

    @When("the Object Storage server restarts on the same durable storage-engine root")
    public void restartServerOnSameRoot() {
        stopServer();
        startServer();
    }

    @When("a fresh native C restore session linked against {string} restores the entire {string} onto a clean local target directory")
    public void runNativeCTimeMachineFullRestore(String sharedLibName, String bundleName) throws Exception {
        assertTrue(Files.isRegularFile(nativeBuildDir.resolve(sharedLibName)));
        Path clientBin = nativeBuildDir.resolve("timemachine_vfs_backup_client");
        Path restoreTargetDir = Files.createTempDirectory(nativeBuildDir, "restored-samba-tm-");

        String restoreOut = runCheckedProcess(nativeBuildDir, List.of(
                clientBin.toString(),
                "127.0.0.1",
                Integer.toString(binaryTcpPort),
                tmBucket,
                GATEWAY_ID,
                GATEWAY_CRED,
                PRINCIPAL_ALICE,
                ALICE_DELEGATION_SECRET,
                "--restore",
                restoreTargetDir.toAbsolutePath().toString()));
        assertTrue(restoreOut.contains("TIMEMACHINE_SPARSEBUNDLE_RESTORE_OK"),
                "Unexpected native C Time Machine restore output: " + restoreOut);

        Path restoredBundle = restoreTargetDir.resolve(bundleName);
        assertTrue(Files.isRegularFile(restoredBundle.resolve("Info.plist")));
        assertTrue(Files.isRegularFile(restoredBundle.resolve("Info.bckup")));
        assertEquals("TM-SPARSEBUNDLE-TOKEN-V1", Files.readString(restoredBundle.resolve("token")));
        assertTrue(Files.readString(restoredBundle.resolve("com.apple.TimeMachine.SnapshotHistory.plist"))
                .contains("2026-12-27-120000.backup"));

        byte[] expectedBand1 = computeExpectedBand(1, 1);
        byte[] delta1 = computeExpectedSlice(DELTA_BYTES, 1, 2);
        System.arraycopy(delta1, 0, expectedBand1, DELTA_OFFSET, DELTA_BYTES);
        assertArrayEquals(computeExpectedBand(0, 1), Files.readAllBytes(restoredBundle.resolve("bands/0")));
        assertArrayEquals(expectedBand1, Files.readAllBytes(restoredBundle.resolve("bands/1")));
        assertArrayEquals(computeExpectedBand(3, 1), Files.readAllBytes(restoredBundle.resolve("bands/3")));
        assertArrayEquals(computeExpectedBand(4, 2), Files.readAllBytes(restoredBundle.resolve("bands/4")));
        assertFalse(Files.exists(restoredBundle.resolve("bands/2")), "Pruned band 2 must not be restored");
    }

    @Then("the native C Time Machine backup and full restore succeed bit-for-bit and all active 8 MiB sparsebundle bands, plists, composite S3 Multipart ETags, and Apple xattrs are verified through SigV4 S3 and WebDAV")
    public void verifyTimeMachineSparsebundleAcrossS3AndWebDav() throws Exception {
        // 1. Verify S3 ListObjectsV2 shows active bands (0, 1, 3, 4), plists, token, and NO pruned band 2 or released lock!
        HttpResponse<byte[]> listResp = signedS3Request(
                "GET", "/" + tmBucket, "list-type=2&prefix=MacBookPro.sparsebundle%2F", new byte[0], Map.of());
        assertEquals(200, listResp.statusCode());
        String listXml = new String(listResp.body(), StandardCharsets.UTF_8);
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/Info.plist</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/Info.bckup</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/token</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/com.apple.TimeMachine.MachineID.plist</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/com.apple.TimeMachine.SnapshotHistory.plist</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/bands/0</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/bands/1</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/bands/3</Key>"));
        assertTrue(listXml.contains("<Key>MacBookPro.sparsebundle/bands/4</Key>"));
        assertFalse(listXml.contains("<Key>MacBookPro.sparsebundle/bands/2</Key>"), "Pruned band 2 must be deleted");
        assertFalse(listXml.contains("<Key>MacBookPro.sparsebundle/lock</Key>"), "Bundle lock must be released");

        // 2. Verify Apple FinderInfo xattr on Info.plist via S3 HEAD (x-amz-meta-xattr-<hex>)
        String finderHexKey = "x-amz-meta-xattr-"
                + HexFormat.of().formatHex("com.apple.FinderInfo".getBytes(StandardCharsets.UTF_8));
        HttpResponse<byte[]> headPlist = signedS3Request(
                "HEAD", "/" + tmBucket + "/MacBookPro.sparsebundle/Info.plist", "", new byte[0], Map.of());
        assertEquals(200, headPlist.statusCode());
        String b64Finder = headPlist.headers().firstValue(finderHexKey).orElse("");
        assertFalse(b64Finder.isEmpty(), "Expected Apple FinderInfo xattr in S3 userMetadata");
        byte[] decodedFinder = Base64.getDecoder().decode(b64Finder);
        assertEquals(32, decodedFinder.length);
        assertEquals("BNDLTMAC", new String(decodedFinder, 0, 8, StandardCharsets.US_ASCII));

        // 3. Verify composite S3 Multipart ETags ("...-2" on 2-part bands, "...-3" on 3-part patched band 1!)
        HttpResponse<byte[]> headBand0 = signedS3Request(
                "HEAD", "/" + tmBucket + "/MacBookPro.sparsebundle/bands/0", "", new byte[0], Map.of());
        assertEquals(200, headBand0.statusCode());
        assertEquals(Integer.toString(BAND_BYTES), headBand0.headers().firstValue("content-length").orElse(""));
        assertTrue(headBand0.headers().firstValue("etag").orElse("").endsWith("-2\""));

        HttpResponse<byte[]> headBand1 = signedS3Request(
                "HEAD", "/" + tmBucket + "/MacBookPro.sparsebundle/bands/1", "", new byte[0], Map.of());
        assertEquals(200, headBand1.statusCode());
        assertEquals(Integer.toString(BAND_BYTES), headBand1.headers().firstValue("content-length").orElse(""));
        assertTrue(headBand1.headers().firstValue("etag").orElse("").endsWith("-3\""),
                "Sub-range patched band 1 must carry 3-part S3 composite ETag");

        // 4. Bit-for-bit SHA-256 verification of patched 8 MiB band 1 via S3 GET and WebDAV Range GET!
        byte[] expectedBand1 = computeExpectedBand(1, 1);
        byte[] delta1 = computeExpectedSlice(DELTA_BYTES, 1, 2);
        System.arraycopy(delta1, 0, expectedBand1, DELTA_OFFSET, DELTA_BYTES);

        HttpResponse<byte[]> getBand1 = signedS3Request(
                "GET", "/" + tmBucket + "/MacBookPro.sparsebundle/bands/1", "", new byte[0], Map.of());
        assertEquals(200, getBand1.statusCode());
        assertArrayEquals(expectedBand1, getBand1.body(), "Full 8 MiB patched Time Machine band 1 mismatch on S3 GET");

        // WebDAV PROPFIND on /webdav/<share>/MacBookPro.sparsebundle/bands/ + WebDAV Range GET across patch seam
        CurlResult propfind = runCurl(
                "PROPFIND", "/webdav/" + tmBucket + "/MacBookPro.sparsebundle/bands/", null, Map.of("Depth", "1"));
        assertEquals(207, propfind.status());
        String davXml = new String(propfind.body(), StandardCharsets.UTF_8);
        assertTrue(davXml.contains("MacBookPro.sparsebundle/bands/1"));
        assertFalse(davXml.contains("MacBookPro.sparsebundle/bands/2"));

        int seamStart = DELTA_OFFSET - 4096;
        int seamEnd = DELTA_OFFSET + DELTA_BYTES + 4095;
        CurlResult davSeam = runCurl(
                "GET", "/webdav/" + tmBucket + "/MacBookPro.sparsebundle/bands/1", null,
                Map.of("Range", "bytes=" + seamStart + "-" + seamEnd));
        assertEquals(206, davSeam.status());
        assertArrayEquals(Arrays.copyOfRange(expectedBand1, seamStart, seamEnd + 1), davSeam.body());
    }

    // ── Scenario 3: WebDAV PROPPATCH, COPY, Collection MOVE, and Collection Depth-infinity LOCK ──

    @When("a real curl WebDAV client creates a nested folder hierarchy in {string}, applies PROPPATCH custom properties, copies an object, renames the entire folder via collection MOVE, and locks the moved folder")
    public void exerciseWebDavPeerCompleteness(String bucket) throws Exception {
        assertEquals(201, runCurl("MKCOL", "/webdav/" + bucket, null, Map.of()).status());
        assertEquals(201, runCurl("MKCOL", "/webdav/" + bucket + "/project-alpha/", null, Map.of()).status());
        assertEquals(201, runCurl("MKCOL", "/webdav/" + bucket + "/project-alpha/sub/", null, Map.of()).status());

        byte[] readme = "Magrathea-Peer-WebDAV-Readme".getBytes(StandardCharsets.UTF_8);
        byte[] spec = "Magrathea-Peer-WebDAV-Nested-Spec".getBytes(StandardCharsets.UTF_8);
        assertEquals(201, runCurl("PUT", "/webdav/" + bucket + "/project-alpha/readme.md", readme, Map.of()).status());
        assertEquals(201, runCurl("PUT", "/webdav/" + bucket + "/project-alpha/sub/spec.txt", spec, Map.of()).status());

        // PROPPATCH custom property on readme.md
        String proppatchXml = """
                <?xml version="1.0" encoding="utf-8"?>
                <D:propertyupdate xmlns:D="DAV:" xmlns:M="urn:magrathea:dav:props">
                  <D:set>
                    <D:prop>
                      <M:author>arthur-dent</M:author>
                    </D:prop>
                  </D:set>
                </D:propertyupdate>
                """;
        CurlResult patchRes = runCurl("PROPPATCH", "/webdav/" + bucket + "/project-alpha/readme.md",
                proppatchXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"));
        assertEquals(207, patchRes.status());

        // COPY readme.md -> backup-readme.md
        CurlResult copyRes = runCurl("COPY", "/webdav/" + bucket + "/project-alpha/readme.md", null,
                Map.of("Destination", "http://127.0.0.1:" + httpPort + "/webdav/" + bucket + "/backup-readme.md"));
        assertEquals(201, copyRes.status());

        // Collection MOVE: /project-alpha/ -> /project-beta/
        CurlResult moveDir = runCurl("MOVE", "/webdav/" + bucket + "/project-alpha/", null,
                Map.of("Destination", "http://127.0.0.1:" + httpPort + "/webdav/" + bucket + "/project-beta/"));
        assertEquals(201, moveDir.status());

        // Lock moved collection /project-beta/ (Depth: infinity over prefix)
        CurlResult lockDir = runCurl("LOCK", "/webdav/" + bucket + "/project-beta/", null,
                Map.of("Timeout", "Second-180"));
        assertTrue(lockDir.status() == 200 || lockDir.status() == 201);
        collectionLockToken = extractHeaderValue(lockDir.headers(), "Lock-Token");
        assertNotNull(collectionLockToken);
    }

    @Then("S3 HeadObject and ListObjectsV2 reflect the PROPPATCH metadata, zero-copy moved prefix keys, and Depth-infinity collection lock enforcement")
    public void verifyWebDavPeerResultsOnS3() throws Exception {
        String bucket = "wave4-webdav-bucket";
        // Old prefix empty, new prefix populated
        HttpResponse<byte[]> oldCheck = signedS3Request("HEAD", "/" + bucket + "/project-alpha/readme.md", "", new byte[0], Map.of());
        assertEquals(404, oldCheck.statusCode());

        HttpResponse<byte[]> movedHead = signedS3Request("HEAD", "/" + bucket + "/project-beta/readme.md", "", new byte[0], Map.of());
        assertEquals(200, movedHead.statusCode());
        assertEquals("arthur-dent", movedHead.headers().firstValue("x-amz-meta-dav-author").orElse(""));

        HttpResponse<byte[]> nestedGet = signedS3Request("GET", "/" + bucket + "/project-beta/sub/spec.txt", "", new byte[0], Map.of());
        assertEquals(200, nestedGet.statusCode());
        assertEquals("Magrathea-Peer-WebDAV-Nested-Spec", new String(nestedGet.body(), StandardCharsets.UTF_8));

        // Child write under locked collection /project-beta/ without lock token MUST return 423 Locked!
        CurlResult childBlocked = runCurl("PUT", "/webdav/" + bucket + "/project-beta/sub/spec.txt",
                "unauthorized-edit".getBytes(StandardCharsets.UTF_8), Map.of());
        assertEquals(423, childBlocked.status());

        // Child write WITH collection lock token succeeds (204)
        CurlResult childAllowed = runCurl("PUT", "/webdav/" + bucket + "/project-beta/sub/spec.txt",
                "authorized-edit".getBytes(StandardCharsets.UTF_8),
                Map.of("If", "(" + collectionLockToken + ")"));
        assertEquals(204, childAllowed.status());
    }

    // ── Scenario 4: Samba gRPC WriteObjectStream & O(1) ReadRange across PLAIN, STANDARD, PARANOID_MODE v2 ──

    @When("a Samba VFS gRPC client streams multi-chunk objects via WriteObjectStream under {string}, {string}, and {string}")
    public void streamObjectsAcrossStorageClasses(String plain, String standard, String paranoid) throws Exception {
        streamedPayloadsByClass = new TreeMap<>();
        for (String sc : List.of(plain, standard, paranoid)) {
            byte[] payload = computeExpectedSlice(320_000, sc.hashCode(), 7);
            streamedPayloadsByClass.put(sc, payload);
            streamViaGrpc(sc, "streams/" + sc.toLowerCase() + ".bin", payload);
        }
    }

    @Then("ReadRange queries at interior and tail offsets return exact verified byte slices across all three storage classes")
    public void verifyO1ReadRangeAcrossStorageClasses() {
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        for (Map.Entry<String, byte[]> entry : streamedPayloadsByClass.entrySet()) {
            String sc = entry.getKey();
            byte[] full = entry.getValue();
            String key = "streams/" + sc.toLowerCase() + ".bin";

            // Interior offset crossing 64 KiB / 256 KiB frame & stripe boundaries
            int off1 = 65_000;
            int len1 = 70_000;
            ReadRangeResponse r1 = blockingStub.readRange(ReadRangeRequest.newBuilder()
                    .setDelegation(env).setBucket("wave4-stream-bucket").setKey(key)
                    .setOffset(off1).setLength(len1).build());
            assertArrayEquals(Arrays.copyOfRange(full, off1, off1 + len1), r1.getData().toByteArray(),
                    "Interior ReadRange mismatch for storageClass=" + sc);
            assertFalse(r1.getEof());

            // Tail offset reaching EOF
            int off2 = 300_000;
            int len2 = 50_000;
            ReadRangeResponse r2 = blockingStub.readRange(ReadRangeRequest.newBuilder()
                    .setDelegation(env).setBucket("wave4-stream-bucket").setKey(key)
                    .setOffset(off2).setLength(len2).build());
            assertArrayEquals(Arrays.copyOfRange(full, off2, full.length), r2.getData().toByteArray(),
                    "Tail ReadRange mismatch for storageClass=" + sc);
            assertTrue(r2.getEof());
        }
    }

    // ── Scenario 5: Dedicated Pure-Java Time Machine SMB3 + AAPL Adapter Verified with Real /usr/sbin/smbclient ──

    @When("a Time Machine share bucket {string} is provisioned and inspected for Bonjour _adisk._tcp advertisement and Apple AAPL SMB3 Create Context negotiation")
    public void verifyTimeMachineBonjourAndAaplHandshake(String shareBucket) throws Exception {
        this.tmBucket = shareBucket;
        assertEquals(200, signedS3Request("PUT", "/" + shareBucket, "", new byte[0], Map.of()).statusCode());

        // 1. Verify Bonjour _adisk._tcp Time Machine adVF=0x82 record
        TimeMachineSmbServer tmServer = activeContext.getBean(TimeMachineSmbServer.class);
        TimeMachineBonjourDescriptor bonjour = tmServer.buildBonjourDescriptor().block();
        assertNotNull(bonjour);
        assertEquals(timeMachineSmbPort, bonjour.smbPort());
        assertEquals("waMa=0,adVF=0x100", bonjour.adiskTxtRecords().get("sys"));
        assertTrue(bonjour.adiskTxtRecords().values().stream()
                        .anyMatch(v -> v.contains("adVN=" + shareBucket) && v.contains("adVF=0x82")),
                "Expected Bonjour _adisk._tcp record advertising adVF=0x82 for " + shareBucket);

        // 2. Verify raw SMB 3.0.2 AAPL Create Context negotiation & exclusive Time Machine lock contention
        verifyRawSmb3AaplAndExclusiveLockAndStreamXattr(shareBucket);
    }

    @When("a real {string} SMB3 client authenticated via NTLMv2 executes an {string} Time Machine backup with 6 MiB multipart bands, exclusive lock contention, FinderInfo stream metadata, atomic plist rename, and band pruning")
    public void executeRealSmbclientTimeMachineBackup(String smbclientBin, String bundleName) throws Exception {
        Path stagingClientDir = Files.createTempDirectory("magrathea-smbclient-local-");
        try {
            int band6MiB = 6 * 1024 * 1024;
            nativeTmBand0 = computeExpectedSlice(band6MiB, 100, 1);
            nativeTmBand1 = computeExpectedSlice(band6MiB, 101, 1);
            byte[] prunedBand2 = computeExpectedSlice(256 * 1024, 102, 1);
            byte[] initialPlist = "<plist><dict><key>band-size</key><integer>6291456</integer></dict></plist>"
                    .getBytes(StandardCharsets.UTF_8);
            nativeTmUpdatedPlist = "<plist><dict><key>band-size</key><integer>6291456</integer><key>gen</key><integer>2</integer></dict></plist>"
                    .getBytes(StandardCharsets.UTF_8);
            byte[] tokenBytes = "APPLE-TM-TOKEN-UUID-2026".getBytes(StandardCharsets.UTF_8);

            Path fInitPlist = stagingClientDir.resolve("Info.plist.v1");
            Path fUpdPlist = stagingClientDir.resolve("Info.plist.v2");
            Path fToken = stagingClientDir.resolve("token");
            Path fBand0 = stagingClientDir.resolve("band0.bin");
            Path fBand1 = stagingClientDir.resolve("band1.bin");
            Path fBand2 = stagingClientDir.resolve("band2.bin");
            Path fDownloadedBand0 = stagingClientDir.resolve("downloaded-band0.bin");
            Files.write(fInitPlist, initialPlist);
            Files.write(fUpdPlist, nativeTmUpdatedPlist);
            Files.write(fToken, tokenBytes);
            Files.write(fBand0, nativeTmBand0);
            Files.write(fBand1, nativeTmBand1);
            Files.write(fBand2, prunedBand2);

            String smbCommands = String.join("; ",
                    "mkdir " + bundleName,
                    "mkdir " + bundleName + "\\bands",
                    "put " + fInitPlist + " " + bundleName + "\\Info.plist",
                    "put " + fToken + " " + bundleName + "\\token",
                    "put " + fBand0 + " " + bundleName + "\\bands\\0",
                    "put " + fBand1 + " " + bundleName + "\\bands\\1",
                    "put " + fBand2 + " " + bundleName + "\\bands\\2",
                    "put " + fUpdPlist + " " + bundleName + "\\.Info.plist.dat.nosync",
                    "rename " + bundleName + "\\.Info.plist.dat.nosync " + bundleName + "\\Info.bckup",
                    "rm " + bundleName + "\\bands\\2",
                    "ls " + bundleName + "\\bands\\*",
                    "get " + bundleName + "\\bands\\0 " + fDownloadedBand0,
                    "du");

            String out = runCheckedProcess(stagingClientDir, List.of(
                    smbclientBin,
                    "//127.0.0.1/" + tmBucket,
                    "-p", Integer.toString(timeMachineSmbPort),
                    "-U", ACCESS_KEY + "%" + SECRET_KEY,
                    "-m", "SMB3",
                    "--option=client min protocol=SMB3",
                    "-c", smbCommands));

            assertTrue(Files.isRegularFile(fDownloadedBand0), "smbclient get must download band 0; out=" + out);
            assertArrayEquals(nativeTmBand0, Files.readAllBytes(fDownloadedBand0),
                    "6 MiB Time Machine band 0 round-tripped via real /usr/sbin/smbclient must match bit-for-bit");
            assertTrue(out.contains("blocks of size"), "smbclient du must report Time Machine volume quota: " + out);

            // Execute macOS smbfs atomic temp-file overwrite rename (FileRenameInformation ReplaceIfExists=1)
            // + write macOS FinderInfo Alternate Data Stream onto Info.plist + FLUSH (F_FULLFSYNC)
            atomicOverwriteRenameAndWriteFinderInfoOverSmb3(
                    tmBucket,
                    bundleName + "\\Info.bckup",
                    bundleName + "\\Info.plist",
                    bundleName + "\\Info.plist:com.apple.FinderInfo:$DATA",
                    "TMACIMAC0123456789ABCDEF01234567".getBytes(StandardCharsets.US_ASCII));
        } finally {
            deleteRecursively(stagingClientDir);
        }
    }

    @When("a fresh {string} SMB3 client restores the entire {string} including FinderInfo stream metadata onto a clean local target directory")
    public void executeRealSmbclientTimeMachineFullRestore(String smbclientBin, String bundleName) throws Exception {
        Path restoreDir = Files.createTempDirectory("magrathea-smbclient-restore-");
        try {
            Files.createDirectories(restoreDir.resolve(bundleName).resolve("bands"));
            Path rPlist = restoreDir.resolve(bundleName).resolve("Info.plist");
            Path rToken = restoreDir.resolve(bundleName).resolve("token");
            Path rBand0 = restoreDir.resolve(bundleName).resolve("bands/0");
            Path rBand1 = restoreDir.resolve(bundleName).resolve("bands/1");

            String restoreCommands = String.join("; ",
                    "get " + bundleName + "\\Info.plist " + rPlist,
                    "get " + bundleName + "\\token " + rToken,
                    "get " + bundleName + "\\bands\\0 " + rBand0,
                    "get " + bundleName + "\\bands\\1 " + rBand1);

            runCheckedProcess(restoreDir, List.of(
                    smbclientBin,
                    "//127.0.0.1/" + tmBucket,
                    "-p", Integer.toString(timeMachineSmbPort),
                    "-U", ACCESS_KEY + "%" + SECRET_KEY,
                    "-m", "SMB3",
                    "--option=client min protocol=SMB3",
                    "-c", restoreCommands));

            assertArrayEquals(nativeTmUpdatedPlist, Files.readAllBytes(rPlist),
                    "Restored Info.plist after restart must match latest atomic rename");
            assertEquals("APPLE-TM-TOKEN-UUID-2026", Files.readString(rToken));
            assertArrayEquals(nativeTmBand0, Files.readAllBytes(rBand0),
                    "Restored 6 MiB Time Machine band 0 must match bit-for-bit after restart");
            assertArrayEquals(nativeTmBand1, Files.readAllBytes(rBand1),
                    "Restored 6 MiB Time Machine band 1 must match bit-for-bit after restart");

            byte[] restoredFinderInfo = readStreamOverSmb3(
                    tmBucket, bundleName + "\\Info.plist:com.apple.FinderInfo:$DATA", 32);
            assertEquals("TMACIMAC0123456789ABCDEF01234567",
                    new String(restoredFinderInfo, StandardCharsets.US_ASCII));
        } finally {
            deleteRecursively(restoreDir);
        }
    }

    @Then("the Time Machine SMB3 full restore matches bit-for-bit and SigV4 S3, WebDAV, Samba VFS gRPC, and Time Machine SMB3 all observe identical 6 MiB multipart bands, composite {string} S3 ETags, FinderInfo userMetadata, and pruned snapshot state")
    public void verifyFourWayTimeMachineParity(String expectedEtagSuffix) throws Exception {
        // 1. S3 SigV4 HEAD & GET on 6 MiB bands/0 -> composite "-2" S3 Multipart ETag & exact bytes
        HttpResponse<byte[]> head0 = signedS3Request(
                "HEAD", "/" + tmBucket + "/iMacStudio.sparsebundle/bands/0", "", new byte[0], Map.of());
        assertEquals(200, head0.statusCode());
        assertEquals(Integer.toString(nativeTmBand0.length), head0.headers().firstValue("content-length").orElse(""));
        String etag0 = head0.headers().firstValue("etag").orElse("");
        assertTrue(etag0.endsWith(expectedEtagSuffix + "\""),
                "Expected S3 Multipart composite ETag ending with " + expectedEtagSuffix + ", got " + etag0);

        HttpResponse<byte[]> s3Band0 = signedS3Request(
                "GET", "/" + tmBucket + "/iMacStudio.sparsebundle/bands/0", "", new byte[0], Map.of());
        assertEquals(200, s3Band0.statusCode());
        assertArrayEquals(nativeTmBand0, s3Band0.body());

        // 2. S3 HEAD & GET on atomically renamed Info.plist + FinderInfo Alternate Data Stream xattr
        String finderMetaHeader = "x-amz-meta-xattr-"
                + HexFormat.of().formatHex("com.apple.FinderInfo".getBytes(StandardCharsets.UTF_8));
        HttpResponse<byte[]> s3Plist = signedS3Request(
                "GET", "/" + tmBucket + "/iMacStudio.sparsebundle/Info.plist", "", new byte[0], Map.of());
        assertEquals(200, s3Plist.statusCode());
        assertArrayEquals(nativeTmUpdatedPlist, s3Plist.body());
        String b64Finder = s3Plist.headers().firstValue(finderMetaHeader).orElse("");
        assertEquals("TMACIMAC0123456789ABCDEF01234567",
                new String(Base64.getDecoder().decode(b64Finder), StandardCharsets.US_ASCII));

        // Pruned band 2 and temporary .dat.nosync must be 404
        assertEquals(404, signedS3Request(
                "HEAD", "/" + tmBucket + "/iMacStudio.sparsebundle/bands/2", "", new byte[0], Map.of()).statusCode());
        assertEquals(404, signedS3Request(
                "HEAD", "/" + tmBucket + "/iMacStudio.sparsebundle/.Info.plist.dat.nosync", "", new byte[0], Map.of()).statusCode());

        // 3. WebDAV curl GET on 6 MiB band 1
        CurlResult davBand1 = runCurl("GET", "/webdav/" + tmBucket + "/iMacStudio.sparsebundle/bands/1", null, Map.of());
        assertEquals(200, davBand1.status());
        assertArrayEquals(nativeTmBand1, davBand1.body());

        // 4. Samba VFS gRPC Stat + ReadRange on Time-Machine-written band 0
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        StatResponse sambaStat = blockingStub.stat(StatRequest.newBuilder()
                .setDelegation(env)
                .setBucket(tmBucket)
                .setKey("iMacStudio.sparsebundle/bands/0")
                .build());
        assertTrue(sambaStat.getExists());
        assertEquals(nativeTmBand0.length, sambaStat.getSizeBytes());

        ReadRangeResponse sambaSlice = blockingStub.readRange(ReadRangeRequest.newBuilder()
                .setDelegation(env)
                .setBucket(tmBucket)
                .setKey("iMacStudio.sparsebundle/bands/0")
                .setOffset(5 * 1024 * 1024 - 1024)
                .setLength(4096)
                .build());
        assertArrayEquals(
                Arrays.copyOfRange(nativeTmBand0, 5 * 1024 * 1024 - 1024, 5 * 1024 * 1024 - 1024 + 4096),
                sambaSlice.getData().toByteArray(),
                "Samba VFS ReadRange across 5 MiB Multipart seam of Time Machine band 0 must match");
    }

    private void verifyRawSmb3AaplAndExclusiveLockAndStreamXattr(String shareBucket) throws Exception {
        // Test using developer-enabled anonymous or authenticated NTLMv2? Our server has s3.security.enabled=true!
        // Authenticate cleanly with NTLMv2 over raw TCP socket to verify Apple AAPL Create Context + O_EXCL lock!
        try (Socket sock = new Socket("127.0.0.1", timeMachineSmbPort)) {
            sock.setSoTimeout(10_000);
            DataInputStream in = new DataInputStream(sock.getInputStream());
            DataOutputStream out = new DataOutputStream(sock.getOutputStream());

            long msgId = 0;
            // 1. SMB2 NEGOTIATE offering 0x0302
            ByteBuffer negBody = ByteBuffer.allocate(38).order(ByteOrder.LITTLE_ENDIAN);
            negBody.putShort((short) 36);
            negBody.putShort((short) 1); // 1 dialect
            negBody.putShort((short) 1); // signing enabled
            negBody.putShort((short) 0);
            negBody.putInt(0x04);
            negBody.put(new byte[16]);
            negBody.putLong(0L);
            negBody.putShort((short) 0x0302);
            byte[] negResp = sendRawSmb2(in, out, 0x0000, msgId++, 0, 0L, negBody.array());
            assertEquals(0, readLeInt(negResp, 8), "SMB3 NEGOTIATE status");
            assertEquals(0x0302, readLeShort(negResp, 64 + 4) & 0xffff, "Expected SMB 3.0.2 dialect");

            // 2. SESSION_SETUP Round 1 (NTLMSSP Type 1)
            byte[] type1 = buildMinimalNtlmType1();
            ByteBuffer ss1 = ByteBuffer.allocate(24 + type1.length).order(ByteOrder.LITTLE_ENDIAN);
            ss1.putShort((short) 25);
            ss1.put((byte) 0);
            ss1.put((byte) 1);
            ss1.putInt(0);
            ss1.putInt(0);
            ss1.putShort((short) (64 + 24));
            ss1.putShort((short) type1.length);
            ss1.putLong(0L);
            ss1.put(type1);
            byte[] ss1Resp = sendRawSmb2(in, out, 0x0001, msgId++, 0, 0L, ss1.array());
            assertEquals(0xC0000016, readLeInt(ss1Resp, 8), "Expected STATUS_MORE_PROCESSING_REQUIRED");
            long sessionId = readLeLong(ss1Resp, 40);
            byte[] serverChallenge = extractChallengeFromSessionSetupResp(ss1Resp);

            // 3. SESSION_SETUP Round 2 (NTLMSSP Type 3)
            byte[] type3 = buildMinimalNtlmType3(ACCESS_KEY, SECRET_KEY, "MAGRATHEA", serverChallenge);
            ByteBuffer ss2 = ByteBuffer.allocate(24 + type3.length).order(ByteOrder.LITTLE_ENDIAN);
            ss2.putShort((short) 25);
            ss2.put((byte) 0);
            ss2.put((byte) 1);
            ss2.putInt(0);
            ss2.putInt(0);
            ss2.putShort((short) (64 + 24));
            ss2.putShort((short) type3.length);
            ss2.putLong(0L);
            ss2.put(type3);
            byte[] ss2Resp = sendRawSmb2(in, out, 0x0001, msgId++, 0, sessionId, ss2.array());
            assertEquals(0, readLeInt(ss2Resp, 8), "Expected NTLMv2 SESSION_SETUP STATUS_SUCCESS");

            // 4. TREE_CONNECT to \\127.0.0.1\<shareBucket>
            byte[] unc = ("\\\\127.0.0.1\\" + shareBucket).getBytes(StandardCharsets.UTF_16LE);
            ByteBuffer tc = ByteBuffer.allocate(8 + unc.length).order(ByteOrder.LITTLE_ENDIAN);
            tc.putShort((short) 9);
            tc.putShort((short) 0);
            tc.putShort((short) (64 + 8));
            tc.putShort((short) unc.length);
            tc.put(unc);
            byte[] tcResp = sendRawSmb2(in, out, 0x0003, msgId++, 0, sessionId, tc.array());
            assertEquals(0, readLeInt(tcResp, 8), "TREE_CONNECT status");
            int treeId = readLeInt(tcResp, 36);

            // 5. SMB2_CREATE on root "" with Apple "AAPL" Create Context (kAAPL_SERVER_QUERY=1, bitmap=0x07)
            ByteBuffer aaplData = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
            aaplData.putInt(1); // kAAPL_SERVER_QUERY
            aaplData.putInt(0);
            aaplData.putLong(0x07L); // SERVER_CAPS | VOLUME_CAPS | MODEL_INFO
            aaplData.putLong(0x07L);
            byte[] aaplCtx = buildSingleCreateContext("AAPL", aaplData.array());
            byte[] rootCreateResp = sendRawCreate(in, out, msgId++, treeId, sessionId, "", 1 /* FILE_OPEN */, 0x01, aaplCtx);
            assertEquals(0, readLeInt(rootCreateResp, 8), "Root AAPL CREATE status");
            int rCtxOff = readLeInt(rootCreateResp, 64 + 80);
            int rCtxLen = readLeInt(rootCreateResp, 64 + 84);
            assertTrue(rCtxOff >= 152 && rCtxLen >= 40, "Expected AAPL Create Context response");
            String ctxTag = new String(rootCreateResp, rCtxOff + 16, 4, StandardCharsets.US_ASCII);
            assertEquals("AAPL", ctxTag);
            int dOff = readLeShort(rootCreateResp, rCtxOff + 10) & 0xffff;
            long volCaps = readLeLong(rootCreateResp, rCtxOff + dOff + 24);
            assertTrue((volCaps & 0x40L) != 0, "AAPL VolumeCaps must advertise kAAPL_SUPPORTS_FULL_SYNC (0x40)");
            closeRawHandle(in, out, msgId++, treeId, sessionId, rootCreateResp);

            // 6. Exclusive Time Machine lock contention (FILE_CREATE = 2 -> S3 If-None-Match: *)
            byte[] lock1 = sendRawCreate(in, out, msgId++, treeId, sessionId,
                    "aapl-probe.lock", 2 /* FILE_CREATE */, 0x40, new byte[0]);
            assertEquals(0, readLeInt(lock1, 8), "First exclusive lock open must succeed");
            byte[] lock2 = sendRawCreate(in, out, msgId++, treeId, sessionId,
                    "aapl-probe.lock", 2 /* FILE_CREATE */, 0x40, new byte[0]);
            assertEquals(0xC0000035, readLeInt(lock2, 8),
                    "Concurrent Mac Time Machine lock FILE_CREATE must fail with STATUS_OBJECT_NAME_COLLISION");
            // Delete probe lock on close via SET_INFO FileDispositionInformation (13)
            ByteBuffer disp = ByteBuffer.allocate(33).order(ByteOrder.LITTLE_ENDIAN);
            disp.putShort((short) 33);
            disp.put((byte) 0x01);
            disp.put((byte) 13);
            disp.putInt(1);
            disp.putShort((short) (64 + 32));
            disp.putShort((short) 0);
            disp.putInt(0);
            disp.putLong(readLeLong(lock1, 64 + 64));
            disp.putLong(readLeLong(lock1, 64 + 72));
            disp.put((byte) 1);
            assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0011, msgId++, treeId, sessionId, disp.array()), 8));
            closeRawHandle(in, out, msgId++, treeId, sessionId, lock1);
        }
    }

    private void atomicOverwriteRenameAndWriteFinderInfoOverSmb3(
            String shareBucket, String tempSrcPath, String targetPlistPath, String streamPath, byte[] payload)
            throws Exception {
        try (Socket sock = new Socket("127.0.0.1", timeMachineSmbPort)) {
            sock.setSoTimeout(10_000);
            DataInputStream in = new DataInputStream(sock.getInputStream());
            DataOutputStream out = new DataOutputStream(sock.getOutputStream());
            long msgId = 0;

            ByteBuffer negBody = ByteBuffer.allocate(38).order(ByteOrder.LITTLE_ENDIAN);
            negBody.putShort((short) 36).putShort((short) 1).putShort((short) 1).putShort((short) 0)
                    .putInt(0x04).put(new byte[16]).putLong(0L).putShort((short) 0x0302);
            sendRawSmb2(in, out, 0x0000, msgId++, 0, 0L, negBody.array());

            byte[] type1 = buildMinimalNtlmType1();
            ByteBuffer ss1 = ByteBuffer.allocate(24 + type1.length).order(ByteOrder.LITTLE_ENDIAN);
            ss1.putShort((short) 25).put((byte) 0).put((byte) 1).putInt(0).putInt(0)
                    .putShort((short) 88).putShort((short) type1.length).putLong(0L).put(type1);
            byte[] ss1Resp = sendRawSmb2(in, out, 0x0001, msgId++, 0, 0L, ss1.array());
            long sessionId = readLeLong(ss1Resp, 40);
            byte[] chal = extractChallengeFromSessionSetupResp(ss1Resp);

            byte[] type3 = buildMinimalNtlmType3(ACCESS_KEY, SECRET_KEY, "MAGRATHEA", chal);
            ByteBuffer ss2 = ByteBuffer.allocate(24 + type3.length).order(ByteOrder.LITTLE_ENDIAN);
            ss2.putShort((short) 25).put((byte) 0).put((byte) 1).putInt(0).putInt(0)
                    .putShort((short) 88).putShort((short) type3.length).putLong(0L).put(type3);
            assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0001, msgId++, 0, sessionId, ss2.array()), 8));

            byte[] unc = ("\\\\127.0.0.1\\" + shareBucket).getBytes(StandardCharsets.UTF_16LE);
            ByteBuffer tc = ByteBuffer.allocate(8 + unc.length).order(ByteOrder.LITTLE_ENDIAN);
            tc.putShort((short) 9).putShort((short) 0).putShort((short) 72).putShort((short) unc.length).put(unc);
            byte[] tcResp = sendRawSmb2(in, out, 0x0003, msgId++, 0, sessionId, tc.array());
            int treeId = readLeInt(tcResp, 36);

            // 1. Open tempSrcPath and atomically overwrite targetPlistPath with ReplaceIfExists = 1 (macOS smbfs behavior)
            byte[] srcOpen = sendRawCreate(in, out, msgId++, treeId, sessionId,
                    tempSrcPath, 1 /* FILE_OPEN */, 0x40, new byte[0]);
            assertEquals(0, readLeInt(srcOpen, 8));
            byte[] dstUtf16 = targetPlistPath.getBytes(StandardCharsets.UTF_16LE);
            ByteBuffer ren = ByteBuffer.allocate(32 + 20 + dstUtf16.length).order(ByteOrder.LITTLE_ENDIAN);
            ren.putShort((short) 33)
                    .put((byte) 0x01) // SMB2_0_INFO_FILE
                    .put((byte) 10)   // FileRenameInformation
                    .putInt(20 + dstUtf16.length)
                    .putShort((short) (64 + 32))
                    .putShort((short) 0)
                    .putInt(0)
                    .putLong(readLeLong(srcOpen, 64 + 64))
                    .putLong(readLeLong(srcOpen, 64 + 72))
                    .put((byte) 1)    // ReplaceIfExists = TRUE
                    .put(new byte[7])
                    .putLong(0L)
                    .putInt(dstUtf16.length)
                    .put(dstUtf16);
            assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0011, msgId++, treeId, sessionId, ren.array()), 8),
                    "SMB3 FileRenameInformation ReplaceIfExists=1 must atomically overwrite Info.plist");
            closeRawHandle(in, out, msgId++, treeId, sessionId, srcOpen);

            // 2. Open FinderInfo stream on Info.plist, write 32-byte FinderInfo, and FLUSH (F_FULLFSYNC)
            byte[] cr = sendRawCreate(in, out, msgId++, treeId, sessionId,
                    streamPath, 5 /* FILE_OVERWRITE_IF */, 0x40, new byte[0]);
            assertEquals(0, readLeInt(cr, 8));
            long fidP = readLeLong(cr, 64 + 64);
            long fidV = readLeLong(cr, 64 + 72);

            // SMB2_WRITE
            ByteBuffer wr = ByteBuffer.allocate(48 + payload.length).order(ByteOrder.LITTLE_ENDIAN);
            wr.putShort((short) 49).putShort((short) (64 + 48)).putInt(payload.length).putLong(0L)
                    .putLong(fidP).putLong(fidV).putInt(0).putInt(0).putShort((short) 0).putShort((short) 0).putInt(0)
                    .put(payload);
            assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0009, msgId++, treeId, sessionId, wr.array()), 8));

            // SMB2_FLUSH (Apple F_FULLFSYNC)
            ByteBuffer fl = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
            fl.putShort((short) 24).putShort((short) 0).putInt(0).putLong(fidP).putLong(fidV);
            assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0007, msgId++, treeId, sessionId, fl.array()), 8));

            closeRawHandle(in, out, msgId, treeId, sessionId, cr);
        }
    }

    private byte[] readStreamOverSmb3(String shareBucket, String streamPath, int length) throws Exception {
        try (Socket sock = new Socket("127.0.0.1", timeMachineSmbPort)) {
            sock.setSoTimeout(10_000);
            DataInputStream in = new DataInputStream(sock.getInputStream());
            DataOutputStream out = new DataOutputStream(sock.getOutputStream());
            long msgId = 0;

            ByteBuffer negBody = ByteBuffer.allocate(38).order(ByteOrder.LITTLE_ENDIAN);
            negBody.putShort((short) 36).putShort((short) 1).putShort((short) 1).putShort((short) 0)
                    .putInt(0x04).put(new byte[16]).putLong(0L).putShort((short) 0x0302);
            sendRawSmb2(in, out, 0x0000, msgId++, 0, 0L, negBody.array());

            byte[] type1 = buildMinimalNtlmType1();
            ByteBuffer ss1 = ByteBuffer.allocate(24 + type1.length).order(ByteOrder.LITTLE_ENDIAN);
            ss1.putShort((short) 25).put((byte) 0).put((byte) 1).putInt(0).putInt(0)
                    .putShort((short) 88).putShort((short) type1.length).putLong(0L).put(type1);
            byte[] ss1Resp = sendRawSmb2(in, out, 0x0001, msgId++, 0, 0L, ss1.array());
            long sessionId = readLeLong(ss1Resp, 40);
            byte[] chal = extractChallengeFromSessionSetupResp(ss1Resp);

            byte[] type3 = buildMinimalNtlmType3(ACCESS_KEY, SECRET_KEY, "MAGRATHEA", chal);
            ByteBuffer ss2 = ByteBuffer.allocate(24 + type3.length).order(ByteOrder.LITTLE_ENDIAN);
            ss2.putShort((short) 25).put((byte) 0).put((byte) 1).putInt(0).putInt(0)
                    .putShort((short) 88).putShort((short) type3.length).putLong(0L).put(type3);
            assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0001, msgId++, 0, sessionId, ss2.array()), 8));

            byte[] unc = ("\\\\127.0.0.1\\" + shareBucket).getBytes(StandardCharsets.UTF_16LE);
            ByteBuffer tc = ByteBuffer.allocate(8 + unc.length).order(ByteOrder.LITTLE_ENDIAN);
            tc.putShort((short) 9).putShort((short) 0).putShort((short) 72).putShort((short) unc.length).put(unc);
            byte[] tcResp = sendRawSmb2(in, out, 0x0003, msgId++, 0, sessionId, tc.array());
            int treeId = readLeInt(tcResp, 36);

            byte[] cr = sendRawCreate(in, out, msgId++, treeId, sessionId,
                    streamPath, 1 /* FILE_OPEN */, 0x40, new byte[0]);
            assertEquals(0, readLeInt(cr, 8), "Expected stream FILE_OPEN success on restore");
            long fidP = readLeLong(cr, 64 + 64);
            long fidV = readLeLong(cr, 64 + 72);

            ByteBuffer rd = ByteBuffer.allocate(49).order(ByteOrder.LITTLE_ENDIAN);
            rd.putShort((short) 49).put((byte) 0).put((byte) 0).putInt(length).putLong(0L)
                    .putLong(fidP).putLong(fidV).putInt(1).putInt(0).putInt(0).putShort((short) 0).putShort((short) 0).put((byte) 0);
            byte[] rdResp = sendRawSmb2(in, out, 0x0008, msgId++, treeId, sessionId, rd.array());
            assertEquals(0, readLeInt(rdResp, 8), "Expected stream SMB2_READ success on restore");
            int dataOff = rdResp[64 + 2] & 0xff;
            int dataLen = readLeInt(rdResp, 64 + 4);
            byte[] data = Arrays.copyOfRange(rdResp, dataOff, dataOff + dataLen);

            closeRawHandle(in, out, msgId, treeId, sessionId, cr);
            return data;
        }
    }

    private static byte[] sendRawCreate(
            DataInputStream in, DataOutputStream out, long msgId, int treeId, long sessionId,
            String path, int disposition, int options, byte[] createCtx) throws IOException {
        byte[] nameUtf16 = path.getBytes(StandardCharsets.UTF_16LE);
        int nameOff = 64 + 56;
        int afterName = nameOff + Math.max(2, nameUtf16.length);
        int ctxPad = (8 - (afterName & 7)) & 7;
        int ctxOff = createCtx.length > 0 ? (afterName + ctxPad) : 0;
        int bodyLen = (createCtx.length > 0 ? (ctxOff - 64 + createCtx.length) : (afterName - 64));
        ByteBuffer body = ByteBuffer.allocate(bodyLen).order(ByteOrder.LITTLE_ENDIAN);
        body.putShort((short) 57);
        body.put((byte) 0);
        body.put((byte) 0);
        body.putInt(2);
        body.putLong(0L);
        body.putLong(0L);
        body.putInt(0x001F01FF);
        body.putInt(0x80);
        body.putInt(0x07);
        body.putInt(disposition);
        body.putInt(options);
        body.putShort((short) nameOff);
        body.putShort((short) nameUtf16.length);
        body.putInt(ctxOff);
        body.putInt(createCtx.length);
        body.put(nameUtf16);
        if (createCtx.length > 0) {
            body.position(ctxOff - 64);
            body.put(createCtx);
        }
        return sendRawSmb2(in, out, 0x0005, msgId, treeId, sessionId, body.array());
    }

    private static void closeRawHandle(
            DataInputStream in, DataOutputStream out, long msgId, int treeId, long sessionId, byte[] createResp)
            throws IOException {
        ByteBuffer cl = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
        cl.putShort((short) 24).putShort((short) 0).putInt(0)
                .putLong(readLeLong(createResp, 64 + 64))
                .putLong(readLeLong(createResp, 64 + 72));
        assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0006, msgId, treeId, sessionId, cl.array()), 8));
    }

    // ── Scenario 8: Live UDP mDNS Discovery + SMB3 Durable Handle v2 (DH2Q/DH2C) + Samba <-> Native TM Migration ──

    @When("an initial {string} backup is written over Samba VFS gRPC into share bucket {string} and discovered on the wire via live UDP mDNS {string}")
    public void writeInitialSparsebundleViaSambaAndDiscoverViaLiveUdpMdns(
            String bundleName, String shareBucket, String serviceType) throws Exception {
        this.tmBucket = shareBucket;
        assertEquals(200, signedS3Request("PUT", "/" + shareBucket, "", new byte[0], Map.of()).statusCode());

        hybridInfoPlist = ("<plist><dict><key>CFBundleInfoDictionaryVersion</key><string>6.0</string>"
                + "<key>band-size</key><integer>6291456</integer></dict></plist>").getBytes(StandardCharsets.UTF_8);
        hybridSambaBand0 = computeExpectedSlice(6 * 1024 * 1024, 800, 1);

        // 1. Seed MacStudioMigrate.sparsebundle over Samba VFS gRPC WriteObjectStream (simulating existing Samba TM backup)
        streamViaGrpcToBucket(shareBucket, "PLAIN", bundleName + "/Info.plist", hybridInfoPlist);
        streamViaGrpcToBucket(shareBucket, "PLAIN", bundleName + "/token",
                "HYBRID-SAMBA-TO-NATIVE-TM-2026".getBytes(StandardCharsets.UTF_8));
        streamViaGrpcToBucket(shareBucket, "PLAIN", bundleName + "/bands/0", hybridSambaBand0);

        // 2. Discover shareBucket & SMB port over live UDP mDNS wire packet!
        TimeMachineSmbServer tmServer = activeContext.getBean(TimeMachineSmbServer.class);
        assertTrue(tmServer.isMdnsRunning(), "Expected live UDP mDNS responder to be active");
        int mdnsUdpPort = tmServer.mdnsListeningPort();

        byte[] dnsQuery = buildWireDnsPtrQuery(0x4242, serviceType);
        byte[] dnsReply;
        try (java.net.DatagramSocket udp = new java.net.DatagramSocket()) {
            udp.setSoTimeout(5_000);
            java.net.InetAddress lo = java.net.InetAddress.getByName("127.0.0.1");
            udp.send(new java.net.DatagramPacket(dnsQuery, dnsQuery.length, lo, mdnsUdpPort));
            byte[] buf = new byte[2048];
            java.net.DatagramPacket pkt = new java.net.DatagramPacket(buf, buf.length);
            udp.receive(pkt);
            dnsReply = Arrays.copyOf(pkt.getData(), pkt.getLength());
        }

        String rawText = new String(dnsReply, StandardCharsets.ISO_8859_1);
        assertTrue(rawText.contains("adVN=" + shareBucket) && rawText.contains("adVF=0x82"),
                "Live UDP mDNS response must advertise adVN=" + shareBucket + " with adVF=0x82");
        this.mdnsDiscoveredSmbPort = extractSrvPortFromMdnsWireReply(dnsReply);
        assertEquals(timeMachineSmbPort, mdnsDiscoveredSmbPort,
                "UDP mDNS SRV record must advertise the live TimeMachineSmbServer TCP port");
    }

    @When("a Time Machine SMB3 client opens {string} with Durable Handle v2 {string}, drops its TCP socket mid-band after 3 MiB, rejects a mismatched CreateGuid reconnect, reconnects via {string} to write the remaining 3 MiB, and commits via F_FULLFSYNC")
    public void executeDurableHandleV2MidBandDisconnectAndReconnect(
            String bandRelativePath, String dh2qTag, String dh2cTag) throws Exception {
        int fullBandBytes = 6 * 1024 * 1024;
        int halfBytes = 3 * 1024 * 1024;
        hybridResumedBand1 = computeExpectedSlice(fullBandBytes, 801, 2);

        byte[] createGuid16 = new byte[16];
        for (int i = 0; i < 16; i++) {
            createGuid16[i] = (byte) (0xA0 + i);
        }
        String smbPath = bandRelativePath.replace('/', '\\');
        long persistentFileId;
        long initialVolatileFileId;

        // Session 1: Open with DH2Q, write first 3 MiB in 1 MiB chunks, then DROP TCP socket without CLOSE!
        try (Socket sock1 = new Socket("127.0.0.1", mdnsDiscoveredSmbPort)) {
            sock1.setSoTimeout(10_000);
            DataInputStream in1 = new DataInputStream(sock1.getInputStream());
            DataOutputStream out1 = new DataOutputStream(sock1.getOutputStream());
            long msgId = 0;

            SmbSessionIds s1 = negotiateAuthenticateAndConnectTree(in1, out1, tmBucket);
            msgId = s1.nextMsgId;

            ByteBuffer dh2qPayload = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN);
            dh2qPayload.putInt(60_000); // Timeout = 60s
            dh2qPayload.putInt(0);      // Flags
            dh2qPayload.putLong(0L);    // Reserved
            dh2qPayload.put(createGuid16);
            byte[] dh2qCtx = buildSingleCreateContext(dh2qTag, dh2qPayload.array());

            byte[] crResp = sendRawCreate(
                    in1, out1, msgId++, s1.treeId, s1.sessionId, smbPath, 5 /* FILE_OVERWRITE_IF */, 0x40, dh2qCtx);
            assertEquals(0, readLeInt(crResp, 8), "SMB2_CREATE with DH2Q must succeed");
            int rCtxOff = readLeInt(crResp, 64 + 80);
            int rCtxLen = readLeInt(crResp, 64 + 84);
            assertTrue(rCtxOff >= 152 && rCtxLen >= 24, "Expected DH2Q response create context");
            assertEquals("DH2Q", new String(crResp, rCtxOff + 16, 4, StandardCharsets.US_ASCII));

            persistentFileId = readLeLong(crResp, 64 + 64);
            initialVolatileFileId = readLeLong(crResp, 64 + 72);

            int chunk = 1024 * 1024;
            for (int off = 0; off < halfBytes; off += chunk) {
                byte[] slice = Arrays.copyOfRange(hybridResumedBand1, off, off + chunk);
                ByteBuffer wr = ByteBuffer.allocate(48 + slice.length).order(ByteOrder.LITTLE_ENDIAN);
                wr.putShort((short) 49).putShort((short) (64 + 48)).putInt(slice.length).putLong(off)
                        .putLong(persistentFileId).putLong(initialVolatileFileId)
                        .putInt(0).putInt(0).putShort((short) 0).putShort((short) 0).putInt(0)
                        .put(slice);
                assertEquals(0, readLeInt(sendRawSmb2(in1, out1, 0x0009, msgId++, s1.treeId, s1.sessionId, wr.array()), 8));
            }
            // Abruptly close sock1 without SMB2_FLUSH or SMB2_CLOSE (simulates Wi-Fi drop mid-band)!
        }

        // Wait briefly for server channel inactive handler to detach the durable handle
        Thread.sleep(150);

        // Session 2: Verify wrong CreateGuid DH2C fails closed WITHOUT destroying the detached durable handle,
        // then reconnect with valid CreateGuid DH2C, write remaining 3 MiB, FLUSH (F_FULLFSYNC), and CLOSE!
        try (Socket sock2 = new Socket("127.0.0.1", mdnsDiscoveredSmbPort)) {
            sock2.setSoTimeout(10_000);
            DataInputStream in2 = new DataInputStream(sock2.getInputStream());
            DataOutputStream out2 = new DataOutputStream(sock2.getOutputStream());

            SmbSessionIds s2 = negotiateAuthenticateAndConnectTree(in2, out2, tmBucket);
            long msgId = s2.nextMsgId;

            byte[] wrongGuid = Arrays.copyOf(createGuid16, 16);
            wrongGuid[0] ^= 0x55;
            ByteBuffer badDh2c = ByteBuffer.allocate(36).order(ByteOrder.LITTLE_ENDIAN);
            badDh2c.putLong(persistentFileId).putLong(initialVolatileFileId).put(wrongGuid).putInt(0);
            byte[] badResp = sendRawCreate(in2, out2, msgId++, s2.treeId, s2.sessionId,
                    smbPath, 1 /* FILE_OPEN */, 0x40, buildSingleCreateContext(dh2cTag, badDh2c.array()));
            assertEquals(0xC0000034, readLeInt(badResp, 8),
                    "Mismatched CreateGuid DH2C reconnect must fail closed with STATUS_OBJECT_NAME_NOT_FOUND");

            // Legitimate DH2C reconnect with exact CreateGuid
            ByteBuffer goodDh2c = ByteBuffer.allocate(36).order(ByteOrder.LITTLE_ENDIAN);
            goodDh2c.putLong(persistentFileId).putLong(initialVolatileFileId).put(createGuid16).putInt(0);
            byte[] reconnResp = sendRawCreate(in2, out2, msgId++, s2.treeId, s2.sessionId,
                    smbPath, 1 /* FILE_OPEN */, 0x40, buildSingleCreateContext(dh2cTag, goodDh2c.array()));
            assertEquals(0, readLeInt(reconnResp, 8), "Valid DH2C Durable Handle v2 reconnect must succeed");
            assertEquals(halfBytes, readLeLong(reconnResp, 64 + 48),
                    "Reconnected durable handle must retain the exact 3 MiB staged EndOfFile");

            long resumedPid = readLeLong(reconnResp, 64 + 64);
            long resumedVid = readLeLong(reconnResp, 64 + 72);

            int chunk = 1024 * 1024;
            for (int off = halfBytes; off < fullBandBytes; off += chunk) {
                byte[] slice = Arrays.copyOfRange(hybridResumedBand1, off, off + chunk);
                ByteBuffer wr = ByteBuffer.allocate(48 + slice.length).order(ByteOrder.LITTLE_ENDIAN);
                wr.putShort((short) 49).putShort((short) (64 + 48)).putInt(slice.length).putLong(off)
                        .putLong(resumedPid).putLong(resumedVid)
                        .putInt(0).putInt(0).putShort((short) 0).putShort((short) 0).putInt(0)
                        .put(slice);
                assertEquals(0, readLeInt(sendRawSmb2(in2, out2, 0x0009, msgId++, s2.treeId, s2.sessionId, wr.array()), 8));
            }

            // Apple Time Machine F_FULLFSYNC (SMB2_FLUSH) commits the 6 MiB band via auto-multipart to S3
            ByteBuffer fl = ByteBuffer.allocate(24).order(ByteOrder.LITTLE_ENDIAN);
            fl.putShort((short) 24).putShort((short) 0).putInt(0).putLong(resumedPid).putLong(resumedVid);
            assertEquals(0, readLeInt(sendRawSmb2(in2, out2, 0x0007, msgId++, s2.treeId, s2.sessionId, fl.array()), 8));

            closeRawHandle(in2, out2, msgId, s2.treeId, s2.sessionId, reconnResp);
        }
    }

    @Then("a fresh {string} SMB3 client connected to the mDNS-discovered port restores the complete {string} bit-for-bit across both the Samba-written and DH2C-resumed 6 MiB multipart bands")
    public void verifyPostRestartMdnsAndHybridRestore(String smbclientBin, String bundleName) throws Exception {
        // After server restart step, re-discover the new ephemeral SMB port via live UDP mDNS!
        TimeMachineSmbServer tmServer = activeContext.getBean(TimeMachineSmbServer.class);
        int postRestartMdnsPort = tmServer.mdnsListeningPort();
        byte[] dnsQuery = buildWireDnsPtrQuery(0x5151, "_smb._tcp.local.");
        int postRestartDiscoveredSmbPort;
        try (java.net.DatagramSocket udp = new java.net.DatagramSocket()) {
            udp.setSoTimeout(5_000);
            java.net.InetAddress lo = java.net.InetAddress.getByName("127.0.0.1");
            udp.send(new java.net.DatagramPacket(dnsQuery, dnsQuery.length, lo, postRestartMdnsPort));
            byte[] buf = new byte[2048];
            java.net.DatagramPacket pkt = new java.net.DatagramPacket(buf, buf.length);
            udp.receive(pkt);
            postRestartDiscoveredSmbPort = extractSrvPortFromMdnsWireReply(Arrays.copyOf(pkt.getData(), pkt.getLength()));
        }
        assertEquals(timeMachineSmbPort, postRestartDiscoveredSmbPort);

        Path restoreDir = Files.createTempDirectory("magrathea-hybrid-tm-restore-");
        try {
            Files.createDirectories(restoreDir.resolve(bundleName).resolve("bands"));
            Path rPlist = restoreDir.resolve(bundleName).resolve("Info.plist");
            Path rToken = restoreDir.resolve(bundleName).resolve("token");
            Path rBand0 = restoreDir.resolve(bundleName).resolve("bands/0");
            Path rBand1 = restoreDir.resolve(bundleName).resolve("bands/1");

            String cmds = String.join("; ",
                    "get " + bundleName + "\\Info.plist " + rPlist,
                    "get " + bundleName + "\\token " + rToken,
                    "get " + bundleName + "\\bands\\0 " + rBand0,
                    "get " + bundleName + "\\bands\\1 " + rBand1);

            runCheckedProcess(restoreDir, List.of(
                    smbclientBin,
                    "//127.0.0.1/" + tmBucket,
                    "-p", Integer.toString(postRestartDiscoveredSmbPort),
                    "-U", ACCESS_KEY + "%" + SECRET_KEY,
                    "-m", "SMB3",
                    "--option=client min protocol=SMB3",
                    "-c", cmds));

            assertArrayEquals(hybridInfoPlist, Files.readAllBytes(rPlist));
            assertEquals("HYBRID-SAMBA-TO-NATIVE-TM-2026", Files.readString(rToken));
            assertArrayEquals(hybridSambaBand0, Files.readAllBytes(rBand0),
                    "Samba-written 6 MiB band 0 restored over Native Time Machine SMB3 must match bit-for-bit");
            assertArrayEquals(hybridResumedBand1, Files.readAllBytes(rBand1),
                    "DH2C-resumed 6 MiB band 1 restored after server restart must match bit-for-bit");

            // Also confirm S3 HEAD sees "-2" composite Multipart ETags on both 6 MiB bands!
            HttpResponse<byte[]> h0 = signedS3Request("HEAD", "/" + tmBucket + "/" + bundleName + "/bands/0", "", new byte[0], Map.of());
            HttpResponse<byte[]> h1 = signedS3Request("HEAD", "/" + tmBucket + "/" + bundleName + "/bands/1", "", new byte[0], Map.of());
            assertEquals(200, h0.statusCode());
            assertEquals(200, h1.statusCode());
            assertTrue(h0.headers().firstValue("etag").orElse("").endsWith("-2\""));
            assertTrue(h1.headers().firstValue("etag").orElse("").endsWith("-2\""));
        } finally {
            deleteRecursively(restoreDir);
        }
    }

    private record SmbSessionIds(long sessionId, int treeId, long nextMsgId) {}

    private SmbSessionIds negotiateAuthenticateAndConnectTree(
            DataInputStream in, DataOutputStream out, String shareBucket) throws Exception {
        long msgId = 0;
        ByteBuffer negBody = ByteBuffer.allocate(38).order(ByteOrder.LITTLE_ENDIAN);
        negBody.putShort((short) 36).putShort((short) 1).putShort((short) 1).putShort((short) 0)
                .putInt(0x04).put(new byte[16]).putLong(0L).putShort((short) 0x0302);
        assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0000, msgId++, 0, 0L, negBody.array()), 8));

        byte[] type1 = buildMinimalNtlmType1();
        ByteBuffer ss1 = ByteBuffer.allocate(24 + type1.length).order(ByteOrder.LITTLE_ENDIAN);
        ss1.putShort((short) 25).put((byte) 0).put((byte) 1).putInt(0).putInt(0)
                .putShort((short) 88).putShort((short) type1.length).putLong(0L).put(type1);
        byte[] ss1Resp = sendRawSmb2(in, out, 0x0001, msgId++, 0, 0L, ss1.array());
        long sessionId = readLeLong(ss1Resp, 40);
        byte[] chal = extractChallengeFromSessionSetupResp(ss1Resp);

        byte[] type3 = buildMinimalNtlmType3(ACCESS_KEY, SECRET_KEY, "MAGRATHEA", chal);
        ByteBuffer ss2 = ByteBuffer.allocate(24 + type3.length).order(ByteOrder.LITTLE_ENDIAN);
        ss2.putShort((short) 25).put((byte) 0).put((byte) 1).putInt(0).putInt(0)
                .putShort((short) 88).putShort((short) type3.length).putLong(0L).put(type3);
        assertEquals(0, readLeInt(sendRawSmb2(in, out, 0x0001, msgId++, 0, sessionId, ss2.array()), 8));

        byte[] unc = ("\\\\127.0.0.1\\" + shareBucket).getBytes(StandardCharsets.UTF_16LE);
        ByteBuffer tc = ByteBuffer.allocate(8 + unc.length).order(ByteOrder.LITTLE_ENDIAN);
        tc.putShort((short) 9).putShort((short) 0).putShort((short) 72).putShort((short) unc.length).put(unc);
        byte[] tcResp = sendRawSmb2(in, out, 0x0003, msgId++, 0, sessionId, tc.array());
        assertEquals(0, readLeInt(tcResp, 8));
        return new SmbSessionIds(sessionId, readLeInt(tcResp, 36), msgId);
    }

    private void streamViaGrpcToBucket(String bucket, String storageClass, String key, byte[] payload) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Throwable> err = new AtomicReference<>();
        StreamObserver<WriteObjectStreamChunk> reqObs = asyncStub.writeObjectStream(new StreamObserver<>() {
            @Override
            public void onNext(WriteObjectResponse value) {}

            @Override
            public void onError(Throwable t) {
                err.set(t);
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        });
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        reqObs.onNext(WriteObjectStreamChunk.newBuilder()
                .setHeader(WriteObjectStreamHeader.newBuilder()
                        .setDelegation(env)
                        .setBucket(bucket)
                        .setKey(key)
                        .setDeclaredLength(payload.length)
                        .setStorageClass(storageClass)
                        .build())
                .build());
        int step = 64 * 1024;
        for (int pos = 0; pos < payload.length; pos += step) {
            int len = Math.min(step, payload.length - pos);
            reqObs.onNext(WriteObjectStreamChunk.newBuilder()
                    .setChunkData(ByteString.copyFrom(payload, pos, len))
                    .build());
        }
        reqObs.onCompleted();
        assertTrue(latch.await(15, TimeUnit.SECONDS));
        assertNull(err.get(), () -> "WriteObjectStream failed: " + err.get());
    }

    private static byte[] buildWireDnsPtrQuery(int txId, String fqdn) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(96);
        ByteBuffer hdr = ByteBuffer.allocate(12);
        hdr.putShort((short) txId).putShort((short) 0).putShort((short) 1)
                .putShort((short) 0).putShort((short) 0).putShort((short) 0);
        out.writeBytes(hdr.array());
        String clean = fqdn.endsWith(".") ? fqdn.substring(0, fqdn.length() - 1) : fqdn;
        for (String label : clean.split("\\.")) {
            byte[] b = label.getBytes(StandardCharsets.UTF_8);
            out.write(b.length);
            out.writeBytes(b);
        }
        out.write(0);
        ByteBuffer tail = ByteBuffer.allocate(4);
        tail.putShort((short) 12); // PTR
        tail.putShort((short) 1);  // IN
        out.writeBytes(tail.array());
        return out.toByteArray();
    }

    private static int extractSrvPortFromMdnsWireReply(byte[] pkt) {
        ByteBuffer b = ByteBuffer.wrap(pkt);
        int qd = b.getShort(4) & 0xffff;
        int an = b.getShort(6) & 0xffff;
        int ns = b.getShort(8) & 0xffff;
        int ar = b.getShort(10) & 0xffff;
        int pos = 12;
        for (int i = 0; i < qd; i++) {
            pos = skipDnsName(pkt, pos) + 4;
        }
        int total = an + ns + ar;
        for (int i = 0; i < total && pos < pkt.length; i++) {
            pos = skipDnsName(pkt, pos);
            int type = ByteBuffer.wrap(pkt, pos, 2).getShort() & 0xffff;
            int rdLen = ByteBuffer.wrap(pkt, pos + 8, 2).getShort() & 0xffff;
            if (type == 33 /* SRV */ && rdLen >= 6) {
                return ByteBuffer.wrap(pkt, pos + 10 + 4, 2).getShort() & 0xffff;
            }
            pos += 10 + rdLen;
        }
        throw new AssertionError("No SRV record found in UDP mDNS response");
    }

    private static int skipDnsName(byte[] pkt, int pos) {
        while (pos < pkt.length) {
            int len = pkt[pos] & 0xff;
            if (len == 0) {
                return pos + 1;
            }
            if ((len & 0xC0) == 0xC0) {
                return pos + 2;
            }
            pos += 1 + len;
        }
        return pos;
    }

    private static byte[] buildSingleCreateContext(String tag4, byte[] data) {
        byte[] name = tag4.getBytes(StandardCharsets.US_ASCII);
        int dataOff = 24;
        ByteBuffer b = ByteBuffer.allocate(dataOff + data.length).order(ByteOrder.LITTLE_ENDIAN);
        b.putInt(0);
        b.putShort((short) 16);
        b.putShort((short) name.length);
        b.putShort((short) 0);
        b.putShort((short) dataOff);
        b.putInt(data.length);
        b.put(name);
        b.position(dataOff);
        b.put(data);
        return b.array();
    }

    private static byte[] sendRawSmb2(
            DataInputStream in, DataOutputStream out, int cmd, long msgId, int treeId, long sessionId, byte[] body)
            throws IOException {
        int pduLen = 64 + body.length;
        ByteBuffer frame = ByteBuffer.allocate(4 + pduLen);
        frame.put((byte) 0);
        frame.put((byte) ((pduLen >>> 16) & 0xff));
        frame.put((byte) ((pduLen >>> 8) & 0xff));
        frame.put((byte) (pduLen & 0xff));
        ByteBuffer hdr = ByteBuffer.allocate(64).order(ByteOrder.LITTLE_ENDIAN);
        hdr.put(new byte[]{(byte) 0xFE, 'S', 'M', 'B'});
        hdr.putShort((short) 64).putShort((short) 1).putInt(0).putShort((short) cmd).putShort((short) 32)
                .putInt(0).putInt(0).putLong(msgId).putInt(0).putInt(treeId).putLong(sessionId);
        frame.put(hdr.array());
        frame.put(body);
        out.write(frame.array());
        out.flush();

        int hdr4 = in.readInt();
        int respLen = hdr4 & 0x00FFFFFF;
        byte[] resp = new byte[respLen];
        in.readFully(resp);
        return resp;
    }

    private static byte[] buildMinimalNtlmType1() {
        ByteBuffer b = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN);
        b.put("NTLMSSP\0".getBytes(StandardCharsets.US_ASCII));
        b.putInt(1);
        b.putInt(0x20088205);
        return b.array();
    }

    private static byte[] extractChallengeFromSessionSetupResp(byte[] resp) {
        byte[] sig = "NTLMSSP\0".getBytes(StandardCharsets.US_ASCII);
        for (int i = 64; i <= resp.length - 32; i++) {
            boolean match = true;
            for (int j = 0; j < sig.length; j++) {
                if (resp[i + j] != sig[j]) {
                    match = false;
                    break;
                }
            }
            if (match) {
                return Arrays.copyOfRange(resp, i + 24, i + 32);
            }
        }
        throw new AssertionError("NTLMSSP Type 2 challenge not found");
    }

    private static byte[] buildMinimalNtlmType3(String user, String password, String domain, byte[] serverChal8)
            throws Exception {
        byte[] ntHash = testMd4(password.getBytes(StandardCharsets.UTF_16LE));
        Mac hmd5 = Mac.getInstance("HmacMD5");
        hmd5.init(new SecretKeySpec(ntHash, "HmacMD5"));
        byte[] respKeyNt = hmd5.doFinal((user.toUpperCase() + domain).getBytes(StandardCharsets.UTF_16LE));

        ByteBuffer blob = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN);
        blob.put((byte) 1).put((byte) 1).putShort((short) 0).putInt(0)
                .putLong((Instant.now().toEpochMilli() + 11644473600000L) * 10_000L)
                .putLong(0x1122334455667788L).putInt(0).putInt(0);
        byte[] blobBytes = blob.array();

        ByteArrayOutputStream cb = new ByteArrayOutputStream();
        cb.write(serverChal8);
        cb.write(blobBytes);
        hmd5.init(new SecretKeySpec(respKeyNt, "HmacMD5"));
        byte[] ntProof = hmd5.doFinal(cb.toByteArray());

        byte[] ntResp = new byte[16 + blobBytes.length];
        System.arraycopy(ntProof, 0, ntResp, 0, 16);
        System.arraycopy(blobBytes, 0, ntResp, 16, blobBytes.length);

        byte[] domBytes = domain.getBytes(StandardCharsets.UTF_16LE);
        byte[] usrBytes = user.getBytes(StandardCharsets.UTF_16LE);
        int domOff = 64;
        int usrOff = domOff + domBytes.length;
        int ntOff = usrOff + usrBytes.length;

        ByteBuffer t3 = ByteBuffer.allocate(ntOff + ntResp.length).order(ByteOrder.LITTLE_ENDIAN);
        t3.put("NTLMSSP\0".getBytes(StandardCharsets.US_ASCII));
        t3.putInt(3);
        t3.putShort((short) 0).putShort((short) 0).putInt(domOff); // LM
        t3.putShort((short) ntResp.length).putShort((short) ntResp.length).putInt(ntOff); // NT
        t3.putShort((short) domBytes.length).putShort((short) domBytes.length).putInt(domOff); // Domain
        t3.putShort((short) usrBytes.length).putShort((short) usrBytes.length).putInt(usrOff); // User
        t3.putShort((short) 0).putShort((short) 0).putInt(domOff); // Workstation
        t3.putShort((short) 0).putShort((short) 0).putInt(domOff); // EncRandomSessionKey
        t3.putInt(0x20088205); // Flags (UNICODE | NTLM | EXTENDED_SESSIONSECURITY)
        t3.put(domBytes).put(usrBytes).put(ntResp);
        return t3.array();
    }

    private static byte[] testMd4(byte[] input) {
        int bitLenLo = input.length << 3;
        int bitLenHi = input.length >>> 29;
        int padLen = ((56 - ((input.length + 1) & 63)) & 63) + 1;
        byte[] msg = new byte[input.length + padLen + 8];
        System.arraycopy(input, 0, msg, 0, input.length);
        msg[input.length] = (byte) 0x80;
        int lenOff = input.length + padLen;
        ByteBuffer.wrap(msg, lenOff, 8).order(ByteOrder.LITTLE_ENDIAN).putInt(bitLenLo).putInt(bitLenHi);
        int a = 0x67452301, b = 0xefcdab89, c = 0x98badcfe, d = 0x10325476;
        int[] x = new int[16];
        int[] r1s = {3, 7, 11, 19};
        int[] r2k = {0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15};
        int[] r2s = {3, 5, 9, 13};
        int[] r3k = {0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15};
        int[] r3s = {3, 9, 11, 15};
        for (int off = 0; off < msg.length; off += 64) {
            ByteBuffer bb = ByteBuffer.wrap(msg, off, 64).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < 16; i++) x[i] = bb.getInt();
            int aa = a, bb0 = b, cc = c, dd = d;
            for (int i = 0; i < 16; i++) {
                int t = Integer.rotateLeft(a + ((b & c) | (~b & d)) + x[i], r1s[i & 3]);
                a = d; d = c; c = b; b = t;
            }
            for (int i = 0; i < 16; i++) {
                int t = Integer.rotateLeft(a + ((b & c) | (b & d) | (c & d)) + x[r2k[i]] + 0x5A827999, r2s[i & 3]);
                a = d; d = c; c = b; b = t;
            }
            for (int i = 0; i < 16; i++) {
                int t = Integer.rotateLeft(a + (b ^ c ^ d) + x[r3k[i]] + 0x6ED9EBA1, r3s[i & 3]);
                a = d; d = c; c = b; b = t;
            }
            a += aa; b += bb0; c += cc; d += dd;
        }
        return ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN).putInt(a).putInt(b).putInt(c).putInt(d).array();
    }

    private static int readLeShort(byte[] b, int off) {
        return ByteBuffer.wrap(b, off, 2).order(ByteOrder.LITTLE_ENDIAN).getShort();
    }

    private static int readLeInt(byte[] b, int off) {
        return ByteBuffer.wrap(b, off, 4).order(ByteOrder.LITTLE_ENDIAN).getInt();
    }

    private static long readLeLong(byte[] b, int off) {
        return ByteBuffer.wrap(b, off, 8).order(ByteOrder.LITTLE_ENDIAN).getLong();
    }

    // ── Infrastructure & Helpers ──

    private void streamViaGrpc(String storageClass, String key, byte[] payload) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Throwable> err = new AtomicReference<>();
        AtomicReference<WriteObjectResponse> res = new AtomicReference<>();

        StreamObserver<WriteObjectStreamChunk> reqObs = asyncStub.writeObjectStream(new StreamObserver<>() {
            @Override
            public void onNext(WriteObjectResponse value) {
                res.set(value);
            }

            @Override
            public void onError(Throwable t) {
                err.set(t);
                latch.countDown();
            }

            @Override
            public void onCompleted() {
                latch.countDown();
            }
        });

        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        reqObs.onNext(WriteObjectStreamChunk.newBuilder()
                .setHeader(WriteObjectStreamHeader.newBuilder()
                        .setDelegation(env)
                        .setBucket("wave4-stream-bucket")
                        .setKey(key)
                        .setDeclaredLength(payload.length)
                        .setStorageClass(storageClass)
                        .build())
                .build());
        int chunkSize = 48 * 1024;
        for (int pos = 0; pos < payload.length; pos += chunkSize) {
            int end = Math.min(payload.length, pos + chunkSize);
            reqObs.onNext(WriteObjectStreamChunk.newBuilder()
                    .setChunkData(ByteString.copyFrom(payload, pos, end - pos))
                    .build());
        }
        reqObs.onCompleted();
        assertTrue(latch.await(15, TimeUnit.SECONDS), "WriteObjectStream timed out");
        if (err.get() != null) {
            fail("WriteObjectStream failed for " + storageClass, err.get());
        }
        assertEquals(payload.length, res.get().getBytesWritten());
    }

    private void initDirectories(boolean withParanoidV2) throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-wave4-root-");
        catalogRoot = Files.createTempDirectory("magrathea-wave4-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
                List.of("minio-standard.yaml", "plain-streaming.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        cryptKeyFile = tempRoot.resolve("crypt/paranoid.key");
        Files.createDirectories(cryptKeyFile.getParent());
        byte[] rawKey = new byte[32];
        for (int i = 0; i < 32; i++) {
            rawKey[i] = (byte) (0x31 + i);
        }
        Files.writeString(cryptKeyFile,
                "crypt.key.wave4-crypt-key.gen.1="
                        + Base64.getEncoder().encodeToString(rawKey) + "\n");
        if (withParanoidV2) {
            Files.writeString(policiesDir.resolve("paranoid-mode-v2.yaml"), """
                    policyId: "paranoid-mode-v2"
                    version: "2"
                    storageClassId: "PARANOID_MODE"
                    dedup:
                      enabled: true
                      scope: "GLOBAL"
                      chunkSizeBytes: 65536
                      algorithm: "SHA256"
                    compression:
                      enabled: true
                      algorithm: "ZSTD"
                      level: 3
                    encryption:
                      enabled: true
                      mode: "ML_KEM_1024_AES_256_GCM"
                      keyReference: "wave4-crypt-key"
                    replication:
                      factor: 1
                    erasureCoding:
                      enabled: true
                      dataBlocks: 4
                      parityBlocks: 2
                    """);
        }
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    }

    private void startServer() {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
                .profiles("storage-engine")
                .properties(
                        "server.port=0",
                        "admin.api.enabled=false",
                        "magrathea.object-store.backend=storage-engine",
                        "storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
                        "storage.engine.filesystem.node-count=" + configuredNodeCount,
                        "storage.engine.inline-max-bytes=" + configuredInlineMaxBytes,
                        "magrathea.object-store.auto-multipart.enabled=true",
                        "magrathea.object-store.auto-multipart.threshold-bytes=" + configuredAutoMultipartThresholdBytes,
                        "magrathea.object-store.auto-multipart.part-size-bytes=" + configuredAutoMultipartPartSizeBytes,
                        "storage.engine.crypt.key-file=" + cryptKeyFile.toAbsolutePath(),
                        "storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                        "storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                        "storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath(),
                        "storage.engine.maintenance.enabled=false",
                        "storage.health.enabled=false",
                        "s3.security.enabled=true",
                        "s3.security.region=" + REGION,
                        "s3.security.key-file=" + tempRoot.resolve("sec/master.key").toAbsolutePath(),
                        "s3.security.credentials[0].access-key=" + ACCESS_KEY,
                        "s3.security.credentials[0].secret-key=" + SECRET_KEY,
                        "s3.security.credentials[0].principal=" + PRINCIPAL_ALICE,
                        "s3.security.allow-rules[0].principal=" + PRINCIPAL_ALICE,
                        "s3.security.allow-rules[0].action=*",
                        "s3.security.allow-rules[0].bucket=*",
                        "webdav.api.enabled=true",
                        "webdav.api.basic-enabled=true",
                        "webdav.api.trust-forwarded-proto=true",
                        "samba.gateway.enabled=true",
                        "samba.gateway.bind-host=127.0.0.1",
                        "samba.gateway.port=0",
                        "samba.gateway.binary-socket-enabled=true",
                        "samba.gateway.binary-socket-port=0",
                        "samba.gateway.max-read-length-bytes=" + BAND_BYTES,
                        "samba.gateway.max-inbound-message-bytes=" + (BAND_BYTES + 1024 * 1024),
                        "samba.gateway.trusted-gateways." + GATEWAY_ID + "=" + GATEWAY_CRED,
                        "samba.gateway.subject-delegation-secrets." + PRINCIPAL_ALICE + "=" + ALICE_DELEGATION_SECRET,
                        "timemachine.api.enabled=true",
                        "timemachine.api.bind-host=127.0.0.1",
                        "timemachine.api.port=0",
                        "timemachine.api.mdns-enabled=true",
                        "timemachine.api.mdns-bind-host=127.0.0.1",
                        "timemachine.api.mdns-port=0",
                        "timemachine.api.mdns-advertise-address=127.0.0.1",
                        "timemachine.api.multipart-threshold-bytes=" + (5 * 1024 * 1024),
                        "logging.level.root=WARN")
                .run();
        Environment env = activeContext.getEnvironment();
        httpPort = Integer.parseInt(env.getRequiredProperty("local.server.port"));
        grpcPort = activeContext.getBean(SambaVfsGatewayGrpcServer.class).boundPort();
        binaryTcpPort = activeContext.getBean(SambaVfsBinarySocketServer.class).boundPort();
        timeMachineSmbPort = activeContext.getBean(TimeMachineSmbServer.class).listeningPort();
        channel = NettyChannelBuilder.forAddress("127.0.0.1", grpcPort).usePlaintext().build();
        blockingStub = SambaVfsGatewayServiceGrpc.newBlockingStub(channel);
        asyncStub = SambaVfsGatewayServiceGrpc.newStub(channel);
    }

    private void stopServer() {
        if (channel != null) {
            channel.shutdownNow();
            try {
                channel.awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            channel = null;
        }
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private static byte[] computeExpectedBand(int bandId, int generation) {
        return computeExpectedSlice(BAND_BYTES, bandId, generation);
    }

    private static byte[] computeExpectedSlice(int len, int bandId, int generation) {
        byte[] buf = new byte[len];
        for (int i = 0; i < len; i++) {
            int mix = (i * 0x9E3779B1) ^ (bandId * 40503) ^ (generation * 65537);
            buf[i] = (byte) (((mix >>> 16) ^ (mix & 0xFF)) & 0xFF);
        }
        return buf;
    }

    private static GatewayDelegationEnvelope signedEnvelope(
            String gatewayId, String gatewayCred, String subject, String secret) {
        long now = Instant.now().getEpochSecond();
        String nonce = UUID.randomUUID().toString();
        String hmac = HmacDelegatedContextVerifier.computeDelegationProofHex(
                secret, gatewayId, subject, now - 5, now + 300, nonce);
        return GatewayDelegationEnvelope.newBuilder()
                .setGatewayPrincipalId(gatewayId)
                .setGatewayCredential(gatewayCred)
                .setDelegatedSubjectId(subject)
                .setDelegationProofHmacHex(hmac)
                .setIssuedAtEpochSec(now - 5)
                .setExpiresAtEpochSec(now + 300)
                .setNonce(nonce)
                .build();
    }

    private static String runCheckedProcess(Path workDir, List<String> command) throws Exception {
        ProcessBuilder pb = new ProcessBuilder(command)
                .directory(workDir.toFile())
                .redirectErrorStream(true);
        Process p = pb.start();
        byte[] out = p.getInputStream().readAllBytes();
        boolean finished = p.waitFor(60, TimeUnit.SECONDS);
        String text = new String(out, StandardCharsets.UTF_8);
        assertTrue(finished, "Process timed out: " + command + "\n" + text);
        assertEquals(0, p.exitValue(), "Process failed (" + p.exitValue() + "): " + command + "\n" + text);
        return text;
    }

    private record CurlResult(int status, String headers, byte[] body) {}

    private CurlResult runCurl(String method, String path, byte[] body, Map<String, String> headers)
            throws Exception {
        Path hdrFile = Files.createTempFile("wave4-dav-hdr-", ".txt");
        Path outFile = Files.createTempFile("wave4-dav-out-", ".bin");
        Path inFile = null;
        try {
            List<String> cmd = new ArrayList<>(List.of(
                    "curl", "-sS", "--max-time", "15",
                    "-u", ACCESS_KEY + ":" + SECRET_KEY,
                    "-H", "X-Forwarded-Proto: https",
                    "-D", hdrFile.toString(),
                    "-o", outFile.toString(),
                    "-w", "%{http_code}"));
            if ("HEAD".equalsIgnoreCase(method)) {
                cmd.add("--head");
            } else {
                cmd.add("-X");
                cmd.add(method);
            }
            for (Map.Entry<String, String> e : headers.entrySet()) {
                cmd.add("-H");
                cmd.add(e.getKey() + ": " + e.getValue());
            }
            if (body != null) {
                inFile = Files.createTempFile("wave4-dav-in-", ".bin");
                Files.write(inFile, body);
                cmd.add("--data-binary");
                cmd.add("@" + inFile);
            }
            cmd.add("http://127.0.0.1:" + httpPort + path);
            String codeStr = runCheckedProcess(tempRoot, cmd).trim();
            int code = Integer.parseInt(codeStr.substring(codeStr.length() - 3));
            return new CurlResult(code, Files.readString(hdrFile), Files.readAllBytes(outFile));
        } finally {
            Files.deleteIfExists(hdrFile);
            Files.deleteIfExists(outFile);
            if (inFile != null) {
                Files.deleteIfExists(inFile);
            }
        }
    }

    private HttpResponse<byte[]> signedS3Request(
            String method, String rawPath, String rawQuery, byte[] payload, Map<String, String> extraHeaders)
            throws Exception {
        byte[] body = payload == null ? new byte[0] : payload;
        Instant now = Instant.now();
        String amzDate = AMZ_DATE.format(now);
        String dateStamp = SHORT_DATE.format(now);
        String host = "127.0.0.1:" + httpPort;
        String payloadHash = sha256Hex(body);

        TreeMap<String, String> canonicalHeaders = new TreeMap<>();
        canonicalHeaders.put("host", host);
        canonicalHeaders.put("x-amz-content-sha256", payloadHash);
        canonicalHeaders.put("x-amz-date", amzDate);
        extraHeaders.forEach((k, v) -> {
            String lower = k.toLowerCase();
            if (lower.startsWith("x-amz-")) {
                canonicalHeaders.put(lower, v.trim());
            }
        });

        String canonicalQuery = canonicalizeQuery(rawQuery);
        StringBuilder ch = new StringBuilder();
        StringBuilder sh = new StringBuilder();
        for (Map.Entry<String, String> e : canonicalHeaders.entrySet()) {
            ch.append(e.getKey()).append(':').append(e.getValue()).append('\n');
            if (!sh.isEmpty()) {
                sh.append(';');
            }
            sh.append(e.getKey());
        }
        String canonicalRequest = method + "\n" + rawPath + "\n" + canonicalQuery + "\n"
                + ch + "\n" + sh + "\n" + payloadHash;
        String credentialScope = dateStamp + "/" + REGION + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + credentialScope + "\n"
                + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
        byte[] kSecret = ("AWS4" + SECRET_KEY).getBytes(StandardCharsets.UTF_8);
        byte[] kDate = hmacSha256(kSecret, dateStamp);
        byte[] kRegion = hmacSha256(kDate, REGION);
        byte[] kService = hmacSha256(kRegion, "s3");
        byte[] kSigning = hmacSha256(kService, "aws4_request");
        String signature = HexFormat.of().formatHex(hmacSha256(kSigning, stringToSign));
        String auth = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + credentialScope
                + ", SignedHeaders=" + sh + ", Signature=" + signature;

        String uri = "http://" + host + rawPath + (rawQuery == null || rawQuery.isEmpty() ? "" : "?" + rawQuery);
        HttpRequest.Builder req = HttpRequest.newBuilder(URI.create(uri))
                .method(method, body.length == 0
                        ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofByteArray(body))
                .header("Authorization", auth)
                .header("x-amz-date", amzDate)
                .header("x-amz-content-sha256", payloadHash);
        extraHeaders.forEach(req::header);
        return httpClient.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static String canonicalizeQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return "";
        }
        TreeMap<String, String> sorted = new TreeMap<>();
        for (String pair : rawQuery.split("&")) {
            int eq = pair.indexOf('=');
            if (eq < 0) {
                sorted.put(pair, "");
            } else {
                sorted.put(pair.substring(0, eq), pair.substring(eq + 1));
            }
        }
        StringBuilder sb = new StringBuilder();
        sorted.forEach((k, v) -> {
            if (!sb.isEmpty()) {
                sb.append('&');
            }
            sb.append(k).append('=').append(v);
        });
        return sb.toString();
    }

    private static byte[] hmacSha256(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static String sha256Hex(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private static String extractHeaderValue(String rawHeaders, String name) {
        for (String line : rawHeaders.split("\\r?\\n")) {
            int colon = line.indexOf(':');
            if (colon > 0 && line.substring(0, colon).trim().equalsIgnoreCase(name)) {
                return line.substring(colon + 1).trim();
            }
        }
        return null;
    }

    private static Path locateRepoRoot() {
        Path p = Path.of("").toAbsolutePath();
        while (p != null) {
            if (Files.isRegularFile(p.resolve("pom.xml"))
                    && Files.isDirectory(p.resolve("native/samba-vfs-magrathea"))) {
                return p;
            }
            if (Files.isDirectory(p.resolve("objectstorage/native/samba-vfs-magrathea"))) {
                return p.resolve("objectstorage");
            }
            p = p.getParent();
        }
        throw new IllegalStateException("Could not locate objectstorage repository root");
    }

    private static Path extractCatalogDir(Path targetRoot, String resourceFolder, List<String> files)
            throws IOException {
        Path dir = Files.createDirectories(targetRoot.resolve(resourceFolder));
        ClassLoader cl = Wave4TimeMachineAndPeerAdaptersSteps.class.getClassLoader();
        for (String name : files) {
            try (InputStream in = cl.getResourceAsStream(resourceFolder + "/" + name)) {
                assertNotNull(in, "Missing classpath resource: " + resourceFolder + "/" + name);
                Files.write(dir.resolve(name), in.readAllBytes());
            }
        }
        return dir;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
