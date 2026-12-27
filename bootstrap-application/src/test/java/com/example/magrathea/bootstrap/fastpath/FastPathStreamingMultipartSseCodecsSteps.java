package com.example.magrathea.bootstrap.fastpath;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.s3api.capacity.S3CapacityProperties;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

public final class FastPathStreamingMultipartSseCodecsSteps {

    private static final String BUCKET = "fastpath-bucket";
    private static final String SECRET_MARKER = "FASTPATH-SSE-NEVER-ON-DISK-MARKER-778899";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private Path keyFile;
    private Path auditFile;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    private byte[] ssePayloadV1;
    private byte[] ssePayloadV2;
    private String expectedMd5V1;
    private String expectedMd5V2;

    private byte[] plainPart1;
    private byte[] plainPart2;
    private byte[] plainPart3;
    private byte[] expectedPlainJoined;
    private String completedPlainEtag;

    private byte[] ecPart1;
    private byte[] ecPart2;
    private byte[] expectedEcJoined;
    private String completedEcEtag;

    private byte[] compressiblePayload;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for fast-path streaming validation")
    public void startFastPathServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-fastpath-root-");
        catalogRoot = Files.createTempDirectory("magrathea-fastpath-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
            List.of("minio-standard.yaml", "plain-streaming.yaml"));
        writeCustomCompressionPolicies(policiesDir);
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        keyFile = tempRoot.resolve("security/s3-master.key");
        auditFile = tempRoot.resolve("security/s3-audit.tsv");
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext("storage-engine");
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    // ── Scenario 1: Multi-frame 64 KiB Streaming SSE-S3 across rotation & restart ──

    @When("the client enables default SSE-S3 encryption on bucket {string}, uploads a {int}-byte multi-frame object {string}, rotates the local S3 master key, uploads a {int}-byte object {string}, and restarts the server")
    public void uploadMultiFrameSseAcrossRotationAndRestart(
            String bucketName, int len1, String key1, int len2, String key2) throws Exception {
        String encXml = """
            <ServerSideEncryptionConfiguration>
              <Rule>
                <ApplyServerSideEncryptionByDefault>
                  <SSEAlgorithm>AES256</SSEAlgorithm>
                </ApplyServerSideEncryptionByDefault>
              </Rule>
            </ServerSideEncryptionConfiguration>
            """;
        assertStatus(request("PUT", "/" + bucketName, "encryption",
            encXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutBucketEncryption");

        ssePayloadV1 = deterministicMarkedPayload(len1, 1);
        ssePayloadV2 = deterministicMarkedPayload(len2, 2);
        expectedMd5V1 = quotedMd5(ssePayloadV1);
        expectedMd5V2 = quotedMd5(ssePayloadV2);

        HttpResponse<byte[]> put1 = request("PUT", "/" + bucketName + "/" + key1, "",
            ssePayloadV1, Map.of("x-amz-storage-class", "PLAIN"));
        assertStatus(put1, 200, "PUT SSE v1");
        assertEquals(expectedMd5V1, put1.headers().firstValue("ETag").orElse(""));
        assertEquals("AES256", put1.headers().firstValue("x-amz-server-side-encryption").orElse(""));

        LocalS3KeyManagementService kms = activeContext.getBean(LocalS3KeyManagementService.class);
        LocalS3KeyManagementService.KeyStatus rotated = kms.rotate();
        assertEquals(1L, rotated.rotationGeneration());

        HttpResponse<byte[]> put2 = request("PUT", "/" + bucketName + "/" + key2, "",
            ssePayloadV2, Map.of("x-amz-storage-class", "PLAIN"));
        assertStatus(put2, 200, "PUT SSE v2 after key rotation");
        assertEquals(expectedMd5V2, put2.headers().firstValue("ETag").orElse(""));

        restartContext("storage-engine");
    }

    @Then("both SSE-S3 objects are stored on disk with {string} and {string} streaming headers, zero plaintext markers on disk, and round-trip exact {int}-byte bodies, plaintext Content-Length, and plaintext MD5 ETags via HeadObject and GetObject")
    public void verifyStreamingSseOnDiskAndRoundTrip(String magic1, String magic2, int expectedLen)
            throws Exception {
        Path wholeObjects = tempRoot.resolve("nodes/node-001/whole-objects");
        assertTrue(Files.isDirectory(wholeObjects), "Expected whole-objects directory");

        boolean sawV1Stream = false;
        boolean sawV2Stream = false;
        byte[] markerBytes = SECRET_MARKER.getBytes(StandardCharsets.US_ASCII);
        byte[] prefix1 = (magic1 + "\0STRM1").getBytes(StandardCharsets.US_ASCII);
        byte[] prefix2 = (magic2 + "\0STRM1").getBytes(StandardCharsets.US_ASCII);

        try (Stream<Path> walk = Files.walk(tempRoot.resolve("nodes"))) {
            for (Path file : walk.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().endsWith(".sha256"))
                    .toList()) {
                byte[] raw = Files.readAllBytes(file);
                assertFalse(indexOf(raw, markerBytes) >= 0,
                    "Plaintext marker must never appear on disk in " + file);
                if (startsWith(raw, prefix1)) {
                    sawV1Stream = true;
                }
                if (startsWith(raw, prefix2)) {
                    sawV2Stream = true;
                }
            }
        }
        assertTrue(sawV1Stream, "Expected multi-frame MAGSSE1\\0STRM1 artifact on disk");
        assertTrue(sawV2Stream, "Expected multi-frame MAGSSE2\\0STRM1 artifact on disk");

        verifySseHeadAndGet("sse/multi-frame-v1.bin", ssePayloadV1, expectedLen, expectedMd5V1);
        verifySseHeadAndGet("sse/multi-frame-v2.bin", ssePayloadV2, expectedLen, expectedMd5V2);
    }

    private void verifySseHeadAndGet(String key, byte[] expectedBody, int expectedLen, String expectedEtag)
            throws Exception {
        HttpResponse<byte[]> head = request("HEAD", "/" + BUCKET + "/" + key, "", new byte[0], Map.of());
        assertStatus(head, 200, "HEAD " + key);
        assertEquals(String.valueOf(expectedLen), head.headers().firstValue("Content-Length").orElse(""));
        assertEquals(expectedEtag, head.headers().firstValue("ETag").orElse(""));
        assertEquals("AES256", head.headers().firstValue("x-amz-server-side-encryption").orElse(""));

        HttpResponse<byte[]> get = request("GET", "/" + BUCKET + "/" + key, "", new byte[0], Map.of());
        assertStatus(get, 200, "GET " + key);
        assertEquals("AES256", get.headers().firstValue("x-amz-server-side-encryption").orElse(""));
        assertEquals(expectedEtag, get.headers().firstValue("ETag").orElse(""));
        assertArrayEquals(expectedBody, get.body());
    }

    // ── Scenario 2: Zero-Copy Multipart Stitching & Composite ETag Preservation ──

    @When("the client completes a 3-part multipart upload for {string} with storage class {string} and a 2-part multipart upload for {string} with storage class {string} and restarts the server")
    public void completePlainZeroCopyAndStandardEcMultipartUploads(
            String plainKey, String plainClass, String ecKey, String ecClass) throws Exception {
        plainPart1 = deterministicPayload(70_000, 11);
        plainPart2 = deterministicPayload(65_536, 22);
        plainPart3 = deterministicPayload(29_123, 33);
        expectedPlainJoined = concat(plainPart1, plainPart2, plainPart3);
        completedPlainEtag = runMultipartUpload(plainKey, plainClass, List.of(plainPart1, plainPart2, plainPart3));

        ecPart1 = deterministicPayload(75_000, 44);
        ecPart2 = deterministicPayload(55_432, 55);
        expectedEcJoined = concat(ecPart1, ecPart2);
        completedEcEtag = runMultipartUpload(ecKey, ecClass, List.of(ecPart1, ecPart2));

        restartContext("storage-engine");
    }

    @Then("the committed manifest for {string} records {int} {string} artifacts without creating a merged whole-object copy, and HeadObject, GetObject, and ranged GetObject return exact bytes and composite {string} and {string} ETags")
    public void verifyZeroCopyMultipartManifestAndCompositeEtags(
            String plainKey, int expectedPartArtifacts, String expectedArtifactKind,
            String plainSuffix, String ecSuffix) throws Exception {
        Path wholeObjectsDir = tempRoot.resolve("nodes/node-001/whole-objects");
        if (Files.isDirectory(wholeObjectsDir)) {
            try (Stream<Path> files = Files.list(wholeObjectsDir)) {
                assertEquals(0L, files.count(),
                    "Zero-copy PLAIN multipart upload must not create any merged whole-object file");
            }
        }

        Properties plainManifest = findManifestForObjectId(BUCKET + "/" + plainKey);
        assertEquals("MULTIPART", plainManifest.getProperty("upload.mode"));
        assertEquals(String.valueOf(expectedPartArtifacts), plainManifest.getProperty("artifactCount"));
        for (int i = 0; i < expectedPartArtifacts; i++) {
            assertEquals(expectedArtifactKind, plainManifest.getProperty("artifact." + i + ".kind"));
        }

        assertTrue(completedPlainEtag.endsWith(plainSuffix + "\""), "Expected -3 ETag: " + completedPlainEtag);
        assertTrue(completedEcEtag.endsWith(ecSuffix + "\""), "Expected -2 ETag: " + completedEcEtag);

        // Verify PLAIN zero-copy object via HEAD, GET, and ranged GET across part boundaries
        HttpResponse<byte[]> headPlain = request("HEAD", "/" + BUCKET + "/" + plainKey, "", new byte[0], Map.of());
        assertStatus(headPlain, 200, "HEAD plain multipart");
        assertEquals(completedPlainEtag, headPlain.headers().firstValue("ETag").orElse(""));
        assertEquals(String.valueOf(expectedPlainJoined.length),
            headPlain.headers().firstValue("Content-Length").orElse(""));

        HttpResponse<byte[]> getPlain = request("GET", "/" + BUCKET + "/" + plainKey, "", new byte[0], Map.of());
        assertStatus(getPlain, 200, "GET plain multipart");
        assertEquals(completedPlainEtag, getPlain.headers().firstValue("ETag").orElse(""));
        assertArrayEquals(expectedPlainJoined, getPlain.body());

        // Byte-range spanning part 1 -> part 2 -> part 3
        int rangeStart = 69_990;
        int rangeEnd = 135_600;
        HttpResponse<byte[]> rangePlain = request("GET", "/" + BUCKET + "/" + plainKey, "", new byte[0],
            Map.of("Range", "bytes=" + rangeStart + "-" + rangeEnd));
        assertStatus(rangePlain, 206, "Ranged GET plain multipart");
        assertArrayEquals(Arrays.copyOfRange(expectedPlainJoined, rangeStart, rangeEnd + 1), rangePlain.body());

        // Verify STANDARD (EC 4+2) multipart object preserves composite -2 ETag and exact bytes
        HttpResponse<byte[]> headEc = request("HEAD", "/" + BUCKET + "/mp/ec-standard.bin", "", new byte[0], Map.of());
        assertStatus(headEc, 200, "HEAD EC multipart");
        assertEquals(completedEcEtag, headEc.headers().firstValue("ETag").orElse(""));

        HttpResponse<byte[]> getEc = request("GET", "/" + BUCKET + "/mp/ec-standard.bin", "", new byte[0], Map.of());
        assertStatus(getEc, 200, "GET EC multipart");
        assertEquals(completedEcEtag, getEc.headers().firstValue("ETag").orElse(""));
        assertArrayEquals(expectedEcJoined, getEc.body());
    }

    // ── Scenario 3: ZSTD & LZ4 Storage Classes + 5 GiB PUT / 5 TiB Multipart Production Profile ──

    @When("the client uploads {int}-byte compressible objects under storage classes {string} and {string} and restarts the server under the {string} capacity profile")
    public void uploadZstdAndLz4ObjectsAndRestartProductionProfile(
            int size, String zstdClass, String lz4Class, String profile) throws Exception {
        compressiblePayload = compressibleFixture(size);

        assertStatus(request("PUT", "/" + BUCKET + "/codecs/zstd.bin", "",
            compressiblePayload, Map.of("x-amz-storage-class", zstdClass)), 200, "PUT ZSTD_FAST");
        assertStatus(request("PUT", "/" + BUCKET + "/codecs/lz4.bin", "",
            compressiblePayload, Map.of("x-amz-storage-class", lz4Class)), 200, "PUT LZ4_HOT");

        restartContext("storage-engine," + profile);
    }

    @Then("persisted artifacts carry authentic RFC-8878 ZSTD and LZ4 Frame magic bytes with compressed stored sizes smaller than logical length, GetObject returns byte-identical {int}-byte payloads, and S3CapacityProperties reports {long} single-PUT bytes, {long} part bytes, and {long} assembled-multipart bytes")
    public void verifyZstdLz4OnDiskAndProductionCapacityBounds(
            int expectedSize, long expectedSinglePut, long expectedPart, long expectedAssembled)
            throws Exception {
        Properties zstdManifest = findManifestForObjectId(BUCKET + "/codecs/zstd.bin");
        assertEquals("ZSTD", zstdManifest.getProperty("compression.algorithm"));
        long zstdStored = Long.parseLong(zstdManifest.getProperty("totalStoredSize"));
        assertTrue(zstdStored < expectedSize, "Expected ZSTD stored size < logical size: " + zstdStored);
        Path zstdArtifact = tempRoot.resolve("nodes/node-001/whole-objects")
            .resolve(zstdManifest.getProperty("artifact.0.artifactId"));
        byte[] zstdRaw = Files.readAllBytes(zstdArtifact);
        assertEquals(0x28, zstdRaw[4] & 0xFF);
        assertEquals(0xB5, zstdRaw[5] & 0xFF);
        assertEquals(0x2F, zstdRaw[6] & 0xFF);
        assertEquals(0xFD, zstdRaw[7] & 0xFF);

        Properties lz4Manifest = findManifestForObjectId(BUCKET + "/codecs/lz4.bin");
        assertEquals("LZ4", lz4Manifest.getProperty("compression.algorithm"));
        long lz4Stored = Long.parseLong(lz4Manifest.getProperty("totalStoredSize"));
        assertTrue(lz4Stored < expectedSize, "Expected LZ4 stored size < logical size: " + lz4Stored);
        Path lz4Artifact = tempRoot.resolve("nodes/node-001/whole-objects")
            .resolve(lz4Manifest.getProperty("artifact.0.artifactId"));
        byte[] lz4Raw = Files.readAllBytes(lz4Artifact);
        assertEquals(0x04, lz4Raw[4] & 0xFF);
        assertEquals(0x22, lz4Raw[5] & 0xFF);
        assertEquals(0x4D, lz4Raw[6] & 0xFF);
        assertEquals(0x18, lz4Raw[7] & 0xFF);

        HttpResponse<byte[]> getZstd = request("GET", "/" + BUCKET + "/codecs/zstd.bin", "", new byte[0], Map.of());
        assertStatus(getZstd, 200, "GET ZSTD_FAST");
        assertArrayEquals(compressiblePayload, getZstd.body());

        HttpResponse<byte[]> getLz4 = request("GET", "/" + BUCKET + "/codecs/lz4.bin", "", new byte[0], Map.of());
        assertStatus(getLz4, 200, "GET LZ4_HOT");
        assertArrayEquals(compressiblePayload, getLz4.body());

        S3CapacityProperties capacity = activeContext.getBean(S3CapacityProperties.class);
        assertEquals(expectedSinglePut, capacity.getMaxSinglePutBytes());
        assertEquals(expectedPart, capacity.getMaxMultipartPartBytes());
        assertEquals(expectedAssembled, capacity.getMaxAssembledMultipartBytes());
    }

    // ── Helpers ──

    private String runMultipartUpload(String key, String storageClass, List<byte[]> parts) throws Exception {
        HttpResponse<byte[]> initResp = request("POST", "/" + BUCKET + "/" + key, "uploads",
            new byte[0], Map.of("x-amz-storage-class", storageClass));
        assertStatus(initResp, 200, "CreateMultipartUpload " + key);
        String uploadId = extractXmlTag(new String(initResp.body(), StandardCharsets.UTF_8), "UploadId");

        StringBuilder completeXml = new StringBuilder("<CompleteMultipartUpload>");
        for (int i = 0; i < parts.size(); i++) {
            int partNumber = i + 1;
            HttpResponse<byte[]> partResp = request("PUT", "/" + BUCKET + "/" + key,
                "partNumber=" + partNumber + "&uploadId=" + uploadId, parts.get(i), Map.of());
            assertStatus(partResp, 200, "UploadPart " + partNumber);
            String partEtag = partResp.headers().firstValue("ETag").orElseThrow();
            completeXml.append("<Part><PartNumber>").append(partNumber)
                .append("</PartNumber><ETag>").append(partEtag).append("</ETag></Part>");
        }
        completeXml.append("</CompleteMultipartUpload>");

        HttpResponse<byte[]> compResp = request("POST", "/" + BUCKET + "/" + key,
            "uploadId=" + uploadId,
            completeXml.toString().getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "application/xml"));
        assertStatus(compResp, 200, "CompleteMultipartUpload " + key);
        return extractXmlTag(new String(compResp.body(), StandardCharsets.UTF_8), "ETag");
    }

    private Properties findManifestForObjectId(String expectedObjectId) throws IOException {
        Path manifestsDir = tempRoot.resolve("metadata/manifests");
        try (Stream<Path> files = Files.list(manifestsDir)) {
            for (Path file : files.filter(p -> p.getFileName().toString().endsWith(".properties")).toList()) {
                Properties props = new Properties();
                props.load(new StringReader(Files.readString(file, StandardCharsets.UTF_8)));
                if (expectedObjectId.equals(props.getProperty("objectId"))) {
                    return props;
                }
            }
        }
        throw new AssertionError("No committed manifest found for objectId=" + expectedObjectId);
    }

    private static void writeCustomCompressionPolicies(Path dir) throws IOException {
        Files.writeString(dir.resolve("zstd-fast.yaml"), """
            policyId: zstd-fast
            version: "1.0"
            storageClassId: ZSTD_FAST
            dedup:
              enabled: false
            compression:
              enabled: true
              algorithm: ZSTD
              level: 3
            encryption:
              enabled: false
              mode: NONE
            replication:
              factor: 1
            erasureCoding:
              enabled: false
              dataBlocks: 1
              parityBlocks: 0
            """, StandardCharsets.UTF_8);

        Files.writeString(dir.resolve("lz4-hot.yaml"), """
            policyId: lz4-hot
            version: "1.0"
            storageClassId: LZ4_HOT
            dedup:
              enabled: false
            compression:
              enabled: true
              algorithm: LZ4
              level: 1
            encryption:
              enabled: false
              mode: NONE
            replication:
              factor: 1
            erasureCoding:
              enabled: false
              dataBlocks: 1
              parityBlocks: 0
            """, StandardCharsets.UTF_8);
    }

    private void startContext(String profiles) {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
            .profiles(profiles.split(","))
            .run(
                "--server.port=0",
                "--admin.api.enabled=false",
                "--admin.security.enabled=false",
                "--storage.health.enabled=false",
                "--storage.engine.integrity.scrub.enabled=false",
                "--s3.security.enabled=false",
                "--s3.security.fail-closed-validation=false",
                "--s3.security.key-file=" + keyFile.toAbsolutePath(),
                "--s3.security.audit-file=" + auditFile.toAbsolutePath(),
                "--storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
                "--storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                "--storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                "--storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath());
        Environment env = activeContext.getEnvironment();
        activePort = Integer.parseInt(env.getRequiredProperty("local.server.port"));
    }

    private void restartContext(String profiles) {
        stopContext();
        startContext(profiles);
    }

    private void stopContext() {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private HttpResponse<byte[]> request(
            String method, String path, String query, byte[] body, Map<String, String> headers)
            throws Exception {
        String uriStr = "http://127.0.0.1:" + activePort + path
            + (query == null || query.isEmpty() ? "" : "?" + query);
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(uriStr))
            .method(method, body == null || body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach(builder::header);
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static void assertStatus(HttpResponse<byte[]> response, int expected, String label) {
        if (response.statusCode() != expected) {
            fail(label + " expected HTTP " + expected + " but got " + response.statusCode()
                + " body=" + new String(response.body(), StandardCharsets.UTF_8));
        }
    }

    private static String extractXmlTag(String xml, String tag) {
        Matcher m = Pattern.compile("<" + tag + ">([^<]+)</" + tag + ">").matcher(xml);
        assertTrue(m.find(), "Missing <" + tag + "> in XML: " + xml);
        return m.group(1).replace("&quot;", "\"");
    }

    private static byte[] deterministicMarkedPayload(int length, int seed) {
        byte[] data = deterministicPayload(length, seed);
        byte[] marker = SECRET_MARKER.getBytes(StandardCharsets.US_ASCII);
        for (int pos : List.of(128, 65_520, 140_000)) {
            if (pos + marker.length <= data.length) {
                System.arraycopy(marker, 0, data, pos, marker.length);
            }
        }
        return data;
    }

    private static byte[] deterministicPayload(int length, int seed) {
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            out[i] = (byte) ((i * 37 + seed * 13) & 0xFF);
        }
        return out;
    }

    private static byte[] compressibleFixture(int length) {
        byte[] phrase = "magrathea-objectstorage-zstd-lz4-fastpath-record-".getBytes(StandardCharsets.US_ASCII);
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            out[i] = phrase[i % phrase.length];
        }
        return out;
    }

    private static byte[] concat(byte[]... parts) {
        int total = Arrays.stream(parts).mapToInt(p -> p.length).sum();
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] part : parts) {
            System.arraycopy(part, 0, out, pos, part.length);
            pos += part.length;
        }
        return out;
    }

    private static String quotedMd5(byte[] bytes) throws Exception {
        return "\"" + HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(bytes)) + "\"";
    }

    private static boolean startsWith(byte[] data, byte[] prefix) {
        if (data.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (data[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static int indexOf(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files)
            throws IOException {
        Path dir = root.resolve(resourceDir);
        Files.createDirectories(dir);
        ClassLoader cl = FastPathStreamingMultipartSseCodecsSteps.class.getClassLoader();
        for (String name : files) {
            try (InputStream in = cl.getResourceAsStream(resourceDir + "/" + name)) {
                assertNotNull(in, "Missing classpath resource " + resourceDir + "/" + name);
                Files.write(dir.resolve(name), in.readAllBytes());
            }
        }
        return dir;
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        List<Path> paths = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(root)) {
            walk.forEach(paths::add);
        }
        paths.sort(Comparator.reverseOrder());
        for (Path p : paths) {
            Files.deleteIfExists(p);
        }
    }
}
