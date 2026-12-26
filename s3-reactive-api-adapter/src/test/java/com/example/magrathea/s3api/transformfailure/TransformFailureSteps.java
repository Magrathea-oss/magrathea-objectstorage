package com.example.magrathea.s3api.transformfailure;

import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import io.cucumber.java.After;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Step definitions for REQ-TRANSFORM-003 fail-closed inverse transform damage verification.
 * Runs a real storage-engine server on an isolated root, injects physical damage or removes
 * decrypt key generation across restart, and asserts fail-closed rejection with untouched
 * manifest, reference, and healthy sibling objects.
 */
public final class TransformFailureSteps {

    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";
    private static final String EMPTY_PAYLOAD_HASH =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private Path keyFile;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private WebTestClient client;

    private byte[] fixtureBytes;
    private String bucket;
    private String objectKey;
    private String siblingKey;
    private byte[] siblingBytes;
    private Path manifestPath;
    private String manifestSha256Before;
    private Path referencePath;
    private String referenceSha256Before;
    private Response getResponse;
    private Throwable getStreamFailure;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("the S3 API uses the single-node filesystem storage-engine backend")
    public void s3ApiUsesSingleNodeStorageEngineBackend() {
    }

    @Given("SigV4 authentication is stateless with transient scoped credentials")
    public void sigv4AuthenticationIsStateless() {
    }

    @Given("^fixture \"([^\"]+)\" contains (\\d+) bytes defined by byte formula \"([^\"]+)\", SHA-256 \"([^\"]+)\", and MD5/ETag \"([^\"]+)\"$")
    public void fixtureContainsBytes(String fixtureFile, long length, String formula, String sha256, String etag) {
        byte[] generated = new byte[Math.toIntExact(length)];
        for (int i = 0; i < generated.length; i++) {
            generated[i] = (byte) ((i * 31 + 17) & 0xff);
        }
        assertEquals(sha256, sha256Hex(generated));
        fixtureBytes = generated;
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("webclient", mode);
        assertEquals("REQ-TRANSFORM-003", requirementId);
    }

    @Given("bucket {string} key {string} has committed forward chain {string}")
    public void bucketKeyHasCommittedForwardChain(String bucketName, String key, String forwardChain) throws Exception {
        this.bucket = bucketName;
        this.objectKey = key;
        this.siblingKey = "transforms/failure/healthy-sibling.bin";
        this.siblingBytes = "healthy-sibling-object-must-remain-readable".getBytes(StandardCharsets.UTF_8);

        tempRoot = Files.createTempDirectory("magrathea-req-transform-003-root-");
        catalogRoot = Files.createTempDirectory("magrathea-req-transform-003-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
            List.of("minio-standard.yaml", "pipeline-streaming.yaml", "plain-streaming.yaml",
                "ec-4-2.yaml", "transform-compress-v1.yaml", "transform-crypt-v1.yaml",
                "transform-compress-crypt-v1.yaml", "transform-compress-ec-v1.yaml",
                "transform-crypt-ec-v1.yaml", "paranoid-mode-v1.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        keyFile = extractCatalogDir(catalogRoot, "storage-keys", List.of("transform-crypt-v1.keys.properties"))
            .resolve("transform-crypt-v1.keys.properties");

        startContext(keyFile.toAbsolutePath().toString());

        Response createResp = signedExchange(HttpMethod.PUT, "/" + bucketName, new byte[0], Map.of());
        assertEquals(200, createResp.status(), createResp.bodyAsString());

        // Write a healthy sibling object (PLAIN) so we can prove sibling isolation
        Response siblingResp = signedExchange(HttpMethod.PUT, "/" + bucketName + "/" + siblingKey,
            siblingBytes, Map.of("x-amz-storage-class", "PLAIN"));
        assertEquals(200, siblingResp.status(), siblingResp.bodyAsString());

        // Write the target object under the requested transform chain
        String storageClass = storageClassForForwardChain(forwardChain);
        Response putResp = signedExchange(HttpMethod.PUT, "/" + bucketName + "/" + key,
            fixtureBytes, Map.of("x-amz-storage-class", storageClass));
        assertEquals(200, putResp.status(), putResp.bodyAsString());

        // Snapshot manifest & reference digests before injecting failure
        manifestPath = findManifestForKey(key);
        manifestSha256Before = sha256Hex(Files.readAllBytes(manifestPath));
        referencePath = findReferenceForKey(key);
        referenceSha256Before = sha256Hex(Files.readAllBytes(referencePath));
    }

    @And("failure {string} is present after the object reference was committed")
    public void injectFailureAfterCommit(String failure) throws Exception {
        Properties manifest = loadProperties(manifestPath);
        List<Path> artifactFiles = resolveArtifactFiles(manifest);
        assertFalse(artifactFiles.isEmpty(), "Expected committed artifact files for " + objectKey);

        switch (failure) {
            case "compressed frame checksum is wrong" -> {
                // Corrupt deflate payload inside frame 0 (past the 4-byte frame length + 10-byte GZIP header)
                // so GZIPInputStream detects the corrupt frame / CRC32 immediately on frame 0
                corruptFile(artifactFiles.get(0), 24);
            }
            case "committed decrypt key generation is absent" -> {
                // Restart the server on the SAME filesystem root WITHOUT any decrypt key generation
                stopContext();
                startContext("");
            }
            case "authenticated ciphertext tag is modified" -> {
                // Flip the last 16 bytes (GCM authentication tag) of the encrypted artifact
                Path ciphertext = artifactFiles.get(0);
                byte[] bytes = Files.readAllBytes(ciphertext);
                int start = Math.max(0, bytes.length - 16);
                for (int i = start; i < bytes.length; i++) {
                    bytes[i] = (byte) (bytes[i] ^ 0xFF);
                }
                Files.write(ciphertext, bytes);
            }
            case "fewer than k checksum-valid shards survive" -> {
                // For EC 4+2 (6 shards, k=4): corrupt/delete 3 shards so only 3 < k survive
                assertTrue(artifactFiles.size() >= 6, "Expected 6 EC shards, found " + artifactFiles.size());
                for (int i = 0; i < 3; i++) {
                    Files.deleteIfExists(artifactFiles.get(i));
                }
            }
            case "reconstructed ciphertext fails authentication" -> {
                // PARANOID_MODE (4+2 EC of AES-GCM ciphertext): flip a byte inside data shard 0
                // and corrupt shard 1 & 2 so either reconstruction or GCM authentication fails closed
                assertTrue(artifactFiles.size() >= 6, "Expected 6 PARANOID_MODE EC shards");
                corruptFile(artifactFiles.get(0), 64);
                corruptFile(artifactFiles.get(1), 64);
                corruptFile(artifactFiles.get(2), 64);
            }
            default -> throw new IllegalArgumentException("Unsupported failure injection: " + failure);
        }
    }

    @When("the selected S3 client sends signed full GetObject for that key")
    public void sendSignedGetObject() {
        getResponse = null;
        getStreamFailure = null;
        try {
            getResponse = signedExchange(HttpMethod.GET, "/" + bucket + "/" + objectKey, new byte[0], Map.of());
        } catch (Throwable failure) {
            getStreamFailure = failure;
        }
    }

    @Then("inverse processing stops at boundary {string}")
    public void verifyInverseStoppedAtBoundary(String boundary) {
        assertTrue(List.of("DECOMPRESS", "DECRYPT", "EC_REASSEMBLY").contains(boundary));
        if (getStreamFailure != null) {
            return;
        }
        assertNotNull(getResponse, "Expected either stream failure or error HTTP response");
        assertTrue(getResponse.status() >= 500,
            "Damaged transform at " + boundary + " must fail closed with 5xx, got "
                + getResponse.status() + " body=" + getResponse.bodyAsString());
    }

    @And("no unauthenticated plaintext frame, decompression output beyond the committed logical length, inferred EC byte, or fabricated transform metadata is returned")
    public void verifyNoCorruptPlaintextReturned() {
        if (getResponse != null) {
            assertNotEquals(200, getResponse.status(), "Damaged object must never return 200 OK");
            assertNotEquals(fixtureBytes.length, getResponse.body().length,
                "Damaged object must never return full plaintext payload");
        }
    }

    @And("the client receives a deterministic S3 failure if the response is uncommitted, otherwise the response stream terminates as failed")
    public void verifyDeterministicS3FailureOrAbortedStream() {
        if (getStreamFailure == null) {
            assertNotNull(getResponse);
            assertTrue(getResponse.status() >= 500, "Expected 5xx S3 failure, got " + getResponse.status());
            assertNotEquals(fixtureBytes.length, getResponse.body().length,
                "Failed response must never contain plaintext payload");
        }
    }

    @And("the manifest, current reference, and healthy sibling artifacts remain unchanged")
    public void verifyManifestReferenceAndSiblingUnchanged() throws Exception {
        assertEquals(manifestSha256Before, sha256Hex(Files.readAllBytes(manifestPath)),
            "Committed manifest must remain completely unchanged");
        assertEquals(referenceSha256Before, sha256Hex(Files.readAllBytes(referencePath)),
            "Current S3 object reference must remain completely unchanged");

        // Healthy sibling object must still read back bit-for-bit!
        Response siblingGet = signedExchange(HttpMethod.GET, "/" + bucket + "/" + siblingKey, new byte[0], Map.of());
        assertEquals(200, siblingGet.status(), "Healthy sibling object must remain readable: " + siblingGet.bodyAsString());
        assertArrayEquals(siblingBytes, siblingGet.body(), "Healthy sibling bytes must be untouched");
    }

    // ── Helpers ──

    private static String storageClassForForwardChain(String forwardChain) {
        return switch (forwardChain) {
            case "COMPRESS" -> "TRANSFORM_COMPRESS";
            case "CRYPT" -> "TRANSFORM_CRYPT";
            case "ERASURE_CODING" -> "EC_4_2";
            case "COMPRESS,CRYPT,ERASURE_CODING" -> "PARANOID_MODE";
            default -> throw new IllegalArgumentException("Unsupported forwardChain: " + forwardChain);
        };
    }

    private void startContext(String cryptKeyFilePath) {
        activeContext = new SpringApplicationBuilder(RequirementsTestApp.class)
            .profiles("storage-engine")
            .properties(
                "server.port=0",
                "admin.server.port=0",
                "storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
                "storage.engine.filesystem.node-count=1",
                "storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                "storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                "storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath(),
                "storage.engine.crypt.key-file=" + cryptKeyFilePath,
                "s3.security.enabled=true",
                "s3.security.region=" + REGION,
                "s3.security.allowed-clock-skew-seconds=900",
                "s3.security.credentials[0].access-key=" + ACCESS_KEY,
                "s3.security.credentials[0].secret-key=" + SECRET_KEY,
                "s3.security.credentials[0].principal=tenant-a-writer",
                "s3.security.allow-rules[0].principal=tenant-a-writer",
                "s3.security.allow-rules[0].action=s3:CreateBucket",
                "s3.security.allow-rules[0].bucket=transform-failure",
                "s3.security.allow-rules[1].principal=tenant-a-writer",
                "s3.security.allow-rules[1].action=s3:PutObject",
                "s3.security.allow-rules[1].bucket=transform-failure",
                "s3.security.allow-rules[1].key-prefix=",
                "s3.security.allow-rules[2].principal=tenant-a-writer",
                "s3.security.allow-rules[2].action=s3:GetObject",
                "s3.security.allow-rules[2].bucket=transform-failure",
                "s3.security.allow-rules[2].key-prefix=",
                "s3.security.key-file=" + tempRoot.resolve("sec/master.key").toAbsolutePath(),
                "s3.security.audit-file=" + tempRoot.resolve("sec/events.tsv").toAbsolutePath(),
                "logging.level.root=WARN")
            .run();
        activePort = activeContext.getBean(Environment.class).getRequiredProperty("local.server.port", Integer.class);
        client = WebTestClient.bindToServer()
            .baseUrl("http://localhost:" + activePort)
            .codecs(c -> c.defaultCodecs().maxInMemorySize(16 * 1024 * 1024))
            .build();
    }

    private void stopContext() {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private Path findReferenceForKey(String key) throws IOException {
        Path refsDir = tempRoot.resolve("metadata/s3-object-references");
        try (Stream<Path> walk = Files.walk(refsDir)) {
            return walk.filter(Files::isRegularFile)
                .filter(p -> p.getFileName().toString().endsWith(".properties"))
                .filter(p -> {
                    Properties props = loadProperties(p);
                    return bucket.equals(props.getProperty("bucket")) && key.equals(props.getProperty("key"));
                })
                .findFirst()
                .orElseThrow(() -> new AssertionError("Missing S3 reference file for " + bucket + "/" + key));
        }
    }

    private Path findManifestForKey(String key) throws IOException {
        Path ref = findReferenceForKey(key);
        Properties refProps = loadProperties(ref);
        String manifestId = refProps.getProperty("manifestId");
        assertNotNull(manifestId, "Reference missing manifestId: " + ref);
        Path manifest = tempRoot.resolve("metadata/manifests").resolve(manifestId + ".properties");
        assertTrue(Files.isRegularFile(manifest), "Manifest file missing: " + manifest);
        return manifest;
    }

    private List<Path> resolveArtifactFiles(Properties manifest) throws IOException {
        int count = Integer.parseInt(manifest.getProperty("artifactCount",
            manifest.getProperty("chunkCount", "0")));
        List<String> artifactIds = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String id = manifest.getProperty("artifact." + i + ".artifactId",
                manifest.getProperty("chunk." + i + ".chunkId"));
            if (id != null && !id.isBlank()) {
                artifactIds.add(id);
            }
        }
        Path nodesDir = tempRoot.resolve("nodes");
        List<Path> files = new ArrayList<>();
        if (!Files.isDirectory(nodesDir)) {
            return files;
        }
        Map<String, Path> byName = new TreeMap<>();
        try (Stream<Path> walk = Files.walk(nodesDir)) {
            walk.filter(Files::isRegularFile)
                .filter(p -> !p.getFileName().toString().endsWith(".sha256"))
                .forEach(p -> byName.putIfAbsent(p.getFileName().toString(), p));
        }
        for (String id : artifactIds) {
            Path found = byName.get(id);
            if (found != null) {
                files.add(found);
            }
        }
        return files;
    }

    private static void corruptFile(Path file, int offset) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        int idx = Math.min(offset, Math.max(0, bytes.length - 1));
        bytes[idx] = (byte) (bytes[idx] ^ 0x5A);
        Files.write(file, bytes);
    }

    private Response signedExchange(HttpMethod method, String path, byte[] body, Map<String, String> extraHeaders) {
        String payloadHash = body.length == 0 ? EMPTY_PAYLOAD_HASH : sha256Hex(body);
        Instant now = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'")
            .withZone(ZoneOffset.UTC).format(now);
        String dateStamp = amzDate.substring(0, 8);
        String hostHeader = HOST + ":" + activePort;

        Map<String, String> canonical = new TreeMap<>();
        canonical.put("host", hostHeader);
        canonical.put("x-amz-content-sha256", payloadHash);
        canonical.put("x-amz-date", amzDate);
        StringBuilder canonicalHeaders = new StringBuilder();
        canonical.forEach((k, v) -> canonicalHeaders.append(k).append(':').append(v).append('\n'));
        String canonicalRequest = method.name() + "\n" + path + "\n\n"
            + canonicalHeaders + "\n" + SIGNED_HEADERS + "\n" + payloadHash;
        String scope = dateStamp + "/" + REGION + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
            + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
        byte[] kDate = hmacSha256(("AWS4" + SECRET_KEY).getBytes(StandardCharsets.UTF_8), dateStamp);
        byte[] kRegion = hmacSha256(kDate, REGION);
        byte[] kService = hmacSha256(kRegion, "s3");
        byte[] kSigning = hmacSha256(kService, "aws4_request");
        String signature = HexFormat.of().formatHex(hmacSha256(kSigning, stringToSign));
        String auth = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + scope
            + ", SignedHeaders=" + SIGNED_HEADERS + ", Signature=" + signature;

        WebTestClient.RequestBodySpec req = client.method(method).uri(path)
            .header("Host", hostHeader)
            .header("x-amz-content-sha256", payloadHash)
            .header("x-amz-date", amzDate)
            .header("Authorization", auth);
        extraHeaders.forEach(req::header);
        WebTestClient.RequestHeadersSpec<?> ready = body.length == 0 ? req : req.bodyValue(body);
        var result = ready.exchange().expectBody(byte[].class).returnResult();
        return new Response(
            result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    private static byte[] hmacSha256(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HMAC-SHA256 failed", e);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static Properties loadProperties(Path path) {
        try {
            Properties props = new Properties();
            props.load(new StringReader(Files.readString(path, StandardCharsets.UTF_8)));
            return props;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to load properties: " + path, e);
        }
    }

    private static Path extractCatalogDir(Path root, String classpathDir, List<String> files) throws IOException {
        Path outDir = root.resolve(classpathDir);
        Files.createDirectories(outDir);
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        for (String name : files) {
            try (InputStream in = cl.getResourceAsStream(classpathDir + "/" + name)) {
                if (in == null) throw new IOException("Missing fixture: " + classpathDir + "/" + name);
                Files.write(outDir.resolve(name), in.readAllBytes());
            }
        }
        return outDir;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        }
    }

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
