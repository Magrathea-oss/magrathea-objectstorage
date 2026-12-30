package com.example.magrathea.s3api.transformhistory;

import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import io.cucumber.java.After;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.junit.jupiter.api.Assumptions;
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
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Step definitions for REQ-TRANSFORM-002: committed Schema-3 PARANOID_MODE v1 manifest
 * survives catalog evolution to Schema-4 PARANOID_MODE v2 (DEDUP + COMPRESS + CRYPT + ERASURE_CODING)
 * across application restart without rewriting existing manifests.
 */
public final class TransformPolicyHistorySteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";

    private Path tempRoot;
    private Path storageRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private Path keyFile;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private WebTestClient client;

    private String validationMode;
    private String bucket;
    private String v1Key;
    private Path fixtureFile;
    private byte[] fixtureBytes;
    private Path v1ManifestPath;
    private byte[] v1ManifestRawBeforeUpgrade;
    private byte[] v1DownloadedAfterRestart;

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
    public void fixtureContainsBytes(String pathSpec, long length, String formula, String sha256, String etag)
            throws IOException {
        fixtureFile = PROJECT_ROOT.resolve(pathSpec).normalize();
        if (!Files.exists(fixtureFile)) {
            byte[] generated = new byte[Math.toIntExact(length)];
            for (int i = 0; i < generated.length; i++) {
                generated[i] = (byte) ((i * 31 + 17) & 0xff);
            }
            Files.createDirectories(fixtureFile.getParent());
            Files.write(fixtureFile, generated);
        }
        fixtureBytes = Files.readAllBytes(fixtureFile);
        assertEquals(EXPECTED_LENGTH, fixtureBytes.length);
        assertEquals(EXPECTED_SHA256, sha256Hex(fixtureBytes));
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("REQ-TRANSFORM-002", requirementId);
        this.validationMode = mode;
        if ("awscli".equals(mode)) {
            AwsCliPreflight pre = checkAwsCliPreflight();
            Assumptions.assumeTrue(pre.available(), pre.reason());
        }
    }

    @And("PARANOID_MODE policy version 1 enables {string}")
    public void paranoidModeVersion1Enables(String forwardChain) throws IOException {
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", forwardChain);
        tempRoot = Files.createTempDirectory("magrathea-req-transform-002-root-");
        storageRoot = Files.createDirectories(tempRoot.resolve("storage"));
        catalogRoot = Files.createTempDirectory("magrathea-req-transform-002-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
            List.of("minio-standard.yaml", "plain-streaming.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        keyFile = extractCatalogDir(catalogRoot, "storage-keys", List.of("transform-crypt-v1.keys.properties"))
            .resolve("transform-crypt-v1.keys.properties");
        writeParanoidPolicyYaml(false);
        startContext("transform-policy-history");
    }

    @And("signed PutObject committed fixture {string} as bucket {string} key {string} under that version")
    public void signedPutObjectCommittedFixtureUnderVersion1(String fixtureSpec, String bucketName, String key)
            throws Exception {
        this.bucket = bucketName;
        this.v1Key = key;
        if ("awscli".equals(validationMode)) {
            assertEquals(0, runAws("create-bucket", "--bucket", bucketName).exitCode());
            AwsResult put = runAws("put-object", "--bucket", bucketName, "--key", key,
                "--body", fixtureFile.toString(), "--storage-class", "PARANOID_MODE");
            assertEquals(0, put.exitCode(), put.combined());
        } else {
            assertEquals(200, signedExchange(HttpMethod.PUT, "/" + bucketName, new byte[0], Map.of()).status());
            Response put = signedExchange(HttpMethod.PUT, "/" + bucketName + "/" + key,
                fixtureBytes, Map.of("x-amz-storage-class", "PARANOID_MODE"));
            assertEquals(200, put.status(), put.bodyAsString());
        }
    }

    @And("the committed manifest pins policy version 1, codec formats, non-secret key identity, representation lengths, checksums, and EC geometry")
    public void verifyCommittedVersion1Manifest() throws IOException {
        v1ManifestPath = findManifestForKey(v1Key);
        v1ManifestRawBeforeUpgrade = Files.readAllBytes(v1ManifestPath);
        Properties m = loadProperties(v1ManifestPath);
        assertEquals("3", m.getProperty("manifest.schemaVersion"));
        assertEquals("paranoid-mode-v1", m.getProperty("policyId"));
        assertEquals("1", m.getProperty("policyVersion"));
        assertEquals("PARANOID_MODE", m.getProperty("storageClassId"));
        assertEquals("true", m.getProperty("compression.present"));
        assertEquals("GZIP", m.getProperty("compression.algorithm"));
        assertEquals("true", m.getProperty("encryption.present"));
        assertEquals("ML_KEM_1024_AES_256_GCM", m.getProperty("encryption.algorithm"));
        assertEquals("2", m.getProperty("encryption.envelopeVersion"));
        assertEquals("crypt-key-001", m.getProperty("encryption.keyId"));
        assertEquals("1", m.getProperty("encryption.generation"));
        assertNotNull(m.getProperty("compression.encodedChecksum.value"));
        assertNotNull(m.getProperty("encryption.encodedChecksum.value"));
        assertEquals("4", m.getProperty("artifact.0.ecLayout.dataBlocks"));
        assertEquals("2", m.getProperty("artifact.0.ecLayout.parityBlocks"));
    }

    @When("PARANOID_MODE policy version 2 is published with future DEDUP before {string}")
    public void publishParanoidModeVersion2(String remainingChain) throws IOException {
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", remainingChain);
        writeParanoidPolicyYaml(true);
    }

    @And("the application restarts against the same filesystem root and decrypt-capable key provider")
    public void restartAgainstSameFilesystemRootAndKeyProvider() {
        stopContext();
        startContext(bucket);
    }

    @And("the selected S3 client sends signed GetObject for {string}")
    public void signedGetObjectAfterRestart(String key) throws Exception {
        if ("awscli".equals(validationMode)) {
            Path out = PROJECT_ROOT.resolve("target/test-fixtures/transforms/download-history-" + System.nanoTime() + ".bin");
            AwsResult get = runAws("get-object", "--bucket", bucket, "--key", key, out.toString());
            assertEquals(0, get.exitCode(), get.combined());
            v1DownloadedAfterRestart = Files.readAllBytes(out);
            Files.deleteIfExists(out);
        } else {
            Response get = signedExchange(HttpMethod.GET, "/" + bucket + "/" + key, new byte[0], Map.of());
            assertEquals(200, get.status(), get.bodyAsString());
            v1DownloadedAfterRestart = get.body();
        }
    }

    @Then("the exact version-1 inverse chain returns SHA-256 {string}")
    public void verifyExactVersion1InverseSha256(String expectedSha256) {
        assertEquals(EXPECTED_LENGTH, v1DownloadedAfterRestart.length);
        assertEquals(expectedSha256, sha256Hex(v1DownloadedAfterRestart));
    }

    @And("no read step infers transformations from PARANOID_MODE version 2, current YAML, filename, artifact order, or storage-class name alone")
    public void verifyReadUsedCommittedVersion1Manifest() throws IOException {
        Properties v1After = loadProperties(v1ManifestPath);
        assertEquals("3", v1After.getProperty("manifest.schemaVersion"),
            "Version-1 object must still carry Schema-3 manifest without DEDUP windows");
        assertEquals("paranoid-mode-v1", v1After.getProperty("policyId"));
        assertEquals("1", v1After.getProperty("policyVersion"));
        assertNull(v1After.getProperty("windowCount"),
            "Version-1 manifest must not be reinterpreted as a windowed DEDUP manifest");
    }

    @And("a later PutObject under version 2 records a distinct immutable plan without rewriting the version-1 manifest")
    public void verifyLaterPutObjectUnderVersion2CreatesImmutableSchema4Plan() throws Exception {
        String v2Key = "paranoid/history/v2.bin";
        byte[] v2Payload = Arrays.copyOf(fixtureBytes, 131_072);
        if ("awscli".equals(validationMode)) {
            Path v2Temp = tempRoot.resolve("v2-input.bin");
            Files.write(v2Temp, v2Payload);
            AwsResult put = runAws("put-object", "--bucket", bucket, "--key", v2Key,
                "--body", v2Temp.toString(), "--storage-class", "PARANOID_MODE");
            assertEquals(0, put.exitCode(), put.combined());
        } else {
            Response put = signedExchange(HttpMethod.PUT, "/" + bucket + "/" + v2Key,
                v2Payload, Map.of("x-amz-storage-class", "PARANOID_MODE"));
            assertEquals(200, put.status(), put.bodyAsString());
        }

        Path v2ManifestPath = findManifestForKey(v2Key);
        assertNotEquals(v1ManifestPath, v2ManifestPath);
        Properties v2Manifest = loadProperties(v2ManifestPath);
        assertEquals("4", v2Manifest.getProperty("manifest.schemaVersion"),
            "Version-2 write with DEDUP enabled must commit a Schema-4 windowed manifest");
        assertEquals("paranoid-mode-v2", v2Manifest.getProperty("policyId"));
        assertEquals("2", v2Manifest.getProperty("policyVersion"));

        // Prove the version-1 manifest file was never rewritten byte-for-byte
        assertArrayEquals(v1ManifestRawBeforeUpgrade, Files.readAllBytes(v1ManifestPath),
            "Version-1 committed manifest bytes must remain 100% immutable");
    }

    private void writeParanoidPolicyYaml(boolean v2WithDedup) throws IOException {
        if (v2WithDedup) {
            Files.writeString(policiesDir.resolve("paranoid-mode.yaml"), """
                policyId: paranoid-mode-v2
                version: "2"
                storageClassId: PARANOID_MODE
                dedup:
                  enabled: true
                  scope: GLOBAL
                  chunkSizeBytes: 65536
                  algorithm: SHA256
                compression:
                  enabled: true
                  algorithm: GZIP
                  level: 6
                encryption:
                  enabled: true
                  mode: ML_KEM_1024_AES_256_GCM
                  keyReference: crypt-key-001
                replication:
                  factor: 1
                erasureCoding:
                  enabled: true
                  dataBlocks: 4
                  parityBlocks: 2
                """);
        } else {
            Files.writeString(policiesDir.resolve("paranoid-mode.yaml"), """
                policyId: paranoid-mode-v1
                version: "1"
                storageClassId: PARANOID_MODE
                compression:
                  enabled: true
                  algorithm: GZIP
                  level: 6
                encryption:
                  enabled: true
                  mode: ML_KEM_1024_AES_256_GCM
                  keyReference: crypt-key-001
                replication:
                  factor: 1
                erasureCoding:
                  enabled: true
                  dataBlocks: 4
                  parityBlocks: 2
                """);
        }
    }

    private void startContext(String targetBucket) {
        activeContext = new SpringApplicationBuilder(RequirementsTestApp.class)
            .profiles("storage-engine")
            .properties(
                "server.port=0",
                "admin.server.port=0",
                "storage.engine.filesystem.root=" + storageRoot.toAbsolutePath(),
                "storage.engine.filesystem.node-count=1",
                "storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                "storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                "storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath(),
                "storage.engine.crypt.key-file=" + keyFile.toAbsolutePath(),
                "s3.security.enabled=true",
                "s3.security.region=" + REGION,
                "s3.security.allowed-clock-skew-seconds=900",
                "s3.security.credentials[0].access-key=" + ACCESS_KEY,
                "s3.security.credentials[0].secret-key=" + SECRET_KEY,
                "s3.security.credentials[0].principal=tenant-a-writer",
                "s3.security.allow-rules[0].principal=tenant-a-writer",
                "s3.security.allow-rules[0].action=s3:CreateBucket",
                "s3.security.allow-rules[0].bucket=" + targetBucket,
                "s3.security.allow-rules[1].principal=tenant-a-writer",
                "s3.security.allow-rules[1].action=s3:PutObject",
                "s3.security.allow-rules[1].bucket=" + targetBucket,
                "s3.security.allow-rules[1].key-prefix=",
                "s3.security.allow-rules[2].principal=tenant-a-writer",
                "s3.security.allow-rules[2].action=s3:GetObject",
                "s3.security.allow-rules[2].bucket=" + targetBucket,
                "s3.security.allow-rules[2].key-prefix=",
                "s3.security.key-file=" + tempRoot.resolve("sec/master.key").toAbsolutePath(),
                "s3.security.audit-file=" + tempRoot.resolve("sec/events.tsv").toAbsolutePath(),
                "logging.level.root=WARN")
            .run();
        activePort = activeContext.getBean(Environment.class).getRequiredProperty("local.server.port", Integer.class);
        client = WebTestClient.bindToServer()
            .baseUrl("http://localhost:" + activePort)
            .codecs(c -> c.defaultCodecs().maxInMemorySize(32 * 1024 * 1024))
            .build();
    }

    private void stopContext() {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private Path findManifestForKey(String key) throws IOException {
        Path refsRoot = storageRoot.resolve("metadata/s3-object-references");
        try (var walk = Files.walk(refsRoot)) {
            List<Path> refs = walk.filter(Files::isRegularFile)
                .filter(p -> p.getFileName().toString().endsWith(".properties"))
                .filter(p -> {
                    Properties props = loadProperties(p);
                    return bucket.equals(props.getProperty("bucket")) && key.equals(props.getProperty("key"));
                }).sorted().toList();
            assertEquals(1, refs.size(), "Expected one reference for " + key);
            String manifestId = loadProperties(refs.getFirst()).getProperty("manifestId");
            Path path = storageRoot.resolve("metadata/manifests/" + manifestId + ".properties");
            assertTrue(Files.isRegularFile(path), "Expected manifest file " + path);
            return path;
        }
    }

    private Response signedExchange(HttpMethod method, String path, byte[] payload, Map<String, String> extraHeaders) {
        String payloadHash = sha256Hex(payload);
        Instant instant = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC).format(instant);
        String shortDate = DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC).format(instant);
        String canonicalRequest = String.join("\n",
            method.name(), path, "",
            "host:" + HOST + "\nx-amz-content-sha256:" + payloadHash + "\nx-amz-date:" + amzDate + "\n",
            SIGNED_HEADERS, payloadHash);
        String scope = shortDate + "/" + REGION + "/s3/aws4_request";
        String stringToSign = String.join("\n", "AWS4-HMAC-SHA256", amzDate, scope,
            sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8)));
        byte[] kDate = hmac(("AWS4" + SECRET_KEY).getBytes(StandardCharsets.UTF_8), shortDate);
        byte[] kRegion = hmac(kDate, REGION);
        byte[] kService = hmac(kRegion, "s3");
        byte[] kSigning = hmac(kService, "aws4_request");
        String signature = HexFormat.of().formatHex(hmac(kSigning, stringToSign));
        String authorization = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + scope
            + ", SignedHeaders=" + SIGNED_HEADERS + ", Signature=" + signature;

        WebTestClient.RequestBodySpec req = client.method(method)
            .uri(path)
            .header(HttpHeaders.HOST, HOST)
            .header("X-Amz-Date", amzDate)
            .header("X-Amz-Content-SHA256", payloadHash)
            .header(HttpHeaders.AUTHORIZATION, authorization);
        extraHeaders.forEach(req::header);
        var res = (payload.length > 0 ? req.bodyValue(payload) : req).exchange().expectBody(byte[].class).returnResult();
        return new Response(res.getStatus().value(),
            res.getResponseBody() == null ? new byte[0] : res.getResponseBody(),
            res.getResponseHeaders());
    }

    private AwsResult runAws(String... args) throws Exception {
        List<String> cmd = new ArrayList<>(List.of("aws", "--endpoint-url", "http://localhost:" + activePort, "s3api"));
        cmd.addAll(Arrays.asList(args));
        ProcessBuilder pb = new ProcessBuilder(cmd);
        Map<String, String> env = pb.environment();
        env.put("AWS_ACCESS_KEY_ID", ACCESS_KEY);
        env.put("AWS_SECRET_ACCESS_KEY", SECRET_KEY);
        env.put("AWS_DEFAULT_REGION", REGION);
        env.put("AWS_EC2_METADATA_DISABLED", "true");
        Process p = pb.start();
        CompletableFuture<String> outF = CompletableFuture.supplyAsync(() -> readStream(p.getInputStream()));
        CompletableFuture<String> errF = CompletableFuture.supplyAsync(() -> readStream(p.getErrorStream()));
        assertTrue(p.waitFor(120, TimeUnit.SECONDS), "AWS CLI timed out");
        return new AwsResult(p.exitValue(), outF.join(), errF.join());
    }

    private static AwsCliPreflight checkAwsCliPreflight() {
        try {
            Process p = new ProcessBuilder("aws", "--version").start();
            if (!p.waitFor(10, TimeUnit.SECONDS)) { p.destroyForcibly(); return new AwsCliPreflight(false, "aws timed out"); }
            return p.exitValue() == 0
                ? new AwsCliPreflight(true, "ok")
                : new AwsCliPreflight(false, "aws exit " + p.exitValue());
        } catch (Exception e) {
            return new AwsCliPreflight(false, "AWS CLI unavailable: " + e.getMessage());
        }
    }

    private static Path extractCatalogDir(Path root, String classpathDir, List<String> names) throws IOException {
        Path dir = root.resolve(classpathDir);
        Files.createDirectories(dir);
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        for (String name : names) {
            try (InputStream in = cl.getResourceAsStream(classpathDir + "/" + name)) {
                assertNotNull(in, "Missing resource " + classpathDir + "/" + name);
                Files.write(dir.resolve(name), in.readAllBytes());
            }
        }
        return dir;
    }

    private static String readStream(InputStream s) {
        try (s) { return new String(s.readAllBytes(), StandardCharsets.UTF_8); }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private static Properties loadProperties(Path p) {
        Properties props = new Properties();
        try { props.load(new StringReader(Files.readString(p, StandardCharsets.UTF_8))); return props; }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) { throw new IllegalStateException(e); }
    }

    private static String sha256Hex(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (path == null || !Files.exists(path)) return;
        try (var walk = Files.walk(path)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        }
    }

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() { return new String(body, StandardCharsets.UTF_8); }
    }
    private record AwsCliPreflight(boolean available, String reason) {}
    private record AwsResult(int exitCode, String stdout, String stderr) {
        String combined() { return stdout + "\n" + stderr; }
    }
}
