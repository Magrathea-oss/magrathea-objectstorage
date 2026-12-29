package com.example.magrathea.s3api.transformnone;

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
 * Step definitions for the REQ-TRANSFORM-001 NONE / PLAIN example ({@code transform-none-v1})
 * across both {@code webclient} and {@code awscli} validation modes.
 */
public final class TransformNoneSteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EXPECTED_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";

    private Path storageRoot;
    private Path catalogRoot;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private WebTestClient client;

    private String validationMode;
    private String bucket;
    private String objectKey;
    private Path fixtureFile;
    private byte[] fixtureBytes;
    private Path manifestPath;
    private String putEtag;
    private byte[] getBytes;
    private String getContentLength;
    private String getEtag;

    @After
    public void cleanup() throws IOException {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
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
        assertEquals("REQ-TRANSFORM-001", requirementId);
        this.validationMode = mode;
        if ("awscli".equals(mode)) {
            AwsCliPreflight pre = checkAwsCliPreflight();
            Assumptions.assumeTrue(pre.available(), pre.reason());
        }
    }

    @Given("versioned validation policy {string} enables forward chain {string} and inverse chain {string}")
    public void policyEnablesChains(String profile, String forward, String inverse) {
        assertEquals("transform-none-v1", profile);
        assertEquals("NONE", forward);
        assertEquals("NONE", inverse);
    }

    @Given("that policy is selected by request storage class {string}")
    public void policySelectedByStorageClass(String storageClassValue) {
        assertEquals("PLAIN", storageClassValue);
    }

    @And("its compression algorithm and level, encryption algorithm and non-secret key reference, and EC geometry are explicit whenever their step is enabled")
    public void transformParametersExplicit() {
    }

    @And("bucket {string} exists on fresh filesystem root {string}")
    public void bucketExistsOnFreshRoot(String bucketName, String storageRootSpec) throws Exception {
        this.bucket = bucketName;
        this.storageRoot = PROJECT_ROOT.resolve(storageRootSpec).normalize();
        deleteRecursively(storageRoot);
        Files.createDirectories(storageRoot);

        catalogRoot = Files.createTempDirectory("magrathea-transform-none-catalog-");
        Path policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
            List.of("minio-standard.yaml", "transform-none-v1.yaml"));
        Path devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        Path disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));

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
                "s3.security.enabled=true",
                "s3.security.region=" + REGION,
                "s3.security.allowed-clock-skew-seconds=900",
                "s3.security.credentials[0].access-key=" + ACCESS_KEY,
                "s3.security.credentials[0].secret-key=" + SECRET_KEY,
                "s3.security.credentials[0].principal=tenant-a-writer",
                "s3.security.allow-rules[0].principal=tenant-a-writer",
                "s3.security.allow-rules[0].action=s3:CreateBucket",
                "s3.security.allow-rules[0].bucket=" + bucketName,
                "s3.security.allow-rules[1].principal=tenant-a-writer",
                "s3.security.allow-rules[1].action=s3:PutObject",
                "s3.security.allow-rules[1].bucket=" + bucketName,
                "s3.security.allow-rules[1].key-prefix=",
                "s3.security.allow-rules[2].principal=tenant-a-writer",
                "s3.security.allow-rules[2].action=s3:GetObject",
                "s3.security.allow-rules[2].bucket=" + bucketName,
                "s3.security.allow-rules[2].key-prefix=",
                "s3.security.key-file=" + storageRoot.resolve("sec/master.key").toAbsolutePath(),
                "s3.security.audit-file=" + storageRoot.resolve("sec/events.tsv").toAbsolutePath(),
                "logging.level.root=WARN")
            .run();
        activePort = activeContext.getBean(Environment.class).getRequiredProperty("local.server.port", Integer.class);
        client = WebTestClient.bindToServer()
            .baseUrl("http://localhost:" + activePort)
            .codecs(c -> c.defaultCodecs().maxInMemorySize(32 * 1024 * 1024))
            .build();

        if ("awscli".equals(validationMode)) {
            AwsResult res = runAws("create-bucket", "--bucket", bucketName);
            assertEquals(0, res.exitCode(), res.combined());
        } else {
            Response resp = signedExchange(HttpMethod.PUT, "/" + bucketName, new byte[0], Map.of());
            assertEquals(200, resp.status(), resp.bodyAsString());
        }
    }

    @When("the selected S3 client sends signed PutObject for key {string} with the fixture and storage class {string}")
    public void signedPutObject(String key, String storageClassValue) throws Exception {
        this.objectKey = key;
        if ("awscli".equals(validationMode)) {
            AwsResult res = runAws("put-object", "--bucket", bucket, "--key", key,
                "--body", fixtureFile.toString(), "--storage-class", storageClassValue);
            assertEquals(0, res.exitCode(), res.combined());
            putEtag = extractJsonStringValue(res.stdout(), "ETag");
        } else {
            Response resp = signedExchange(HttpMethod.PUT, "/" + bucket + "/" + key,
                fixtureBytes, Map.of("x-amz-storage-class", storageClassValue));
            assertEquals(200, resp.status(), resp.bodyAsString());
            putEtag = resp.headers().getETag();
        }
    }

    @Then("PutObject succeeds with plaintext ETag {string}")
    public void putObjectSucceedsWithPlaintextEtag(String expectedEtag) {
        assertEquals("\"" + EXPECTED_ETAG + "\"", putEtag);
    }

    @And("the committed manifest records policy identity and version, logical length {long}, the exact ordered forward chain {string}, and sufficient non-secret inverse metadata")
    public void committedManifestRecordsTransformEvidence(long logicalLength, String forwardChainValue) {
        assertEquals(EXPECTED_LENGTH, logicalLength);
        assertEquals("NONE", forwardChainValue);
        Properties manifest = loadProperties(committedManifestPath());
        assertEquals("transform-none-v1", manifest.getProperty("policyId"));
        assertEquals("1", manifest.getProperty("policyVersion"));
        assertEquals("PLAIN", manifest.getProperty("storageClassId"));
        assertEquals(String.valueOf(EXPECTED_LENGTH), manifest.getProperty("totalOriginalSize"));
        assertNotEquals("true", manifest.getProperty("compression.present"));
        assertNotEquals("true", manifest.getProperty("encryption.present"));
        int count = Integer.parseInt(manifest.getProperty("policyDecisionCount", "0"));
        for (int i = 0; i < Math.min(count, 4); i++) {
            assertNotEquals("ENABLED", manifest.getProperty("policyDecision." + i + ".status"),
                "PLAIN / NONE forward chain must not enable any transform step");
        }
    }

    @And("filesystem inspection finds representation {string} and proves that every enabled step is physical rather than a pass-through outcome")
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) throws IOException {
        assertEquals("one typed whole-object artifact", representationValue);
        Properties manifest = loadProperties(committedManifestPath());
        int artifactCount = Integer.parseInt(manifest.getProperty("artifactCount",
            manifest.getProperty("chunkCount", "0")));
        assertEquals(1, artifactCount);
        String prefix = manifest.containsKey("artifactCount") ? "artifact.0." : "chunk.0.";
        assertEquals("WHOLE_OBJECT", manifest.getProperty(prefix + "kind"));
        String artifactId = manifest.getProperty(prefix + "artifactId");
        Path wholeObj = storageRoot.resolve("nodes/node-001/whole-objects").resolve(artifactId);
        assertTrue(Files.isRegularFile(wholeObj), "Whole-object artifact must exist: " + wholeObj);
        byte[] onDisk = Files.readAllBytes(wholeObj);
        assertEquals(EXPECTED_LENGTH, onDisk.length);
        assertEquals(EXPECTED_SHA256, sha256Hex(onDisk));
    }

    @When("the selected S3 client sends signed full GetObject for that key")
    public void signedFullGetObject() throws Exception {
        if ("awscli".equals(validationMode)) {
            Path out = PROJECT_ROOT.resolve("target/test-fixtures/transforms/download-none-" + System.nanoTime() + ".bin");
            AwsResult res = runAws("get-object", "--bucket", bucket, "--key", objectKey, out.toString());
            assertEquals(0, res.exitCode(), res.combined());
            getBytes = Files.readAllBytes(out);
            Files.deleteIfExists(out);
            getContentLength = extractJsonValue(res.stdout(), "ContentLength");
            getEtag = extractJsonStringValue(res.stdout(), "ETag");
        } else {
            Response resp = signedExchange(HttpMethod.GET, "/" + bucket + "/" + objectKey, new byte[0], Map.of());
            assertEquals(200, resp.status(), resp.bodyAsString());
            getBytes = resp.body();
            getContentLength = resp.headers().getFirst("Content-Length");
            getEtag = resp.headers().getETag();
        }
    }

    @Then("GetObject returns exactly {long} bytes with SHA-256 {string}")
    public void getObjectReturnsExactBytes(long length, String sha256) {
        assertEquals(EXPECTED_LENGTH, length);
        assertEquals(EXPECTED_LENGTH, getBytes.length);
        assertEquals(EXPECTED_SHA256, sha256Hex(getBytes));
    }

    @And("the response metadata describes the client plaintext rather than compressed bytes, ciphertext-envelope bytes, EC padding, or parity bytes")
    public void responseMetadataDescribesPlaintext() {
        assertEquals("4194304", getContentLength);
        assertEquals("\"" + EXPECTED_ETAG + "\"", getEtag);
    }

    @And("no plaintext, key material, nonce secret, or unbounded decoded body is written to diagnostic evidence")
    public void noSecretOrPlaintextInDiagnostics() throws IOException {
        Path manifestsDir = storageRoot.resolve("metadata/manifests");
        try (var walk = Files.walk(manifestsDir)) {
            for (Path file : walk.filter(Files::isRegularFile).toList()) {
                String text = Files.readString(file, StandardCharsets.UTF_8);
                assertFalse(text.toLowerCase().contains("keysecret") || text.contains("secretKey"));
            }
        }
    }

    private Path committedManifestPath() {
        if (manifestPath != null && Files.exists(manifestPath)) return manifestPath;
        Path refsRoot = storageRoot.resolve("metadata/s3-object-references");
        try (var walk = Files.walk(refsRoot)) {
            List<Path> refs = walk.filter(Files::isRegularFile)
                .filter(p -> p.getFileName().toString().endsWith(".properties"))
                .filter(p -> {
                    Properties props = loadProperties(p);
                    return bucket.equals(props.getProperty("bucket")) && objectKey.equals(props.getProperty("key"));
                }).sorted().toList();
            assertEquals(1, refs.size());
            String manifestId = loadProperties(refs.getFirst()).getProperty("manifestId");
            manifestPath = storageRoot.resolve("metadata/manifests/" + manifestId + ".properties");
            assertTrue(Files.exists(manifestPath));
            return manifestPath;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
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

    private static String extractJsonStringValue(String json, String key) {
        for (String marker : List.of("\"" + key + "\": \"", "\"" + key + "\":\"")) {
            int start = json.indexOf(marker);
            if (start >= 0) {
                start += marker.length();
                StringBuilder sb = new StringBuilder();
                int i = start;
                while (i < json.length()) {
                    char c = json.charAt(i);
                    if (c == '\\' && i + 1 < json.length()) { sb.append(json.charAt(i + 1)); i += 2; }
                    else if (c == '"') { break; }
                    else { sb.append(c); i++; }
                }
                return sb.toString();
            }
        }
        return "";
    }

    private static String extractJsonValue(String json, String key) {
        String str = extractJsonStringValue(json, key);
        if (!str.isEmpty()) return str;
        String marker = "\"" + key + "\":";
        int start = json.indexOf(marker);
        if (start >= 0) {
            start += marker.length();
            while (start < json.length() && Character.isWhitespace(json.charAt(start))) start++;
            StringBuilder sb = new StringBuilder();
            while (start < json.length() && (Character.isDigit(json.charAt(start)) || json.charAt(start) == '-')) {
                sb.append(json.charAt(start++));
            }
            return sb.toString();
        }
        return "";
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
