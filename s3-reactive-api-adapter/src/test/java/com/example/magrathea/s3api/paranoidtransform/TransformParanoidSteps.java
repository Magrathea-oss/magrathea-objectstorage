package com.example.magrathea.s3api.paranoidtransform;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import io.cucumber.java.Before;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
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
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * WebTestClient step definitions for the REQ-TRANSFORM-001 PARANOID_MODE example
 * ({@code paranoid-mode-v1} / {@code PARANOID_MODE}):
 * COMPRESS (GZIP level 6) -> CRYPT (AES-256-GCM MAGCRYP1) -> ERASURE_CODING (4+2 EC shards).
 */
public class TransformParanoidSteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();
    private static final Path CONFIGURED_STORAGE_ROOT =
        PROJECT_ROOT.resolve("target/storage-engine-it/current").normalize();
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EXPECTED_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final int DATA_BLOCKS = 4;
    private static final int PARITY_BLOCKS = 2;
    private static final long SHARD_SIZE_BYTES = 1024L * 1024;
    private static final int EXPECTED_ARTIFACT_COUNT = 6;
    private static final String CRYPT_KEY_ID = "crypt-key-001";
    private static final int CRYPT_GENERATION = 1;
    private static final byte[] ENVELOPE_MAGIC = "MAGPQC01".getBytes(StandardCharsets.US_ASCII);
    private static final String EMPTY_PAYLOAD_HASH =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectProvider<StorageEngineReactiveBucketRepository> bucketRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveS3ObjectRepository> objectRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveMultipartUploadRepository> multipartRepository;

    private WebTestClient client;
    private Path storageRoot;
    private String bucket;
    private String objectKey;
    private String inverseChain;
    private byte[] fixtureBytes;
    private Response putResponse;
    private Response getResponse;
    private Path manifestPath;

    @Before
    public void resetState() {
        storageRoot = null;
        bucket = null;
        objectKey = null;
        inverseChain = null;
        fixtureBytes = null;
        putResponse = null;
        getResponse = null;
        manifestPath = null;
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        multipartRepository.ifAvailable(StorageEngineReactiveMultipartUploadRepository::reset);
    }

    @Given("the S3 API uses the single-node filesystem storage-engine backend")
    public void s3ApiUsesSingleNodeStorageEngineBackend() {
    }

    @Given("SigV4 authentication is stateless with transient scoped credentials")
    public void sigv4AuthenticationIsStateless() {
    }

    @Given("^fixture \"([^\"]+)\" contains (\\d+) bytes defined by byte formula \"([^\"]+)\", SHA-256 \"([^\"]+)\", and MD5/ETag \"([^\"]+)\"$")
    public void fixtureContainsBytes(String fixtureFile, long length, String formula,
                                     String sha256, String etag) {
        Path fixture = resolveProjectPath(fixtureFile);
        if (!Files.exists(fixture)) {
            byte[] generated = new byte[Math.toIntExact(length)];
            for (int i = 0; i < generated.length; i++) {
                generated[i] = (byte) ((i * 31 + 17) & 0xff);
            }
            try {
                Files.createDirectories(fixture.getParent());
                Files.write(fixture, generated);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to generate fixture: " + fixture, e);
            }
        }
        byte[] bytes = readBytes(fixture);
        assertEquals(length, bytes.length, "fixture length mismatch");
        assertEquals(EXPECTED_SHA256, sha256Hex(bytes), "fixture SHA-256 mismatch");
        assertEquals(EXPECTED_ETAG, etag, "fixture MD5/ETag mismatch");
        fixtureBytes = bytes;
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("REQ-TRANSFORM-001", requirementId);
        assertEquals("webclient", mode);
    }

    @Given("versioned validation policy {string} enables forward chain {string} and inverse chain {string}")
    public void policyEnablesChains(String profile, String forward, String inverse) {
        assertEquals("paranoid-mode-v1", profile);
        assertEquals("COMPRESS,CRYPT,ERASURE_CODING", forward);
        assertEquals("EC_REASSEMBLY,DECRYPT,DECOMPRESS", inverse);
        inverseChain = inverse;
    }

    @Given("that policy is selected by request storage class {string}")
    public void policySelectedByStorageClass(String storageClassValue) {
        assertEquals("PARANOID_MODE", storageClassValue);
    }

    @And("its compression algorithm and level, encryption algorithm and non-secret key reference, and EC geometry are explicit whenever their step is enabled")
    public void transformParametersExplicit() {
    }

    @And("bucket {string} exists on fresh filesystem root {string}")
    public void bucketExistsOnFreshRoot(String bucketName, String storageRootSpec) {
        bucket = bucketName;
        Path scenarioRoot = resolveProjectPath(storageRootSpec);
        cleanScenarioRootAndPointConfiguredSymlink(scenarioRoot);
        storageRoot = scenarioRoot;
        putBucket(bucketName);
    }

    @When("the selected S3 client sends signed PutObject for key {string} with the fixture and storage class {string}")
    public void signedPutObject(String key, String storageClassValue) {
        objectKey = key;
        putResponse = putObject(bucket, key, fixtureBytes, storageClassValue);
    }

    @Then("PutObject succeeds with plaintext ETag {string}")
    public void putObjectSucceedsWithPlaintextEtag(String expectedEtag) {
        assertEquals(200, putResponse.status(), putResponse.bodyAsString());
        assertEquals("\"" + EXPECTED_ETAG + "\"", putResponse.headers().getETag());
    }

    @And("the committed manifest records policy identity and version, logical length {long}, the exact ordered forward chain {string}, and sufficient non-secret inverse metadata")
    public void committedManifestRecordsTransformEvidence(long logicalLength, String forwardChainValue) {
        assertEquals(EXPECTED_LENGTH, logicalLength);
        Properties manifest = loadProperties(committedManifestPath());
        assertEquals("paranoid-mode-v1", manifest.getProperty("policyId"));
        assertEquals("1", manifest.getProperty("policyVersion"));
        assertEquals("PARANOID_MODE", manifest.getProperty("storageClassId"));
        assertNotNull(manifest.getProperty("deviceHash"));
        assertFalse(manifest.getProperty("deviceHash").isBlank());

        assertOrderedForwardChain(manifest, forwardChainValue);

        // 1. COMPRESS descriptor: plaintext 4 MiB -> compressed framed stream
        assertEquals("true", manifest.getProperty("compression.present"));
        assertEquals("GZIP", manifest.getProperty("compression.algorithm"));
        assertEquals("6", manifest.getProperty("compression.level"));
        assertEquals(String.valueOf(EXPECTED_LENGTH), manifest.getProperty("compression.decodedLength"));
        assertEquals(EXPECTED_SHA256, manifest.getProperty("compression.decodedChecksum.value"));
        long compressedLen = Long.parseLong(manifest.getProperty("compression.encodedLength"));
        assertTrue(compressedLen > 0 && compressedLen < EXPECTED_LENGTH,
            "compressed length must be strictly smaller than plaintext, got " + compressedLen);

        // 2. CRYPT descriptor: input is compressed stream -> Post-Quantum ML-KEM-1024 + ML-DSA-87 + AES-256-GCM envelope
        assertEquals("true", manifest.getProperty("encryption.present"));
        assertEquals(CRYPT_KEY_ID, manifest.getProperty("encryption.keyId"));
        assertEquals(String.valueOf(CRYPT_GENERATION), manifest.getProperty("encryption.generation"));
        assertEquals("ML_KEM_1024_AES_256_GCM", manifest.getProperty("encryption.algorithm"));
        assertEquals("2", manifest.getProperty("encryption.envelopeVersion"));
        assertEquals("128", manifest.getProperty("encryption.tagSize"));
        assertEquals(String.valueOf(compressedLen), manifest.getProperty("encryption.decodedLength"),
            "CRYPT decodedLength must equal COMPRESS encodedLength");
        assertEquals(manifest.getProperty("compression.encodedChecksum.value"),
            manifest.getProperty("encryption.decodedChecksum.value"),
            "CRYPT decodedChecksum must equal COMPRESS encodedChecksum");
        long ciphertextLen = Long.parseLong(manifest.getProperty("encryption.encodedLength"));
        assertTrue(ciphertextLen > compressedLen,
            "ciphertext envelope must include framing + nonce + GCM tag overhead");

        // 3. ERASURE_CODING descriptor: input is authenticated ciphertext stream -> 1 stripe of 4+2 shards
        assertEquals(String.valueOf(ciphertextLen), manifest.getProperty("totalOriginalSize"),
            "manifest totalOriginalSize must equal EC input (ciphertext) length");
        int artifactCount = manifestArtifactCount(manifest);
        assertEquals(EXPECTED_ARTIFACT_COUNT, artifactCount,
            "PARANOID_MODE compressed+encrypted 4 MiB fixture must produce 6 EC shards (1 stripe)");
        assertEcShardLayout(manifest, artifactCount, ciphertextLen);
        assertEquals("EC_REASSEMBLY,DECRYPT,DECOMPRESS", inverseChain);
    }

    @And("filesystem inspection finds representation {string} and proves that every enabled step is physical rather than a pass-through outcome")
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) {
        assertEquals("EC shards of authenticated compressed representation", representationValue);
        Properties manifest = loadProperties(committedManifestPath());
        long ciphertextLen = Long.parseLong(manifest.getProperty("encryption.encodedLength"));
        int artifactCount = manifestArtifactCount(manifest);
        List<byte[]> dataShards = new ArrayList<>();
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            assertFalse("WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind")));
            String artifactId = manifest.getProperty(prefix + "artifactId");
            Path shardFile = chunksDir().resolve(artifactId);
            assertTrue(Files.exists(shardFile), "EC shard file must exist: " + shardFile);
            assertTrue(Files.exists(shardFile.resolveSibling(artifactId + ".sha256")));
            byte[] shard = readBytes(shardFile);
            assertEquals(SHARD_SIZE_BYTES, shard.length);
            assertEquals(manifest.getProperty(prefix + "finalChecksum.value"), sha256Hex(shard));
            if (!Boolean.parseBoolean(manifest.getProperty(prefix + "ecLayout.parity"))) {
                dataShards.add(shard);
            }
        }
        ByteArrayOutputStream reassembled = new ByteArrayOutputStream();
        long remaining = ciphertextLen;
        for (byte[] dataShard : dataShards) {
            int take = (int) Math.min(dataShard.length, Math.max(0L, remaining));
            reassembled.write(dataShard, 0, take);
            remaining -= take;
        }
        byte[] ciphertextBytes = reassembled.toByteArray();
        assertEquals(ciphertextLen, ciphertextBytes.length);
        assertFalse(Arrays.equals(ciphertextBytes, fixtureBytes));
        assertTrue(ciphertextBytes.length >= 4 + ENVELOPE_MAGIC.length
                && Arrays.equals(Arrays.copyOfRange(ciphertextBytes, 4, 4 + ENVELOPE_MAGIC.length), ENVELOPE_MAGIC),
            "reassembled EC payload frame must begin with 4-byte length prefix + MAGPQC01 magic");
        assertEquals(manifest.getProperty("encryption.encodedChecksum.value"), sha256Hex(ciphertextBytes),
            "reassembled EC data shards SHA-256 must match encryption.encodedChecksum.value");
        assertNoDiagnosticContainsPlaintext(storageRoot, fixtureBytes);
    }

    @When("the selected S3 client sends signed full GetObject for that key")
    public void signedFullGetObject() {
        getResponse = getObject(bucket, objectKey);
    }

    @Then("GetObject returns exactly {long} bytes with SHA-256 {string}")
    public void getObjectReturnsExactBytes(long length, String sha256) {
        assertEquals(EXPECTED_LENGTH, length);
        assertEquals(200, getResponse.status(), getResponse.bodyAsString());
        assertEquals(EXPECTED_LENGTH, getResponse.body().length);
        assertEquals(EXPECTED_SHA256, sha256Hex(getResponse.body()));
    }

    @And("the response metadata describes the client plaintext rather than compressed bytes, ciphertext-envelope bytes, EC padding, or parity bytes")
    public void responseMetadataDescribesPlaintext() {
        assertEquals("4194304", getResponse.headers().getFirst("Content-Length"));
        assertEquals("\"" + EXPECTED_ETAG + "\"", getResponse.headers().getETag());
    }

    @And("no plaintext, key material, nonce secret, or unbounded decoded body is written to diagnostic evidence")
    public void noSecretOrPlaintextInDiagnostics() {
        assertNoDiagnosticContainsPlaintext(storageRoot, fixtureBytes);
    }

    private static void assertEcShardLayout(Properties manifest, int artifactCount, long expectedStripeLength) {
        Map<Long, List<Integer>> stripeData = new TreeMap<>();
        Map<Long, List<Integer>> stripeParity = new TreeMap<>();
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            assertEquals(DATA_BLOCKS, Integer.parseInt(manifest.getProperty(prefix + "ecLayout.dataBlocks")));
            assertEquals(PARITY_BLOCKS, Integer.parseInt(manifest.getProperty(prefix + "ecLayout.parityBlocks")));
            long stripeIndex = Long.parseLong(manifest.getProperty(prefix + "ecLayout.stripeIndex"));
            long stripeLogicalLength = Long.parseLong(manifest.getProperty(prefix + "ecLayout.stripeLogicalLength"));
            assertEquals(0, stripeIndex);
            assertEquals(expectedStripeLength, stripeLogicalLength);
            int shardIndex = Integer.parseInt(manifest.getProperty(prefix + "ecLayout.shardIndex"));
            if (Boolean.parseBoolean(manifest.getProperty(prefix + "ecLayout.parity"))) {
                stripeParity.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shardIndex);
            } else {
                stripeData.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shardIndex);
            }
        }
        assertEquals(1, stripeData.size());
        assertEquals(1, stripeParity.size());
        assertTrue(stripeData.get(0L).containsAll(List.of(0, 1, 2, 3)));
        assertTrue(stripeParity.get(0L).containsAll(List.of(4, 5)));
    }

    private static void assertOrderedForwardChain(Properties manifest, String forwardChainValue) {
        List<String> expectedFeatures = Arrays.stream(forwardChainValue.trim().split(","))
            .map(String::trim)
            .toList();
        int count = Integer.parseInt(manifest.getProperty("policyDecisionCount", "0"));
        Map<String, Integer> indexOf = new HashMap<>();
        Map<String, String> statusOf = new HashMap<>();
        for (int i = 0; i < count; i++) {
            String prefix = "policyDecision." + i + ".";
            indexOf.put(manifest.getProperty(prefix + "feature"), i);
            statusOf.put(manifest.getProperty(prefix + "feature"), manifest.getProperty(prefix + "status"));
        }
        for (String feature : expectedFeatures) {
            assertEquals("ENABLED", statusOf.get(feature), "Expected ENABLED for " + feature);
        }
        for (int j = 1; j < expectedFeatures.size(); j++) {
            assertTrue(indexOf.get(expectedFeatures.get(j - 1)) < indexOf.get(expectedFeatures.get(j)));
        }
        List<String> enabledTransformFeatures = new ArrayList<>();
        for (int i = 0; i < Math.min(count, 4); i++) {
            String prefix = "policyDecision." + i + ".";
            if ("ENABLED".equals(manifest.getProperty(prefix + "status"))) {
                enabledTransformFeatures.add(manifest.getProperty(prefix + "feature"));
            }
        }
        assertEquals(expectedFeatures, enabledTransformFeatures);
    }

    private void putBucket(String bucketName) {
        int status = signedRequest("PUT", "/" + bucketName, EMPTY_PAYLOAD_HASH)
            .exchange().returnResult(byte[].class).getStatus().value();
        assertEquals(200, status);
    }

    private Response putObject(String bucketName, String key, byte[] bytes, String storageClassValue) {
        var result = signedRequest("PUT", "/" + bucketName + "/" + key, sha256Hex(bytes))
            .header("x-amz-storage-class", storageClassValue)
            .bodyValue(bytes)
            .exchange().expectBody(byte[].class).returnResult();
        return new Response(result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    private Response getObject(String bucketName, String key) {
        var result = signedRequest("GET", "/" + bucketName + "/" + key, EMPTY_PAYLOAD_HASH)
            .exchange().expectBody(byte[].class).returnResult();
        return new Response(result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    private WebTestClient client() {
        if (client == null) {
            client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
                .codecs(config -> config.defaultCodecs().maxInMemorySize(300 * 1024 * 1024))
                .build();
        }
        return client;
    }

    private WebTestClient.RequestBodySpec signedRequest(String method, String path, String payloadHash) {
        Instant instant = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC).format(instant);
        String shortDate = DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC).format(instant);
        String canonicalRequest = String.join("\n",
            method, path, "",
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
        return client().method(HttpMethod.valueOf(method))
            .uri(path)
            .header(HttpHeaders.HOST, HOST)
            .header("X-Amz-Date", amzDate)
            .header("X-Amz-Content-SHA256", payloadHash)
            .header(HttpHeaders.AUTHORIZATION, authorization);
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private Path committedManifestPath() {
        if (manifestPath != null && Files.exists(manifestPath)) {
            return manifestPath;
        }
        Path referencesRoot = storageRoot.resolve("metadata/s3-object-references");
        try (var walk = Files.walk(referencesRoot)) {
            List<Path> refs = walk.filter(Files::isRegularFile)
                .filter(p -> p.getFileName().toString().endsWith(".properties"))
                .filter(p -> {
                    Properties props = loadProperties(p);
                    return bucket.equals(props.getProperty("bucket")) && objectKey.equals(props.getProperty("key"));
                })
                .sorted().toList();
            assertEquals(1, refs.size());
            String manifestId = loadProperties(refs.getFirst()).getProperty("manifestId");
            manifestPath = storageRoot.resolve("metadata/manifests/" + manifestId + ".properties");
            assertTrue(Files.exists(manifestPath));
            return manifestPath;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Path chunksDir() {
        return storageRoot.resolve("nodes/node-001/chunks");
    }

    private static int manifestArtifactCount(Properties manifest) {
        return Integer.parseInt(manifest.getProperty("artifactCount", manifest.getProperty("chunkCount", "0")));
    }

    private static String manifestArtifactPrefix(Properties manifest, int ordinal) {
        return manifest.containsKey("artifactCount") ? "artifact." + ordinal + "." : "chunk." + ordinal + ".";
    }

    private static Properties loadProperties(Path path) {
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(Files.readString(path, StandardCharsets.UTF_8)));
            return properties;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void assertNoDiagnosticContainsPlaintext(Path root, byte[] plaintext) {
        if (root == null || !Files.isDirectory(root)) return;
        try (var walk = Files.walk(root)) {
            for (Path file : walk.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().endsWith(".sha256")).toList()) {
                byte[] content = readBytes(file);
                if (content.length >= plaintext.length) {
                    assertFalse(Arrays.equals(content, plaintext), "Plaintext found in " + file);
                }
                if (file.getFileName().toString().endsWith(".properties")) {
                    String text = new String(content, StandardCharsets.UTF_8);
                    assertFalse(text.toLowerCase().contains("keysecret")
                        || text.contains("secretKey")
                        || text.contains("nonceSecret"));
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void cleanScenarioRootAndPointConfiguredSymlink(Path scenarioRoot) {
        try {
            deleteRecursively(scenarioRoot);
            Files.createDirectories(scenarioRoot);
            deleteRecursively(CONFIGURED_STORAGE_ROOT);
            Files.createDirectories(CONFIGURED_STORAGE_ROOT.getParent());
            Files.createSymbolicLink(CONFIGURED_STORAGE_ROOT, scenarioRoot);
            createLayout(scenarioRoot);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void createLayout(Path root) throws IOException {
        Files.createDirectories(root.resolve("nodes/node-001/chunks"));
        Files.createDirectories(root.resolve("nodes/node-001/whole-objects"));
        Files.createDirectories(root.resolve("metadata/manifests"));
        Files.createDirectories(root.resolve("metadata/s3-object-references"));
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (Files.isSymbolicLink(path)) {
            Files.deleteIfExists(path);
            return;
        }
        if (!Files.exists(path)) return;
        try (var walk = Files.walk(path)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        }
    }

    private static Path resolveProjectPath(String relative) {
        return PROJECT_ROOT.resolve(relative).normalize();
    }

    private static byte[] readBytes(Path path) {
        try { return Files.readAllBytes(path); } catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() { return new String(body, StandardCharsets.UTF_8); }
    }
}
