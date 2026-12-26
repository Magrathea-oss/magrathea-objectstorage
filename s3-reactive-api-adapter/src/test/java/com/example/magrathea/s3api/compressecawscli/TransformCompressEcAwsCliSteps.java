package com.example.magrathea.s3api.compressecawscli;

import io.cucumber.java.Before;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.junit.jupiter.api.Assumptions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * AWS CLI step definitions for the REQ-TRANSFORM-001 COMPRESS+EC example
 * ({@code transform-compress-ec-v1} / {@code TRANSFORM_COMPRESS_EC}).
 *
 * <p>This runner executes the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * COMPRESS+EC row via {@code aws s3api} against a real HTTP server (RANDOM_PORT) started by
 * {@link TransformCompressEcAwsCliCucumberConfig}. The AWS CLI signs each request with transient
 * scoped credentials, so this is the SigV4-signed validation mode. It verifies the committed
 * manifest's non-secret COMPRESS descriptor and explicit 4+2 EC shard layout and a physical
 * compressed-erasure-coded representation (EC shards of the compressed framed GZIP representation,
 * never pass-through) on the filesystem, exactly as the WebTestClient companion runner does.
 */
public class TransformCompressEcAwsCliSteps {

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
    private static final int EXPECTED_FRAME_COUNT = 64;
    private static final long AWS_CLI_TIMEOUT_SECONDS = 120;

    private static final AwsCliPreflight AWS_CLI_PREFLIGHT = checkAwsCliPreflight();

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectProvider<StorageEngineReactiveBucketRepository> bucketRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveS3ObjectRepository> objectRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveMultipartUploadRepository> multipartRepository;

    private Path storageRoot;
    private String bucket;
    private String objectKey;
    private String validationMode;
    private String policyProfile;
    private String storageClass;
    private String forwardChain;
    private String inverseChain;
    private String representation;
    private String fixturePath;
    private long fixtureLength;
    private Path manifestPath;
    private AwsResult putResult;
    private byte[] downloadedBytes;
    private String getObjectMetadata;

    @Before
    public void resetStateAndCheckAwsCli() {
        storageRoot = null;
        bucket = null;
        objectKey = null;
        validationMode = null;
        policyProfile = null;
        storageClass = null;
        forwardChain = null;
        inverseChain = null;
        representation = null;
        fixturePath = null;
        fixtureLength = 0;
        manifestPath = null;
        putResult = null;
        downloadedBytes = null;
        getObjectMetadata = null;
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        multipartRepository.ifAvailable(StorageEngineReactiveMultipartUploadRepository::reset);
        Assumptions.assumeTrue(AWS_CLI_PREFLIGHT.available(), AWS_CLI_PREFLIGHT.reason());
    }

    // ── Background ─────────────────────────────────────────────────────────────

    @Given("the S3 API uses the single-node filesystem storage-engine backend")
    public void s3ApiUsesSingleNodeStorageEngineBackend() {
        // storage-engine profile active; all S3 operations flow through the filesystem backend.
    }

    @Given("SigV4 authentication is stateless with transient scoped credentials")
    public void sigv4AuthenticationIsStateless() {
        // The AWS CLI signs each s3api request with transient scoped credentials.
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
        for (int i = 0; i < bytes.length; i++) {
            assertEquals((byte) ((i * 31 + 17) & 0xff), bytes[i],
                "fixture byte formula mismatch at offset " + i);
        }
        fixturePath = fixture.toString();
        fixtureLength = length;
    }

    // ── Scenario setup ─────────────────────────────────────────────────────────

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("REQ-TRANSFORM-001", requirementId,
            "this runner executes the REQ-TRANSFORM-001 COMPRESS+EC example");
        validationMode = mode;
    }

    @Given("versioned validation policy {string} enables forward chain {string} and inverse chain {string}")
    public void policyEnablesChains(String profile, String forward, String inverse) {
        policyProfile = profile;
        forwardChain = forward;
        inverseChain = inverse;
        assertEquals("transform-compress-ec-v1", profile,
            "this runner executes the transform-compress-ec-v1 example");
        assertEquals("COMPRESS,ERASURE_CODING", forward, "forward chain mismatch");
        assertEquals("EC_REASSEMBLY,DECOMPRESS", inverse, "inverse chain mismatch");
    }

    @Given("that policy is selected by request storage class {string}")
    public void policySelectedByStorageClass(String storageClassValue) {
        storageClass = storageClassValue;
        assertEquals("TRANSFORM_COMPRESS_EC", storageClassValue, "storage class mismatch");
    }

    @And("its compression algorithm and level, encryption algorithm and non-secret key reference, and EC geometry are explicit whenever their step is enabled")
    public void transformParametersExplicit() {
        // Compression enabled GZIP level 6, encryption disabled, erasure coding enabled
        // 4 data + 2 parity one-MiB shards. Asserted against the committed manifest and
        // physical artifact; never inferred from the storage-class name.
    }

    @And("bucket {string} exists on fresh filesystem root {string}")
    public void bucketExistsOnFreshRoot(String bucketName, String storageRootSpec) throws Exception {
        bucket = bucketName;
        Path scenarioRoot = resolveProjectPath(storageRootSpec);
        cleanScenarioRootAndPointConfiguredSymlink(scenarioRoot);
        storageRoot = scenarioRoot;
        createBucket(bucketName);
    }

    @When("the selected S3 client sends signed PutObject for key {string} with the fixture and storage class {string}")
    public void signedPutObject(String key, String storageClassValue) throws Exception {
        objectKey = key;
        assertNotNull(fixturePath, "fixture must be loaded before PutObject");
        putResult = runAws("put-object", "--bucket", bucket, "--key", key,
            "--body", fixturePath, "--storage-class", storageClassValue);
        assertEquals(0, putResult.exitCode(),
            "put-object should succeed: " + putResult.combined());
    }

    @Then("PutObject succeeds with plaintext ETag {string}")
    public void putObjectSucceedsWithPlaintextEtag(String expectedEtag) {
        assertEquals(0, putResult.exitCode(), "PutObject must succeed");
        String etag = extractJsonStringValue(putResult.stdout(), "ETag");
        assertEquals("\"" + EXPECTED_ETAG + "\"", etag,
            "PutObject ETag must be the plaintext MD5 ETag");
    }

    @And("the committed manifest records policy identity and version, logical length {long}, the exact ordered forward chain {string}, and sufficient non-secret inverse metadata")
    public void committedManifestRecordsTransformEvidence(long logicalLength,
                                                          String forwardChainValue) {
        assertEquals(EXPECTED_LENGTH, logicalLength, "scenario logical length mismatch");
        Properties manifest = loadProperties(committedManifestPath());
        assertEquals("transform-compress-ec-v1", manifest.getProperty("policyId"),
            "manifest must record the declared policy identity (policyId)");
        assertEquals("1", manifest.getProperty("policyVersion"),
            "manifest must record the declared policy version");
        assertEquals("TRANSFORM_COMPRESS_EC", manifest.getProperty("storageClassId"),
            "manifest must record the TRANSFORM_COMPRESS_EC storage class");
        assertNotNull(manifest.getProperty("deviceHash"),
            "manifest must record a non-empty policy configuration fingerprint (deviceHash)");
        assertFalse(manifest.getProperty("deviceHash").isBlank(), "deviceHash must not be blank");
        long compressedLength = Long.parseLong(manifest.getProperty("compression.encodedLength"));
        assertTrue(compressedLength > 0 && compressedLength < EXPECTED_LENGTH,
            "compressed encoded length must be strictly between 0 and logical length, got " + compressedLength);
        assertEquals(String.valueOf(compressedLength), manifest.getProperty("totalOriginalSize"),
            "manifest totalOriginalSize must equal the EC input (compressed) length");
        // Exact ordered forward chain COMPRESS,ERASURE_CODING via the committed policy decisions:
        // COMPRESS must be ENABLED at its exact decision index (1) and ERASURE_CODING at its exact
        // decision index (3), in that exact order — never an unordered membership search.
        assertOrderedForwardChain(manifest, forwardChainValue);
        assertEquals("true", manifest.getProperty("compression.present"),
            "manifest must record a non-secret COMPRESS descriptor");
        assertEquals("GZIP", manifest.getProperty("compression.algorithm"),
            "descriptor algorithm must be GZIP");
        assertEquals("6", manifest.getProperty("compression.level"),
            "descriptor must record the actual JDK applied GZIP level 6");
        assertEquals(String.valueOf(EXPECTED_LENGTH), manifest.getProperty("compression.decodedLength"),
            "descriptor decoded length must equal the logical length");
        assertEquals("SHA256", manifest.getProperty("compression.decodedChecksum.algorithm"));
        assertEquals(EXPECTED_SHA256, manifest.getProperty("compression.decodedChecksum.value"),
            "descriptor decoded SHA-256 must match the plaintext");
        assertNotNull(manifest.getProperty("compression.encodedChecksum.value"),
            "descriptor must record the encoded-side SHA-256");
        assertNotNull(manifest.getProperty("compression.frameDecodedLimit"),
            "descriptor must record the per-frame decoded limit");
        assertNotNull(manifest.getProperty("compression.maxExpansionBytes"),
            "descriptor must record the configured maximum expansion bound");
        assertEquals(String.valueOf(EXPECTED_FRAME_COUNT), manifest.getProperty("compression.frameCount"),
            "descriptor must record the frame count");
        int artifactCount = manifestArtifactCount(manifest);
        assertEquals(EXPECTED_ARTIFACT_COUNT, artifactCount,
            "manifest must record exactly 6 EC shards for the compressed stream (1 stripe)");
        assertEcShardLayout(manifest, artifactCount, compressedLength);
        assertTrue(inverseChain.startsWith("EC_REASSEMBLY"),
            "inverse chain must begin with EC_REASSEMBLY for the COMPRESS+EC example");
        assertTrue(inverseChain.endsWith("DECOMPRESS"),
            "inverse chain must end with DECOMPRESS for the COMPRESS+EC example");
    }

    private static void assertEcShardLayout(Properties manifest, int artifactCount, long expectedStripeLength) {
        Map<Long, List<Integer>> stripeDataShards = new TreeMap<>();
        Map<Long, List<Integer>> stripeParityShards = new TreeMap<>();
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            String kind = manifest.getProperty(prefix + "kind");
            assertTrue("EC_DATA_SHARD".equals(kind) || "EC_PARITY_SHARD".equals(kind),
                "manifest artifact " + i + " must be an EC shard, got " + kind);
            assertEquals(DATA_BLOCKS, Integer.parseInt(manifest.getProperty(prefix + "ecLayout.dataBlocks")),
                "ecLayout dataBlocks must be 4");
            assertEquals(PARITY_BLOCKS, Integer.parseInt(manifest.getProperty(prefix + "ecLayout.parityBlocks")),
                "ecLayout parityBlocks must be 2");
            long stripeIndex = Long.parseLong(manifest.getProperty(prefix + "ecLayout.stripeIndex"));
            long stripeLogicalLength = Long.parseLong(manifest.getProperty(prefix + "ecLayout.stripeLogicalLength"));
            assertEquals(0, stripeIndex,
                "ecLayout stripeIndex must be 0 for the single-stripe compressed stream");
            assertEquals(expectedStripeLength, stripeLogicalLength,
                "stripe0 stripeLogicalLength must match compression.encodedLength");
            int shardIndex = Integer.parseInt(manifest.getProperty(prefix + "ecLayout.shardIndex"));
            boolean parity = Boolean.parseBoolean(manifest.getProperty(prefix + "ecLayout.parity"));
            if (parity) {
                assertTrue(shardIndex >= DATA_BLOCKS, "parity shard index must be >= k=4");
                stripeParityShards.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shardIndex);
            } else {
                assertTrue(shardIndex < DATA_BLOCKS, "data shard index must be < k=4");
                stripeDataShards.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shardIndex);
            }
            assertNotNull(manifest.getProperty(prefix + "finalChecksum.value"),
                "manifest must record a committed shard SHA-256");
            assertEquals("SHA256", manifest.getProperty(prefix + "finalChecksum.algorithm"),
                "shard checksum algorithm must be SHA256");
        }
        assertEquals(1, stripeDataShards.size(), "manifest must record 1 EC stripe");
        assertEquals(1, stripeParityShards.size(), "manifest must record parity for 1 EC stripe");
        for (List<Integer> data : stripeDataShards.values()) {
            assertEquals(DATA_BLOCKS, data.size(),
                "each stripe must record exactly k=4 data shards");
            assertTrue(data.containsAll(List.of(0, 1, 2, 3)),
                "data shard indices 0..3 must be present");
        }
        for (List<Integer> parity : stripeParityShards.values()) {
            assertEquals(PARITY_BLOCKS, parity.size(),
                "each stripe must record exactly m=2 parity shards");
            assertTrue(parity.containsAll(List.of(4, 5)),
                "parity shard indices 4..5 must be present");
        }
    }

    @And("filesystem inspection finds representation {string} and proves that every enabled step is physical rather than a pass-through outcome")
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) throws Exception {
        representation = representationValue;
        assertEquals("EC shards of the compressed representation", representationValue,
            "representation mismatch");
        Properties manifest = loadProperties(committedManifestPath());
        int artifactCount = manifestArtifactCount(manifest);
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            assertFalse("WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind")),
                "COMPRESS+EC object must not be a pass-through whole-object artifact");
        }
        List<byte[]> dataShards = new ArrayList<>();
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            String artifactId = manifest.getProperty(prefix + "artifactId");
            Path shardFile = chunksDir().resolve(artifactId);
            assertTrue(Files.exists(shardFile), "EC shard file must exist: " + shardFile);
            Path checksumFile = shardFile.resolveSibling(artifactId + ".sha256");
            assertTrue(Files.exists(checksumFile), "EC shard checksum sidecar must exist");
            byte[] shard = readBytes(shardFile);
            assertEquals(SHARD_SIZE_BYTES, shard.length,
                "EC shard stored length must be exactly 1 MiB");
            assertEquals(manifest.getProperty(prefix + "finalChecksum.value"),
                sha256Hex(shard),
                "EC shard file SHA-256 must match the committed checksum");
            boolean parity = Boolean.parseBoolean(manifest.getProperty(prefix + "ecLayout.parity"));
            if (!parity) {
                dataShards.add(shard);
            }
        }
        long compressedLength = Long.parseLong(manifest.getProperty("compression.encodedLength"));
        ByteArrayOutputStream compressedFramed = new ByteArrayOutputStream();
        long stripeLogicalLength = compressedLength;
        for (byte[] dataShard : dataShards) {
            int take = (int) Math.min(dataShard.length, Math.max(0L, stripeLogicalLength));
            compressedFramed.write(dataShard, 0, take);
            stripeLogicalLength -= take;
        }
        byte[] compressedBytes = compressedFramed.toByteArray();
        assertEquals(compressedLength, compressedBytes.length,
            "reassembled compressed stream length must match compression.encodedLength");
        byte[] fixtureBytes = readBytes(Path.of(fixturePath));
        assertFalse(java.util.Arrays.equals(compressedBytes, fixtureBytes),
            "reassembled stream must not be the raw plaintext (COMPRESS pass-through)");
        assertEquals("SHA256", manifest.getProperty("compression.encodedChecksum.algorithm"));
        assertEquals(sha256Hex(compressedBytes),
            manifest.getProperty("compression.encodedChecksum.value"),
            "descriptor COMPRESS encoded SHA-256 must match the reassembled compressed stream");
        int frameCount = Integer.parseInt(manifest.getProperty("compression.frameCount"));
        byte[] plaintext = decodeFramedGzip(compressedBytes, frameCount);
        assertEquals(EXPECTED_LENGTH, plaintext.length,
            "decoded plaintext length must be 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(plaintext),
            "decoded plaintext SHA-256 must match the fixture");
        assertEquals(manifest.getProperty("compression.decodedChecksum.value"),
            sha256Hex(plaintext),
            "plaintext SHA-256 must equal COMPRESS decodedChecksum");
        assertNoDiagnosticContainsPlaintext(storageRoot);
    }

    @When("the selected S3 client sends signed full GetObject for that key")
    public void signedFullGetObject() throws Exception {
        Path out = PROJECT_ROOT.resolve("target/test-fixtures/transforms/download-" + System.nanoTime() + ".bin");
        AwsResult result = runAws("get-object", "--bucket", bucket, "--key", objectKey,
            out.toString());
        assertEquals(0, result.exitCode(), "get-object should succeed: " + result.combined());
        getObjectMetadata = result.stdout();
        downloadedBytes = Files.exists(out) ? readBytes(out) : new byte[0];
        try {
            Files.deleteIfExists(out);
        } catch (IOException ignored) {
        }
    }

    @Then("GetObject returns exactly {long} bytes with SHA-256 {string}")
    public void getObjectReturnsExactBytes(long length, String sha256) {
        assertEquals(EXPECTED_LENGTH, length, "scenario length mismatch");
        assertEquals(EXPECTED_LENGTH, downloadedBytes.length,
            "GetObject body length must be exactly 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(downloadedBytes),
            "GetObject body SHA-256 must match the committed plaintext");
    }

    @And("the response metadata describes the client plaintext rather than compressed bytes, ciphertext-envelope bytes, EC padding, or parity bytes")
    public void responseMetadataDescribesPlaintext() {
        String contentLength = extractJsonValue(getObjectMetadata, "ContentLength");
        assertEquals("4194304", contentLength,
            "response Content-Length must describe the plaintext length");
        String etag = extractJsonStringValue(getObjectMetadata, "ETag");
        assertEquals("\"" + EXPECTED_ETAG + "\"", etag,
            "response ETag must be the plaintext MD5 ETag");
    }

    @And("no plaintext, key material, nonce secret, or unbounded decoded body is written to diagnostic evidence")
    public void noSecretOrPlaintextInDiagnostics() {
        assertNoDiagnosticContainsPlaintext(storageRoot);
    }

    // ── AWS CLI helpers ────────────────────────────────────────────────────────

    private void createBucket(String bucketName) throws Exception {
        AwsResult result = runAws("create-bucket", "--bucket", bucketName);
        assertEquals(0, result.exitCode(),
            "create-bucket should succeed: " + result.combined());
    }

    private AwsResult runAws(String... args) throws Exception {
        List<String> command = new ArrayList<>();
        command.add("aws");
        command.add("--endpoint-url");
        command.add("http://localhost:" + port);
        command.add("s3api");
        command.addAll(Arrays.asList(args));
        ProcessBuilder pb = new ProcessBuilder(command);
        Map<String, String> env = pb.environment();
        env.putIfAbsent("AWS_ACCESS_KEY_ID", "test");
        env.putIfAbsent("AWS_SECRET_ACCESS_KEY", "test");
        env.putIfAbsent("AWS_DEFAULT_REGION", "us-east-1");
        env.putIfAbsent("AWS_EC2_METADATA_DISABLED", "true");
        Process process = pb.start();
        CompletableFuture<String> stdoutFuture =
            CompletableFuture.supplyAsync(() -> readStream(process.getInputStream()));
        CompletableFuture<String> stderrFuture =
            CompletableFuture.supplyAsync(() -> readStream(process.getErrorStream()));
        boolean finished = process.waitFor(AWS_CLI_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
            fail("AWS CLI timed out after " + AWS_CLI_TIMEOUT_SECONDS + "s: " + String.join(" ", command));
        }
        return new AwsResult(process.exitValue(), stdoutFuture.join(), stderrFuture.join());
    }

    private static String readStream(InputStream stream) {
        try (stream) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String extractJsonValue(String json, String key) {
        for (String marker : List.of("\"" + key + "\": \"", "\"" + key + "\":\"")) {
            int start = json.indexOf(marker);
            if (start >= 0) {
                start += marker.length();
                StringBuilder sb = new StringBuilder();
                int i = start;
                while (i < json.length()) {
                    char c = json.charAt(i);
                    if (c == '\\' && i + 1 < json.length()) {
                        sb.append(json.charAt(i + 1));
                        i += 2;
                    } else if (c == '"') {
                        break;
                    } else {
                        sb.append(c);
                        i++;
                    }
                }
                return sb.toString();
            }
        }
        String marker = "\"" + key + "\":";
        int start = json.indexOf(marker);
        if (start >= 0) {
            start += marker.length();
            while (start < json.length() && (json.charAt(start) == ' ' || json.charAt(start) == '\t')) {
                start++;
            }
            StringBuilder sb = new StringBuilder();
            int i = start;
            while (i < json.length() && (Character.isDigit(json.charAt(i))
                    || json.charAt(i) == '.' || json.charAt(i) == '-')) {
                sb.append(json.charAt(i));
                i++;
            }
            return sb.toString();
        }
        return "";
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
                    if (c == '\\' && i + 1 < json.length()) {
                        sb.append(json.charAt(i + 1));
                        i += 2;
                    } else if (c == '"') {
                        break;
                    } else {
                        sb.append(c);
                        i++;
                    }
                }
                return sb.toString();
            }
        }
        return "";
    }

    private static AwsCliPreflight checkAwsCliPreflight() {
        try {
            Process process = new ProcessBuilder("aws", "--version").start();
            boolean finished = process.waitFor(10, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                return new AwsCliPreflight(false,
                    "AWS CLI preflight failed: `aws --version` timed out");
            }
            String out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            String err = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            if (process.exitValue() != 0) {
                return new AwsCliPreflight(false,
                    "AWS CLI preflight failed: exit " + process.exitValue() + " " + out + err);
            }
            return new AwsCliPreflight(true, (out + err).trim());
        } catch (IOException e) {
            return new AwsCliPreflight(false,
                "AWS CLI binary not on PATH: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new AwsCliPreflight(false, "AWS CLI preflight interrupted");
        }
    }

    // ── Manifest / filesystem helpers ──────────────────────────────────────────

    private Path committedManifestPath() {
        if (manifestPath != null && Files.exists(manifestPath)) {
            return manifestPath;
        }
        List<Path> references = referenceFilesFor(bucket, objectKey);
        assertEquals(1, references.size(),
            "expected one S3 object reference for " + bucket + "/" + objectKey);
        Properties reference = loadProperties(references.getFirst());
        String manifestId = reference.getProperty("manifestId");
        assertNotNull(manifestId, "object reference must record a manifestId");
        manifestPath = storageRoot.resolve("metadata/manifests/" + manifestId + ".properties");
        assertTrue(Files.exists(manifestPath), "committed manifest should exist: " + manifestPath);
        return manifestPath;
    }

    private List<Path> referenceFilesFor(String bucketName, String key) {
        Path referencesRoot = storageRoot.resolve("metadata/s3-object-references");
        if (!Files.isDirectory(referencesRoot)) {
            return List.of();
        }
        try (var walk = Files.walk(referencesRoot)) {
            return walk
                .filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".properties"))
                .filter(path -> {
                    Properties properties = loadProperties(path);
                    return bucketName.equals(properties.getProperty("bucket"))
                        && key.equals(properties.getProperty("key"));
                })
                .sorted()
                .toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Path chunksDir() {
        return storageRoot.resolve("nodes/node-001/chunks");
    }

    private static void assertOrderedForwardChain(Properties manifest, String forwardChainValue) {
        // The forward chain parameter is the authoritative ordered chain from the shared feature
        // (e.g. "COMPRESS,ERASURE_CODING"). The committed policy decisions are recorded in
        // plan-step order at fixed indices (DEDUP=0, COMPRESS=1, CRYPT=2, ERASURE_CODING=3,
        // REPLICATION=4, STORE=5), so the exact ordered chain must appear at those exact indices
        // in order — COMPRESS (index 1) then ERASURE_CODING (index 3) — never an unordered search.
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
        // Every expected feature must be recorded as ENABLED at its exact decision index.
        for (String feature : expectedFeatures) {
            assertTrue(indexOf.containsKey(feature),
                "manifest must record a policy decision for " + feature);
            assertEquals("ENABLED", statusOf.get(feature),
                "manifest must record " + feature + " as ENABLED at its exact decision index "
                    + indexOf.get(feature));
        }
        // The exact ordered chain: committed decision indices strictly increase in chain order,
        // so COMPRESS (index 1) is recorded before ERASURE_CODING (index 3).
        for (int j = 1; j < expectedFeatures.size(); j++) {
            assertTrue(indexOf.get(expectedFeatures.get(j - 1)) < indexOf.get(expectedFeatures.get(j)),
                "manifest must record the exact ordered forward chain " + forwardChainValue
                    + " at increasing decision indices");
        }
        // Exactness: among the forward-transform decisions (DEDUP, COMPRESS, CRYPT,
        // ERASURE_CODING at indices 0..3), the ENABLED ones in index order must exactly equal the
        // expected chain — no extra or interposed enabled transform step (CRYPT stays DISABLED).
        List<String> enabledTransformFeatures = new ArrayList<>();
        for (int i = 0; i < Math.min(count, 4); i++) {
            String prefix = "policyDecision." + i + ".";
            if ("ENABLED".equals(manifest.getProperty(prefix + "status"))) {
                enabledTransformFeatures.add(manifest.getProperty(prefix + "feature"));
            }
        }
        assertEquals(expectedFeatures, enabledTransformFeatures,
            "committed enabled forward-transform decisions must exactly equal the ordered chain "
                + forwardChainValue);
    }

    private void assertNoDiagnosticContainsPlaintext(Path root) {
        if (root == null || !Files.isDirectory(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            List<Path> files = walk.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().endsWith(".sha256"))
                .toList();
            for (Path file : files) {
                byte[] content = readBytes(file);
                if (content.length == fixtureLength && content.length > 0) {
                    assertFalse(java.util.Arrays.equals(content,
                            readBytes(Path.of(fixturePath))),
                        "diagnostic artifact must not contain the raw plaintext: " + file);
                }
                if (file.getFileName().toString().endsWith(".properties")) {
                    String text = new String(content, StandardCharsets.UTF_8);
                    assertFalse(text.toLowerCase().contains("keysecret")
                        || text.contains("secretKey")
                        || text.contains("nonceSecret"),
                        "committed metadata must not embed secret/key material: " + file);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] decodeFramedGzip(byte[] framed, int frameCount) {
        try {
            ByteArrayOutputStream decoded = new ByteArrayOutputStream();
            int offset = 0;
            int frames = 0;
            while (offset < framed.length) {
                int encodedLength = ((framed[offset] & 0xff) << 24)
                    | ((framed[offset + 1] & 0xff) << 16)
                    | ((framed[offset + 2] & 0xff) << 8)
                    | (framed[offset + 3] & 0xff);
                offset += 4;
                assertTrue(encodedLength >= 0 && offset + encodedLength <= framed.length,
                    "framed member length out of bounds");
                byte[] member = Arrays.copyOfRange(framed, offset, offset + encodedLength);
                assertEquals((byte) 0x1f, member[0], "first GZIP magic byte");
                assertEquals((byte) 0x8b, member[1], "second GZIP magic byte");
                decoded.write(gunzip(member));
                offset += encodedLength;
                frames++;
            }
            assertEquals(frameCount, frames, "decoded frame count must match the descriptor");
            return decoded.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("framed GZIP decode failed", e);
        }
    }

    private static byte[] gunzip(byte[] member) throws IOException {
        try (var in = new java.util.zip.GZIPInputStream(new java.io.ByteArrayInputStream(member))) {
            return in.readAllBytes();
        }
    }

    private static int manifestArtifactCount(Properties manifest) {
        return Integer.parseInt(manifest.getProperty(
            "artifactCount", manifest.getProperty("chunkCount", "0")));
    }

    private static String manifestArtifactPrefix(Properties manifest, int ordinal) {
        return manifest.containsKey("artifactCount")
            ? "artifact." + ordinal + "."
            : "chunk." + ordinal + ".";
    }

    private static Properties loadProperties(Path path) {
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(readString(path)));
            return properties;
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
            createClusterLayout(CONFIGURED_STORAGE_ROOT);
            createClusterLayout(scenarioRoot);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to prepare scenario storage root", e);
        }
    }

    private static void createClusterLayout(Path root) throws IOException {
        Files.createDirectories(root.resolve("nodes/node-001/chunks"));
        Files.createDirectories(root.resolve("nodes/node-001/whole-objects"));
        Files.createDirectories(root.resolve("devices/bucket"));
        Files.createDirectories(root.resolve("devices/dedup"));
        Files.createDirectories(root.resolve("metadata/manifests"));
        Files.createDirectories(root.resolve("metadata/content-address-index"));
        Files.createDirectories(root.resolve("metadata/s3-object-references"));
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (path == null || (!Files.exists(path) && !Files.isSymbolicLink(path))) {
            return;
        }
        if (Files.isSymbolicLink(path) || Files.isRegularFile(path)) {
            Files.deleteIfExists(path);
            return;
        }
        try (var walk = Files.walk(path)) {
            List<Path> paths = walk.sorted(Comparator.reverseOrder()).toList();
            for (Path current : paths) {
                Files.deleteIfExists(current);
            }
        }
    }

    private static Path resolveProjectPath(String path) {
        return PROJECT_ROOT.resolve(path).normalize();
    }

    private static byte[] readBytes(Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String readString(Path path) {
        try {
            return Files.readString(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String sha256Hex(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private record AwsCliPreflight(boolean available, String reason) {}

    private record AwsResult(int exitCode, String stdout, String stderr) {
        String combined() {
            return (Objects.toString(stdout, "") + Objects.toString(stderr, "")).trim();
        }
    }
}
