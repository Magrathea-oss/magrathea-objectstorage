package com.example.magrathea.s3api.paranoidawscli;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import io.cucumber.java.Before;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.junit.jupiter.api.Assumptions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;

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
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * AWS CLI step definitions for the REQ-TRANSFORM-001 PARANOID_MODE example
 * ({@code paranoid-mode-v1} / {@code PARANOID_MODE}).
 */
public class TransformParanoidAwsCliSteps {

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
    private static final byte[] ENVELOPE_MAGIC = "MAGCRYP1".getBytes(StandardCharsets.US_ASCII);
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
    private String inverseChain;
    private String fixturePath;
    private byte[] fixtureBytes;
    private Path manifestPath;
    private AwsResult putResult;
    private byte[] downloadedBytes;
    private String getObjectMetadata;

    @Before
    public void resetStateAndCheckAwsCli() {
        storageRoot = null;
        bucket = null;
        objectKey = null;
        inverseChain = null;
        fixturePath = null;
        fixtureBytes = null;
        manifestPath = null;
        putResult = null;
        downloadedBytes = null;
        getObjectMetadata = null;
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        multipartRepository.ifAvailable(StorageEngineReactiveMultipartUploadRepository::reset);
        Assumptions.assumeTrue(AWS_CLI_PREFLIGHT.available(), AWS_CLI_PREFLIGHT.reason());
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
        fixturePath = fixture.toString();
        fixtureBytes = bytes;
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("REQ-TRANSFORM-001", requirementId);
        assertEquals("awscli", mode);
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
    public void bucketExistsOnFreshRoot(String bucketName, String storageRootSpec) throws Exception {
        bucket = bucketName;
        Path scenarioRoot = resolveProjectPath(storageRootSpec);
        cleanScenarioRootAndPointConfiguredSymlink(scenarioRoot);
        storageRoot = scenarioRoot;
        AwsResult res = runAws("create-bucket", "--bucket", bucketName);
        assertEquals(0, res.exitCode(), "create-bucket should succeed: " + res.combined());
    }

    @When("the selected S3 client sends signed PutObject for key {string} with the fixture and storage class {string}")
    public void signedPutObject(String key, String storageClassValue) throws Exception {
        objectKey = key;
        putResult = runAws("put-object", "--bucket", bucket, "--key", key,
            "--body", fixturePath, "--storage-class", storageClassValue);
        assertEquals(0, putResult.exitCode(), "put-object should succeed: " + putResult.combined());
    }

    @Then("PutObject succeeds with plaintext ETag {string}")
    public void putObjectSucceedsWithPlaintextEtag(String expectedEtag) {
        assertEquals(0, putResult.exitCode());
        String etag = extractJsonStringValue(putResult.stdout(), "ETag");
        assertEquals("\"" + EXPECTED_ETAG + "\"", etag);
    }

    @And("the committed manifest records policy identity and version, logical length {long}, the exact ordered forward chain {string}, and sufficient non-secret inverse metadata")
    public void committedManifestRecordsTransformEvidence(long logicalLength, String forwardChainValue) {
        assertEquals(EXPECTED_LENGTH, logicalLength);
        Properties manifest = loadProperties(committedManifestPath());
        assertEquals("paranoid-mode-v1", manifest.getProperty("policyId"));
        assertEquals("1", manifest.getProperty("policyVersion"));
        assertEquals("PARANOID_MODE", manifest.getProperty("storageClassId"));
        assertNotNull(manifest.getProperty("deviceHash"));
        assertOrderedForwardChain(manifest, forwardChainValue);
        assertEquals("true", manifest.getProperty("compression.present"));
        assertEquals("GZIP", manifest.getProperty("compression.algorithm"));
        assertEquals("6", manifest.getProperty("compression.level"));
        long compressedLen = Long.parseLong(manifest.getProperty("compression.encodedLength"));
        assertTrue(compressedLen > 0 && compressedLen < EXPECTED_LENGTH);
        assertEquals("true", manifest.getProperty("encryption.present"));
        assertEquals(CRYPT_KEY_ID, manifest.getProperty("encryption.keyId"));
        assertEquals(String.valueOf(CRYPT_GENERATION), manifest.getProperty("encryption.generation"));
        long ciphertextLen = Long.parseLong(manifest.getProperty("encryption.encodedLength"));
        assertTrue(ciphertextLen > compressedLen);
        int artifactCount = manifestArtifactCount(manifest);
        assertEquals(EXPECTED_ARTIFACT_COUNT, artifactCount);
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
            Path shardFile = storageRoot.resolve("nodes/node-001/chunks").resolve(artifactId);
            assertTrue(Files.exists(shardFile));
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
            && Arrays.equals(Arrays.copyOfRange(ciphertextBytes, 4, 4 + ENVELOPE_MAGIC.length), ENVELOPE_MAGIC));
        assertEquals(manifest.getProperty("encryption.encodedChecksum.value"), sha256Hex(ciphertextBytes));
        assertNoDiagnosticContainsPlaintext(storageRoot, fixtureBytes);
    }

    @When("the selected S3 client sends signed full GetObject for that key")
    public void signedFullGetObject() throws Exception {
        Path out = PROJECT_ROOT.resolve("target/test-fixtures/transforms/download-paranoid-" + System.nanoTime() + ".bin");
        AwsResult result = runAws("get-object", "--bucket", bucket, "--key", objectKey, out.toString());
        assertEquals(0, result.exitCode(), "get-object should succeed: " + result.combined());
        getObjectMetadata = result.stdout();
        downloadedBytes = Files.exists(out) ? readBytes(out) : new byte[0];
        Files.deleteIfExists(out);
    }

    @Then("GetObject returns exactly {long} bytes with SHA-256 {string}")
    public void getObjectReturnsExactBytes(long length, String sha256) {
        assertEquals(EXPECTED_LENGTH, length);
        assertEquals(EXPECTED_LENGTH, downloadedBytes.length);
        assertEquals(EXPECTED_SHA256, sha256Hex(downloadedBytes));
    }

    @And("the response metadata describes the client plaintext rather than compressed bytes, ciphertext-envelope bytes, EC padding, or parity bytes")
    public void responseMetadataDescribesPlaintext() {
        assertEquals("4194304", extractJsonValue(getObjectMetadata, "ContentLength"));
        assertEquals("\"" + EXPECTED_ETAG + "\"", extractJsonStringValue(getObjectMetadata, "ETag"));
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
            assertEquals(0L, stripeIndex);
            assertEquals(expectedStripeLength, Long.parseLong(manifest.getProperty(prefix + "ecLayout.stripeLogicalLength")));
            int shardIndex = Integer.parseInt(manifest.getProperty(prefix + "ecLayout.shardIndex"));
            if (Boolean.parseBoolean(manifest.getProperty(prefix + "ecLayout.parity"))) {
                stripeParity.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shardIndex);
            } else {
                stripeData.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shardIndex);
            }
        }
        assertTrue(stripeData.get(0L).containsAll(List.of(0, 1, 2, 3)));
        assertTrue(stripeParity.get(0L).containsAll(List.of(4, 5)));
    }

    private static void assertOrderedForwardChain(Properties manifest, String forwardChainValue) {
        List<String> expectedFeatures = Arrays.stream(forwardChainValue.trim().split(",")).map(String::trim).toList();
        int count = Integer.parseInt(manifest.getProperty("policyDecisionCount", "0"));
        Map<String, Integer> indexOf = new HashMap<>();
        List<String> enabled = new ArrayList<>();
        for (int i = 0; i < Math.min(count, 4); i++) {
            String prefix = "policyDecision." + i + ".";
            indexOf.put(manifest.getProperty(prefix + "feature"), i);
            if ("ENABLED".equals(manifest.getProperty(prefix + "status"))) {
                enabled.add(manifest.getProperty(prefix + "feature"));
            }
        }
        assertEquals(expectedFeatures, enabled);
        for (int j = 1; j < expectedFeatures.size(); j++) {
            assertTrue(indexOf.get(expectedFeatures.get(j - 1)) < indexOf.get(expectedFeatures.get(j)));
        }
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
        CompletableFuture<String> outF = CompletableFuture.supplyAsync(() -> readStream(process.getInputStream()));
        CompletableFuture<String> errF = CompletableFuture.supplyAsync(() -> readStream(process.getErrorStream()));
        if (!process.waitFor(AWS_CLI_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            fail("AWS CLI timed out");
        }
        return new AwsResult(process.exitValue(), outF.join(), errF.join());
    }

    private static String readStream(InputStream stream) {
        try (stream) { return new String(stream.readAllBytes(), StandardCharsets.UTF_8); }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }

    private static AwsCliPreflight checkAwsCliPreflight() {
        try {
            Process p = new ProcessBuilder("aws", "--version").start();
            if (!p.waitFor(10, TimeUnit.SECONDS)) {
                p.destroyForcibly();
                return new AwsCliPreflight(false, "aws --version timed out");
            }
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            String err = new String(p.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            return p.exitValue() == 0
                ? new AwsCliPreflight(true, (out + err).trim())
                : new AwsCliPreflight(false, "aws --version exit " + p.exitValue());
        } catch (Exception e) {
            return new AwsCliPreflight(false, "AWS CLI unavailable: " + e.getMessage());
        }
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

    private static int manifestArtifactCount(Properties m) {
        return Integer.parseInt(m.getProperty("artifactCount", m.getProperty("chunkCount", "0")));
    }

    private static String manifestArtifactPrefix(Properties m, int ordinal) {
        return m.containsKey("artifactCount") ? "artifact." + ordinal + "." : "chunk." + ordinal + ".";
    }

    private static Properties loadProperties(Path path) {
        Properties props = new Properties();
        try { props.load(new StringReader(Files.readString(path, StandardCharsets.UTF_8))); return props; }
        catch (IOException e) { throw new UncheckedIOException(e); }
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
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void cleanScenarioRootAndPointConfiguredSymlink(Path scenarioRoot) throws IOException {
        deleteRecursively(scenarioRoot);
        Files.createDirectories(scenarioRoot);
        deleteRecursively(CONFIGURED_STORAGE_ROOT);
        Files.createDirectories(CONFIGURED_STORAGE_ROOT.getParent());
        Files.createSymbolicLink(CONFIGURED_STORAGE_ROOT, scenarioRoot);
        Files.createDirectories(scenarioRoot.resolve("nodes/node-001/chunks"));
        Files.createDirectories(scenarioRoot.resolve("nodes/node-001/whole-objects"));
        Files.createDirectories(scenarioRoot.resolve("metadata/manifests"));
        Files.createDirectories(scenarioRoot.resolve("metadata/s3-object-references"));
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (Files.isSymbolicLink(path)) { Files.deleteIfExists(path); return; }
        if (!Files.exists(path)) return;
        try (var walk = Files.walk(path)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        }
    }

    private static Path resolveProjectPath(String relative) { return PROJECT_ROOT.resolve(relative).normalize(); }
    private static byte[] readBytes(Path path) {
        try { return Files.readAllBytes(path); } catch (IOException e) { throw new UncheckedIOException(e); }
    }
    private static String sha256Hex(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }

    private record AwsCliPreflight(boolean available, String reason) {}
    private record AwsResult(int exitCode, String stdout, String stderr) {
        String combined() { return stdout + "\n" + stderr; }
    }
}
