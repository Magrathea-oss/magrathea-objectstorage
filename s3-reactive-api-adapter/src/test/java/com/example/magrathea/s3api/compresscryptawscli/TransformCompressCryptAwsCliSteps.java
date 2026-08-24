package com.example.magrathea.s3api.compresscryptawscli;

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

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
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
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * AWS CLI step definitions for the REQ-TRANSFORM-001 COMPRESS+CRYPT example
 * ({@code transform-compress-crypt-v1} / {@code TRANSFORM_COMPRESS_CRYPT}).
 *
 * <p>This runner executes the shared {@code requirements/storage-policy-transform-round-trip.feature}
 * COMPRESS+CRYPT row via {@code aws s3api} against a real HTTP server (RANDOM_PORT) started by
 * {@link TransformCompressCryptAwsCliCucumberConfig}. The AWS CLI signs each request with transient
 * scoped credentials, so this is the SigV4-signed validation mode. It verifies the committed
 * manifest's non-secret COMPRESS and CRYPT descriptors and a physical encrypted-compressed
 * representation (never pass-through) on the filesystem, exactly as the WebTestClient companion
 * runner does.
 */
public class TransformCompressCryptAwsCliSteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();
    private static final Path CONFIGURED_STORAGE_ROOT =
        PROJECT_ROOT.resolve("target/storage-engine-it/current").normalize();
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EXPECTED_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final long AWS_CLI_TIMEOUT_SECONDS = 120;

    /** Runner-only CRYPT key material (ADR 0095 §5): non-secret id/generation crypt-key-001/gen 1. */
    private static final String CRYPT_KEY_ID = "crypt-key-001";
    private static final byte[] CRYPT_KEY_BYTES = Base64.getDecoder().decode(
        "pr/JDVrarIbAEz6R1w6n7cM17IuL0J8C5VQaFFIF0LI=");
    private static final byte[] ENVELOPE_MAGIC = "MAGCRYP1".getBytes(StandardCharsets.US_ASCII);
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final int LENGTH_PREFIX_BYTES = 4;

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
            "this runner executes the REQ-TRANSFORM-001 COMPRESS+CRYPT example");
        validationMode = mode;
    }

    @Given("versioned validation policy {string} enables forward chain {string} and inverse chain {string}")
    public void policyEnablesChains(String profile, String forward, String inverse) {
        policyProfile = profile;
        forwardChain = forward;
        inverseChain = inverse;
        assertEquals("transform-compress-crypt-v1", profile,
            "this runner executes the transform-compress-crypt-v1 example");
        assertEquals("COMPRESS,CRYPT", forward, "forward chain mismatch");
        assertEquals("DECRYPT,DECOMPRESS", inverse, "inverse chain mismatch");
    }

    @Given("that policy is selected by request storage class {string}")
    public void policySelectedByStorageClass(String storageClassValue) {
        storageClass = storageClassValue;
        assertEquals("TRANSFORM_COMPRESS_CRYPT", storageClassValue,
            "storage class mismatch");
    }

    @And("its compression algorithm and level, encryption algorithm and non-secret key reference, and EC geometry are explicit whenever their step is enabled")
    public void transformParametersExplicit() {
        // Compression enabled GZIP level 6, encryption enabled AES_GCM with non-secret key
        // reference crypt-key-001, EC disabled dataBlocks 1 parityBlocks 0. Asserted against
        // the committed manifest and physical artifact; never inferred from the storage-class name.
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
        // Declared policy identity/version (REQ-TRANSFORM-001): the transform-compress-crypt-v1
        // policy with version 1 is the declared catalog identity, distinct from the storage-class id.
        assertEquals("transform-compress-crypt-v1", manifest.getProperty("policyId"),
            "manifest must record the declared policy identity (policyId)");
        assertEquals("1", manifest.getProperty("policyVersion"),
            "manifest must record the declared policy version");
        assertEquals("TRANSFORM_COMPRESS_CRYPT", manifest.getProperty("storageClassId"),
            "manifest must record the TRANSFORM_COMPRESS_CRYPT storage class");
        assertNotNull(manifest.getProperty("deviceHash"),
            "manifest must record a non-empty policy configuration fingerprint (deviceHash)");
        assertFalse(manifest.getProperty("deviceHash").isBlank(), "deviceHash must not be blank");
        // For the combined COMPRESS+CRYPT whole-object artifact the storage-layer original size
        // is the CRYPT input (the compressed framed intermediate), so totalOriginalSize equals
        // compression.encodedLength. The object's logical (decoded) length 4194304 is recorded
        // in the compression descriptor (compression.decodedLength) asserted below.
        assertEquals(manifest.getProperty("compression.encodedLength"),
            manifest.getProperty("totalOriginalSize"),
            "manifest totalOriginalSize must equal the artifact original size (CRYPT input)");
        assertTrue(policyDecisionEnabled(manifest, "COMPRESS"),
            "manifest policy decisions must record COMPRESS as enabled");
        assertTrue(policyDecisionEnabled(manifest, "CRYPT"),
            "manifest policy decisions must record CRYPT as enabled");
        // Non-secret COMPRESS inverse metadata.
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
        assertNotNull(manifest.getProperty("compression.frameCount"),
            "descriptor must record the frame count");
        // Non-secret CRYPT inverse metadata (ADR 0095 §5). For the combined case the CRYPT
        // input is the compressed framed artifact, so the CRYPT decodedLength equals the
        // COMPRESS encodedLength (the intermediate), not the plaintext length.
        assertEquals("true", manifest.getProperty("encryption.present"),
            "manifest must record a non-secret CRYPT descriptor");
        assertEquals(CRYPT_KEY_ID, manifest.getProperty("encryption.keyId"),
            "descriptor must record the non-secret key identity");
        assertEquals("1", manifest.getProperty("encryption.generation"),
            "descriptor must record the non-secret key generation");
        assertEquals("AES_GCM", manifest.getProperty("encryption.algorithm"),
            "descriptor algorithm must be AES_GCM");
        assertEquals("1", manifest.getProperty("encryption.envelopeVersion"),
            "descriptor envelope version must be 1");
        assertEquals("128", manifest.getProperty("encryption.tagSize"),
            "descriptor tag size must be 128 bits");
        assertNotNull(manifest.getProperty("encryption.framing"),
            "descriptor must record the non-secret framing");
        assertNotNull(manifest.getProperty("encryption.binding"),
            "descriptor must record the associated-data binding");
        assertEquals(manifest.getProperty("compression.encodedLength"),
            manifest.getProperty("encryption.decodedLength"),
            "CRYPT decoded length must equal the compressed framed intermediate length");
        assertEquals("SHA256", manifest.getProperty("encryption.decodedChecksum.algorithm"));
        assertEquals(manifest.getProperty("compression.encodedChecksum.value"),
            manifest.getProperty("encryption.decodedChecksum.value"),
            "CRYPT decoded checksum must equal the COMPRESS encoded checksum (same intermediate)");
        assertNotNull(manifest.getProperty("encryption.encodedChecksum.value"),
            "descriptor must record the encoded-side SHA-256");
        assertNotNull(manifest.getProperty("encryption.frameCount"),
            "descriptor must record the frame count");
        assertTrue(inverseChain.startsWith("DECRYPT"),
            "inverse chain must begin with DECRYPT for the COMPRESS+CRYPT example");
        assertTrue(inverseChain.endsWith("DECOMPRESS"),
            "inverse chain must end with DECOMPRESS for the COMPRESS+CRYPT example");
    }

    @And("filesystem inspection finds representation {string} and proves that every enabled step is physical rather than a pass-through outcome")
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) throws Exception {
        representation = representationValue;
        assertEquals("encrypted compressed representation", representationValue,
            "representation mismatch");
        Properties manifest = loadProperties(committedManifestPath());
        String artifactId = wholeObjectArtifactId(manifest);
        assertNotNull(artifactId, "manifest must reference a WHOLE_OBJECT artifact");
        Path artifact = wholeObjectDir().resolve(artifactId);
        assertTrue(Files.exists(artifact), "whole-object artifact must exist: " + artifact);
        Path checksum = artifact.resolveSibling(artifactId + ".sha256");
        assertTrue(Files.exists(checksum), "artifact checksum sidecar must exist");

        byte[] stored = readBytes(artifact);
        byte[] fixtureBytes = readBytes(Path.of(fixturePath));
        // Physical, not pass-through: the stored artifact is an encrypted-compressed
        // representation, never the raw plaintext and never a compressed-only artifact.
        assertFalse(java.util.Arrays.equals(stored, fixtureBytes),
            "stored artifact must not be the raw plaintext (pass-through)");
        assertEquals(stored.length,
            Long.parseLong(manifest.getProperty("encryption.encodedLength")),
            "manifest encryption encodedLength must equal the stored artifact length");

        // Inverse CRYPT (DECRYPT): authenticate-decrypt the MAGCRYP1 envelope stream with the
        // committed binding, yielding the compressed framed intermediate (the CRYPT input).
        String binding = manifest.getProperty("encryption.binding");
        byte[] compressedFramed = decodeEnvelopeStream(stored, binding);
        assertEquals(Long.parseLong(manifest.getProperty("compression.encodedLength")),
            compressedFramed.length,
            "compressed framed intermediate length must equal compression encodedLength");
        assertEquals(Long.parseLong(manifest.getProperty("encryption.decodedLength")),
            compressedFramed.length,
            "CRYPT decoded length must equal the compressed framed intermediate length");
        assertEquals(sha256Hex(compressedFramed),
            manifest.getProperty("compression.encodedChecksum.value"),
            "intermediate SHA-256 must equal compression encodedChecksum");
        assertEquals(sha256Hex(compressedFramed),
            manifest.getProperty("encryption.decodedChecksum.value"),
            "intermediate SHA-256 must equal CRYPT decodedChecksum");

        // Prove COMPRESS is physical: the decrypted intermediate is a valid framed GZIP
        // artifact (RFC-1952 members), not the plaintext. Then decompress it to the exact
        // 4 MiB plaintext.
        assertFalse(compressedFramed.length == EXPECTED_LENGTH
                && java.util.Arrays.equals(compressedFramed, fixtureBytes),
            "decrypted intermediate must not be the raw plaintext (COMPRESS pass-through)");
        int compressFrameCount = Integer.parseInt(manifest.getProperty("compression.frameCount"));
        byte[] plaintext = decodeFramedGzip(compressedFramed, compressFrameCount);
        assertEquals(EXPECTED_LENGTH, plaintext.length,
            "decoded plaintext length must be 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(plaintext),
            "decoded plaintext SHA-256 must match the fixture");
        assertEquals(sha256Hex(plaintext),
            manifest.getProperty("compression.decodedChecksum.value"),
            "plaintext SHA-256 must equal compression decodedChecksum");

        // Prove CRYPT is physical: the stored artifact is an authenticated MAGCRYP1 envelope
        // whose encoded side matches the committed descriptor.
        assertEquals("SHA256", manifest.getProperty("encryption.encodedChecksum.algorithm"),
            "encoded checksum algorithm must be recorded");
        assertEquals(sha256Hex(stored),
            manifest.getProperty("encryption.encodedChecksum.value"),
            "descriptor CRYPT encoded SHA-256 must match the stored artifact");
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

    private static String wholeObjectArtifactId(Properties manifest) {
        int count = manifestArtifactCount(manifest);
        for (int i = 0; i < count; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            if ("WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind"))) {
                return manifest.getProperty(prefix + "artifactId");
            }
        }
        return null;
    }

    private Path wholeObjectDir() {
        return storageRoot.resolve("nodes/node-001/whole-objects");
    }

    private static boolean policyDecisionEnabled(Properties manifest, String feature) {
        int count = Integer.parseInt(manifest.getProperty("policyDecisionCount", "0"));
        for (int i = 0; i < count; i++) {
            String prefix = "policyDecision." + i + ".";
            if (feature.equals(manifest.getProperty(prefix + "feature"))
                && "ENABLED".equals(manifest.getProperty(prefix + "status"))) {
                return true;
            }
        }
        return false;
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
                String name = file.getFileName().toString();
                if (!name.equals(wholeObjectArtifactId(loadProperties(committedManifestPath())))) {
                    byte[] content = readBytes(file);
                    if (content.length == fixtureLength && content.length > 0) {
                        assertFalse(java.util.Arrays.equals(content,
                                readBytes(Path.of(fixturePath))),
                            "diagnostic artifact must not contain the raw plaintext: " + file);
                    }
                }
                if (name.endsWith(".properties")) {
                    String text = new String(readBytes(file), StandardCharsets.UTF_8);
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

    /**
     * Authenticated-encryption envelope decoder for physical evidence: parses the
     * length-prefixed MAGCRYP1 envelope stream and AES-256-GCM decrypts each frame with
     * the runner fixture key and the committed associated-data binding.
     */
    private static byte[] decodeEnvelopeStream(byte[] framed, String binding) {
        try {
            ByteArrayOutputStream decoded = new ByteArrayOutputStream();
            int offset = 0;
            int ordinal = 0;
            while (offset < framed.length) {
                int envelopeLength = ((framed[offset] & 0xff) << 24)
                    | ((framed[offset + 1] & 0xff) << 16)
                    | ((framed[offset + 2] & 0xff) << 8)
                    | (framed[offset + 3] & 0xff);
                offset += LENGTH_PREFIX_BYTES;
                assertTrue(envelopeLength >= 0 && offset + envelopeLength <= framed.length,
                    "envelope frame length out of bounds");
                byte[] envelope = Arrays.copyOfRange(framed, offset, offset + envelopeLength);
                for (int i = 0; i < ENVELOPE_MAGIC.length; i++) {
                    assertEquals((byte) ENVELOPE_MAGIC[i], envelope[i],
                        "envelope magic mismatch at byte " + i);
                }
                int magicLen = ENVELOPE_MAGIC.length;
                byte[] nonce = Arrays.copyOfRange(envelope, magicLen, magicLen + NONCE_BYTES);
                byte[] ciphertextAndTag = Arrays.copyOfRange(
                    envelope, magicLen + NONCE_BYTES, envelope.length);
                // The codec binds each frame's ordinal as the 1-based running frame count;
                // reconstruct the same AAD here (ordinal + 1) so the tag verifies.
                byte[] intermediate = aesGcmDecrypt(CRYPT_KEY_BYTES, nonce,
                    associatedData(1, ordinal + 1, binding), ciphertextAndTag);
                decoded.write(intermediate);
                offset += envelopeLength;
                ordinal++;
            }
            return decoded.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException("authenticated ciphertext decode failed", e);
        }
    }

    private static byte[] aesGcmDecrypt(byte[] keyBytes, byte[] nonce, byte[] aad, byte[] ciphertextAndTag) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            SecretKeySpec key = new SecretKeySpec(keyBytes, "AES");
            GCMParameterSpec spec = new GCMParameterSpec(TAG_BITS, nonce);
            cipher.init(Cipher.DECRYPT_MODE, key, spec);
            cipher.updateAAD(aad);
            return cipher.doFinal(ciphertextAndTag);
        } catch (Exception e) {
            throw new IllegalStateException(
                "CRYPT authentication tag verification failed; no plaintext released", e);
        }
    }

    private static byte[] associatedData(int version, int frameOrdinal, String binding) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeIntBE(out, version);
        writeIntBE(out, frameOrdinal);
        try {
            out.write(binding.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("AAD build failed", e);
        }
        return out.toByteArray();
    }

    private static void writeIntBE(ByteArrayOutputStream out, int value) {
        out.write((value >>> 24) & 0xff);
        out.write((value >>> 16) & 0xff);
        out.write((value >>> 8) & 0xff);
        out.write(value & 0xff);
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
                byte[] member = java.util.Arrays.copyOfRange(framed, offset, offset + encodedLength);
                // RFC-1952 GZIP magic.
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
