package com.example.magrathea.s3api.cryptectransform;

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

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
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
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * WebTestClient step definitions for the REQ-TRANSFORM-001 CRYPT+EC example
 * ({@code transform-crypt-ec-v1} / {@code TRANSFORM_CRYPT_EC}).
 *
 * <p>This runner executes the shared
 * {@code requirements/storage-policy-transform-round-trip.feature} CRYPT+EC row via
 * {@link WebTestClient} against the single-node storage-engine backend. It verifies a signed
 * PutObject/GetObject round trip, the committed manifest's non-secret CRYPT descriptor and
 * explicit 4+2 EC shard layout, and a physical encrypted-erasure-coded representation on the
 * filesystem (EC shards of authenticated ciphertext, never pass-through), with exact plaintext
 * round-trip SHA-256 evidence through EC_REASSEMBLY then DECRYPT.
 */
public class TransformCryptEcSteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();
    private static final Path CONFIGURED_STORAGE_ROOT =
        PROJECT_ROOT.resolve("target/storage-engine-it/current").normalize();
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EXPECTED_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final long CIPHERTEXT_LENGTH = 4196864L;
    private static final long STRIPE0_LOGICAL_LENGTH = 4194304L;
    private static final long STRIPE1_LOGICAL_LENGTH = 2560L;
    private static final int DATA_BLOCKS = 4;
    private static final int PARITY_BLOCKS = 2;
    private static final long SHARD_SIZE_BYTES = 1024L * 1024;
    private static final int EXPECTED_ARTIFACT_COUNT = 12;
    private static final String EMPTY_PAYLOAD_HASH =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";

    /** Runner-only CRYPT key material (ADR 0095 §5): non-secret id/generation crypt-key-001/gen 1. */
    private static final String CRYPT_KEY_ID = "crypt-key-001";
    private static final int CRYPT_GENERATION = 1;
    private static final byte[] CRYPT_KEY_BYTES = Base64.getDecoder().decode(
        "pr/JDVrarIbAEz6R1w6n7cM17IuL0J8C5VQaFFIF0LI=");
    private static final byte[] ENVELOPE_MAGIC = "MAGCRYP1".getBytes(StandardCharsets.US_ASCII);
    private static final int NONCE_BYTES = 12;
    private static final int TAG_BITS = 128;
    private static final int LENGTH_PREFIX_BYTES = 4;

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
    private String validationMode;
    private String policyProfile;
    private String storageClass;
    private String forwardChain;
    private String inverseChain;
    private String representation;
    private String fixturePath;
    private byte[] fixtureBytes;
    private Response putResponse;
    private Response getResponse;
    private Path manifestPath;

    @Before
    public void resetState() {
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
        fixtureBytes = null;
        putResponse = null;
        getResponse = null;
        manifestPath = null;
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        multipartRepository.ifAvailable(StorageEngineReactiveMultipartUploadRepository::reset);
    }

    // ── Background ─────────────────────────────────────────────────────────────

    @Given("the S3 API uses the single-node filesystem storage-engine backend")
    public void s3ApiUsesSingleNodeStorageEngineBackend() {
        // The storage-engine profile is activated by the runner config; every S3 operation
        // flows through the filesystem-backed storage engine pipeline.
    }

    @Given("SigV4 authentication is stateless with transient scoped credentials")
    public void sigv4AuthenticationIsStateless() {
        // SigV4 is stateless; the test app runs with s3.security.enabled=true, so the server
        // verifies each signed request before it reaches the storage-engine pipeline.
    }

    // Anchored regex (^...$), not Cucumber-expression: the literal "MD5/ETag" contains '/',
    // a reserved delimiter in the Cucumber-expression grammar; the shared Gherkin is read-only.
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
        fixturePath = fixtureFile;
        fixtureBytes = bytes;
    }

    // ── Scenario setup ─────────────────────────────────────────────────────────

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirementId) {
        assertEquals("REQ-TRANSFORM-001", requirementId,
            "this runner executes the REQ-TRANSFORM-001 CRYPT+EC example");
        validationMode = mode;
    }

    @Given("versioned validation policy {string} enables forward chain {string} and inverse chain {string}")
    public void policyEnablesChains(String profile, String forward, String inverse) {
        policyProfile = profile;
        forwardChain = forward;
        inverseChain = inverse;
        assertEquals("transform-crypt-ec-v1", profile,
            "this runner executes the transform-crypt-ec-v1 example");
        assertEquals("CRYPT,ERASURE_CODING", forward, "forward chain mismatch");
        assertEquals("EC_REASSEMBLY,DECRYPT", inverse, "inverse chain mismatch");
    }

    @Given("that policy is selected by request storage class {string}")
    public void policySelectedByStorageClass(String storageClassValue) {
        storageClass = storageClassValue;
        assertEquals("TRANSFORM_CRYPT_EC", storageClassValue, "storage class mismatch");
    }

    @And("its compression algorithm and level, encryption algorithm and non-secret key reference, and EC geometry are explicit whenever their step is enabled")
    public void transformParametersExplicit() {
        // For transform-crypt-ec-v1: compression disabled, encryption enabled AES_GCM with the
        // non-secret key reference crypt-key-001, erasure coding enabled 4 data + 2 parity
        // one-MiB shards. The glue asserts these against the committed manifest and physical
        // artifact; nothing is inferred from the storage-class name.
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
        assertNotNull(fixtureBytes, "fixture must be loaded before PutObject");
        putResponse = putObject(bucket, key, fixtureBytes, storageClassValue);
    }

    @Then("PutObject succeeds with plaintext ETag {string}")
    public void putObjectSucceedsWithPlaintextEtag(String expectedEtag) {
        assertEquals(200, putResponse.status(), putResponse.bodyAsString());
        assertNotNull(putResponse.headers().getETag(),
            "PutObject must expose an ETag header");
        assertEquals("\"" + EXPECTED_ETAG + "\"", putResponse.headers().getETag(),
            "PutObject ETag must be the plaintext MD5 ETag");
    }

    @And("the committed manifest records policy identity and version, logical length {long}, the exact ordered forward chain {string}, and sufficient non-secret inverse metadata")
    public void committedManifestRecordsTransformEvidence(long logicalLength,
                                                          String forwardChainValue) {
        assertEquals(EXPECTED_LENGTH, logicalLength, "scenario logical length mismatch");
        Properties manifest = loadProperties(committedManifestPath());
        assertEquals("transform-crypt-ec-v1", manifest.getProperty("policyId"),
            "manifest must record the declared policy identity (policyId)");
        assertEquals("1", manifest.getProperty("policyVersion"),
            "manifest must record the declared policy version");
        assertEquals("TRANSFORM_CRYPT_EC", manifest.getProperty("storageClassId"),
            "manifest must record the TRANSFORM_CRYPT_EC storage class");
        assertNotNull(manifest.getProperty("deviceHash"),
            "manifest must record a non-empty policy configuration fingerprint (deviceHash)");
        assertFalse(manifest.getProperty("deviceHash").isBlank(),
            "deviceHash must not be blank");
        // The EC input is the authenticated ciphertext stream, so totalOriginalSize is the sum
        // of the EC shard logical lengths (4194304 + 2560 = 4196864), not the plaintext length.
        assertEquals(String.valueOf(CIPHERTEXT_LENGTH), manifest.getProperty("totalOriginalSize"),
            "manifest totalOriginalSize must equal the EC input (ciphertext) length");
        // Exact ordered forward chain CRYPT,ERASURE_CODING via the committed policy decisions.
        assertTrue(policyDecisionEnabled(manifest, "CRYPT"),
            "manifest policy decisions must record CRYPT as enabled");
        assertTrue(policyDecisionEnabled(manifest, "ERASURE_CODING"),
            "manifest policy decisions must record ERASURE_CODING as enabled");
        // Non-secret CRYPT inverse metadata (ADR 0095 §5): the logical (decoded) length is the
        // plaintext 4194304 and the encoded side is the ciphertext stream 4196864.
        assertEquals("true", manifest.getProperty("encryption.present"),
            "manifest must record a non-secret CRYPT descriptor");
        assertEquals(CRYPT_KEY_ID, manifest.getProperty("encryption.keyId"),
            "descriptor must record the non-secret key identity");
        assertEquals(String.valueOf(CRYPT_GENERATION), manifest.getProperty("encryption.generation"),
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
        assertEquals(String.valueOf(EXPECTED_LENGTH), manifest.getProperty("encryption.decodedLength"),
            "CRYPT decoded length must equal the plaintext length");
        assertEquals(String.valueOf(CIPHERTEXT_LENGTH), manifest.getProperty("encryption.encodedLength"),
            "CRYPT encoded length must equal the ciphertext stream length");
        assertEquals("SHA256", manifest.getProperty("encryption.decodedChecksum.algorithm"));
        assertEquals(EXPECTED_SHA256, manifest.getProperty("encryption.decodedChecksum.value"),
            "CRYPT decoded SHA-256 must match the plaintext");
        assertNotNull(manifest.getProperty("encryption.encodedChecksum.value"),
            "descriptor must record the encoded-side SHA-256");
        assertNotNull(manifest.getProperty("encryption.frameCount"),
            "descriptor must record the frame count");
        // Non-secret EC geometry: every committed artifact is an EC shard with an explicit 4+2
        // stripe/shard layout and a committed shard SHA-256. The ciphertext spans 2 stripes:
        // stripe0 = 4194304 bytes (6 shards), stripe1 = 2560 bytes (6 shards), total 12 shards.
        int artifactCount = manifestArtifactCount(manifest);
        assertEquals(EXPECTED_ARTIFACT_COUNT, artifactCount,
            "manifest must record exactly 12 EC shards for a 4196864-byte ciphertext (2 stripes)");
        assertEcShardLayout(manifest, artifactCount);
        // The inverse chain EC_REASSEMBLY then DECRYPT is driven by these committed descriptors.
        assertTrue(inverseChain.startsWith("EC_REASSEMBLY"),
            "inverse chain must begin with EC_REASSEMBLY for the CRYPT+EC example");
        assertTrue(inverseChain.endsWith("DECRYPT"),
            "inverse chain must end with DECRYPT for the CRYPT+EC example");
    }

    private static void assertEcShardLayout(Properties manifest, int artifactCount) {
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
            assertTrue(stripeIndex == 0 || stripeIndex == 1,
                "ecLayout stripeIndex must be 0 or 1 for the 2-stripe ciphertext");
            if (stripeIndex == 0) {
                assertEquals(STRIPE0_LOGICAL_LENGTH, stripeLogicalLength,
                    "stripe0 stripeLogicalLength must be 4194304");
            } else {
                assertEquals(STRIPE1_LOGICAL_LENGTH, stripeLogicalLength,
                    "stripe1 stripeLogicalLength must be 2560");
            }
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
        assertEquals(2, stripeDataShards.size(), "manifest must record 2 EC stripes");
        assertEquals(2, stripeParityShards.size(), "manifest must record parity for 2 EC stripes");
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
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) {
        representation = representationValue;
        assertEquals("EC shards of authenticated ciphertext", representationValue,
            "representation mismatch");
        Properties manifest = loadProperties(committedManifestPath());
        int artifactCount = manifestArtifactCount(manifest);
        // Physical, not pass-through: the manifest must reference only EC shards and never a
        // single WHOLE_OBJECT artifact for this object.
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            assertFalse("WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind")),
                "CRYPT+EC object must not be a pass-through whole-object artifact");
        }
        // Every committed shard must exist as a physical 1-MiB file with a checksum sidecar
        // whose SHA-256 matches the committed finalChecksum.value.
        Map<Long, List<byte[]>> dataByStripe = new TreeMap<>();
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
            long stripeIndex = Long.parseLong(manifest.getProperty(prefix + "ecLayout.stripeIndex"));
            boolean parity = Boolean.parseBoolean(manifest.getProperty(prefix + "ecLayout.parity"));
            if (!parity) {
                dataByStripe.computeIfAbsent(stripeIndex, k -> new ArrayList<>()).add(shard);
            }
        }
        // Reassemble the authenticated ciphertext from the systematic data shards, stripe by
        // stripe in committed order, truncating each stripe to its committed logical length.
        ByteArrayOutputStream ciphertext = new ByteArrayOutputStream();
        for (Map.Entry<Long, List<byte[]>> entry : dataByStripe.entrySet()) {
            long stripeIndex = entry.getKey();
            long stripeLogicalLength = stripeIndex == 0
                ? STRIPE0_LOGICAL_LENGTH : STRIPE1_LOGICAL_LENGTH;
            for (byte[] dataShard : entry.getValue()) {
                int take = (int) Math.min(dataShard.length, Math.max(0L, stripeLogicalLength));
                ciphertext.write(dataShard, 0, take);
                stripeLogicalLength -= take;
            }
        }
        byte[] ciphertextBytes = ciphertext.toByteArray();
        assertEquals(CIPHERTEXT_LENGTH, ciphertextBytes.length,
            "reassembled ciphertext length must be 4196864");
        // Physical CRYPT proof: the reassembled data-shard stream is the authenticated MAGCRYP1
        // ciphertext whose encoded side matches the committed descriptor, never the plaintext.
        assertFalse(java.util.Arrays.equals(ciphertextBytes, fixtureBytes),
            "reassembled ciphertext must not be the raw plaintext (CRYPT pass-through)");
        assertEquals("SHA256", manifest.getProperty("encryption.encodedChecksum.algorithm"));
        assertEquals(sha256Hex(ciphertextBytes),
            manifest.getProperty("encryption.encodedChecksum.value"),
            "descriptor CRYPT encoded SHA-256 must match the reassembled ciphertext");
        // Inverse CRYPT (DECRYPT): authenticate-decrypt the MAGCRYP1 envelope stream with the
        // committed binding, yielding the exact 4 MiB plaintext.
        String binding = manifest.getProperty("encryption.binding");
        byte[] plaintext = decodeEnvelopeStream(ciphertextBytes, binding);
        assertEquals(EXPECTED_LENGTH, plaintext.length,
            "decoded plaintext length must be 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(plaintext),
            "decoded plaintext SHA-256 must match the fixture");
        assertEquals(manifest.getProperty("encryption.decodedChecksum.value"),
            sha256Hex(plaintext),
            "plaintext SHA-256 must equal CRYPT decodedChecksum");
        assertNoDiagnosticContainsPlaintext(storageRoot, fixtureBytes);
    }

    @When("the selected S3 client sends signed full GetObject for that key")
    public void signedFullGetObject() {
        getResponse = getObject(bucket, objectKey);
    }

    @Then("GetObject returns exactly {long} bytes with SHA-256 {string}")
    public void getObjectReturnsExactBytes(long length, String sha256) {
        assertEquals(EXPECTED_LENGTH, length, "scenario length mismatch");
        assertEquals(200, getResponse.status(), getResponse.bodyAsString());
        assertEquals(EXPECTED_LENGTH, getResponse.body().length,
            "GetObject body length must be exactly 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(getResponse.body()),
            "GetObject body SHA-256 must match the committed plaintext");
    }

    @And("the response metadata describes the client plaintext rather than compressed bytes, ciphertext-envelope bytes, EC padding, or parity bytes")
    public void responseMetadataDescribesPlaintext() {
        assertEquals("4194304", getResponse.headers().getFirst("Content-Length"),
            "response Content-Length must describe the plaintext length");
        assertNotNull(getResponse.headers().getETag(),
            "response must expose the plaintext ETag");
        assertEquals("\"" + EXPECTED_ETAG + "\"", getResponse.headers().getETag(),
            "response ETag must be the plaintext MD5 ETag");
    }

    @And("no plaintext, key material, nonce secret, or unbounded decoded body is written to diagnostic evidence")
    public void noSecretOrPlaintextInDiagnostics() {
        // The stored representation is EC shards of authenticated ciphertext, never the raw
        // plaintext (proven above). No diagnostic/log artifact under the scenario root may
        // contain the full 4 MiB plaintext or any secret material.
        assertNoDiagnosticContainsPlaintext(storageRoot, fixtureBytes);
    }

    // ── S3 helpers ─────────────────────────────────────────────────────────────

    private void putBucket(String bucketName) {
        int status = signedRequest("PUT", "/" + bucketName, EMPTY_PAYLOAD_HASH)
            .exchange()
            .returnResult(byte[].class)
            .getStatus()
            .value();
        assertEquals(200, status, "bucket create should succeed: " + bucketName);
    }

    private Response putObject(String bucketName, String key, byte[] bytes, String storageClassValue) {
        String payloadHash = sha256Hex(bytes);
        var request = signedRequest("PUT", "/" + bucketName + "/" + key, payloadHash)
            .header("x-amz-storage-class", storageClassValue);
        var result = request
            .bodyValue(bytes)
            .exchange()
            .expectBody(byte[].class)
            .returnResult();
        return new Response(result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    private Response getObject(String bucketName, String key) {
        var result = signedRequest("GET", "/" + bucketName + "/" + key, EMPTY_PAYLOAD_HASH)
            .exchange()
            .expectBody(byte[].class)
            .returnResult();
        return new Response(result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    // ── SigV4 signing helpers ──────────────────────────────────────────────────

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
        SignedHeaders signed = signedHeaders(method, path, payloadHash);
        return client().method(HttpMethod.valueOf(method))
            .uri(path)
            .header(HttpHeaders.HOST, HOST)
            .header("X-Amz-Date", signed.amzDate())
            .header("X-Amz-Content-SHA256", signed.payloadHash())
            .header(HttpHeaders.AUTHORIZATION, signed.authorization());
    }

    private static SignedHeaders signedHeaders(String method, String path, String payloadHash) {
        Instant instant = Instant.now();
        String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC).format(instant);
        String shortDate = DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC).format(instant);
        String canonicalRequest = String.join("\n",
            method,
            path,
            "",
            "host:" + HOST + "\n" +
                "x-amz-content-sha256:" + payloadHash + "\n" +
                "x-amz-date:" + amzDate + "\n",
            SIGNED_HEADERS,
            payloadHash);
        String credentialScope = shortDate + "/" + REGION + "/s3/aws4_request";
        String stringToSign = String.join("\n",
            "AWS4-HMAC-SHA256",
            amzDate,
            credentialScope,
            sha256Hex(canonicalRequest));
        String signature = hmacHex(signingKey(SECRET_KEY, shortDate, REGION, "s3"), stringToSign);
        String authorization = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + credentialScope
            + ", SignedHeaders=" + SIGNED_HEADERS
            + ", Signature=" + signature;
        return new SignedHeaders(amzDate, payloadHash, authorization);
    }

    private static byte[] signingKey(String secretKey, String date, String region, String service) {
        byte[] kDate = hmac(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmac(kDate, region);
        byte[] kService = hmac(kRegion, service);
        return hmac(kService, "aws4_request");
    }

    private static String hmacHex(byte[] key, String data) {
        return HexFormat.of().formatHex(hmac(key, data));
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

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private record SignedHeaders(String amzDate, String payloadHash, String authorization) {}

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

    private void assertNoDiagnosticContainsPlaintext(Path root, byte[] plaintext) {
        if (root == null || !Files.isDirectory(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            List<Path> files = walk.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().endsWith(".sha256"))
                .toList();
            for (Path file : files) {
                byte[] content = readBytes(file);
                if (content.length >= plaintext.length) {
                    assertFalse(containsBytes(content, plaintext),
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

    private static boolean containsBytes(byte[] haystack, byte[] needle) {
        if (needle.length == 0 || haystack.length < needle.length) {
            return false;
        }
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }

    /**
     * Authenticated-encryption envelope decoder for physical evidence: parses the
     * length-prefixed MAGCRYP1 envelope stream and AES-256-GCM decrypts each frame with the
     * runner fixture key and the committed associated-data binding, returning the plaintext.
     * A tampered tag or wrong binding fails closed (no plaintext).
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
                byte[] plaintext = aesGcmDecrypt(CRYPT_KEY_BYTES, nonce,
                    associatedData(1, ordinal + 1, binding), ciphertextAndTag);
                decoded.write(plaintext);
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

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
