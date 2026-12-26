package com.example.magrathea.s3api.compressec;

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
import java.util.HexFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * WebTestClient step definitions for the REQ-TRANSFORM-001 COMPRESS+EC example
 * ({@code transform-compress-ec-v1} / {@code TRANSFORM_COMPRESS_EC}).
 *
 * <p>This runner executes the shared
 * {@code requirements/storage-policy-transform-round-trip.feature} COMPRESS+EC row via
 * {@link WebTestClient} against the single-node storage-engine backend. It verifies a signed
 * PutObject/GetObject round trip, the committed manifest's non-secret COMPRESS descriptor and
 * explicit 4+2 EC shard layout, and a physical compressed-erasure-coded representation on the
 * filesystem (EC shards of the compressed framed GZIP representation, never pass-through),
 * with exact plaintext round-trip SHA-256 evidence through EC_REASSEMBLY then DECOMPRESS.
 *
 * <p>Storage-class selection is exercised through the {@code x-amz-storage-class}
 * header on PutObject; the storage engine resolves {@code TRANSFORM_COMPRESS_EC} to the
 * {@code transform-compress-ec-v1} policy from the YAML catalog. This runner signs every
 * S3 request (bucket create, PutObject, full GetObject) with SigV4 against the real HTTP
 * server, so the server verifies the signature and authorizes the request before it reaches
 * the storage-engine pipeline.
 */
public class TransformCompressEcSteps {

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
        // For transform-compress-ec-v1: compression enabled GZIP level 6 (JDK
        // GZIPOutputStream has no level constructor; the applied level is fixed at 6 and
        // recorded in the committed descriptor), encryption disabled, erasure coding enabled
        // 4 data + 2 parity one-MiB shards. The glue asserts these against the committed
        // manifest and physical artifact; nothing is inferred from the storage-class name.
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
        assertEquals("transform-compress-ec-v1", manifest.getProperty("policyId"),
            "manifest must record the declared policy identity (policyId)");
        assertEquals("1", manifest.getProperty("policyVersion"),
            "manifest must record the declared policy version");
        assertEquals("TRANSFORM_COMPRESS_EC", manifest.getProperty("storageClassId"),
            "manifest must record the TRANSFORM_COMPRESS_EC storage class");
        assertNotNull(manifest.getProperty("deviceHash"),
            "manifest must record a non-empty policy configuration fingerprint (deviceHash)");
        assertFalse(manifest.getProperty("deviceHash").isBlank(),
            "deviceHash must not be blank");
        // The EC input is the compressed framed GZIP stream, so totalOriginalSize must equal
        // compression.encodedLength (and strictly smaller than the 4 MiB plaintext; exact byte
        // count varies by JDK zlib Deflater implementation, e.g. Temurin vs GraalVM).
        long compressedLength = Long.parseLong(manifest.getProperty("compression.encodedLength"));
        assertTrue(compressedLength > 0 && compressedLength < EXPECTED_LENGTH,
            "compressed encoded length must be strictly between 0 and logical length, got " + compressedLength);
        assertEquals(String.valueOf(compressedLength), manifest.getProperty("totalOriginalSize"),
            "manifest totalOriginalSize must equal the EC input (compressed) length");
        // Exact ordered forward chain COMPRESS,ERASURE_CODING via the committed policy decisions:
        // COMPRESS must be ENABLED at its exact decision index (1) and ERASURE_CODING at its exact
        // decision index (3), in that exact order — never an unordered membership search.
        assertOrderedForwardChain(manifest, forwardChainValue);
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
        assertEquals(String.valueOf(EXPECTED_FRAME_COUNT), manifest.getProperty("compression.frameCount"),
            "descriptor must record the frame count");
        // Non-secret EC geometry: every committed artifact is an EC shard with an explicit 4+2
        // stripe/shard layout and a committed shard SHA-256. The compressed stream spans 1 stripe.
        int artifactCount = manifestArtifactCount(manifest);
        assertEquals(EXPECTED_ARTIFACT_COUNT, artifactCount,
            "manifest must record exactly 6 EC shards for the compressed stream (1 stripe)");
        assertEcShardLayout(manifest, artifactCount, compressedLength);
        // The inverse chain EC_REASSEMBLY then DECOMPRESS is driven by these committed descriptors.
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
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) {
        representation = representationValue;
        assertEquals("EC shards of the compressed representation", representationValue,
            "representation mismatch");
        Properties manifest = loadProperties(committedManifestPath());
        int artifactCount = manifestArtifactCount(manifest);
        // Physical, not pass-through: the manifest must reference only EC shards and never a
        // single WHOLE_OBJECT artifact for this object.
        for (int i = 0; i < artifactCount; i++) {
            String prefix = manifestArtifactPrefix(manifest, i);
            assertFalse("WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind")),
                "COMPRESS+EC object must not be a pass-through whole-object artifact");
        }
        // Every committed shard must exist as a physical 1-MiB file with a checksum sidecar
        // whose SHA-256 matches the committed finalChecksum.value.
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
        // Reassemble the compressed framed GZIP stream from the systematic data shards in
        // committed order, truncating each shard to the committed stripe logical length.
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
        // Physical COMPRESS proof: the reassembled data-shard stream is the framed GZIP artifact,
        // never the plaintext.
        assertFalse(java.util.Arrays.equals(compressedBytes, fixtureBytes),
            "reassembled stream must not be the raw plaintext (COMPRESS pass-through)");
        assertEquals("SHA256", manifest.getProperty("compression.encodedChecksum.algorithm"));
        assertEquals(sha256Hex(compressedBytes),
            manifest.getProperty("compression.encodedChecksum.value"),
            "descriptor COMPRESS encoded SHA-256 must match the reassembled compressed stream");
        // Inverse COMPRESS (DECOMPRESS): decode the framed GZIP stream with the committed
        // frame count and expansion bound, yielding the exact 4 MiB plaintext.
        int frameCount = Integer.parseInt(manifest.getProperty("compression.frameCount"));
        byte[] plaintext = decodeFramedGzip(compressedBytes, frameCount);
        assertEquals(EXPECTED_LENGTH, plaintext.length,
            "decoded plaintext length must be 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(plaintext),
            "decoded plaintext SHA-256 must match the fixture");
        assertEquals(manifest.getProperty("compression.decodedChecksum.value"),
            sha256Hex(plaintext),
            "plaintext SHA-256 must equal COMPRESS decodedChecksum");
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
        // The stored representation is EC shards of the compressed framed GZIP representation,
        // never the raw plaintext (proven above). No diagnostic/log artifact under the scenario
        // root may contain the full 4 MiB plaintext or any secret material.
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

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
