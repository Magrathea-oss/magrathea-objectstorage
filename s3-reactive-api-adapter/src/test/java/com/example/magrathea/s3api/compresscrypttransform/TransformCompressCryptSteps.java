package com.example.magrathea.s3api.compresscrypttransform;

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
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * WebTestClient step definitions for the REQ-TRANSFORM-001 COMPRESS+CRYPT example
 * ({@code transform-compress-crypt-v1} / {@code TRANSFORM_COMPRESS_CRYPT}).
 *
 * <p>This runner executes the shared
 * {@code requirements/storage-policy-transform-round-trip.feature} COMPRESS+CRYPT row via
 * {@link WebTestClient} against the single-node storage-engine backend. It verifies a
 * signed PutObject/GetObject round trip, the committed manifest's non-secret COMPRESS and
 * CRYPT inverse descriptors, and a physical encrypted-compressed representation on the
 * filesystem (never pass-through), with exact plaintext round-trip SHA-256 evidence.
 *
 * <p>Storage-class selection is exercised through the {@code x-amz-storage-class}
 * header on PutObject; the storage engine resolves {@code TRANSFORM_COMPRESS_CRYPT} to the
 * {@code transform-compress-crypt-v1} policy from the YAML catalog. This runner signs every
 * S3 request (bucket create, PutObject, full GetObject) with SigV4 against the real HTTP
 * server, so the server verifies the signature and authorizes the request before it reaches
 * the storage-engine pipeline. Key material lives only in this runner's glue and fixtures;
 * the shared feature never carries secret bytes.
 */
public class TransformCompressCryptSteps {

    private static final Path PROJECT_ROOT = Path.of("").toAbsolutePath().normalize();
    private static final Path CONFIGURED_STORAGE_ROOT =
        PROJECT_ROOT.resolve("target/storage-engine-it/current").normalize();
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EXPECTED_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final String EMPTY_PAYLOAD_HASH =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";

    /** Runner-only CRYPT key material (ADR 0095 §5): the non-secret id/generation is
     *  crypt-key-001/gen 1, the AES-256 key bytes never enter manifests or diagnostics. */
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
        // Reset the storage-engine repositories so a bucket/object left from a previous run
        // does not survive the fresh-root clean. Mirrors the AWS CLI companion runner's
        // @Before reset so both signed modes validate the same fresh scenario root.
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
        // For transform-compress-crypt-v1: compression enabled GZIP level 6 (JDK
        // GZIPOutputStream has no level constructor; the applied level is fixed at 6 and
        // recorded in the committed descriptor), encryption enabled AES_GCM with the
        // non-secret key reference crypt-key-001, EC disabled dataBlocks 1 parityBlocks 0.
        // The glue asserts these against the committed manifest and physical artifact in the
        // manifest/filesystem inspection steps; nothing is inferred from the storage-class name.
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
        // Declared policy identity/version (REQ-TRANSFORM-001): the transform-compress-crypt-v1
        // policy with version 1 is the declared catalog identity, distinct from the storage-class
        // id (TRANSFORM_COMPRESS_CRYPT) and from the derived configuration fingerprint (deviceHash).
        assertEquals("transform-compress-crypt-v1", manifest.getProperty("policyId"),
            "manifest must record the declared policy identity (policyId)");
        assertEquals("1", manifest.getProperty("policyVersion"),
            "manifest must record the declared policy version");
        assertEquals("TRANSFORM_COMPRESS_CRYPT", manifest.getProperty("storageClassId"),
            "manifest must record the TRANSFORM_COMPRESS_CRYPT storage class");
        assertNotNull(manifest.getProperty("deviceHash"),
            "manifest must record a non-empty policy configuration fingerprint (deviceHash)");
        assertFalse(manifest.getProperty("deviceHash").isBlank(),
            "deviceHash must not be blank");
        // For the combined COMPRESS+CRYPT whole-object artifact the storage-layer original size
        // is the CRYPT input (the compressed framed intermediate), so totalOriginalSize equals
        // compression.encodedLength. The object's logical (decoded) length 4194304 is recorded
        // in the compression descriptor (compression.decodedLength) asserted below.
        assertEquals(manifest.getProperty("compression.encodedLength"),
            manifest.getProperty("totalOriginalSize"),
            "manifest totalOriginalSize must equal the artifact original size (CRYPT input)");
        // Exact ordered forward chain COMPRESS,CRYPT via the committed policy decisions.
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
        // The inverse chain DECRYPT then DECOMPRESS is driven by these committed descriptors.
        assertTrue(inverseChain.startsWith("DECRYPT"),
            "inverse chain must begin with DECRYPT for the COMPRESS+CRYPT example");
        assertTrue(inverseChain.endsWith("DECOMPRESS"),
            "inverse chain must end with DECOMPRESS for the COMPRESS+CRYPT example");
    }

    @And("filesystem inspection finds representation {string} and proves that every enabled step is physical rather than a pass-through outcome")
    public void filesystemInspectionProvesPhysicalArtifact(String representationValue) {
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
        // The stored whole-object artifact is an encrypted-compressed representation, never
        // the raw plaintext (proven above). No diagnostic/log artifact under the scenario
        // root may contain the full 4 MiB plaintext, a secret key, or a nonce secret.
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

    private void assertNoDiagnosticContainsPlaintext(Path root, byte[] plaintext) {
        if (root == null || !Files.isDirectory(root)) {
            return;
        }
        try (var walk = Files.walk(root)) {
            List<Path> files = walk.filter(Files::isRegularFile)
                .filter(path -> !path.getFileName().toString().endsWith(".sha256"))
                .toList();
            for (Path file : files) {
                String name = file.getFileName().toString();
                byte[] content = readBytes(file);
                boolean isWholeObject = name.equals(wholeObjectArtifactName());
                if (!isWholeObject && content.length >= plaintext.length) {
                    assertFalse(containsBytes(content, plaintext),
                        "diagnostic artifact must not contain the raw plaintext: " + file);
                }
                if (name.endsWith(".properties")) {
                    String text = new String(content, StandardCharsets.UTF_8);
                    assertFalse(text.toLowerCase().contains("keysecret")
                        || text.contains("secretKey")
                        || text.contains("nonceSecret")
                        || text.contains(CRYPT_KEY_ID + "="),
                        "committed metadata must not embed secret/key material: " + file);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private String wholeObjectArtifactName() {
        Properties manifest = loadProperties(committedManifestPath());
        return wholeObjectArtifactId(manifest);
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
     * length-prefixed MAGCRYP1 envelope stream and AES-256-GCM decrypts each frame with
     * the runner fixture key and the committed associated-data binding, returning the
     * compressed framed intermediate (the CRYPT input). A tampered tag or wrong binding
     * fails closed (no plaintext).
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
                // Versioned envelope magic (MAGCRYP1), distinct from the SSE-S3 MAGSSE1.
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

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }
    }
}
