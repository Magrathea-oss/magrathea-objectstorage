package com.example.magrathea.s3api.crypttransform;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemManifestRepository;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.reactive.server.WebTestClient;

import javax.crypto.Cipher;
import javax.crypto.Mac;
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
 * S3 HTTP boundary restart-safety mechanism test for REQ-TRANSFORM-001 CRYPT
 * (RQR-S2-007). It writes a CRYPT object ({@code transform-crypt-v1} /
 * {@code TRANSFORM_CRYPT}) through a real signed PutObject, then simulates an
 * application restart against the same filesystem root and decrypt-capable key provider
 * ({@code reloadFromDisk()} — the repository restart-equivalent that discards every
 * in-memory cache and reloads committed files, exactly like a process restart), then a
 * signed full GetObject must return the exact 4194304-byte round trip SHA-256
 * {@code 575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45} using the
 * committed manifest CRYPT descriptor (non-secret keyId/generation), never the current
 * catalog.
 *
 * <p>It also reads the committed descriptor back from disk with a fresh
 * {@link FileSystemManifestRepository} (an empty-cache restart instance) and independently
 * authenticated-decrypts the stored ciphertext-envelope artifact with the committed
 * associated-data binding and the retained key generation, proving decryptability after
 * restart from the committed descriptor (ADR 0095 §5, ADR 0060). Runner-only CRYPT key
 * material and the {@code transform-crypt-v1} catalog are wired exactly as in
 * {@link TransformCryptCucumberConfig}; no secret bytes enter this test's assertions, and
 * the shared feature file is read-only and untouched.
 */
@SpringBootTest(
    classes = RequirementsTestApp.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "admin.server.port=0",
        "storage.engine.filesystem.root=target/storage-engine-it/restart-crypt-safety",
        "storage.engine.filesystem.node-count=1",
        "s3.security.enabled=true",
        "s3.security.region=us-east-1",
        "s3.security.allowed-clock-skew-seconds=900",
        "s3.security.credentials[0].access-key=AKIAMAGRATHEATEST1",
        "s3.security.credentials[0].secret-key=test-secret-key",
        "s3.security.credentials[0].principal=tenant-a-writer",
        "s3.security.allow-rules[0].principal=tenant-a-writer",
        "s3.security.allow-rules[0].action=s3:CreateBucket",
        "s3.security.allow-rules[0].bucket=transform-round-trip",
        "s3.security.allow-rules[1].principal=tenant-a-writer",
        "s3.security.allow-rules[1].action=s3:PutObject",
        "s3.security.allow-rules[1].bucket=transform-round-trip",
        "s3.security.allow-rules[1].key-prefix=",
        "s3.security.allow-rules[2].principal=tenant-a-writer",
        "s3.security.allow-rules[2].action=s3:GetObject",
        "s3.security.allow-rules[2].bucket=transform-round-trip",
        "s3.security.allow-rules[2].key-prefix=",
        "s3.security.key-file=target/security-keys/REQ-TRANSFORM-001/master.key",
        "s3.security.audit-file=target/security-audit/REQ-TRANSFORM-001/events.tsv"
    }
)
@ActiveProfiles("storage-engine")
public class CryptRestartSafetyMechanismTest {

    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";
    private static final String EMPTY_PAYLOAD_HASH =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final String STORAGE_CLASS_HEADER = "x-amz-storage-class";
    private static final String CRYPT_STORAGE_CLASS = "TRANSFORM_CRYPT";
    private static final String BUCKET = "transform-round-trip";
    private static final String KEY = "transforms/2026/transform-crypt-v1/restart-safety.bin";
    private static final Path STORAGE_ROOT =
        Path.of("target/storage-engine-it/restart-crypt-safety");
    private static final long EXPECTED_LENGTH = 4194304L;
    private static final String EXPECTED_SHA256 =
        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EXPECTED_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";

    /** Runner-only CRYPT key material (ADR 0095 §5): non-secret id/generation
     *  crypt-key-001/gen 1; AES-256 key bytes never enter manifests or diagnostics. */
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
    private ObjectProvider<StorageEngineReactiveS3ObjectRepository> objectRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveBucketRepository> bucketRepository;

    private WebTestClient client;

    @DynamicPropertySource
    static void catalogProperties(DynamicPropertyRegistry registry) {
        try {
            Path catalogRoot = Files.createTempDirectory("magrathea-restart-crypt-catalog-");
            registry.add("storage.engine.policies.dir",
                () -> extractCatalogDir(catalogRoot, "storage-policies",
                    List.of("minio-standard.yaml", "pipeline-streaming.yaml", "plain-streaming.yaml",
                        "ec-4-2.yaml", "transform-compress-v1.yaml", "transform-crypt-v1.yaml"))
                    .toString());
            registry.add("storage.engine.devices.dir",
                () -> extractCatalogDir(catalogRoot, "storage-devices",
                    List.of("local-disk-0.yaml")).toString());
            registry.add("storage.engine.disksets.dir",
                () -> extractCatalogDir(catalogRoot, "disk-sets",
                    List.of("default-diskset.yaml")).toString());
            registry.add("storage.engine.crypt.key-file",
                () -> extractCatalogDir(catalogRoot, "storage-keys",
                    List.of("transform-crypt-v1.keys.properties"))
                    .resolve("transform-crypt-v1.keys.properties").toString());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Path extractCatalogDir(Path catalogRoot, String classpathDir, List<String> fileNames) {
        try {
            Path dir = catalogRoot.resolve(classpathDir);
            Files.createDirectories(dir);
            ClassLoader cl = Thread.currentThread().getContextClassLoader();
            for (String fileName : fileNames) {
                String resourcePath = classpathDir + "/" + fileName;
                try (InputStream in = cl.getResourceAsStream(resourcePath)) {
                    if (in == null) {
                        throw new IOException("Classpath resource not found: " + resourcePath);
                    }
                    Files.write(dir.resolve(fileName), in.readAllBytes());
                }
            }
            return dir;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    void cryptObjectDecryptsExactlyAfterRestartEquivalentFromCommittedDescriptor() {
        // Reset BOTH the durable bucket registry and the object store (mirroring
        // TransformCryptSteps.resetState) so state from an earlier run in the same storage
        // root cannot cause a spurious 409 BucketAlreadyExists or stale cache.
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        // Dedicated fresh restart root (isolated from the Cucumber runners' shared
        // "current" symlink), so the restart evidence is deterministic and self-contained.
        cleanRestartRoot();
        putBucket(BUCKET);

        byte[] fixture = fixtureBytes();
        // Write a CRYPT object: signed PutObject selecting TRANSFORM_CRYPT (transform-crypt-v1).
        Response put = signedPutObject(BUCKET, KEY, fixture);
        assertEquals(200, put.status(), put.bodyAsString());
        assertEquals("\"" + EXPECTED_ETAG + "\"", put.etag(),
            "PutObject ETag must be the plaintext MD5 ETag");
        assertNotEquals(0, fixture.length);

        // Restart-equivalent: discard all in-memory caches and reload committed files from
        // the same filesystem root, exactly like a process restart (repository restart
        // simulation used across the storage-engine suites). The decrypt-capable key provider
        // retains key generation 1 from the same runner config.
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reloadFromDisk);

        // Signed full GetObject after restart must return the exact 4 MiB round trip using
        // the committed manifest CRYPT descriptor, never the current catalog.
        Response get = signedGetObject(BUCKET, KEY);
        assertEquals(200, get.status(), get.bodyAsString());
        assertEquals(EXPECTED_LENGTH, get.body().length,
            "post-restart GetObject body length must be exactly 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(get.body()),
            "post-restart GetObject body SHA-256 must match the committed plaintext");

        // Prove decryptability from the committed descriptor: a fresh (empty-cache restart)
        // manifest repository reads the committed CRYPT descriptor back from disk, and an
        // independent authenticated decode of the stored ciphertext-envelope artifact with
        // the committed binding returns the exact plaintext.
        Properties manifest = loadCommittedManifest();
        assertEquals("transform-crypt-v1", manifest.getProperty("policyId"));
        assertEquals("TRANSFORM_CRYPT", manifest.getProperty("storageClassId"));
        assertEquals(CRYPT_KEY_ID, manifest.getProperty("encryption.keyId"),
            "committed descriptor must record the non-secret key identity");
        assertEquals(String.valueOf(CRYPT_GENERATION), manifest.getProperty("encryption.generation"),
            "committed descriptor must record the retained key generation");
        assertEquals("AES_GCM", manifest.getProperty("encryption.algorithm"));
        assertEquals("1", manifest.getProperty("encryption.envelopeVersion"));
        assertEquals("128", manifest.getProperty("encryption.tagSize"));
        assertNotNull(manifest.getProperty("encryption.framing"),
            "committed descriptor must record the framing");
        assertEquals(String.valueOf(EXPECTED_LENGTH), manifest.getProperty("encryption.decodedLength"));
        assertEquals(EXPECTED_SHA256, manifest.getProperty("encryption.decodedChecksum.value"),
            "committed descriptor decoded SHA-256 must match the plaintext");

        String binding = manifest.getProperty("encryption.binding");
        Path artifact = wholeObjectArtifact(manifest);
        byte[] ciphertext = readBytes(artifact);
        byte[] decoded = decodeEnvelopeStream(ciphertext, binding);
        assertEquals(EXPECTED_LENGTH, decoded.length,
            "fresh-instance authenticated decode length must be 4194304");
        assertEquals(EXPECTED_SHA256, sha256Hex(decoded),
            "fresh-instance authenticated decode SHA-256 must match the committed plaintext");
    }

    // ── Committed-descriptor read-back helpers ─────────────────────────────────

    private Properties loadCommittedManifest() {
        List<Path> references = referenceFilesFor(BUCKET, KEY);
        assertEquals(1, references.size(),
            "expected one S3 object reference for " + BUCKET + "/" + KEY);
        Properties reference = loadProperties(references.getFirst());
        String manifestId = reference.getProperty("manifestId");
        assertNotNull(manifestId, "object reference must record a manifestId");
        Path manifestPath = STORAGE_ROOT.resolve("metadata/manifests")
            .resolve(manifestId + ".properties");
        assertTrue(Files.exists(manifestPath),
            "committed manifest should exist: " + manifestPath);
        // Read back with a fresh (empty-cache restart) manifest repository, not the running
        // app's cached instance, proving the committed CRYPT descriptor round-trips from disk.
        FileSystemManifestRepository freshRepo =
            new FileSystemManifestRepository(STORAGE_ROOT.resolve("metadata/manifests"));
        try {
            var restored = freshRepo.findEncryptionDescriptor(
                com.example.magrathea.storageengine.domain.valueobject.ManifestId.of(
                    java.util.UUID.fromString(manifestId)))
                .block();
            assertNotNull(restored);
            assertTrue(restored.isPresent(), "fresh restart manifest descriptor must be present");
            com.example.magrathea.storageengine.application.port.EncryptionDescriptor descriptor =
                restored.orElseThrow();
            assertEquals(CRYPT_KEY_ID, descriptor.keyId(),
                "fresh restart read-back keyId must match the committed descriptor");
            assertEquals(CRYPT_GENERATION, descriptor.generation(),
                "fresh restart read-back generation must match the committed descriptor");
            assertEquals("AES_GCM", descriptor.algorithm());
            assertEquals(1, descriptor.envelopeVersion());
            assertEquals(128, descriptor.tagSize());
            assertEquals(EXPECTED_SHA256, descriptor.decodedChecksum().value(),
                "fresh restart read-back decoded SHA-256 must match the committed plaintext");
        } catch (RuntimeException e) {
            throw new IllegalStateException("fresh restart manifest descriptor read-back failed", e);
        }
        return loadProperties(manifestPath);
    }

    private Path wholeObjectArtifact(Properties manifest) {
        int count = Integer.parseInt(manifest.getProperty(
            "artifactCount", manifest.getProperty("chunkCount", "0")));
        for (int i = 0; i < count; i++) {
            String prefix = manifest.containsKey("artifactCount")
                ? "artifact." + i + "." : "chunk." + i + ".";
            if ("WHOLE_OBJECT".equals(manifest.getProperty(prefix + "kind"))) {
                return STORAGE_ROOT.resolve("nodes/node-001/whole-objects")
                    .resolve(manifest.getProperty(prefix + "artifactId"));
            }
        }
        throw new IllegalStateException("no WHOLE_OBJECT artifact in committed manifest");
    }

    private List<Path> referenceFilesFor(String bucketName, String key) {
        Path referencesRoot = STORAGE_ROOT.resolve("metadata/s3-object-references");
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

    private static Properties loadProperties(Path path) {
        Properties properties = new Properties();
        try {
            properties.load(new StringReader(readString(path)));
            return properties;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // ── Signed S3 helpers ──────────────────────────────────────────────────────

    private void putBucket(String bucketName) {
        int status = signedRequest("PUT", "/" + bucketName, EMPTY_PAYLOAD_HASH)
            .exchange()
            .returnResult(byte[].class)
            .getStatus()
            .value();
        assertEquals(200, status, "bucket create should succeed: " + bucketName);
    }

    private Response signedPutObject(String bucketName, String key, byte[] bytes) {
        String payloadHash = sha256Hex(bytes);
        var request = signedRequest("PUT", "/" + bucketName + "/" + key, payloadHash)
            .header(STORAGE_CLASS_HEADER, CRYPT_STORAGE_CLASS);
        var result = request
            .bodyValue(bytes)
            .exchange()
            .expectBody(byte[].class)
            .returnResult();
        return new Response(result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    private Response signedGetObject(String bucketName, String key) {
        var result = signedRequest("GET", "/" + bucketName + "/" + key, EMPTY_PAYLOAD_HASH)
            .exchange()
            .expectBody(byte[].class)
            .returnResult();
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
            Mac mac = Mac.getInstance("HmacSHA256");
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

    private static String sha256Hex(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    // ── Fixture + authenticated decode ─────────────────────────────────────────

    /**
     * Removes any prior restart-safety evidence and re-creates the dedicated cluster layout
     * (nodes/devices/metadata dirs), giving a deterministic fresh filesystem root for the
     * restart probe.
     */
    private void cleanRestartRoot() {
        try {
            deleteRecursively(STORAGE_ROOT);
            Files.createDirectories(STORAGE_ROOT.resolve("nodes/node-001/chunks"));
            Files.createDirectories(STORAGE_ROOT.resolve("nodes/node-001/whole-objects"));
            Files.createDirectories(STORAGE_ROOT.resolve("devices/bucket"));
            Files.createDirectories(STORAGE_ROOT.resolve("devices/dedup"));
            Files.createDirectories(STORAGE_ROOT.resolve("metadata/manifests"));
            Files.createDirectories(STORAGE_ROOT.resolve("metadata/content-address-index"));
            Files.createDirectories(STORAGE_ROOT.resolve("metadata/s3-object-references"));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to prepare restart storage root", e);
        }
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

    private static byte[] fixtureBytes() {
        byte[] generated = new byte[Math.toIntExact(EXPECTED_LENGTH)];
        for (int i = 0; i < generated.length; i++) {
            generated[i] = (byte) ((i * 31 + 17) & 0xff);
        }
        assertEquals(EXPECTED_SHA256, sha256Hex(generated), "fixture SHA-256 mismatch");
        return generated;
    }

    /**
     * Authenticated-encryption envelope decoder for restart evidence: parses the
     * length-prefixed MAGCRYP1 envelope stream and AES-256-GCM decrypts each frame with
     * the runner fixture key and the committed associated-data binding, returning the
     * exact plaintext. A tampered tag or wrong binding fails closed (no plaintext).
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

    private static String readString(Path path) {
        try {
            return Files.readString(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] readBytes(Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private record SignedHeaders(String amzDate, String payloadHash, String authorization) {}

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }

        String etag() {
            String value = headers.getETag();
            return value == null ? null : value;
        }
    }
}
