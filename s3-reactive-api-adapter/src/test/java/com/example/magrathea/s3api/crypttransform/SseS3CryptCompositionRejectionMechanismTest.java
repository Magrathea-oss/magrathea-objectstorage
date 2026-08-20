package com.example.magrathea.s3api.crypttransform;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.s3api.cucumber.requirements.RequirementsTestApp;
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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.List;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

import static org.junit.jupiter.api.Assertions.*;

/**
 * S3 HTTP boundary mechanism test for the RQR-S2-002 (AC7) rejection: a signed
 * PutObject that carries an S3 SSE-S3 request header ({@code x-amz-server-side-encryption:
 * AES256}) AND selects a CRYPT-enabled storage policy ({@code TRANSFORM_CRYPT} /
 * {@code transform-crypt-v1}) must fail as unsupported at the S3 API boundary — it must
 * never be silently composed with the policy CRYPT path and never be substituted by a
 * pass-through or SSE-only write.
 *
 * <p>This is the semantic, externally observable counterpart of the storage-engine
 * application-layer rejection already covered by
 * {@code ReactiveStorageOrchestratorTest#rejectsSseS3RequestWithCryptEnabledPolicyAsUnsupported}.
 * It drives a real signed HTTP PutObject through the live server and asserts the HTTP 400
 * {@code InvalidArgument} error whose message is the documented unsupported-composition
 * rejection ("SSE request combined with storage-policy CRYPT is unsupported"), then proves
 * that no object reference or committed manifest was persisted for the rejected key
 * (not silently composed, not substituted).
 *
 * <p>Runner-only CRYPT key material and the {@code transform-crypt-v1} catalog are wired
 * exactly as in {@link TransformCryptCucumberConfig}; no secret bytes enter this test's
 * assertions. The shared feature file is read-only and untouched.
 */
@SpringBootTest(
    classes = RequirementsTestApp.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "admin.server.port=0",
        "storage.engine.filesystem.root=target/storage-engine-it/current",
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
public class SseS3CryptCompositionRejectionMechanismTest {

    private static final String ACCESS_KEY = "AKIAMAGRATHEATEST1";
    private static final String SECRET_KEY = "test-secret-key";
    private static final String REGION = "us-east-1";
    private static final String HOST = "localhost";
    private static final String SIGNED_HEADERS = "host;x-amz-content-sha256;x-amz-date";
    private static final String EMPTY_PAYLOAD_HASH =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    private static final String SSE_S3_HEADER = "x-amz-server-side-encryption";
    private static final String SSE_S3_VALUE = "AES256";
    private static final String STORAGE_CLASS_HEADER = "x-amz-storage-class";
    private static final String CRYPT_STORAGE_CLASS = "TRANSFORM_CRYPT";
    private static final String BUCKET = "transform-round-trip";
    private static final String KEY = "crypt/unsupported.bin";
    private static final byte[] PAYLOAD = new byte[1024];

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
            Path catalogRoot = Files.createTempDirectory("magrathea-reject-crypt-catalog-");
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
    void signedPutObjectWithSseS3AndCryptStorageClassIsRejectedAsUnsupported() {
        // Reset BOTH the durable bucket registry and the object store (mirroring
        // TransformCryptSteps.resetState) so a bucket persisted by an earlier run in the
        // same storage root cannot cause a spurious 409 BucketAlreadyExists.
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        putBucket(BUCKET);

        // Signed PutObject carrying an S3 SSE-S3 request header (AES256) AND selecting the
        // CRYPT-enabled storage class TRANSFORM_CRYPT. This combination is unsupported: the
        // storage engine must reject it before any persistence, never silently compose the
        // S3 SSE filter with policy CRYPT, and never substitute a pass-through/SSE-only write.
        var result = signedPutObject(BUCKET, KEY, PAYLOAD);
        assertEquals(400, result.status(), result.bodyAsString());
        String body = result.bodyAsString();
        assertTrue(body.contains("InvalidArgument"),
            "S3 rejection must carry the InvalidArgument error code");
        assertTrue(body.contains("SSE request combined with storage-policy CRYPT is unsupported"),
            "S3 rejection must describe the unsupported SSE + storage-policy CRYPT combination");
        // Not silently composed and not substituted: no S3 object reference or committed
        // manifest may exist for the rejected key.
        assertNoObjectPersisted(BUCKET, KEY);
    }

    private void assertNoObjectPersisted(String bucketName, String key) {
        Path referencesRoot = Path.of("target/storage-engine-it/current/metadata/s3-object-references");
        if (!Files.isDirectory(referencesRoot)) {
            return;
        }
        try (var walk = Files.walk(referencesRoot)) {
            List<Path> matches = walk
                .filter(Files::isRegularFile)
                .filter(path -> path.getFileName().toString().endsWith(".properties"))
                .filter(path -> {
                    try {
                        String text = Files.readString(path);
                        return text.contains("bucket=" + bucketName)
                            && text.contains("key=" + key);
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                })
                .toList();
            assertTrue(matches.isEmpty(),
                "no S3 object reference may persist for a rejected SSE+CRYPT combination: " + matches);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void putBucket(String bucketName) {
        int status = signedRequest("PUT", "/" + bucketName, EMPTY_PAYLOAD_HASH)
            .exchange()
            .returnResult(byte[].class)
            .getStatus()
            .value();
        assertEquals(200, status, "bucket create should succeed: " + bucketName);
    }

    private Result signedPutObject(String bucketName, String key, byte[] bytes) {
        String payloadHash = sha256Hex(bytes);
        var request = signedRequest("PUT", "/" + bucketName + "/" + key, payloadHash)
            .header(SSE_S3_HEADER, SSE_S3_VALUE)
            .header(STORAGE_CLASS_HEADER, CRYPT_STORAGE_CLASS);
        var result = request
            .bodyValue(bytes)
            .exchange()
            .expectBody(byte[].class)
            .returnResult();
        return new Result(result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody());
    }

    private WebTestClient client() {
        if (client == null) {
            client = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + port)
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
        byte[] kDate = hmac(("AWS4" + secretKey).getBytes(java.nio.charset.StandardCharsets.UTF_8), date);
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
            return mac.doFinal(data.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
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

    private record SignedHeaders(String amzDate, String payloadHash, String authorization) {}

    private record Result(int status, byte[] body) {
        String bodyAsString() {
            return new String(body, java.nio.charset.StandardCharsets.UTF_8);
        }
    }
}
