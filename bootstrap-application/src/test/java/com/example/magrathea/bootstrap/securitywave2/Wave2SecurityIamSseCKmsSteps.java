package com.example.magrathea.bootstrap.securitywave2;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.s3api.security.FileS3SecurityAuditSink;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

public final class Wave2SecurityIamSseCKmsSteps {

    private static final String REGION = "us-east-1";
    private static final DateTimeFormatter AMZ_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DATE_STAMP_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final String SSEC_PLAIN_MARKER = "WAVE2-SSEC-PLAINTEXT-NEVER-ON-DISK-991122";

    private static final String ADMIN_AK = "AKIAWAVE2ADMIN000001";
    private static final String ADMIN_SK = "wave2-admin-secret-key-000001";
    private static final String ALICE_AK = "AKIAWAVE2ALICE000001";
    private static final String ALICE_SK = "wave2-alice-secret-key-000001";
    private static final String BOB_AK = "AKIAWAVE2BOB00000001";
    private static final String BOB_SK = "wave2-bob-secret-key-00000001";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    private final List<String> productionStartupErrors = new ArrayList<>();

    // Scenario 2 state
    private int unsignedPutStatus;
    private String homelabAccessKey;
    private String homelabSecretKey;
    private byte[] homelabRetrievedAfterRestart;
    private boolean homelabAuditIntegrityVerified;

    // Scenario 3 state
    private int aliceOwnEncryptedPutStatus;
    private int aliceBobPrefixPutStatus;
    private int bobAllowedIpEncryptedPutStatus;
    private int bobWrongIpPutStatus;
    private int bobUnencryptedPutStatus;

    // Scenario 4 state
    private byte[] ssecOriginalPayload;
    private byte[] rawKeyA;
    private String keyABase64;
    private String keyAMd5Base64;
    private byte[] rawKeyB;
    private String keyBBase64;
    private String keyBMd5Base64;
    private int headMissingKeyStatus;
    private int getMissingKeyStatus;
    private int headWrongKeyStatus;
    private int getWrongKeyStatus;
    private byte[] fullDecryptedWithKeyA;
    private byte[] rangedDecryptedWithKeyA;
    private int copyGetWithKeyAStatus;
    private byte[] copyDecryptedWithKeyB;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    // ── Scenario 1: Production Fail-Closed Startup Validation ──

    @Given("a storage-engine deployment harness for dual-profile security validation")
    public void prepareDualProfileHarness() throws Exception {
        initDirectories();
        productionStartupErrors.clear();
    }

    @When("the operator attempts to boot the {string} profile with conflicting {string} profile, disabled S3 security, an ephemeral storage root, or zero active S3 credentials")
    public void attemptInvalidProductionBoots(String prodProfile, String devProfile) {
        // 1. Simultaneous production + developer profiles
        productionStartupErrors.add(expectBootFailure(
            new String[]{ "storage-engine", prodProfile, devProfile },
            List.of("admin.api.enabled=false")));

        // 2. Disabled S3 security in production
        productionStartupErrors.add(expectBootFailure(
            new String[]{ "storage-engine", prodProfile },
            List.of(
                "admin.api.enabled=false",
                "s3.security.enabled=false",
                "s3.security.allow-ephemeral-root=true")));

        // 3. Ephemeral /tmp storage root when allow-ephemeral-root=false (default)
        productionStartupErrors.add(expectBootFailure(
            new String[]{ "storage-engine", prodProfile },
            List.of(
                "admin.api.enabled=false",
                "s3.security.allow-ephemeral-root=false")));

        // 4. Zero active S3 credentials in production
        productionStartupErrors.add(expectBootFailure(
            new String[]{ "storage-engine", prodProfile },
            List.of(
                "admin.api.enabled=false",
                "s3.security.allow-ephemeral-root=true",
                "s3.security.key-file=" + tempRoot.resolve("prod-master.key").toAbsolutePath())));
    }

    @Then("every invalid {string} boot attempt fails closed before opening traffic with an explicit startup validation error")
    public void verifyAllInvalidProductionBootsFailedClosed(String prodProfile) {
        assertEquals(4, productionStartupErrors.size());
        assertTrue(productionStartupErrors.get(0).contains("Conflicting Spring profiles"),
            productionStartupErrors.get(0));
        assertTrue(productionStartupErrors.get(1).contains("s3.security.enabled must be true"),
            productionStartupErrors.get(1));
        assertTrue(productionStartupErrors.get(2).contains("ephemeral path"),
            productionStartupErrors.get(2));
        assertTrue(productionStartupErrors.get(3).contains("at least one active S3 credential"),
            productionStartupErrors.get(3));
    }

    // ── Scenario 2: Developer Standalone LAN/Homelab Auto-Bootstrap ──

    @Given("a fresh standalone storage directory with zero external OIDC IdP or external KMS configured")
    public void prepareStandaloneDeveloperStorage() throws Exception {
        initDirectories();
    }

    @When("the server starts under the {string} profile, serves signed S3 bucket and object operations using the generated owner-only receipt credentials, and restarts")
    public void bootDeveloperHomelabAndExerciseAcrossRestart(String profiles) throws Exception {
        startServer(profiles.split(","), List.of());

        // Unsigned request must be rejected with 403
        HttpResponse<byte[]> unsignedPut = rawRequest(
            "PUT", "/homelab-backups", "", new byte[0], Map.of());
        unsignedPutStatus = unsignedPut.statusCode();

        // Inspect generated 0600 receipt file
        Path securityDir = tempRoot.resolve("metadata/security");
        Path receiptFile = securityDir.resolve("homelab-root-credentials.properties");
        assertTrue(Files.isRegularFile(receiptFile), "Expected homelab bootstrap receipt at " + receiptFile);
        try {
            Set<PosixFilePermission> perms = Files.getPosixFilePermissions(receiptFile);
            assertEquals(
                Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
                perms,
                "Homelab bootstrap receipt must be owner-only (0600)");
        } catch (UnsupportedOperationException ignored) {
            // Non-POSIX fallback
        }

        Properties receipt = new Properties();
        receipt.load(new StringReader(Files.readString(receiptFile, StandardCharsets.UTF_8)));
        homelabAccessKey = receipt.getProperty("accessKey");
        homelabSecretKey = receipt.getProperty("secretKey");
        assertNotNull(homelabAccessKey);
        assertTrue(homelabAccessKey.startsWith("AKIAHOMELAB"));
        assertNotNull(homelabSecretKey);

        // Verify credential store on disk never stores plaintext secret
        String rawCredsTsv = Files.readString(securityDir.resolve("s3-credentials.tsv"), StandardCharsets.UTF_8);
        assertFalse(rawCredsTsv.contains(homelabSecretKey),
            "Encrypted homelab credential TSV must never contain plaintext secret key");

        // Create bucket and store backup object using generated homelab root credentials
        assertStatus(signedRequest(
            "PUT", "/homelab-backups", "", new byte[0], Map.of(), homelabAccessKey, homelabSecretKey),
            200, "Homelab CreateBucket");
        byte[] backupPayload = "restic-homelab-snapshot-pack-001".getBytes(StandardCharsets.UTF_8);
        assertStatus(signedRequest(
            "PUT", "/homelab-backups/snapshots/pack-001.bin", "", backupPayload,
            Map.of("Content-Type", "application/octet-stream"), homelabAccessKey, homelabSecretKey),
            200, "Homelab PutObject");

        // Restart under developer profile and verify generated credentials remain authoritative
        stopContext();
        startServer(profiles.split(","), List.of());

        Properties receiptAfterRestart = new Properties();
        receiptAfterRestart.load(new StringReader(Files.readString(receiptFile, StandardCharsets.UTF_8)));
        assertEquals(homelabAccessKey, receiptAfterRestart.getProperty("accessKey"),
            "Restart must reload durable homelab credentials rather than overwriting them");

        HttpResponse<byte[]> getAfterRestart = signedRequest(
            "GET", "/homelab-backups/snapshots/pack-001.bin", "", new byte[0], Map.of(),
            homelabAccessKey, homelabSecretKey);
        assertStatus(getAfterRestart, 200, "Homelab GetObject after restart");
        homelabRetrievedAfterRestart = getAfterRestart.body();

        stopContext();
        try (FileS3SecurityAuditSink verifier =
                new FileS3SecurityAuditSink(securityDir.resolve("s3-audit.tsv"))) {
            homelabAuditIntegrityVerified = verifier.verifyIntegrity() && !verifier.events().isEmpty();
        }
    }

    @Then("unsigned S3 requests are rejected with HTTP 403, the generated owner-only receipt credentials authenticate and persist objects durably across the restart, and the durable hash-chained audit file passes integrity verification")
    public void assertHomelabAutoBootstrapOutcomes() {
        assertEquals(403, unsignedPutStatus);
        assertArrayEquals(
            "restic-homelab-snapshot-pack-001".getBytes(StandardCharsets.UTF_8),
            homelabRetrievedAfterRestart);
        assertTrue(homelabAuditIntegrityVerified, "Homelab hash-chained audit file must verify cleanly");
    }

    // ── Scenario 3: Live IAM Policy Variables + Bucket Policy CIDR & SSE Condition Enforcement ──

    @Given("a live secured storage-engine server with mapped ARN principals {string} and {string}")
    public void startSecuredServerWithMappedArnPrincipals(String user1, String user2) throws Exception {
        initDirectories();
        String aliceIamPolicy = """
            {"Version":"2012-10-17","Statement":[
              {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],
               "Resource":"arn:aws:s3:::tenant-vault/%{aws:username}/*"}
            ]}
            """.replace("\n", " ");

        List<String> props = List.of(
            "s3.security.enabled=true",
            "s3.security.trust-forwarded-for=true",
            "s3.security.key-file=" + tempRoot.resolve("security/iam-master.key").toAbsolutePath(),
            "s3.security.audit-file=" + tempRoot.resolve("security/iam-audit.tsv").toAbsolutePath(),
            "s3.security.credentials[0].access-key=" + ADMIN_AK,
            "s3.security.credentials[0].secret-key=" + ADMIN_SK,
            "s3.security.credentials[0].principal=vault-admin",
            "s3.security.credentials[0].principal-arn=arn:aws:iam::111122223333:root",
            "s3.security.credentials[0].account-id=111122223333",
            "s3.security.credentials[1].access-key=" + ALICE_AK,
            "s3.security.credentials[1].secret-key=" + ALICE_SK,
            "s3.security.credentials[1].principal=" + user1,
            "s3.security.credentials[1].principal-arn=arn:aws:iam::111122223333:user/" + user1,
            "s3.security.credentials[1].account-id=111122223333",
            "s3.security.credentials[2].access-key=" + BOB_AK,
            "s3.security.credentials[2].secret-key=" + BOB_SK,
            "s3.security.credentials[2].principal=" + user2,
            "s3.security.credentials[2].principal-arn=arn:aws:iam::222233334444:user/" + user2,
            "s3.security.credentials[2].account-id=222233334444",
            "s3.security.allow-rules[0].principal=vault-admin",
            "s3.security.allow-rules[0].action=*",
            "s3.security.allow-rules[0].bucket=*",
            "s3.security.principal-policies." + user1 + "=" + aliceIamPolicy);

        startServer(new String[]{ "storage-engine" }, props);
        assertStatus(signedRequest(
            "PUT", "/tenant-vault", "", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK),
            200, "CreateBucket tenant-vault");
    }

    @When("{string} accesses her {string} prefix via IAM policy and a Bucket Policy grants {string} access to {string} only from CIDR {string} while denying unencrypted PutObject uploads without {string}")
    public void exerciseIamAndBucketPolicyConditions(
            String alice, String homePrefix, String bob, String sharedPrefix, String cidr, String sseHeader)
            throws Exception {
        String bucketPolicy = """
            {
              "Version": "2012-10-17",
              "Statement": [
                {
                  "Effect": "Allow",
                  "Principal": {"AWS": "arn:aws:iam::222233334444:user/%s"},
                  "Action": ["s3:GetObject", "s3:PutObject"],
                  "Resource": "arn:aws:s3:::tenant-vault/%s*",
                  "Condition": {
                    "IpAddress": {"aws:SourceIp": "%s"}
                  }
                },
                {
                  "Effect": "Deny",
                  "Principal": "*",
                  "Action": "s3:PutObject",
                  "Resource": "arn:aws:s3:::tenant-vault/*",
                  "Condition": {
                    "Null": {"s3:%s": "true"}
                  }
                }
              ]
            }
            """.formatted(bob, sharedPrefix, cidr, sseHeader);

        assertStatus(signedRequest(
            "PUT", "/tenant-vault", "policy",
            bucketPolicy.getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "application/json"),
            ADMIN_AK, ADMIN_SK), 200, "PutBucketPolicy");

        byte[] data = "classified-record".getBytes(StandardCharsets.UTF_8);

        aliceOwnEncryptedPutStatus = signedRequest(
            "PUT", "/tenant-vault/alice/notes.txt", "", data,
            Map.of("x-amz-server-side-encryption", "AES256"),
            ALICE_AK, ALICE_SK).statusCode();

        aliceBobPrefixPutStatus = signedRequest(
            "PUT", "/tenant-vault/bob/notes.txt", "", data,
            Map.of("x-amz-server-side-encryption", "AES256"),
            ALICE_AK, ALICE_SK).statusCode();

        bobAllowedIpEncryptedPutStatus = signedRequest(
            "PUT", "/tenant-vault/shared/report.txt", "", data,
            Map.of(
                "X-Forwarded-For", "10.77.4.12",
                "x-amz-server-side-encryption", "AES256"),
            BOB_AK, BOB_SK).statusCode();

        bobWrongIpPutStatus = signedRequest(
            "PUT", "/tenant-vault/shared/report-blocked-ip.txt", "", data,
            Map.of(
                "X-Forwarded-For", "192.168.9.9",
                "x-amz-server-side-encryption", "AES256"),
            BOB_AK, BOB_SK).statusCode();

        bobUnencryptedPutStatus = signedRequest(
            "PUT", "/tenant-vault/shared/report-unencrypted.txt", "", data,
            Map.of("X-Forwarded-For", "10.77.4.12"),
            BOB_AK, BOB_SK).statusCode();
    }

    @Then("{string} can write encrypted objects under {string} but is denied under {string}, {string} is allowed from {string} when supplying {string} and denied from {string} or when omitting the encryption header")
    public void verifyIamAndBucketPolicyOutcomes(
            String alice, String alicePrefix, String bobPrefix, String bob,
            String allowedIp, String sseHdr, String deniedIp) {
        assertEquals(200, aliceOwnEncryptedPutStatus, "Alice encrypted PUT under alice/ must succeed");
        assertEquals(403, aliceBobPrefixPutStatus, "Alice PUT under bob/ must be denied");
        assertEquals(200, bobAllowedIpEncryptedPutStatus, "Bob PUT from allowed CIDR with SSE header must succeed");
        assertEquals(403, bobWrongIpPutStatus, "Bob PUT from outside CIDR must be denied");
        assertEquals(403, bobUnencryptedPutStatus, "Bob PUT omitting SSE header must be explicitly denied");
    }

    // ── Scenario 4: Multi-Frame 64 KiB Streaming SSE-C & CopyObject Re-Encryption ──

    @Given("a live secured storage-engine server for streaming SSE-C validation")
    public void startServerForStreamingSseC() throws Exception {
        initDirectories();
        List<String> props = List.of(
            "s3.security.enabled=true",
            "s3.security.key-file=" + tempRoot.resolve("security/ssec-master.key").toAbsolutePath(),
            "s3.security.audit-file=" + tempRoot.resolve("security/ssec-audit.tsv").toAbsolutePath(),
            "s3.security.credentials[0].access-key=" + ADMIN_AK,
            "s3.security.credentials[0].secret-key=" + ADMIN_SK,
            "s3.security.credentials[0].principal=ssec-operator",
            "s3.security.credentials[0].principal-arn=arn:aws:iam::111122223333:user/ssec-operator",
            "s3.security.credentials[0].account-id=111122223333",
            "s3.security.allow-rules[0].principal=ssec-operator",
            "s3.security.allow-rules[0].action=*",
            "s3.security.allow-rules[0].bucket=*");
        startServer(new String[]{ "storage-engine" }, props);
        assertStatus(signedRequest(
            "PUT", "/ssec-bucket", "", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK),
            200, "CreateBucket ssec-bucket");
    }

    @When("the client uploads a {int}-byte object {string} with a 256-bit SSE-C customer key A, probes HeadObject and GetObject without a key and with wrong key B, reads full and ranged bytes with key A, and copies the object to {string} under customer key B")
    public void exerciseMultiFrameStreamingSseC(int payloadSize, String key1, String key2) throws Exception {
        ssecOriginalPayload = deterministicMarkedPayload(payloadSize);
        rawKeyA = new byte[32];
        rawKeyB = new byte[32];
        SecureRandom rng = new SecureRandom();
        rng.nextBytes(rawKeyA);
        rng.nextBytes(rawKeyB);
        if (Arrays.equals(rawKeyA, rawKeyB)) {
            rawKeyB[0] ^= 0x5A;
        }
        keyABase64 = Base64.getEncoder().encodeToString(rawKeyA);
        keyAMd5Base64 = Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(rawKeyA));
        keyBBase64 = Base64.getEncoder().encodeToString(rawKeyB);
        keyBMd5Base64 = Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(rawKeyB));

        Map<String, String> keyAHeaders = Map.of(
            "x-amz-server-side-encryption-customer-algorithm", "AES256",
            "x-amz-server-side-encryption-customer-key", keyABase64,
            "x-amz-server-side-encryption-customer-key-MD5", keyAMd5Base64);
        Map<String, String> keyBHeaders = Map.of(
            "x-amz-server-side-encryption-customer-algorithm", "AES256",
            "x-amz-server-side-encryption-customer-key", keyBBase64,
            "x-amz-server-side-encryption-customer-key-MD5", keyBMd5Base64);

        HttpResponse<byte[]> putRes = signedRequest(
            "PUT", "/ssec-bucket/" + key1, "", ssecOriginalPayload, keyAHeaders, ADMIN_AK, ADMIN_SK);
        assertStatus(putRes, 200, "SSE-C PutObject");
        assertEquals("AES256",
            putRes.headers().firstValue("x-amz-server-side-encryption-customer-algorithm").orElse(""));
        assertEquals(keyAMd5Base64,
            putRes.headers().firstValue("x-amz-server-side-encryption-customer-key-MD5").orElse(""));

        // Probes without key -> 400
        headMissingKeyStatus = signedRequest(
            "HEAD", "/ssec-bucket/" + key1, "", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK).statusCode();
        getMissingKeyStatus = signedRequest(
            "GET", "/ssec-bucket/" + key1, "", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK).statusCode();

        // Probes with wrong key B -> 403
        headWrongKeyStatus = signedRequest(
            "HEAD", "/ssec-bucket/" + key1, "", new byte[0], keyBHeaders, ADMIN_AK, ADMIN_SK).statusCode();
        getWrongKeyStatus = signedRequest(
            "GET", "/ssec-bucket/" + key1, "", new byte[0], keyBHeaders, ADMIN_AK, ADMIN_SK).statusCode();

        // HEAD + Full GET + Cross-frame Range GET (bytes 60000-135000 spanning frames 0, 1, and 2) with key A
        HttpResponse<byte[]> headOk = signedRequest(
            "HEAD", "/ssec-bucket/" + key1, "", new byte[0], keyAHeaders, ADMIN_AK, ADMIN_SK);
        assertStatus(headOk, 200, "SSE-C HeadObject with Key A");
        assertEquals(String.valueOf(payloadSize),
            headOk.headers().firstValue("Content-Length").orElse(""));

        HttpResponse<byte[]> getOk = signedRequest(
            "GET", "/ssec-bucket/" + key1, "", new byte[0], keyAHeaders, ADMIN_AK, ADMIN_SK);
        assertStatus(getOk, 200, "SSE-C GetObject with Key A");
        fullDecryptedWithKeyA = getOk.body();

        Map<String, String> rangeHeaders = new LinkedHashMap<>(keyAHeaders);
        rangeHeaders.put("Range", "bytes=60000-135000");
        HttpResponse<byte[]> rangeOk = signedRequest(
            "GET", "/ssec-bucket/" + key1, "", new byte[0], rangeHeaders, ADMIN_AK, ADMIN_SK);
        assertStatus(rangeOk, 206, "SSE-C Ranged GetObject with Key A");
        rangedDecryptedWithKeyA = rangeOk.body();

        // CopyObject decrypting source with Key A and re-encrypting destination with Key B
        Map<String, String> copyHeaders = new LinkedHashMap<>(keyBHeaders);
        copyHeaders.put("x-amz-copy-source", "/ssec-bucket/" + key1);
        copyHeaders.put("x-amz-copy-source-server-side-encryption-customer-algorithm", "AES256");
        copyHeaders.put("x-amz-copy-source-server-side-encryption-customer-key", keyABase64);
        copyHeaders.put("x-amz-copy-source-server-side-encryption-customer-key-MD5", keyAMd5Base64);
        assertStatus(signedRequest(
            "PUT", "/ssec-bucket/" + key2, "", new byte[0], copyHeaders, ADMIN_AK, ADMIN_SK),
            200, "SSE-C CopyObject Key A -> Key B");

        copyGetWithKeyAStatus = signedRequest(
            "GET", "/ssec-bucket/" + key2, "", new byte[0], keyAHeaders, ADMIN_AK, ADMIN_SK).statusCode();
        HttpResponse<byte[]> copyGetKeyB = signedRequest(
            "GET", "/ssec-bucket/" + key2, "", new byte[0], keyBHeaders, ADMIN_AK, ADMIN_SK);
        assertStatus(copyGetKeyB, 200, "SSE-C CopyObject GetObject with Key B");
        copyDecryptedWithKeyB = copyGetKeyB.body();
    }

    @Then("the stored disk artifact carries the {string} streaming header with zero plaintext markers and zero raw customer key bytes anywhere under the storage root, missing-key probes return HTTP 400, wrong-key probes return HTTP 403, full and ranged reads return exact bytes, and {string} decrypts exclusively with customer key B")
    public void assertStreamingSseCInvariants(String expectedMagic, String copiedKey) throws Exception {
        assertEquals(400, headMissingKeyStatus);
        assertEquals(400, getMissingKeyStatus);
        assertEquals(403, headWrongKeyStatus);
        assertEquals(403, getWrongKeyStatus);

        assertArrayEquals(ssecOriginalPayload, fullDecryptedWithKeyA);
        assertArrayEquals(
            Arrays.copyOfRange(ssecOriginalPayload, 60_000, 135_001),
            rangedDecryptedWithKeyA);

        assertEquals(403, copyGetWithKeyAStatus);
        assertArrayEquals(ssecOriginalPayload, copyDecryptedWithKeyB);

        // Scan EVERY file under tempRoot:
        // 1) At least two stored artifacts start with MAGSSEC1\0STRM1
        // 2) ZERO files contain SSEC_PLAIN_MARKER, rawKeyA, keyABase64, rawKeyB, or keyBBase64!
        byte[] magicPrefix = LocalS3KeyManagementService.OBJECT_STREAM_MAGIC_SSEC;
        assertTrue(new String(magicPrefix, StandardCharsets.US_ASCII).startsWith(expectedMagic));
        byte[] plainMarkerBytes = SSEC_PLAIN_MARKER.getBytes(StandardCharsets.US_ASCII);
        byte[] keyAB64Bytes = keyABase64.getBytes(StandardCharsets.US_ASCII);
        byte[] keyBB64Bytes = keyBBase64.getBytes(StandardCharsets.US_ASCII);

        int ssecArtifactsFound = 0;
        try (Stream<Path> walk = Files.walk(tempRoot)) {
            for (Path file : walk.filter(Files::isRegularFile).toList()) {
                byte[] bytes = Files.readAllBytes(file);
                if (startsWith(bytes, magicPrefix)) {
                    ssecArtifactsFound++;
                }
                assertEquals(-1, indexOf(bytes, plainMarkerBytes),
                    "Plaintext marker leaked onto disk in " + file);
                assertEquals(-1, indexOf(bytes, rawKeyA),
                    "Raw SSE-C customer key A bytes leaked onto disk in " + file);
                assertEquals(-1, indexOf(bytes, keyAB64Bytes),
                    "Base64 SSE-C customer key A leaked onto disk in " + file);
                assertEquals(-1, indexOf(bytes, rawKeyB),
                    "Raw SSE-C customer key B bytes leaked onto disk in " + file);
                assertEquals(-1, indexOf(bytes, keyBB64Bytes),
                    "Base64 SSE-C customer key B leaked onto disk in " + file);
            }
        }
        assertTrue(ssecArtifactsFound >= 2,
            "Expected persisted MAGSSEC1 streaming ciphertext artifacts on disk, found " + ssecArtifactsFound);
    }

    // ── Harness & SigV4 Helpers ──

    private void initDirectories() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
        tempRoot = Files.createTempDirectory("magrathea-wave2-sec-root-");
        catalogRoot = Files.createTempDirectory("magrathea-wave2-sec-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
            List.of("minio-standard.yaml", "plain-streaming.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    }

    private void startServer(String[] profiles, List<String> extraProps) {
        List<String> allArgs = new ArrayList<>(List.of(
            "--server.port=0",
            "--admin.api.enabled=false",
            "--storage.health.enabled=false",
            "--storage.engine.integrity.scrub.enabled=false",
            "--storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
            "--storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
            "--storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
            "--storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath()));
        extraProps.forEach(p -> allArgs.add(p.startsWith("--") ? p : "--" + p));
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
            .profiles(profiles)
            .run(allArgs.toArray(String[]::new));
        Environment env = activeContext.getEnvironment();
        activePort = Integer.parseInt(env.getRequiredProperty("local.server.port"));
    }

    private String expectBootFailure(String[] profiles, List<String> extraProps) {
        List<String> allArgs = new ArrayList<>(List.of(
            "--server.port=0",
            "--storage.health.enabled=false",
            "--storage.engine.integrity.scrub.enabled=false",
            "--storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
            "--storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
            "--storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
            "--storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath()));
        extraProps.forEach(p -> allArgs.add(p.startsWith("--") ? p : "--" + p));
        RuntimeException thrown = assertThrows(RuntimeException.class, () -> {
            ConfigurableApplicationContext ctx = new SpringApplicationBuilder(MagratheaApplication.class)
                .profiles(profiles)
                .run(allArgs.toArray(String[]::new));
            ctx.close();
        });
        StringBuilder messages = new StringBuilder();
        Throwable cur = thrown;
        while (cur != null) {
            if (cur.getMessage() != null) {
                messages.append(cur.getMessage()).append(" | ");
            }
            cur = cur.getCause();
        }
        return messages.toString();
    }

    private void stopContext() {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private HttpResponse<byte[]> rawRequest(
            String method, String path, String query, byte[] body, Map<String, String> headers)
            throws Exception {
        String uriStr = "http://127.0.0.1:" + activePort + path
            + (query == null || query.isEmpty() ? "" : "?" + query);
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(uriStr))
            .method(method, body == null || body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach(builder::header);
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private HttpResponse<byte[]> signedRequest(
            String method,
            String path,
            String rawQuery,
            byte[] body,
            Map<String, String> extraHeaders,
            String accessKey,
            String secretKey) throws Exception {
        Instant now = Instant.now();
        String amzDate = AMZ_DATE_FMT.format(now);
        String dateStamp = DATE_STAMP_FMT.format(now);
        String payloadHash = sha256Hex(body == null ? new byte[0] : body);
        String hostHeader = "127.0.0.1:" + activePort;

        TreeMap<String, String> canonicalHeaders = new TreeMap<>();
        canonicalHeaders.put("host", hostHeader);
        canonicalHeaders.put("x-amz-content-sha256", payloadHash);
        canonicalHeaders.put("x-amz-date", amzDate);
        extraHeaders.forEach((k, v) -> {
            String lower = k.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-")) {
                canonicalHeaders.put(lower, v.trim());
            }
        });

        String signedHeadersStr = String.join(";", canonicalHeaders.keySet());
        String canonicalHeadersBlock = canonicalHeaders.entrySet().stream()
            .map(e -> e.getKey() + ":" + e.getValue() + "\n")
            .collect(Collectors.joining());
        String canonicalQuery = canonicalizeQuery(rawQuery);
        String canonicalRequest = method + "\n"
            + path + "\n"
            + canonicalQuery + "\n"
            + canonicalHeadersBlock + "\n"
            + signedHeadersStr + "\n"
            + payloadHash;

        String credentialScope = dateStamp + "/" + REGION + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n"
            + amzDate + "\n"
            + credentialScope + "\n"
            + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));

        byte[] signingKey = getSignatureKey(secretKey, dateStamp, REGION, "s3");
        String signature = HexFormat.of().formatHex(hmacSha256(signingKey, stringToSign));
        String authorization = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + credentialScope
            + ", SignedHeaders=" + signedHeadersStr + ", Signature=" + signature;

        Map<String, String> wireHeaders = new LinkedHashMap<>(extraHeaders);
        wireHeaders.put("x-amz-date", amzDate);
        wireHeaders.put("x-amz-content-sha256", payloadHash);
        wireHeaders.put("Authorization", authorization);
        return rawRequest(method, path, rawQuery, body, wireHeaders);
    }

    private static String canonicalizeQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) {
            return "";
        }
        return Arrays.stream(rawQuery.split("&"))
            .map(param -> {
                int eq = param.indexOf('=');
                String k = eq >= 0 ? param.substring(0, eq) : param;
                String v = eq >= 0 ? param.substring(eq + 1) : "";
                return awsEncode(k) + "=" + awsEncode(v);
            })
            .sorted()
            .collect(Collectors.joining("&"));
    }

    private static String awsEncode(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8)
            .replace("+", "%20")
            .replace("*", "%2A")
            .replace("%7E", "~");
    }

    private static String sha256Hex(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private static byte[] hmacSha256(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] getSignatureKey(
            String secret, String dateStamp, String region, String service) throws Exception {
        byte[] kSecret = ("AWS4" + secret).getBytes(StandardCharsets.UTF_8);
        byte[] kDate = hmacSha256(kSecret, dateStamp);
        byte[] kRegion = hmacSha256(kDate, region);
        byte[] kService = hmacSha256(kRegion, service);
        return hmacSha256(kService, "aws4_request");
    }

    private static byte[] deterministicMarkedPayload(int length) {
        byte[] out = new byte[length];
        for (int i = 0; i < length; i++) {
            out[i] = (byte) ((i * 41 + 19) & 0xFF);
        }
        byte[] marker = SSEC_PLAIN_MARKER.getBytes(StandardCharsets.US_ASCII);
        for (int pos : List.of(256, 65_500, 145_000)) {
            if (pos + marker.length <= out.length) {
                System.arraycopy(marker, 0, out, pos, marker.length);
            }
        }
        return out;
    }

    private static void assertStatus(HttpResponse<byte[]> response, int expected, String label) {
        if (response.statusCode() != expected) {
            fail(label + " expected HTTP " + expected + " but got " + response.statusCode()
                + " body=" + new String(response.body(), StandardCharsets.UTF_8));
        }
    }

    private static boolean startsWith(byte[] data, byte[] prefix) {
        if (data.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (data[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static int indexOf(byte[] haystack, byte[] needle) {
        if (needle.length == 0 || haystack.length < needle.length) {
            return -1;
        }
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files)
            throws IOException {
        Path dir = root.resolve(resourceDir);
        Files.createDirectories(dir);
        ClassLoader cl = Wave2SecurityIamSseCKmsSteps.class.getClassLoader();
        for (String name : files) {
            try (InputStream in = cl.getResourceAsStream(resourceDir + "/" + name)) {
                assertNotNull(in, "Missing classpath resource " + resourceDir + "/" + name);
                Files.write(dir.resolve(name), in.readAllBytes());
            }
        }
        return dir;
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        List<Path> paths = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(root)) {
            walk.forEach(paths::add);
        }
        paths.sort(Comparator.reverseOrder());
        for (Path p : paths) {
            Files.deleteIfExists(p);
        }
    }
}
