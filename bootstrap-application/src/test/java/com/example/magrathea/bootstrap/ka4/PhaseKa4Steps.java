package com.example.magrathea.bootstrap.ka4;

import com.example.magrathea.bootstrap.DurableWanReplicationEngine;
import com.example.magrathea.bootstrap.IlmRemoteColdTierEngine;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.identityaccess.domain.HybridKemSessionAgreement;
import com.example.magrathea.identityaccess.infrastructure.directory.BuiltInLdapAndKerberosKdcAdapter;
import com.example.magrathea.identityaccess.infrastructure.oidc.BuiltInOidcTokenVerifierAdapter;
import com.example.magrathea.identityaccess.infrastructure.pqc.NistPostQuantumCryptoEngine;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMParameters;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.http.client.ReactorResourceFactory;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

public class PhaseKa4Steps {

    private static final String ADMIN_AK = "AKIAWAVE4ADMIN000001";
    private static final String ADMIN_SK = "wave4-super-secret-admin-signing-key-0001";
    private static final String REGION = "us-east-1";
    private static final DateTimeFormatter AMZ_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final List<ConfigurableApplicationContext> startedContexts = new ArrayList<>();
    private final List<Path> tempDirs = new ArrayList<>();

    // Scenario 1: Multi-site WAN
    private ConfigurableApplicationContext siteACtx;
    private ConfigurableApplicationContext siteBCtx;
    private int siteAPort;
    private int siteBPort;
    private Path siteADir;
    private Path siteBDir;

    // Scenario 2: ILM Cold Tiering
    private ConfigurableApplicationContext coldCtx;
    private int coldPort;
    private byte[] expectedColdPayload;

    // Scenario 3: Federation (OIDC, LDAP, Kerberos, WebDAV)
    private ConfigurableApplicationContext fedCtx;
    private int fedPort;
    private String stsAccessKey;
    private String stsSecretKey;
    private String stsSessionToken;

    // Scenario 4 & 5: Post-Quantum Security
    private ConfigurableApplicationContext pqcCtx;
    private int pqcPort;
    private int pqcAdminPort;
    private NistPostQuantumCryptoEngine.KatVerificationOutcome kat768;
    private NistPostQuantumCryptoEngine.KatVerificationOutcome kat1024;
    private HybridKemSessionAgreement clientKemAgreement;
    private String serverHybridKeySha384;
    private JsonNode sealedAuditReceipt;

    @After
    public void tearDown() {
        for (int i = startedContexts.size() - 1; i >= 0; i--) {
            try {
                ConfigurableApplicationContext ctx = startedContexts.get(i);
                if (ctx != null && ctx.isActive()) {
                    ctx.close();
                }
            } catch (Exception ignored) {
            }
        }
        startedContexts.clear();
        for (Path dir : tempDirs) {
            deleteRecursively(dir);
        }
        tempDirs.clear();
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 1: Multi-Site WAN S3-to-S3 Replication
    // ─────────────────────────────────────────────────────

    @Given("two independent secured Magrathea sites {string} and {string} configured for bidirectional Active-Active WAN replication on bucket {string}")
    public void givenTwoSecuredMagratheaSites(String siteAName, String siteBName, String bucket) throws Exception {
        siteAPort = freePort();
        siteBPort = freePort();
        siteADir = createTempDir("ka4-site-a-");
        siteBDir = createTempDir("ka4-site-b-");

        siteACtx = bootServer(siteAPort, 0, siteADir, false, false);
        siteBCtx = bootServer(siteBPort, 0, siteBDir, false, false);

        assertEquals(200, sendSigV4(siteAPort, "PUT", "/" + bucket, new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());
        assertEquals(200, sendSigV4(siteBPort, "PUT", "/" + bucket, new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());

        String replAtoB = "<ReplicationConfiguration>"
            + "<Role>arn:aws:iam::000000000000:role/WanRepl</Role>"
            + "<Rule><ID>a-to-b</ID><Status>Enabled</Status><Prefix></Prefix>"
            + "<Destination><Bucket>http://127.0.0.1:" + siteBPort + "/" + bucket + "</Bucket></Destination>"
            + "</Rule></ReplicationConfiguration>";
        String replBtoA = "<ReplicationConfiguration>"
            + "<Role>arn:aws:iam::000000000000:role/WanRepl</Role>"
            + "<Rule><ID>b-to-a</ID><Status>Enabled</Status><Prefix></Prefix>"
            + "<Destination><Bucket>http://127.0.0.1:" + siteAPort + "/" + bucket + "</Bucket></Destination>"
            + "</Rule></ReplicationConfiguration>";

        assertEquals(200, sendSigV4(siteAPort, "PUT", "/" + bucket + "?replication",
            replAtoB.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"), ADMIN_AK, ADMIN_SK, null).statusCode());
        assertEquals(200, sendSigV4(siteBPort, "PUT", "/" + bucket + "?replication",
            replBtoA.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"), ADMIN_AK, ADMIN_SK, null).statusCode());
        var getReplA = sendSigV4(siteAPort, "GET", "/" + bucket + "?replication", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, getReplA.statusCode(), "GetBucketReplication on Site A: " + new String(getReplA.body(), StandardCharsets.UTF_8));
    }

    @When("{string} uploads {string} and {string} uploads {string} while both sites are online")
    public void whenBothSitesUploadOnline(String sA, String keyA, String sB, String keyB) throws Exception {
        var getReplBody = new String(sendSigV4(siteAPort, "GET", "/geo-shared?replication",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).body(), StandardCharsets.UTF_8);
        var putA = sendSigV4(siteAPort, "PUT", "/geo-shared/" + keyA,
            "{\"origin\":\"site-a\"}".getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "application/json"), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, putA.statusCode());
        assertEquals("PENDING", putA.headers().firstValue("x-amz-replication-status").orElse(""),
            "PutObject headers=" + putA.headers().map() + " replXml=" + getReplBody);

        var putB = sendSigV4(siteBPort, "PUT", "/geo-shared/" + keyB,
            "{\"origin\":\"site-b\"}".getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "application/json"), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, putB.statusCode());
        assertEquals("PENDING", putB.headers().firstValue("x-amz-replication-status").orElse(""));
    }

    @Then("both sites converge with {string} origin status, {string} replica status, and zero infinite ping-pong replication loops")
    public void thenBothSitesConvergeActiveActive(String completed, String replica) throws Exception {
        DurableWanReplicationEngine engA = siteACtx.getBean(DurableWanReplicationEngine.class);
        DurableWanReplicationEngine engB = siteBCtx.getBean(DurableWanReplicationEngine.class);

        awaitCondition("Active-Active replication convergence", Duration.ofSeconds(8), () -> {
            engA.drainReadyTasksNow(16, true);
            engB.drainReadyTasksNow(16, true);
            var getAlphaOnB = sendSigV4(siteBPort, "GET", "/geo-shared/alpha.json", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
            var getBetaOnA = sendSigV4(siteAPort, "GET", "/geo-shared/beta.json", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
            var headAlphaOnA = sendSigV4(siteAPort, "HEAD", "/geo-shared/alpha.json", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
            return getAlphaOnB.statusCode() == 200
                && getBetaOnA.statusCode() == 200
                && completed.equals(headAlphaOnA.headers().firstValue("x-amz-replication-status").orElse(""));
        });

        var headAlphaOnB = sendSigV4(siteBPort, "HEAD", "/geo-shared/alpha.json", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(replica, headAlphaOnB.headers().firstValue("x-amz-replication-status").orElse(""));
        assertEquals(0, engA.pendingWalQueueDepth());
        assertEquals(0, engB.pendingWalQueueDepth());
        // Completed count must be exactly 1 per site (no ping-pong re-enqueueing of REPLICA objects!)
        assertEquals(1L, engA.completedReplicationsCount());
        assertEquals(1L, engB.completedReplicationsCount());
    }

    @When("{string} goes offline during a WAN blackout while {string} uploads {string}, uploads {string}, and deletes {string}")
    public void whenSiteBGoesOfflineDuringWanBlackout(String sB, String sA, String k1, String k2, String delKey) throws Exception {
        siteBCtx.close();
        startedContexts.remove(siteBCtx);

        assertEquals(200, sendSigV4(siteAPort, "PUT", "/geo-shared/" + k1,
            "blackout-payload-1".getBytes(StandardCharsets.UTF_8), Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());
        assertEquals(200, sendSigV4(siteAPort, "PUT", "/geo-shared/" + k2,
            "blackout-payload-2".getBytes(StandardCharsets.UTF_8), Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());
        assertEquals(204, sendSigV4(siteAPort, "DELETE", "/geo-shared/" + delKey,
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());

        // Attempt delivery while Site B is offline -> tasks must stay durable in LSM WAL with backoff!
        DurableWanReplicationEngine engA = siteACtx.getBean(DurableWanReplicationEngine.class);
        engA.drainReadyTasksNow(16, true);
    }

    @Then("{string} retains the pending mutations in its durable LSM WAL queue with {string} replication status until {string} returns online and automatically drains all queued mutations to {string}")
    public void thenSiteARetainsWalAndCatchesUpWhenSiteBReturns(
            String sA, String pendingStatus, String sB, String completedStatus) throws Exception {
        DurableWanReplicationEngine engA = siteACtx.getBean(DurableWanReplicationEngine.class);
        assertTrue(engA.pendingWalQueueDepth() >= 3, "Expected >= 3 queued WAL tasks during WAN blackout");
        var headDuringOutage = sendSigV4(siteAPort, "HEAD", "/geo-shared/blackout-1.bin",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(pendingStatus, headDuringOutage.headers().firstValue("x-amz-replication-status").orElse(""));

        // Bring Site B back online on the exact same port & durable storage directory!
        siteBCtx = bootServer(siteBPort, 0, siteBDir, false, false);

        awaitCondition("Post-blackout WAN WAL catch-up", Duration.ofSeconds(10), () -> {
            engA.drainReadyTasksNow(32, true);
            if (engA.pendingWalQueueDepth() != 0) return false;
            var b1 = sendSigV4(siteBPort, "GET", "/geo-shared/blackout-1.bin", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
            var b2 = sendSigV4(siteBPort, "GET", "/geo-shared/blackout-2.bin", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
            var del = sendSigV4(siteBPort, "GET", "/geo-shared/alpha.json", new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
            return b1.statusCode() == 200 && b2.statusCode() == 200 && del.statusCode() == 404;
        });

        var headAfterRecovery = sendSigV4(siteAPort, "HEAD", "/geo-shared/blackout-1.bin",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(completedStatus, headAfterRecovery.headers().firstValue("x-amz-replication-status").orElse(""));
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 2: ILM Remote Cold Tiering & RestoreObject
    // ─────────────────────────────────────────────────────

    @Given("a secured Magrathea server with bucket {string} configured with a Lifecycle Transition rule to {string}")
    public void givenServerWithLifecycleTransitionBucket(String bucket, String targetClass) throws Exception {
        coldPort = freePort();
        Path coldRoot = createTempDir("ka4-cold-");
        coldCtx = bootServer(coldPort, 0, coldRoot, false, false);

        assertEquals(200, sendSigV4(coldPort, "PUT", "/" + bucket, new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());
        String lifecycleXml = "<LifecycleConfiguration><Rule>"
            + "<ID>move-to-cold</ID><Status>Enabled</Status><Filter><Prefix>archive/</Prefix></Filter>"
            + "<Transition><Days>0</Days><StorageClass>" + targetClass + "</StorageClass></Transition>"
            + "</Rule></LifecycleConfiguration>";
        assertEquals(200, sendSigV4(coldPort, "PUT", "/" + bucket + "?lifecycle",
            lifecycleXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"),
            ADMIN_AK, ADMIN_SK, null).statusCode());

        var getLifecycle = sendSigV4(coldPort, "GET", "/" + bucket + "?lifecycle",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, getLifecycle.statusCode());
        String lcXml = new String(getLifecycle.body(), StandardCharsets.UTF_8);
        assertTrue(lcXml.contains("<StorageClass>" + targetClass + "</StorageClass>"), lcXml);
    }

    @When("a 131072-byte dataset {string} is uploaded and the ILM cold-tier transition sweep executes")
    public void whenDatasetUploadedAndColdTierSweepRuns(String key) throws Exception {
        expectedColdPayload = new byte[131072];
        new SecureRandom().nextBytes(expectedColdPayload);
        assertEquals(200, sendSigV4(coldPort, "PUT", "/ilm-cold-bucket/" + key,
            expectedColdPayload, Map.of("Content-Type", "application/octet-stream"),
            ADMIN_AK, ADMIN_SK, null).statusCode());

        IlmRemoteColdTierEngine engine = coldCtx.getBean(IlmRemoteColdTierEngine.class);
        var report = engine.runTransitionSweep(32).block(Duration.ofSeconds(10));
        assertNotNull(report);
        String lcBody = new String(sendSigV4(coldPort, "GET", "/ilm-cold-bucket?lifecycle",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).body(), StandardCharsets.UTF_8);
        assertEquals(1, report.transitioned(), "ColdTierSweepReport=" + report + " lc=" + lcBody);
        assertEquals(131072L, report.bytesOffloaded());
    }

    @Then("hot NVMe payload bytes drop to zero while HeadObject reports storage class {string} and Content-Length 131072 and GetObject rejects unrestored reads with HTTP 403 {string}")
    public void thenHotBytesZeroAndGetRejectedBeforeRestore(String storageClass, String errorCode) throws Exception {
        ReactiveObjectService objSvc = coldCtx.getBean(ReactiveObjectService.class);
        S3Object stub = objSvc.findByBucketAndKey(ObjectKey.of("ilm-cold-bucket", "archive/q4.bin"))
            .block(Duration.ofSeconds(5));
        assertNotNull(stub);
        assertEquals(0L, stub.size(), "Hot NVMe object payload must be 0-byte cold stub");

        var headResp = sendSigV4(coldPort, "HEAD", "/ilm-cold-bucket/archive/q4.bin",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, headResp.statusCode());
        assertEquals(storageClass, headResp.headers().firstValue("x-amz-storage-class").orElse(""));
        assertEquals("131072", headResp.headers().firstValue("Content-Length").orElse(""));

        var blockedGet = sendSigV4(coldPort, "GET", "/ilm-cold-bucket/archive/q4.bin",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(403, blockedGet.statusCode());
        assertTrue(new String(blockedGet.body(), StandardCharsets.UTF_8).contains(errorCode));
    }

    @When("the client invokes S3 RestoreObject on {string}")
    public void whenClientInvokesRestoreObject(String key) throws Exception {
        String restoreXml = "<RestoreRequest><Days>5</Days><GlacierJobParameters><Tier>Standard</Tier></GlacierJobParameters></RestoreRequest>";
        var restoreResp = sendSigV4(coldPort, "POST", "/ilm-cold-bucket/" + key + "?restore",
            restoreXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"),
            ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, restoreResp.statusCode());
    }

    @Then("the Post-Quantum stub seal and SHA-256 digest verify cleanly and subsequent GetObject and HeadObject return {string} with byte-identical 131072-byte content")
    public void thenRestoredObjectReturnsByteIdenticalPayload(String restoreHeaderName) throws Exception {
        var headAfter = sendSigV4(coldPort, "HEAD", "/ilm-cold-bucket/archive/q4.bin",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, headAfter.statusCode());
        assertTrue(headAfter.headers().firstValue(restoreHeaderName).orElse("").contains("ongoing-request=\"false\""));

        var getAfter = sendSigV4(coldPort, "GET", "/ilm-cold-bucket/archive/q4.bin",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null);
        assertEquals(200, getAfter.statusCode());
        assertTrue(getAfter.headers().firstValue(restoreHeaderName).orElse("").contains("ongoing-request=\"false\""));
        assertArrayEquals(expectedColdPayload, getAfter.body());
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 3: Standalone Homelab Federation (OIDC, LDAP, Kerberos, WebDAV)
    // ─────────────────────────────────────────────────────

    @Given("a standalone Magrathea server booted in developer and storage-engine profiles with S3 SigV4 security and WebDAV enabled and zero external servers")
    public void givenStandaloneHomelabDeveloperServer() throws Exception {
        fedPort = freePort();
        Path fedRoot = createTempDir("ka4-fed-");
        fedCtx = bootServer(fedPort, 0, fedRoot, true, true);
    }

    @When("a client exchanges a Post-Quantum ML-DSA-65 signed OIDC WebIdentityToken via AWS STS {string} while an expired OIDC token is rejected fail-closed")
    public void whenClientExchangesPqcOidcTokenViaAwsSts(String action) throws Exception {
        BuiltInOidcTokenVerifierAdapter oidc = fedCtx.getBean(BuiltInOidcTokenVerifierAdapter.class);

        String expiredJwt = oidc.issueSignedToken("analyst@magrathea.local", "magrathea-s3",
            List.of("data-science"), Duration.ofSeconds(-30), true);
        String expiredForm = "Action=" + action + "&Version=2011-06-15&RoleArn=arn:aws:iam::000000000000:role/Analyst"
            + "&RoleSessionName=expired-test&WebIdentityToken=" + URLEncoder.encode(expiredJwt, StandardCharsets.UTF_8);
        HttpResponse<String> expiredResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + fedPort + "/"))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(expiredForm, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(403, expiredResp.statusCode());
        assertTrue(expiredResp.body().contains("InvalidIdentityToken"));

        String validPqcJwt = oidc.issueSignedToken("analyst@magrathea.local", "magrathea-s3",
            List.of("data-science"), Duration.ofMinutes(30), true);
        String validForm = "Action=" + action + "&Version=2011-06-15&RoleArn=arn:aws:iam::000000000000:role/Analyst"
            + "&RoleSessionName=pqc-oidc-session&WebIdentityToken=" + URLEncoder.encode(validPqcJwt, StandardCharsets.UTF_8);
        HttpResponse<String> okResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + fedPort + "/"))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(validForm, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, okResp.statusCode());

        stsAccessKey = extractXmlTag(okResp.body(), "AccessKeyId");
        stsSecretKey = extractXmlTag(okResp.body(), "SecretAccessKey");
        stsSessionToken = extractXmlTag(okResp.body(), "SessionToken");
        assertTrue(stsAccessKey.startsWith("ASIA"));
        assertFalse(stsSecretKey.isBlank());
        assertTrue(stsSessionToken.startsWith("MGTSTS1."));
    }

    @Then("the issued temporary {string} credentials succeed on SigV4 PutObject and GetObject with {string} and fail closed with HTTP 403 {string} when {string} is missing or tampered")
    public void thenStsTemporaryCredentialsEnforceSecurityTokenFailClosed(
            String prefix, String tokenHeader, String invalidTokenCode, String tokenHeader2) throws Exception {
        var putFedBkt = sendSigV4(fedPort, "PUT", "/federated-bucket",
            new byte[0], Map.of(), stsAccessKey, stsSecretKey, stsSessionToken);
        assertEquals(200, putFedBkt.statusCode(), new String(putFedBkt.body(), StandardCharsets.UTF_8));

        byte[] data = "federated-oidc-pqc-payload".getBytes(StandardCharsets.UTF_8);
        assertEquals(200, sendSigV4(fedPort, "PUT", "/federated-bucket/report.txt",
            data, Map.of(), stsAccessKey, stsSecretKey, stsSessionToken).statusCode());

        var getOk = sendSigV4(fedPort, "GET", "/federated-bucket/report.txt",
            new byte[0], Map.of(), stsAccessKey, stsSecretKey, stsSessionToken);
        assertEquals(200, getOk.statusCode());
        assertArrayEquals(data, getOk.body());

        // Missing X-Amz-Security-Token -> MUST fail closed with 403 InvalidToken
        var missingTokenResp = sendSigV4(fedPort, "GET", "/federated-bucket/report.txt",
            new byte[0], Map.of(), stsAccessKey, stsSecretKey, null);
        assertEquals(403, missingTokenResp.statusCode());
        assertTrue(new String(missingTokenResp.body(), StandardCharsets.UTF_8).contains(invalidTokenCode));

        // Tampered X-Amz-Security-Token -> MUST fail closed with 403 InvalidToken
        var tamperedTokenResp = sendSigV4(fedPort, "GET", "/federated-bucket/report.txt",
            new byte[0], Map.of(), stsAccessKey, stsSecretKey, stsSessionToken + "tampered");
        assertEquals(403, tamperedTokenResp.statusCode());
        assertTrue(new String(tamperedTokenResp.body(), StandardCharsets.UTF_8).contains(invalidTokenCode));
    }

    @Then("built-in LDAP bind {string} and offline Kerberos KDC SPNEGO {string} plus WebDAV {string} authenticate end-to-end")
    public void thenBuiltInLdapAndKerberosSpnegoAndWebDavAuthenticate(
            String ldapPath, String krbPath, String negotiatePrefix) throws Exception {
        // 1. LDAP directory bind -> ASIA credentials
        HttpResponse<String> ldapResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + fedPort + ldapPath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"username\":\"homelab-admin\",\"password\":\"homelab-ldap-secret\"}", StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, ldapResp.statusCode());
        JsonNode ldapJson = MAPPER.readTree(ldapResp.body());
        assertTrue(ldapJson.get("accessKeyId").asText().startsWith("ASIA"));

        // 2. Offline Kerberos v5 KDC SPNEGO ticket -> STS & WebDAV PROPFIND Negotiate
        BuiltInLdapAndKerberosKdcAdapter kdc = fedCtx.getBean(BuiltInLdapAndKerberosKdcAdapter.class);
        String spnegoB64 = kdc.issueSpnegoServiceTicket(
            "kerberos-ops",
            BuiltInLdapAndKerberosKdcAdapter.DEFAULT_SERVICE_PRINCIPAL,
            Duration.ofMinutes(30));

        HttpResponse<String> krbStsResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + fedPort + krbPath))
                .header("Authorization", "Negotiate " + spnegoB64)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{}", StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, krbStsResp.statusCode());
        JsonNode krbJson = MAPPER.readTree(krbStsResp.body());
        String krbAk = krbJson.get("accessKeyId").asText();
        String krbSk = krbJson.get("secretAccessKey").asText();
        String krbTok = krbJson.get("sessionToken").asText();
        assertEquals(200, sendSigV4(fedPort, "GET", "/federated-bucket/report.txt",
            new byte[0], Map.of(), krbAk, krbSk, krbTok).statusCode());

        HttpResponse<String> webdavResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + fedPort + "/webdav/federated-bucket/"))
                .header("Authorization", "Negotiate " + spnegoB64)
                .header("Depth", "1")
                .method("PROPFIND", HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(207, webdavResp.statusCode());
        assertTrue(webdavResp.body().contains("report.txt"));
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 4 & 5: NIST FIPS 203/204/205 Post-Quantum Security
    // ─────────────────────────────────────────────────────

    @Given("a live Magrathea server exposing NIST FIPS 203\\/204\\/205 Post-Quantum services and {string}")
    public void givenLiveServerExposingPqcAndAdminValidate(String adminValidatePath) throws Exception {
        pqcPort = freePort();
        pqcAdminPort = freePort();
        Path pqcRoot = createTempDir("ka4-pqc-");
        pqcCtx = bootServer(pqcPort, pqcAdminPort, pqcRoot, false, false);
    }

    @When("deterministic FIPS 203 KAT vectors run for {string} and {string} and a client negotiates an {string} hybrid session against {string}")
    public void whenFips203KatAndHybridKemHandshakeRun(
            String kem768, String kem1024, String hybridAlg, String bundlePath) throws Exception {
        byte[] d = new byte[32];
        byte[] z = new byte[32];
        byte[] m = new byte[32];
        for (int i = 0; i < 32; i++) {
            d[i] = (byte) (0x11 + i);
            z[i] = (byte) (0x7F - i);
            m[i] = (byte) (0x33 ^ i);
        }
        kat768 = NistPostQuantumCryptoEngine.runDeterministicMlKemKat(MLKEMParameters.ml_kem_768, d, z, m);
        kat1024 = NistPostQuantumCryptoEngine.runDeterministicMlKemKat(MLKEMParameters.ml_kem_1024, d, z, m);

        HttpResponse<String> bundleResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcPort + bundlePath)).GET().build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, bundleResp.statusCode());
        byte[] responderBundle = Base64.getDecoder().decode(bundleResp.body().trim());

        NistPostQuantumCryptoEngine clientEngine = new NistPostQuantumCryptoEngine();
        clientKemAgreement = clientEngine.initiateHybridX25519MlKem768(responderBundle, "ka4-pqc-acceptance");

        String handshakeReq = MAPPER.writeValueAsString(Map.of(
            "initiatorX25519PublicB64", clientKemAgreement.initiatorX25519PublicB64(),
            "mlKem768CiphertextB64", clientKemAgreement.mlKem768CiphertextB64(),
            "channelContext", "ka4-pqc-acceptance"));
        HttpResponse<String> hsResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcPort + "/sts/pqc/hybrid-handshake"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(handshakeReq, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, hsResp.statusCode());
        serverHybridKeySha384 = MAPPER.readTree(hsResp.body()).get("derivedKeySha384Hex").asText();
    }

    @Then("exact shared secrets match, tampered ML-KEM ciphertexts trigger implicit rejection, and {string} rejects non-PQC {string} algorithms fail-closed while accepting {string}")
    public void thenSharedSecretsMatchAndParanoidModeRejectsNonPqc(
            String validatePath, String paranoidClass, String pqcAlg) throws Exception {
        assertTrue(kat768.encapsulationDecapsulationMatch());
        assertTrue(kat768.tamperedCiphertextImplicitlyRejected());
        assertTrue(kat1024.encapsulationDecapsulationMatch());
        assertTrue(kat1024.tamperedCiphertextImplicitlyRejected());
        assertEquals(
            NistPostQuantumCryptoEngine.sha384Hex(clientKemAgreement.derivedSessionKey32()),
            serverHybridKeySha384);

        // Non-PQC algorithm on PARANOID_MODE MUST be rejected fail-closed (valid=false)
        String classicalParanoidJson = """
            {
              "storageClassId": "PARANOID_MODE",
              "dedup": {"scope": "GLOBAL_LEVEL", "algorithm": "SHA256", "chunkSize": 65536, "alignment": "BLOCK_BOUNDARY"},
              "compression": {"algorithm": "ZSTD", "level": 3},
              "encryption": {"algorithm": "AES_GCM", "defaultKeyReference": "crypt-key-001"},
              "erasureCoding": {"dataBlocks": 4, "parityBlocks": 2}
            }
            """;
        HttpResponse<String> rejectResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcAdminPort + validatePath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(classicalParanoidJson, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertTrue(rejectResp.statusCode() >= 400 || rejectResp.body().contains("\"valid\":false"),
            "Non-PQC PARANOID_MODE proposal must be rejected fail-closed, got: " + rejectResp.statusCode() + " " + rejectResp.body());

        String pqcParanoidJson = classicalParanoidJson.replace("AES_GCM", pqcAlg);
        HttpResponse<String> acceptResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcAdminPort + validatePath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(pqcParanoidJson, StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, acceptResp.statusCode(), "Post-Quantum PARANOID_MODE proposal must validate cleanly: " + acceptResp.body());
        assertTrue(acceptResp.body().contains("\"valid\":true"));
    }

    @Given("a live Magrathea server recording tamper-evident S3 security audit events")
    public void givenLiveServerRecordingAuditEvents() throws Exception {
        pqcPort = freePort();
        pqcAdminPort = freePort();
        Path pqcRoot = createTempDir("ka4-audit-pqc-");
        pqcCtx = bootServer(pqcPort, pqcAdminPort, pqcRoot, false, false);
        assertEquals(200, sendSigV4(pqcPort, "PUT", "/audit-sealed-bucket",
            new byte[0], Map.of(), ADMIN_AK, ADMIN_SK, null).statusCode());
    }

    @When("{string} seals the live audit chain tip with hybrid {string}")
    public void whenAuditSealSealsLiveChainTip(String sealPath, String expectedAlg) throws Exception {
        HttpResponse<String> sealResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcPort + sealPath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{\"includeSlhDsaAnchor\":true}", StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, sealResp.statusCode());
        sealedAuditReceipt = MAPPER.readTree(sealResp.body());
        assertEquals(expectedAlg, sealedAuditReceipt.get("hybridSignatureAlgorithm").asText());
        assertFalse(sealedAuditReceipt.get("slhDsaAnchorSigB64").asText().isBlank());
    }

    @Then("{string} verifies the authentic seal and rejects single-bit tampering on the payload, classical Ed25519 signature, FIPS 204 ML-DSA-65 signature, or FIPS 205 SLH-DSA-SHA2-128s anchor fail-closed with HTTP 403")
    public void thenVerifySealEnforcesEveryComponentFailClosed(String verifyPath) throws Exception {
        URI verifyUri = URI.create("http://127.0.0.1:" + pqcPort + verifyPath);

        // Authentic seal passes
        HttpResponse<String> okResp = http.send(
            HttpRequest.newBuilder(verifyUri)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(sealedAuditReceipt.toString(), StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, okResp.statusCode());

        // Tamper 1: payload
        assertEquals(403, postModifiedSeal(verifyUri, "sealedPayload",
            sealedAuditReceipt.get("sealedPayload").asText() + "-tampered"));
        // Tamper 2: classical Ed25519 signature bit
        assertEquals(403, postModifiedSeal(verifyUri, "classicalEd25519SigB64",
            flipBase64Byte(sealedAuditReceipt.get("classicalEd25519SigB64").asText())));
        // Tamper 3: FIPS 204 ML-DSA-65 signature bit
        assertEquals(403, postModifiedSeal(verifyUri, "pqcMlDsaSigB64",
            flipBase64Byte(sealedAuditReceipt.get("pqcMlDsaSigB64").asText())));
        // Tamper 4: FIPS 205 SLH-DSA-SHA2-128s anchor bit
        assertEquals(403, postModifiedSeal(verifyUri, "slhDsaAnchorSigB64",
            flipBase64Byte(sealedAuditReceipt.get("slhDsaAnchorSigB64").asText())));
    }

    @Then("{string} rotates a classical AES-256-GCM DEK header into {string} with zero bulk ciphertext bytes rewritten and {string} issues an ML-DSA-65 bound X.509 certificate")
    public void thenZeroCopyKeyRingRewrapAndPkiProvisionSucceed(
            String rewrapPath, String expectedWrapAlg, String pkiPath) throws Exception {
        byte[] dek32 = new byte[32];
        new SecureRandom().nextBytes(dek32);
        String dekSha384 = NistPostQuantumCryptoEngine.sha384Hex(dek32);
        String binding = "audit-sealed-bucket/classified.parquet#v1";

        HttpResponse<String> clsResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcPort + rewrapPath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(Map.of(
                    "dek32B64", Base64.getEncoder().encodeToString(dek32),
                    "resourceBinding", binding,
                    "emitClassicalOnly", true)), StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, clsResp.statusCode());
        String classicalHeaderB64 = MAPPER.readTree(clsResp.body()).get("classicalHeaderB64").asText();

        HttpResponse<String> rewrapResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcPort + rewrapPath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(Map.of(
                    "classicalHeaderB64", classicalHeaderB64,
                    "resourceBinding", binding,
                    "rotateGeneration", true)), StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, rewrapResp.statusCode());
        JsonNode rwJson = MAPPER.readTree(rewrapResp.body());
        assertEquals(0, rwJson.get("bulkCiphertextRewrittenBytes").asInt());
        assertEquals(expectedWrapAlg, rwJson.get("algorithm").asText());
        assertEquals(dekSha384, rwJson.get("unwrappedDekSha384Hex").asText());
        assertTrue(rwJson.get("activeGeneration").asInt() >= 2);

        HttpResponse<String> pkiResp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + pqcPort + pkiPath))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(
                    "{\"commonName\":\"wan-gateway.magrathea.local\",\"subjectAltNames\":[\"wan-gateway.magrathea.local\",\"127.0.0.1\"]}",
                    StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, pkiResp.statusCode());
        JsonNode pkiJson = MAPPER.readTree(pkiResp.body());
        assertTrue(pkiJson.get("pemCertificate").asText().contains("BEGIN CERTIFICATE"));
        assertFalse(pkiJson.get("pqcSubjectSignatureB64").asText().isBlank());
    }

    // ─────────────────────────────────────────────────────
    //  Boot & SigV4 Helpers
    // ─────────────────────────────────────────────────────

    private ConfigurableApplicationContext bootServer(
            int s3Port,
            int adminPort,
            Path rootDir,
            boolean developerProfile,
            boolean enableWebDav) throws IOException {
        Path policyDir = rootDir.resolve("policies");
        Files.createDirectories(policyDir);
        Files.writeString(policyDir.resolve("standard.yaml"), """
            policyId: "standard"
            version: "1"
            storageClassId: "STANDARD"
            replication:
              factor: 1
            """);
        Files.writeString(policyDir.resolve("glacier.yaml"), """
            policyId: "glacier"
            version: "1"
            storageClassId: "GLACIER"
            replication:
              factor: 1
            """);
        Path auditFile = rootDir.resolve("audit/s3-audit.log");
        Path keyFile = rootDir.resolve("keys/s3-master.key");

        List<String> args = new ArrayList<>(List.of(
            "--server.port=" + s3Port,
            "--magrathea.acceptance.object-clock=system",
            "--storage.engine.filesystem.root=" + rootDir.toAbsolutePath(),
            "--storage.engine.policies.dir=" + policyDir.toAbsolutePath(),
            "--s3.security.enabled=true",
            "--s3.security.region=" + REGION,
            "--s3.security.audit-file=" + auditFile.toAbsolutePath(),
            "--s3.security.key-file=" + keyFile.toAbsolutePath(),
            "--s3.security.credentials[0].access-key=" + ADMIN_AK,
            "--s3.security.credentials[0].secret-key=" + ADMIN_SK,
            "--s3.security.credentials[0].principal=wave4-admin",
            "--s3.security.allow-rules[0].principal=wave4-admin",
            "--s3.security.allow-rules[0].action=*",
            "--s3.security.allow-rules[0].bucket=*",
            "--s3.security.allow-rules[1].principal=analyst@magrathea.local",
            "--s3.security.allow-rules[1].action=*",
            "--s3.security.allow-rules[1].bucket=federated-bucket",
            "--s3.security.allow-rules[2].principal=homelab-admin",
            "--s3.security.allow-rules[2].action=*",
            "--s3.security.allow-rules[2].bucket=federated-bucket",
            "--s3.security.allow-rules[3].principal=kerberos-ops@MAGRATHEA.LOCAL",
            "--s3.security.allow-rules[3].action=*",
            "--s3.security.allow-rules[3].bucket=federated-bucket",
            "--webdav.api.enabled=" + enableWebDav,
            "--webdav.api.spnego-enabled=" + enableWebDav
        ));
        if (adminPort > 0) {
            args.add("--admin.api.enabled=true");
            args.add("--admin.server.port=" + adminPort);
            args.add("--admin.security.enabled=false");
        } else {
            args.add("--admin.api.enabled=false");
        }

        String[] profiles = developerProfile
            ? new String[]{"storage-engine", "developer"}
            : new String[]{"storage-engine"};

        ConfigurableApplicationContext ctx = new SpringApplicationBuilder(MagratheaApplication.class)
            .web(WebApplicationType.REACTIVE)
            .initializers((GenericApplicationContext gac) ->
                gac.registerBean(ReactorResourceFactory.class, () -> {
                    ReactorResourceFactory factory = new ReactorResourceFactory();
                    factory.setUseGlobalResources(false);
                    return factory;
                }))
            .profiles(profiles)
            .run(args.toArray(String[]::new));
        startedContexts.add(ctx);
        return ctx;
    }

    private HttpResponse<byte[]> sendSigV4(
            int port,
            String method,
            String pathAndQuery,
            byte[] body,
            Map<String, String> extraHeaders,
            String accessKey,
            String secretKey,
            String sessionToken) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + port + pathAndQuery);
        Instant now = Instant.now();
        String amzDate = AMZ_DATE_FMT.format(now);
        String shortDate = SHORT_DATE_FMT.format(now);
        String payloadSha = sha256Hex(body);

        String rawPath = uri.getRawPath() == null || uri.getRawPath().isEmpty() ? "/" : uri.getRawPath();
        String canonicalQuery = canonicalizeQuery(uri.getRawQuery());

        TreeMap<String, String> signedMap = new TreeMap<>();
        signedMap.put("host", uri.getAuthority());
        signedMap.put("x-amz-content-sha256", payloadSha);
        signedMap.put("x-amz-date", amzDate);
        if (sessionToken != null) {
            signedMap.put("x-amz-security-token", sessionToken);
        }

        StringBuilder canonicalHeaders = new StringBuilder();
        StringBuilder signedHeaders = new StringBuilder();
        for (var e : signedMap.entrySet()) {
            canonicalHeaders.append(e.getKey()).append(':').append(e.getValue().trim()).append('\n');
            if (signedHeaders.length() > 0) signedHeaders.append(';');
            signedHeaders.append(e.getKey());
        }

        String canonicalReq = method + "\n" + rawPath + "\n" + canonicalQuery + "\n"
            + canonicalHeaders + "\n" + signedHeaders + "\n" + payloadSha;
        String scope = shortDate + "/" + REGION + "/s3/aws4_request";
        String sts = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
            + sha256Hex(canonicalReq.getBytes(StandardCharsets.UTF_8));
        byte[] signingKey = deriveSigV4Key(secretKey, shortDate, REGION, "s3");
        String signature = HexFormat.of().formatHex(hmacSha256(signingKey, sts));
        String auth = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
            + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;

        HttpRequest.Builder b = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(10))
            .header("Authorization", auth)
            .header("X-Amz-Date", amzDate)
            .header("X-Amz-Content-SHA256", payloadSha);
        if (sessionToken != null) {
            b.header("X-Amz-Security-Token", sessionToken);
        }
        extraHeaders.forEach(b::header);

        switch (method) {
            case "PUT" -> b.PUT(HttpRequest.BodyPublishers.ofByteArray(body));
            case "POST" -> b.POST(HttpRequest.BodyPublishers.ofByteArray(body));
            case "DELETE" -> b.DELETE();
            case "HEAD" -> b.method("HEAD", HttpRequest.BodyPublishers.noBody());
            default -> b.GET();
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private int postModifiedSeal(URI verifyUri, String field, String replacementValue) throws Exception {
        @SuppressWarnings("unchecked")
        Map<String, Object> copy = new LinkedHashMap<>(MAPPER.convertValue(sealedAuditReceipt, Map.class));
        copy.put(field, replacementValue);
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(verifyUri)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(MAPPER.writeValueAsString(copy), StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        return resp.statusCode();
    }

    private static String flipBase64Byte(String b64) {
        byte[] raw = Base64.getDecoder().decode(b64);
        raw[Math.min(4, raw.length - 1)] ^= (byte) 0x55;
        return Base64.getEncoder().encodeToString(raw);
    }

    private static String canonicalizeQuery(String rawQuery) {
        if (rawQuery == null || rawQuery.isBlank()) return "";
        List<String> pairs = new ArrayList<>();
        for (String p : rawQuery.split("&")) {
            if (p.isEmpty()) continue;
            int eq = p.indexOf('=');
            String k = eq >= 0 ? p.substring(0, eq) : p;
            String v = eq >= 0 ? p.substring(eq + 1) : "";
            pairs.add(URLEncoder.encode(k, StandardCharsets.UTF_8) + "="
                + URLEncoder.encode(v, StandardCharsets.UTF_8));
        }
        pairs.sort(Comparator.naturalOrder());
        return String.join("&", pairs);
    }

    private static String extractXmlTag(String xml, String tag) {
        Matcher m = Pattern.compile("<" + tag + ">([^<]+)</" + tag + ">").matcher(xml);
        assertTrue(m.find(), "Missing XML tag <" + tag + "> in " + xml);
        return m.group(1);
    }

    @FunctionalInterface
    private interface CheckCondition {
        boolean check() throws Exception;
    }

    private static void awaitCondition(String label, Duration timeout, CheckCondition cond) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.check()) {
                return;
            }
            Thread.sleep(150);
        }
        fail("Timed out waiting for: " + label);
    }

    private Path createTempDir(String prefix) throws IOException {
        Path p = Files.createTempDirectory(prefix);
        tempDirs.add(p);
        return p;
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) return;
        try (var stream = Files.walk(root)) {
            stream.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }

    private static String sha256Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] deriveSigV4Key(String secret, String date, String region, String service) throws Exception {
        byte[] kDate = hmacSha256(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmacSha256(kDate, region);
        byte[] kService = hmacSha256(kRegion, service);
        return hmacSha256(kService, "aws4_request");
    }

    private static byte[] hmacSha256(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }
}
