package com.example.magrathea.bootstrap.g07;

import com.example.magrathea.bootstrap.MagratheaApplication;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

public final class S3G07SemanticCompatibilitySteps {

    private static final String BUCKET = "g07-compat-bucket";
    private static final String SENSITIVE_PLAINTEXT =
            "TOP-SECRET-AT-REST-PAYLOAD-9942-MUST-NEVER-APPEAR-ON-DISK";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    private byte[] renamedPayload;
    private String renamedEtag;
    private byte[] glacierPayload;
    private String directoryBucketName;
    private Instant complianceUntil;
    private Instant governanceUntil;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for G07 semantic compatibility")
    public void startServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g07-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g07-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext();
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    // ── Scenario 1: Object Lock, Legal Hold, Retention & Bucket Default Retention ──

    @When("the client applies PutObjectLegalHold ON, PutObjectRetention in COMPLIANCE and GOVERNANCE modes, and PutObjectLockConfiguration default retention on a newly uploaded object and restarts the server")
    public void applyObjectLockProtectionsAndRestart() throws Exception {
        String holdOnXml = "<LegalHold><Status>ON</Status></LegalHold>";
        assertStatus(request("PUT", "/" + BUCKET + "/missing.bin", "legal-hold",
                holdOnXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                404, "PutObjectLegalHold on missing key");

        byte[] body = "locked-object-payload-g07".getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/held.bin", "", body, Map.of()), 200, "PUT held.bin");
        assertStatus(request("PUT", "/" + BUCKET + "/compliance.bin", "", body, Map.of()), 200, "PUT compliance.bin");
        assertStatus(request("PUT", "/" + BUCKET + "/governance.bin", "", body, Map.of()), 200, "PUT governance.bin");

        assertStatus(request("PUT", "/" + BUCKET + "/held.bin", "legal-hold",
                holdOnXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectLegalHold ON");

        complianceUntil = Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
        String complianceXml = "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>"
                + complianceUntil + "</RetainUntilDate></Retention>";
        assertStatus(request("PUT", "/" + BUCKET + "/compliance.bin", "retention",
                complianceXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectRetention COMPLIANCE");

        governanceUntil = Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
        String govXml = "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>"
                + governanceUntil + "</RetainUntilDate></Retention>";
        assertStatus(request("PUT", "/" + BUCKET + "/governance.bin", "retention",
                govXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectRetention GOVERNANCE");

        // Configure bucket-level default Object Lock retention (COMPLIANCE, 5 days)
        String defaultLockXml = """
                <ObjectLockConfiguration>
                  <ObjectLockEnabled>Enabled</ObjectLockEnabled>
                  <Rule>
                    <DefaultRetention>
                      <Mode>COMPLIANCE</Mode>
                      <Days>5</Days>
                    </DefaultRetention>
                  </Rule>
                </ObjectLockConfiguration>
                """;
        assertStatus(request("PUT", "/" + BUCKET, "object-lock",
                defaultLockXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectLockConfiguration default retention");

        // Upload a new object WITHOUT explicit PutObjectRetention: must automatically inherit COMPLIANCE retention!
        assertStatus(request("PUT", "/" + BUCKET + "/auto-locked.bin", "", body, Map.of()),
                200, "PUT auto-locked.bin under bucket default Object Lock");

        restartContext();
    }

    @Then("GetObjectLegalHold, GetObjectRetention, and GetObjectLockConfiguration return the persisted protections after restart")
    public void verifyObjectLockPersistedAfterRestart() throws Exception {
        var holdResp = assertStatus(request("GET", "/" + BUCKET + "/held.bin", "legal-hold", new byte[0], Map.of()),
                200, "GetObjectLegalHold after restart");
        assertContains(bodyStr(holdResp), "ON", "LegalHold status ON");

        var compResp = assertStatus(request("GET", "/" + BUCKET + "/compliance.bin", "retention", new byte[0], Map.of()),
                200, "GetObjectRetention COMPLIANCE after restart");
        assertContains(bodyStr(compResp), "COMPLIANCE", "Retention mode COMPLIANCE");

        var govResp = assertStatus(request("GET", "/" + BUCKET + "/governance.bin", "retention", new byte[0], Map.of()),
                200, "GetObjectRetention GOVERNANCE after restart");
        assertContains(bodyStr(govResp), "GOVERNANCE", "Retention mode GOVERNANCE");

        var bucketLockResp = assertStatus(request("GET", "/" + BUCKET, "object-lock", new byte[0], Map.of()),
                200, "GetObjectLockConfiguration after restart");
        assertContains(bodyStr(bucketLockResp), "COMPLIANCE", "Bucket default lock mode");

        var autoRetResp = assertStatus(request("GET", "/" + BUCKET + "/auto-locked.bin", "retention", new byte[0], Map.of()),
                200, "Auto-inherited GetObjectRetention after restart");
        assertContains(bodyStr(autoRetResp), "COMPLIANCE", "Auto-inherited COMPLIANCE retention");
    }

    @Then("deletion of legal-held, COMPLIANCE-retained, and default-locked objects is rejected with AccessDenied while GOVERNANCE deletion succeeds only with the bypass header")
    public void verifyObjectLockEnforcement() throws Exception {
        var delHeld = request("DELETE", "/" + BUCKET + "/held.bin", "", new byte[0], Map.of());
        assertStatus(delHeld, 403, "DELETE legal-held object must be 403");
        assertContains(bodyStr(delHeld), "AccessDenied", "AccessDenied code");

        // Auto-locked object via PutObjectLockConfiguration must ALSO reject DELETE even with bypass header
        var delAuto = request("DELETE", "/" + BUCKET + "/auto-locked.bin", "", new byte[0],
                Map.of("x-amz-bypass-governance-retention", "true"));
        assertStatus(delAuto, 403, "DELETE default-locked COMPLIANCE object must be 403");
        assertContains(bodyStr(delAuto), "AccessDenied", "Default lock AccessDenied");

        String batchDeleteXml = "<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                + "<Object><Key>held.bin</Key></Object>"
                + "<Object><Key>compliance.bin</Key></Object>"
                + "<Object><Key>auto-locked.bin</Key></Object></Delete>";
        var batchResp = assertStatus(request("POST", "/" + BUCKET, "delete",
                batchDeleteXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "Batch DeleteObjects on locked objects");
        assertContains(bodyStr(batchResp), "AccessDenied", "Batch DeleteObjects must report AccessDenied");

        assertStatus(request("DELETE", "/" + BUCKET + "/compliance.bin", "", new byte[0],
                Map.of("x-amz-bypass-governance-retention", "true")),
                403, "DELETE COMPLIANCE object with bypass must still be 403");

        assertStatus(request("DELETE", "/" + BUCKET + "/governance.bin", "", new byte[0], Map.of()),
                403, "DELETE GOVERNANCE without bypass must be 403");
        assertStatus(request("DELETE", "/" + BUCKET + "/governance.bin", "", new byte[0],
                Map.of("x-amz-bypass-governance-retention", "true")),
                204, "DELETE GOVERNANCE with bypass must succeed");
        assertStatus(request("GET", "/" + BUCKET + "/governance.bin", "", new byte[0], Map.of()),
                404, "Bypassed GOVERNANCE object should be deleted");

        String holdOffXml = "<LegalHold><Status>OFF</Status></LegalHold>";
        assertStatus(request("PUT", "/" + BUCKET + "/held.bin", "legal-hold",
                holdOffXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectLegalHold OFF");
        assertStatus(request("DELETE", "/" + BUCKET + "/held.bin", "", new byte[0], Map.of()),
                204, "DELETE after LegalHold OFF");
    }

    // ── Scenario 2: Policy, PolicyStatus & Full PublicAccessBlock Runtime Enforcement ──

    @When("the client stores public ACLs and a public PutBucketPolicy, inspects GetBucketPolicyStatus, applies PutPublicAccessBlock, and restarts the server")
    public void configurePolicyStatusAndPublicAccessBlock() throws Exception {
        assertStatus(request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of()),
                404, "GetBucketPolicyStatus before policy");

        assertStatus(request("PUT", "/" + BUCKET + "/public.txt", "",
                "public-doc".getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PUT public.txt");
        assertStatus(request("PUT", "/" + BUCKET, "acl", new byte[0], Map.of("x-amz-acl", "public-read")),
                200, "PutBucketAcl public-read before PAB");
        assertStatus(request("PUT", "/" + BUCKET + "/public.txt", "acl", new byte[0], Map.of("x-amz-acl", "public-read")),
                200, "PutObjectAcl public-read before PAB");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "acl", new byte[0], Map.of()),
                200, "GetBucketAcl public-read before PAB")), "public-read", "Stored public bucket ACL");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET + "/public.txt", "acl", new byte[0], Map.of()),
                200, "GetObjectAcl public-read before PAB")), "public-read", "Stored public object ACL");

        String publicPolicy = """
                {
                  "Version": "2012-10-17",
                  "Statement": [{
                    "Sid": "PublicRead",
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": "s3:GetObject",
                    "Resource": "arn:aws:s3:::g07-compat-bucket/*"
                  }]
                }
                """;
        assertStatus(request("PUT", "/" + BUCKET, "policy",
                publicPolicy.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/json")),
                200, "PutBucketPolicy public");

        var publicStatus = assertStatus(request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of()),
                200, "GetBucketPolicyStatus public");
        assertContains(bodyStr(publicStatus), "<IsPublic>true</IsPublic>", "PolicyStatus must report IsPublic=true");

        String pabXml = """
                <PublicAccessBlockConfiguration>
                  <BlockPublicAcls>true</BlockPublicAcls>
                  <IgnorePublicAcls>true</IgnorePublicAcls>
                  <BlockPublicPolicy>true</BlockPublicPolicy>
                  <RestrictPublicBuckets>true</RestrictPublicBuckets>
                </PublicAccessBlockConfiguration>
                """;
        assertStatus(request("PUT", "/" + BUCKET, "publicAccessBlock",
                pabXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutPublicAccessBlock");

        restartContext();
    }

    @Then("GetPublicAccessBlock and GetBucketPolicyStatus reflect the enforced restriction, IgnorePublicAcls masks stored public ACLs, BlockPublicAcls and BlockPublicPolicy reject public mutations with AccessDenied, and RestrictPublicBuckets blocks anonymous reads")
    public void verifyPublicAccessBlockEnforcement() throws Exception {
        var pabResp = assertStatus(request("GET", "/" + BUCKET, "publicAccessBlock", new byte[0], Map.of()),
                200, "GetPublicAccessBlock after restart");
        assertContains(bodyStr(pabResp), "true", "PublicAccessBlock flags true");

        var statusResp = assertStatus(request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of()),
                200, "GetBucketPolicyStatus with RestrictPublicBuckets=true");
        assertContains(bodyStr(statusResp), "<IsPublic>false</IsPublic>", "RestrictPublicBuckets marks status non-public");

        // IgnorePublicAcls must mask the previously stored public-read ACLs on both bucket and object
        String maskedBucketAcl = bodyStr(assertStatus(request("GET", "/" + BUCKET, "acl", new byte[0], Map.of()),
                200, "GetBucketAcl masked by IgnorePublicAcls"));
        assertNotContains(maskedBucketAcl, "public-read", "IgnorePublicAcls must mask public bucket ACL");
        String maskedObjAcl = bodyStr(assertStatus(request("GET", "/" + BUCKET + "/public.txt", "acl", new byte[0], Map.of()),
                200, "GetObjectAcl masked by IgnorePublicAcls"));
        assertNotContains(maskedObjAcl, "public-read", "IgnorePublicAcls must mask public object ACL");

        // BlockPublicAcls must reject public PutBucketAcl, public PutObjectAcl, and inline public x-amz-acl on PutObject
        assertStatus(request("PUT", "/" + BUCKET, "acl", new byte[0], Map.of("x-amz-acl", "public-read")),
                403, "BlockPublicAcls must reject public PutBucketAcl");
        assertStatus(request("PUT", "/" + BUCKET + "/public.txt", "acl", new byte[0], Map.of("x-amz-acl", "public-read-write")),
                403, "BlockPublicAcls must reject public PutObjectAcl");
        assertStatus(request("PUT", "/" + BUCKET + "/blocked-inline.txt", "",
                "data".getBytes(StandardCharsets.UTF_8),
                Map.of("x-amz-acl", "public-read", "Authorization", "AWS4-HMAC-SHA256 Credential=owner")),
                403, "BlockPublicAcls must reject PutObject with inline public-read ACL");

        // BlockPublicPolicy must reject public PutBucketPolicy
        String publicPolicy = """
                {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::g07-compat-bucket/*"}]}
                """;
        assertStatus(request("PUT", "/" + BUCKET, "policy",
                publicPolicy.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/json")),
                403, "BlockPublicPolicy must reject public PutBucketPolicy");

        // RestrictPublicBuckets must reject anonymous GetObject while allowing authenticated GetObject
        assertStatus(request("GET", "/" + BUCKET + "/public.txt", "", new byte[0], Map.of()),
                403, "RestrictPublicBuckets must reject anonymous GetObject on public-policy bucket");
        var authedGet = assertStatus(request("GET", "/" + BUCKET + "/public.txt", "", new byte[0],
                Map.of("Authorization", "AWS4-HMAC-SHA256 Credential=owner")),
                200, "Authenticated GetObject allowed under RestrictPublicBuckets");
        assertContains(bodyStr(authedGet), "public-doc", "Authenticated GetObject returns payload");
    }

    @Then("DeleteBucketPolicy and DeletePublicAccessBlock cleanly remove the configurations and return 404 thereafter")
    public void deletePolicyAndPab() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "policy", new byte[0], Map.of()), 204, "DeleteBucketPolicy");
        assertStatus(request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of()), 404, "GetBucketPolicyStatus after delete");
        assertStatus(request("DELETE", "/" + BUCKET, "publicAccessBlock", new byte[0], Map.of()), 204, "DeletePublicAccessBlock");
        assertStatus(request("GET", "/" + BUCKET, "publicAccessBlock", new byte[0], Map.of()), 404, "GetPublicAccessBlock after delete");
    }

    // ── Scenario 3: Real Default Bucket Encryption at Rest & BucketOwnerEnforced ACL Rejection ──

    @When("the client configures PutBucketEncryption, uploads a sensitive object, configures PutBucketAcl, PutObjectAcl, and PutBucketOwnershipControls BucketOwnerEnforced, and restarts the server")
    public void configureEncryptionAclOwnership() throws Exception {
        // PutBucketAcl & PutObjectAcl BEFORE BucketOwnerEnforced is enabled
        assertStatus(request("PUT", "/" + BUCKET + "/acl-obj.txt", "",
                "acl-content".getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PUT acl-obj.txt");
        assertStatus(request("PUT", "/" + BUCKET, "acl", new byte[0], Map.of("x-amz-acl", "private")),
                200, "PutBucketAcl before BucketOwnerEnforced");
        assertStatus(request("PUT", "/" + BUCKET + "/acl-obj.txt", "acl", new byte[0],
                Map.of("x-amz-grant-full-control", "id=alice")),
                200, "PutObjectAcl before BucketOwnerEnforced");

        // Configure default bucket encryption (AES256) and upload sensitive plaintext WITHOUT explicit SSE headers
        String encXml = "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "encryption",
                encXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutBucketEncryption");

        var putEncResp = assertStatus(request("PUT", "/" + BUCKET + "/vault/secret.txt", "",
                SENSITIVE_PLAINTEXT.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "PUT sensitive object under default PutBucketEncryption");
        if (!"AES256".equals(putEncResp.headers().firstValue("x-amz-server-side-encryption").orElse(""))) {
            throw new AssertionError("Default PutBucketEncryption must return x-amz-server-side-encryption: AES256 on PutObject");
        }

        // Enable BucketOwnerEnforced
        String ownershipXml = "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>";
        assertStatus(request("PUT", "/" + BUCKET, "ownershipControls",
                ownershipXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutBucketOwnershipControls");

        restartContext();
    }

    @Then("GetBucketEncryption, GetBucketAcl, and GetBucketOwnershipControls survive restart, raw disk artifacts contain no plaintext while GetObject decrypts transparently, and BucketOwnerEnforced rejects PutBucketAcl, PutObjectAcl, and ownership reversion")
    public void verifyEncryptionAclOwnershipAfterRestart() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "encryption", new byte[0], Map.of()),
                200, "GetBucketEncryption after restart")), "AES256", "AES256 persisted");
        assertStatus(request("GET", "/" + BUCKET, "acl", new byte[0], Map.of()), 200, "GetBucketAcl after restart");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "ownershipControls", new byte[0], Map.of()),
                200, "GetBucketOwnershipControls after restart")), "BucketOwnerEnforced", "BucketOwnerEnforced persisted");

        // Inspect every stored artifact on disk under tempRoot/nodes: ZERO occurrences of SENSITIVE_PLAINTEXT!
        assertNoPlaintextOnDisk(tempRoot.resolve("nodes"), SENSITIVE_PLAINTEXT);

        // HeadObject and GetObject after restart must report AES256, plaintext length, and exact decrypted plaintext
        var headSecret = assertStatus(request("HEAD", "/" + BUCKET + "/vault/secret.txt", "", new byte[0], Map.of()),
                200, "HeadObject encrypted secret after restart");
        if (!"AES256".equals(headSecret.headers().firstValue("x-amz-server-side-encryption").orElse(""))) {
            throw new AssertionError("HeadObject must report x-amz-server-side-encryption: AES256");
        }
        if (!String.valueOf(SENSITIVE_PLAINTEXT.length()).equals(
                headSecret.headers().firstValue("Content-Length").orElse(""))) {
            throw new AssertionError("HeadObject Content-Length must equal plaintext byte length");
        }
        var getSecret = assertStatus(request("GET", "/" + BUCKET + "/vault/secret.txt", "", new byte[0], Map.of()),
                200, "GetObject encrypted secret after restart");
        if (!SENSITIVE_PLAINTEXT.equals(bodyStr(getSecret))) {
            throw new AssertionError("Decrypted GetObject mismatch: got " + bodyStr(getSecret));
        }

        // BucketOwnerEnforced MUST reject PutBucketAcl and PutObjectAcl with 400 AccessControlListNotSupported
        var rejBucketAcl = assertStatus(request("PUT", "/" + BUCKET, "acl", new byte[0], Map.of("x-amz-acl", "private")),
                400, "BucketOwnerEnforced must reject PutBucketAcl with 400");
        assertContains(bodyStr(rejBucketAcl), "AccessControlListNotSupported", "PutBucketAcl error code");

        var rejObjAcl = assertStatus(request("PUT", "/" + BUCKET + "/acl-obj.txt", "acl", new byte[0],
                Map.of("x-amz-acl", "private")),
                400, "BucketOwnerEnforced must reject PutObjectAcl with 400");
        assertContains(bodyStr(rejObjAcl), "AccessControlListNotSupported", "PutObjectAcl error code");

        String revertXml = "<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule></OwnershipControls>";
        var revert = assertStatus(request("PUT", "/" + BUCKET, "ownershipControls",
                revertXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                409, "Reverting BucketOwnerEnforced must fail 409");
        assertContains(bodyStr(revert), "OwnershipControlsNotReversible", "OwnershipControlsNotReversible code");
    }

    @Then("DeleteBucketEncryption stops encrypting subsequent uploads while keeping existing encrypted objects readable, and DeleteBucketOwnershipControls removes ownership controls")
    public void deleteEncryptionAndOwnership() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "encryption", new byte[0], Map.of()), 204, "DeleteBucketEncryption");
        assertStatus(request("GET", "/" + BUCKET, "encryption", new byte[0], Map.of()), 404, "GetBucketEncryption after delete");

        // Previously encrypted object must STILL decrypt cleanly even after DeleteBucketEncryption!
        var stillReadable = assertStatus(request("GET", "/" + BUCKET + "/vault/secret.txt", "", new byte[0], Map.of()),
                200, "Previously encrypted object still decrypts after DeleteBucketEncryption");
        if (!SENSITIVE_PLAINTEXT.equals(bodyStr(stillReadable))) {
            throw new AssertionError("Encrypted object corrupted after DeleteBucketEncryption");
        }

        // Subsequent upload must NOT carry server-side encryption header
        var plainPut = assertStatus(request("PUT", "/" + BUCKET + "/vault/plain.txt", "",
                "unencrypted-after-delete".getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "PUT after DeleteBucketEncryption");
        if (plainPut.headers().firstValue("x-amz-server-side-encryption").isPresent()) {
            throw new AssertionError("Upload after DeleteBucketEncryption must not be auto-encrypted");
        }

        assertStatus(request("DELETE", "/" + BUCKET, "ownershipControls", new byte[0], Map.of()), 204, "DeleteBucketOwnershipControls");
        assertStatus(request("GET", "/" + BUCKET, "ownershipControls", new byte[0], Map.of()), 404, "GetBucketOwnershipControls after delete");
    }

    // ── Scenario 4: Real Logging Delivery, Requester Pays Enforcement & Local Bucket Replication ──

    @When("the client configures PutBucketLogging, PutBucketRequestPayment Requester, and PutBucketReplication to a local destination bucket and restarts the server")
    public void configureLoggingRequestPaymentAndReplication() throws Exception {
        assertStatus(request("PUT", "/audit-logs", "", new byte[0], Map.of()), 200, "Create audit-logs bucket");
        assertStatus(request("PUT", "/replica-dest", "", new byte[0], Map.of()), 200, "Create replica-dest bucket");

        String logXml = "<BucketLoggingStatus><LoggingEnabled><TargetBucket>audit-logs</TargetBucket><TargetPrefix>access/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>";
        assertStatus(request("PUT", "/" + BUCKET, "logging", logXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketLogging");

        String payXml = "<RequestPaymentConfiguration><Payer>Requester</Payer></RequestPaymentConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "requestPayment", payXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketRequestPayment");

        String repXml = """
                <ReplicationConfiguration>
                  <Role>arn:aws:iam::123456789012:role/repl</Role>
                  <Rule>
                    <ID>r1</ID>
                    <Status>Enabled</Status>
                    <Prefix>rep/</Prefix>
                    <Destination><Bucket>arn:aws:s3:::replica-dest</Bucket></Destination>
                  </Rule>
                </ReplicationConfiguration>
                """;
        assertStatus(request("PUT", "/" + BUCKET, "replication", repXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketReplication");

        restartContext();
    }

    @Then("GetBucketLogging, GetBucketRequestPayment, and GetBucketReplication survive restart, data-plane requests without x-amz-request-payer are rejected with AccessDenied, PutObject replicates bytes to the destination bucket with COMPLETED and REPLICA statuses, and real access log objects are written to the logging target bucket")
    public void verifyLoggingRequestPaymentAndReplicationEnforcement() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "logging", new byte[0], Map.of()), 200, "GetBucketLogging")),
                "audit-logs", "logging target");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "requestPayment", new byte[0], Map.of()), 200, "GetBucketRequestPayment")),
                "Requester", "Requester payer");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "replication", new byte[0], Map.of()), 200, "GetBucketReplication")),
                "arn:aws:s3:::replica-dest", "replication destination");

        // Requester Pays enforcement: PutObject and ListObjectsV2 without x-amz-request-payer: requester -> 403 AccessDenied
        assertStatus(request("PUT", "/" + BUCKET + "/rep/doc.txt", "",
                "replicated-payload-v1".getBytes(StandardCharsets.UTF_8), Map.of()),
                403, "PutObject without x-amz-request-payer must be 403");
        assertStatus(request("GET", "/" + BUCKET, "list-type=2", new byte[0], Map.of()),
                403, "ListObjectsV2 without x-amz-request-payer must be 403");

        // PutObject WITH x-amz-request-payer: requester succeeds, charges requester, replicates to replica-dest, and writes access log
        var payerHeader = Map.of("x-amz-request-payer", "requester");
        var putRepResp = assertStatus(request("PUT", "/" + BUCKET + "/rep/doc.txt", "",
                "replicated-payload-v1".getBytes(StandardCharsets.UTF_8), payerHeader),
                200, "PutObject with x-amz-request-payer: requester");
        if (!"requester".equals(putRepResp.headers().firstValue("x-amz-request-charged").orElse(""))) {
            throw new AssertionError("Expected x-amz-request-charged: requester on PutObject");
        }
        if (!"COMPLETED".equals(putRepResp.headers().firstValue("x-amz-replication-status").orElse(""))) {
            throw new AssertionError("Expected x-amz-replication-status: COMPLETED on replicated PutObject");
        }

        // GetObject on source without header -> 403; with header -> 200
        assertStatus(request("GET", "/" + BUCKET + "/rep/doc.txt", "", new byte[0], Map.of()),
                403, "GetObject without x-amz-request-payer must be 403");
        var getSourceResp = assertStatus(request("GET", "/" + BUCKET + "/rep/doc.txt", "", new byte[0], payerHeader),
                200, "GetObject with x-amz-request-payer");
        if (!"requester".equals(getSourceResp.headers().firstValue("x-amz-request-charged").orElse(""))) {
            throw new AssertionError("Expected x-amz-request-charged: requester on GetObject");
        }

        // Destination bucket must hold exact replicated bytes with x-amz-replication-status: REPLICA
        var getReplicaResp = assertStatus(request("GET", "/replica-dest/rep/doc.txt", "", new byte[0], Map.of()),
                200, "GetObject on replicated destination bucket");
        if (!"replicated-payload-v1".equals(bodyStr(getReplicaResp))) {
            throw new AssertionError("Replica payload mismatch: " + bodyStr(getReplicaResp));
        }
        if (!"REPLICA".equals(getReplicaResp.headers().firstValue("x-amz-replication-status").orElse(""))) {
            throw new AssertionError("Destination object must report x-amz-replication-status: REPLICA");
        }

        // Audit-logs bucket must contain delivered S3 Server Access Log objects under access/
        String logsListing = bodyStr(assertStatus(request("GET", "/audit-logs", "list-type=2&prefix=access/",
                new byte[0], Map.of()), 200, "ListObjectsV2 on audit-logs"));
        assertContains(logsListing, "<Key>access/", "Access log key written to targetBucket");
        StringBuilder combinedLogs = new StringBuilder();
        int searchFrom = 0;
        while (true) {
            int startTag = logsListing.indexOf("<Key>access/", searchFrom);
            if (startTag < 0) {
                break;
            }
            int keyStart = startTag + "<Key>".length();
            int keyEnd = logsListing.indexOf("</Key>", keyStart);
            String logKey = logsListing.substring(keyStart, keyEnd);
            combinedLogs.append(bodyStr(assertStatus(request("GET", "/audit-logs/" + logKey, "",
                    new byte[0], Map.of()), 200, "Read delivered Server Access Log object " + logKey)));
            searchFrom = keyEnd + "</Key>".length();
        }
        String allLogLines = combinedLogs.toString();
        assertContains(allLogLines, BUCKET, "Access log records source bucket");
        assertContains(allLogLines, "REST.PUT.OBJECT", "Access log records PUT operation");
        assertContains(allLogLines, "REST.GET.OBJECT", "Access log records GET operation");
        assertContains(allLogLines, "rep/doc.txt", "Access log records object key");
    }

    @Then("DeleteBucketReplication stops replicating subsequent uploads and returns 404 on GetBucketReplication")
    public void deleteReplicationAndVerifyStopped() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "replication", new byte[0], Map.of()), 204, "DeleteBucketReplication");
        assertStatus(request("GET", "/" + BUCKET, "replication", new byte[0], Map.of()), 404, "GetBucketReplication after delete");

        assertStatus(request("PUT", "/" + BUCKET + "/rep/after-delete.txt", "",
                "not-replicated".getBytes(StandardCharsets.UTF_8), Map.of("x-amz-request-payer", "requester")),
                200, "PUT after DeleteBucketReplication");
        assertStatus(request("GET", "/replica-dest/rep/after-delete.txt", "", new byte[0], Map.of()),
                404, "Uploads after DeleteBucketReplication must not replicate");
    }

    // ── Scenario 5: RenameObject, GLACIER + RestoreObject, UpdateObjectEncryption, CreateSession, ListDirectoryBuckets ──

    @When("the client executes RenameObject, uploads a GLACIER object that rejects GetObject with InvalidObjectState until RestoreObject is applied, runs UpdateObjectEncryption, creates an S3 Express directory bucket, and invokes canonical GET CreateSession and ListDirectoryBuckets across a server restart")
    public void exerciseArchivalAndExpressOperations() throws Exception {
        // RenameObject
        renamedPayload = "g07-rename-object-exact-bytes".getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/src/original.bin", "", renamedPayload,
                Map.of("x-amz-meta-tag", "g07")), 200, "PUT original.bin");
        var renameResp = assertStatus(request("PUT", "/" + BUCKET + "/src/original.bin", "rename", new byte[0],
                Map.of("x-amz-rename-destination", "dst/renamed.bin")), 200, "RenameObject");
        renamedEtag = renameResp.headers().firstValue("ETag").orElse("");
        if (renamedEtag.isBlank() || "\"\"".equals(renamedEtag)) {
            throw new AssertionError("RenameObject must return a real ETag, got: " + renamedEtag);
        }

        // Upload GLACIER object -> GetObject BEFORE RestoreObject MUST fail with 403 InvalidObjectState!
        glacierPayload = "glacier-cold-archive-bytes-2026".getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/archive/vault.tar", "", glacierPayload,
                Map.of("x-amz-storage-class", "GLACIER")), 200, "PUT GLACIER object");
        var headBeforeRestore = assertStatus(request("HEAD", "/" + BUCKET + "/archive/vault.tar", "",
                new byte[0], Map.of()), 200, "HeadObject on GLACIER before restore");
        if (!"GLACIER".equals(headBeforeRestore.headers().firstValue("x-amz-storage-class").orElse(""))) {
            throw new AssertionError("HeadObject must report x-amz-storage-class: GLACIER");
        }
        var blockedGlacierGet = assertStatus(request("GET", "/" + BUCKET + "/archive/vault.tar", "",
                new byte[0], Map.of()), 403, "GetObject on unrestored GLACIER object must be 403");
        assertContains(bodyStr(blockedGlacierGet), "InvalidObjectState", "GLACIER InvalidObjectState error code");

        // RestoreObject unlocks GLACIER object
        String restoreXml = "<RestoreRequest><Days>5</Days><GlacierJobParameters><Tier>Standard</Tier></GlacierJobParameters></RestoreRequest>";
        assertStatus(request("POST", "/" + BUCKET + "/archive/vault.tar", "restore",
                restoreXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "RestoreObject on GLACIER");

        // UpdateObjectEncryption
        assertStatus(request("PUT", "/" + BUCKET + "/dst/renamed.bin", "encryption", new byte[0],
                Map.of("x-amz-server-side-encryption", "aws:kms", "x-amz-ssekms-key-id", "kms-key-g07")),
                200, "UpdateObjectEncryption");

        // Create S3 Express One Zone directory bucket + canonical GET /{bucket}?session
        directoryBucketName = "g07-express--use1-az4--x-s3";
        String createDirXml = """
                <CreateBucketConfiguration>
                  <Location><Type>AvailabilityZone</Type><Name>use1-az4</Name></Location>
                  <Bucket><DataRedundancy>SingleAvailabilityZone</DataRedundancy><Type>Directory</Type></Bucket>
                </CreateBucketConfiguration>
                """;
        assertStatus(request("PUT", "/" + directoryBucketName, "",
                createDirXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "CreateBucket S3 Express Directory");

        assertStatus(request("GET", "/nonexistent-express--use1-az4--x-s3", "session", new byte[0], Map.of()),
                404, "CreateSession on missing bucket must return 404 NoSuchBucket");
        var sessResp = assertStatus(request("GET", "/" + directoryBucketName, "session", new byte[0],
                Map.of("x-amz-create-session-mode", "ReadWrite")), 200, "Canonical GET CreateSession");
        String sessXml = bodyStr(sessResp);
        assertContains(sessXml, "<Credentials>", "CreateSession Credentials wrapper");
        assertContains(sessXml, "<SessionToken>", "CreateSession SessionToken");
        assertContains(sessXml, "<AccessKeyId>", "CreateSession AccessKeyId");
        assertContains(sessXml, "<SecretAccessKey>", "CreateSession SecretAccessKey");
        assertContains(sessXml, "<Expiration>", "CreateSession Expiration");

        restartContext();
    }

    @Then("RenameObject bytes and ETag, restored GLACIER GetObject and HeadObject x-amz-restore headers, UpdateObjectEncryption metadata, CreateSession credentials, and filtered ListDirectoryBuckets results all behave canonically after restart")
    public void verifyArchivalAndExpressAfterRestart() throws Exception {
        assertStatus(request("GET", "/" + BUCKET + "/src/original.bin", "", new byte[0], Map.of()),
                404, "Original key removed after rename");
        var renamedGet = assertStatus(request("GET", "/" + BUCKET + "/dst/renamed.bin", "", new byte[0], Map.of()),
                200, "Renamed object readable");
        if (!Arrays.equals(renamedPayload, renamedGet.body())) {
            throw new AssertionError("Renamed object bytes mismatch after restart");
        }
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET + "/dst/renamed.bin", "encryption", new byte[0], Map.of()),
                200, "GetObjectEncryption")), "kms-key-g07", "Encryption key persisted");

        // Restored GLACIER object must now succeed on GetObject & HeadObject with x-amz-restore header after restart
        var headRestored = assertStatus(request("HEAD", "/" + BUCKET + "/archive/vault.tar", "", new byte[0], Map.of()),
                200, "HeadObject restored GLACIER after restart");
        assertContains(headRestored.headers().firstValue("x-amz-restore").orElse(""),
                "ongoing-request=\"false\", expiry-date=\"", "HeadObject x-amz-restore header");
        var getRestored = assertStatus(request("GET", "/" + BUCKET + "/archive/vault.tar", "", new byte[0], Map.of()),
                200, "GetObject restored GLACIER after restart");
        if (!Arrays.equals(glacierPayload, getRestored.body())) {
            throw new AssertionError("Restored GLACIER object payload mismatch");
        }
        assertContains(getRestored.headers().firstValue("x-amz-restore").orElse(""),
                "ongoing-request=\"false\", expiry-date=\"", "GetObject x-amz-restore header");

        // ListDirectoryBuckets must contain ONLY the directory bucket, and ListBuckets must contain ONLY the general-purpose bucket
        String dirBucketsXml = bodyStr(assertStatus(request("GET", "/", "directory-buckets", new byte[0], Map.of()),
                200, "ListDirectoryBuckets after restart"));
        assertContains(dirBucketsXml, directoryBucketName, "Directory bucket present in ListDirectoryBuckets");
        assertNotContains(dirBucketsXml, BUCKET, "General-purpose bucket excluded from ListDirectoryBuckets");

        String generalBucketsXml = bodyStr(assertStatus(request("GET", "/", "", new byte[0],
                Map.of("Accept", "application/xml")), 200, "ListBuckets after restart"));
        assertContains(generalBucketsXml, BUCKET, "General-purpose bucket present in ListBuckets");
        assertNotContains(generalBucketsXml, directoryBucketName, "Directory bucket excluded from ListBuckets");
    }

    // ── Scenario 6: GetObjectTorrent, Binary EventStream SelectObjectContent, Canonical POST WriteGetObjectResponse ──

    private byte[] csvBytes;
    private HttpResponse<byte[]> torrentResp;
    private HttpResponse<byte[]> selectResp;
    private HttpResponse<byte[]> writeGetResp;

    @When("the client uploads a CSV object and invokes GetObjectTorrent, SelectObjectContent, and canonical POST WriteGetObjectResponse")
    public void invokeTorrentSelectAndWriteGetResponse() throws Exception {
        csvBytes = "id,name,role\n1,alice,admin\n2,bob,reader\n3,carol,admin\n4,dave,admin\n"
                .getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/data/users.csv", "", csvBytes,
                Map.of("Content-Type", "text/csv")), 200, "PUT users.csv");

        torrentResp = assertStatus(request("GET", "/" + BUCKET + "/data/users.csv", "torrent", new byte[0], Map.of()),
                200, "GetObjectTorrent");

        String selectXml = """
                <SelectObjectContentRequest>
                  <Expression>SELECT s._2, s._3 FROM S3Object s WHERE s._3 = 'admin' LIMIT 2</Expression>
                  <ExpressionType>SQL</ExpressionType>
                  <InputSerialization><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization>
                  <OutputSerialization><CSV/></OutputSerialization>
                </SelectObjectContentRequest>
                """;
        selectResp = assertStatus(request("POST", "/" + BUCKET + "/data/users.csv", "select",
                selectXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "SelectObjectContent");

        byte[] lambdaPayload = "object-lambda-transformed-body".getBytes(StandardCharsets.UTF_8);
        writeGetResp = assertStatus(request("POST", "/WriteGetObjectResponse", "",
                lambdaPayload, Map.of(
                        "x-amz-request-id", "req-g07-1",
                        "x-amz-request-route", "route-g07",
                        "x-amz-request-token", "token-g07-secret")),
                200, "Canonical POST WriteGetObjectResponse");
    }

    @Then("GetObjectTorrent returns a real bencoded BitTorrent v1 metainfo carrying the object length and SHA-1 piece digest")
    public void verifyRealTorrent() throws Exception {
        byte[] raw = torrentResp.body();
        String ascii = new String(raw, StandardCharsets.ISO_8859_1);
        assertContains(ascii, "d8:announce", "bencoded torrent header");
        assertContains(ascii, "6:lengthi" + csvBytes.length + "e", "exact torrent payload length");
        assertContains(ascii, "12:piece lengthi262144e6:pieces20:", "exact 20-byte SHA-1 piece header");
        byte[] expectedSha1 = java.security.MessageDigest.getInstance("SHA-1").digest(csvBytes);
        byte[] actualSha1 = Arrays.copyOfRange(raw, raw.length - 22, raw.length - 2);
        if (!Arrays.equals(expectedSha1, actualSha1)) {
            throw new AssertionError("BitTorrent SHA-1 piece digest did not match object bytes");
        }
    }

    @Then("SelectObjectContent returns CRC32-verified binary AWS EventStream frames for Records, Stats, and End with exact projected rows and byte counts")
    public void verifyRealSelectObjectContent() {
        String contentType = selectResp.headers().firstValue("Content-Type").orElse("");
        assertContains(contentType, "application/octet-stream", "SelectObjectContent binary Content-Type");

        List<DecodedEventFrame> frames = decodeAwsEventStream(selectResp.body());
        if (frames.size() != 3) {
            throw new AssertionError("Expected 3 AWS EventStream frames (Records, Stats, End), got " + frames.size());
        }

        DecodedEventFrame recordsFrame = frames.get(0);
        if (!"Records".equals(recordsFrame.headers().get(":event-type"))) {
            throw new AssertionError("Frame 0 must be Records, got " + recordsFrame.headers());
        }
        String projectedCsv = new String(recordsFrame.payload(), StandardCharsets.UTF_8);
        String expectedCsv = "alice,admin\ncarol,admin\n";
        if (!expectedCsv.equals(projectedCsv)) {
            throw new AssertionError("SelectObjectContent projected+filtered CSV mismatch: expected '"
                    + expectedCsv + "' got '" + projectedCsv + "'");
        }

        DecodedEventFrame statsFrame = frames.get(1);
        if (!"Stats".equals(statsFrame.headers().get(":event-type"))) {
            throw new AssertionError("Frame 1 must be Stats, got " + statsFrame.headers());
        }
        String statsXml = new String(statsFrame.payload(), StandardCharsets.UTF_8);
        assertContains(statsXml, "<BytesScanned>" + csvBytes.length + "</BytesScanned>", "exact BytesScanned");
        assertContains(statsXml, "<BytesReturned>" + expectedCsv.length() + "</BytesReturned>", "exact BytesReturned");

        DecodedEventFrame endFrame = frames.get(2);
        if (!"End".equals(endFrame.headers().get(":event-type")) || endFrame.payload().length != 0) {
            throw new AssertionError("Frame 2 must be empty End event");
        }
    }

    @Then("WriteGetObjectResponse streams the response payload and returns its computed MD5 ETag, request route, and request token")
    public void verifyWriteGetObjectResponse() throws Exception {
        byte[] expectedPayload = "object-lambda-transformed-body".getBytes(StandardCharsets.UTF_8);
        String expectedEtag = "\"" + java.util.HexFormat.of().formatHex(
                java.security.MessageDigest.getInstance("MD5").digest(expectedPayload)) + "\"";
        String actualEtag = writeGetResp.headers().firstValue("ETag").orElse("");
        if (!expectedEtag.equals(actualEtag)) {
            throw new AssertionError("WriteGetObjectResponse ETag mismatch: expected " + expectedEtag + " got " + actualEtag);
        }
        if (!"route-g07".equals(writeGetResp.headers().firstValue("x-amz-request-route").orElse(""))) {
            throw new AssertionError("Missing x-amz-request-route header");
        }
        if (!"token-g07-secret".equals(writeGetResp.headers().firstValue("x-amz-request-token").orElse(""))) {
            throw new AssertionError("Missing x-amz-request-token header");
        }
    }

    // ── Scenario 7 (@config-only): Multi-ID Analytics, Inventory, Metrics, IntelligentTiering via canonical botocore URIs ──

    @When("the client executes PutBucketAnalyticsConfiguration, PutBucketInventoryConfiguration, PutBucketMetricsConfiguration, and PutBucketIntelligentTieringConfiguration for multiple configuration IDs via canonical botocore query parameters and restarts the server")
    public void configureMultiIdFamiliesViaCanonicalBotocoreUris() throws Exception {
        for (String id : List.of("an-1", "an-2")) {
            String xml = "<AnalyticsConfiguration><Id>" + id + "</Id><Filter><Prefix>logs/</Prefix></Filter></AnalyticsConfiguration>";
            assertStatus(request("PUT", "/" + BUCKET, "analytics&id=" + id,
                    xml.getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PutBucketAnalytics " + id);
        }
        for (String id : List.of("inv-1", "inv-2")) {
            String xml = "<InventoryConfiguration><Id>" + id + "</Id><IsEnabled>true</IsEnabled><Schedule><Frequency>Daily</Frequency></Schedule></InventoryConfiguration>";
            assertStatus(request("PUT", "/" + BUCKET, "inventory&id=" + id,
                    xml.getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PutBucketInventory " + id);
        }
        for (String id : List.of("met-1", "met-2")) {
            String xml = "<MetricsConfiguration><Id>" + id + "</Id><Filter><Prefix>data/</Prefix></Filter></MetricsConfiguration>";
            assertStatus(request("PUT", "/" + BUCKET, "metrics&id=" + id,
                    xml.getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PutBucketMetrics " + id);
        }
        for (String id : List.of("tier-1", "tier-2")) {
            String xml = "<IntelligentTieringConfiguration><Id>" + id + "</Id><AutoTieringStatus>Enabled</AutoTieringStatus></IntelligentTieringConfiguration>";
            assertStatus(request("PUT", "/" + BUCKET, "intelligent-tiering&id=" + id,
                    xml.getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PutBucketIntelligentTiering " + id);
        }

        restartContext();
    }

    @Then("GetBucketAnalyticsConfiguration, ListBucketAnalyticsConfigurations, GetBucketInventoryConfiguration, ListBucketInventoryConfigurations, GetBucketMetricsConfiguration, ListBucketMetricsConfigurations, GetBucketIntelligentTieringConfiguration, and ListBucketIntelligentTieringConfigurations return every persisted ID independently")
    public void verifyMultiIdFamiliesAfterRestart() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "analytics&id=an-1", new byte[0], Map.of()), 200, "GetAnalytics an-1")), "an-1", "an-1");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "analytics&id=an-2", new byte[0], Map.of()), 200, "GetAnalytics an-2")), "an-2", "an-2");
        String listAnalytics = bodyStr(assertStatus(request("GET", "/" + BUCKET, "analytics", new byte[0], Map.of()), 200, "Canonical ListAnalytics without list-type"));
        assertContains(listAnalytics, "an-1", "ListAnalytics an-1");
        assertContains(listAnalytics, "an-2", "ListAnalytics an-2");

        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "inventory&id=inv-1", new byte[0], Map.of()), 200, "GetInventory inv-1")), "inv-1", "inv-1");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "inventory&id=inv-2", new byte[0], Map.of()), 200, "GetInventory inv-2")), "inv-2", "inv-2");
        String listInventory = bodyStr(assertStatus(request("GET", "/" + BUCKET, "inventory", new byte[0], Map.of()), 200, "Canonical ListInventory without list-type"));
        assertContains(listInventory, "inv-1", "ListInventory inv-1");
        assertContains(listInventory, "inv-2", "ListInventory inv-2");

        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metrics&id=met-1", new byte[0], Map.of()), 200, "GetMetrics met-1")), "met-1", "met-1");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metrics&id=met-2", new byte[0], Map.of()), 200, "GetMetrics met-2")), "met-2", "met-2");
        String listMetrics = bodyStr(assertStatus(request("GET", "/" + BUCKET, "metrics", new byte[0], Map.of()), 200, "Canonical ListMetrics without list-type"));
        assertContains(listMetrics, "met-1", "ListMetrics met-1");
        assertContains(listMetrics, "met-2", "ListMetrics met-2");

        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&id=tier-1", new byte[0], Map.of()), 200, "GetTiering tier-1")), "tier-1", "tier-1");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&id=tier-2", new byte[0], Map.of()), 200, "GetTiering tier-2")), "tier-2", "tier-2");
        String listTiering = bodyStr(assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering", new byte[0], Map.of()), 200, "Canonical ListTiering without list-type"));
        assertContains(listTiering, "tier-1", "ListTiering tier-1");
        assertContains(listTiering, "tier-2", "ListTiering tier-2");
    }

    @Then("DeleteBucketAnalyticsConfiguration, DeleteBucketInventoryConfiguration, DeleteBucketMetricsConfiguration, and DeleteBucketIntelligentTieringConfiguration remove only the targeted ID")
    public void deleteTargetedIdOnly() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "analytics&id=an-1", new byte[0], Map.of()), 204, "Delete an-1");
        assertStatus(request("GET", "/" + BUCKET, "analytics&id=an-1", new byte[0], Map.of()), 404, "an-1 deleted");
        assertStatus(request("GET", "/" + BUCKET, "analytics&id=an-2", new byte[0], Map.of()), 200, "an-2 preserved");

        assertStatus(request("DELETE", "/" + BUCKET, "inventory&id=inv-1", new byte[0], Map.of()), 204, "Delete inv-1");
        assertStatus(request("GET", "/" + BUCKET, "inventory&id=inv-1", new byte[0], Map.of()), 404, "inv-1 deleted");
        assertStatus(request("GET", "/" + BUCKET, "inventory&id=inv-2", new byte[0], Map.of()), 200, "inv-2 preserved");

        assertStatus(request("DELETE", "/" + BUCKET, "metrics&id=met-1", new byte[0], Map.of()), 204, "Delete met-1");
        assertStatus(request("GET", "/" + BUCKET, "metrics&id=met-1", new byte[0], Map.of()), 404, "met-1 deleted");
        assertStatus(request("GET", "/" + BUCKET, "metrics&id=met-2", new byte[0], Map.of()), 200, "met-2 preserved");

        assertStatus(request("DELETE", "/" + BUCKET, "intelligent-tiering&id=tier-1", new byte[0], Map.of()), 204, "Delete tier-1");
        assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&id=tier-1", new byte[0], Map.of()), 404, "tier-1 deleted");
        assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&id=tier-2", new byte[0], Map.of()), 200, "tier-2 preserved");
    }

    // ── Scenario 8 (@config-only): Cloud-External Accelerate, Notification, ABAC, and Canonical S3 Metadata Tables ──

    @When("the client persists Accelerate, Notification, ABAC, and canonical S3 Metadata Tables configurations across a full server restart")
    public void configureCloudExternalFamiliesViaCanonicalUris() throws Exception {
        String accXml = "<AccelerateConfiguration><Status>Enabled</Status></AccelerateConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "accelerate", accXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "PutBucketAccelerateConfiguration");

        String notifXml = "<NotificationConfiguration><QueueConfiguration><Id>q1</Id><Queue>arn:aws:sqs:us-east-1:123456789012:q1</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "notification", notifXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "PutBucketNotificationConfiguration");

        String abacXml = "<AbacConfiguration><AbacRule><Id>ab1</Id><Principal>alice</Principal><Resource>/*</Resource><Action>s3:GetObject</Action></AbacRule></AbacConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "abac", abacXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "PutBucketAbac");

        // Canonical AWS S3 botocore verbs & query parameters for Metadata Tables
        String metaXml = "<MetadataConfiguration><MetadataRule><Id>m1</Id><Status>ENABLED</Status><MetadataResourceType>TABLE</MetadataResourceType><MetadataResourceSubtype>JOURNAL</MetadataResourceSubtype></MetadataRule></MetadataConfiguration>";
        assertStatus(request("POST", "/" + BUCKET, "metadataConfiguration", metaXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "Canonical POST ?metadataConfiguration");

        String metaTableXml = "<MetadataTableConfiguration><MetadataTableRule><Id>mt1</Id><Status>ENABLED</Status><MetadataTableName>tbl1</MetadataTableName><MetadataTableDatabase>db1</MetadataTableDatabase></MetadataTableRule></MetadataTableConfiguration>";
        assertStatus(request("POST", "/" + BUCKET, "metadataTable", metaTableXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "Canonical POST ?metadataTable");

        String invTableXml = "<InventoryTableConfiguration><Id>it1</Id><DestinationFormat>PARQUET</DestinationFormat><ScheduleFrequency>DAILY</ScheduleFrequency><Enabled>true</Enabled></InventoryTableConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "metadataInventoryTable", invTableXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "Canonical PUT ?metadataInventoryTable");

        String jrnTableXml = "<JournalTableConfiguration><Id>jt1</Id><DestinationFormat>PARQUET</DestinationFormat><ScheduleFrequency>HOURLY</ScheduleFrequency><Enabled>true</Enabled></JournalTableConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "metadataJournalTable", jrnTableXml.getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "Canonical PUT ?metadataJournalTable");

        restartContext();
    }

    @Then("GetBucketAccelerateConfiguration, GetBucketNotification, GetBucketNotificationConfiguration, GetBucketAbac, GetBucketMetadataConfiguration, GetBucketMetadataTableConfiguration, inventory table configuration, and journal table configuration return the stored XML documents after restart")
    public void verifyCloudExternalFamiliesAfterRestart() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "accelerate", new byte[0], Map.of()), 200, "GetBucketAccelerateConfiguration")), "Enabled", "accelerate");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "notification", new byte[0], Map.of()), 200, "GetBucketNotificationConfiguration")), "s3:ObjectCreated:*", "notification");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "abac", new byte[0], Map.of()), 200, "GetBucketAbac")), "ab1", "ABAC");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metadataConfiguration", new byte[0], Map.of()), 200, "Canonical GET ?metadataConfiguration")), "m1", "metadataConfiguration");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metadataTable", new byte[0], Map.of()), 200, "Canonical GET ?metadataTable")), "tbl1", "metadataTable");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metadataInventoryTable", new byte[0], Map.of()), 200, "Canonical GET ?metadataInventoryTable")), "it1", "metadataInventoryTable");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metadataJournalTable", new byte[0], Map.of()), 200, "Canonical GET ?metadataJournalTable")), "jt1", "metadataJournalTable");
    }

    @Then("DeleteBucketMetadataConfiguration and DeleteBucketMetadataTableConfiguration remove the metadata definitions cleanly")
    public void deleteCanonicalMetadataConfigurations() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "metadataConfiguration", new byte[0], Map.of()), 204, "Canonical DELETE ?metadataConfiguration");
        assertStatus(request("GET", "/" + BUCKET, "metadataConfiguration", new byte[0], Map.of()), 404, "metadataConfiguration absent");
        assertStatus(request("DELETE", "/" + BUCKET, "metadataTable", new byte[0], Map.of()), 204, "Canonical DELETE ?metadataTable");
        assertStatus(request("GET", "/" + BUCKET, "metadataTable", new byte[0], Map.of()), 404, "metadataTable absent");
    }

    // ── Binary AWS EventStream Decoder & Disk Inspection Helpers ──

    private record DecodedEventFrame(Map<String, String> headers, byte[] payload) {}

    private static List<DecodedEventFrame> decodeAwsEventStream(byte[] raw) {
        List<DecodedEventFrame> frames = new ArrayList<>();
        ByteBuffer buf = ByteBuffer.wrap(raw);
        while (buf.hasRemaining()) {
            if (buf.remaining() < 16) {
                throw new AssertionError("Truncated EventStream frame: remaining=" + buf.remaining());
            }
            int frameStart = buf.position();
            int totalLength = buf.getInt();
            int headersLength = buf.getInt();
            int actualPreludeCrc = buf.getInt();

            CRC32 preludeCrc = new CRC32();
            preludeCrc.update(raw, frameStart, 8);
            if ((int) preludeCrc.getValue() != actualPreludeCrc) {
                throw new AssertionError("EventStream prelude CRC32 mismatch");
            }

            CRC32 msgCrc = new CRC32();
            msgCrc.update(raw, frameStart, totalLength - 4);
            int actualMsgCrc = ByteBuffer.wrap(raw, frameStart + totalLength - 4, 4).getInt();
            if ((int) msgCrc.getValue() != actualMsgCrc) {
                throw new AssertionError("EventStream message CRC32 mismatch");
            }

            Map<String, String> headers = new LinkedHashMap<>();
            int headersEnd = buf.position() + headersLength;
            while (buf.position() < headersEnd) {
                int nameLen = buf.get() & 0xFF;
                byte[] nameBytes = new byte[nameLen];
                buf.get(nameBytes);
                int valueType = buf.get() & 0xFF;
                if (valueType != 7) {
                    throw new AssertionError("Unexpected EventStream header value type: " + valueType);
                }
                int valLen = buf.getShort() & 0xFFFF;
                byte[] valBytes = new byte[valLen];
                buf.get(valBytes);
                headers.put(new String(nameBytes, StandardCharsets.UTF_8),
                        new String(valBytes, StandardCharsets.UTF_8));
            }
            int payloadLen = totalLength - 12 - headersLength - 4;
            byte[] payload = new byte[payloadLen];
            buf.get(payload);
            buf.getInt(); // advance past message CRC32
            frames.add(new DecodedEventFrame(headers, payload));
        }
        return frames;
    }

    private static void assertNoPlaintextOnDisk(Path nodesDir, String forbiddenPlaintext) throws IOException {
        byte[] needle = forbiddenPlaintext.getBytes(StandardCharsets.UTF_8);
        int inspectedFiles = 0;
        if (Files.isDirectory(nodesDir)) {
            try (Stream<Path> walk = Files.walk(nodesDir)) {
                for (Path p : walk.filter(Files::isRegularFile).toList()) {
                    inspectedFiles++;
                    byte[] content = Files.readAllBytes(p);
                    if (indexOf(content, needle) >= 0) {
                        throw new AssertionError("Plaintext leaked at rest on disk in file: " + p);
                    }
                }
            }
        }
        if (inspectedFiles == 0) {
            throw new AssertionError("Expected stored artifact files under " + nodesDir + " but found 0");
        }
    }

    private static int indexOf(byte[] haystack, byte[] needle) {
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

    private void startContext() {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
                .profiles("storage-engine")
                .properties(
                        "server.port=0",
                        "admin.server.port=0",
                        "magrathea.object-store.backend=storage-engine",
                        "storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
                        "storage.engine.filesystem.node-count=1",
                        "storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                        "storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                        "storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath(),
                        "storage.engine.maintenance.enabled=false",
                        "s3.security.enabled=false",
                        "logging.level.root=WARN")
                .run();
        activePort = activeContext.getBean(Environment.class).getRequiredProperty("local.server.port", Integer.class);
    }

    private void stopContext() {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private void restartContext() {
        stopContext();
        startContext();
    }

    private HttpResponse<byte[]> request(String method, String path, String query, byte[] body, Map<String, String> headers) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + activePort + path + (query == null || query.isEmpty() ? "" : "?" + query));
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri);
        headers.forEach(builder::header);
        HttpRequest.BodyPublisher pub = body == null || body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body);
        builder.method(method, pub);
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static HttpResponse<byte[]> assertStatus(HttpResponse<byte[]> resp, int expected, String label) {
        if (resp.statusCode() != expected) {
            throw new AssertionError(label + ": expected HTTP " + expected + " but got " + resp.statusCode() + " body=" + bodyStr(resp));
        }
        return resp;
    }

    private static void assertContains(String actual, String expected, String label) {
        if (actual == null || !actual.contains(expected)) {
            throw new AssertionError(label + ": expected '" + expected + "' in: " + actual);
        }
    }

    private static void assertNotContains(String actual, String forbidden, String label) {
        if (actual != null && actual.contains(forbidden)) {
            throw new AssertionError(label + ": did not expect '" + forbidden + "' in: " + actual);
        }
    }

    private static String bodyStr(HttpResponse<byte[]> resp) {
        return resp.body() == null ? "" : new String(resp.body(), StandardCharsets.UTF_8);
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files) throws IOException {
        Path outDir = root.resolve(resourceDir);
        Files.createDirectories(outDir);
        for (String name : files) {
            try (InputStream in = S3G07SemanticCompatibilitySteps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
                if (in == null) throw new IllegalStateException("Missing fixture: " + resourceDir + "/" + name);
                ByteArrayOutputStream buf = new ByteArrayOutputStream();
                in.transferTo(buf);
                Files.write(outDir.resolve(name), buf.toByteArray());
            }
        }
        return outDir;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        }
    }
}
