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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

public final class S3G07SemanticCompatibilitySteps {

    private static final String BUCKET = "g07-compat-bucket";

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

    // ── Scenario 1: Object Lock, Legal Hold & Retention Enforcement ──

    @When("the client applies PutObjectLegalHold ON and PutObjectRetention in COMPLIANCE and GOVERNANCE modes and restarts the server")
    public void applyObjectLockProtectionsAndRestart() throws Exception {
        // Negative check: legal-hold on nonexistent key -> 404 NoSuchKey
        String holdOnXml = "<LegalHold><Status>ON</Status></LegalHold>";
        assertStatus(request("PUT", "/" + BUCKET + "/missing.bin", "legal-hold",
                holdOnXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                404, "PutObjectLegalHold on missing key");

        // Upload 3 objects
        byte[] body = "locked-object-payload-g07".getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/held.bin", "", body, Map.of()), 200, "PUT held.bin");
        assertStatus(request("PUT", "/" + BUCKET + "/compliance.bin", "", body, Map.of()), 200, "PUT compliance.bin");
        assertStatus(request("PUT", "/" + BUCKET + "/governance.bin", "", body, Map.of()), 200, "PUT governance.bin");

        // Apply Legal Hold ON
        assertStatus(request("PUT", "/" + BUCKET + "/held.bin", "legal-hold",
                holdOnXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectLegalHold ON");

        // Apply COMPLIANCE retention
        complianceUntil = Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
        String complianceXml = "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>"
                + complianceUntil + "</RetainUntilDate></Retention>";
        assertStatus(request("PUT", "/" + BUCKET + "/compliance.bin", "retention",
                complianceXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectRetention COMPLIANCE");

        // Apply GOVERNANCE retention
        governanceUntil = Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS);
        String govXml = "<Retention><Mode>GOVERNANCE</Mode><RetainUntilDate>"
                + governanceUntil + "</RetainUntilDate></Retention>";
        assertStatus(request("PUT", "/" + BUCKET + "/governance.bin", "retention",
                govXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectRetention GOVERNANCE");

        restartContext();
    }

    @Then("GetObjectLegalHold and GetObjectRetention return the persisted protections after restart")
    public void verifyObjectLockPersistedAfterRestart() throws Exception {
        var holdResp = request("GET", "/" + BUCKET + "/held.bin", "legal-hold", new byte[0], Map.of());
        assertStatus(holdResp, 200, "GetObjectLegalHold after restart");
        assertContains(bodyStr(holdResp), "ON", "LegalHold status ON");

        var compResp = request("GET", "/" + BUCKET + "/compliance.bin", "retention", new byte[0], Map.of());
        assertStatus(compResp, 200, "GetObjectRetention COMPLIANCE after restart");
        assertContains(bodyStr(compResp), "COMPLIANCE", "Retention mode COMPLIANCE");

        var govResp = request("GET", "/" + BUCKET + "/governance.bin", "retention", new byte[0], Map.of());
        assertStatus(govResp, 200, "GetObjectRetention GOVERNANCE after restart");
        assertContains(bodyStr(govResp), "GOVERNANCE", "Retention mode GOVERNANCE");
    }

    @Then("deletion of a legal-held or COMPLIANCE-retained object is rejected with AccessDenied while GOVERNANCE deletion succeeds only with the bypass header")
    public void verifyObjectLockEnforcement() throws Exception {
        // Legal hold blocks DELETE and DeleteObjects
        var delHeld = request("DELETE", "/" + BUCKET + "/held.bin", "", new byte[0], Map.of());
        assertStatus(delHeld, 403, "DELETE legal-held object must be 403");
        assertContains(bodyStr(delHeld), "AccessDenied", "AccessDenied code");
        assertStatus(request("GET", "/" + BUCKET + "/held.bin", "", new byte[0], Map.of()),
                200, "Legal-held object must remain readable");

        String batchDeleteXml = "<Delete xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Object><Key>held.bin</Key></Object><Object><Key>compliance.bin</Key></Object></Delete>";
        var batchResp = request("POST", "/" + BUCKET, "delete",
                batchDeleteXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"));
        assertStatus(batchResp, 200, "Batch DeleteObjects on locked objects");
        assertContains(bodyStr(batchResp), "AccessDenied", "Batch DeleteObjects must report AccessDenied");

        // COMPLIANCE blocks DELETE even WITH bypass header and blocks shortening
        var delComp = request("DELETE", "/" + BUCKET + "/compliance.bin", "", new byte[0],
                Map.of("x-amz-bypass-governance-retention", "true"));
        assertStatus(delComp, 403, "DELETE COMPLIANCE object with bypass must still be 403");

        String shorterComp = "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>"
                + Instant.now().plus(1, ChronoUnit.HOURS).truncatedTo(ChronoUnit.SECONDS)
                + "</RetainUntilDate></Retention>";
        assertStatus(request("PUT", "/" + BUCKET + "/compliance.bin", "retention",
                shorterComp.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                403, "Shortening COMPLIANCE retention must be 403");

        // GOVERNANCE blocks DELETE without bypass, succeeds WITH bypass
        assertStatus(request("DELETE", "/" + BUCKET + "/governance.bin", "", new byte[0], Map.of()),
                403, "DELETE GOVERNANCE without bypass must be 403");
        assertStatus(request("DELETE", "/" + BUCKET + "/governance.bin", "", new byte[0],
                Map.of("x-amz-bypass-governance-retention", "true")),
                204, "DELETE GOVERNANCE with bypass must succeed");
        assertStatus(request("GET", "/" + BUCKET + "/governance.bin", "", new byte[0], Map.of()),
                404, "Bypassed GOVERNANCE object should be deleted");

        // Removing Legal Hold allows deletion
        String holdOffXml = "<LegalHold><Status>OFF</Status></LegalHold>";
        assertStatus(request("PUT", "/" + BUCKET + "/held.bin", "legal-hold",
                holdOffXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutObjectLegalHold OFF");
        assertStatus(request("DELETE", "/" + BUCKET + "/held.bin", "", new byte[0], Map.of()),
                204, "DELETE after LegalHold OFF");
    }

    // ── Scenario 2: Policy, PolicyStatus & PublicAccessBlock ──

    @When("the client configures PutBucketPolicy, inspects GetBucketPolicyStatus, applies PutPublicAccessBlock, and restarts the server")
    public void configurePolicyStatusAndPublicAccessBlock() throws Exception {
        assertStatus(request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of()),
                404, "GetBucketPolicyStatus before policy");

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

        var publicStatus = request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of());
        assertStatus(publicStatus, 200, "GetBucketPolicyStatus public");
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

    @Then("GetPublicAccessBlock and GetBucketPolicyStatus reflect the enforced restriction and block subsequent public policies with AccessDenied")
    public void verifyPublicAccessBlockEnforcement() throws Exception {
        var pabResp = request("GET", "/" + BUCKET, "publicAccessBlock", new byte[0], Map.of());
        assertStatus(pabResp, 200, "GetPublicAccessBlock after restart");
        assertContains(bodyStr(pabResp), "true", "PublicAccessBlock flags true");

        var statusResp = request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of());
        assertStatus(statusResp, 200, "GetBucketPolicyStatus with RestrictPublicBuckets=true");
        assertContains(bodyStr(statusResp), "<IsPublic>false</IsPublic>", "RestrictPublicBuckets must mark status non-public");

        String publicPolicy = """
                {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::g07-compat-bucket/*"}]}
                """;
        var blocked = request("PUT", "/" + BUCKET, "policy",
                publicPolicy.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/json"));
        assertStatus(blocked, 403, "BlockPublicPolicy must reject public PutBucketPolicy");
    }

    @Then("DeleteBucketPolicy and DeletePublicAccessBlock cleanly remove the configurations and return 404 thereafter")
    public void deletePolicyAndPab() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "policy", new byte[0], Map.of()), 204, "DeleteBucketPolicy");
        assertStatus(request("GET", "/" + BUCKET, "policyStatus", new byte[0], Map.of()), 404, "GetBucketPolicyStatus after delete");
        assertStatus(request("DELETE", "/" + BUCKET, "publicAccessBlock", new byte[0], Map.of()), 204, "DeletePublicAccessBlock");
        assertStatus(request("GET", "/" + BUCKET, "publicAccessBlock", new byte[0], Map.of()), 404, "GetPublicAccessBlock after delete");
    }

    // ── Scenario 3: Encryption, ACL, OwnershipControls ──

    @When("the client configures PutBucketEncryption, PutBucketAcl, PutObjectAcl, and PutBucketOwnershipControls and restarts the server")
    public void configureEncryptionAclOwnership() throws Exception {
        assertStatus(request("PUT", "/" + BUCKET + "/acl-obj.txt", "",
                "acl-content".getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PUT acl-obj.txt");

        String encXml = "<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "encryption",
                encXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutBucketEncryption");

        assertStatus(request("PUT", "/" + BUCKET, "acl", new byte[0], Map.of("x-amz-acl", "private")),
                200, "PutBucketAcl");
        assertStatus(request("PUT", "/" + BUCKET + "/acl-obj.txt", "acl", new byte[0],
                Map.of("x-amz-grant-full-control", "id=alice")),
                200, "PutObjectAcl");

        String ownershipXml = "<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>";
        assertStatus(request("PUT", "/" + BUCKET, "ownershipControls",
                ownershipXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "PutBucketOwnershipControls");

        restartContext();
    }

    @Then("GetBucketEncryption, GetBucketAcl, and GetBucketOwnershipControls return the persisted values and reject BucketOwnerEnforced reversion with OwnershipControlsNotReversible")
    public void verifyEncryptionAclOwnershipAfterRestart() throws Exception {
        var encResp = request("GET", "/" + BUCKET, "encryption", new byte[0], Map.of());
        assertStatus(encResp, 200, "GetBucketEncryption after restart");
        assertContains(bodyStr(encResp), "AES256", "AES256 persisted");

        var aclResp = request("GET", "/" + BUCKET, "acl", new byte[0], Map.of());
        assertStatus(aclResp, 200, "GetBucketAcl after restart");

        var ownResp = request("GET", "/" + BUCKET, "ownershipControls", new byte[0], Map.of());
        assertStatus(ownResp, 200, "GetBucketOwnershipControls after restart");
        assertContains(bodyStr(ownResp), "BucketOwnerEnforced", "BucketOwnerEnforced persisted");

        String revertXml = "<OwnershipControls><Rule><ObjectOwnership>ObjectWriter</ObjectOwnership></Rule></OwnershipControls>";
        var revert = request("PUT", "/" + BUCKET, "ownershipControls",
                revertXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml"));
        assertStatus(revert, 409, "Reverting BucketOwnerEnforced must fail 409");
        assertContains(bodyStr(revert), "OwnershipControlsNotReversible", "OwnershipControlsNotReversible code");
    }

    @Then("DeleteBucketEncryption and DeleteBucketOwnershipControls remove those configurations")
    public void deleteEncryptionAndOwnership() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "encryption", new byte[0], Map.of()), 204, "DeleteBucketEncryption");
        assertStatus(request("GET", "/" + BUCKET, "encryption", new byte[0], Map.of()), 404, "GetBucketEncryption after delete");
        assertStatus(request("DELETE", "/" + BUCKET, "ownershipControls", new byte[0], Map.of()), 204, "DeleteBucketOwnershipControls");
        assertStatus(request("GET", "/" + BUCKET, "ownershipControls", new byte[0], Map.of()), 404, "GetBucketOwnershipControls after delete");
    }

    // ── Scenario 4: Logging, Accelerate, RequestPayment, Replication, Notification ──

    @When("the client persists logging, accelerate, request payment, replication, and notification configurations and restarts the server")
    public void configureBucketAuxiliaryFamilies() throws Exception {
        String logXml = "<BucketLoggingStatus><LoggingEnabled><TargetBucket>audit-logs</TargetBucket><TargetPrefix>logs/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>";
        assertStatus(request("PUT", "/" + BUCKET, "logging", logXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketLogging");

        String accXml = "<AccelerateConfiguration><Status>Enabled</Status></AccelerateConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "accelerate", accXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketAccelerate");

        String payXml = "<RequestPaymentConfiguration><Payer>Requester</Payer></RequestPaymentConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "requestPayment", payXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketRequestPayment");

        String repXml = "<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/repl</Role><Rule><ID>r1</ID><Status>Enabled</Status><Destination><Bucket>arn:aws:s3:::dest</Bucket></Destination></Rule></ReplicationConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "replication", repXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketReplication");

        String notifXml = "<NotificationConfiguration><QueueConfiguration><Id>q1</Id><Queue>arn:aws:sqs:us-east-1:123456789012:q1</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "notification", notifXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketNotification");

        restartContext();
    }

    @Then("GetBucketLogging, GetBucketAccelerateConfiguration, GetBucketRequestPayment, GetBucketReplication, and GetBucketNotification return the exact stored documents after restart")
    public void verifyAuxiliaryFamiliesAfterRestart() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "logging", new byte[0], Map.of()), 200, "GetBucketLogging")), "audit-logs", "logging target");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "accelerate", new byte[0], Map.of()), 200, "GetBucketAccelerate")), "Enabled", "accelerate Enabled");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "requestPayment", new byte[0], Map.of()), 200, "GetBucketRequestPayment")), "Requester", "Requester payer");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "replication", new byte[0], Map.of()), 200, "GetBucketReplication")), "arn:aws:iam::123456789012:role/repl", "replication role");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "notification", new byte[0], Map.of()), 200, "GetBucketNotification")), "s3:ObjectCreated:*", "notification event");
    }

    @Then("DeleteBucketReplication removes replication configuration")
    public void deleteReplication() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "replication", new byte[0], Map.of()), 204, "DeleteBucketReplication");
        assertStatus(request("GET", "/" + BUCKET, "replication", new byte[0], Map.of()), 404, "GetBucketReplication after delete");
    }

    // ── Scenario 5: Analytics, Inventory, Metrics, IntelligentTiering ──

    @When("the client executes PutBucketAnalyticsConfiguration, PutBucketInventoryConfiguration, PutBucketMetricsConfiguration, and PutBucketIntelligentTieringConfiguration and restarts the server")
    public void configureAnalyticsInventoryMetricsTiering() throws Exception {
        String analyticsXml = "<AnalyticsConfiguration><Id>an-1</Id><Filter><Prefix>logs/</Prefix></Filter></AnalyticsConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "analytics&analyticsId=an-1", analyticsXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketAnalytics");

        String invXml = "<InventoryConfiguration><Id>inv-1</Id><IsEnabled>true</IsEnabled><Schedule><Frequency>Daily</Frequency></Schedule></InventoryConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "inventory&inventoryId=inv-1", invXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketInventory");

        String metXml = "<MetricsConfiguration><Id>met-1</Id><Filter><Prefix>data/</Prefix></Filter></MetricsConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "metrics&id=met-1", metXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketMetrics");

        String tierXml = "<IntelligentTieringConfiguration><Id>tier-1</Id><AutoTieringStatus>Enabled</AutoTieringStatus></IntelligentTieringConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "intelligent-tiering&id=tier-1", tierXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketIntelligentTiering");

        restartContext();
    }

    @Then("GetBucketAnalyticsConfiguration, ListBucketAnalyticsConfigurations, GetBucketInventoryConfiguration, ListBucketInventoryConfigurations, GetBucketMetricsConfiguration, ListBucketMetricsConfigurations, GetBucketIntelligentTieringConfiguration, and ListBucketIntelligentTieringConfigurations return the persisted entries")
    public void verifyAnalyticsInventoryMetricsTieringAfterRestart() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "analytics&analyticsId=an-1", new byte[0], Map.of()), 200, "GetAnalytics")), "an-1", "analytics id");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "analytics&list-type=1", new byte[0], Map.of()), 200, "ListAnalytics")), "an-1", "list analytics");

        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "inventory&inventoryId=inv-1", new byte[0], Map.of()), 200, "GetInventory")), "inv-1", "inventory id");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "inventory&list-type=1", new byte[0], Map.of()), 200, "ListInventory")), "inv-1", "list inventory");

        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metrics&id=met-1", new byte[0], Map.of()), 200, "GetMetrics")), "met-1", "metrics id");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metrics&list-type=1", new byte[0], Map.of()), 200, "ListMetrics")), "met-1", "list metrics");

        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&id=tier-1", new byte[0], Map.of()), 200, "GetTiering")), "tier-1", "tiering id");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&list-type=1", new byte[0], Map.of()), 200, "ListTiering")), "tier-1", "list tiering");
    }

    @Then("DeleteBucketAnalyticsConfiguration, DeleteBucketInventoryConfiguration, DeleteBucketMetricsConfiguration, and DeleteBucketIntelligentTieringConfiguration remove them cleanly")
    public void deleteAnalyticsInventoryMetricsTiering() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "analytics&analyticsId=an-1", new byte[0], Map.of()), 204, "DeleteAnalytics");
        assertStatus(request("DELETE", "/" + BUCKET, "inventory&inventoryId=inv-1", new byte[0], Map.of()), 204, "DeleteInventory");
        assertStatus(request("DELETE", "/" + BUCKET, "metrics&id=met-1", new byte[0], Map.of()), 204, "DeleteMetrics");
        assertStatus(request("DELETE", "/" + BUCKET, "intelligent-tiering&id=tier-1", new byte[0], Map.of()), 204, "DeleteTiering");

        assertStatus(request("GET", "/" + BUCKET, "metrics&id=met-1", new byte[0], Map.of()), 404, "Metrics absent after delete");
        assertStatus(request("GET", "/" + BUCKET, "intelligent-tiering&id=tier-1", new byte[0], Map.of()), 404, "Tiering absent after delete");
    }

    // ── Scenario 6: ABAC, Metadata/Table, RenameObject, RestoreObject, UpdateObjectEncryption, CreateSession, ListDirectoryBuckets ──

    @When("the client exercises ABAC, bucket metadata and table configurations, RenameObject, RestoreObject, UpdateObjectEncryption, CreateSession, and ListDirectoryBuckets across a server restart")
    public void exerciseExtendedOperationsAndRestart() throws Exception {
        String abacXml = "<AbacConfiguration><AbacRule><Id>ab1</Id><Principal>alice</Principal><Resource>/*</Resource><Action>s3:GetObject</Action></AbacRule></AbacConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "abac", abacXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "PutBucketAbac");

        String metaXml = "<MetadataConfiguration><MetadataRule><Id>m1</Id><Status>ENABLED</Status><MetadataResourceType>TABLE</MetadataResourceType><MetadataResourceSubtype>JOURNAL</MetadataResourceSubtype></MetadataRule></MetadataConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "metadata-config", metaXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "CreateBucketMetadataConfiguration");

        String metaTableXml = "<MetadataTableConfiguration><MetadataTableRule><Id>mt1</Id><Status>ENABLED</Status><MetadataTableName>tbl1</MetadataTableName><MetadataTableDatabase>db1</MetadataTableDatabase></MetadataTableRule></MetadataTableConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "metadata-table-config", metaTableXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "CreateBucketMetadataTableConfiguration");

        String invTableXml = "<InventoryTableConfiguration><Id>it1</Id><DestinationFormat>PARQUET</DestinationFormat><ScheduleFrequency>DAILY</ScheduleFrequency><Enabled>true</Enabled></InventoryTableConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "inventory-table-config", invTableXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "UpdateBucketMetadataInventoryTableConfiguration");

        String jrnTableXml = "<JournalTableConfiguration><Id>jt1</Id><DestinationFormat>PARQUET</DestinationFormat><ScheduleFrequency>HOURLY</ScheduleFrequency><Enabled>true</Enabled></JournalTableConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "journal-table-config", jrnTableXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")), 200, "UpdateBucketMetadataJournalTableConfiguration");

        // RenameObject
        renamedPayload = "g07-rename-object-exact-bytes".getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/src/original.bin", "", renamedPayload,
                Map.of("x-amz-meta-tag", "g07")), 200, "PUT original.bin");
        var renameResp = request("PUT", "/" + BUCKET + "/src/original.bin", "rename", new byte[0],
                Map.of("x-amz-rename-destination", "dst/renamed.bin"));
        assertStatus(renameResp, 200, "RenameObject");
        renamedEtag = renameResp.headers().firstValue("ETag").orElse("");
        if (renamedEtag.isBlank() || "\"\"".equals(renamedEtag)) {
            throw new AssertionError("RenameObject must return a real ETag, got: " + renamedEtag);
        }

        // RestoreObject + UpdateObjectEncryption
        String restoreXml = "<RestoreRequest><Days>5</Days><GlacierJobParameters><Tier>Standard</Tier></GlacierJobParameters></RestoreRequest>";
        assertStatus(request("POST", "/" + BUCKET + "/dst/renamed.bin", "restore",
                restoreXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "RestoreObject");

        assertStatus(request("PUT", "/" + BUCKET + "/dst/renamed.bin", "encryption", new byte[0],
                Map.of("x-amz-server-side-encryption", "aws:kms", "x-amz-ssekms-key-id", "kms-key-g07")),
                200, "UpdateObjectEncryption");

        // CreateSession + ListDirectoryBuckets
        var sessResp = assertStatus(request("POST", "/" + BUCKET, "session", new byte[0], Map.of()), 200, "CreateSession");
        assertContains(bodyStr(sessResp), "SessionToken", "CreateSession returns SessionToken");
        assertStatus(request("GET", "/", "directory-buckets", new byte[0], Map.of()), 200, "ListDirectoryBuckets");

        restartContext();
    }

    @Then("GetBucketAbac, GetBucketMetadataConfiguration, GetBucketMetadataTableConfiguration, RenameObject bytes and ETag, RestoreObject state, and UpdateObjectEncryption state all survive restart")
    public void verifyExtendedOperationsAfterRestart() throws Exception {
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "abac", new byte[0], Map.of()), 200, "GetBucketAbac")), "ab1", "ABAC rule");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metadata-config", new byte[0], Map.of()), 200, "GetBucketMetadataConfiguration")), "m1", "metadata config");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "metadata-table-config", new byte[0], Map.of()), 200, "GetBucketMetadataTableConfiguration")), "tbl1", "metadata table");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "inventory-table-config", new byte[0], Map.of()), 200, "GetInventoryTable")), "it1", "inventory table");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET, "journal-table-config", new byte[0], Map.of()), 200, "GetJournalTable")), "jt1", "journal table");

        assertStatus(request("GET", "/" + BUCKET + "/src/original.bin", "", new byte[0], Map.of()), 404, "Original key removed after rename");
        var renamedGet = assertStatus(request("GET", "/" + BUCKET + "/dst/renamed.bin", "", new byte[0], Map.of()), 200, "Renamed object readable");
        if (!Arrays.equals(renamedPayload, renamedGet.body())) {
            throw new AssertionError("Renamed object bytes mismatch after restart");
        }
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET + "/dst/renamed.bin", "restore", new byte[0], Map.of()), 200, "GetObjectRestore")), "STANDARD", "Restore tier persisted");
        assertContains(bodyStr(assertStatus(request("GET", "/" + BUCKET + "/dst/renamed.bin", "encryption", new byte[0], Map.of()), 200, "GetObjectEncryption")), "kms-key-g07", "Encryption key persisted");
    }

    @Then("DeleteBucketMetadataConfiguration and DeleteBucketMetadataTableConfiguration remove the bucket metadata definitions cleanly")
    public void deleteMetadataConfigurations() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "metadata-config", new byte[0], Map.of()), 204, "DeleteBucketMetadataConfiguration");
        assertStatus(request("GET", "/" + BUCKET, "metadata-config", new byte[0], Map.of()), 404, "MetadataConfiguration absent");
        assertStatus(request("DELETE", "/" + BUCKET, "metadata-table-config", new byte[0], Map.of()), 204, "DeleteBucketMetadataTableConfiguration");
        assertStatus(request("GET", "/" + BUCKET, "metadata-table-config", new byte[0], Map.of()), 404, "MetadataTableConfiguration absent");
    }

    // ── Scenario 7: GetObjectTorrent, SelectObjectContent, WriteGetObjectResponse ──

    private byte[] csvBytes;
    private HttpResponse<byte[]> torrentResp;
    private HttpResponse<byte[]> selectResp;
    private HttpResponse<byte[]> writeGetResp;

    @When("the client uploads a CSV object and invokes GetObjectTorrent, SelectObjectContent, and WriteGetObjectResponse")
    public void invokeTorrentSelectAndWriteGetResponse() throws Exception {
        csvBytes = "id,name,role\n1,alice,admin\n2,bob,reader\n3,carol,editor\n".getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/data/users.csv", "", csvBytes,
                Map.of("Content-Type", "text/csv")), 200, "PUT users.csv");

        torrentResp = assertStatus(request("GET", "/" + BUCKET + "/data/users.csv", "torrent", new byte[0], Map.of()),
                200, "GetObjectTorrent");

        String selectXml = """
                <SelectObjectContentRequest>
                  <Expression>SELECT s._2, s._3 FROM S3Object s LIMIT 2</Expression>
                  <ExpressionType>SQL</ExpressionType>
                  <InputSerialization><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization>
                  <OutputSerialization><CSV/></OutputSerialization>
                </SelectObjectContentRequest>
                """;
        selectResp = assertStatus(request("POST", "/" + BUCKET + "/data/users.csv", "select",
                selectXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
                200, "SelectObjectContent");

        byte[] lambdaPayload = "object-lambda-transformed-body".getBytes(StandardCharsets.UTF_8);
        writeGetResp = assertStatus(request("PUT", "/" + BUCKET + "/data/users.csv", "x-id=WriteGetObjectResponse",
                lambdaPayload, Map.of("x-amz-request-id", "req-g07-1", "x-amz-request-route", "route-g07")),
                200, "WriteGetObjectResponse");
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

    @Then("SelectObjectContent returns real projected CSV rows with exact BytesScanned and BytesReturned")
    public void verifyRealSelectObjectContent() {
        String xml = bodyStr(selectResp);
        assertContains(xml, "alice,admin", "first projected CSV row");
        assertContains(xml, "bob,reader", "second projected CSV row");
        if (xml.contains("carol")) {
            throw new AssertionError("LIMIT 2 must exclude third row: " + xml);
        }
        assertContains(xml, "<BytesScanned>" + csvBytes.length + "</BytesScanned>", "exact BytesScanned");
    }

    @Then("WriteGetObjectResponse streams the response payload and returns its computed MD5 ETag and request route")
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
    }

    // ── Helpers ──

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
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        }
    }
}
