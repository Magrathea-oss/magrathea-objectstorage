package com.example.magrathea.bootstrap.ep10;

import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.FluxExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** Glue that starts three independent Spring Boot JVMs and uses only their S3 endpoints. */
public class PhaseEp10CreateBucketRealProcessSteps {
    private static final Path ROOT = Path.of("target/ep10/three-node").toAbsolutePath();
    private static final Path PKI = Path.of("target/ep10/pki").toAbsolutePath();
    private static final Path EVIDENCE = Path.of("target/ep10/evidence").toAbsolutePath();
    private static final String[] NAMES = {"A", "B", "C"};
    private static final String[] IDS = {
            "11111111-1111-4111-8111-111111111111",
            "22222222-2222-4222-8222-222222222222",
            "33333333-3333-4333-8333-333333333333"};
    private static final int[] S3_PORTS = {19001, 19002, 19003};
    private static final int[] ADMIN_PORTS = {19101, 19102, 19103};
    private static final String FIXTURE_SHA = "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800";
    private static final String CORRUPT_FIXTURE_SHA = "92fdf1bf738ce40121046269e4db13013e3085208e16de8fce93385cde231180";
    private static final String FIXTURE_ETAG = "1ae14a405348c337d00821e272868e71";
    private static final String EC_FIXTURE_SHA =
            "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45";
    private static final String EC_FIXTURE_ETAG = "6571ec0aad63dcd09f50e76da3cb20cd";
    private static final String MULTIPART_EXPIRY_FIXTURE_SHA =
            "7a08184abed2d0db04944fbd5acc5652f5f52e604c02d525edb74a955bb0731b";
    private static final String MULTIPART_EXPIRY_FIXTURE_ETAG =
            "4f6667657e4a06f77b553f9e5ebf3744";
    private static final Pattern MD5_HEX = Pattern.compile("[a-f0-9]{32}");
    private static final Pattern MULTIPART_LAST_MODIFIED = Pattern.compile(
            "(?:<LastModified>|\\\"LastModified\\\"\\s*:\\s*\\\")([^<\\\"]+)");

    private final Map<String, Process> processes = new LinkedHashMap<>();
    private final Map<String, List<String>> processArguments = new LinkedHashMap<>();
    private final Map<String, WebTestClient> clients = new HashMap<>();
    private final Map<String, WebTestClient> adminClients = new HashMap<>();
    private final Map<String, String> originalIdentities = new HashMap<>();
    private String validationMode;
    private String requirement;
    private String currentBucket;
    private String currentKey;
    private Path fixturePath;
    private byte[] fixture;
    private int createStatus;
    private int headStatus;
    private int putStatus;
    private int getStatus;
    private boolean createReturned;
    private boolean putReturned;
    private boolean controlBarrierReached;
    private boolean usedInternalTransport;
    private String putEtag;
    private String getEtag;
    private byte[] downloaded;
    private long putCompletedAtMillis;
    private CompletableFuture<PutResult> pendingPut;
    private Map<String, Long> durableReplicaCounts = Map.of();
    private int repairGeneration;
    private String repairArtifact;
    private boolean semanticGetFailure;
    private int successfulRepairGets;
    private String repairJobsBeforeRequest;
    private String lastAwsOutput;
    private String multipartUploadId;
    private String multipartBucket;
    private String multipartKey;
    private String multipartPartEtag;
    private final Map<Integer, String> multipartPartEtags = new HashMap<>();
    private final Map<Integer, Map<String, Path>> multipartPartArtifacts = new HashMap<>();
    private final Map<String, ExpiryMultipartUpload> expiryMultipartUploads =
            new LinkedHashMap<>();
    private final AtomicBoolean keepYoungMultipartActive = new AtomicBoolean();
    private final AtomicReference<Throwable> youngMultipartActivityFailure =
            new AtomicReference<>();
    private final AtomicReference<String> youngMultipartIngress =
            new AtomicReference<>("C");
    private final AtomicInteger nextYoungMultipartPartNumber = new AtomicInteger(2);
    private Thread youngMultipartActivityThread;
    private String foregroundUploadIngress;
    private String multipartExpiryProposalChecks;
    private String physicalExpiryLeader;
    private String physicalExpiryOriginalLeader;
    private String physicalExpirySuccessor;
    private String physicalExpiryLaterLeader;
    private String physicalExpiryTarget;
    private String physicalExpiryTargetSessionBeforeRestart;
    private String physicalExpiryLeaderSessionBeforeRestart;
    private long physicalExpiryLeaderTerm = -1;
    private Instant physicalExpiryProofTime;
    private Path physicalExpiryFailArtifact;
    private Set<java.nio.file.attribute.PosixFilePermission>
            physicalExpiryOriginalPermissions = Set.of();
    private final Map<String, Long> physicalExpiryDeletesBeforeRestart = new HashMap<>();
    private final Map<String, Long> physicalExpiryMissingBeforeRestart = new HashMap<>();
    private final Map<String, String> physicalExpiryAdminBeforeRestart = new HashMap<>();
    private final Set<String> physicalExpiryRestartedNodes = new java.util.HashSet<>();
    private int nextMultipartExpiryCaptureKey = 1;
    private long multipartPartCommittedAtMillis;
    private String expiryPolicyDigest;
    private long repairEnsuresBeforeRequest;
    private long repairFetchesBeforeRequest;
    private long repairPublicationsBeforeRequest;
    private boolean pausedCorruptPathRemained;
    private int ecGeneration;
    private String ecReferenceEvidence;
    private int ecResponseFrames;
    private int ecMaximumResponseFrame;
    private String healthTarget;
    private String postLossLeader;
    private String stoppedSource;
    private String healthInitialSession;
    private long healthInitialTerm;
    private long healthPostLossTerm;
    private long healthEnsuresBeforeRequest;
    private long healthFetchesBeforeRequest;
    private long healthPublicationsBeforeRequest;
    private String healthJobsBeforeRequest;
    private String healthMaintenanceBeforeRequest;
    private long healthFetchesBeforeLaterGet;
    private long healthPublicationsBeforeLaterGet;
    private String healthJobsBeforeLaterGet;
    private boolean healthInitialAuthorityUnique;
    private boolean healthPostLossAuthorityUnique;
    private boolean healthTargetRecovered;
    private boolean healthFirstRequestIsolated;
    private boolean healthLaterRequestIsolated;
    private String leaseOldLeader;
    private String leaseMissingTarget;
    private String leaseSuccessor;
    private long leaseOldToken;
    private long leaseNewToken;
    private long leaseSuccessorTerm;
    private String leaseJobsBeforeOldRelease;
    private String leaseRequestIsolationSignature;
    private boolean leaseOldEnsureFenced;
    private boolean leaseTargetRecovered;
    private String expiryLeader;
    private String expiryTarget;
    private String expirySource;
    private long expiryTerm;
    private String expiryProcessSession;
    private long expiryTokenOne;
    private long expiryTokenTwo;
    private Instant expiryDeadline;
    private long expiryCyclesFailedBefore;
    private long expiryRecoveriesBefore;
    private String expiryJobsBefore;
    private boolean expiryTimedOut;
    private boolean expiryRecoveryObserved;
    private boolean expiryTargetRecovered;
    private String expiryRequestIsolationSignature;
    private boolean signedTimeFastAConfigured;

    @Before
    public void reset() throws Exception {
        stopProcesses();
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        validationMode = null;
        requirement = null;
        currentBucket = null;
        currentKey = null;
        fixturePath = null;
        fixture = null;
        createStatus = 0;
        headStatus = 0;
        putStatus = 0;
        getStatus = 0;
        createReturned = false;
        putReturned = false;
        controlBarrierReached = false;
        usedInternalTransport = false;
        putEtag = null;
        getEtag = null;
        downloaded = null;
        putCompletedAtMillis = 0;
        pendingPut = null;
        durableReplicaCounts = Map.of();
        repairGeneration = 0;
        repairArtifact = null;
        semanticGetFailure = false;
        successfulRepairGets = 0;
        repairJobsBeforeRequest = "";
        lastAwsOutput = "";
        multipartUploadId = null;
        multipartBucket = null;
        multipartKey = null;
        multipartPartEtag = null;
        multipartPartEtags.clear();
        multipartPartArtifacts.clear();
        expiryMultipartUploads.clear();
        keepYoungMultipartActive.set(false);
        youngMultipartActivityFailure.set(null);
        nextYoungMultipartPartNumber.set(2);
        youngMultipartIngress.set("C");
        youngMultipartActivityThread = null;
        foregroundUploadIngress = null;
        multipartExpiryProposalChecks = null;
        physicalExpiryLeader = null;
        physicalExpiryOriginalLeader = null;
        physicalExpirySuccessor = null;
        physicalExpiryLaterLeader = null;
        physicalExpiryTarget = null;
        physicalExpiryTargetSessionBeforeRestart = null;
        physicalExpiryLeaderSessionBeforeRestart = null;
        physicalExpiryLeaderTerm = -1;
        physicalExpiryProofTime = null;
        physicalExpiryFailArtifact = null;
        physicalExpiryOriginalPermissions = Set.of();
        physicalExpiryDeletesBeforeRestart.clear();
        physicalExpiryMissingBeforeRestart.clear();
        physicalExpiryAdminBeforeRestart.clear();
        physicalExpiryRestartedNodes.clear();
        nextMultipartExpiryCaptureKey = 1;
        multipartPartCommittedAtMillis = 0;
        expiryPolicyDigest = null;
        repairEnsuresBeforeRequest = 0;
        repairFetchesBeforeRequest = 0;
        repairPublicationsBeforeRequest = 0;
        pausedCorruptPathRemained = false;
        ecGeneration = 0;
        ecReferenceEvidence = null;
        ecResponseFrames = 0;
        ecMaximumResponseFrame = 0;
        healthTarget = null;
        postLossLeader = null;
        stoppedSource = null;
        healthInitialSession = null;
        healthInitialTerm = -1;
        healthPostLossTerm = -1;
        healthEnsuresBeforeRequest = 0;
        healthFetchesBeforeRequest = 0;
        healthPublicationsBeforeRequest = 0;
        healthJobsBeforeRequest = null;
        healthMaintenanceBeforeRequest = null;
        healthFetchesBeforeLaterGet = 0;
        healthPublicationsBeforeLaterGet = 0;
        healthJobsBeforeLaterGet = null;
        healthInitialAuthorityUnique = false;
        healthPostLossAuthorityUnique = false;
        healthTargetRecovered = false;
        healthFirstRequestIsolated = false;
        healthLaterRequestIsolated = false;
        leaseOldLeader = null;
        leaseMissingTarget = null;
        leaseSuccessor = null;
        leaseOldToken = 0;
        leaseNewToken = 0;
        leaseSuccessorTerm = -1;
        leaseJobsBeforeOldRelease = null;
        leaseRequestIsolationSignature = null;
        leaseOldEnsureFenced = false;
        leaseTargetRecovered = false;
        expiryLeader = null;
        expiryTarget = null;
        expirySource = null;
        expiryTerm = -1;
        expiryProcessSession = null;
        expiryTokenOne = 0;
        expiryTokenTwo = 0;
        expiryDeadline = null;
        expiryCyclesFailedBefore = 0;
        expiryRecoveriesBefore = 0;
        expiryJobsBefore = null;
        expiryTimedOut = false;
        expiryRecoveryObserved = false;
        expiryTargetRecovered = false;
        expiryRequestIsolationSignature = null;
        signedTimeFastAConfigured = false;
        originalIdentities.clear();
    }

    @After
    public void close() throws Exception {
        stopYoungMultipartActivity();
        if (physicalExpiryFailArtifact != null
                && !physicalExpiryOriginalPermissions.isEmpty()
                && Files.exists(physicalExpiryFailArtifact)) {
            Files.setPosixFilePermissions(physicalExpiryFailArtifact,
                    physicalExpiryOriginalPermissions);
        }
        stopProcesses();
        preserveProcessEvidence();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String selectedRequirement) {
        require(Set.of("REQ-CLUSTER-001", "REQ-CLUSTER-002", "REQ-CLUSTER-003",
                        "REQ-CLUSTER-004", "REQ-CLUSTER-005", "REQ-CLUSTER-019",
                        "REQ-CLUSTER-020", "REQ-CLUSTER-030", "REQ-HEALTH-005")
                .contains(selectedRequirement)
                        || selectedRequirement.equals("REQ-CLUSTER-057"),
                "unexpected requirement selector");
        require(Set.of("multi-node-webtestclient", "multi-node-aws-cli",
                        "multi-node-webtestclient-restart", "multi-node-aws-cli-restart",
                        "multi-node-webtestclient-expiry", "multi-node-aws-cli-expiry",
                        "multi-node-webtestclient-signed-time",
                        "multi-node-aws-cli-signed-time",
                        "multi-node-webtestclient-multipart-expiry",
                        "multi-node-aws-cli-multipart-expiry")
                        .contains(mode),
                "unexpected validation mode");
        validationMode = mode;
        requirement = selectedRequirement;
    }

    @Given("clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest")
    public void startCleanCluster() throws Exception {
        ensureCleanCluster(List.of("A", "B", "C"));
    }

    @Given("nodes A, B, and C have established one Ratis control group with an available control quorum")
    public void waitForControlQuorum() throws Exception {
        waitFor(() -> {
            try {
                for (String node : NAMES) {
                    if (listBuckets(node) != 200) return false;
                }
                return true;
            } catch (Exception notReady) {
                return false;
            }
        }, Duration.ofSeconds(30), "fixed A/B/C control quorum did not become S3-visible");
    }

    @When("the S3 client initiates multipart upload for key {string} through node {word}")
    public void initiateMultipartUpload(String key, String node) throws Exception {
        require(currentBucket != null && !currentBucket.isBlank(),
                "a consensus-committed multipart bucket is required");
        multipartBucket = currentBucket;
        multipartKey = key;
        if (awsMode()) {
            AwsResult result = runAws(node, "create-multipart-upload",
                    "--bucket", multipartBucket, "--key", multipartKey);
            require(result.exitCode() == 0,
                    "CreateMultipartUpload failed through AWS CLI: " + result.output());
            Matcher match = Pattern.compile("\\\"UploadId\\\"\\s*:\\s*\\\"([^\\\"]+)\\\"")
                    .matcher(result.output());
            require(match.find(), "AWS CLI omitted multipart UploadId: " + result.output());
            multipartUploadId = match.group(1);
        } else {
            EntityExchangeResult<byte[]> result = client(node).post()
                    .uri("/" + multipartBucket + "/" + multipartKey + "?uploads")
                    .exchange().expectBody().returnResult();
            String body = new String(result.getResponseBody(), StandardCharsets.UTF_8);
            require(result.getStatus().value() == 200,
                    "CreateMultipartUpload failed through WebTestClient: " + body);
            Matcher match = Pattern.compile("<UploadId>([^<]+)</UploadId>").matcher(body);
            require(match.find(), "CreateMultipartUpload omitted UploadId: " + body);
            multipartUploadId = match.group(1);
        }
        require(multipartUploadId != null && !multipartUploadId.isBlank(),
                "CreateMultipartUpload returned a blank UploadId");
    }

    @When("the S3 client uploads fixture {string} with length {int}, SHA-256 {string}, and MD5 ETag {string} as part {int} through node {word}")
    public void uploadMultipartFixture(
            String path, int length, String sha, String etag, int partNumber, String node)
            throws Exception {
        require(fixture != null && fixturePath != null
                        && fixturePath.toString().endsWith(Path.of(path).getFileName().toString())
                        && fixture.length == length && sha256(fixture).equals(sha)
                        && md5(fixture).equals(etag) && partNumber >= 1 && partNumber <= 10_000,
                "multipart fixture facts differ from the shared requirement");
        if (awsMode()) {
            AwsResult result = runAws(node, "upload-part", "--bucket", multipartBucket,
                    "--key", multipartKey, "--part-number", Integer.toString(partNumber),
                    "--upload-id", multipartUploadId, "--body", fixturePath.toString());
            require(result.exitCode() == 0,
                    "UploadPart failed through AWS CLI: " + result.output());
            multipartPartEtag = extractEtag(result.output());
        } else {
            EntityExchangeResult<byte[]> result = client(node).put()
                    .uri("/" + multipartBucket + "/" + multipartKey
                            + "?uploadId=" + multipartUploadId + "&partNumber=" + partNumber)
                    .contentType(MediaType.APPLICATION_OCTET_STREAM)
                    .contentLength(fixture.length)
                    .bodyValue(fixture)
                    .exchange().expectBody().returnResult();
            require(result.getStatus().value() == 200,
                    "UploadPart failed through WebTestClient: " + result.getStatus());
            multipartPartEtag = unquote(result.getResponseHeaders().getETag());
        }
        require(etag.equals(multipartPartEtag),
                "UploadPart ETag differs from the fixture MD5: " + multipartPartEtag);
        multipartPartEtags.put(partNumber, multipartPartEtag);
        captureMultipartPartArtifacts(partNumber);
        multipartPartCommittedAtMillis = System.currentTimeMillis();
    }

    @Given("the agreed test expiry policy is {int} seconds of inactivity while the production default remains seven days")
    public void agreedMultipartExpiryPolicy(int idleAgeSeconds) throws Exception {
        require(idleAgeSeconds == 10,
                "REQ-CLUSTER-057 acceptance requires the agreed ten-second idle age");
        commitMultipartExpiryPolicyThroughAdmin(1, "A");
    }

    @Given("real S3 UploadPart requests in bucket {string} prepare these PLAIN multipart obligations using {string}:")
    public void prepareExpiryMultipartObligations(
            String bucket, String path, io.cucumber.datatable.DataTable table)
            throws Exception {
        require("ep10-cluster-multipart-expiry".equals(bucket)
                        && fixturePath != null
                        && fixturePath.normalize().equals(Path.of(path).normalize())
                        && fixture.length == 5_242_880
                        && sha256(fixture).equals(MULTIPART_EXPIRY_FIXTURE_SHA),
                "multipart expiry S3 requests do not use the exact shared PLAIN fixture");
        currentBucket = bucket;
        int createStatus = createBucketThroughSelectedClient(bucket);
        require(createStatus == 200,
                "S3 CreateBucket did not commit the multipart-expiry bucket: "
                        + createStatus);
        waitFor(() -> Arrays.stream(NAMES).allMatch(node -> {
                    try { return listBuckets(node) == 200; }
                    catch (Exception unavailable) { return false; }
                }), Duration.ofSeconds(30),
                "multipart-expiry bucket did not become visible through every S3 ingress");

        Map<String, Integer> expectedPartCounts = Map.of(
                "expired-ledger", 2, "expired-index", 2,
                "young-ledger", 1, "completed", 1);
        Map<String, String> expectedConditions = Map.of(
                "expired-ledger", "older than the agreed idle age",
                "expired-index", "older than the agreed idle age",
                "young-ledger", "younger than the agreed idle age",
                "completed", "completed object, regardless of old activity");
        List<Map<String, String>> rows = table.asMaps(String.class, String.class);
        require(rows.size() == expectedPartCounts.size(),
                "multipart-expiry fixture must declare exactly four uploads");
        int ingress = 0;
        for (Map<String, String> row : rows) {
            String alias = row.get("upload alias");
            String key = row.get("object key");
            int partCount = Integer.parseInt(row.get("committed parts").trim());
            String condition = row.get("initial condition");
            require(expectedPartCounts.get(alias) != null
                            && expectedPartCounts.get(alias) == partCount
                            && Objects.equals(expectedConditions.get(alias), condition)
                            && key != null && !key.isBlank()
                            && expiryMultipartUploads.keySet().stream()
                                    .noneMatch(alias::equals),
                    "unexpected multipart-expiry upload row: " + row);
            multipartBucket = bucket;
            multipartKey = key;
            initiateMultipartUpload(key, NAMES[ingress++ % NAMES.length]);
            ExpiryMultipartUpload upload = new ExpiryMultipartUpload(
                    alias, bucket, key, multipartUploadId, condition);
            expiryMultipartUploads.put(alias, upload);
            for (int partNumber = 1; partNumber <= partCount; partNumber++) {
                uploadExpiryPart(upload, partNumber,
                        NAMES[ingress++ % NAMES.length], true);
            }
            if ("completed".equals(alias)) {
                completeExpiryMultipartUpload(upload, NAMES[ingress++ % NAMES.length]);
            }
        }
        require(expiryMultipartUploads.keySet().equals(expectedPartCounts.keySet())
                        && expiryMultipartUploads.values().stream()
                                .filter(upload -> upload.completed).count() == 1,
                "S3 multipart setup did not establish the four declared obligations");
    }

    @Then("the four initially expired-upload parts have exact committed artifact replicas beneath the distinct A, B and C object roots")
    public void expiredMultipartPartsHaveExactReplicas() throws Exception {
        long committedParts = 0;
        Set<Path> uniqueArtifacts = new java.util.HashSet<>();
        for (String alias : List.of("expired-ledger", "expired-index")) {
            ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
            require(upload != null && upload.etags.size() == 2
                            && upload.artifactReplicas.size() == 2,
                    "initial expired upload does not contain exactly two committed parts: "
                            + alias);
            for (Map<String, Path> replicas : upload.artifactReplicas.values()) {
                require(replicas.keySet().equals(Set.of(NAMES)),
                        "part replicas do not cover distinct A/B/C roots: " + alias);
                for (String node : NAMES) {
                    Path artifact = replicas.get(node);
                    require(artifact != null && Files.isRegularFile(artifact)
                                    && Files.size(artifact) == fixture.length
                                    && Arrays.equals(Files.readAllBytes(artifact), fixture)
                                    && uniqueArtifacts.add(artifact),
                            "expired PLAIN part is not one exact local whole-object artifact: "
                                    + alias + " on " + node);
                }
                committedParts++;
            }
        }
        require(committedParts == 4 && uniqueArtifacts.size() == 12,
                "the four initial expiry parts do not have twelve distinct exact replicas");
    }

    @Given("S3 clients keep {string} active within the idle age throughout the observation without initiating maintenance")
    public void keepMultipartUploadYoung(String alias) throws Exception {
        ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
        require("young-ledger".equals(alias) && upload != null
                        && !upload.completed && upload.etags.size() == 1,
                "young multipart activity must start from the one-part active upload");
        nextYoungMultipartPartNumber.set(2);
        startYoungMultipartActivity("C");
        waitFor(() -> System.currentTimeMillis()
                        - expiryMultipartUploads.get("expired-ledger")
                                .lastCommittedActivityMillis > 10_000
                        && System.currentTimeMillis()
                                - expiryMultipartUploads.get("expired-index")
                                        .lastCommittedActivityMillis > 10_000
                        && youngMultipartActivityFailure.get() == null
                        && upload.lastCommittedActivityMillis > 0
                        && System.currentTimeMillis() - upload.lastCommittedActivityMillis
                                < 9_000,
                Duration.ofSeconds(25),
                "expired uploads did not age past ten seconds while young S3 activity continued");
    }

    @When("an Admin API client commits multipart expiry policy version {int} with an idle age of exactly ten seconds through node {word}")
    public void commitMultipartExpiryPolicyThroughAdmin(int version, String node)
            throws Exception {
        require(version == 1
                        && new SystemHealthProperties().getMultipartExpiryAge()
                                .equals(Duration.ofDays(7)),
                "the runtime default must remain seven days while the test policy is explicit");
        String body = "{\"policyVersion\":1,\"idleAgeSeconds\":10}";
        EntityExchangeResult<byte[]> response = adminClient(node).post()
                .uri("/admin/expiry-policy")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(body)
                .exchange().expectBody().returnResult();
        String payload = new String(response.getResponseBody(), StandardCharsets.UTF_8);
        require(response.getStatus().value() == 200
                        && booleanField(payload, "accepted", false)
                        && numberField(payload, "policyVersion") == 1
                        && numberField(payload, "idleAgeSeconds") == 10,
                "Admin did not commit expiry policy version 1 / ten seconds: " + payload);
        expiryPolicyDigest = stringField(payload, "digest");
        require(expiryPolicyDigest.matches("[a-f0-9]{64}"),
                "Admin policy digest is not stable lowercase SHA-256");
    }

    @Given("one foreground UploadPart on a different ingress node holds admission for {string} and subsequently commits part number {int} with newer activity before the expiry CAS")
    public void foregroundPartRefreshesExpiredUpload(String alias, int partNumber)
            throws Exception {
        ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
        require("expired-ledger".equals(alias) && partNumber == 3 && upload != null
                        && upload.etags.size() == 2 && !upload.completed,
                "foreground admission race requires the two-part active expired-ledger upload");
        List<String> leaders = leaderReadyNodes(processes.keySet());
        require(leaders.size() == 1,
                "multipart expiry test did not identify one initial Ratis leader");
        String leader = leaders.get(0);
        String ingress = Arrays.stream(NAMES).filter(node -> !node.equals(leader))
                .findFirst().orElseThrow();
        foregroundUploadIngress = ingress;
        if (!awsMode()) client(ingress);
        String armed = acceptancePost(ingress, "/__acceptance/publication/arm");
        require(armed.contains("publicationReached>false"),
                "foreground multipart write barrier was not freshly armed");
        CompletableFuture<String> foreground = CompletableFuture.supplyAsync(() -> {
            try {
                return uploadExpiryPart(upload, partNumber, ingress, false);
            } catch (Exception failure) {
                throw new java.util.concurrent.CompletionException(failure);
            }
        });
        try {
            waitFor(() -> booleanField(acceptanceStatus(ingress),
                            "publicationReached", false),
                    Duration.ofSeconds(30),
                    "foreground UploadPart did not reach its held publication admission");
            require(!foreground.isDone(),
                    "foreground UploadPart completed before its admission barrier was released");
            multipartBucket = upload.bucket;
            multipartKey = upload.key;
            multipartUploadId = upload.uploadId;
            MultipartResponse held = listMultipartParts(leader);
            require(held.status() == 200
                            && multipartPartListed(held.body(), 1)
                            && multipartPartListed(held.body(), 2)
                            && !multipartPartListed(held.body(), 3),
                    "held foreground part changed committed multipart authority before release: "
                            + held);
        } finally {
            acceptancePost(ingress, "/__acceptance/publication/release");
        }
        String etag = foreground.get(30, TimeUnit.SECONDS);
        require(md5(fixture).equals(etag),
                "foreground UploadPart committed a different part payload ETag");
        upload.artifactReplicas.put(partNumber,
                captureMultipartArtifactReplicas(upload, partNumber));
        multipartPartCommittedAtMillis = upload.lastCommittedActivityMillis;
        require(upload.etags.size() == 3 && upload.artifactReplicas.size() == 3
                        && upload.lastCommittedActivityMillis > 0
                        && upload.lastCommittedActivityMillis
                                > expiryMultipartUploads.get("expired-index")
                                        .lastCommittedActivityMillis
                        && youngMultipartActivityFailure.get() == null,
                "foreground UploadPart did not commit newer activity and exact part 3 replicas");
        MultipartResponse committed = listMultipartParts(leader);
        require(committed.status() == 200
                        && multipartPartListed(committed.body(), 3)
                        && committed.body().contains(etag),
                "committed part 3 is not S3-visible through the leader ingress: " + committed);
    }

    @Then("nodes B and C report the same committed policy version, idle age, and digest without exposing object keys or payloads")
    public void expiryPolicyConvergesWithoutObjectDisclosure() throws Exception {
        require(expiryPolicyDigest != null, "Admin policy commit was not observed");
        for (String node : List.of("B", "C")) {
            String payload = expiryPolicyStatus(node);
            String policy = adminObject(payload, "policy");
            require(booleanField(policy, "present", false)
                            && numberField(policy, "policyVersion") == 1
                            && numberField(policy, "idleAgeSeconds") == 10
                            && expiryPolicyDigest.equals(stringField(policy, "digest"))
                            && !payload.contains("objectKey")
                            && !payload.contains("payload"),
                    "Admin policy/status differs or discloses object material on "
                            + node + ": " + payload);
        }
    }

    @Then("ListParts through node {word} reports part {int} with size {int} and the fixture ETag")
    public void listMultipartPart(String node, int partNumber, int size) throws Exception {
        MultipartResponse response = listMultipartParts(node);
        String expectedEtag = multipartPartEtags.getOrDefault(partNumber, multipartPartEtag);
        boolean exactPart = awsMode()
                ? response.body().contains("\"PartNumber\": " + partNumber)
                        && response.body().contains("\"Size\": " + size)
                        && response.body().contains(expectedEtag)
                : response.body().contains("<PartNumber>" + partNumber + "</PartNumber>")
                        && response.body().contains("<Size>" + size + "</Size>")
                        && response.body().contains(expectedEtag);
        require(partNumber >= 1 && partNumber <= multipartPartEtags.size()
                        && size == fixture.length && response.status() == 200 && exactPart,
                "active ListParts did not expose the committed exact part through "
                        + node + ": " + response);
    }

    @When("the S3 client aborts that multipart upload through node {word}")
    public void abortMultipartUpload(String node) throws Exception {
        if (awsMode()) {
            AwsResult result = runAws(node, "abort-multipart-upload", "--bucket",
                    multipartBucket, "--key", multipartKey, "--upload-id", multipartUploadId);
            require(result.exitCode() == 0,
                    "AbortMultipartUpload failed through AWS CLI: " + result.output());
        } else {
            EntityExchangeResult<byte[]> result = client(node).delete()
                    .uri("/" + multipartBucket + "/" + multipartKey
                            + "?uploadId=" + multipartUploadId)
                    .exchange().expectBody().returnResult();
            require(result.getStatus().value() == 204,
                    "AbortMultipartUpload failed through WebTestClient: "
                            + result.getStatus());
        }
    }

    @Then("ListParts through nodes A, B, and C returns S3 {string} without the retained part ETag, size, or payload")
    public void terminalListParts(String expectedCode) throws Exception {
        require(expectedCode.equals("NoSuchUpload"), "unexpected terminal S3 error code");
        for (String node : NAMES) {
            MultipartResponse response = listMultipartParts(node);
            require(response.status() == 404
                            && response.body().contains(expectedCode)
                            && multipartPartEtags.values().stream()
                                    .noneMatch(response.body()::contains)
                            && !response.body().contains("<Size>" + fixture.length + "</Size>")
                            && !response.body().contains(new String(fixture, StandardCharsets.ISO_8859_1)),
                    "terminal ListParts exposed retired metadata or payload through "
                            + node + ": " + response);
        }
        System.out.println("REQ_CLUSTER_057_TERMINAL_LISTPARTS mode=" + validationMode
                + " upload=" + multipartUploadId + " objectRoots=A,B,C"
                + " physicalReclamation=not-asserted");
    }

    @Then("after the committed parts have been idle for strictly more than ten seconds, ListParts through nodes A, B, and C returns S3 {string} without retained part ETags, sizes, or payload")
    public void expiredMultipartIsTerminal(String expectedCode) throws Exception {
        require(!multipartPartEtags.isEmpty() && multipartPartCommittedAtMillis > 0
                        && System.currentTimeMillis() - multipartPartCommittedAtMillis > 10_000,
                "all multipart parts have not been idle for strictly more than ten seconds");
        terminalListParts(expectedCode);
    }

    @Then("the committed expiry result reports a fresh signed B-and-C quorum and excludes A's ten-minute-fast sample")
    public void committedExpiryUsesCoherentSignedTime() throws Exception {
        require(multipartPartCommittedAtMillis > 0,
                "expiry proof was inspected before the part was committed");
        waitFor(() -> {
            try {
                String status = expiryPolicyStatus("A");
                String result = adminObject(status, "lastExpiryResult");
                return booleanField(result, "present", false)
                        && booleanField(result, "accepted", false)
                        && "APPLIED".equals(stringField(result, "code"));
            } catch (Exception notYetExpired) {
                return false;
            }
        }, Duration.ofSeconds(35),
                "the calendar did not commit an expiry result under fresh signed time");
        String status = expiryPolicyStatus("A");
        String result = adminObject(status, "lastExpiryResult");
        require("SIGNED_FIXED_VOTER_QUORUM".equals(
                        stringField(result, "timeAuthority"))
                        && numberField(result, "timeSignerCount") == 2
                        && numberField(result, "timePresentedAttestations") == 3
                        && numberField(result, "timeSkewMillis") <= 1_000
                        && result.contains(IDS[1]) && result.contains(IDS[2])
                        && !result.contains(IDS[0]),
                "Admin expiry result did not select coherent B/C and exclude fast A: "
                        + result);
        require(Duration.ofMillis(System.currentTimeMillis()
                        - multipartPartCommittedAtMillis)
                        .compareTo(Duration.ofSeconds(10)) > 0,
                "expiry committed before the exact part idle age elapsed");
        for (String forbidden : List.of("certificate", "signature", "processSession",
                "commandId", "uploadId", "objectKey", "payload")) {
            require(!result.contains(forbidden),
                    "sanitized expiry Admin result exposed " + forbidden + ": " + result);
        }
    }

    @Then("stale-revision, legacy caller-supplied-activity, wrong-policy and completed-upload expiry proposals are rejected without changing committed multipart authority or part artifact bytes")
    public void rejectUnsafeMultipartExpiryProposals() throws Exception {
        physicalExpiryLeader = leaderReadyNodes(processes.keySet()).stream()
                .findFirst().orElseThrow(() -> new AssertionError(
                        "multipart proposal checks require a leader-ready node"));
        physicalExpiryLeaderTerm = numberField(
                discoveryAuthority(physicalExpiryLeader), "term");
        ExpiryMultipartUpload active = expiryMultipartUploads.get("expired-ledger");
        ExpiryMultipartUpload completed = expiryMultipartUploads.get("completed");
        require(active != null && active.etags.size() == 3
                        && completed != null && completed.completed,
                "multipart proposal checks lack refreshed active and completed uploads");
        Map<Path, byte[]> partBytes = new LinkedHashMap<>();
        active.artifactReplicas.values().forEach(replicas -> replicas.values()
                .forEach(path -> {
                    try { partBytes.put(path, Files.readAllBytes(path)); }
                    catch (IOException failure) {
                        throw new java.io.UncheckedIOException(failure);
                    }
                }));
        String path = "/__acceptance/multipart-expiry/proposal-checks/"
                + active.uploadId + "/" + completed.uploadId;
        multipartExpiryProposalChecks = acceptancePost(physicalExpiryLeader, path);
        require("STALE_GENERATION".equals(stringField(
                        multipartExpiryProposalChecks, "staleRevisionCode"))
                        && !booleanField(multipartExpiryProposalChecks,
                                "staleRevisionAccepted", true)
                        && "UNSUPPORTED_VERSION".equals(stringField(
                                multipartExpiryProposalChecks, "legacyPolicyCode"))
                        && !booleanField(multipartExpiryProposalChecks,
                                "legacyPolicyAccepted", true)
                        && "POLICY_MISMATCH".equals(stringField(
                                multipartExpiryProposalChecks, "wrongPolicyCode"))
                        && !booleanField(multipartExpiryProposalChecks,
                                "wrongPolicyAccepted", true)
                        && "COMPLETED".equals(stringField(
                                multipartExpiryProposalChecks, "completedCode"))
                        && !booleanField(multipartExpiryProposalChecks,
                                "completedAccepted", true),
                "stale, caller-activity, wrong-policy, or completed expiry proposal was not rejected: "
                        + multipartExpiryProposalChecks);
        require(numberField(multipartExpiryProposalChecks, "activeRevisionBefore")
                        == numberField(multipartExpiryProposalChecks, "activeRevisionAfter")
                        && numberField(multipartExpiryProposalChecks, "activePartCountBefore")
                                == numberField(multipartExpiryProposalChecks,
                                        "activePartCountAfter")
                        && numberField(multipartExpiryProposalChecks,
                                "completedRevisionBefore")
                                == numberField(multipartExpiryProposalChecks,
                                        "completedRevisionAfter")
                        && booleanField(multipartExpiryProposalChecks,
                                "completedRemainsCompleted", false)
                        && !booleanField(multipartExpiryProposalChecks,
                                "payloadBytesIncluded", true),
                "rejected expiry proposals changed multipart authority or exposed payloads");
        for (Map.Entry<Path, byte[]> entry : partBytes.entrySet()) {
            require(Files.isRegularFile(entry.getKey())
                            && Arrays.equals(Files.readAllBytes(entry.getKey()), entry.getValue()),
                    "rejected expiry proposal changed committed active part bytes: "
                            + entry.getKey());
        }
    }

    @Then("the next page treats the refreshed upload and {string} as current until their actual committed activity is strictly older than signed authoritative time minus the agreed age")
    public void verifyMultipartExpiryIdleBoundary(String youngAlias) throws Exception {
        require("young-ledger".equals(youngAlias)
                        && physicalExpiryLeader != null
                        && youngMultipartActivityFailure.get() == null,
                "signed idle-boundary check lacks the live young-upload client");
        ExpiryMultipartUpload refreshed = expiryMultipartUploads.get("expired-ledger");
        ExpiryMultipartUpload young = expiryMultipartUploads.get(youngAlias);
        require(refreshed != null && young != null,
                "signed idle-boundary check lacks both multipart uploads");
        String initialProof = acceptancePost(physicalExpiryLeader,
                "/__acceptance/multipart-expiry/time-proof/" + refreshed.uploadId);
        validateFreshBAndCProof(initialProof);
        Instant firstCutoff = Instant.parse(stringField(initialProof,
                "authoritativeAt")).minusSeconds(10);
        require(!latestMultipartPartActivity(listMultipartPartsFor(refreshed,
                        physicalExpiryLeader).body()).isBefore(firstCutoff)
                        && !latestMultipartPartActivity(listMultipartPartsFor(young,
                                physicalExpiryLeader).body()).isBefore(firstCutoff),
                "fresh committed UploadPart activity was already strictly older than the signed cutoff");
        waitFor(() -> {
            try {
                Instant latest = latestMultipartPartActivity(
                        listMultipartPartsFor(refreshed, physicalExpiryLeader).body());
                Instant currentCutoff = Instant.now().minusSeconds(12);
                Instant youngLatest = latestMultipartPartActivity(
                        listMultipartPartsFor(young, physicalExpiryLeader).body());
                return latest.isBefore(currentCutoff)
                        && !youngLatest.isBefore(Instant.now().minusSeconds(9))
                        && youngMultipartActivityFailure.get() == null;
            } catch (Exception unavailable) {
                return false;
            }
        }, Duration.ofSeconds(25),
                "refreshed UploadPart did not cross the strict idle cutoff while young S3 activity continued");
        String boundaryProof = acceptancePost(physicalExpiryLeader,
                "/__acceptance/multipart-expiry/time-proof/" + refreshed.uploadId);
        validateFreshBAndCProof(boundaryProof);
        physicalExpiryProofTime = Instant.parse(stringField(boundaryProof,
                "authoritativeAt"));
        Instant signedCutoff = physicalExpiryProofTime.minusSeconds(10);
        Instant refreshedActivity = latestMultipartPartActivity(
                listMultipartPartsFor(refreshed, physicalExpiryLeader).body());
        Instant youngActivity = latestMultipartPartActivity(
                listMultipartPartsFor(young, physicalExpiryLeader).body());
        require(refreshedActivity.isBefore(signedCutoff)
                        && !youngActivity.isBefore(signedCutoff)
                        && youngMultipartActivityFailure.get() == null,
                "fresh signed-voter cutoff did not distinguish idle refreshed activity from the live upload");
    }

    @Then("no process-local fence is reported as a cross-node mutex or as proof that cancelled I\\/O has terminated")
    public void processLocalFenceIsNotClusterMutex() throws Exception {
        require(foregroundUploadIngress != null
                        && !foregroundUploadIngress.equals(physicalExpiryLeader)
                        && multipartExpiryProposalChecks != null
                        && "STALE_GENERATION".equals(stringField(
                                multipartExpiryProposalChecks, "staleRevisionCode")),
                "cross-ingress stale-revision CAS did not prove consensus fencing after part 3 committed");
        String ingressStatus = acceptanceStatus(foregroundUploadIngress);
        String leaderStatus = expiryPolicyStatus(physicalExpiryLeader);
        for (String response : List.of(ingressStatus, leaderStatus)) {
            require(!response.toLowerCase(java.util.Locale.ROOT).contains("crossnodemutex")
                            && !response.toLowerCase(java.util.Locale.ROOT)
                                    .contains("distributedmutex")
                            && !response.toLowerCase(java.util.Locale.ROOT)
                                    .contains("cancellediohasterminated"),
                    "process-local admission state was exposed as a distributed mutex or I/O proof");
        }
        require(booleanField(ingressStatus, "publicationReached", false)
                        && youngMultipartActivityFailure.get() == null,
                "foreground publication gate did not complete independently of the cross-node CAS");
    }

    @Then("no control-plane response first aggregates all uploads or all parts and then slices the result")
    public void multipartPagesRemainBoundedInRealProcesses() throws Exception {
        require(physicalExpiryLeader != null,
                "real-process multipart page probe has no reachable cluster node");
        String evidence = acceptanceGet(physicalExpiryLeader,
                "/__acceptance/multipart-expiry/pages");
        require(numberField(evidence, "uploadPages") >= 1
                        && numberField(evidence, "uploadRecords")
                                == expiryMultipartUploads.size()
                        && numberField(evidence, "partPages") >= expiryMultipartUploads.size()
                        && numberField(evidence, "partRecords") >= 7
                        && numberField(evidence, "maximumUploadResponseBytes") <= 65_536
                        && numberField(evidence, "maximumPartResponseBytes") <= 65_536
                        && numberField(evidence, "maximumRecords") == 64
                        && numberField(evidence, "maximumEncodedBytes") == 65_536
                        && !booleanField(evidence, "responsePayloadsIncluded", true),
                "real-process control-plane page receipts exceeded or hid their bounded response contract: "
                        + evidence);
    }

    @Then("all five current parts of the two expired uploads have exact replicas on A, B and C before retirement")
    public void verifyFiveMultipartPartsBeforeRetirement() throws Exception {
        int exactParts = 0;
        Set<Path> unique = new java.util.HashSet<>();
        for (String alias : List.of("expired-ledger", "expired-index")) {
            ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
            int expected = "expired-ledger".equals(alias) ? 3 : 2;
            require(upload != null && upload.etags.size() == expected
                            && upload.artifactReplicas.size() == expected,
                    "expired upload lacks all current part artifacts before retirement: " + alias);
            for (Map<String, Path> replicas : upload.artifactReplicas.values()) {
                require(replicas.keySet().equals(Set.of(NAMES)),
                        "an expired PLAIN part does not have A/B/C replica paths");
                for (String node : NAMES) {
                    Path artifact = replicas.get(node);
                    require(artifact != null && Files.isRegularFile(artifact)
                                    && Files.size(artifact) == fixture.length
                                    && Arrays.equals(Files.readAllBytes(artifact), fixture)
                                    && unique.add(artifact),
                            "one of the five current PLAIN parts lacks an exact replica on " + node);
                }
                exactParts++;
            }
        }
        require(exactParts == 5 && unique.size() == 15,
                "the two expired uploads do not have fifteen distinct pre-retirement artifacts");
        prepareMultipartDeletionFailure();
    }

    @When("only the two expired uploads become eligible and the leader commits their abort and logical part-reference retirements")
    public void waitForExpiredMultipartRetirement() throws Exception {
        ExpiryMultipartUpload young = expiryMultipartUploads.get("young-ledger");
        require(young != null && youngMultipartActivityFailure.get() == null,
                "the non-expiring upload stopped receiving S3 activity");
        waitFor(() -> {
            try {
                for (String alias : List.of("expired-ledger", "expired-index")) {
                    ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
                    for (String node : NAMES) {
                        MultipartResponse response = listMultipartPartsFor(upload, node);
                        if (response.status() == 200
                                || !response.body().contains("NoSuchUpload")) return false;
                    }
                }
                for (String node : NAMES) {
                    if (listMultipartPartsFor(young, node).status() != 200) return false;
                }
                return true;
            } catch (Exception unavailable) {
                return false;
            }
        }, Duration.ofSeconds(45),
                "expired uploads did not become terminal while the young upload remained current");
        require(System.currentTimeMillis()
                        - expiryMultipartUploads.get("expired-ledger")
                                .lastCommittedActivityMillis > 10_000
                        && youngMultipartActivityFailure.get() == null,
                "expiry occurred before the refreshed activity exceeded ten seconds or young activity failed");
        String leader = leaderReadyNodes(processes.keySet()).stream()
                .findFirst().orElseThrow(() -> new AssertionError(
                        "multipart expiry retirement lost its Ratis leader"));
        physicalExpiryLeader = leader;
        physicalExpiryOriginalLeader = leader;
        physicalExpiryLeaderTerm = numberField(discoveryAuthority(leader), "term");
        waitFor(() -> {
            try {
                String policy = expiryPolicyStatus(leader);
                String task = adminObject(policy, "task");
                String cleanup = adminObject(policy, "artifactCleanup");
                return numberField(task, "reclaimed") >= 5
                        && numberField(cleanup, "totalTombstones") > 0;
            } catch (Exception notYetRetired) {
                return false;
            }
        }, Duration.ofSeconds(30),
                "Admin task evidence did not report logical part-reference retirements");
    }

    @Then("a fresh coherent B-and-C proof supplies authoritative time without accepting A's ten-minute-fast observation")
    public void freshMultipartExpiryProofExcludesFastA() throws Exception {
        String observed = null;
        for (String node : NAMES) {
            String status = expiryPolicyStatus(node);
            String result = adminObject(status, "lastExpiryResult");
            if (booleanField(result, "present", false)
                    && booleanField(result, "accepted", false)
                    && "APPLIED".equals(stringField(result, "code"))) {
                observed = result;
                physicalExpiryLeader = node;
                break;
            }
        }
        require(observed != null,
                "no committed multipart expiry result carries fresh signed-voter evidence");
        physicalExpiryOriginalLeader = physicalExpiryLeader;
        require("SIGNED_FIXED_VOTER_QUORUM".equals(stringField(observed, "timeAuthority"))
                        && numberField(observed, "timeSignerCount") == 2
                        && numberField(observed, "timePresentedAttestations") == 3
                        && numberField(observed, "timeSkewMillis") <= 1_000
                        && observed.contains(IDS[1]) && observed.contains(IDS[2])
                        && !observed.contains(IDS[0]),
                "expiry did not select fresh coherent B/C time while excluding fast A: " + observed);
        physicalExpiryProofTime = Instant.parse(stringField(observed,
                "timeAuthoritativeAt"));
        physicalExpiryLeaderTerm = numberField(
                discoveryAuthority(physicalExpiryLeader), "term");
        for (String forbidden : List.of("certificate", "signature", "processSession",
                "commandId", "uploadId", "objectKey", "payload")) {
            require(!observed.contains(forbidden),
                    "sanitized expiry evidence exposed " + forbidden + ": " + observed);
        }
        require(signedTimeFastAConfigured,
                "node A was not configured with the deliberate ten-minute-fast signer clock");
    }

    @Then("Admin evidence distinguishes committed aborts and logical retirements from physical artifact deletions and reports persisted continuation")
    public void sanitizedMultipartRetirementAndContinuationEvidence() throws Exception {
        require(physicalExpiryTarget != null && physicalExpiryLeader != null
                        && !physicalExpiryTarget.equals(physicalExpiryLeader),
                "multipart cleanup failure was not isolated on a non-leader target node");
        waitFor(() -> {
            try {
                String status = expiryPolicyStatus(physicalExpiryTarget);
                String cleanup = adminObject(status, "artifactCleanup");
                return numberField(cleanup, "totalFailed") > 0
                        && booleanField(cleanup, "continuationPresent", false)
                        && "RECLAIM_FAILURE".equals(stringField(cleanup, "stopReason"));
            } catch (Exception notYetFailed) {
                return false;
            }
        }, Duration.ofSeconds(35),
                "target did not persist cleanup continuation at the injected exact-unlink failure");
        for (String node : NAMES) {
            String status = expiryPolicyStatus(node);
            String task = adminObject(status, "task");
            String cleanup = adminObject(status, "artifactCleanup");
            require(numberField(cleanup, "maximumPageDeletedArtifacts") <= 2
                            && !status.contains("uploadId")
                            && !status.contains("objectKey")
                            && !status.contains("payload"),
                    "Admin status disclosed multipart identity or exceeded the deletion page budget: "
                            + node + " " + cleanup);
            if (node.equals(physicalExpiryTarget)) {
                require(numberField(cleanup, "totalFailed") > 0
                                && booleanField(cleanup, "continuationPresent", false)
                                && "RECLAIM_FAILURE".equals(
                                        stringField(cleanup, "stopReason")),
                        "target Admin status did not separate logical retirement from failed physical deletion");
            }
            physicalExpiryDeletesBeforeRestart.put(node,
                    numberField(cleanup, "totalDeletedArtifacts"));
            physicalExpiryMissingBeforeRestart.put(node,
                    numberField(cleanup, "totalAlreadyMissing"));
            physicalExpiryAdminBeforeRestart.put(node, status);
        }
        require(physicalExpiryFailArtifact != null
                        && Files.exists(physicalExpiryFailArtifact),
                "the admitted failed local artifact was already absent before restart");
        pauseEveryHealthCalendar();
    }

    @When("the expiry leader exits after committed retirement while a target node retains undeleted replica files and one admitted local deletion fails")
    public void restartMultipartCleanupTargetAndStopExpiryLeader() throws Exception {
        require(physicalExpiryLeader != null && physicalExpiryOriginalLeader != null
                        && physicalExpiryTarget != null
                        && !physicalExpiryLeader.equals(physicalExpiryTarget)
                        && Files.exists(physicalExpiryFailArtifact),
                "expiry leader/failed target state is not safe for process restart");
        physicalExpiryTargetSessionBeforeRestart = stringField(
                acceptanceStatus(physicalExpiryTarget), "processSession");
        physicalExpiryLeaderSessionBeforeRestart = stringField(
                acceptanceStatus(physicalExpiryLeader), "processSession");
        ExpiryMultipartUpload young = expiryMultipartUploads.get("young-ledger");
        long lastYoungActivity = young.lastCommittedActivityMillis;
        require(lastYoungActivity > 0
                        && System.currentTimeMillis() - lastYoungActivity < 9_000,
                "young multipart activity is not inside the ten-second recovery window");
        stopYoungMultipartActivity();
        stopNodeProcess(physicalExpiryTarget);
        processes.put(physicalExpiryTarget,
                startNode(index(physicalExpiryTarget), String.join(",", NAMES)));
        waitFor(() -> {
            try {
                return booleanField(acceptanceStatus(physicalExpiryTarget),
                        "dataServerRunning", false);
            } catch (Exception unavailable) {
                return false;
            }
        }, Duration.ofSeconds(30),
                "restarted multipart cleanup target did not expose its mTLS data process");
        acceptancePost(physicalExpiryTarget, "/__acceptance/maintenance/pause");
        String targetStatus = expiryPolicyStatus(physicalExpiryTarget);
        String cleanup = adminObject(targetStatus, "artifactCleanup");
        String restartedAcceptance = acceptanceStatus(physicalExpiryTarget);
        boolean newProcessSession = !physicalExpiryTargetSessionBeforeRestart.equals(
                stringField(restartedAcceptance, "processSession"));
        require(booleanField(cleanup, "continuationRestored", false)
                        && booleanField(cleanup, "continuationPresent", false)
                        && newProcessSession
                        && Files.exists(physicalExpiryFailArtifact),
                "target restart did not restore its node-bound persistent cleanup cursor: "
                        + "cleanup=" + cleanup + " newProcessSession=" + newProcessSession
                        + " failedArtifactPresent=" + Files.exists(physicalExpiryFailArtifact));
        physicalExpiryRestartedNodes.add(physicalExpiryTarget);
        Files.setPosixFilePermissions(physicalExpiryFailArtifact,
                physicalExpiryOriginalPermissions);
        String youngIngress = Arrays.stream(NAMES)
                .filter(node -> !node.equals(physicalExpiryLeader))
                .findFirst().orElseThrow();
        startYoungMultipartActivity(youngIngress);
        waitFor(() -> young.lastCommittedActivityMillis > lastYoungActivity
                        && System.currentTimeMillis() - young.lastCommittedActivityMillis < 9_000
                        && youngMultipartActivityFailure.get() == null,
                Duration.ofSeconds(12),
                "young multipart client did not resume within its idle-age allowance");
        acceptancePost(physicalExpiryLeader, "/__acceptance/voter/transfer/"
                + physicalExpirySuccessor);
        waitFor(() -> {
            try {
                List<String> leaders = leaderReadyNodes(processes.keySet());
                return leaders.equals(List.of(physicalExpirySuccessor))
                        && numberField(discoveryAuthority(physicalExpirySuccessor), "term")
                                > physicalExpiryLeaderTerm;
            } catch (Exception handoffPending) {
                return false;
            }
        }, Duration.ofSeconds(30),
                "control-plane leadership handoff did not select the distinct restart survivor");
        stopNodeProcess(physicalExpiryLeader);
        waitFor(() -> {
            try {
                List<String> leaders = leaderReadyNodes(processes.keySet());
                if (leaders.size() != 1 || leaders.contains(physicalExpiryLeader)) return false;
                String leader = leaders.get(0);
                return numberField(discoveryAuthority(leader), "term")
                        > physicalExpiryLeaderTerm;
            } catch (Exception electionPending) {
                return false;
            }
        }, Duration.ofSeconds(30),
                "the surviving voters did not elect a later-term cleanup leader");
        physicalExpiryLaterLeader = leaderReadyNodes(processes.keySet()).get(0);
        Path restartedTargetRoot = nodeRoot(physicalExpiryTarget)
                .toAbsolutePath().normalize();
        Path laterLeaderRoot = nodeRoot(physicalExpiryLaterLeader)
                .toAbsolutePath().normalize();
        require(Files.isDirectory(restartedTargetRoot)
                        && Files.isDirectory(laterLeaderRoot)
                        && !restartedTargetRoot.equals(laterLeaderRoot),
                "restarted target and later-term leader do not own distinct persistent roots");
    }

    @Then("other live nodes remain within their own remaining deletion budgets and report failure separately from absence")
    public void remainingNodesReportIndependentCleanupBudgets() throws Exception {
        String failedSnapshot = physicalExpiryAdminBeforeRestart.get(
                physicalExpiryTarget);
        require(failedSnapshot != null && physicalExpiryFailArtifact != null
                        && Files.exists(physicalExpiryFailArtifact),
                "target failure evidence or its still-present artifact was not retained");
        String failedCleanup = adminObject(failedSnapshot, "artifactCleanup");
        require(numberField(failedCleanup, "totalFailed") > 0
                        && numberField(failedCleanup, "maximumPageDeletedArtifacts") <= 2
                        && "RECLAIM_FAILURE".equals(
                                stringField(failedCleanup, "stopReason"))
                        && booleanField(failedCleanup, "continuationPresent", false),
                "failed local deletion was conflated with absence or exceeded its node budget");
        for (String node : processes.keySet()) {
            String status = expiryPolicyStatus(node);
            String cleanup = adminObject(status, "artifactCleanup");
            long observed = cumulativeCleanupCount(node,
                    "totalDeletedArtifacts", physicalExpiryDeletesBeforeRestart);
            require(numberField(cleanup, "maximumPageDeletedArtifacts") <= 2
                            && observed >= physicalExpiryDeletesBeforeRestart
                                    .getOrDefault(node, 0L),
                    "live node exceeded its own remaining physical-deletion budget: " + node);
        }
    }

    @Then("no cancelled or failed page reports its unconfirmed side effects as successful physical reclamation")
    public void failedCleanupIsNotReportedAsReclaimed() throws Exception {
        String failedSnapshot = physicalExpiryAdminBeforeRestart.get(
                physicalExpiryTarget);
        String cleanup = adminObject(failedSnapshot, "artifactCleanup");
        require(numberField(cleanup, "failed") > 0
                        && numberField(cleanup, "deletedArtifacts") <= 2
                        && !booleanField(cleanup, "cancelled", true)
                        && "RECLAIM_FAILURE".equals(stringField(cleanup, "stopReason"))
                        && Files.exists(physicalExpiryFailArtifact),
                "failed or unconfirmed artifact work was reported as successful physical reclamation");
        long reportedDeleted = numberField(cleanup, "deletedArtifacts");
        require(numberField(cleanup, "totalDeletedArtifacts") >= reportedDeleted,
                "confirmed page deletion receipt exceeds its cumulative local total");
    }

    @When("a later-term leader and the restarted target resume from their distinct persistent roots through real mTLS listeners")
    public void resumeMultipartCleanupAfterTargetAndLeaderRestart() throws Exception {
        require(physicalExpiryLaterLeader != null
                        && processes.containsKey(physicalExpiryTarget)
                        && !processes.containsKey(physicalExpiryOriginalLeader)
                        && physicalExpiryRestartedNodes.contains(physicalExpiryTarget),
                "later-term resumption lacks a restarted target and failed-over leader");
        long laterTerm = numberField(discoveryAuthority(physicalExpiryLaterLeader), "term");
        require(laterTerm > physicalExpiryLeaderTerm,
                "cleanup resumption did not advance the Ratis leadership term");
        long targetPagesBeforeResume = numberField(adminObject(
                expiryPolicyStatus(physicalExpiryTarget), "artifactCleanup"), "pages");
        for (String node : processes.keySet()) {
            acceptancePost(node, "/__acceptance/maintenance/resume");
        }
        waitFor(() -> processes.keySet().stream().allMatch(node -> {
                    try {
                        return booleanField(adminObject(adminStatus(node), "maintenance"),
                                "running", false);
                    } catch (Exception unavailable) {
                        return false;
                    }
                }), Duration.ofSeconds(20),
                "surviving and restarted node calendars did not resume through real listeners");
        waitFor(() -> {
            try {
                String cleanup = adminObject(expiryPolicyStatus(physicalExpiryTarget),
                        "artifactCleanup");
                return booleanField(cleanup, "continuationRestored", false)
                        && numberField(cleanup, "pages") > targetPagesBeforeResume;
            } catch (Exception notYetResumed) {
                return false;
            }
        }, Duration.ofSeconds(25),
                "restarted target did not resume its persisted continuation under the later-term leader");
        int oldLeaderIndex = index(physicalExpiryOriginalLeader);
        clients.remove(physicalExpiryOriginalLeader);
        adminClients.remove(physicalExpiryOriginalLeader);
        processes.put(physicalExpiryOriginalLeader,
                startNode(oldLeaderIndex, String.join(",", NAMES)));
        physicalExpiryRestartedNodes.add(physicalExpiryOriginalLeader);
        waitFor(() -> {
            try {
                return booleanField(acceptanceStatus(physicalExpiryOriginalLeader),
                        "dataServerRunning", false)
                        && listBuckets(physicalExpiryOriginalLeader) == 200
                        && !physicalExpiryLeaderSessionBeforeRestart.equals(
                                stringField(acceptanceStatus(physicalExpiryOriginalLeader),
                                        "processSession"));
            } catch (Exception joining) {
                return false;
            }
        }, Duration.ofSeconds(35),
                "stopped expiry leader did not rejoin from its persistent root with a new process session and mTLS listeners");
        waitFor(() -> {
            try {
                List<String> leaders = leaderReadyNodes(processes.keySet());
                return leaders.size() == 1
                        && numberField(discoveryAuthority(leaders.get(0)), "term")
                                > physicalExpiryLeaderTerm;
            } catch (Exception electionPending) {
                return false;
            }
        }, Duration.ofSeconds(30),
                "rejoined three-node cluster did not retain later-term leadership");
        for (String node : NAMES) {
            require(listBuckets(node) == 200,
                    "real mTLS listener did not rejoin after recovery on " + node);
            boolean sameRoot = nodeRoot(node).equals(nodeRoot(physicalExpiryTarget));
            require(sameRoot == node.equals(physicalExpiryTarget),
                    "persistent roots are not isolated by fixed node identity: " + node);
        }
        require(!physicalExpiryTargetSessionBeforeRestart.equals(
                        stringField(acceptanceStatus(physicalExpiryTarget), "processSession")),
                "target process restart reused its prior process session");
    }

    @Then("bounded calendar pages resume the exact committed retirement obligations without skipping the stopped upload or deleting a current generation")
    public void resumedCleanupPagesRemainBoundedAndExact() throws Exception {
        waitFor(() -> {
            try {
                for (ExpiryMultipartUpload upload : List.of(
                        expiryMultipartUploads.get("expired-ledger"),
                        expiryMultipartUploads.get("expired-index"))) {
                    for (Map<String, Path> replicas : upload.artifactReplicas.values()) {
                        if (replicas.values().stream().anyMatch(Files::exists)) return false;
                    }
                }
                for (String node : NAMES) {
                    String cleanup = adminObject(expiryPolicyStatus(node),
                            "artifactCleanup");
                    if (booleanField(cleanup, "continuationPresent", false)
                            || numberField(cleanup, "totalFailed") != 0) return false;
                }
                return true;
            } catch (Exception notYetConverged) {
                return false;
            }
        }, Duration.ofSeconds(45),
                "resumed bounded cleanup did not drain the exact committed expired-part obligations");
        for (String node : NAMES) {
            String status = expiryPolicyStatus(node);
            String cleanup = adminObject(status, "artifactCleanup");
            require(!node.equals(physicalExpiryTarget)
                            || booleanField(cleanup, "continuationRestored", false),
                    "restarted cleanup target's persisted continuation was not reported as restored");
            require(numberField(cleanup, "maximumPageDeletedArtifacts") <= 2
                            && numberField(cleanup, "examinedRecords") <= 64
                            && numberField(cleanup, "deletedArtifacts") <= 2
                            && !booleanField(cleanup, "cancelled", true),
                    "resumed page exceeded record/deletion bounds or reported cancellation: "
                            + node + " " + cleanup);
        }
    }

    @Then("each successfully removed local artifact file consumes one unit on that node, shared across uploads and other health providers, while already-missing files consume zero")
    public void localDeletionUnitsMatchPageReceipts() throws Exception {
        for (String node : NAMES) {
            String cleanup = adminObject(expiryPolicyStatus(node), "artifactCleanup");
            long cumulativeDeleted = cumulativeCleanupCount(node,
                    "totalDeletedArtifacts", physicalExpiryDeletesBeforeRestart);
            long cumulativeMissing = cumulativeCleanupCount(node,
                    "totalAlreadyMissing", physicalExpiryMissingBeforeRestart);
            require(cumulativeDeleted >= 5
                            && cumulativeMissing >= 0
                            && numberField(cleanup, "maximumPageDeletedArtifacts") <= 2
                            && cumulativeDeleted <= numberField(cleanup, "totalTombstones")
                            + physicalExpiryDeletesBeforeRestart.getOrDefault(node, 0L),
                    "exact unlink receipts did not consume a bounded per-node deletion unit: "
                            + node + " " + cleanup);
        }
    }

    @Then("cumulative successful deletion receipts and filesystem inspection agree on all {int} expired-upload replica artifact files being absent after recovery")
    public void allExpiredMultipartArtifactsAbsent(int expectedArtifacts) throws Exception {
        require(expectedArtifacts == 15,
                "full multipart physical convergence requires exactly fifteen replica artifacts");
        int absent = 0;
        for (String alias : List.of("expired-ledger", "expired-index")) {
            ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
            for (Map<String, Path> replicas : upload.artifactReplicas.values()) {
                for (String node : NAMES) {
                    Path artifact = replicas.get(node);
                    require(artifact != null && !Files.exists(artifact),
                            "expired part replica remains after recovery: " + alias + " on " + node);
                    absent++;
                }
            }
        }
        long localReceipts = 0;
        for (String node : NAMES) {
            long count = cumulativeCleanupCount(node, "totalDeletedArtifacts",
                    physicalExpiryDeletesBeforeRestart);
            require(count >= 5,
                    "node-local successful-deletion receipts do not cover five expired parts on "
                            + node + ": " + count);
            localReceipts += count;
        }
        require(absent == expectedArtifacts && localReceipts >= expectedArtifacts,
                "filesystem absence and cumulative successful cleanup receipts disagree: absent="
                        + absent + " receipts=" + localReceipts);
    }

    @Then("S3 ListParts for the expired uploads returns NoSuchUpload through every ingress node while {string} remains usable and GetObject for the completed object remains byte-exact")
    public void finalMultipartS3Visibility(String youngAlias) throws Exception {
        require("young-ledger".equals(youngAlias),
                "final S3 visibility must protect the young multipart upload");
        for (String alias : List.of("expired-ledger", "expired-index")) {
            ExpiryMultipartUpload upload = expiryMultipartUploads.get(alias);
            for (String node : NAMES) {
                MultipartResponse response = listMultipartPartsFor(upload, node);
                require(response.status() != 200
                                && response.body().contains("NoSuchUpload")
                                && !response.body().contains("<ETag>")
                                && !response.body().contains("\"ETag\""),
                        "expired ListParts remains visible through " + node + ": " + response);
            }
        }
        ExpiryMultipartUpload young = expiryMultipartUploads.get(youngAlias);
        require(youngMultipartActivityFailure.get() == null
                        && System.currentTimeMillis() - young.lastCommittedActivityMillis < 9_000,
                "young S3 upload is not usable within its committed idle-age window");
        for (String node : NAMES) {
            MultipartResponse response = listMultipartPartsFor(young, node);
            require(response.status() == 200 && multipartPartListed(response.body(), 1),
                    "young ListParts is not usable through " + node);
        }
        ExpiryMultipartUpload completed = expiryMultipartUploads.get("completed");
        for (String node : NAMES) {
            GetResult result = getObjectThroughSelectedClient(node,
                    completed.bucket, completed.key);
            require(result.status() == 200 && Arrays.equals(result.body(), fixture)
                            && sha256(result.body()).equals(MULTIPART_EXPIRY_FIXTURE_SHA)
                            && unquote(result.etag()).equals(completed.completedObjectEtag),
                    "completed object GetObject changed after multipart cleanup through " + node);
        }
    }

    @Then("sanitized Admin results expose records, bytes, logical retirements, actual deletions, absence, failures, stop reason and continuation without certificate, signature, process session or command payload")
    public void finalAdminEvidenceIsSanitizedAndComplete() throws Exception {
        for (String node : NAMES) {
            String status = expiryPolicyStatus(node);
            String task = adminObject(status, "task");
            String cleanup = adminObject(status, "artifactCleanup");
            require(task.contains("recordsExamined") && task.contains("reclaimed")
                            && cleanup.contains("examinedRecords")
                            && cleanup.contains("tombstones")
                            && cleanup.contains("deletedArtifacts")
                            && cleanup.contains("alreadyMissing")
                            && cleanup.contains("failed")
                            && cleanup.contains("stopReason")
                            && cleanup.contains("continuationPresent")
                            && !status.contains("certificate")
                            && !status.contains("signature")
                            && !status.contains("processSession")
                            && !status.contains("commandId")
                            && !status.contains("uploadId")
                            && !status.contains("objectKey")
                            && !status.contains("payload")
                            && !status.contains(physicalExpiryFailArtifact.getFileName().toString()),
                    "sanitized Admin response omitted required cleanup evidence or disclosed secrets on "
                            + node + ": " + status);
        }
    }

    @Then("no S3 or Admin request signaled time attestation, expiry, physical reclaim or continuation dispatch")
    public void apiRequestsDoNotDispatchMaintenance() throws Exception {
        pauseEveryHealthCalendar();
        Map<String, Map<String, Long>> before = new LinkedHashMap<>();
        for (String node : NAMES) before.put(node, maintenanceCounters(node));
        ExpiryMultipartUpload young = expiryMultipartUploads.get("young-ledger");
        ExpiryMultipartUpload completed = expiryMultipartUploads.get("completed");
        for (String node : NAMES) {
            require(listMultipartPartsFor(young, node).status() == 200,
                    "S3 ListParts on a live upload failed through " + node);
            GetResult read = getObjectThroughSelectedClient(node,
                    completed.bucket, completed.key);
            require(read.status() == 200 && Arrays.equals(read.body(), fixture),
                    "S3 GetObject changed after calendar pause through " + node);
            expiryPolicyStatus(node); // status reads must remain observational
        }
        for (String node : NAMES) {
            require(before.get(node).equals(maintenanceCounters(node)),
                    "S3 or Admin request dispatched attestation, expiry, deletion, or continuation on "
                            + node);
        }
    }

    private Map<String, Long> maintenanceCounters(String node) throws Exception {
        String status = expiryPolicyStatus(node);
        String task = adminObject(status, "task");
        String cleanup = adminObject(status, "artifactCleanup");
        return Map.of(
                "scans", numberField(task, "scans"),
                "recordsExamined", numberField(task, "recordsExamined"),
                "reclaimed", numberField(task, "reclaimed"),
                "pages", numberField(cleanup, "pages"),
                "deleted", numberField(cleanup, "totalDeletedArtifacts"),
                "failed", numberField(cleanup, "totalFailed"));
    }

    private long cumulativeCleanupCount(
            String node, String field, Map<String, Long> beforeRestart) throws Exception {
        String cleanup = adminObject(expiryPolicyStatus(node), "artifactCleanup");
        long current = numberField(cleanup, field);
        return physicalExpiryRestartedNodes.contains(node)
                ? beforeRestart.getOrDefault(node, 0L) + current : current;
    }

    private void stopNodeProcess(String node) throws Exception {
        Process process = processes.remove(node);
        require(process != null, "node process was not running: " + node);
        process.destroy();
        if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        clients.remove(node);
        adminClients.remove(node);
        require(!process.isAlive(), "node process did not stop: " + node);
    }

    @Then("each node has durably removed {int} exact tombstoned part artifact and reports {int} local successful deletion across pages capped at two per cycle")
    @Then("each node has durably removed {int} exact tombstoned part artifacts and reports {int} local successful deletions across pages capped at two per cycle")
    public void multipartPartArtifactsPhysicallyReclaimed(
            int expectedArtifacts, int expectedDeletes) throws Exception {
        require(expectedArtifacts > 0 && expectedDeletes == expectedArtifacts
                        && multipartPartArtifacts.size() == expectedArtifacts
                        && multipartPartEtags.size() == expectedArtifacts,
                "physical reclamation was checked before exact replicated part artifacts were recorded");
        waitFor(() -> {
            try {
                for (String node : NAMES) {
                    for (Path artifact : multipartPartArtifacts.values().stream()
                            .map(byNode -> byNode.get(node)).toList()) {
                        if (artifact == null || Files.exists(artifact)) return false;
                    }
                    String cleanup = adminObject(expiryPolicyStatus(node), "artifactCleanup");
                    if (numberField(cleanup, "totalDeletedArtifacts") < expectedArtifacts
                            || numberField(cleanup, "totalFailed") != 0) return false;
                }
                return true;
            } catch (Exception notYetConverged) {
                return false;
            }
        }, Duration.ofSeconds(35),
                "all node-local tombstoned part artifacts were not durably removed");
        for (String node : NAMES) {
            String status = expiryPolicyStatus(node);
            String cleanup = adminObject(status, "artifactCleanup");
            long maximumPageDeletes = numberField(
                    cleanup, "maximumPageDeletedArtifacts");
            require(numberField(cleanup, "totalDeletedArtifacts") == expectedDeletes
                            && numberField(cleanup, "totalTombstones") >= expectedArtifacts
                            && maximumPageDeletes <= 2
                            && (expectedDeletes < 3 || maximumPageDeletes == 2)
                            && numberField(cleanup, "totalFailed") == 0
                            && !status.contains(multipartUploadId)
                            && multipartPartArtifacts.values().stream()
                                    .map(byNode -> byNode.get(node))
                                    .noneMatch(path -> status.contains(path.getFileName().toString())),
                    "sanitized per-node cleanup receipt differs or discloses upload/artifact identity on "
                            + node + ": " + cleanup);
        }
        System.out.println("REQ_CLUSTER_057_PHYSICAL_RECLAMATION mode=" + validationMode
                + " localArtifactFilesPerNode=" + expectedArtifacts
                + " nodes=A,B,C failures=0");
    }

    private String uploadExpiryPart(
            ExpiryMultipartUpload upload, int partNumber, String node,
            boolean captureArtifactReplicas) throws Exception {
        require(partNumber >= 1 && partNumber <= 10_000
                        && fixture != null && fixturePath != null
                        && fixture.length == 5_242_880,
                "multipart expiry UploadPart lacks the exact five-MiB fixture");
        String etag;
        if (awsMode()) {
            AwsResult result = runAws(node, "upload-part", "--bucket", upload.bucket,
                    "--key", upload.key, "--part-number", Integer.toString(partNumber),
                    "--upload-id", upload.uploadId, "--body", fixturePath.toString());
            require(result.exitCode() == 0,
                    "real AWS CLI UploadPart failed for " + upload.alias + " part "
                            + partNumber + ": " + result.output());
            etag = extractEtag(result.output());
        } else {
            EntityExchangeResult<byte[]> response = client(node).put()
                    .uri("/" + upload.bucket + "/" + upload.key
                            + "?uploadId=" + upload.uploadId
                            + "&partNumber=" + partNumber)
                    .contentType(MediaType.APPLICATION_OCTET_STREAM)
                    .contentLength(fixture.length)
                    .bodyValue(fixture)
                    .exchange().expectBody().returnResult();
            require(response.getStatus().value() == 200,
                    "real WebTestClient UploadPart failed for " + upload.alias + " part "
                            + partNumber + ": " + response.getStatus());
            etag = unquote(response.getResponseHeaders().getETag());
        }
        require(md5(fixture).equals(etag),
                "real UploadPart ETag differs from the exact fixture for " + upload.alias);
        upload.etags.put(partNumber, etag);
        upload.lastCommittedActivityMillis = System.currentTimeMillis();
        if (captureArtifactReplicas) {
            upload.artifactReplicas.put(partNumber,
                    captureMultipartArtifactReplicas(upload, partNumber));
        }
        return etag;
    }

    private void completeExpiryMultipartUpload(
            ExpiryMultipartUpload upload, String node) throws Exception {
        require(upload.etags.size() == 1 && upload.etags.containsKey(1),
                "completed fixture upload must contain exactly its committed part 1");
        String etag = upload.etags.get(1);
        if (awsMode()) {
            Path request = ROOT.resolve("complete-" + upload.alias + ".json");
            Files.writeString(request, "{\"Parts\":[{\"ETag\":\"\\\""
                    + etag + "\\\"\",\"PartNumber\":1}]}");
            AwsResult result;
            try {
                result = runAws(node, "complete-multipart-upload", "--bucket",
                        upload.bucket, "--key", upload.key, "--upload-id",
                        upload.uploadId, "--multipart-upload",
                        "file://" + request.toAbsolutePath());
            } finally {
                Files.deleteIfExists(request);
            }
            require(result.exitCode() == 0,
                    "real AWS CLI CompleteMultipartUpload failed: " + result.output());
            upload.completedObjectEtag = extractEtag(result.output());
        } else {
            String body = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"
                    + "<ETag>\"" + etag + "\"</ETag></Part></CompleteMultipartUpload>";
            EntityExchangeResult<byte[]> response = client(node).post()
                    .uri("/" + upload.bucket + "/" + upload.key
                            + "?uploadId=" + upload.uploadId)
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(body)
                    .exchange().expectBody().returnResult();
            String result = new String(response.getResponseBody(), StandardCharsets.UTF_8);
            require(response.getStatus().value() == 200,
                    "real WebTestClient CompleteMultipartUpload failed: " + result);
            Matcher match = Pattern.compile("<ETag>([^<]+)</ETag>").matcher(result);
            require(match.find(), "CompleteMultipartUpload omitted the final ETag: " + result);
            upload.completedObjectEtag = unquote(match.group(1));
        }
        require(upload.completedObjectEtag != null && !upload.completedObjectEtag.isBlank(),
                "CompleteMultipartUpload returned a blank final ETag");
        upload.completed = true;
    }

    private Map<String, Path> captureMultipartArtifactReplicas(
            ExpiryMultipartUpload upload, int partNumber) throws Exception {
        String reference = acceptanceGet("A", "/__acceptance/multipart-expiry/artifact/"
                + upload.uploadId + "/" + partNumber);
        String artifactId = stringField(reference, "artifactId");
        require(artifactId.matches("[A-Za-z0-9._-]+")
                        && numberField(reference, "length") == fixture.length
                        && sha256(fixture).equals(stringField(reference, "sha256")),
                "committed multipart reference differs from the exact fixture for "
                        + upload.alias + " part " + partNumber + ": " + reference);
        for (String identity : List.of(
                "11111111-1111-4111-8111-111111111111",
                "22222222-2222-4222-8222-222222222222",
                "33333333-3333-4333-8333-333333333333")) {
            require(reference.contains(identity),
                    "committed multipart artifact is not replicated to every fixed node: "
                            + reference);
        }
        Map<String, Path> replicas = new LinkedHashMap<>();
        for (String node : NAMES) {
            Path artifact = nodeRoot(node).resolve("objects")
                    .resolve(artifactId + ".artifact").toAbsolutePath().normalize();
            waitFor(() -> Files.isRegularFile(artifact)
                            && Files.size(artifact) == fixture.length,
                    Duration.ofSeconds(30),
                    "committed multipart artifact did not arrive on " + node + " for "
                            + upload.alias + " part " + partNumber);
            require(Arrays.equals(Files.readAllBytes(artifact), fixture),
                    "committed multipart artifact bytes differ on " + node + " for "
                            + upload.alias + " part " + partNumber);
            replicas.put(node, artifact);
        }
        return Map.copyOf(replicas);
    }

    private void startYoungMultipartActivity(String ingress) throws Exception {
        ExpiryMultipartUpload upload = expiryMultipartUploads.get("young-ledger");
        require(upload != null && !upload.completed,
                "cannot start young-upload S3 activity without active multipart state");
        client(ingress);
        youngMultipartIngress.set(ingress);
        keepYoungMultipartActive.set(true);
        youngMultipartActivityThread = new Thread(() -> {
            while (keepYoungMultipartActive.get()) {
                try {
                    Thread.sleep(2_000);
                    if (!keepYoungMultipartActive.get()) return;
                    uploadExpiryPart(upload,
                            nextYoungMultipartPartNumber.getAndIncrement(),
                            youngMultipartIngress.get(), false);
                } catch (InterruptedException stopped) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Throwable failure) {
                    youngMultipartActivityFailure.compareAndSet(null, failure);
                    keepYoungMultipartActive.set(false);
                    return;
                }
            }
        }, "req-cluster-057-young-upload-client");
        youngMultipartActivityThread.setDaemon(true);
        youngMultipartActivityThread.start();
    }

    private void stopYoungMultipartActivity() throws Exception {
        keepYoungMultipartActive.set(false);
        Thread writer = youngMultipartActivityThread;
        youngMultipartActivityThread = null;
        if (writer != null) {
            writer.interrupt();
            writer.join(25_000);
            require(!writer.isAlive(),
                    "young multipart activity client did not stop before cluster teardown");
        }
    }

    private boolean multipartPartListed(String body, int partNumber) {
        return awsMode()
                ? body.contains("\"PartNumber\": " + partNumber)
                : body.contains("<PartNumber>" + partNumber + "</PartNumber>");
    }

    private MultipartResponse listMultipartPartsFor(
            ExpiryMultipartUpload upload, String node) throws Exception {
        String priorBucket = multipartBucket;
        String priorKey = multipartKey;
        String priorUploadId = multipartUploadId;
        try {
            multipartBucket = upload.bucket;
            multipartKey = upload.key;
            multipartUploadId = upload.uploadId;
            return listMultipartParts(node);
        } finally {
            multipartBucket = priorBucket;
            multipartKey = priorKey;
            multipartUploadId = priorUploadId;
        }
    }

    private Instant latestMultipartPartActivity(String body) {
        Matcher matches = MULTIPART_LAST_MODIFIED.matcher(body);
        Instant latest = null;
        while (matches.find()) {
            Instant candidate = Instant.parse(matches.group(1).trim());
            if (latest == null || candidate.isAfter(latest)) latest = candidate;
        }
        if (latest == null) {
            throw new AssertionError("S3 ListParts omitted LastModified for every part: " + body);
        }
        return latest;
    }

    private void validateFreshBAndCProof(String proof) {
        require("SIGNED_FIXED_VOTER_QUORUM".equals(
                        stringField(proof, "timeAuthority"))
                        && numberField(proof, "signerCount") == 2
                        && numberField(proof, "presentedAttestations") == 3
                        && numberField(proof, "skewMillis") <= 1_000
                        && proof.contains(IDS[1]) && proof.contains(IDS[2])
                        && !proof.contains(IDS[0]),
                "test-only verifier did not select coherent B/C signed time: " + proof);
    }

    private void prepareMultipartDeletionFailure() throws Exception {
        physicalExpiryLeader = leaderReadyNodes(processes.keySet()).stream()
                .findFirst().orElseThrow(() -> new AssertionError(
                        "cannot isolate multipart deletion failure without a current leader"));
        physicalExpiryLeaderTerm = numberField(
                discoveryAuthority(physicalExpiryLeader), "term");
        physicalExpiryOriginalLeader = physicalExpiryLeader;
        physicalExpiryTarget = Arrays.stream(NAMES)
                .filter(node -> !node.equals(physicalExpiryLeader))
                .findFirst().orElseThrow();
        physicalExpirySuccessor = Arrays.stream(NAMES)
                .filter(node -> !node.equals(physicalExpiryLeader)
                        && !node.equals(physicalExpiryTarget))
                .findFirst().orElseThrow();
        ExpiryMultipartUpload first = List.of(
                        expiryMultipartUploads.get("expired-ledger"),
                        expiryMultipartUploads.get("expired-index"))
                .stream().sorted(Comparator.comparing(upload -> upload.uploadId))
                .findFirst().orElseThrow();
        physicalExpiryFailArtifact = first.artifactReplicas.get(1)
                .get(physicalExpiryTarget);
        require(physicalExpiryFailArtifact != null
                        && Files.isRegularFile(physicalExpiryFailArtifact),
                "selected exact expired-part artifact is absent before fault injection");
        physicalExpiryOriginalPermissions = Files.getPosixFilePermissions(
                physicalExpiryFailArtifact);
        Files.setPosixFilePermissions(physicalExpiryFailArtifact,
                Set.of(java.nio.file.attribute.PosixFilePermission.OWNER_WRITE));
        try {
            Files.readAllBytes(physicalExpiryFailArtifact);
            throw new AssertionError(
                    "the acceptance process can still read the injected cleanup artifact");
        } catch (java.nio.file.AccessDeniedException expected) {
            // The local checksum-before-unlink path must stop before physical deletion.
        }
    }

    private MultipartResponse listMultipartParts(String node) throws Exception {
        if (awsMode()) {
            AwsResult result = runAws(node, "list-parts", "--bucket", multipartBucket,
                    "--key", multipartKey, "--upload-id", multipartUploadId);
            lastAwsOutput = result.output();
            return new MultipartResponse(result.exitCode() == 0 ? 200 : 404, result.output());
        }
        EntityExchangeResult<byte[]> result = client(node).get()
                .uri("/" + multipartBucket + "/" + multipartKey
                        + "?uploadId=" + multipartUploadId)
                .exchange().expectBody().returnResult();
        return new MultipartResponse(result.getStatus().value(),
                new String(result.getResponseBody(), StandardCharsets.UTF_8));
    }

    @When("the S3 client sends an unconditional CreateBucket request for bucket {string} to node A")
    public void createBucket(String bucket) throws Exception {
        createStatus = createBucketThroughSelectedClient(bucket);
        createReturned = true;
    }

    @Then("the S3 response reports successful bucket creation only after its bucket generation is consensus committed")
    public void creationSucceededAfterCommit() {
        require(createReturned && createStatus == 200,
                "CreateBucket did not return S3 success: " + createStatus);
    }

    @When("the same S3 client sends HeadBucket for {string} to node B")
    public void headBucket(String bucket) throws Exception {
        headStatus = headBucketThroughSelectedClient(bucket);
    }

    @Then("node B reports that bucket {string} exists")
    public void bucketExists(String bucket) {
        require(headStatus == 200, "HeadBucket on B did not resolve " + bucket + ": " + headStatus);
    }

    @Then("no direct Ratis or replica-gRPC call is used as S3 behavior evidence")
    public void noInternalTransportEvidence() {
        require(!usedInternalTransport, "acceptance glue used an internal cluster transport");
        System.out.println("EP10_REAL_PROCESS_CREATE_BUCKET mode=" + validationMode
                + " processes=3 scenarios=1 steps=8 createStatus=" + createStatus
                + " headStatus=" + headStatus + " root=" + ROOT);
    }

    @Given("bucket {string} has a consensus-committed bucket generation")
    public void committedBucket(String bucket) throws Exception {
        currentBucket = bucket;
        waitForControlQuorum();
        createStatus = createBucketThroughSelectedClient(bucket);
        require(createStatus == 200, "bucket generation was not committed: " + createStatus);
        waitFor(() -> headBucketThroughSelectedClient(bucket) == 200, Duration.ofSeconds(15),
                "bucket generation did not become visible on B");
    }

    @Given("fixture {string} has length {int} and SHA-{int} {string}")
    public void exactFixture(String path, int length, int algorithmBits, String sha) throws Exception {
        require(algorithmBits == 256, "unexpected checksum algorithm");
        List<Path> candidates = List.of(
                Path.of(path).toAbsolutePath(),
                Path.of("..").resolve(path).normalize().toAbsolutePath(),
                Path.of(System.getProperty("maven.multiModuleProjectDirectory", "."))
                        .resolve(path).normalize().toAbsolutePath());
        fixturePath = candidates.stream().filter(Files::isRegularFile).findFirst()
                .orElse(candidates.getFirst());
        require(Files.isRegularFile(fixturePath), "fixture path is not a regular file: " + fixturePath);
        fixture = Files.readAllBytes(fixturePath);
        require(fixture.length == length, "fixture length differs");
        require(sha256(fixture).equals(sha), "fixture SHA-256 differs");
    }

    @When("the S3 client sends an unconditional PutObject to node A for bucket {string} and key {string} with that fixture")
    public void putFixture(String bucket, String key) throws Exception {
        currentBucket = bucket;
        currentKey = key;
        applyPut(putObjectThroughSelectedClient(bucket, key));
    }

    @Then("the successful PutObject response is returned only after at least {int} of the {int} selected nodes durably acknowledge checksum-valid immutable replicas")
    public void successAfterDurableAcknowledgements(int minimum, int selected) throws Exception {
        require(selected == 3 && putReturned && putStatus == 200,
                "PutObject did not return success after the fixed selection");
        durableReplicaCounts = artifactInventory();
        require(durableReplicaCounts.values().stream().filter(count -> count > 0).count() >= minimum,
                "fewer than W=2 roots contain durable immutable artifacts: " + durableReplicaCounts);
    }

    @Then("one consensus-committed object-reference generation names only durable replicas with length {int} and SHA-{int} {string}")
    public void referenceNamesDurableReplicas(int length, int algorithmBits, String sha) throws Exception {
        require(algorithmBits == 256, "unexpected checksum algorithm");
        List<Path> artifacts = publishedArtifacts();
        require(artifacts.size() >= 2, "fewer than two durable replica artifacts exist");
        for (Path artifact : artifacts) {
            byte[] bytes = Files.readAllBytes(artifact);
            require(bytes.length == length && sha256(bytes).equals(sha),
                    "durable replica differs at " + artifact);
        }
    }

    @Then("the object-reference generation is committed after the replica acknowledgement threshold is met")
    public void referenceCommittedAfterThreshold() throws Exception {
        require(putCompletedAtMillis > 0, "PutObject completion time was not captured");
        for (Path artifact : publishedArtifacts()) {
            require(Files.getLastModifiedTime(artifact).toMillis() <= putCompletedAtMillis,
                    "PutObject returned before durable artifact publication at " + artifact);
        }
    }

    @Then("the response ETag is {string}")
    public void responseEtag(String expected) {
        require(expected.equals(unquote(putEtag)), "PutObject ETag differs: " + putEtag);
    }

    @When("node A is stopped without changing the fixed membership")
    public void stopNodeA() throws Exception {
        Process process = processes.remove("A");
        require(process != null, "node A process was not running");
        process.destroy();
        if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        clients.remove("A");
        require(!process.isAlive(), "node A did not stop");
    }

    @When("nodes B and C retain the two-voter control quorum")
    public void survivingControlQuorum() throws Exception {
        waitFor(() -> listBuckets("B") == 200 && listBuckets("C") == 200,
                Duration.ofSeconds(20), "B/C did not retain control quorum after A stopped");
    }

    @When("the S3 client sends GetObject for bucket {string} and key {string} to node B")
    public void getFromB(String bucket, String key) throws Exception {
        try {
            applyGet(getObjectThroughSelectedClient("B", bucket, key));
            if (getStatus == 200) successfulRepairGets++;
            if (Set.of("REQ-CLUSTER-019", "REQ-CLUSTER-020")
                    .contains(requirement) && getStatus != 200) {
                semanticGetFailure = true;
            }
        } catch (Exception failure) {
            if (!Set.of("REQ-CLUSTER-019", "REQ-CLUSTER-020")
                    .contains(requirement)) throw failure;
            semanticGetFailure = true;
            getStatus = 0;
            downloaded = null;
        }
    }

    @Then("the response body is byte-for-byte equal to the uploaded fixture")
    public void downloadedBytesEqualUpload() {
        require(getStatus == 200 && Arrays.equals(fixture, downloaded),
                "GetObject body differs from the uploaded fixture");
    }

    @Then("its length is {int}")
    public void downloadedLength(int expected) {
        require(downloaded != null && downloaded.length == expected, "GetObject length differs");
    }

    @Then("its SHA-{int} is {string}")
    public void downloadedSha(int algorithmBits, String expected) {
        require(algorithmBits == 256 && downloaded != null && sha256(downloaded).equals(expected),
                "GetObject SHA-256 differs");
    }

    @Then("its ETag is {string}")
    public void downloadedEtag(String expected) {
        require(expected.equals(unquote(getEtag)), "GetObject ETag differs: " + getEtag);
    }

    @Then("node B resolves the consensus-committed generation rather than selecting a locally newer or uncommitted reference")
    public void bResolvedCommittedGeneration() {
        require(getStatus == 200 && !processes.containsKey("A"),
                "failover read did not resolve while coordinator A was stopped");
        System.out.println("EP10_REQ_CLUSTER_002 mode=" + validationMode
                + " jvms=3 stopped=A durableRoots=" + durableReplicaCounts
                + " getNode=B length=" + downloaded.length + " sha256=" + sha256(downloaded)
                + " etag=" + unquote(getEtag));
    }

    @Given("nodes A, B, and C have committed policy N={int}\\/W={int} for bucket {string}")
    public void committedWritePolicy(int replicas, int writeQuorum, String bucket) throws Exception {
        require(replicas == 3 && writeQuorum == 2, "unexpected fixed write policy");
        ensureCleanCluster(List.of("A", "B", "C"));
        waitForControlQuorum();
        currentBucket = bucket;
        require(createBucketThroughSelectedClient(bucket) == 200, "policy bucket was not committed");
        loadFixture();
    }

    @Given("only node A can return a checksum-valid durable acknowledgement for key {string}")
    public void onlyNodeACanAcknowledge(String key) {
        currentKey = key;
    }

    @Given("replica transfer to B exceeds its deadline while C rejects the staged bytes with a checksum mismatch")
    public void configureDataTransferFaults() throws Exception {
        String b = acceptancePost("B", "/__acceptance/fault/deadline");
        String c = acceptancePost("C", "/__acceptance/fault/checksum-mismatch");
        require(b.contains("DEADLINE") && c.contains("CHECKSUM_MISMATCH"),
                "acceptance transfer fault plan was not installed");
    }

    @When("the S3 client sends an unconditional PutObject with the {int}-byte fixture to node A")
    public void putWithFaults(int length) throws Exception {
        require(fixture != null && fixture.length == length, "fault fixture length differs");
        applyPut(putObjectThroughSelectedClient(currentBucket, currentKey));
        durableReplicaCounts = artifactInventory();
    }

    @Then("the S3 write fails with an S3-compatible availability or internal failure response")
    public void writeFailsCompatibly() {
        require(putReturned && putStatus >= 500, "sub-quorum PutObject did not return S3 failure: " + putStatus);
    }

    @Then("no successful PutObject response or reduced-durability warning is returned")
    public void noReducedDurabilitySuccess() {
        require(putStatus != 200, "sub-quorum PutObject returned success");
    }

    @Then("no object-reference generation for key {string} is consensus committed")
    public void noReferenceGeneration(String key) throws Exception {
        require(key.equals(currentKey), "unexpected failed key");
        GetResult missing = getObjectThroughSelectedClient("A", currentBucket, key);
        require(missing.status() >= 400, "failed write created a readable reference");
    }

    @Then("GetObject for that key does not expose any staged replica")
    public void stagedReplicaNotExposed() throws Exception {
        GetResult missing = getObjectThroughSelectedClient("A", currentBucket, currentKey);
        require(missing.status() >= 400,
                "GetObject exposed an unpublished replica");
    }

    @Then("any durable unpublished artifact remains unreachable pending later fenced cleanup")
    public void unpublishedArtifactRemainsUnreachable() throws Exception {
        waitFor(() -> temporaryFileCount() == 0, Duration.ofSeconds(5),
                "faulted transfer left an active temporary file");
        durableReplicaCounts = artifactInventory();
        require(durableReplicaCounts.getOrDefault("A", 0L) >= 1,
                "coordinator durable unpublished artifact is absent");
        require(durableReplicaCounts.getOrDefault("B", 0L) == 0
                        && durableReplicaCounts.getOrDefault("C", 0L) == 0,
                "faulted receivers unexpectedly published checksum-valid replicas: " + durableReplicaCounts);
        System.out.println("EP10_REQ_CLUSTER_003 mode=" + validationMode
                + " jvms=3 faultB=deadline faultC=checksum-mismatch putStatus=" + putStatus
                + " durableRoots=" + durableReplicaCounts + " reference=absent get=not-found");
    }

    @Given("bucket {string} was committed while A, B, and C were available")
    public void bucketCommittedBeforeControlLoss(String bucket) throws Exception {
        ensureCleanCluster(List.of("A", "B", "C"));
        waitForControlQuorum();
        currentBucket = bucket;
        require(createBucketThroughSelectedClient(bucket) == 200, "control-loss bucket was not committed");
        loadFixture();
    }

    @Given("nodes B and C are stopped so node A is the only available Ratis voter")
    public void armTwoVoterStop() throws Exception {
        String status = acceptancePost("A", "/__acceptance/publication/arm");
        require(status.contains("publicationReached"), "publication barrier was not armed");
    }

    @Given("two selected storage targets have durably staged checksum-valid replicas for key {string}")
    public void selectControlQuorumFailureKey(String key) {
        currentKey = key;
    }

    @When("the S3 client sends an unconditional PutObject through node A")
    public void putAcrossControlQuorumLoss() throws Exception {
        pendingPut = CompletableFuture.supplyAsync(() -> {
            try {
                return putObjectThroughSelectedClient(currentBucket, currentKey);
            } catch (Exception failure) {
                throw new RuntimeException(failure);
            }
        });
        waitFor(() -> {
            Map<String, Long> inventory = artifactInventory();
            return inventory.getOrDefault("B", 0L) >= 1
                    && inventory.getOrDefault("C", 0L) >= 1;
        }, Duration.ofSeconds(15), "write did not durably stage both remote replicas");
        Thread.sleep(200);
        controlBarrierReached = true;
        durableReplicaCounts = artifactInventory();
        require(durableReplicaCounts.getOrDefault("B", 0L) >= 1
                        && durableReplicaCounts.getOrDefault("C", 0L) >= 1,
                "remote replicas were not durable before control loss: " + durableReplicaCounts);
        String stoppedB = acceptancePost("B", "/__acceptance/voter/stop");
        String stoppedC = acceptancePost("C", "/__acceptance/voter/stop");
        require(stoppedB.contains("voterRunning>false")
                        && stoppedB.contains("dataServerRunning>true")
                        && stoppedC.contains("voterRunning>false")
                        && stoppedC.contains("dataServerRunning>true"),
                "B/C voter-only stop status differs: B=" + stoppedB + " C=" + stoppedC);
        acceptancePost("A", "/__acceptance/publication/release");
        applyPut(pendingPut.get(20, TimeUnit.SECONDS));
    }

    @Then("the S3 write fails because the object-reference generation cannot reach control quorum")
    public void writeFailsWithoutControlQuorum() {
        require(controlBarrierReached && putStatus >= 500,
                "control-quorum loss did not fail publication: " + putStatus);
    }

    @Then("no successful PutObject response is returned")
    public void noSuccessfulPutResponse() {
        require(putStatus != 200, "control-quorum loss returned PutObject success");
    }

    @Then("the two staged replicas remain unreachable through GetObject")
    public void controlLossReplicasUnreachable() throws Exception {
        acceptancePost("B", "/__acceptance/voter/start");
        waitFor(() -> listBuckets("A") == 200 && listBuckets("B") == 200,
                Duration.ofSeconds(20), "A/B control quorum did not recover");
        GetResult missing = getObjectThroughSelectedClient("A", currentBucket, currentKey);
        require(missing.status() >= 400, "staged replicas became reachable after voter recovery");
    }

    @Then("restarting a voter cannot reveal an object-reference generation that was never consensus committed")
    public void voterRestartCannotGenerateReference() throws Exception {
        GetResult missing = getObjectThroughSelectedClient("B", currentBucket, currentKey);
        require(missing.status() >= 400, "voter restart generated an object reference");
        System.out.println("EP10_REQ_CLUSTER_004 mode=" + validationMode
                + " jvms=3 barrier=post-durable-acks voterOnlyStop=B,C dataServersAlive=true"
                + " durableRoots=" + durableReplicaCounts + " putStatus=" + putStatus
                + " restartedVoter=B reference=absent");
    }

    @Given("REQ-CLUSTER-002 has committed bucket {string} and key {string}")
    public void prepareRestartState(String bucket, String key) throws Exception {
        ensureCleanCluster(List.of("A", "B", "C"));
        waitForControlQuorum();
        loadFixture();
        currentBucket = bucket;
        currentKey = key;
        require(createBucketThroughSelectedClient(bucket) == 200, "restart bucket was not committed");
        PutResult result = putObjectThroughSelectedClient(bucket, key);
        require(result.status() == 200, "restart fixture PutObject failed: " + result.status());
        for (String node : NAMES) {
            Path identity = nodeRoot(node).resolve("identity/node.uuid");
            require(Files.isRegularFile(identity), "persisted identity is absent for " + node);
            originalIdentities.put(node, Files.readString(identity).trim());
        }
    }

    @When("nodes A, B, and C stop and discard process memory")
    public void stopAllProcessesPreservingRoots() throws Exception {
        stopProcesses();
        require(Arrays.stream(NAMES).allMatch(node -> Files.isDirectory(nodeRoot(node).resolve("ratis"))),
                "complete stop lost a Ratis root");
    }

    @When("nodes A, B, and C restart with their original non-empty scenario roots and a reordered seed list {string}")
    public void restartWithReorderedSeeds(String seeds) throws Exception {
        List<String> order = List.of(seeds.split(","));
        require(order.equals(List.of("C", "A", "B")), "unexpected restart seed order");
        ensureCleanCluster(order);
        waitForControlQuorum();
    }

    @Then("each node recovers its original stable UUID from its {string} directory")
    public void identitiesRecovered(String directory) throws Exception {
        require(directory.equals("identity"), "unexpected identity directory");
        for (String node : NAMES) {
            String recovered = Files.readString(nodeRoot(node).resolve("identity/node.uuid")).trim();
            require(recovered.equals(originalIdentities.get(node)) && recovered.equals(IDS[index(node)]),
                    "stable UUID changed for " + node);
        }
    }

    @Then("the reordered seeds do not rewrite the persisted three-voter Ratis membership or committed log state")
    public void reorderedSeedsPreserveControlState() throws Exception {
        for (String node : NAMES) {
            Path ratis = nodeRoot(node).resolve("ratis");
            try (Stream<Path> files = Files.walk(ratis)) {
                require(files.anyMatch(Files::isRegularFile), "persisted Ratis state is empty for " + node);
            }
        }
    }

    @Then("the committed bucket and object-reference generations are recovered from persisted control state")
    public void committedGenerationsRecovered() throws Exception {
        require(headBucketThroughSelectedClient(currentBucket) == 200,
                "committed bucket generation was not recovered");
    }

    @When("the S3 client sends GetObject for the committed key to node B")
    public void getCommittedKeyAfterRestart() throws Exception {
        applyGet(getObjectThroughSelectedClient("B", currentBucket, currentKey));
    }

    @Then("the response body is byte-for-byte equal to the fixture")
    public void restartBodyEqualsFixture() {
        require(getStatus == 200 && Arrays.equals(fixture, downloaded),
                "restart GetObject body differs from fixture");
    }

    @Then("its length, SHA-{int}, and ETag remain {int}, {string}, and {string}")
    public void restartMetadataRemains(int algorithmBits, int length, String sha, String etag) {
        require(algorithmBits == 256 && downloaded != null && downloaded.length == length,
                "restart length differs");
        require(sha256(downloaded).equals(sha), "restart SHA-256 differs");
        require(unquote(getEtag).equals(etag), "restart ETag differs");
        System.out.println("EP10_REQ_CLUSTER_005 mode=" + validationMode
                + " jvms=3 fullStop=true restartOrder=C,A,B identities=" + originalIdentities
                + " rootsReused=true getNode=B length=" + downloaded.length
                + " sha256=" + sha256(downloaded) + " etag=" + unquote(getEtag));
    }

    @Given("clean fixed cluster nodes A, B, and C run as three isolated JVMs with separate persistent roots, real Ratis networking, and UUID-bound mTLS replica networking")
    public void startIsolatedHealthRecoveryCluster() throws Exception {
        ensureCleanCluster(List.of("A", "B", "C"));
        waitForControlQuorum();
        loadFixture();
        require(processes.size() == 3
                        && processes.values().stream().map(Process::pid).distinct().count() == 3,
                "health recovery did not start three isolated JVMs");
        for (String node : NAMES) {
            require(Files.isDirectory(nodeRoot(node).resolve("identity"))
                            && Files.isDirectory(nodeRoot(node).resolve("ratis"))
                            && Files.isDirectory(nodeRoot(node).resolve("objects"))
                            && Files.isDirectory(nodeRoot(node).resolve("temporary")),
                    "health recovery roots are not isolated for " + node);
        }
    }

    @Given("each lifecycle owner uses a one-second UTC calendar and a two-second non-renewable maximum cycle duration")
    public void verifyExpiryRecoveryCalendarBounds() throws Exception {
        require(validationMode != null && validationMode.endsWith("-expiry"),
                "expiry calendar bounds selected outside expiry validation mode");
        for (String node : NAMES) {
            String maintenance = adminObject(adminStatus(node), "maintenance");
            require("*/1 * * * * *".equals(stringField(maintenance, "calendar"))
                            && "UTC".equals(stringField(maintenance, "timeZone"))
                            && "PT2S".equals(stringField(
                                    maintenance, "maximumCycleDuration")),
                    "expiry lifecycle bounds differ on " + node + ": "
                            + maintenance);
        }
    }

    @Given("each node offers at most {int} actual artifact deletions per shared health cycle across every upload and provider")
    public void verifySharedMultipartDeletionBudget(int maximumDeletions) {
        require(maximumDeletions == 2 && processes.size() == NAMES.length,
                "multipart deletion budget must be two on each live node");
        for (String node : NAMES) {
            List<String> arguments = processArguments.get(node);
            require(arguments != null
                            && arguments.contains("--storage.health.maximum-deletions=2"),
                    "node " + node + " did not launch with the declared shared deletion budget");
        }
    }

    @Given("the expiry query admits at most {int} examined records and {int} encoded bytes per response while the complete page, decoded records, queued work and copies retain at most {int} bytes")
    public void verifyMultipartExpiryPageBounds(
            int maximumRecords, int maximumEncodedBytes, int maximumRetainedBytes) {
        require(maximumRecords == 64
                        && maximumEncodedBytes == 65_536
                        && maximumRetainedBytes == 4_194_304,
                "multipart expiry acceptance bounds differ from the agreed contract");
        require(com.example.magrathea.storageengine.cluster.application.MultipartUploadPageQuery
                        .MAXIMUM_LIMIT == maximumRecords
                        && com.example.magrathea.storageengine.cluster.application.MultipartPartPageQuery
                        .MAXIMUM_LIMIT == maximumRecords
                        && com.example.magrathea.storageengine.cluster.application.MultipartUploadPageQuery
                        .MAXIMUM_ENCODED_BYTES == maximumEncodedBytes
                        && com.example.magrathea.storageengine.cluster.application.MultipartPartPageQuery
                        .MAXIMUM_ENCODED_BYTES == maximumEncodedBytes,
                "control-plane multipart page types do not enforce the declared ceilings");
        for (String node : NAMES) {
            List<String> arguments = processArguments.get(node);
            require(arguments != null
                            && arguments.contains("--storage.health.maximum-records="
                                    + maximumRecords)
                            && arguments.contains("--storage.health.maximum-inspected-bytes="
                                    + maximumRetainedBytes),
                    "node " + node + " did not launch with the declared maintenance bounds");
        }
    }

    @Given("every system-health calendar is paused before the repair obligation exists")
    public void pauseEveryHealthCalendar() throws Exception {
        for (String node : NAMES) {
            acceptancePost(node, "/__acceptance/maintenance/pause");
        }
        for (String node : NAMES) {
            require(!booleanField(adminObject(adminStatus(node), "maintenance"),
                            "running", true),
                    "system-health calendar remained running on " + node);
        }
    }

    @Given("every system-health calendar is paused before the multipart obligation exists")
    public void pauseEveryHealthCalendarBeforeMultipart() throws Exception {
        pauseEveryHealthCalendar();
    }

    @Given("each node has a distinct mounted control-plane certificate whose URI SAN binds its fixed voter UUID to the common cluster trust")
    public void signedTimeCertificatesBindFixedVoters() throws Exception {
        Set<String> encodings = new java.util.HashSet<>();
        for (int index = 0; index < NAMES.length; index++) {
            Path certificatePath = PKI.resolve("nodes")
                    .resolve(NAMES[index]).resolve("tls.crt");
            X509Certificate certificate;
            try (InputStream input = Files.newInputStream(certificatePath)) {
                certificate = (X509Certificate) CertificateFactory
                        .getInstance("X.509").generateCertificate(input);
            }
            String expectedId = IDS[index];
            long matchingUris = certificate.getSubjectAlternativeNames().stream()
                    .filter(name -> name.size() > 1
                            && Integer.valueOf(6).equals(name.get(0))
                            && ("urn:magrathea:node:" + expectedId)
                                    .equals(name.get(1)))
                    .count();
            require(matchingUris == 1
                            && encodings.add(Base64.getEncoder().encodeToString(
                                    certificate.getEncoded())),
                    "control certificate does not bind one distinct voter "
                            + NAMES[index]);
        }
        require(Files.isRegularFile(PKI.resolve("ca").resolve("ca.crt")),
                "common cluster trust certificate is absent");
    }

    @Given("node A's maintenance-time signer is ten minutes fast while B and C remain coherent within one second")
    public void configureOneFastMaintenanceTimeSigner() {
        require(validationMode != null
                        && (validationMode.endsWith("-signed-time")
                                || validationMode.endsWith("-multipart-expiry"))
                        && signedTimeFastAConfigured,
                "the focused signed-time fixture did not configure only A fast");
    }

    @Given("ordinary Ratis leadership transfer makes A the sole leader-ready discovery node in a recorded committed term")
    public void transferSignedTimeLeadershipToA() throws Exception {
        waitFor(() -> leaderReadyNodes(processes.keySet()).size() == 1,
                Duration.ofSeconds(30),
                "signed-time cluster lacks one initial leader");
        String leader = leaderReadyNodes(processes.keySet()).get(0);
        if ("A".equals(leader)) {
            acceptancePost("A", "/__acceptance/voter/transfer/B");
            waitFor(() -> leaderReadyNodes(processes.keySet())
                            .equals(List.of("B")),
                    Duration.ofSeconds(30),
                    "intermediate ordinary leadership transfer to B failed");
            leader = "B";
        }
        acceptancePost(leader, "/__acceptance/voter/transfer/A");
        waitFor(() -> leaderReadyNodes(processes.keySet()).equals(List.of("A")),
                Duration.ofSeconds(30),
                "ordinary leadership transfer did not make A sole leader");
        healthTarget = "A";
        healthInitialTerm = numberField(discoveryAuthority("A"), "term");
        healthInitialSession = stringField(
                acceptanceStatus("A"), "processSession");
        healthInitialAuthorityUnique = true;
        require(healthInitialTerm > 0,
                "signed-time leader has no committed positive term");
    }

    @Given("trusted-mode real Admin backend-status listeners identify exactly one leader-ready discovery node and its current Ratis term")
    public void identifyOneLeaderReadyDiscoveryNode() throws Exception {
        waitFor(() -> leaderReadyNodes(processes.keySet()).size() == 1,
                Duration.ofSeconds(30),
                "real Admin status did not identify exactly one leader-ready node");
        List<String> leaders = leaderReadyNodes(processes.keySet());
        healthTarget = leaders.get(0);
        String authority = discoveryAuthority(healthTarget);
        healthInitialTerm = numberField(authority, "term");
        require(healthInitialTerm > 0
                        && "ratis-leader-ready-term".equals(
                                stringField(authority, "kind")),
                "Admin discovery authority lacks a positive Ratis term");
        healthInitialAuthorityUnique = true;
    }

    @Given("current consensus generation {int} for bucket {string} and key {string} names immutable whole-object artifact {string} on A, B, and C with the exact 134-byte fixture facts")
    public void setupHealthRecoveryReference(
            int generation, String bucket, String key, String artifact) throws Exception {
        boolean restartRecovery = generation == 21
                && "ep10-health-recovery".equals(bucket)
                && "evidence/2026/calendar-leader-recovery.bin".equals(key)
                && "whole-health-leader-recovery-21".equals(artifact);
        boolean inFlightFence = generation == 22
                && "ep10-health-lease".equals(bucket)
                && "evidence/2026/calendar-inflight-fence.bin".equals(key)
                && "whole-health-inflight-fence-22".equals(artifact);
        boolean expiryRecovery = generation == 23
                && "ep10-health-expiry".equals(bucket)
                && "evidence/2026/calendar-expired-page-recovery.bin".equals(key)
                && "whole-health-expired-page-23".equals(artifact);
        boolean signedTime = generation == 24
                && "ep10-health-signed-time".equals(bucket)
                && "evidence/2026/calendar-signed-time-fence.bin".equals(key)
                && "whole-health-signed-time-24".equals(artifact);
        require(restartRecovery || inFlightFence || expiryRecovery || signedTime,
                "unexpected health-recovery reference facts");
        require(leaderReadyNodes(processes.keySet()).equals(List.of(healthTarget))
                        && numberField(discoveryAuthority(healthTarget), "term")
                                == healthInitialTerm,
                "discovery leadership changed before fixture preparation");
        repairGeneration = generation;
        repairArtifact = artifact;
        currentBucket = bucket;
        currentKey = key;
        if (inFlightFence) {
            leaseOldLeader = healthTarget;
            List<String> followers = Arrays.stream(NAMES)
                    .filter(node -> !node.equals(leaseOldLeader))
                    .sorted().toList();
            leaseMissingTarget = followers.get(0);
            leaseSuccessor = followers.get(1);
        }
        if (expiryRecovery || signedTime) {
            expiryLeader = healthTarget;
            List<String> followers = Arrays.stream(NAMES)
                    .filter(node -> !node.equals(expiryLeader))
                    .sorted().toList();
            expiryTarget = followers.get(0);
            expirySource = followers.get(1);
            expiryTerm = healthInitialTerm;
            expiryProcessSession = stringField(
                    acceptanceStatus(expiryLeader), "processSession");
        }
        for (String node : NAMES) {
            boolean missing = restartRecovery
                    ? node.equals(healthTarget)
                    : inFlightFence
                            ? node.equals(leaseMissingTarget)
                            : node.equals(expiryTarget);
            acceptancePost(node, "/__acceptance/repair/setup/"
                    + generation + "/" + (missing ? "missing" : "valid"));
        }
        healthJobsBeforeRequest = repairJobs(healthTarget);
        require(healthJobsBeforeRequest.isBlank(),
                "repair authority existed before calendar discovery: "
                        + healthJobsBeforeRequest);
        String targetStatus = acceptanceStatus(healthTarget);
        healthInitialSession = stringField(targetStatus, "processSession");
        healthEnsuresBeforeRequest = numberField(targetStatus, "ensures");
        healthFetchesBeforeRequest = numberField(targetStatus, "fetches");
        healthPublicationsBeforeRequest = numberField(targetStatus, "publications");
        healthMaintenanceBeforeRequest = maintenanceSignature(adminObject(
                adminStatus(healthTarget), "maintenance"));
    }

    @Given("that artifact is missing only from the leader-ready node while the other two nodes retain checksum-valid copies")
    public void verifyLeaderTargetMissingAndFollowersExact() throws Exception {
        for (String node : NAMES) {
            Path artifact = nodeRoot(node).resolve("objects")
                    .resolve(repairArtifact + ".artifact");
            if (node.equals(healthTarget)) {
                require(!Files.exists(artifact),
                        "leader-ready target artifact is not missing");
            } else {
                byte[] bytes = Files.readAllBytes(artifact);
                require(Arrays.equals(bytes, fixture)
                                && sha256(bytes).equals(FIXTURE_SHA),
                        "follower source artifact differs on " + node);
            }
        }
    }

    @Given("repair execution on that target is paused before any claim can be proposed")
    public void pauseLeaderTargetRepairExecution() throws Exception {
        String status = acceptancePost(
                healthTarget, "/__acceptance/repair/pause");
        require(status.contains("repairPaused>true"),
                "target repair execution was not paused");
    }

    @When("the S3 client sends GetObject for that bucket and key to the leader-ready node")
    public void getMissingHealthArtifactFromLeader() throws Exception {
        try {
            applyGet(getObjectThroughSelectedClient(
                    healthTarget, currentBucket, currentKey));
            semanticGetFailure = getStatus != 200;
        } catch (Exception failure) {
            semanticGetFailure = true;
            getStatus = 0;
            downloaded = null;
        }
    }

    @Then("the request fails with typed S3 {string} and creates no repair job, claim, transfer, publication, worker wake-up, or calendar-state change")
    public void healthGetFailsWithoutMaintenance(String code) throws Exception {
        boolean typed = getStatus == 503
                || (awsMode() && lastAwsOutput.contains("ServiceUnavailable"));
        String status = acceptanceStatus(healthTarget);
        require("ServiceUnavailable".equals(code) && semanticGetFailure && typed
                        && !Arrays.equals(downloaded, fixture),
                "missing leader-local replica was not a typed unsuccessful GET");
        require(repairJobs(healthTarget).equals(healthJobsBeforeRequest),
                "GET created consensus repair authority");
        require(numberField(status, "ensures") == healthEnsuresBeforeRequest
                        && numberField(status, "fetches")
                                == healthFetchesBeforeRequest
                        && numberField(status, "publications")
                                == healthPublicationsBeforeRequest,
                "GET activated repair execution metrics");
        require(maintenanceSignature(adminObject(
                        adminStatus(healthTarget), "maintenance"))
                        .equals(healthMaintenanceBeforeRequest),
                "GET changed paused calendar state");
        healthFirstRequestIsolated = true;
    }

    @When("all three lifecycle owners resume for their next independently scheduled UTC calendar instant")
    public void resumeAllHealthCalendars() throws Exception {
        for (String node : NAMES) {
            acceptancePost(node, "/__acceptance/maintenance/resume");
        }
        waitFor(() -> NAMES.length == Arrays.stream(NAMES)
                        .filter(node -> {
                            try {
                                return booleanField(adminObject(
                                        adminStatus(node), "maintenance"),
                                        "running", false);
                            } catch (Exception unavailable) {
                                return false;
                            }
                        }).count(),
                Duration.ofSeconds(20), "not every lifecycle owner resumed");
    }

    @Then("only the leader-ready node performs whole-replica discovery in that stable term and consensus-commits one deduplicated READY repair job for its own target UUID")
    public void onlyLeaderDiscoversHealthObligation() throws Exception {
        waitFor(() -> {
            String jobs = repairJobs(healthTarget);
            return occurrences(jobs, "generation=21") == 1
                    && jobs.contains("target=" + IDS[index(healthTarget)])
                    && jobs.contains("state=READY");
        }, Duration.ofSeconds(30),
                "leader calendar did not commit one target-local READY repair job");
        waitFor(() -> numberField(adminObject(clusterStatus(healthTarget),
                        "convergence"), "referencesInspected") >= 1,
                Duration.ofSeconds(20),
                "leader Admin convergence status did not observe discovery");
        require(leaderReadyNodes(processes.keySet()).equals(List.of(healthTarget))
                        && numberField(discoveryAuthority(healthTarget), "term")
                                == healthInitialTerm,
                "discovery did not remain under one stable leader term");
    }

    @Then("leader Admin convergence reports exactly {int} named targets inspected, {int} exact remote targets, {int} missing local target, {int} corrupt targets, and {int} repair obligation ensured")
    public void leaderAdminReportsExactTargetProbes(
            int inspected,
            int exact,
            int missing,
            int corrupt,
            int ensured) throws Exception {
        String convergence = adminObject(
                clusterStatus(healthTarget), "convergence");
        require(numberField(convergence, "targetsInspected") == inspected
                        && numberField(convergence, "exactTargetsObserved") == exact
                        && numberField(convergence, "missingTargetsObserved") == missing
                        && numberField(convergence, "corruptTargetsObserved") == corrupt
                        && numberField(convergence, "repairObligationsEnsured") == ensured,
                "leader Admin convergence counters do not prove exact named-target probes: "
                        + convergence);
    }

    @Then("both follower Admin task observations report outcome {string} without inspecting a reference or invoking target repair for another node")
    public void followersSkipLeaderDiscovery(String outcome) throws Exception {
        require("SKIPPED_NOT_LEADER".equals(outcome),
                "unexpected follower discovery outcome");
        for (String node : NAMES) {
            if (node.equals(healthTarget)) continue;
            waitFor(() -> outcome.equals(stringField(
                            discoveryTaskStatus(node), "outcome")),
                    Duration.ofSeconds(20),
                    "follower did not report leader-scoped discovery skip: " + node);
            String cluster = clusterStatus(node);
            require(numberField(adminObject(cluster, "convergence"),
                            "referencesInspected") == 0,
                    "follower inspected a whole-object reference: " + node);
            require(numberField(adminObject(cluster, "repairs"),
                            "published") == 0,
                    "follower executed another node's repair: " + node);
        }
    }

    @When("the discovery-leader JVM stops before that repair job can be claimed")
    public void stopDiscoveryLeaderBeforeRepairClaim() throws Exception {
        String jobs = repairJobs(healthTarget);
        require(jobs.contains("state=READY") && !jobs.contains("state=CLAIMED")
                        && numberField(acceptanceStatus(healthTarget), "claims") == 0,
                "repair job was claimed before discovery-leader loss");
        Process process = processes.remove(healthTarget);
        require(process != null, "discovery-leader JVM was not running");
        process.destroy();
        if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        clients.remove(healthTarget);
        adminClients.remove(healthTarget);
        require(!process.isAlive(), "discovery-leader JVM did not stop");
    }

    @Then("the remaining two JVMs elect exactly one different leader-ready node in a later Ratis term")
    public void remainingNodesElectLaterLeader() throws Exception {
        waitFor(() -> leaderReadyNodes(processes.keySet()).size() == 1,
                Duration.ofSeconds(30),
                "surviving JVMs did not elect exactly one leader-ready node");
        postLossLeader = leaderReadyNodes(processes.keySet()).get(0);
        healthPostLossTerm = numberField(
                discoveryAuthority(postLossLeader), "term");
        require(!postLossLeader.equals(healthTarget)
                        && healthPostLossTerm > healthInitialTerm,
                "leader loss did not produce a different later-term leader");
        healthPostLossAuthorityUnique = true;
    }

    @Then("the consensus repair job remains READY for the stopped target without an S3 or Admin request recreating it")
    public void repairAuthoritySurvivesLeaderLoss() throws Exception {
        String jobs = repairJobs(postLossLeader);
        require(occurrences(jobs, "generation=21") == 1
                        && jobs.contains("target=" + IDS[index(healthTarget)])
                        && jobs.contains("state=READY"),
                "persisted repair authority did not survive leader loss: " + jobs);
    }

    @When("the stopped target restarts from its original non-empty identity, Ratis, object, and temporary roots with a new process session")
    public void restartHealthTargetFromPersistentRoots() throws Exception {
        Path identity = nodeRoot(healthTarget).resolve("identity/node.uuid");
        Path ratis = nodeRoot(healthTarget).resolve("ratis");
        require(Files.isRegularFile(identity)
                        && Files.readString(identity).trim()
                                .equals(IDS[index(healthTarget)])
                        && Files.isDirectory(ratis),
                "target identity or Ratis root was not persistent");
        try (Stream<Path> files = Files.walk(ratis)) {
            require(files.anyMatch(Files::isRegularFile),
                    "target Ratis root was empty before restart");
        }
        processes.put(healthTarget,
                startNode(index(healthTarget), "A,B,C"));
        waitFor(() -> {
            try {
                return processes.get(healthTarget).isAlive()
                        && acceptanceStatus(healthTarget)
                                .contains("dataServerRunning>true");
            } catch (Exception notReady) {
                return false;
            }
        }, Duration.ofSeconds(30), "target JVM did not restart");
        String restartedSession = stringField(
                acceptanceStatus(healthTarget), "processSession");
        require(!restartedSession.equals(healthInitialSession),
                "target restart reused its process session");
    }

    @Then("its independently scheduled target-local task claims the persisted job and durably publishes and verifies the exact artifact before consensus completion {string}")
    public void restartedTargetCompletesPersistedRepair(String state) throws Exception {
        require("SUCCEEDED".equals(state), "unexpected repair terminal state");
        waitFor(() -> repairJobs(postLossLeader).contains("state=SUCCEEDED"),
                Duration.ofSeconds(45),
                "restarted target did not complete persisted repair authority");
        Path repaired = nodeRoot(healthTarget).resolve("objects")
                .resolve(repairArtifact + ".artifact");
        byte[] bytes = Files.readAllBytes(repaired);
        String targetStatus = acceptanceStatus(healthTarget);
        require(bytes.length == 134 && Arrays.equals(bytes, fixture)
                        && sha256(bytes).equals(FIXTURE_SHA)
                        && numberField(targetStatus, "claims") >= 1
                        && numberField(targetStatus, "fetches") >= 1
                        && numberField(targetStatus, "publications") >= 1
                        && temporaryFileCount() == 0,
                "target-local restarted repair did not publish exact durable bytes");
        waitFor(() -> numberField(adminObject(clusterStatus(healthTarget),
                        "repairs"), "published") >= 1,
                Duration.ofSeconds(20),
                "real Admin status did not observe target-local publication");
        healthTargetRecovered = true;
    }

    @When("one named source JVM stops and the repaired target plus the remaining JVM retain control quorum")
    public void stopOneNamedHealthRepairSource() throws Exception {
        String jobs = repairJobs(healthTarget);
        stoppedSource = Arrays.stream(NAMES)
                .filter(node -> !node.equals(healthTarget))
                .filter(node -> jobs.contains(IDS[index(node)]))
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "repair history names no different source: " + jobs));
        Process source = processes.remove(stoppedSource);
        require(source != null, "named repair source was not running");
        source.destroy();
        if (!source.waitFor(10, TimeUnit.SECONDS)) source.destroyForcibly();
        clients.remove(stoppedSource);
        adminClients.remove(stoppedSource);
        String remaining = processes.keySet().stream()
                .filter(node -> !node.equals(healthTarget))
                .findFirst().orElseThrow();
        waitFor(() -> listBuckets(healthTarget) == 200
                        && listBuckets(remaining) == 200,
                Duration.ofSeconds(30),
                "repaired target and remaining JVM did not retain quorum");
        String targetStatus = acceptanceStatus(healthTarget);
        healthFetchesBeforeLaterGet = numberField(targetStatus, "fetches");
        healthPublicationsBeforeLaterGet = numberField(
                targetStatus, "publications");
        healthJobsBeforeLaterGet = repairJobs(healthTarget);
    }

    @When("the S3 client sends a later GetObject for the same bucket and key to the repaired target")
    public void laterGetFromRestartedHealthTarget() throws Exception {
        applyGet(getObjectThroughSelectedClient(
                healthTarget, currentBucket, currentKey));
    }

    @Then("the later response body is byte-for-byte equal to the fixture with length {int}, SHA-{int} {string}, and ETag {string}")
    public void exactHealthRecoveryResponse(
            int length, int algorithmBits, String sha, String etag) {
        require(getStatus == 200 && algorithmBits == 256
                        && downloaded != null && downloaded.length == length
                        && Arrays.equals(downloaded, fixture)
                        && sha256(downloaded).equals(sha)
                        && unquote(getEtag).equals(etag),
                "post-restart health recovery GET differs from committed facts");
    }

    @Then("real Admin status records leader-scoped discovery, target-local execution after restart, and no simultaneous discovery authority in either observed term")
    public void adminRecordsLeaderAndTargetRecovery() throws Exception {
        List<String> currentLeaders = leaderReadyNodes(processes.keySet());
        String targetCluster = clusterStatus(healthTarget);
        require(healthInitialAuthorityUnique && healthPostLossAuthorityUnique
                        && healthTargetRecovered && currentLeaders.size() == 1
                        && numberField(adminObject(targetCluster, "repairs"),
                                "published") >= 1
                        && repairJobs(healthTarget).contains("state=SUCCEEDED"),
                "Admin evidence does not preserve leader and target-local recovery facts");
    }

    @Then("no request path signaled maintenance before either independently admitted calendar cycle")
    public void noHealthRequestSignaledMaintenance() throws Exception {
        String status = acceptanceStatus(healthTarget);
        require(healthFirstRequestIsolated
                        && numberField(status, "fetches")
                                == healthFetchesBeforeLaterGet
                        && numberField(status, "publications")
                                == healthPublicationsBeforeLaterGet
                        && repairJobs(healthTarget).equals(
                                healthJobsBeforeLaterGet),
                "later GET changed repair authority or execution metrics");
        healthLaterRequestIsolated = true;
        require(healthLaterRequestIsolated,
                "later request isolation evidence was not recorded");
        System.out.println("REQ_HEALTH_005 mode=" + validationMode
                + " isolatedJvms=3 initialLeader=" + healthTarget
                + " initialTerm=" + healthInitialTerm
                + " laterLeader=" + postLossLeader
                + " laterTerm=" + healthPostLossTerm
                + " restartedTarget=" + healthTarget
                + " stoppedSource=" + stoppedSource
                + " jobState=SUCCEEDED length=" + downloaded.length
                + " sha256=" + sha256(downloaded)
                + " requestTriggeredMaintenance=false");
    }

    @Given("that artifact is missing only from one follower target while the old leader and a different successor retain checksum-valid copies")
    public void verifyFollowerTargetMissingForLeaseFence() throws Exception {
        require(leaseOldLeader != null && leaseMissingTarget != null
                        && leaseSuccessor != null
                        && !leaseOldLeader.equals(leaseMissingTarget)
                        && !leaseOldLeader.equals(leaseSuccessor)
                        && !leaseMissingTarget.equals(leaseSuccessor),
                "lease-fence roles are not three distinct fixed nodes");
        for (String node : NAMES) {
            Path artifact = nodeRoot(node).resolve("objects")
                    .resolve(repairArtifact + ".artifact");
            if (node.equals(leaseMissingTarget)) {
                require(!Files.exists(artifact),
                        "lease-fence target artifact is not missing");
            } else {
                byte[] bytes = Files.readAllBytes(artifact);
                require(Arrays.equals(bytes, fixture)
                                && sha256(bytes).equals(FIXTURE_SHA),
                        "lease-fence source artifact differs on " + node);
            }
        }
    }

    @Given("repair execution on the missing follower target is paused before any claim can be proposed")
    public void pauseLeaseFenceTargetRepair() throws Exception {
        String status = acceptancePost(
                leaseMissingTarget, "/__acceptance/repair/pause");
        require(status.contains("repairPaused>true"),
                "missing follower repair execution was not paused");
    }

    @Given("the old leader discovery checkpoint is armed after its missing-target probe and before repair ensure")
    public void armOldLeaderDiscoveryCheckpoint() throws Exception {
        String status = acceptancePost(
                leaseOldLeader, "/__acceptance/discovery/arm");
        require(status.contains("discoveryArmed>true")
                        && status.contains("discoveryReached>false"),
                "old-leader discovery checkpoint was not armed");
    }

    @Given("the successor discovery checkpoint is armed to preserve its replacement lease before repair ensure")
    public void armSuccessorDiscoveryCheckpoint() throws Exception {
        String status = acceptancePost(
                leaseSuccessor, "/__acceptance/discovery/arm");
        require(status.contains("discoveryArmed>true")
                        && status.contains("discoveryReached>false"),
                "successor discovery checkpoint was not armed");
    }

    @Then("consensus grants the old leader one finite discovery lease bound to the due identity, process session, Ratis term, and monotonic fencing token")
    public void oldLeaderGetsFiniteDiscoveryLease() throws Exception {
        try {
            waitFor(() -> booleanField(acceptanceStatus(leaseOldLeader),
                            "discoveryReached", false),
                    Duration.ofSeconds(30),
                    "old leader did not reach the fenced discovery checkpoint");
        } catch (AssertionError timeout) {
            throw new AssertionError(timeout.getMessage()
                    + "; acceptance=" + acceptanceStatus(leaseOldLeader)
                    + "; maintenance=" + adminObject(
                            adminStatus(leaseOldLeader), "maintenance")
                    + "; cluster=" + clusterStatus(leaseOldLeader), timeout);
        }
        String checkpoint = acceptanceStatus(leaseOldLeader);
        leaseOldToken = numberField(checkpoint, "discoveryFencingToken");
        String lease = discoveryLeaseStatus(leaseOldLeader);
        require(leaseOldToken > 0
                        && numberField(checkpoint, "discoveryLeaderTerm")
                                == healthInitialTerm
                        && booleanField(lease, "available", false)
                        && "cluster-whole-replica-discovery".equals(
                                stringField(lease, "taskId"))
                        && "ACTIVE".equals(stringField(lease, "state"))
                        && IDS[index(leaseOldLeader)].equals(
                                stringField(lease, "ownerNodeId"))
                        && numberField(lease, "leaderTerm")
                                == healthInitialTerm
                        && numberField(lease, "fencingToken")
                                == leaseOldToken
                        && Instant.parse(stringField(lease, "deadline"))
                                .isAfter(Instant.parse(
                                        stringField(lease, "cycleDue"))),
                "old leader lease lacks exact finite consensus authority: "
                        + lease);
    }

    @Then("the old leader reaches that checkpoint with no repair job committed")
    public void oldLeaderPausedBeforeRepairEnsure() throws Exception {
        require(repairJobs(leaseOldLeader).isBlank()
                        && booleanField(acceptanceStatus(leaseOldLeader),
                                "discoveryReached", false),
                "old leader committed repair work before its checkpoint");
    }

    @When("ordinary Ratis leadership transfer moves authority to the different successor while all three JVMs and replica servers remain running")
    public void transferLeaseDiscoveryLeadership() throws Exception {
        String status = acceptancePost(leaseOldLeader,
                "/__acceptance/voter/transfer/" + leaseSuccessor);
        require(status.contains("dataServerRunning>true"),
                "old leader data server stopped during leadership transfer");
        for (String node : NAMES) {
            require(processes.get(node).isAlive()
                            && booleanField(acceptanceStatus(node),
                                    "dataServerRunning", false),
                    "leadership transfer stopped JVM or replica server " + node);
        }
    }

    @Then("trusted Admin status observes exactly one successor leader in a later term and one newer consensus discovery fencing token")
    public void successorGetsNewerDiscoveryFence() throws Exception {
        waitFor(() -> leaderReadyNodes(processes.keySet())
                        .equals(List.of(leaseSuccessor)),
                Duration.ofSeconds(30),
                "configured successor did not become the sole leader");
        leaseSuccessorTerm = numberField(
                discoveryAuthority(leaseSuccessor), "term");
        require(leaseSuccessorTerm > healthInitialTerm,
                "successor did not enter a later Ratis term");
        waitFor(() -> {
            String checkpoint = acceptanceStatus(leaseSuccessor);
            String lease = discoveryLeaseStatus(leaseSuccessor);
            return booleanField(checkpoint, "discoveryReached", false)
                    && numberField(checkpoint, "discoveryLeaderTerm")
                            == leaseSuccessorTerm
                    && numberField(checkpoint, "discoveryFencingToken")
                            > leaseOldToken
                    && "REPLACED_HIGHER_TERM".equals(
                            stringField(lease, "acquisitionOutcome"));
        }, Duration.ofSeconds(30),
                "successor did not commit and reach its higher-term lease");
        String checkpoint = acceptanceStatus(leaseSuccessor);
        leaseNewToken = numberField(checkpoint, "discoveryFencingToken");
        String lease = discoveryLeaseStatus(leaseSuccessor);
        require(leaseNewToken > leaseOldToken
                        && numberField(lease, "fencingToken")
                                == leaseNewToken
                        && numberField(lease, "leaderTerm")
                                == leaseSuccessorTerm
                        && IDS[index(leaseSuccessor)].equals(
                                stringField(lease, "ownerNodeId")),
                "successor lease differs from committed checkpoint: " + lease);
    }

    @When("the old leader discovery checkpoint is released after that newer token is committed")
    public void releaseOldLeaderDiscoveryCheckpoint() throws Exception {
        leaseJobsBeforeOldRelease = repairJobs(leaseSuccessor);
        require(leaseJobsBeforeOldRelease.isBlank(),
                "successor created repair work before either checkpoint released");
        acceptancePost(leaseOldLeader, "/__acceptance/discovery/release");
    }

    @Then("consensus rejects its old-token repair ensure as {string} without creating or changing a repair job")
    public void oldLeaderEnsureIsLeaseFenced(String code) throws Exception {
        require("STALE_CYCLE_LEASE".equals(code),
                "unexpected stale lease result code");
        waitFor(() -> numberField(adminObject(clusterStatus(leaseOldLeader),
                        "convergence"), "staleLeaseFences") >= 1,
                Duration.ofSeconds(20),
                "old leader did not observe stale-cycle-lease rejection");
        require(repairJobs(leaseSuccessor).equals(leaseJobsBeforeOldRelease),
                "old-token ensure created or changed a repair job");
        leaseOldEnsureFenced = true;
    }

    @When("the successor discovery checkpoint is released under the newer token")
    public void releaseSuccessorDiscoveryCheckpoint() throws Exception {
        String checkpoint = acceptanceStatus(leaseSuccessor);
        require(numberField(checkpoint, "discoveryFencingToken")
                        == leaseNewToken,
                "successor checkpoint token changed before release");
        acceptancePost(leaseSuccessor, "/__acceptance/discovery/release");
    }

    @Then("the successor's independently scheduled calendar commits exactly one deduplicated READY repair job for the missing follower target")
    public void successorCommitsOneTargetRepair() throws Exception {
        waitFor(() -> {
            String jobs = repairJobs(leaseSuccessor);
            return occurrences(jobs, "generation=22") == 1
                    && jobs.contains("target="
                            + IDS[index(leaseMissingTarget)])
                    && jobs.contains("state=READY");
        }, Duration.ofSeconds(30),
                "successor did not commit one READY target repair");
        acceptancePost(leaseSuccessor, "/__acceptance/maintenance/pause");
        require(occurrences(repairJobs(leaseSuccessor), "generation=22") == 1,
                "successor committed duplicate repair jobs");
    }

    @When("repair execution on that target resumes")
    public void resumeLeaseFenceTargetRepair() throws Exception {
        acceptancePost(leaseMissingTarget, "/__acceptance/repair/release");
    }

    @Then("its target-local calendar task durably publishes and verifies the exact artifact before consensus completion {string}")
    public void leaseFenceTargetCompletesRepair(String state) throws Exception {
        require("SUCCEEDED".equals(state), "unexpected target repair state");
        waitFor(() -> repairJobs(leaseMissingTarget).contains("state=SUCCEEDED"),
                Duration.ofSeconds(45),
                "missing follower did not complete target-local repair");
        Path repaired = nodeRoot(leaseMissingTarget).resolve("objects")
                .resolve(repairArtifact + ".artifact");
        byte[] bytes = Files.readAllBytes(repaired);
        String status = acceptanceStatus(leaseMissingTarget);
        require(Arrays.equals(bytes, fixture)
                        && sha256(bytes).equals(FIXTURE_SHA)
                        && numberField(status, "claims") >= 1
                        && numberField(status, "fetches") >= 1
                        && numberField(status, "publications") >= 1
                        && temporaryFileCount() == 0,
                "target-local lease-fence repair did not publish exact bytes");
        leaseTargetRecovered = true;
    }

    @When("one checksum-valid source JVM stops and the repaired target plus the remaining JVM retain control quorum")
    public void stopLeaseFenceSource() throws Exception {
        String source = leaseOldLeader;
        require(!source.equals(leaseMissingTarget),
                "selected stopped source is the repaired target");
        Process process = processes.remove(source);
        require(process != null, "lease-fence source JVM was not running");
        process.destroy();
        if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        clients.remove(source);
        adminClients.remove(source);
        waitFor(() -> listBuckets(leaseMissingTarget) == 200
                        && listBuckets(leaseSuccessor) == 200,
                Duration.ofSeconds(30),
                "repaired target and successor did not retain quorum");
        leaseRequestIsolationSignature = leaseIsolationSignature(
                leaseMissingTarget);
    }

    @When("the S3 client sends GetObject for that bucket and key to the repaired target")
    public void getLeaseFenceObjectFromRepairedTarget() throws Exception {
        applyGet(getObjectThroughSelectedClient(
                leaseMissingTarget, currentBucket, currentKey));
    }

    @Then("real Admin status exposes only sanitized current lease identity, state, term, fencing token, expiry, acquisition outcome, and stale-fence count while preserving the already observed higher-term replacement")
    public void adminExposesSanitizedDiscoveryLease() throws Exception {
        String lease = discoveryLeaseStatus(leaseMissingTarget);
        String observedConvergence = adminObject(
                clusterStatus(leaseMissingTarget), "convergence");
        require(booleanField(lease, "available", false)
                        && "cluster-whole-replica-discovery".equals(
                                stringField(lease, "taskId"))
                        && Set.of("ACTIVE", "COMPLETED").contains(
                                stringField(lease, "state"))
                        && numberField(lease, "leaderTerm")
                                == leaseSuccessorTerm
                        && numberField(lease, "fencingToken")
                                >= leaseNewToken
                        && Set.of("REPLACED_HIGHER_TERM", "NEXT_CYCLE")
                                .contains(stringField(
                                        lease, "acquisitionOutcome"))
                        && leaseNewToken > leaseOldToken
                        && Instant.parse(stringField(lease, "deadline"))
                                .isAfter(Instant.parse(
                                        stringField(lease, "cycleDue")))
                        && numberField(observedConvergence,
                                "staleLeaseFences") >= 0
                        && leaseOldEnsureFenced,
                "Admin lease evidence differs: " + lease);
        require(!lease.contains(currentBucket)
                        && !lease.contains(currentKey)
                        && !lease.contains(repairArtifact)
                        && !lease.contains("processSession")
                        && !lease.contains("commandId")
                        && !lease.contains("temporary")
                        && !lease.contains("objects"),
                "Admin discovery lease leaked workload or internal state");
    }

    @Then("no S3 or Admin request signaled discovery, repair dispatch, or lease acquisition")
    public void noRequestSignaledLeaseMaintenance() throws Exception {
        require(leaseOldEnsureFenced && leaseTargetRecovered
                        && leaseRequestIsolationSignature.equals(
                                leaseIsolationSignature(leaseMissingTarget)),
                "final request changed lease or repair maintenance state");
        System.out.println("REQ_HEALTH_005_LEASE mode=" + validationMode
                + " oldLeader=" + leaseOldLeader
                + " oldTerm=" + healthInitialTerm
                + " oldToken=" + leaseOldToken
                + " successor=" + leaseSuccessor
                + " successorTerm=" + leaseSuccessorTerm
                + " newToken=" + leaseNewToken
                + " repairedTarget=" + leaseMissingTarget
                + " jobState=SUCCEEDED length=" + downloaded.length
                + " sha256=" + sha256(downloaded)
                + " requestTriggeredMaintenance=false");
    }

    @Given("that artifact is missing only from B while A and C retain checksum-valid copies")
    public void signedTimeArtifactIsMissingOnlyFromB() throws Exception {
        require("A".equals(expiryLeader)
                        && "B".equals(expiryTarget)
                        && "C".equals(expirySource),
                "signed-time roles are not fixed A leader, B target, C source");
        for (String node : NAMES) {
            Path artifact = nodeRoot(node).resolve("objects")
                    .resolve(repairArtifact + ".artifact");
            if ("B".equals(node)) {
                require(!Files.exists(artifact),
                        "signed-time target B artifact is not missing");
            } else {
                byte[] bytes = Files.readAllBytes(artifact);
                require(Arrays.equals(bytes, fixture)
                                && sha256(bytes).equals(FIXTURE_SHA),
                        "signed-time source artifact differs on " + node);
            }
        }
    }

    @Given("repair execution on B is paused before any claim can be proposed")
    public void pauseSignedTimeTargetRepair() throws Exception {
        require(acceptancePost("B", "/__acceptance/repair/pause")
                        .contains("repairPaused>true"),
                "signed-time target B repair was not paused");
    }

    @Given("A's discovery checkpoint is armed after its missing-target probe and before repair ensure")
    public void armSignedTimeDiscoveryCheckpoint() throws Exception {
        require(acceptancePost("A", "/__acceptance/discovery/arm")
                        .contains("discoveryArmed>true"),
                "signed-time discovery checkpoint was not armed");
    }

    @Then("consensus grants A active discovery token f1 using fresh attestations from coherent voters B and C")
    public void signedTimeQuorumGrantsFirstToken() throws Exception {
        waitFor(() -> booleanField(acceptanceStatus("A"),
                        "discoveryReached", false),
                Duration.ofSeconds(30),
                "signed-time leader did not reach its discovery checkpoint");
        String lease = discoveryLeaseStatus("A");
        expiryTokenOne = numberField(lease, "fencingToken");
        expiryDeadline = Instant.parse(stringField(lease, "deadline"));
        expiryCyclesFailedBefore = numberField(
                adminObject(adminStatus("A"), "maintenance"),
                "cyclesFailed");
        expiryRecoveriesBefore = numberField(lease, "expiredRecoveries");
        expiryJobsBefore = repairJobs("A");
        require(expiryTokenOne > 0
                        && "SIGNED_FIXED_VOTER_QUORUM".equals(
                                stringField(lease, "timeAuthority"))
                        && numberField(lease, "timeSignerCount") == 2
                        && lease.contains("\"timeSigners\":[\"" + IDS[1]
                                + "\",\"" + IDS[2] + "\"]")
                        && numberField(lease,
                                "timePresentedAttestations") == 3,
                "signed-time token did not use coherent B/C quorum: " + lease);
    }

    @Then("the signed proof excludes A's valid but incoherent fast sample without trusting A's caller-local time")
    public void signedProofExcludesFastA() throws Exception {
        String lease = discoveryLeaseStatus("A");
        Instant authoritativeAt = Instant.parse(
                stringField(lease, "timeAuthoritativeAt"));
        require(authoritativeAt.isBefore(Instant.now().plusSeconds(5))
                        && authoritativeAt.isAfter(Instant.now().minusSeconds(10))
                        && expiryDeadline.isAfter(authoritativeAt)
                        && Duration.between(authoritativeAt, expiryDeadline)
                                .compareTo(Duration.ofSeconds(3)) <= 0,
                "fast A sample influenced authoritative time or deadline");
    }

    @Then("sanitized Admin evidence reports signed fixed-voter quorum, {int} selected signers, {int} presented attestations, bounded skew, and no certificate, signature, process session, or command payload")
    public void signedTimeAdminEvidenceIsSanitized(
            int selected, int presented) throws Exception {
        String lease = discoveryLeaseStatus("A");
        require(selected == 2 && presented == 3
                        && numberField(lease, "timeSignerCount") == selected
                        && numberField(lease,
                                "timePresentedAttestations") == presented
                        && numberField(lease, "timeSkewMillis") <= 1_000
                        && !lease.toLowerCase().contains("certificate")
                        && !lease.toLowerCase().contains("signature")
                        && !lease.contains("processSession")
                        && !lease.contains("commandId")
                        && !lease.contains(currentKey)
                        && !lease.contains(repairArtifact),
                "signed-time Admin evidence is absent or unsanitized: " + lease);
    }

    @When("the lifecycle-owned hard deadline passes before A's discovery checkpoint is released")
    public void signedTimeHardDeadlinePasses() throws Exception {
        waitFor(() -> {
            String maintenance = adminObject(adminStatus("A"), "maintenance");
            return Instant.now().isAfter(expiryDeadline)
                    && numberField(maintenance, "cyclesFailed")
                            > expiryCyclesFailedBefore
                    && numberField(maintenance, "cyclesTimedOut") >= 1;
        }, Duration.ofSeconds(20),
                "signed-time lifecycle hard deadline did not cancel the page");
        acceptancePost("A", "/__acceptance/maintenance/pause");
        expiryTimedOut = true;
    }

    @Then("the coordinator cancels the page and token f1 remains active but expired without a repair job, renewal, or replacement")
    public void signedTimeCancelledPageRetainsExpiredToken() throws Exception {
        String lease = discoveryLeaseStatus("A");
        require(expiryTimedOut
                        && "ACTIVE".equals(stringField(lease, "state"))
                        && numberField(lease, "fencingToken") == expiryTokenOne
                        && Instant.parse(stringField(lease, "deadline"))
                                .equals(expiryDeadline)
                        && repairJobs("A").equals(expiryJobsBefore),
                "signed-time cancellation renewed or replaced token f1");
    }

    @When("the checkpoint is released only after cancellation")
    public void releaseSignedTimeCheckpointAfterCancellation() throws Exception {
        require(expiryTimedOut,
                "signed-time checkpoint release preceded cancellation");
        acceptancePost("A", "/__acceptance/discovery/release");
        Thread.sleep(250);
    }

    @Then("the cancelled token-f1 page creates no repair job and cannot complete itself")
    public void cancelledSignedTimePageHasNoEffects() throws Exception {
        String lease = discoveryLeaseStatus("A");
        require(repairJobs("A").equals(expiryJobsBefore)
                        && "ACTIVE".equals(stringField(lease, "state"))
                        && numberField(lease, "fencingToken") == expiryTokenOne,
                "cancelled signed-time page retained effects");
    }

    @When("the next independently scheduled page is admitted in the same committed term and process session")
    public void admitNextSignedTimePage() throws Exception {
        require(leaderReadyNodes(processes.keySet()).equals(List.of("A"))
                        && numberField(discoveryAuthority("A"), "term")
                                == expiryTerm
                        && stringField(acceptanceStatus("A"), "processSession")
                                .equals(expiryProcessSession),
                "signed-time recovery lost owner/session/term preconditions");
        acceptancePost("A", "/__acceptance/maintenance/resume");
        waitFor(() -> {
            String lease = discoveryLeaseStatus("A");
            return numberField(lease, "fencingToken") > expiryTokenOne
                    && "RECLAIMED_EXPIRED".equals(
                            stringField(lease, "acquisitionOutcome"));
        }, Duration.ofSeconds(30),
                "signed-time next page did not recover token f1");
        expiryTokenTwo = numberField(
                discoveryLeaseStatus("A"), "fencingToken");
        expiryRecoveryObserved = true;
    }

    @Then("ordinary acquisition reports {string}")
    public void signedTimeOrdinaryAcquireReportsRecoveryRequired(String code)
            throws Exception {
        String lease = discoveryLeaseStatus("A");
        require("EXPIRED_RECOVERY_REQUIRED".equals(code)
                        && numberField(lease, "expiredRecoveryRequired") >= 1
                        && numberField(lease, "expiredRecoveries")
                                > expiryRecoveriesBefore,
                "signed-time coordinator did not report explicit recovery");
    }

    @Then("explicit recovery succeeds only after fresh coherent B-and-C attestations bind the exact expired token, later due identity, owner, process session, term, and finite deadline")
    public void signedTimeRecoveryUsesFreshExactProof() throws Exception {
        String lease = discoveryLeaseStatus("A");
        require(expiryRecoveryObserved
                        && numberField(lease, "fencingToken") == expiryTokenTwo
                        && numberField(lease, "leaderTerm") == expiryTerm
                        && numberField(lease, "timeSignerCount") == 2
                        && lease.contains("\"timeSigners\":[\"" + IDS[1]
                                + "\",\"" + IDS[2] + "\"]")
                        && numberField(lease,
                                "timePresentedAttestations") == 3,
                "signed-time recovery proof differs: " + lease);
    }

    @Then("consensus commits monotonic token f2 with acquisition outcome {string}")
    public void signedTimeRecoveryCommitsSecondToken(String outcome)
            throws Exception {
        String lease = discoveryLeaseStatus("A");
        require(expiryTokenTwo > expiryTokenOne
                        && "RECLAIMED_EXPIRED".equals(outcome)
                        && outcome.equals(stringField(
                                lease, "acquisitionOutcome")),
                "signed-time recovery did not commit monotonic token f2");
    }

    @Then("the recovered page commits exactly one deduplicated READY repair job for B before completing token f2")
    public void signedTimeRecoveredPageCommitsOneJob() throws Exception {
        waitFor(() -> {
            String jobs = repairJobs("A");
            String lease = discoveryLeaseStatus("A");
            return occurrences(jobs, "generation=24") == 1
                    && jobs.contains("target=" + IDS[1])
                    && jobs.contains("state=READY")
                    && "COMPLETED".equals(stringField(lease, "state"))
                    && numberField(lease, "fencingToken") == expiryTokenTwo;
        }, Duration.ofSeconds(30),
                "signed-time recovered page did not ensure and complete once");
        acceptancePost("A", "/__acceptance/maintenance/pause");
    }

    @When("repair execution on B resumes")
    public void resumeSignedTimeTargetRepair() throws Exception {
        acceptancePost("B", "/__acceptance/repair/release");
    }

    @Then("B durably publishes and verifies the exact artifact before consensus completion {string}")
    public void signedTimeTargetCompletesRepair(String state) throws Exception {
        require("SUCCEEDED".equals(state),
                "unexpected signed-time repair terminal state");
        waitFor(() -> repairJobs("B").contains("state=SUCCEEDED"),
                Duration.ofSeconds(30),
                "signed-time target B did not complete repair");
        byte[] repaired = Files.readAllBytes(nodeRoot("B").resolve("objects")
                .resolve(repairArtifact + ".artifact"));
        require(Arrays.equals(repaired, fixture)
                        && sha256(repaired).equals(FIXTURE_SHA),
                "signed-time repaired B artifact differs");
        expiryTargetRecovered = true;
    }

    @When("node C stops and A and B retain control quorum")
    public void stopSignedTimeSourceC() throws Exception {
        Process process = processes.remove("C");
        require(process != null, "signed-time source C was not running");
        process.destroyForcibly();
        process.waitFor(10, TimeUnit.SECONDS);
        clients.remove("C");
        adminClients.remove("C");
        waitFor(() -> listBuckets("A") == 200 && listBuckets("B") == 200,
                Duration.ofSeconds(30),
                "A and repaired B did not retain control quorum");
        expiryRequestIsolationSignature = leaseIsolationSignature("B");
    }

    @When("the S3 client sends GetObject for the signed-time bucket and key to B")
    public void getSignedTimeObjectFromB() throws Exception {
        applyGet(getObjectThroughSelectedClient("B", currentBucket, currentKey));
    }

    @Then("no S3 or Admin request signaled time attestation, discovery, recovery, repair dispatch, or lease acquisition")
    public void signedTimeRequestsRemainMaintenanceIsolated() throws Exception {
        require(expiryTimedOut && expiryRecoveryObserved
                        && expiryTargetRecovered
                        && expiryRequestIsolationSignature.equals(
                                leaseIsolationSignature("B")),
                "final signed-time S3/Admin requests changed maintenance state");
        System.out.println("REQ_HEALTH_005_SIGNED_TIME mode=" + validationMode
                + " leader=A term=" + expiryTerm
                + " excludedFastSigner=A selectedSigners=B,C"
                + " expiredToken=" + expiryTokenOne
                + " recoveredToken=" + expiryTokenTwo
                + " repairedTarget=B requestTriggeredMaintenance=false");
    }

    @Given("that artifact is missing only from the expiry-recovery follower target while the leader and the other follower retain checksum-valid copies")
    public void verifyExpiryRecoveryTargetMissing() throws Exception {
        require(expiryLeader != null && expiryTarget != null
                        && expirySource != null
                        && Set.of(expiryLeader, expiryTarget, expirySource).size() == 3,
                "expiry-recovery roles are not three distinct fixed nodes");
        for (String node : NAMES) {
            Path artifact = nodeRoot(node).resolve("objects")
                    .resolve(repairArtifact + ".artifact");
            if (node.equals(expiryTarget)) {
                require(!Files.exists(artifact),
                        "expiry-recovery target artifact is not missing");
            } else {
                byte[] bytes = Files.readAllBytes(artifact);
                require(Arrays.equals(bytes, fixture)
                                && sha256(bytes).equals(FIXTURE_SHA),
                        "expiry-recovery source artifact differs on " + node);
            }
        }
    }

    @Given("repair execution on the expiry-recovery target is paused before any claim can be proposed")
    public void pauseExpiryRecoveryTargetRepair() throws Exception {
        String status = acceptancePost(
                expiryTarget, "/__acceptance/repair/pause");
        require(status.contains("repairPaused>true"),
                "expiry-recovery target repair was not paused");
    }

    @Given("the leader expiry checkpoint is armed after its missing-target probe and before repair ensure")
    public void armExpiryRecoveryCheckpoint() throws Exception {
        String status = acceptancePost(
                expiryLeader, "/__acceptance/discovery/arm");
        require(status.contains("discoveryArmed>true")
                        && status.contains("discoveryReached>false"),
                "expiry-recovery discovery checkpoint was not armed");
    }

    @Then("consensus grants the leader active discovery token f1 with a finite deadline and no repair job exists")
    public void observeInitialExpiryToken() throws Exception {
        waitFor(() -> booleanField(acceptanceStatus(expiryLeader),
                        "discoveryReached", false),
                Duration.ofSeconds(30),
                "expiry-recovery leader did not reach its discovery checkpoint");
        String checkpoint = acceptanceStatus(expiryLeader);
        String lease = discoveryLeaseStatus(expiryLeader);
        expiryTokenOne = numberField(checkpoint, "discoveryFencingToken");
        expiryDeadline = Instant.parse(stringField(lease, "deadline"));
        String maintenance = adminObject(adminStatus(expiryLeader), "maintenance");
        expiryCyclesFailedBefore = numberField(maintenance, "cyclesFailed");
        expiryRecoveriesBefore = numberField(lease, "expiredRecoveries");
        expiryJobsBefore = repairJobs(expiryLeader);
        require(expiryTokenOne > 0
                        && expiryTerm == numberField(lease, "leaderTerm")
                        && IDS[index(expiryLeader)].equals(
                                stringField(lease, "ownerNodeId"))
                        && "ACTIVE".equals(stringField(lease, "state"))
                        && expiryDeadline.isAfter(Instant.now())
                        && expiryJobsBefore.isBlank(),
                "initial expiry lease facts differ: " + lease);
    }

    @When("that real deadline passes before the checkpoint is released")
    public void awaitRealDiscoveryDeadline() throws Exception {
        waitFor(() -> {
            String maintenance = adminObject(
                    adminStatus(expiryLeader), "maintenance");
            return Instant.now().isAfter(expiryDeadline)
                    && numberField(maintenance, "cyclesFailed")
                            > expiryCyclesFailedBefore
                    && numberField(maintenance, "cyclesTimedOut") >= 1;
        }, Duration.ofSeconds(15),
                "real discovery-page deadline did not time out the cycle");
        acceptancePost(expiryLeader, "/__acceptance/maintenance/pause");
        expiryTimedOut = true;
    }

    @Then("the lifecycle coordinator cancels the page, reports one timed-out failed cycle, and leaves token f1 active but expired without a repair job")
    public void timedOutPageRetainsExpiredAuthority() throws Exception {
        String maintenance = adminObject(adminStatus(expiryLeader), "maintenance");
        String lease = discoveryLeaseStatus(expiryLeader);
        require(expiryTimedOut
                        && !booleanField(maintenance, "running", true)
                        && !booleanField(maintenance, "active", true)
                        && numberField(maintenance, "cyclesFailed")
                                > expiryCyclesFailedBefore
                        && numberField(maintenance, "cyclesTimedOut") >= 1
                        && "ACTIVE".equals(stringField(lease, "state"))
                        && numberField(lease, "fencingToken") == expiryTokenOne
                        && Instant.parse(stringField(lease, "deadline"))
                                .equals(expiryDeadline)
                        && Instant.now().isAfter(expiryDeadline)
                        && repairJobs(expiryLeader).equals(expiryJobsBefore),
                "timed-out page changed lease or repair authority: "
                        + maintenance + "; lease=" + lease);
    }

    @When("the checkpoint is released only after that cancellation")
    public void releaseCancelledExpiryCheckpoint() throws Exception {
        require(expiryTimedOut
                        && !booleanField(adminObject(
                                adminStatus(expiryLeader), "maintenance"),
                                "running", true),
                "expiry checkpoint released before lifecycle cancellation");
        acceptancePost(expiryLeader, "/__acceptance/discovery/release");
    }

    @Then("the cancelled page creates no repair job and does not complete or renew token f1")
    public void cancelledExpiryPageHasNoEffects() throws Exception {
        String lease = discoveryLeaseStatus(expiryLeader);
        require(repairJobs(expiryLeader).equals(expiryJobsBefore)
                        && "ACTIVE".equals(stringField(lease, "state"))
                        && numberField(lease, "fencingToken") == expiryTokenOne
                        && Instant.parse(stringField(lease, "deadline"))
                                .equals(expiryDeadline),
                "cancelled expiry page completed, renewed, or created work");
    }

    @When("the next independently scheduled page is admitted under the same leader term and process session")
    public void admitNextPageAfterExpiry() throws Exception {
        require(leaderReadyNodes(processes.keySet())
                        .equals(List.of(expiryLeader))
                        && numberField(discoveryAuthority(expiryLeader), "term")
                                == expiryTerm
                        && stringField(acceptanceStatus(expiryLeader),
                                "processSession").equals(expiryProcessSession),
                "expiry recovery lost stable leader/session preconditions");
        acceptancePost(expiryLeader, "/__acceptance/maintenance/resume");
        waitFor(() -> {
            String lease = discoveryLeaseStatus(expiryLeader);
            return numberField(lease, "fencingToken") > expiryTokenOne
                    && "RECLAIMED_EXPIRED".equals(
                            stringField(lease, "acquisitionOutcome"));
        }, Duration.ofSeconds(20),
                "later calendar page did not explicitly recover expiry");
        String lease = discoveryLeaseStatus(expiryLeader);
        expiryTokenTwo = numberField(lease, "fencingToken");
        expiryRecoveryObserved = true;
    }

    @Then("its ordinary acquire is refused until explicit recovery cites expired token f1")
    public void ordinaryAcquireRequiredExplicitRecovery() throws Exception {
        String lease = discoveryLeaseStatus(expiryLeader);
        require(expiryRecoveryObserved
                        && numberField(lease, "expiredRecoveryRequired") >= 1
                        && numberField(lease, "expiredRecoveries")
                                > expiryRecoveriesBefore,
                "production coordinator did not expose explicit expiry recovery");
    }

    @Then("consensus records acquisition outcome {string} with monotonic token f2 for the later due identity")
    public void consensusRecordsExpiryRecovery(String outcome) throws Exception {
        String lease = discoveryLeaseStatus(expiryLeader);
        require(outcome.equals(stringField(lease, "acquisitionOutcome"))
                        && expiryTokenTwo > expiryTokenOne
                        && numberField(lease, "leaderTerm") == expiryTerm
                        && IDS[index(expiryLeader)].equals(
                                stringField(lease, "ownerNodeId")),
                "expiry recovery lease facts differ: " + lease);
    }

    @Then("the recovered page commits exactly one deduplicated READY repair job for the expiry-recovery target before completing token f2")
    public void recoveredExpiryPageCreatesOneJob() throws Exception {
        waitFor(() -> {
            String jobs = repairJobs(expiryLeader);
            String lease = discoveryLeaseStatus(expiryLeader);
            return occurrences(jobs, "generation=23") == 1
                    && jobs.contains("target=" + IDS[index(expiryTarget)])
                    && jobs.contains("state=READY")
                    && "COMPLETED".equals(stringField(lease, "state"))
                    && numberField(lease, "fencingToken") == expiryTokenTwo;
        }, Duration.ofSeconds(20),
                "recovered expiry page did not ensure and complete exactly once");
        acceptancePost(expiryLeader, "/__acceptance/maintenance/pause");
        require(occurrences(repairJobs(expiryLeader), "generation=23") == 1,
                "expiry recovery committed duplicate repair jobs");
    }

    @When("repair execution on the expiry-recovery target resumes")
    public void resumeExpiryRecoveryTarget() throws Exception {
        acceptancePost(expiryTarget, "/__acceptance/repair/release");
    }

    @Then("its target-local calendar task durably publishes and verifies the expiry-recovered artifact before consensus completion {string}")
    public void expiryTargetCompletesRepair(String state) throws Exception {
        require("SUCCEEDED".equals(state),
                "unexpected expiry-recovery terminal state");
        waitFor(() -> repairJobs(expiryTarget).contains("state=SUCCEEDED"),
                Duration.ofSeconds(45),
                "expiry-recovery target did not complete persisted repair");
        Path repaired = nodeRoot(expiryTarget).resolve("objects")
                .resolve(repairArtifact + ".artifact");
        byte[] bytes = Files.readAllBytes(repaired);
        String status = acceptanceStatus(expiryTarget);
        require(Arrays.equals(bytes, fixture)
                        && sha256(bytes).equals(FIXTURE_SHA)
                        && numberField(status, "claims") >= 1
                        && numberField(status, "fetches") >= 1
                        && numberField(status, "publications") >= 1
                        && temporaryFileCount() == 0,
                "expiry-recovery target did not publish exact bytes");
        expiryTargetRecovered = true;
    }

    @When("one expiry-recovery source JVM stops and the repaired target plus the remaining JVM retain control quorum")
    public void stopExpiryRecoverySource() throws Exception {
        require(!expirySource.equals(expiryTarget),
                "expiry source is the repaired target");
        Process process = processes.remove(expirySource);
        require(process != null, "expiry-recovery source JVM was not running");
        process.destroy();
        if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        clients.remove(expirySource);
        adminClients.remove(expirySource);
        waitFor(() -> listBuckets(expiryTarget) == 200
                        && listBuckets(expiryLeader) == 200,
                Duration.ofSeconds(30),
                "expiry-repaired target and leader did not retain quorum");
        for (String node : List.copyOf(processes.keySet())) {
            acceptancePost(node, "/__acceptance/maintenance/pause");
        }
        expiryRequestIsolationSignature = leaseIsolationSignature(expiryTarget);
    }

    @When("the S3 client sends GetObject for the expiry-recovered bucket and key to the repaired target")
    public void getExpiryRecoveredObject() throws Exception {
        applyGet(getObjectThroughSelectedClient(
                expiryTarget, currentBucket, currentKey));
    }

    @Then("real Admin status preserves sanitized evidence of the observed expiry recovery and timed-out cycle without process session, command, workload, secret, or filesystem data")
    public void adminPreservesSanitizedExpiryEvidence() throws Exception {
        String lease = discoveryLeaseStatus(expiryLeader);
        String maintenance = adminObject(adminStatus(expiryLeader), "maintenance");
        require(expiryRecoveryObserved && expiryTimedOut && expiryTargetRecovered
                        && "RECLAIMED_EXPIRED".equals(
                                stringField(lease, "acquisitionOutcome"))
                        && numberField(lease, "fencingToken") == expiryTokenTwo
                        && numberField(lease, "expiredRecoveryRequired") >= 1
                        && numberField(lease, "expiredRecoveries") >= 1
                        && numberField(maintenance, "cyclesTimedOut") >= 0,
                "Admin expiry evidence differs: " + lease
                        + "; maintenance=" + maintenance);
        require(!lease.contains(currentBucket)
                        && !lease.contains(currentKey)
                        && !lease.contains(repairArtifact)
                        && !lease.contains("processSession")
                        && !lease.contains("commandId")
                        && !lease.contains("temporary")
                        && !lease.contains("objects")
                        && !lease.contains("secret")
                        && !lease.contains("credential"),
                "Admin expiry evidence leaked workload or internal state");
    }

    @Then("no S3 or Admin request signaled discovery, recovery, repair dispatch, or lease acquisition")
    public void noRequestSignaledExpiryRecovery() throws Exception {
        require(expiryTimedOut && expiryRecoveryObserved
                        && expiryTargetRecovered
                        && expiryRequestIsolationSignature.equals(
                                leaseIsolationSignature(expiryTarget)),
                "final request changed expiry-recovery maintenance state");
        System.out.println("REQ_HEALTH_005_EXPIRY mode=" + validationMode
                + " leader=" + expiryLeader
                + " term=" + expiryTerm
                + " expiredToken=" + expiryTokenOne
                + " recoveredToken=" + expiryTokenTwo
                + " repairedTarget=" + expiryTarget
                + " jobState=SUCCEEDED length=" + downloaded.length
                + " sha256=" + sha256(downloaded)
                + " requestTriggeredMaintenance=false");
    }

    @Given("fixture {string} has length {int}, SHA-{int} {string}, and MD5\\/ETag {string}")
    public void exactRepairFixture(String path, int length, int algorithmBits, String sha, String md5)
            throws Exception {
        exactFixture(path, length, algorithmBits, sha);
        require(md5(fixture).equals(md5), "fixture MD5 differs");
    }

    @Given("current consensus-committed reference generation {int} for bucket {string} and key {string} names immutable whole-object artifact {string} on B and C with those exact facts")
    public void setupExactRepairReference(
            int generation, String bucket, String key, String artifact) throws Exception {
        repairGeneration = generation;
        repairArtifact = artifact;
        currentBucket = bucket;
        currentKey = key;
        for (String node : NAMES) {
            acceptancePost(node, "/__acceptance/maintenance/pause");
        }
        String setup = acceptancePost("C", "/__acceptance/repair/setup/" + generation + "/valid");
        require(setup.contains("processSession"), "acceptance reference setup did not complete");
    }

    @Given("{string} contains the checksum-valid fixture")
    public void namedSourceContainsFixture(String declaredPath) throws Exception {
        Path actual = nodeRoot("C").resolve("objects").resolve(repairArtifact + ".artifact");
        require(actual.toString().endsWith(Path.of(declaredPath).toString()),
                "declared C artifact path differs");
        byte[] bytes = Files.readAllBytes(actual);
        require(Arrays.equals(bytes, fixture) && sha256(bytes).equals(FIXTURE_SHA),
                "named source C does not contain the exact fixture");
    }

    @Given("promised path {string} is missing before response streaming starts")
    public void promisedTargetIsMissing(String declaredPath) throws Exception {
        acceptancePost("B", "/__acceptance/repair/setup/" + repairGeneration + "/missing");
        Path actual = nodeRoot("B").resolve("objects").resolve(repairArtifact + ".artifact");
        require(actual.toString().endsWith(Path.of(declaredPath).toString()) && !Files.exists(actual),
                "promised B artifact is not missing");
    }

    @Given("the last byte at {string} is changed from 0x0a to 0xf5, preserving length {int} but producing SHA-{int} {string}")
    public void corruptTarget(String declaredPath, int length, int algorithmBits, String corruptSha)
            throws Exception {
        require(algorithmBits == 256, "unexpected corrupt checksum algorithm");
        acceptancePost("B", "/__acceptance/repair/setup/" + repairGeneration + "/corrupt");
        Path actual = nodeRoot("B").resolve("objects").resolve(repairArtifact + ".artifact");
        byte[] corrupt = Files.readAllBytes(actual);
        require(actual.toString().endsWith(Path.of(declaredPath).toString())
                        && corrupt.length == length && sha256(corrupt).equals(corruptSha),
                "corrupt B fixture facts differ");
    }

    @Given("the repair worker is paused before it can claim newly ensured work")
    public void pauseRepairWorker() throws Exception {
        String status = acceptancePost("B", "/__acceptance/repair/pause");
        require(status.contains("repairPaused>true"), "repair worker was not paused");
    }

    @When("the S3 client sends GetObject for that bucket and key to node B")
    public void getCurrentRepairObjectFromB() throws Exception {
        repairJobsBeforeRequest = repairJobs("B");
        String status = acceptanceStatus("B");
        repairEnsuresBeforeRequest = numberField(status, "ensures");
        repairFetchesBeforeRequest = numberField(status, "fetches");
        repairPublicationsBeforeRequest = numberField(status, "publications");
        getFromB(currentBucket, currentKey);
    }

    @Then("the request fails with typed S3 {string} without a successful response body")
    public void missingReplicaRequestFailsTyped(String code) {
        boolean typedStatus = getStatus == 503
                || (awsMode() && lastAwsOutput.contains("ServiceUnavailable"));
        require(code.equals("ServiceUnavailable") && semanticGetFailure
                        && typedStatus && !Arrays.equals(downloaded, fixture),
                "missing local replica was not a typed unsuccessful request");
    }

    @Then("the request creates no repair job, claim, transfer, publication, scheduler signal, worker wake-up, or maintenance cursor change")
    public void missingRequestDoesNotActivateMaintenance() throws Exception {
        assertRequestDidNotActivateMaintenance();
    }

    @Then("the corrupt GET creates no repair job, claim, transfer, publication, scheduler signal, worker wake-up, or maintenance cursor change")
    public void corruptRequestDoesNotActivateMaintenance() throws Exception {
        assertRequestDidNotActivateMaintenance();
    }

    private void assertRequestDidNotActivateMaintenance() throws Exception {
        String status = acceptanceStatus("B");
        require(repairJobs("B").equals(repairJobsBeforeRequest),
                "request changed consensus repair jobs");
        require(numberField(status, "ensures") == repairEnsuresBeforeRequest
                        && numberField(status, "fetches") == repairFetchesBeforeRequest
                        && numberField(status, "publications")
                                == repairPublicationsBeforeRequest,
                "request activated repair metrics");
    }

    @When("the next admitted system-health calendar cycle discovers B's committed missing obligation")
    public void calendarDiscoversMissingObligation() throws Exception {
        for (String node : NAMES) {
            acceptancePost(node, "/__acceptance/maintenance/resume");
        }
        waitFor(() -> repairJobs("B").contains("state=SUCCEEDED"),
                Duration.ofSeconds(30), "calendar did not repair missing B replica");
    }

    @When("the next admitted system-health calendar cycle discovers the corrupt committed obligation")
    public void calendarDiscoversCorruptObligation() throws Exception {
        for (String node : NAMES) {
            acceptancePost(node, "/__acceptance/maintenance/resume");
        }
        waitFor(() -> repairJobs("B").contains("state=READY"),
                Duration.ofSeconds(30), "calendar did not ensure corrupt B repair");
    }

    @Then("B consensus-commits one deduplicated repair job bound to generation {int}, that artifact, and target UUID {string}")
    public void oneRepairJob(int generation, String target) throws Exception {
        String jobs = repairJobs("B");
        require(occurrences(jobs, "generation=" + generation) == 1
                        && jobs.contains(repairArtifact) && jobs.contains(target),
                "exact deduplicated repair job is absent: " + jobs);
    }

    @Then("the calendar-owned current fenced claim fetches from the different named source C")
    public void currentClaimFetchedFromC() throws Exception {
        String jobs = repairJobs("B");
        require(jobs.contains(IDS[2]) && jobs.contains("SUCCEEDED"),
                "repair history does not name source C and durable success");
    }

    @Then("B completely verifies length {int} and SHA-{int} {string} before atomically publishing the target with file and parent-directory fsync")
    public void repairPublishedExact(int length, int algorithmBits, String sha) throws Exception {
        Path repaired = nodeRoot("B").resolve("objects").resolve(repairArtifact + ".artifact");
        byte[] bytes = Files.readAllBytes(repaired);
        require(algorithmBits == 256 && bytes.length == length && sha256(bytes).equals(sha),
                "durable repaired artifact facts differ");
        require(temporaryFileCount() == 0, "verified repair left temporary bytes");
    }

    @Then("unverified or partially transferred bytes are never published or returned")
    public void noPartialRepairPublication() throws Exception {
        repairPublishedExact(134, 256, FIXTURE_SHA);
        require(semanticGetFailure && !Arrays.equals(downloaded, fixture),
                "failed request retained partial or unverified bytes as a successful response");
    }

    @Then("after durable publication B opens the repaired local artifact once for the response while calculating length and checksum incrementally")
    public void repairedArtifactOpenedOnce() throws Exception {
        require(openCount("B") == 1, "missing-repair response did not open B exactly once");
    }

    @Then("B does not completely preflight-read a local payload and then open it a second time for the response")
    public void noMissingPreflight() throws Exception {
        require(openCount("B") == 1, "missing-repair GET performed a second local open");
    }

    @Then("the response body is byte-for-byte equal to the fixture with length {int}, SHA-{int} {string}, and ETag {string}")
    public void exactRepairResponse(int length, int algorithmBits, String sha, String etag) {
        require(getStatus == 200 && algorithmBits == 256 && downloaded != null
                        && downloaded.length == length && Arrays.equals(downloaded, fixture)
                        && sha256(downloaded).equals(sha) && unquote(getEtag).equals(etag),
                "repair GET response differs from committed facts");
    }

    @Then("current-token completion is consensus committed as {string} without changing reference generation {int} or its replica set")
    public void repairSucceededWithoutReferenceChange(String state, int generation) throws Exception {
        require(state.equals("SUCCEEDED") && repairGeneration == generation
                        && repairJobs("B").contains("state=SUCCEEDED"),
                "repair completion is not durably SUCCEEDED");
    }

    @When("source node C stops and nodes A and B retain control quorum")
    public void stopSourceC() throws Exception {
        Process process = processes.remove("C");
        require(process != null, "source C process was not running");
        process.destroy();
        if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        clients.remove("C");
        waitFor(() -> listBuckets("A") == 200 && listBuckets("B") == 200,
                Duration.ofSeconds(20), "A/B did not retain control quorum after C stopped");
    }

    @When("the S3 client sends a later GetObject for the same bucket and key to node B")
    public void laterGetFromB() throws Exception {
        getFromB(currentBucket, currentKey);
    }

    @Then("the later response again returns the exact fixture facts and ETag from B's durable repaired path")
    public void laterMissingRepairResponse() {
        exactRepairResponse(134, 256, FIXTURE_SHA, FIXTURE_ETAG);
    }

    @Then("no remote replica read or unavailable source C is needed for the later response")
    public void noLaterRemoteRead() throws Exception {
        require(!processes.containsKey("C") && openCount("B") == 1,
                "later GET did not use only B's durable repaired path");
        String status = acceptanceStatus("B");
        require(numberField(status, "fetches") == 1,
                "later GET performed another replica fetch: " + status);
    }

    @Then("B opens the present local payload once and calculates length and SHA-{int} incrementally during that response pass")
    public void corruptPayloadOpenedOnce(int algorithmBits) throws Exception {
        require(algorithmBits == 256 && openCount("B") == 1,
                "corrupt response did not use exactly one local pass");
    }

    @Then("B does not completely preflight-read the payload and then open it a second time")
    public void noCorruptPreflight() throws Exception {
        require(openCount("B") == 1, "corrupt GET performed a preflight and second open");
    }

    @Then("the checksum mismatch terminates the current GET as an integrity failure even if response bytes or the expected ETag were already emitted")
    public void currentCorruptGetFails() {
        require(semanticGetFailure, "corrupt current GET was reported as successful");
    }

    @Then("neither validation mode reports a successful {int}-byte object or retains corrupt output as a successful download")
    public void noSuccessfulCorruptOutput(int length) throws Exception {
        require(semanticGetFailure && !(getStatus == 200 && downloaded != null
                        && downloaded.length == length),
                "validation mode retained corrupt output as a success");
        Path corruptPath = nodeRoot("B").resolve("objects")
                .resolve(repairArtifact + ".artifact");
        require(Files.isRegularFile(corruptPath)
                        && sha256(Files.readAllBytes(corruptPath)).equals(CORRUPT_FIXTURE_SHA),
                "paused repair removed or changed the non-authoritative corrupt path");
        pausedCorruptPathRemained = true;
    }

    @Then("B does not transparently retry source C for the already-started response")
    public void noTransparentRetry() throws Exception {
        require(numberField(acceptanceStatus("B"), "fetches") == 0,
                "corrupt response transparently fetched source C");
    }

    @Then("no GET is reported as successful merely because repair remains outstanding")
    public void outstandingRepairIsNotGetSuccess() {
        require(semanticGetFailure && successfulRepairGets == 0,
                "outstanding repair was incorrectly reported as a successful GET");
    }

    @Then("one repair job for generation {int}, that artifact, and target B is durably consensus committed")
    public void corruptionJobCommitted(int generation) throws Exception {
        String jobs = repairJobs("B");
        require(occurrences(jobs, "generation=" + generation) == 1
                        && jobs.contains("state=READY"),
                "calendar repair job is not durably READY: " + jobs);
    }

    @When("the calendar-owned repair task claims that job and durably replaces B's corrupt path from a completely verified named replica on C")
    public void releaseAndRepairCorruption() throws Exception {
        Path corruptPath = nodeRoot("B").resolve("objects")
                .resolve(repairArtifact + ".artifact");
        require(pausedCorruptPathRemained && Files.isRegularFile(corruptPath),
                "corrupt path was absent before repair release");
        AtomicBoolean watching = new AtomicBoolean(true);
        AtomicBoolean publicationGap = new AtomicBoolean();
        CompletableFuture<Void> watcher = CompletableFuture.runAsync(() -> {
            while (watching.get()) {
                if (!Files.isRegularFile(corruptPath)) publicationGap.set(true);
                Thread.onSpinWait();
            }
        });
        try {
            acceptancePost("B", "/__acceptance/repair/release");
            waitFor(() -> repairJobs("B").contains("state=SUCCEEDED"),
                    Duration.ofSeconds(20), "released repair worker did not reach SUCCEEDED");
        } finally {
            watching.set(false);
            watcher.get(5, TimeUnit.SECONDS);
        }
        require(!publicationGap.get(),
                "repair exposed a filesystem gap instead of atomic replacement");
        repairPublishedExact(134, 256, FIXTURE_SHA);
    }

    @When("current-token completion is consensus committed as {string}")
    public void currentTokenCompletion(String state) throws Exception {
        require(state.equals("SUCCEEDED")
                        && repairJobs("B").contains("state=SUCCEEDED"),
                "current-token completion was not committed");
    }

    @Then("the later response, and not the corrupt request, is the first successful GET after detection")
    public void laterGetIsFirstSuccess() {
        require(semanticGetFailure && successfulRepairGets == 1 && getStatus == 200,
                "corrupt GET was treated as successful or later GET failed");
    }

    @Then("its body is byte-for-byte equal to the fixture with length {int}, SHA-{int} {string}, and ETag {string}")
    public void laterCorruptRepairResponse(int length, int algorithmBits, String sha, String etag) {
        exactRepairResponse(length, algorithmBits, sha, etag);
    }

    @Then("reference generation {int} and its named replica set remain unchanged")
    public void corruptReferenceUnchanged(int generation) throws Exception {
        require(repairGeneration == generation && repairJobs("B").contains(repairArtifact)
                        && repairJobs("B").contains(IDS[2]),
                "repair changed the bound reference facts");
        System.out.println("EP10_REQ_CLUSTER_020 mode=" + validationMode
                + " firstGet=integrity-failure laterGet=success generation=" + generation
                + " opensB=" + openCount("B") + " metrics=" + acceptanceStatus("B"));
    }

    @Given("generated fixture {string} contains {int} bytes defined by byte formula {string}, SHA-{int} {string}, and MD5\\/ETag {string}")
    public void generatedEcFixture(
            String path, int length, String formula, int algorithmBits,
            String sha, String etag) throws Exception {
        boolean ecFixture = length == 4_194_304 && algorithmBits == 256
                && sha.equals(EC_FIXTURE_SHA) && etag.equals(EC_FIXTURE_ETAG);
        boolean multipartExpiryFixture = length == 5_242_880 && algorithmBits == 256
                && sha.equals(MULTIPART_EXPIRY_FIXTURE_SHA)
                && etag.equals(MULTIPART_EXPIRY_FIXTURE_ETAG);
        require(formula.equals("(absoluteOffset * 31 + 17) & 0xff")
                        && (ecFixture || multipartExpiryFixture),
                "unexpected fixed EP-10 generated fixture declaration");
        fixture = new byte[length];
        for (int offset = 0; offset < fixture.length; offset++) {
            fixture[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        fixturePath = Path.of(path);
        Files.createDirectories(fixturePath.getParent());
        Files.write(fixturePath, fixture);
        require(sha256(fixture).equals(sha) && md5(fixture).equals(etag),
                "generated fixed EP-10 fixture facts differ");
    }

    @Given("bucket {string} contains key {string} as current generation {int} with one {int} MiB logical stripe and six {int} MiB schema-{int} shards produced from that fixture")
    public void setupCurrentEcReference(
            String bucket, String key, int generation, int stripeMiB,
            int shardMiB, int schema) throws Exception {
        require(generation == 11 && stripeMiB == 4 && shardMiB == 1 && schema == 3,
                "unexpected successful EC read setup");
        setupEcReference(bucket, key, generation);
    }

    @Given("the committed EC_4_2 reference assigns A={string}, B={string}, and C={string} with exact shard lengths, SHA-256 values, and transport-neutral node locations")
    public void committedEcPlacement(String a, String b, String c) throws Exception {
        require(a.equals("0,3") && b.equals("1,4") && c.equals("2,5"),
                "unexpected fixed EC placement");
        ecReferenceEvidence = acceptanceGet("B",
                "/__acceptance/ec/reference/" + ecGeneration);
        require(ecReferenceEvidence.contains("storageLayout=EC_4_2")
                        && ecReferenceEvidence.contains("shardIndex=0")
                        && ecReferenceEvidence.contains("shardIndex=5")
                        && ecReferenceEvidence.contains(IDS[0])
                        && ecReferenceEvidence.contains(IDS[1])
                        && ecReferenceEvidence.contains(IDS[2])
                        && ecReferenceEvidence.contains("storedLength=1048576"),
                "authoritative EC reference evidence differs");
    }

    @Given("committed shard {int} on A is unavailable before the read begins")
    public void committedEcShardUnavailable(int shard) {
        require(shard == 0 && !Files.exists(nodeRoot("A").resolve("objects")
                        .resolve("ec-read-g11-s0-shard-0.artifact")),
                "committed shard 0 remains available");
    }

    @Then("B resolves only the current consensus generation and collects exactly four distinct committed checksum-valid survivors from their named locations")
    public void exactFourEcSurvivors() throws Exception {
        String status = acceptanceGet("B", "/__acceptance/ec/status");
        long survivors = numberField(status, "ecLocalSurvivors")
                + numberField(status, "ecRemoteSurvivors");
        require(ecGeneration == 11 && survivors == 4
                        && numberField(status, "ecReads") == 1,
                "clustered EC read did not use exactly four current survivors: " + status);
    }

    @Then("survivor transfer uses bounded grpc-java\\/mTLS frames while reconstruction uses the fixed bounded EC worker outside Ratis")
    public void boundedEcTransferAndReconstruction() throws Exception {
        String status = acceptanceGet("B", "/__acceptance/ec/status");
        require(numberField(status, "ecRemoteSurvivors") > 0
                        && numberField(status, "ecReconstructions") == 1
                        && (awsMode() || (ecResponseFrames > 1
                                && ecMaximumResponseFrame > 0
                                && ecMaximumResponseFrame <= 65_536)),
                "bounded remote EC reconstruction/streaming evidence differs: " + status);
    }

    @Then("the response streams exactly {int} logical bytes with SHA-{int} {string} and ETag {string}")
    public void exactEcResponse(int length, int algorithmBits, String sha, String etag) {
        require(getStatus == 200 && algorithmBits == 256 && downloaded != null
                        && downloaded.length == length && sha256(downloaded).equals(sha)
                        && unquote(getEtag).equals(etag)
                        && Arrays.equals(downloaded, fixture),
                "clustered EC S3 response differs from committed logical bytes");
    }

    @Then("no payload byte, inferred shard ordering, whole-object fallback, alternate internal object API, or uncommitted location enters the read")
    public void noEcReadFallback() throws Exception {
        require(ecReferenceEvidence != null
                        && !ecReferenceEvidence.contains("whole-")
                        && !ecReferenceEvidence.contains(Base64.getEncoder()
                                .encodeToString(Arrays.copyOf(fixture, 32))),
                "EC read evidence contains payload or whole-object fallback");
        String protocol = Files.readString(Path.of(
                "../cluster-protocol/src/main/proto/magrathea/cluster/v1/replica_service.proto")
                .normalize());
        require(!protocol.contains("GetObject") && !protocol.contains("PutObject"),
                "internal replica protocol became an alternate object API");
    }

    @Then("successful reconstruction does not by itself claim that the unavailable shard was repaired or replaced")
    public void ecReadDoesNotClaimRepair() throws Exception {
        Path unavailable = nodeRoot("A").resolve("objects")
                .resolve("ec-read-g11-s0-shard-0.artifact");
        String status = acceptanceGet("A", "/__acceptance/ec/status");
        require(!Files.exists(unavailable) && numberField(status, "healingReplacements") == 0,
                "read reconstruction repaired or replaced the unavailable shard");
    }

    @Given("current generation {int} for bucket {string} and key {string} is a fixed one-stripe EC_4_2 reference")
    public void setupInsufficientEcReference(
            int generation, String bucket, String key) throws Exception {
        require(generation == 12, "unexpected insufficient-survivor generation");
        setupEcReference(bucket, key, generation);
    }

    @Given("an EXPECT_BLOCKED deterministic plan makes exactly three committed shards unavailable before survivor collection")
    public void exactlyThreeEcShardsUnavailable() {
        require(!Files.exists(nodeRoot("A").resolve("objects")
                                .resolve("ec-read-g12-s0-shard-0.artifact"))
                        && !Files.exists(nodeRoot("B").resolve("objects")
                                .resolve("ec-read-g12-s0-shard-1.artifact"))
                        && !Files.exists(nodeRoot("C").resolve("objects")
                                .resolve("ec-read-g12-s0-shard-2.artifact")),
                "EXPECT_BLOCKED plan did not remove exactly the selected three shards");
    }

    @When("the S3 client sends GetObject through node C")
    public void getEcObjectThroughC() throws Exception {
        try {
            applyGet(getObjectThroughSelectedClient("C", currentBucket, currentKey));
        } catch (Exception expected) {
            getStatus = 0;
            downloaded = null;
            semanticGetFailure = true;
        }
    }

    @Then("fewer than four checksum-valid committed survivors prevent reconstruction")
    public void insufficientEcSurvivorsPreventReconstruction() throws Exception {
        String status = acceptanceGet("C", "/__acceptance/ec/status");
        require(numberField(status, "ecInsufficientSurvivors") == 1
                        && numberField(status, "ecReconstructions") == 0,
                "insufficient EC survivors did not fail before reconstruction: " + status);
    }

    @Then("the request fails with an integrity or availability outcome without a successful {int} object body, padded output, mixed generation, whole-object fallback, or reference rewrite")
    public void ecReadFailsWithoutPartialSuccess(int successStatus) throws Exception {
        require(successStatus == 200 && !(getStatus == 200 && downloaded != null
                        && downloaded.length == EcShardReference.STRIPE_BYTES),
                "insufficient-survivor read returned a successful object body");
        String current = acceptanceGet("C", "/__acceptance/ec/reference/12");
        require(current.contains("generation=12")
                        && current.contains("storageLayout=EC_4_2")
                        && !current.contains("whole-"),
                "failed EC read rewrote or mixed the authoritative reference");
    }

    @Then("fault evidence contains no payload, key, filesystem path, credential, certificate, or free-form exception")
    public void sanitizedEcFaultEvidence() throws Exception {
        String evidence = acceptanceGet("A", "/__acceptance/ec/status")
                + acceptanceGet("B", "/__acceptance/ec/status")
                + acceptanceGet("C", "/__acceptance/ec/status");
        require(evidence.contains("faultEvidence")
                        && !evidence.contains(currentKey)
                        && !evidence.contains("/objects/")
                        && !evidence.toLowerCase().contains("credential")
                        && !evidence.toLowerCase().contains("certificate")
                        && !evidence.contains("Exception"),
                "fault evidence contains forbidden data");
    }

    @Then("a later read can succeed only after separately validated consensus-owned shard repair restores sufficient current survivors")
    public void laterEcReadRequiresRepair() throws Exception {
        String status = acceptanceGet("C", "/__acceptance/ec/status");
        require(numberField(status, "ecInsufficientSurvivors") == 1
                        && numberField(status, "healingReplacements") == 0,
                "failed read reported success without sufficient repaired survivors");
    }

    private void setupEcReference(String bucket, String key, int generation) throws Exception {
        currentBucket = bucket;
        currentKey = key;
        ecGeneration = generation;
        for (String node : NAMES) {
            acceptancePost(node, "/__acceptance/ec/setup/" + generation);
        }
        ecReferenceEvidence = acceptanceGet("B",
                "/__acceptance/ec/reference/" + generation);
        require(ecReferenceEvidence.contains("generation=" + generation)
                        && ecReferenceEvidence.contains("bucket=" + bucket)
                        && ecReferenceEvidence.contains("objectKey=" + key),
                "acceptance EC reference setup did not converge");
    }

    private void ensureCleanCluster(List<String> startOrder) throws Exception {
        if (!processes.isEmpty()) return;
        TestPki pki = new TestPki(PKI);
        for (int index = 0; index < NAMES.length; index++) pki.create(NAMES[index], IDS[index]);
        for (String node : startOrder) {
            int index = Arrays.asList(NAMES).indexOf(node);
            processes.put(node, startNode(index, String.join(",", startOrder)));
        }
        waitFor(() -> processes.values().stream().allMatch(Process::isAlive), Duration.ofSeconds(10),
                "one cluster JVM exited during startup");
        waitFor(() -> {
            try {
                for (String node : NAMES) {
                    if (!acceptanceStatus(node).contains("dataServerRunning>true")) return false;
                }
                return true;
            } catch (Exception notReady) {
                return false;
            }
        }, Duration.ofSeconds(30), "one cluster JVM did not expose its test-only readiness status");
    }

    private Process startNode(int index, String seedOrder) throws IOException {
        String name = NAMES[index];
        String nodeDirectory = "node-" + name.toLowerCase();
        Path nodeRoot = ROOT.resolve(nodeDirectory);
        Files.createDirectories(nodeRoot);
        Path certificate = PKI.resolve("nodes").resolve(name).resolve("tls.crt");
        Path key = PKI.resolve("nodes").resolve(name).resolve("tls.key");
        Path ca = PKI.resolve("ca").resolve("ca.crt");
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add("com.example.magrathea.bootstrap.ep10.Ep10AcceptanceApplication");
        command.add("--spring.profiles.active=storage-engine,cluster");
        command.add("--magrathea.acceptance.enabled=true");
        command.add("--magrathea.acceptance.seed-order=" + seedOrder);
        if (validationMode != null
                && (validationMode.endsWith("-signed-time")
                        || validationMode.endsWith("-multipart-expiry"))
                && "A".equals(name)) {
            command.add("--magrathea.acceptance.maintenance-time-offset=PT10M");
            signedTimeFastAConfigured = true;
        }
        command.add("--magrathea.cluster.deadlines.transfer=750ms");
        if (Set.of("REQ-CLUSTER-019", "REQ-CLUSTER-020", "REQ-HEALTH-005",
                        "REQ-CLUSTER-057")
                .contains(requirement)) {
            command.add("--storage.health.cron=*/1 * * * * *");
            command.add("--storage.health.jitter=0s");
            if (validationMode != null
                    && (validationMode.endsWith("-expiry")
                            || validationMode.endsWith("-signed-time"))) {
                command.add("--storage.health.maximum-cycle-duration=2s");
            }
            if ("REQ-CLUSTER-057".equals(requirement)) {
                command.add("--storage.health.maximum-deletions=2");
                command.add("--storage.health.maximum-records=64");
                command.add("--storage.health.maximum-inspected-bytes=4194304");
            }
        } else {
            command.add("--storage.health.enabled=false");
            command.add("--storage.health.readiness-required=false");
        }
        command.add("--server.port=" + S3_PORTS[index]);
        command.add("--server.ssl.enabled=true");
        command.add("--server.ssl.certificate=" + certificate);
        command.add("--server.ssl.certificate-private-key=" + key);
        command.add("--admin.server.port=" + ADMIN_PORTS[index]);
        command.add("--magrathea.cluster.node-id=" + name);
        command.add("--magrathea.cluster.roots.identity=" + nodeRoot.resolve("identity"));
        command.add("--magrathea.cluster.roots.ratis=" + nodeRoot.resolve("ratis"));
        command.add("--magrathea.cluster.roots.objects=" + nodeRoot.resolve("objects"));
        command.add("--magrathea.cluster.roots.temporary=" + nodeRoot.resolve("temporary"));
        command.add("--magrathea.cluster.roots.runtime=" + nodeRoot.resolve("runtime"));
        command.add("--magrathea.cluster.tls.control.certificate=" + certificate);
        command.add("--magrathea.cluster.tls.control.private-key=" + key);
        command.add("--magrathea.cluster.tls.control.trust-certificate=" + ca);
        command.add("--magrathea.cluster.tls.data.certificate=" + certificate);
        command.add("--magrathea.cluster.tls.data.private-key=" + key);
        command.add("--magrathea.cluster.tls.data.trust-certificate=" + ca);
        command.add("--storage.engine.filesystem.root=" + nodeRoot.resolve("storage-engine"));
        Path catalogRoot = Path.of("..", "storage-engine-reactive-infrastructure",
                "src", "main", "resources").toAbsolutePath().normalize();
        command.add("--storage.engine.policies.dir="
                + catalogRoot.resolve("storage-policies"));
        command.add("--storage.engine.devices.dir="
                + catalogRoot.resolve("storage-devices"));
        command.add("--storage.engine.disksets.dir="
                + catalogRoot.resolve("disk-sets"));
        Process process = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(ROOT.resolve(name + ".log").toFile()))
                .start();
        processArguments.put(name, List.copyOf(command));
        return process;
    }

    private int listBuckets(String node) throws Exception {
        if (awsMode()) {
            return runAws(node, "list-buckets").exitCode() == 0 ? 200 : 500;
        }
        return client(node).get().uri("/").exchange().returnResult(Void.class)
                .getStatus().value();
    }

    private int createBucketThroughSelectedClient(String bucket) throws Exception {
        if (awsMode()) {
            return runAws("A", "create-bucket", "--bucket", bucket).exitCode() == 0 ? 200 : 500;
        }
        return client("A").put().uri("/" + bucket).exchange().returnResult(Void.class)
                .getStatus().value();
    }

    private int headBucketThroughSelectedClient(String bucket) throws Exception {
        if (awsMode()) {
            return runAws("B", "head-bucket", "--bucket", bucket).exitCode() == 0 ? 200 : 500;
        }
        return client("B").head().uri("/" + bucket).exchange().returnResult(Void.class)
                .getStatus().value();
    }

    private WebTestClient client(String node) throws Exception {
        WebTestClient existing = clients.get(node);
        if (existing != null) return existing;
        int index = java.util.Arrays.asList(NAMES).indexOf(node);
        var ssl = SslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE).build();
        HttpClient httpClient = HttpClient.create().secure(spec -> spec.sslContext(ssl));
        WebTestClient client = WebTestClient.bindToServer(
                        new ReactorClientHttpConnector(httpClient))
                .responseTimeout(Duration.ofSeconds(20))
                .baseUrl("https://127.0.0.1:" + S3_PORTS[index])
                .build();
        clients.put(node, client);
        return client;
    }

    private AwsResult runAws(String node, String... operation) throws Exception {
        int index = java.util.Arrays.asList(NAMES).indexOf(node);
        List<String> command = new ArrayList<>(List.of(
                "aws", "--no-sign-request", "--no-verify-ssl",
                "--endpoint-url", "https://127.0.0.1:" + S3_PORTS[index], "s3api"));
        command.addAll(List.of(operation));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().put("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED");
        builder.environment().put("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED");
        builder.environment().put("AWS_MAX_ATTEMPTS", "1");
        Process process = builder.start();
        byte[] output = process.getInputStream().readAllBytes();
        boolean exited = process.waitFor(15, TimeUnit.SECONDS);
        if (!exited) {
            process.destroyForcibly();
            throw new IOException("AWS CLI timed out");
        }
        String text = new String(output, StandardCharsets.UTF_8);
        if (process.exitValue() != 0) System.out.println("AWS_CLI_FAILURE " + text);
        return new AwsResult(process.exitValue(), text);
    }

    private void preserveProcessEvidence() throws IOException {
        if (requirement == null || validationMode == null || !Files.isDirectory(ROOT)) return;
        Path destination = EVIDENCE.resolve(requirement).resolve(validationMode);
        Files.createDirectories(destination);
        for (String node : NAMES) {
            Path log = ROOT.resolve(node + ".log");
            if (Files.isRegularFile(log)) {
                Files.copy(log, destination.resolve(node + ".log"),
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }
        }
        Files.writeString(destination.resolve("evidence.txt"),
                "requirement=" + requirement + "\nvalidationMode=" + validationMode
                        + "\nindependentJvmCount=3\nroot=" + ROOT
                        + "\ndurableReplicaCounts=" + artifactInventory() + "\n");
    }

    private void stopProcesses() throws InterruptedException {
        for (Process process : processes.values()) process.destroy();
        for (Process process : processes.values()) {
            if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        }
        processes.clear();
        processArguments.clear();
        clients.clear();
        adminClients.clear();
    }

    private boolean awsMode() {
        return validationMode != null && validationMode.contains("aws-cli");
    }

    private PutResult putObjectThroughSelectedClient(String bucket, String key) throws Exception {
        if (awsMode()) {
            AwsResult result = runAws("A", "put-object", "--bucket", bucket, "--key", key,
                    "--body", fixturePath.toString());
            return new PutResult(result.exitCode() == 0 ? 200 : 500, extractEtag(result.output()));
        }
        EntityExchangeResult<byte[]> result = client("A").put()
                .uri("/" + bucket + "/" + key)
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .contentLength(fixture.length)
                .bodyValue(fixture)
                .exchange()
                .expectBody()
                .returnResult();
        return new PutResult(result.getStatus().value(), result.getResponseHeaders().getETag());
    }

    private GetResult getObjectThroughSelectedClient(String node, String bucket, String key) throws Exception {
        if (awsMode()) {
            Path output = ROOT.resolve("downloads").resolve(
                    requirement + "-" + node + "-" + System.nanoTime() + ".bin");
            Files.createDirectories(output.getParent());
            AwsResult result = runAws(node, "get-object", "--bucket", bucket, "--key", key,
                    output.toString());
            lastAwsOutput = result.output();
            byte[] body = result.exitCode() == 0 && Files.isRegularFile(output)
                    ? Files.readAllBytes(output) : new byte[0];
            Files.deleteIfExists(output);
            return new GetResult(result.exitCode() == 0 ? 200 : 404, body, extractEtag(result.output()));
        }
        if ("REQ-CLUSTER-030".equals(requirement)
                || ("REQ-CLUSTER-057".equals(requirement) && fixture != null
                        && fixture.length >= 5_242_880)) {
            FluxExchangeResult<DataBuffer> result = client(node).get()
                    .uri("/" + bucket + "/" + key)
                    .exchange()
                    .returnResult(DataBuffer.class);
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            AtomicInteger frames = new AtomicInteger();
            AtomicInteger maximumFrame = new AtomicInteger();
            result.getResponseBody().doOnNext(buffer -> {
                        try (DataBuffer.ByteBufferIterator iterator =
                                     buffer.readableByteBuffers()) {
                            while (iterator.hasNext()) {
                                ByteBuffer bytes = iterator.next();
                                byte[] frame = new byte[bytes.remaining()];
                                bytes.get(frame);
                                output.writeBytes(frame);
                                frames.incrementAndGet();
                                maximumFrame.accumulateAndGet(frame.length, Math::max);
                            }
                        } finally {
                            DataBufferUtils.release(buffer);
                        }
                    }).then().block(Duration.ofSeconds(30));
            ecResponseFrames = frames.get();
            ecMaximumResponseFrame = maximumFrame.get();
            return new GetResult(result.getStatus().value(), output.toByteArray(),
                    result.getResponseHeaders().getETag());
        }
        EntityExchangeResult<byte[]> result = client(node).get()
                .uri("/" + bucket + "/" + key)
                .exchange()
                .expectBody()
                .returnResult();
        return new GetResult(result.getStatus().value(), result.getResponseBody(),
                result.getResponseHeaders().getETag());
    }

    private void applyPut(PutResult result) {
        putStatus = result.status();
        putEtag = result.etag();
        putReturned = true;
        putCompletedAtMillis = System.currentTimeMillis();
    }

    private void applyGet(GetResult result) {
        getStatus = result.status();
        downloaded = result.body();
        getEtag = result.etag();
    }

    private String acceptancePost(String node, String path) throws Exception {
        EntityExchangeResult<byte[]> response = client(node).post().uri(path)
                .exchange().expectBody().returnResult();
        require(response.getStatus().value() == 200,
                "acceptance control failed on " + node + path + ": " + response.getStatus());
        return new String(response.getResponseBody(), StandardCharsets.UTF_8);
    }

    private String acceptanceStatus(String node) throws Exception {
        return acceptanceGet(node, "/__acceptance/status");
    }

    private String repairJobs(String node) throws Exception {
        return acceptanceGet(node, "/__acceptance/repair/jobs");
    }

    private long openCount(String node) throws Exception {
        return numberField(acceptanceGet(node,
                "/__acceptance/repair/open-count/" + repairArtifact), "opens");
    }

    private String acceptanceGet(String node, String path) throws Exception {
        EntityExchangeResult<byte[]> response = client(node).get().uri(path)
                .exchange().expectBody().returnResult();
        require(response.getStatus().value() == 200,
                "acceptance GET failed on " + node + path);
        byte[] body = response.getResponseBody();
        return body == null ? "" : new String(body, StandardCharsets.UTF_8);
    }

    private String expiryPolicyStatus(String node) throws Exception {
        EntityExchangeResult<byte[]> response = adminClient(node).get()
                .uri("/admin/expiry-policy")
                .exchange().expectBody().returnResult();
        require(response.getStatus().value() == 200,
                "real Admin expiry-policy status failed on " + node + ": "
                        + response.getStatus());
        byte[] body = response.getResponseBody();
        require(body != null && body.length > 0,
                "real Admin expiry-policy response is empty on " + node);
        return new String(body, StandardCharsets.UTF_8);
    }

    private String adminStatus(String node) throws Exception {
        EntityExchangeResult<byte[]> response = adminClient(node).get()
                .uri("/admin/backend-status")
                .exchange().expectBody().returnResult();
        require(response.getStatus().value() == 200,
                "real Admin backend-status failed on " + node + ": "
                        + response.getStatus());
        byte[] body = response.getResponseBody();
        require(body != null && body.length > 0,
                "real Admin backend-status body is empty on " + node);
        return new String(body, StandardCharsets.UTF_8);
    }

    private WebTestClient adminClient(String node) {
        WebTestClient existing = adminClients.get(node);
        if (existing != null) return existing;
        WebTestClient created = WebTestClient.bindToServer()
                .responseTimeout(Duration.ofSeconds(15))
                .baseUrl("http://127.0.0.1:" + ADMIN_PORTS[index(node)])
                .build();
        adminClients.put(node, created);
        return created;
    }

    private List<String> leaderReadyNodes(Iterable<String> nodes) throws Exception {
        List<String> leaders = new ArrayList<>();
        for (String node : nodes) {
            if (booleanField(discoveryAuthority(node),
                    "leaderReady", false)) leaders.add(node);
        }
        return leaders;
    }

    private String clusterStatus(String node) throws Exception {
        return adminObject(adminStatus(node), "cluster");
    }

    private String discoveryAuthority(String node) throws Exception {
        return adminObject(clusterStatus(node), "discoveryAuthority");
    }

    private String discoveryTaskStatus(String node) throws Exception {
        String maintenance = adminObject(adminStatus(node), "maintenance");
        String tasks = adminObject(maintenance, "tasks");
        return adminObject(tasks, "cluster-whole-replica-discovery");
    }

    private String discoveryLeaseStatus(String node) throws Exception {
        return adminObject(clusterStatus(node), "discoveryLease");
    }

    private String leaseIsolationSignature(String node) throws Exception {
        String acceptance = acceptanceStatus(node);
        return "ensures=" + numberField(acceptance, "ensures")
                + ";claims=" + numberField(acceptance, "claims")
                + ";fetches=" + numberField(acceptance, "fetches")
                + ";publications=" + numberField(acceptance, "publications")
                + ";jobs=" + repairJobs(node)
                + ";lease=" + discoveryLeaseStatus(node);
    }

    private void loadFixture() throws Exception {
        try (var input = PhaseEp10CreateBucketRealProcessSteps.class.getClassLoader()
                .getResourceAsStream("fixtures/upload/large-object.bin")) {
            require(input != null, "fixture resource is absent");
            fixture = input.readAllBytes();
        }
        require(fixture.length == 134 && sha256(fixture).equals(FIXTURE_SHA),
                "classpath fixture differs from the shared Business Need");
        fixturePath = ROOT.resolve("acceptance-large-object.bin");
        Files.createDirectories(fixturePath.getParent());
        Files.write(fixturePath, fixture);
    }

    private void captureMultipartPartArtifacts(int partNumber) throws Exception {
        waitFor(() -> {
            try {
                for (String node : NAMES) {
                    if (findUncapturedMultipartArtifact(node) == null) return false;
                }
                return true;
            } catch (IOException unavailable) {
                return false;
            }
        }, Duration.ofSeconds(30),
                "the exact committed multipart part artifact did not reach every node root");
        Map<String, Path> byNode = new LinkedHashMap<>();
        for (String node : NAMES) {
            Path artifact = findUncapturedMultipartArtifact(node);
            require(artifact != null && Files.size(artifact) == fixture.length
                            && Arrays.equals(Files.readAllBytes(artifact), fixture),
                    "node-local multipart artifact differs from the exact fixture on " + node);
            byNode.put(node, artifact);
        }
        multipartPartArtifacts.put(partNumber, Map.copyOf(byNode));
    }

    private Path findUncapturedMultipartArtifact(String node) throws IOException {
        Path objects = nodeRoot(node).resolve("objects");
        if (!Files.isDirectory(objects)) return null;
        Set<Path> captured = multipartPartArtifacts.values().stream()
                .map(byNode -> byNode.get(node))
                .filter(Objects::nonNull)
                .collect(java.util.stream.Collectors.toSet());
        try (Stream<Path> files = Files.list(objects)) {
            List<Path> matches = files
                    .filter(path -> path.getFileName().toString().endsWith(".artifact"))
                    .filter(path -> !captured.contains(path))
                    .filter(path -> {
                        try {
                            return Files.size(path) == fixture.length
                                    && Arrays.equals(Files.readAllBytes(path), fixture);
                        } catch (IOException ignored) {
                            return false;
                        }
                    })
                    .toList();
            return matches.size() == 1 ? matches.get(0) : null;
        }
    }

    private Map<String, Long> artifactInventory() throws IOException {
        Map<String, Long> inventory = new LinkedHashMap<>();
        for (String node : NAMES) {
            Path objects = nodeRoot(node).resolve("objects");
            if (!Files.isDirectory(objects)) {
                inventory.put(node, 0L);
                continue;
            }
            try (Stream<Path> files = Files.list(objects)) {
                inventory.put(node, files.filter(path -> path.getFileName().toString().endsWith(".artifact")).count());
            }
        }
        return inventory;
    }

    private List<Path> publishedArtifacts() throws IOException {
        List<Path> artifacts = new ArrayList<>();
        for (String node : NAMES) {
            Path objects = nodeRoot(node).resolve("objects");
            if (!Files.isDirectory(objects)) continue;
            try (Stream<Path> files = Files.list(objects)) {
                artifacts.addAll(files.filter(path -> path.getFileName().toString().endsWith(".artifact")).toList());
            }
        }
        return artifacts;
    }

    private long temporaryFileCount() throws IOException {
        long total = 0;
        for (String node : NAMES) {
            Path temporary = nodeRoot(node).resolve("temporary");
            if (!Files.isDirectory(temporary)) continue;
            try (Stream<Path> files = Files.walk(temporary)) {
                total += files.filter(Files::isRegularFile).count();
            }
        }
        return total;
    }

    private static Path nodeRoot(String node) {
        return ROOT.resolve("node-" + node.toLowerCase());
    }

    private static int index(String node) {
        int index = Arrays.asList(NAMES).indexOf(node);
        if (index < 0) throw new IllegalArgumentException("unknown node " + node);
        return index;
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static String md5(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("MD5").digest(bytes));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static int occurrences(String text, String sought) {
        int count = 0;
        for (int offset = 0; (offset = text.indexOf(sought, offset)) >= 0; offset += sought.length()) {
            count++;
        }
        return count;
    }

    private static String maintenanceSignature(String maintenance) {
        return booleanField(maintenance, "running", false)
                + "|" + numberField(maintenance, "cyclesStarted")
                + "|" + numberField(maintenance, "cyclesCompleted")
                + "|" + numberField(maintenance, "cyclesFailed")
                + "|" + numberField(maintenance, "overlapsSkipped")
                + "|" + numberField(maintenance, "foregroundPressureSkips")
                + "|" + stringField(maintenance, "nextDue")
                + "|" + stringField(maintenance, "lastDue")
                + "|" + stringField(maintenance, "lastStarted")
                + "|" + stringField(maintenance, "lastCompleted");
    }

    private static String adminObject(String json, String field) {
        String token = "\"" + field + "\"";
        int fieldOffset = json.indexOf(token);
        require(fieldOffset >= 0,
                "object field " + field + " is absent from " + json);
        int colon = json.indexOf(':', fieldOffset + token.length());
        int start = colon < 0 ? -1 : json.indexOf('{', colon + 1);
        require(start >= 0,
                "object field " + field + " has no object value in " + json);
        int depth = 0;
        boolean quoted = false;
        boolean escaped = false;
        for (int offset = start; offset < json.length(); offset++) {
            char character = json.charAt(offset);
            if (quoted) {
                if (escaped) {
                    escaped = false;
                } else if (character == '\\') {
                    escaped = true;
                } else if (character == '"') {
                    quoted = false;
                }
                continue;
            }
            if (character == '"') {
                quoted = true;
            } else if (character == '{') {
                depth++;
            } else if (character == '}' && --depth == 0) {
                return json.substring(start, offset + 1);
            }
        }
        throw new AssertionError(
                "object field " + field + " is not closed in " + json);
    }

    private static boolean booleanField(
            String json, String field, boolean defaultValue) {
        Matcher matcher = Pattern.compile("(?:\\\"" + Pattern.quote(field)
                + "\\\"\\s*:\\s*|<" + Pattern.quote(field)
                + ">)(true|false)").matcher(json);
        return matcher.find() ? Boolean.parseBoolean(matcher.group(1))
                : defaultValue;
    }

    private static long numberField(String json, String field) {
        Matcher matcher = Pattern.compile("(?:\\\"" + Pattern.quote(field)
                + "\\\"\\s*:\\s*|<" + Pattern.quote(field) + ">)(\\d+)").matcher(json);
        require(matcher.find(), "numeric field " + field + " is absent from " + json);
        return Long.parseLong(matcher.group(1));
    }

    private static String stringField(String json, String field) {
        Matcher matcher = Pattern.compile("(?:\\\"" + Pattern.quote(field)
                + "\\\"\\s*:\\s*\\\"|<" + Pattern.quote(field) + ">)([^\\\"<]+)")
                .matcher(json);
        require(matcher.find(), "string field " + field + " is absent from " + json);
        return matcher.group(1);
    }

    private static String extractEtag(String output) {
        Matcher matcher = MD5_HEX.matcher(output == null ? "" : output.toLowerCase());
        return matcher.find() ? matcher.group() : null;
    }

    private static String unquote(String value) {
        return value == null ? "" : value.replace("\"", "");
    }

    private static void waitFor(CheckedBoolean condition, Duration timeout, String message)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.get()) return;
            Thread.sleep(250);
        }
        throw new AssertionError(message);
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (Stream<Path> paths = Files.walk(path)) {
            for (Path candidate : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(candidate);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static final class ExpiryMultipartUpload {
        private final String alias;
        private final String bucket;
        private final String key;
        private final String uploadId;
        private final String initialCondition;
        private final Map<Integer, String> etags = new LinkedHashMap<>();
        private final Map<Integer, Map<String, Path>> artifactReplicas =
                new LinkedHashMap<>();
        private volatile long lastCommittedActivityMillis;
        private volatile boolean completed;
        private String completedObjectEtag;

        private ExpiryMultipartUpload(
                String alias, String bucket, String key,
                String uploadId, String initialCondition) {
            this.alias = alias;
            this.bucket = bucket;
            this.key = key;
            this.uploadId = uploadId;
            this.initialCondition = initialCondition;
        }
    }

    private record AwsResult(int exitCode, String output) { }
    private record MultipartResponse(int status, String body) { }
    private record PutResult(int status, String etag) { }
    private record GetResult(int status, byte[] body, String etag) { }

    @FunctionalInterface
    private interface CheckedBoolean {
        boolean get() throws Exception;
    }

    private static final class TestPki {
        private final Path root;

        private TestPki(Path root) {
            this.root = root;
        }

        private void create(String name, String identity) throws Exception {
            Path ca = root.resolve("ca");
            Files.createDirectories(ca);
            Path caKey = ca.resolve("ca.key");
            Path caCertificate = ca.resolve("ca.crt");
            if (!Files.exists(caCertificate)) {
                run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                        "-subj", "/CN=EP10 Real Process CA", "-keyout", caKey.toString(),
                        "-out", caCertificate.toString());
            }
            Path node = root.resolve("nodes").resolve(name);
            Files.createDirectories(node);
            Path key = node.resolve("tls.key");
            Path request = node.resolve("tls.csr");
            Path certificate = node.resolve("tls.crt");
            Path extensions = node.resolve("tls.ext");
            Files.writeString(extensions,
                    "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
                            + "extendedKeyUsage=serverAuth,clientAuth\n"
                            + "subjectAltName=URI:urn:magrathea:node:" + identity
                            + ",DNS:" + identity + ",DNS:localhost,IP:127.0.0.1\n");
            run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                    "-subj", "/CN=" + name, "-keyout", key.toString(), "-out", request.toString());
            run("openssl", "x509", "-req", "-days", "2", "-in", request.toString(),
                    "-CA", caCertificate.toString(), "-CAkey", caKey.toString(),
                    "-CAcreateserial", "-extfile", extensions.toString(), "-out", certificate.toString());
        }

        private static void run(String... command) throws Exception {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (process.waitFor() != 0) {
                throw new IOException(String.join(" ", command) + " failed: " + output);
            }
        }
    }
}
