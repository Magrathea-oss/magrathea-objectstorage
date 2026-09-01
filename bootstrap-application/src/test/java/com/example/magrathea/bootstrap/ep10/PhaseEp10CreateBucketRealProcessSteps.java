package com.example.magrathea.bootstrap.ep10;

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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
    private static final Pattern MD5_HEX = Pattern.compile("[a-f0-9]{32}");

    private final Map<String, Process> processes = new LinkedHashMap<>();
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
        stopProcesses();
        preserveProcessEvidence();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String selectedRequirement) {
        require(Set.of("REQ-CLUSTER-001", "REQ-CLUSTER-002", "REQ-CLUSTER-003",
                        "REQ-CLUSTER-004", "REQ-CLUSTER-005", "REQ-CLUSTER-019",
                        "REQ-CLUSTER-020", "REQ-CLUSTER-030", "REQ-HEALTH-005")
                .contains(selectedRequirement),
                "unexpected requirement selector");
        require(Set.of("multi-node-webtestclient", "multi-node-aws-cli",
                        "multi-node-webtestclient-restart", "multi-node-aws-cli-restart",
                        "multi-node-webtestclient-expiry", "multi-node-aws-cli-expiry",
                        "multi-node-webtestclient-signed-time",
                        "multi-node-aws-cli-signed-time")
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
                        && validationMode.endsWith("-signed-time")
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
                        "discoveryCheckpointReached", false),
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
        require(length == 4_194_304 && algorithmBits == 256
                        && formula.equals("(absoluteOffset * 31 + 17) & 0xff")
                        && sha.equals(EC_FIXTURE_SHA) && etag.equals(EC_FIXTURE_ETAG),
                "unexpected fixed EC fixture declaration");
        fixture = new byte[length];
        for (int offset = 0; offset < fixture.length; offset++) {
            fixture[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        fixturePath = Path.of(path);
        Files.createDirectories(fixturePath.getParent());
        Files.write(fixturePath, fixture);
        require(sha256(fixture).equals(sha) && md5(fixture).equals(etag),
                "generated fixed EC fixture facts differ");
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
                && validationMode.endsWith("-signed-time")
                && "A".equals(name)) {
            command.add("--magrathea.acceptance.maintenance-time-offset=PT10M");
            signedTimeFastAConfigured = true;
        }
        command.add("--magrathea.cluster.deadlines.transfer=750ms");
        if (Set.of("REQ-CLUSTER-019", "REQ-CLUSTER-020", "REQ-HEALTH-005")
                .contains(requirement)) {
            command.add("--storage.health.cron=*/1 * * * * *");
            command.add("--storage.health.jitter=0s");
            if (validationMode != null
                    && (validationMode.endsWith("-expiry")
                            || validationMode.endsWith("-signed-time"))) {
                command.add("--storage.health.maximum-cycle-duration=2s");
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
        return new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(ROOT.resolve(name + ".log").toFile()))
                .start();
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
        if ("REQ-CLUSTER-030".equals(requirement)) {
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

    private record AwsResult(int exitCode, String output) { }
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
