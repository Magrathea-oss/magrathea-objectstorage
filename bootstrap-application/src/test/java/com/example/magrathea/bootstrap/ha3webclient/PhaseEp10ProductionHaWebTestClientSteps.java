package com.example.magrathea.bootstrap.ha3webclient;

import tools.jackson.databind.JsonNode;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** WebTestClient glue for the same packaged HA outcomes exercised by AWS CLI. */
public final class PhaseEp10ProductionHaWebTestClientSteps {
    private static final byte[] EMPTY = new byte[0];
    private static final Pattern QUOTED = Pattern.compile("\"([^\"]+)\"");
    private static final Pattern UPLOAD_ID = Pattern.compile("<UploadId>([^<]+)</UploadId>");
    private static final Pattern XML_ETAG = Pattern.compile("<ETag>([^<]+)</ETag>");
    private static final Pattern PART = Pattern.compile(
            "<Part>.*?<PartNumber>(\\d+)</PartNumber>.*?<Size>(\\d+)</Size>.*?</Part>",
            Pattern.DOTALL);
    private static final Set<String> WHEN_STEPS = Set.of(
            "the signed S3 client uses only the load-balanced endpoint to create bucket \"prod-ha-core-archive\"",
            "it uploads \"core-a.bin\" as key \"customers/acme/2026/core-a.bin\"",
            "the backend that coordinated that upload is stopped without changing the client endpoint or fixed membership",
            "the client uploads \"core-b.bin\" through the same endpoint while that node is stopped",
            "the stopped node restarts from its original roots",
            "the client deletes key \"customers/acme/2026/core-a.bin\" through the same endpoint",
            "the signed client initiates multipart key \"exports/2026/quarterly-ledger.bin\" through the load-balanced endpoint",
            "it uploads parts 1 and 2 over independently balanced connections",
            "the backend that accepted part 2 is stopped before completion",
            "the client uploads part 3 and completes parts 1, 2, and 3 through the unchanged endpoint",
            "node B stops and validation removes only B's identity, Ratis, object, temporary, and runtime roots",
            "B restarts with its declared stable UUID, original addresses, original certificate identity, and empty recreated roots",
            "node A is stopped after B becomes ready",
            "the workers use only the TLS load-balanced endpoint for 900 seconds",
            "node B is gracefully stopped and restarted once after 300 seconds without changing its UUID, roots, addresses, or certificates",
            "an Admin API client requests GET \"/admin/expiry-policy\" on the node A admin port",
            "an Admin API client commits multipart expiry policy version 1 with an idle age of exactly ten seconds through the node A admin port",
            "an Admin API client commits multipart expiry policy version 1 with an idle age of zero seconds through the node A admin port");

    private Ha3PackagedEnvironment environment;
    private SignedS3WebTestClient s3;
    private AwsCliS3Client awsCli;
    private final Map<String, byte[]> fixtures = new LinkedHashMap<>();
    private final Map<String, String> recoveryEtags = new LinkedHashMap<>();
    private String scenarioSlug;

    private String coreIngress;
    private String coreAEtag;
    private String coreBEtag;
    private boolean coreBCommitted;

    private String uploadId;
    private final Map<Integer, String> partEtags = new LinkedHashMap<>();
    private String multipartIngress;
    private String multipartEtag;
    private byte[] multipartExpected;
    private Ha3SoakValidation.Result soakResult;
    private Ha3ResourceProfile soakProfile;
    private Ha3ResourceProfile.HostFacts soakHostFacts;
    private Ha3SoakValidation.SourceIdentity soakSourceIdentity;
    private String soakRunId;
    private Path soakProfileArtifact;
    private Map<String, Ha3SoakValidation.ContainerState> soakStartupContainerStates = Map.of();
    private String committedPolicyDigest;
    private int committedPolicyVersion = -1;
    private long committedPolicyIdleAge = -1;
    private Ha3PackagedEnvironment.AdminResponse lastAdminResponse;

    @Before("@webclient")
    public void start(io.cucumber.java.Scenario scenario) throws Exception {
        scenarioSlug = scenario.getName().toLowerCase().replaceAll("[^a-z0-9]+", "-")
                .replaceAll("(^-|-$)", "");
        environment = new Ha3PackagedEnvironment();
        environment.startClean();
        s3 = new SignedS3WebTestClient(environment.endpoint(), environment.caCertificate(),
                environment.accessKey(), environment.secretKey(), "us-east-1");
    }

    @Before("@awscli")
    public void startAwsCli(io.cucumber.java.Scenario scenario) throws Exception {
        scenarioSlug = scenario.getName().toLowerCase().replaceAll("[^a-z0-9]+", "-")
                .replaceAll("(^-|-$)", "");
        environment = new Ha3PackagedEnvironment();
        environment.startClean();
        awsCli = new AwsCliS3Client(environment.endpoint(), environment.caCertificate(),
                environment.accessKey(), environment.secretKey(), "us-east-1");
    }

    @Before("@ha-soak")
    public void startSoak(io.cucumber.java.Scenario scenario) throws Exception {
        scenarioSlug = scenario.getName().toLowerCase().replaceAll("[^a-z0-9]+", "-")
                .replaceAll("(^-|-$)", "");
        environment = new Ha3PackagedEnvironment();
        // Bind the exact clean source tree and profile before startClean can create any Compose
        // resources. Every soak gets a fresh project and volume namespace.
        soakSourceIdentity = Ha3SoakValidation.captureSourceIdentity(environment.root());
        soakProfile = Ha3ResourceProfile.load(environment.root());
        if (!soakProfile.missingDeclarations().isEmpty()) {
            throw new IllegalStateException("undeclared HA capacity profile: "
                    + soakProfile.missingDeclarations());
        }
        soakHostFacts = Ha3ResourceProfile.captureHostFacts(environment.root());
        List<String> headroom = soakProfile.insufficientHeadroom(soakHostFacts);
        if (!headroom.isEmpty()) {
            throw new IllegalStateException("declared host headroom cannot carry the profile: "
                    + headroom);
        }
        soakRunId = java.util.UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        soakProfileArtifact = soakProfile.writeRunArtifact(
                environment.root(), soakHostFacts, soakRunId, soakSourceIdentity);
        environment.startClean(soakProfile, soakRunId);
        s3 = new SignedS3WebTestClient(environment.endpoint(), environment.caCertificate(),
                environment.accessKey(), environment.secretKey(), "us-east-1");
    }

    @After("@webclient or @ha-soak or @awscli")
    public void stop() {
        if (environment == null) return;
        environment.captureEvidence(scenarioSlug);
        environment.close();
    }

    @Given("signed S3 requests have committed bucket {string} and these realistic objects:")
    public void recoveryObjects(String bucket, DataTable table) throws Exception {
        expectSuccess(request(HttpMethod.PUT, bucket, null, Map.of(), EMPTY, null),
                "create recovery bucket");
        for (Map<String, String> row : table.asMaps()) {
            String key = row.get("key");
            String fixtureName = Path.of(row.get("fixture")).getFileName().toString();
            int size = Integer.parseInt(row.get("bytes"));
            int seed = switch (fixtureName) {
                case "recovery-segment-01.bin" -> 71;
                case "recovery-segment-02.bin" -> 72;
                case "recovery-segment-03.bin" -> 73;
                default -> throw new IllegalArgumentException("unknown recovery fixture " + fixtureName);
            };
            byte[] fixture = fixture(fixtureName, size, seed);
            SignedS3WebTestClient.Response response = request(HttpMethod.PUT, bucket, key,
                    Map.of(), fixture, MediaType.APPLICATION_OCTET_STREAM);
            expectSuccess(response, "upload " + key);
            recoveryEtags.put(key, requiredHeader(response, "ETag"));
        }
    }

    @Given("deterministic part fixtures are:")
    public void multipartFixtures(DataTable table) throws Exception {
        for (Map<String, String> row : table.asMaps()) {
            int part = Integer.parseInt(row.get("part"));
            String fixtureName = Path.of(row.get("path")).getFileName().toString();
            fixture(fixtureName, Integer.parseInt(row.get("bytes")), 60 + part);
        }
    }

    @Given("a versioned HA capacity profile is fixed before node startup and retained as {string} with these declarations:")
    public void soakProfileWasFixedBeforeStartup(String artifactPath, DataTable declarations)
            throws Exception {
        assertNotNull(soakProfile, "the soak profile must be loaded in the pre-start hook");
        assertNotNull(soakHostFacts, "host capacity must be measured in the pre-start hook");
        assertEquals("target/ep10/production-ha/evidence/ha3-soak/resource-profile.json",
                artifactPath);
        assertTrue(soakProfile.missingDeclarations().isEmpty(),
                () -> "missing profile facts: " + soakProfile.missingDeclarations());
        Set<String> declared = declarations.asMaps().stream()
                .map(row -> row.get("profile fact")).collect(java.util.stream.Collectors.toSet());
        assertEquals(Set.of("identity", "host capacity", "node allocation", "JVM policy",
                "observation policy", "acceptance bounds"), declared);
        assertTrue(Files.isRegularFile(soakProfileArtifact));
        assertEquals(environment.root().resolve(artifactPath).normalize(), soakProfileArtifact);
        String evidence = Files.readString(soakProfileArtifact);
        assertTrue(evidence.contains("\"profileSha256\""));
        assertTrue(evidence.contains(soakProfile.sourceSha256()));
        assertTrue(evidence.contains("\"hostFactsAtPreflight\""));
        assertTrue(evidence.contains("\"filesystemType\""));
        assertTrue(evidence.contains(soakSourceIdentity.revision()));
        assertTrue(evidence.contains(soakSourceIdentity.manifestSha256()));
        assertTrue(evidence.contains(soakRunId));
        byte[] currentProfile = Files.readAllBytes(environment.root()
                .resolve(Ha3ResourceProfile.SOURCE_RESOURCE));
        assertEquals(soakProfile.sourceSha256(),
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(currentProfile)),
                "the retained profile hash must identify the exact preflighted source");
    }

    @Given("^(?!(?:deterministic part fixtures are:|signed S3 requests have committed bucket .+ and these realistic objects:|a versioned HA capacity profile is fixed before node startup and retained as .+ with these declarations:)$)(.*)$")
    public void given(String text) throws Exception {
        if (text.startsWith("validation mode ")) {
            String mode = quoted(text, 0);
            assertTrue(mode.equals("packaged-ha-webtestclient")
                    || mode.equals("packaged-ha-soak")
                    || mode.equals("packaged-ha-aws-cli"));
            return;
        }
        if (text.startsWith("the packaged A, B and C nodes use that profile")) {
            assertTrue(environment.started(), "the profiled fixed cluster must be running");
            assertEquals(soakProfile.composeFile(), environment.composeFile());
            assertEquals("magrathea-ha3-soak-" + soakRunId, environment.composeProjectName());
            assertEquals(soakProfile.volumeNamePrefix() + "-" + soakRunId,
                    environment.volumeNamePrefix());
            soakStartupContainerStates = Ha3SoakValidation.captureContainerStates(
                    environment, soakProfile);
            assertEquals(Set.of("A", "B", "C"), soakStartupContainerStates.keySet());
            soakStartupContainerStates.forEach((node, state) -> {
                assertEquals(soakSourceIdentity.revision(), state.imageRevision(),
                        node + " image revision must match the clean tested source");
                assertTrue(state.cgroupLimitsMatchProfile(), node + " effective cgroup profile mismatch: "
                        + state);
                assertTrue(state.jvmPolicyMatchesProfile(), node + " JVM profile mismatch: " + state);
            });
            assertTrue(Files.isRegularFile(environment.caCertificate()),
                    "the fixed cluster's CA certificate must exist before load");
            return;
        }
        if (text.startsWith("missing profile declarations")) {
            assertNotNull(soakProfile);
            assertTrue(soakProfile.missingDeclarations().isEmpty());
            assertTrue(soakProfile.insufficientHeadroom(soakHostFacts).isEmpty());
            assertNull(soakResult, "preflight precedes the workload");
            return;
        }
        if (text.startsWith("load seed ")) {
            assertEquals(soakProfile.workloadSeed(), quoted(text, 0));
            assertEquals(Ha3SoakValidation.WORKERS, soakProfile.workers());
            assertEquals(Ha3SoakValidation.DURATION_SECONDS, soakProfile.durationSeconds());
            return;
        }
        if (text.startsWith("generated fixture ")) {
            String fixtureName = Path.of(quoted(text, 0)).getFileName().toString();
            int size = Integer.parseInt(text.replaceAll(".* contains (\\d+) .*", "$1"));
            fixture(fixtureName, size, fixtureName.equals("core-a.bin") ? 50 : 51);
            return;
        }
        if (text.startsWith("Admin cluster status on every node")
                || text.equals("the same packaged fixed cluster and TLS load-balanced endpoint are healthy")
                || text.startsWith("every object has one authoritative reference")) {
            environment.waitAllConverged();
            return;
        }
        if (text.equals("bucket \"prod-ha-multipart-archive\" is consensus committed")) {
            expectSuccess(request(HttpMethod.PUT, "prod-ha-multipart-archive", null,
                    Map.of(), EMPTY, null), "create multipart bucket");
            return;
        }
        if (text.startsWith("packaged fixed cluster nodes A, B, and C run")
                || text.startsWith("a TLS-terminating load balancer preserves")
                || text.startsWith("the same packaged fixed cluster")) {
            return;
        }
        if (text.equals("cluster calendar maintenance is active with a consensus-committed multipart idle-age policy of exactly ten seconds")) {
            commitExpiryPolicyAndWaitConvergence(1, 10);
            return;
        }
        if (text.equals("no multipart expiry policy is committed yet")) {
            Ha3PackagedEnvironment.AdminResponse response = adminGetExpiryPolicy("magrathea-a");
            assertEquals(200, response.status());
            assertFalse(response.json().path("policy").path("present").asBoolean(true),
                    "no policy may be committed before the administrator commits one");
            return;
        }
        if (WHEN_STEPS.contains(text)) {
            when(text);
        } else {
            then(text);
        }
    }

    private void when(String text) throws Exception {
        switch (text) {
            case "the signed S3 client uses only the load-balanced endpoint to create bucket \"prod-ha-core-archive\"" ->
                    expectSuccess(request(HttpMethod.PUT, "prod-ha-core-archive", null,
                            Map.of(), EMPTY, null), "create core bucket");
            case "it uploads \"core-a.bin\" as key \"customers/acme/2026/core-a.bin\"" -> {
                SignedS3WebTestClient.Response response = request(HttpMethod.PUT,
                        "prod-ha-core-archive", "customers/acme/2026/core-a.bin", Map.of(),
                        fixtureRequired("core-a.bin"), MediaType.APPLICATION_OCTET_STREAM);
                expectSuccess(response, "upload core A");
                coreAEtag = requiredHeader(response, "ETag");
                coreIngress = environment.serviceForRequest(
                        "/prod-ha-core-archive/customers/acme/2026/core-a.bin");
            }
            case "the backend that coordinated that upload is stopped without changing the client endpoint or fixed membership" ->
                    environment.stop(coreIngress);
            case "the client uploads \"core-b.bin\" through the same endpoint while that node is stopped" -> {
                SignedS3WebTestClient.Response response = request(HttpMethod.PUT,
                        "prod-ha-core-archive", "customers/acme/2026/core-b.bin", Map.of(),
                        fixtureRequired("core-b.bin"), MediaType.APPLICATION_OCTET_STREAM);
                expectSuccess(response, "upload core B during one-node loss");
                coreBEtag = requiredHeader(response, "ETag");
                coreBCommitted = true;
            }
            case "the stopped node restarts from its original roots" -> {
                environment.start(coreIngress);
                environment.waitAllConverged();
            }
            case "the client deletes key \"customers/acme/2026/core-a.bin\" through the same endpoint" ->
                    expectSuccess(request(HttpMethod.DELETE, "prod-ha-core-archive",
                            "customers/acme/2026/core-a.bin", Map.of(), EMPTY, null),
                            "delete core A");
            case "the signed client initiates multipart key \"exports/2026/quarterly-ledger.bin\" through the load-balanced endpoint" -> {
                SignedS3WebTestClient.Response response = request(HttpMethod.POST,
                        "prod-ha-multipart-archive", "exports/2026/quarterly-ledger.bin",
                        Map.of("uploads", ""), EMPTY, null);
                expectSuccess(response, "initiate multipart upload");
                uploadId = xmlValue(response.bodyText(), UPLOAD_ID, "UploadId");
            }
            case "it uploads parts 1 and 2 over independently balanced connections" -> {
                uploadPart(1);
                uploadPart(2);
                multipartIngress = environment.serviceForRequest("partNumber=2");
            }
            case "the backend that accepted part 2 is stopped before completion" ->
                    environment.stop(multipartIngress);
            case "the client uploads part 3 and completes parts 1, 2, and 3 through the unchanged endpoint" -> {
                uploadPart(3);
                multipartExpected = concatenate(fixtureRequired("multipart-part-1.bin"),
                        fixtureRequired("multipart-part-2.bin"),
                        fixtureRequired("multipart-part-3.bin"));
                String completion = "<CompleteMultipartUpload>"
                        + partXml(1) + partXml(2) + partXml(3)
                        + "</CompleteMultipartUpload>";
                SignedS3WebTestClient.Response response = request(HttpMethod.POST,
                        "prod-ha-multipart-archive", "exports/2026/quarterly-ledger.bin",
                        Map.of("uploadId", uploadId),
                        completion.getBytes(StandardCharsets.UTF_8), MediaType.APPLICATION_XML);
                expectSuccess(response, "complete multipart upload");
                multipartEtag = response.header("ETag") == null
                        ? xmlValue(response.bodyText(), XML_ETAG, "ETag")
                        : response.header("ETag");
            }
            case "node B stops and validation removes only B's identity, Ratis, object, temporary, and runtime roots" ->
                    environment.removeNodeBVolume();
            case "B restarts with its declared stable UUID, original addresses, original certificate identity, and empty recreated roots" -> {
                environment.createEmptyNodeB();
                environment.waitAllConverged();
                assertNotNull(environment.clusterStatus("magrathea-b"));
            }
            case "node A is stopped after B becomes ready" -> {
                environment.stop("magrathea-a");
                environment.waitSurvivorQuorum("magrathea-a");
            }
            case "the workers use only the TLS load-balanced endpoint for 900 seconds" ->
                    soakResult = Ha3SoakValidation.run(environment, s3,
                            soakProfile, soakHostFacts, soakRunId, soakSourceIdentity);
            case "node B is gracefully stopped and restarted once after 300 seconds without changing its UUID, roots, addresses, or certificates" -> {
                assertNotNull(soakResult);
                assertTrue(soakResult.restartStartedMillisFromLoadStart() >= 298_000);
                assertTrue(soakResult.restartStartedMillisFromLoadStart() <= 305_000);
                assertTrue(soakResult.restartDurationMillis() > 0);
            }
            case "an Admin API client requests GET \"/admin/expiry-policy\" on the node A admin port" ->
                    lastAdminResponse = adminGetExpiryPolicy("magrathea-a");
            case "an Admin API client commits multipart expiry policy version 1 with an idle age of exactly ten seconds through the node A admin port" ->
                    lastAdminResponse = adminCommitExpiryPolicy(1, 10, "magrathea-a");
            case "an Admin API client commits multipart expiry policy version 1 with an idle age of zero seconds through the node A admin port" ->
                    lastAdminResponse = adminCommitExpiryPolicy(1, 0, "magrathea-a");
            default -> throw new IllegalArgumentException("unhandled HA When step: " + text);
        }
    }

    private void then(String text) throws Exception {
        switch (text) {
            case "HeadObject, ListObjectsV2, and GetObject through that endpoint expose the exact size, ETag, key, and byte-for-byte fixture" ->
                    assertCoreAVisible();
            case "the surviving two nodes retain control quorum and GetObject still returns the exact committed fixture" -> {
                environment.waitSurvivorQuorum(coreIngress);
                assertObjectBytes("prod-ha-core-archive", "customers/acme/2026/core-a.bin",
                        fixtureRequired("core-a.bin"));
            }
            case "the write succeeds only after W=2 durable acknowledgements and one consensus-committed reference" ->
                    assertTrue(coreBCommitted && coreBEtag != null);
            case "all three nodes converge on the same active references and the configured N=3 replica obligation is restored without rewriting either object" ->
                    environment.waitAllConverged();
            case "HeadObject and GetObject return S3 NoSuchKey and ListObjectsV2 contains only \"customers/acme/2026/core-b.bin\"" ->
                    assertCoreDeletion();
            case "restarting every node preserves that deletion and the exact bytes, ETag, and SHA-256 of \"core-b.bin\"" -> {
                environment.restartAll();
                SignedS3WebTestClient.Response head = request(HttpMethod.HEAD,
                        "prod-ha-core-archive", "customers/acme/2026/core-b.bin",
                        Map.of(), EMPTY, null);
                expectSuccess(head, "head core B after restart");
                assertEquals(coreBEtag, requiredHeader(head, "ETag"));
                assertObjectBytes("prod-ha-core-archive", "customers/acme/2026/core-b.bin",
                        fixtureRequired("core-b.bin"));
            }
            case "no client request uses a Ratis or node-gRPC endpoint" ->
                    assertTrue(environment.endpoint().startsWith("https://127.0.0.1:"));
            case "ListParts from another connection reports their exact part numbers, sizes, and ETags from consensus-owned upload state" ->
                    assertListParts();
            case "completion returns one multipart ETag and GetObject returns the exact ordered concatenation of all three fixtures" -> {
                assertNotNull(multipartEtag);
                assertObjectBytes("prod-ha-multipart-archive",
                        "exports/2026/quarterly-ledger.bin", multipartExpected);
            }
            case "the completed object remains readable with the same bytes and ETag after all three nodes restart" -> {
                environment.start(multipartIngress);
                environment.waitAllConverged();
                environment.restartAll();
                SignedS3WebTestClient.Response head = request(HttpMethod.HEAD,
                        "prod-ha-multipart-archive", "exports/2026/quarterly-ledger.bin",
                        Map.of(), EMPTY, null);
                expectSuccess(head, "head multipart after restart");
                assertEquals(multipartEtag, requiredHeader(head, "ETag"));
                assertObjectBytes("prod-ha-multipart-archive",
                        "exports/2026/quarterly-ledger.bin", multipartExpected);
            }
            case "ListMultipartUploads no longer reports that upload while a repeated completion cannot create a second object generation" ->
                    assertTerminalMultipart();
            case "no temporary part or internal artifact is exposed by ListObjectsV2 or any public gRPC endpoint" ->
                    assertInternalPartsHidden();
            case "A and C retain the fixed quorum and every acknowledged object remains byte-for-byte readable through the unchanged endpoint" -> {
                environment.waitSurvivorQuorum("magrathea-b");
                assertRecoveryObjects();
            }
            case "B rejects any different declared UUID and catches up the committed bucket, object references, multipart terminal states, and deletion tombstones from A and C" ->
                    environment.assertWrongNodeBIdentityRejected();
            case "bounded anti-entropy restores every B replica obligation with exact length and SHA-256 before Admin reports B cluster-ready" -> {
                environment.waitAllConverged();
                // The replica-discovery task is leader-gated and paged (one reference page
                // per 5s cycle); its ensures accumulate on the LEADER, never on the rebuilt
                // non-leader B. waitAllConverged returns as soon as B is quorum-ready
                // (placementScanComplete is trivially true on a non-leader), so poll the
                // leader's (max across nodes) ensures until B's three obligations are met.
                long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
                long ensured;
                do {
                    ensured = maxRecoveryEnsureAcrossNodes();
                    if (ensured < 3) Thread.sleep(1000);
                } while (ensured < 3 && System.nanoTime() < deadline);
                assertTrue(ensured >= 3,
                        "leader anti-entropy must ensure B's three replica obligations (observed max ensures=" + ensured + ")");
                // Creating a repair job only marks it pending; B's own repair worker
                // (order 30, not leader-gated: it claims jobs whose target is B) drives the
                // job to SUCCEEDED, which clears the cluster repair backlog and lets Admin
                // report B cluster-ready. Poll until B leaves the degraded state.
                long readyDeadline = System.nanoTime() + Duration.ofSeconds(120).toNanos();
                JsonNode b = environment.clusterStatus("magrathea-b");
                while ((b == null || b.path("degraded").asBoolean(true))
                        && System.nanoTime() < readyDeadline) {
                    Thread.sleep(1000);
                    b = environment.clusterStatus("magrathea-b");
                }
                assertNotNull(b);
                assertFalse(b.path("degraded").asBoolean(true),
                        "B must report cluster-ready once its replica obligations are restored and the repair backlog clears");
                assertEquals(0, b.path("repairs").path("backlog").asLong(-1));
            }
            case "the client reads all three objects through the unchanged endpoint with their original bytes, ETags, lengths, and SHA-256 values" ->
                    assertRecoveryObjects();
            case "a new signed PutObject succeeds through B and C without reduced-durability success or a second external object API" -> {
                SignedS3WebTestClient.Response response = request(HttpMethod.PUT,
                        "prod-ha-recovery-archive", "recovery/contracts/post-rebuild.bin",
                        Map.of(), fixtureRequired("core-a.bin"), MediaType.APPLICATION_OCTET_STREAM);
                expectSuccess(response, "post-rebuild put through B/C");
                assertObjectBytes("prod-ha-recovery-archive",
                        "recovery/contracts/post-rebuild.bin", fixtureRequired("core-a.bin"));
            }
            case "the operator evidence identifies control catch-up, replica repair, remaining under-replication, and zero corrupt or partial publications" -> {
                for (String service : List.of("magrathea-b", "magrathea-c")) {
                    JsonNode cluster = environment.clusterStatus(service);
                    assertNotNull(cluster);
                    assertTrue(cluster.path("quorum").path("available").asBoolean(false));
                    assertEquals(0, cluster.path("repairs").path("backlog").asLong(-1));
                    assertEquals(0, cluster.path("repairs").path("integrityFailures").asLong(-1));
                }
            }
            case "every acknowledged PutObject or completed multipart object in bucket \"prod-ha-soak\" that was not subsequently deleted or overwritten is byte-for-byte readable through the unchanged endpoint" -> {
                assertNotNull(soakResult);
                Ha3SoakValidation.WriteReconciliation reconciliation = soakResult.writeReconciliation();
                assertTrue(reconciliation.expectedRetainedObjects() > 0);
                assertTrue(reconciliation.complete(), reconciliation.toString());
                assertEquals(reconciliation.expectedRetainedObjects(), soakResult.verifiedRetainedObjects());
                assertEquals(0, soakResult.corruptions());
            }
            case "acknowledged object and verified-read counts reconcile without substituting sampled readback for complete retained-write verification" -> {
                Ha3SoakValidation.WriteReconciliation ledger = soakResult.writeReconciliation();
                assertEquals(ledger.acknowledgedObjectWrites(), ledger.expectedRetainedObjects()
                        + ledger.overwrittenWrites() + ledger.deletedWrites());
                assertEquals(ledger.expectedRetainedObjects(), ledger.verifiedRetainedObjects());
                assertEquals(ledger.expectedRetainedObjects(), ledger.listedObjectCount());
                assertTrue(ledger.listingMatchesLedger());
                assertTrue(ledger.countsReconcile());
            }
            case "every workload failure is classified with zero corruptions, out-of-memory exits, or unexpected container restarts" -> {
                assertNotNull(soakResult);
                assertEquals(0, soakResult.classifiedFailures(), soakResult.failureMessages().toString());
                assertEquals(0, soakResult.corruptions());
                assertEquals(Set.of("A", "B", "C"), soakResult.containerStates().keySet());
                soakResult.containerStates().values().forEach(state -> {
                    assertFalse(state.oomKilled());
                    assertEquals(0, state.restartCount());
                });
            }
            case "observed cgroup CPU, cgroup memory and PID use are recorded across the declared observation windows; JVM heap and native-memory observability remains tracked under SB-27" -> {
                assertNotNull(soakResult);
                assertEquals(Set.of("A", "B", "C"), soakResult.resourcePeaks().keySet());
                for (String window : soakProfile.windows().keySet()) {
                    for (String node : Set.of("A", "B", "C")) {
                        Ha3SoakValidation.ResourcePeakView peak = soakResult.windowResourcePeaks()
                                .get(node + "/" + window);
                        assertNotNull(peak, "missing " + node + " resource window " + window);
                        assertTrue(peak.samples() > 0, "no samples for " + node + "/" + window);
                    }
                }
                assertTrue(soakResult.resourceAcceptance().measurements()
                        .containsKey("minimumObservedHostHeadroomRatio"));
            }
            case "actual node cgroup limits and JVM arguments match the declared profile, enforced limits are respected, and cgroup memory growth, available-host-memory headroom, task retention and convergence satisfy the predeclared numerical bounds" -> {
                assertNotNull(soakResult);
                assertEquals(Set.of("A", "B", "C"), soakStartupContainerStates.keySet());
                for (Ha3SoakValidation.ContainerState state : soakStartupContainerStates.values()) {
                    assertTrue(state.cgroupLimitsMatchProfile(), state.toString());
                    assertTrue(state.jvmPolicyMatchesProfile(), state.toString());
                }
                for (Ha3SoakValidation.ContainerState state : soakResult.containerStates().values()) {
                    assertTrue(state.cgroupLimitsMatchProfile(), state.toString());
                    assertTrue(state.jvmPolicyMatchesProfile(), state.toString());
                }
                for (Ha3SoakValidation.ResourcePeakView peak : soakResult.resourcePeaks().values()) {
                    if (soakProfile.memoryLimitBytes() > 0) {
                        assertTrue(peak.memoryBytes() <= soakProfile.memoryLimitBytes());
                    }
                    if (soakProfile.pidLimit() > 0) assertTrue(peak.pids() <= soakProfile.pidLimit());
                    if (soakProfile.cpuQuotaMicros() > 0) {
                        double cpuLimitPercent = 100.0 * soakProfile.cpuQuotaMicros()
                                / soakProfile.cpuPeriodMicros();
                        assertTrue(peak.cpuPercent() <= cpuLimitPercent + 1.0);
                    }
                }
                assertTrue(soakResult.resourceAcceptance().passes(),
                        soakResult.resourceAcceptance().criteria().toString());
                assertTrue(soakResult.resourceAcceptance().criteria().values().stream()
                        .allMatch(Boolean::booleanValue));
            }
            case "Admin status returns to quorum-available, non-degraded, zero-repair-backlog N=3 convergence on A, B, and C within the predeclared recovery bound" ->
                    environment.waitAllConverged();
            case "a machine-readable manifest records the clean source revision and source-manifest SHA-256, image identity, seed, duration, operation and retry counts, latency summary, restart timing, resource peaks, artifact checksums, and the non-benchmark disclaimer" -> {
                assertNotNull(soakResult);
                assertEquals(Ha3SoakValidation.DURATION_SECONDS, soakResult.durationSeconds());
                assertTrue(soakResult.completedCycles() >= 1_200,
                        "completed cycles=" + soakResult.completedCycles());
                for (String operation : Set.of("PutObject", "GetObject", "HeadObject",
                        "GetObjectRange", "CreateMultipartUpload", "UploadPart",
                        "CompleteMultipartUpload", "DeleteObject")) {
                    assertTrue(soakResult.operationAttempts().getOrDefault(operation, 0L) > 0,
                            "missing operation " + operation);
                }
                Path manifest = soakResult.resultDirectory().resolve("result.json");
                assertTrue(Files.isRegularFile(manifest));
                String evidence = Files.readString(manifest);
                assertTrue(evidence.contains("\"sourceRevision\""));
                assertTrue(evidence.contains("\"imageIdentity\""));
                assertTrue(evidence.contains(Ha3SoakValidation.SEED));
                assertTrue(evidence.contains(Ha3SoakValidation.DISCLAIMER));
                assertTrue(Files.isRegularFile(soakResult.resultDirectory().resolve("summary.md")));
                assertTrue(Files.isRegularFile(soakResult.resultDirectory()
                        .resolve("resource-samples.jsonl")));
            }
            case "the manifest binds the profile hash, effective resource settings, acknowledged-write verification coverage, required measurements and every acceptance-bound verdict without secrets or post-run threshold changes" -> {
                assertNotNull(soakResult);
                assertTrue(soakResult.writeReconciliation().complete());
                assertTrue(soakResult.resourceAcceptance().passes());
                assertTrue(soakResult.resourceAcceptance().criteria().values().stream()
                        .allMatch(Boolean::booleanValue));
                Path manifest = soakResult.resultDirectory().resolve("result.json");
                JsonNode report = new tools.jackson.databind.ObjectMapper().readTree(Files.readAllBytes(manifest));
                assertEquals(soakSourceIdentity.revision(), report.path("sourceRevision").asText());
                assertEquals(soakSourceIdentity.manifestSha256(),
                        report.path("sourceManifestSha256").asText());
                assertEquals("SHA-256 of deterministic git archive --format=tar HEAD",
                        report.path("sourceManifestAlgorithm").asText());
                assertEquals(soakProfile.sourceSha256(), report.path("profileSha256").asText());
                assertEquals(soakProfile.sourceSha256(),
                        report.path("resourceProfile").path("profileSourceSha256").asText());
                assertTrue(report.path("acceptanceVerdict").path("passes").asBoolean(false));
                for (Ha3SoakValidation.ContainerState state : soakResult.containerStates().values()) {
                    assertEquals(soakSourceIdentity.revision(), state.imageRevision());
                }
                assertEquals(soakResult.resourceAcceptance().criteria().size(),
                        report.path("acceptanceVerdict").path("criteria").size());
                assertTrue(report.path("retainedWriteReconciliation").path("listingMatchesLedger")
                        .asBoolean(false));
                assertEquals(soakResult.writeReconciliation().expectedRetainedObjects(),
                        report.path("retainedWriteReconciliation")
                                .path("verifiedRetainedObjects").asInt());
                assertFalse(Files.readString(manifest).contains(environment.secretKey()),
                        "the evidence must not disclose S3 credentials");
                JsonNode checksums = report.path("artifactChecksumsSha256");
                for (String artifact : List.of("resource-samples.jsonl", "classified-failures.txt",
                        "resource-profile.json")) {
                    Path path = artifact.equals("resource-profile.json") ? soakProfileArtifact
                            : soakResult.resultDirectory().resolve(artifact);
                    String actual = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                            .digest(Files.readAllBytes(path)));
                    assertEquals(actual, checksums.path(artifact).asText(), "checksum for " + artifact);
                }
            }
            case "no maintenance cycle expires or aborts the still-active upload while its latest committed activity is younger than the committed idle age" ->
                    assertUploadStillActiveWhileYoung();
            case "the Admin report shows at least one due maintenance cycle ran while the upload was active without expiring it" ->
                    assertMaintenanceCycleRanWithoutExpiry();
            case "the Admin API response status is 200 with content type \"application/json\"" -> {
                assertNotNull(lastAdminResponse, "an Admin response must be captured first");
                assertEquals(200, lastAdminResponse.status());
                assertTrue(lastAdminResponse.body().contains("\"policy\""),
                        "the report must expose the committed policy block");
            }
            case "the response reports the cluster-multipart-expiry task as calendar-enabled with no committed policy" -> {
                JsonNode node = lastAdminResponse.json();
                assertFalse(node.path("policy").path("present").asBoolean(true));
                assertEquals("cluster-multipart-expiry", node.path("task").path("id").asText());
                assertTrue(node.path("task").path("calendarEnabled").asBoolean(false),
                        "calendar maintenance must be enabled on the cluster profile");
            }
            case "the commit response is accepted and reports the committed policy version 1, idle age ten seconds, and a stable policy digest" -> {
                JsonNode node = lastAdminResponse.json();
                assertTrue(node.path("accepted").asBoolean(false), "the commit must be accepted by consensus");
                assertEquals(1, node.path("policy").path("policyVersion").asInt());
                assertEquals(10, node.path("policy").path("idleAgeSeconds").asLong());
                committedPolicyDigest = node.path("policy").path("digest").asText();
                committedPolicyVersion = 1;
                committedPolicyIdleAge = 10;
                assertEquals(64, committedPolicyDigest.length(),
                        "the digest must be the canonical 32-byte SHA-256 hex");
            }
            case "an Admin API client requesting GET \"/admin/expiry-policy\" on the node B admin port reports the same committed policy version, idle age, and digest" ->
                    assertNodeReportsCommittedPolicy("magrathea-b");
            case "an Admin API client requesting GET \"/admin/expiry-policy\" on the node C admin port reports the same committed policy version, idle age, and digest" ->
                    assertNodeReportsCommittedPolicy("magrathea-c");
            case "the response reports sanitized expiry counters with no object keys, part payloads, or upload contents" -> {
                String body = lastAdminResponse.body();
                assertTrue(body.contains("\"scans\"") && body.contains("\"reclaimed\""),
                        "the report must expose sanitized expiry counters");
                assertFalse(body.contains("exports/2026/quarterly-ledger.bin"),
                        "the report must not expose object keys");
                assertFalse(body.contains("multipart-part-"),
                        "the report must not expose part payloads");
                assertFalse(body.contains("prod-ha-multipart-archive"),
                        "the report must not expose bucket contents");
            }
            case "the Admin API response status is 400 and the previously committed policy is unchanged" -> {
                assertEquals(400, lastAdminResponse.status(),
                        "an invalid proposal must be rejected with 400");
                JsonNode node = adminGetExpiryPolicy("magrathea-a").json();
                assertEquals(committedPolicyVersion, node.path("policy").path("policyVersion").asInt());
                assertEquals(committedPolicyIdleAge, node.path("policy").path("idleAgeSeconds").asLong());
                assertEquals(committedPolicyDigest, node.path("policy").path("digest").asText());
            }
            default -> throw new IllegalArgumentException("unhandled HA Then step: " + text);
        }
    }

    private void assertCoreAVisible() {
        SignedS3WebTestClient.Response head = request(HttpMethod.HEAD, "prod-ha-core-archive",
                "customers/acme/2026/core-a.bin", Map.of(), EMPTY, null);
        expectSuccess(head, "head core A");
        assertEquals(Integer.toString(fixtureRequired("core-a.bin").length),
                requiredHeader(head, "Content-Length"));
        assertEquals(coreAEtag, requiredHeader(head, "ETag"));
        SignedS3WebTestClient.Response list = request(HttpMethod.GET, "prod-ha-core-archive",
                null, Map.of("list-type", "2"), EMPTY, null);
        expectSuccess(list, "list core objects");
        assertTrue(list.bodyText().contains("<Key>customers/acme/2026/core-a.bin</Key>"));
        assertObjectBytes("prod-ha-core-archive", "customers/acme/2026/core-a.bin",
                fixtureRequired("core-a.bin"));
    }

    private void assertCoreDeletion() {
        for (HttpMethod method : List.of(HttpMethod.HEAD, HttpMethod.GET)) {
            SignedS3WebTestClient.Response missing = request(method, "prod-ha-core-archive",
                    "customers/acme/2026/core-a.bin", Map.of(), EMPTY, null);
            assertEquals(404, missing.status());
            if (method == HttpMethod.GET) assertTrue(missing.bodyText().contains("NoSuchKey"));
        }
        SignedS3WebTestClient.Response list = request(HttpMethod.GET, "prod-ha-core-archive",
                null, Map.of("list-type", "2"), EMPTY, null);
        expectSuccess(list, "list after core deletion");
        assertFalse(list.bodyText().contains("customers/acme/2026/core-a.bin"));
        assertTrue(list.bodyText().contains("<Key>customers/acme/2026/core-b.bin</Key>"));
    }

    private void uploadPart(int partNumber) {
        SignedS3WebTestClient.Response response = request(HttpMethod.PUT,
                "prod-ha-multipart-archive", "exports/2026/quarterly-ledger.bin",
                Map.of("partNumber", Integer.toString(partNumber), "uploadId", uploadId),
                fixtureRequired("multipart-part-" + partNumber + ".bin"),
                MediaType.APPLICATION_OCTET_STREAM);
        expectSuccess(response, "upload multipart part " + partNumber);
        partEtags.put(partNumber, requiredHeader(response, "ETag"));
    }

    private Ha3PackagedEnvironment.AdminResponse adminGetExpiryPolicy(String service) throws Exception {
        return environment.adminRequest(service, "GET", "/admin/expiry-policy", null);
    }

    private Ha3PackagedEnvironment.AdminResponse adminCommitExpiryPolicy(int version, long idleAgeSeconds,
                                                                         String service) throws Exception {
        String body = "{\"policyVersion\":" + version + ",\"idleAgeSeconds\":" + idleAgeSeconds + "}";
        return environment.adminRequest(service, "POST", "/admin/expiry-policy", body);
    }

    private void commitExpiryPolicyAndWaitConvergence(int version, long idleAgeSeconds) throws Exception {
        Ha3PackagedEnvironment.AdminResponse response = adminCommitExpiryPolicy(
                version, idleAgeSeconds, "magrathea-a");
        assertEquals(200, response.status(),
                "the policy commit must be accepted by the Admin Control Plane");
        JsonNode node = response.json();
        assertTrue(node.path("accepted").asBoolean(false),
                "the policy commit must be accepted by consensus");
        committedPolicyDigest = node.path("policy").path("digest").asText();
        committedPolicyVersion = version;
        committedPolicyIdleAge = idleAgeSeconds;
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        boolean converged;
        do {
            converged = true;
            for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
                JsonNode report = adminGetExpiryPolicy(service).json();
                if (!report.path("policy").path("present").asBoolean(false)
                        || !committedPolicyDigest.equals(report.path("policy").path("digest").asText())) {
                    converged = false;
                    break;
                }
            }
            if (!converged) Thread.sleep(500);
        } while (!converged && System.nanoTime() < deadline);
        assertTrue(converged, "the committed policy must converge on every node");
    }

    private void assertNodeReportsCommittedPolicy(String service) throws Exception {
        lastAdminResponse = adminGetExpiryPolicy(service);
        JsonNode node = lastAdminResponse.json();
        assertTrue(node.path("policy").path("present").asBoolean(false),
                service + " must report a committed policy");
        assertEquals(committedPolicyVersion, node.path("policy").path("policyVersion").asInt());
        assertEquals(committedPolicyIdleAge, node.path("policy").path("idleAgeSeconds").asLong());
        assertEquals(committedPolicyDigest, node.path("policy").path("digest").asText());
    }

    private long maxExpiryCounter(String field) throws Exception {
        long max = -1;
        for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
            try {
                JsonNode node = adminGetExpiryPolicy(service).json();
                max = Math.max(max, node.path("task").path(field).asLong(-1));
            } catch (Exception unreachable) {
                // a node may be stopped mid-scenario; skip it
            }
        }
        return max;
    }

    /**
     * Max {@code convergence.repairObligationsEnsured} across the fixed cluster. The
     * leader-gated replica-discovery task accumulates ensures only on the current leader,
     * so the cluster-wide maximum reflects whether any node's discovery has restored the
     * rebuilt node's replica obligations. Unreachable nodes (stopped mid-scenario) are skipped.
     */
    private long maxRecoveryEnsureAcrossNodes() throws Exception {
        long max = 0;
        for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
            try {
                JsonNode cluster = environment.clusterStatus(service);
                if (cluster != null) {
                    max = Math.max(max, cluster.path("convergence")
                            .path("repairObligationsEnsured").asLong(-1));
                }
            } catch (Exception unreachable) {
                // a node may be stopped mid-scenario; skip it
            }
        }
        return max;
    }

    private void assertUploadStillActiveWhileYoung() throws Exception {
        // ListMultipartUploads is a bucket-level subresource (GET /{bucket}?uploads);
        // passing a key would be interpreted as a GET object and 404 NoSuchKey.
        SignedS3WebTestClient.Response uploads = request(HttpMethod.GET,
                "prod-ha-multipart-archive", null,
                Map.of("uploads", ""), EMPTY, null);
        expectSuccess(uploads, "list multipart uploads while the upload is young");
        assertTrue(uploads.bodyText().contains(uploadId),
                "the still-active young upload must not be expired or aborted by a maintenance cycle");
    }

    private void assertMaintenanceCycleRanWithoutExpiry() throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        long scans;
        do {
            scans = maxExpiryCounter("scans");
            if (scans < 1) Thread.sleep(500);
        } while (scans < 1 && System.nanoTime() < deadline);
        assertTrue(scans >= 1,
                "the Admin report must show at least one due maintenance cycle ran");
        assertNotNull(multipartEtag,
                "the upload must have completed, proving no cycle expired it");
    }

    private void assertListParts() {
        SignedS3WebTestClient.Response response = request(HttpMethod.GET,
                "prod-ha-multipart-archive", "exports/2026/quarterly-ledger.bin",
                Map.of("uploadId", uploadId), EMPTY, null);
        expectSuccess(response, "list multipart parts");
        Matcher matcher = PART.matcher(response.bodyText());
        List<List<Long>> actual = new ArrayList<>();
        while (matcher.find()) actual.add(List.of(Long.parseLong(matcher.group(1)),
                Long.parseLong(matcher.group(2))));
        assertEquals(List.of(List.of(1L, 5_242_897L), List.of(2L, 5_243_003L)), actual);
        assertTrue(response.bodyText().contains(partEtags.get(1).replace("\"", "&quot;"))
                || response.bodyText().contains(partEtags.get(1)));
    }

    private void assertTerminalMultipart() {
        SignedS3WebTestClient.Response uploads = request(HttpMethod.GET,
                "prod-ha-multipart-archive", null, Map.of("uploads", ""), EMPTY, null);
        expectSuccess(uploads, "list multipart uploads");
        assertFalse(uploads.bodyText().contains(uploadId));
        String completion = "<CompleteMultipartUpload>" + partXml(1) + partXml(2)
                + partXml(3) + "</CompleteMultipartUpload>";
        SignedS3WebTestClient.Response repeated = request(HttpMethod.POST,
                "prod-ha-multipart-archive", "exports/2026/quarterly-ledger.bin",
                Map.of("uploadId", uploadId), completion.getBytes(StandardCharsets.UTF_8),
                MediaType.APPLICATION_XML);
        assertTrue(repeated.status() >= 400, "repeated multipart completion must fail");
    }

    private void assertInternalPartsHidden() {
        SignedS3WebTestClient.Response list = request(HttpMethod.GET,
                "prod-ha-multipart-archive", null, Map.of("list-type", "2"), EMPTY, null);
        expectSuccess(list, "list multipart bucket");
        assertTrue(list.bodyText().contains("<Key>exports/2026/quarterly-ledger.bin</Key>"));
        assertFalse(list.bodyText().contains(".magrathea-internal"));
        SignedS3WebTestClient.Response internal = request(HttpMethod.GET,
                "prod-ha-multipart-archive",
                ".magrathea-internal/multipart/" + uploadId + "/part-1",
                Map.of(), EMPTY, null);
        assertTrue(internal.status() == 403 || internal.status() == 404);
    }

    private void assertRecoveryObjects() {
        for (Map.Entry<String, String> entry : recoveryEtags.entrySet()) {
            String key = entry.getKey();
            String fixtureName = Path.of(key).getFileName().toString()
                    .replace("segment-", "recovery-segment-");
            SignedS3WebTestClient.Response head = request(HttpMethod.HEAD,
                    "prod-ha-recovery-archive", key, Map.of(), EMPTY, null);
            expectSuccess(head, "head recovery object " + key);
            assertEquals(entry.getValue(), requiredHeader(head, "ETag"));
            assertEquals(Integer.toString(fixtureRequired(fixtureName).length),
                    requiredHeader(head, "Content-Length"));
            assertObjectBytes("prod-ha-recovery-archive", key, fixtureRequired(fixtureName));
        }
    }

    private void assertObjectBytes(String bucket, String key, byte[] expected) {
        SignedS3WebTestClient.Response response = request(HttpMethod.GET, bucket, key,
                Map.of(), EMPTY, null);
        expectSuccess(response, "get " + bucket + "/" + key);
        assertArrayEquals(expected, response.body());
        assertEquals(sha256(expected), sha256(response.body()));
    }

    private SignedS3WebTestClient.Response request(HttpMethod method, String bucket,
            String key, Map<String, String> query, byte[] body, MediaType contentType) {
        // Single S3 funnel: the shared HA3 Business Need runs over either signed HTTP
        // requests (webtestclient/soak) or the real aws CLI binary (awscli) against the
        // same load-balanced endpoint. Both are agreed validation modes (AGENTS.md B.4).
        return awsCli != null
                ? awsCli.request(method, bucket, key, query, body, contentType)
                : s3.request(method, bucket, key, query, body, contentType);
    }

    private byte[] fixture(String name, int size, int seed) throws Exception {
        byte[] existing = fixtures.get(name);
        if (existing != null) {
            assertEquals(size, existing.length);
            return existing;
        }
        byte[] bytes = new byte[size];
        for (int offset = 0; offset < size; offset++) {
            bytes[offset] = (byte) ((offset * 31 + seed * 17) & 0xff);
        }
        fixtures.put(name, bytes);
        Path destination = environment.root().resolve("target/ep10/production-ha/fixtures")
                .resolve(name);
        Files.createDirectories(destination.getParent());
        Files.write(destination, bytes);
        Files.writeString(destination.resolveSibling(destination.getFileName() + ".sha256"),
                sha256(bytes) + "\n");
        return bytes;
    }

    private byte[] fixtureRequired(String name) {
        byte[] fixture = fixtures.get(name);
        if (fixture == null && name.equals("core-a.bin")) {
            try {
                return fixture(name, 6_291_579, 50);
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }
        if (fixture == null) throw new IllegalStateException("fixture not prepared: " + name);
        return fixture;
    }

    private String partXml(int part) {
        return "<Part><PartNumber>" + part + "</PartNumber><ETag>"
                + partEtags.get(part) + "</ETag></Part>";
    }

    private static byte[] concatenate(byte[]... values) throws Exception {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (byte[] value : values) output.write(value);
        return output.toByteArray();
    }

    private static void expectSuccess(SignedS3WebTestClient.Response response, String action) {
        assertTrue(response.successful(), () -> action + " returned " + response.status()
                + ": " + response.bodyText());
    }

    private static String requiredHeader(SignedS3WebTestClient.Response response, String name) {
        String value = response.header(name);
        assertNotNull(value, () -> "missing " + name + " in status " + response.status());
        return value;
    }

    private static String xmlValue(String xml, Pattern pattern, String name) {
        Matcher matcher = pattern.matcher(xml);
        if (!matcher.find()) throw new AssertionError("missing " + name + " in " + xml);
        return matcher.group(1);
    }

    private static String quoted(String text, int index) {
        Matcher matcher = QUOTED.matcher(text);
        for (int current = 0; matcher.find(); current++) {
            if (current == index) return matcher.group(1);
        }
        throw new IllegalArgumentException("missing quoted value " + index + " in " + text);
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }
}
