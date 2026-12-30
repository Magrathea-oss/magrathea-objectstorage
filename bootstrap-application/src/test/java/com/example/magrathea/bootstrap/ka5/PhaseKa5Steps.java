package com.example.magrathea.bootstrap.ka5;

import com.example.magrathea.admin.security.ScopedAdminTokenService;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.cli.MagratheaCli;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.http.client.ReactorResourceFactory;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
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
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class PhaseKa5Steps {

    private static final String ADMIN_AK = "AKIAWAVE5ADMIN000001";
    private static final String ADMIN_SK = "wave5-super-secret-admin-signing-key-0001";
    private static final String REGION = "us-east-1";
    private static final DateTimeFormatter AMZ_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE_FMT =
        DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final List<ConfigurableApplicationContext> startedContexts = new ArrayList<>();
    private final List<Path> tempDirs = new ArrayList<>();

    private ConfigurableApplicationContext ctx;
    private int s3Port;
    private int adminPort;
    private Path storageRoot;

    // Scenario 1 state
    private int unauthenticatedAdminStatus;
    private String readToken;
    private String bucketManageToken;
    private String writeToken;
    private String writeTokenId;

    // Scenario 2 state
    private CompletableFuture<String> sseDeltaEventFuture;
    private long crossProtocolPushLatencyMs;
    private static final String ARCH_DOC_CONTENT =
        "0123456789ABCDEF-Magrathea-Drive-5th-Protocol-Architecture-Payload";
    private static final String PLAN_V1_CONTENT = "Wave-5-Plan-Edition-V1-Initial";
    private static final String PLAN_V2_REMOTE_CONTENT = "Wave-5-Plan-Edition-V2-Remote-S3";
    private static final String PLAN_OFFLINE_CONFLICT_CONTENT = "Wave-5-Plan-WorkstationA-Offline-Edit";
    private Path workstationADir;
    private Path workstationBDir;
    private byte[] hydratedSlice;
    private String planV1VersionId;

    // Scenario 3 state
    private JsonNode perfReportJson;
    private Path airgapOutDir;

    @After
    public void tearDown() {
        for (int i = startedContexts.size() - 1; i >= 0; i--) {
            try {
                ConfigurableApplicationContext c = startedContexts.get(i);
                if (c != null && c.isActive()) {
                    c.close();
                }
            } catch (Exception ignored) {
            }
        }
        startedContexts.clear();
        for (Path d : tempDirs) {
            deleteRecursively(d);
        }
        tempDirs.clear();
    }

    @Given("a Magrathea server booted with S3 SigV4 security, Admin boundary scoped-token enforcement, and the 5th protocol Magrathea Drive enabled")
    public void givenMagratheaServerBootedWithWave5Features() throws Exception {
        s3Port = freePort();
        adminPort = freePort();
        storageRoot = createTempDir("ka5-server-");

        Path policyDir = storageRoot.resolve("policies");
        Files.createDirectories(policyDir);
        Files.writeString(policyDir.resolve("standard.yaml"), """
            policyId: "standard"
            version: "1"
            storageClassId: "STANDARD"
            replication:
              factor: 1
            """);

        Path auditFile = storageRoot.resolve("audit/s3-audit.log");
        Path keyFile = storageRoot.resolve("keys/s3-master.key");
        Path credsFile = storageRoot.resolve("security/s3-credentials.enc");
        Path policiesFile = storageRoot.resolve("security/s3-policies.json");

        List<String> args = List.of(
            "--server.port=" + s3Port,
            "--admin.api.enabled=true",
            "--admin.server.port=" + adminPort,
            "--admin.security.enabled=false",
            "--admin.security.scoped-tokens.enabled=true",
            "--sync.api.enabled=true",
            "--sync.api.watch-interval-millis=75",
            "--s3tables.api.enabled=true",
            "--magrathea.acceptance.object-clock=system",
            "--storage.engine.filesystem.root=" + storageRoot.toAbsolutePath(),
            "--storage.engine.policies.dir=" + policyDir.toAbsolutePath(),
            "--s3.security.enabled=true",
            "--s3.security.region=" + REGION,
            "--s3.security.audit-file=" + auditFile.toAbsolutePath(),
            "--s3.security.key-file=" + keyFile.toAbsolutePath(),
            "--s3.security.credential-file=" + credsFile.toAbsolutePath(),
            "--s3.security.policy-file=" + policiesFile.toAbsolutePath(),
            "--s3.security.credentials[0].access-key=" + ADMIN_AK,
            "--s3.security.credentials[0].secret-key=" + ADMIN_SK,
            "--s3.security.credentials[0].principal=wave5-admin",
            "--s3.security.allow-rules[0].principal=wave5-admin",
            "--s3.security.allow-rules[0].action=*",
            "--s3.security.allow-rules[0].bucket=*"
        );

        ctx = new SpringApplicationBuilder(MagratheaApplication.class)
            .web(WebApplicationType.REACTIVE)
            .initializers((GenericApplicationContext gac) ->
                gac.registerBean(ReactorResourceFactory.class, () -> {
                    ReactorResourceFactory factory = new ReactorResourceFactory();
                    factory.setUseGlobalResources(false);
                    return factory;
                }))
            .profiles("storage-engine")
            .run(args.toArray(String[]::new));
        startedContexts.add(ctx);

        // Verify 5th protocol status endpoint is ACTIVE
        HttpResponse<String> syncStatus = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + s3Port + "/sync/v1/status")).GET().build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, syncStatus.statusCode());
        assertTrue(syncStatus.body().toLowerCase(java.util.Locale.ROOT).contains("\"status\":\"active\""),
            "Expected /sync/v1/status Active: " + syncStatus.body());
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 1: Scoped Admin API Tokens (REQ-NEW-03)
    // ─────────────────────────────────────────────────────

    @When("an unauthenticated client calls {string} on the Admin port")
    public void whenUnauthenticatedClientCallsAdminRoute(String path) throws Exception {
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + adminPort + path)).GET().build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        unauthenticatedAdminStatus = resp.statusCode();
    }

    @Then("the Admin boundary rejects the request fail-closed with HTTP 401")
    public void thenAdminBoundaryRejectsWith401() {
        assertEquals(401, unauthenticatedAdminStatus);
    }

    @When("the operator issues three scoped Admin tokens via {string} for {string}, {string}, and {string}")
    public void whenOperatorIssuesThreeScopedTokens(
            String cmd, String scopeRead, String scopeBucket, String scopeWrite) throws Exception {
        // Ensure target bucket exists for quota tests
        assertEquals(200, sendSigV4("PUT", "/drive-space", new byte[0], Map.of()).statusCode());

        JsonNode readJson = issueCliToken(scopeRead);
        readToken = readJson.get("adminToken").asText();
        assertTrue(readToken.startsWith("mgt_adm_"));

        JsonNode bucketJson = issueCliToken(scopeBucket);
        bucketManageToken = bucketJson.get("adminToken").asText();
        assertTrue(bucketManageToken.startsWith("mgt_adm_"));

        JsonNode writeJson = issueCliToken(scopeWrite);
        writeToken = writeJson.get("adminToken").asText();
        writeTokenId = writeJson.get("adminTokenId").asText();
        assertTrue(writeToken.startsWith("mgt_adm_"));
    }

    @Then("the {string} token succeeds on {string} and is rejected with HTTP 403 on {string}")
    public void thenReadTokenEnforcesScope(String label, String allowedReq, String deniedReq) throws Exception {
        HttpResponse<String> okResp = sendAdminWithBearer("GET", "/admin/backend-status", null, readToken);
        assertEquals(200, okResp.statusCode(), okResp.body());

        HttpResponse<String> forbiddenResp = sendAdminWithBearer(
            "PUT", "/admin/buckets/drive-space/quota", "{\"quotaBytes\":104857600}", readToken);
        assertEquals(403, forbiddenResp.statusCode(), forbiddenResp.body());
    }

    @Then("the {string} token succeeds on {string} and {string} and is rejected with HTTP 403 on {string}")
    public void thenBucketManageTokenEnforcesScope(
            String label, String quotaRoute, String keyRoute, String rotateRoute) throws Exception {
        HttpResponse<String> quotaResp = sendAdminWithBearer(
            "PUT", "/admin/buckets/drive-space/quota", "{\"quotaBytes\":104857600}", bucketManageToken);
        assertEquals(200, quotaResp.statusCode(), quotaResp.body());

        HttpResponse<String> createKeyResp = sendAdminWithBearer(
            "POST",
            "/admin/security/access-keys",
            "{\"principal\":\"ci-backup-bot\",\"grants\":[{\"bucket\":\"drive-space\",\"keyPrefix\":\"\",\"permission\":\"READ_WRITE\"}]}",
            bucketManageToken);
        assertEquals(201, createKeyResp.statusCode(), createKeyResp.body());

        HttpResponse<String> rotateDenied = sendAdminWithBearer(
            "POST", "/admin/security/s3-keys/rotate", "{}", bucketManageToken);
        assertEquals(403, rotateDenied.statusCode(), rotateDenied.body());
    }

    @Then("the {string} token succeeds on {string} and fails closed with HTTP 401 immediately after its JTI is revoked")
    public void thenWriteTokenSucceedsAndRevokesCleanly(String label, String rotateRoute) throws Exception {
        HttpResponse<String> rotateOk = sendAdminWithBearer(
            "POST", "/admin/security/s3-keys/rotate", "{}", writeToken);
        assertEquals(200, rotateOk.statusCode(), rotateOk.body());

        ScopedAdminTokenService tokenSvc = ctx.getBean(ScopedAdminTokenService.class);
        tokenSvc.revokeTokenId(writeTokenId);

        HttpResponse<String> afterRevoke = sendAdminWithBearer(
            "GET", "/admin/backend-status", null, writeToken);
        assertEquals(401, afterRevoke.statusCode(), afterRevoke.body());
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 2: 5th Protocol Magrathea Drive (/sync/v1)
    // ─────────────────────────────────────────────────────

    @Given("versioned bucket {string} is created via {string}")
    public void givenVersionedBucketCreatedViaCli(String bucket, String cliCmd) throws Exception {
        MagratheaCli.CliResult res = MagratheaCli.execute(
            "bucket", "create", bucket,
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "--access-key", ADMIN_AK,
            "--secret-key", ADMIN_SK);
        assertEquals(0, res.exitCode(), res.stderr());

        String verXml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        HttpResponse<byte[]> verResp = sendSigV4(
            "PUT", "/" + bucket + "?versioning", verXml.getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "application/xml"));
        assertEquals(200, verResp.statusCode());
    }

    @When("a Magrathea Drive client opens a live {string} push connection while an S3 client uploads {string}")
    public void whenDriveClientStreamsWhileS3ClientUploads(String streamPath, String objectKey) throws Exception {
        String basic = "Basic " + Base64.getEncoder()
            .encodeToString((ADMIN_AK + ":" + ADMIN_SK).getBytes(StandardCharsets.UTF_8));
        CompletableFuture<Void> connected = new CompletableFuture<>();
        sseDeltaEventFuture = new CompletableFuture<>();

        Thread sseReader = new Thread(() -> {
            try {
                HttpRequest req = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + s3Port + streamPath + "?since=0"))
                    .header("Authorization", basic)
                    .timeout(Duration.ofSeconds(10))
                    .GET()
                    .build();
                HttpResponse<InputStream> resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
                if (resp.statusCode() != 200) {
                    sseDeltaEventFuture.completeExceptionally(
                        new IllegalStateException("SSE HTTP " + resp.statusCode()));
                    return;
                }
                connected.complete(null);
                try (BufferedReader reader = new BufferedReader(
                        new InputStreamReader(resp.body(), StandardCharsets.UTF_8))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        if (line.startsWith("data:") && line.contains(objectKey)) {
                            sseDeltaEventFuture.complete(line.substring(5).trim());
                            break;
                        }
                    }
                }
            } catch (Exception e) {
                sseDeltaEventFuture.completeExceptionally(e);
            }
        }, "ka5-sse-client");
        sseReader.setDaemon(true);
        sseReader.start();

        connected.get(5, TimeUnit.SECONDS);
        long t0 = System.nanoTime();
        HttpResponse<byte[]> s3Put = sendSigV4(
            "PUT",
            "/drive-team/" + objectKey,
            ARCH_DOC_CONTENT.getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "text/markdown"));
        assertEquals(200, s3Put.statusCode());

        String eventJson = sseDeltaEventFuture.get(3, TimeUnit.SECONDS);
        crossProtocolPushLatencyMs = (System.nanoTime() - t0) / 1_000_000L;
        assertTrue(eventJson.contains("\"docs/architecture.md\""), eventJson);
    }

    @Then("the Drive stream receives the cross-protocol delta cursor notification for {string} in under 1000 milliseconds")
    public void thenDriveStreamReceivesCrossProtocolDeltaUnderOneSecond(String key) {
        assertTrue(crossProtocolPushLatencyMs < 1000L,
            "Expected < 1000 ms cross-protocol push latency, measured " + crossProtocolPushLatencyMs + " ms");
    }

    @When("workstation A pushes {string} v1 via {string}, an S3 client updates {string} to v2, and workstation A modifies {string} offline and pushes again")
    public void whenWorkstationAPushesAndHitsConcurrentEditConflict(
            String key1, String cmd, String key2, String key3) throws Exception {
        workstationADir = createTempDir("ka5-ws-a-");
        Path localPlan = workstationADir.resolve(key1);
        Files.createDirectories(localPlan.getParent());
        Files.writeString(localPlan, PLAN_V1_CONTENT, StandardCharsets.UTF_8);

        MagratheaCli.CliResult firstPush = MagratheaCli.execute(
            "sync", "push", workstationADir.toString(),
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "--bucket", "drive-team",
            "--user", ADMIN_AK,
            "--password", ADMIN_SK);
        assertEquals(0, firstPush.exitCode(), firstPush.stderr());
        assertTrue(firstPush.stdout().contains("\"uploaded\":1"), firstPush.stdout());

        // Capture v1 versionId from /sync/v1/drive-team/versions/notes/plan.txt
        HttpResponse<String> verListResp = sendSyncGet("/sync/v1/drive-team/versions/notes/plan.txt");
        assertEquals(200, verListResp.statusCode(), verListResp.body());
        JsonNode verArr = MAPPER.readTree(verListResp.body()).get("versions");
        assertTrue(verArr.isArray() && verArr.size() >= 1);
        planV1VersionId = verArr.get(0).get("versionId").asText();
        assertFalse(planV1VersionId.isBlank());

        // Concurrent S3 update -> v2 changes remote ETag
        HttpResponse<byte[]> s3Update = sendSigV4(
            "PUT",
            "/drive-team/" + key2,
            PLAN_V2_REMOTE_CONTENT.getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "text/plain"));
        assertEquals(200, s3Update.statusCode());

        // Workstation A edits offline and pushes with stale If-Match ETag in .magrathea-drive.state
        Files.writeString(localPlan, PLAN_OFFLINE_CONFLICT_CONTENT, StandardCharsets.UTF_8);
        MagratheaCli.CliResult secondPush = MagratheaCli.execute(
            "sync", "push", workstationADir.toString(),
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "--bucket", "drive-team",
            "--user", ADMIN_AK,
            "--password", ADMIN_SK);
        assertEquals(0, secondPush.exitCode(), secondPush.stderr());
        assertTrue(secondPush.stdout().contains("\"conflicts\":1"), secondPush.stdout());
    }

    @Then("{string} detects the If-Match precondition conflict and preserves workstation A's offline edit as {string} without overwriting v2")
    public void thenSyncPushPreservesConflictCopyAndRemoteV2(String cmd, String conflictRelPath) throws Exception {
        Path conflictFile = workstationADir.resolve(conflictRelPath);
        assertTrue(Files.exists(conflictFile), "Expected conflict copy at " + conflictFile);
        assertEquals(PLAN_OFFLINE_CONFLICT_CONTENT, Files.readString(conflictFile, StandardCharsets.UTF_8));

        HttpResponse<byte[]> remoteHead = sendSigV4("GET", "/drive-team/notes/plan.txt", new byte[0], Map.of());
        assertEquals(200, remoteHead.statusCode());
        assertEquals(PLAN_V2_REMOTE_CONTENT, new String(remoteHead.body(), StandardCharsets.UTF_8));
    }

    @When("workstation B pulls {string} with {string} and hydrates bytes {string} of {string}")
    public void whenWorkstationBPullsOnDemandAndHydratesRange(
            String bucket, String onDemandFlag, String byteRange, String key) throws Exception {
        workstationBDir = createTempDir("ka5-ws-b-");
        MagratheaCli.CliResult pullRes = MagratheaCli.execute(
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "sync", "pull", workstationBDir.toString(),
            "--bucket", bucket,
            "--user", ADMIN_AK,
            "--password", ADMIN_SK,
            "--on-demand");
        assertEquals(0, pullRes.exitCode(), pullRes.stderr());

        Path sliceTarget = workstationBDir.resolve("hydrated-slice.bin");
        MagratheaCli.CliResult hydrateRes = MagratheaCli.execute(
            "sync", "hydrate", sliceTarget.toString(),
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "--bucket", bucket,
            "--key", key,
            "--range", byteRange,
            "--user", ADMIN_AK,
            "--password", ADMIN_SK);
        assertEquals(0, hydrateRes.exitCode(), hydrateRes.stderr());
        hydratedSlice = Files.readAllBytes(sliceTarget);
    }

    @Then("workstation B receives a 0-byte {string} placeholder followed by an exact 16-byte HTTP 206 Range slice")
    public void thenWorkstationBHasStubAndExactRangeSlice(String stubSuffix) throws Exception {
        Path stubPath = workstationBDir.resolve("docs/architecture.md" + stubSuffix);
        assertTrue(Files.exists(stubPath), "Expected Files On-Demand stub at " + stubPath);
        assertFalse(Files.exists(workstationBDir.resolve("docs/architecture.md")),
            "Full file should not be downloaded before full hydration");
        assertTrue(Files.readString(stubPath).contains("\"hydrated\":false"));

        assertEquals(16, hydratedSlice.length);
        assertEquals("0123456789ABCDEF", new String(hydratedSlice, StandardCharsets.UTF_8));
    }

    @When("the Drive client executes a zero-copy move from {string} to {string} and rewinds {string} to its initial v1 versionId")
    public void whenDriveClientExecutesZeroCopyMoveAndRewind(
            String srcKey, String dstKey, String rewindKey) {
        MagratheaCli.CliResult moveRes = MagratheaCli.execute(
            "sync", "move",
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "--bucket", "drive-team",
            "--source", srcKey,
            "--target", dstKey,
            "--user", ADMIN_AK,
            "--password", ADMIN_SK);
        assertEquals(0, moveRes.exitCode(), moveRes.stderr());

        MagratheaCli.CliResult rewindRes = MagratheaCli.execute(
            "sync", "rewind",
            "--endpoint", "http://127.0.0.1:" + s3Port,
            "--bucket", "drive-team",
            "--key", rewindKey,
            "--version-id", planV1VersionId,
            "--user", ADMIN_AK,
            "--password", ADMIN_SK);
        assertEquals(0, rewindRes.exitCode(), rewindRes.stderr());
    }

    @Then("{string} is immediately readable with identical bytes and {string} head content equals v1")
    public void thenMovedAndRewoundObjectsMatchExpectedBytes(String movedKey, String rewoundKey) throws Exception {
        HttpResponse<byte[]> oldLoc = sendSigV4("GET", "/drive-team/docs/architecture.md", new byte[0], Map.of());
        assertEquals(404, oldLoc.statusCode());

        HttpResponse<byte[]> movedResp = sendSigV4("GET", "/drive-team/" + movedKey, new byte[0], Map.of());
        assertEquals(200, movedResp.statusCode());
        assertEquals(ARCH_DOC_CONTENT, new String(movedResp.body(), StandardCharsets.UTF_8));

        HttpResponse<byte[]> rewoundResp = sendSigV4("GET", "/drive-team/" + rewoundKey, new byte[0], Map.of());
        assertEquals(200, rewoundResp.statusCode());
        assertEquals(PLAN_V1_CONTENT, new String(rewoundResp.body(), StandardCharsets.UTF_8));
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 3: Unified CLI & Air-Gap Bundle
    // ─────────────────────────────────────────────────────

    @When("the operator runs {string}, {string}, {string}, {string}, {string}, and {string}")
    public void whenOperatorRunsAllUnifiedCliCommands(
            String c1, String c2, String c3, String c4, String c5, String c6) throws Exception {
        String s3Url = "http://127.0.0.1:" + s3Port;
        String admUrl = "http://127.0.0.1:" + adminPort;
        String fullToken = issueCliToken("admin:read,bucket:manage,admin:write").get("adminToken").asText();

        // 1. status
        MagratheaCli.CliResult statusRes = MagratheaCli.execute("status", "--admin-url", admUrl, "--token", fullToken);
        assertEquals(0, statusRes.exitCode(), statusRes.stderr());
        assertTrue(statusRes.stdout().contains("BACKEND="));

        // 2. bucket create + list
        assertEquals(0, MagratheaCli.execute(
            "bucket", "create", "cli-ops-bkt",
            "--endpoint", s3Url, "--access-key", ADMIN_AK, "--secret-key", ADMIN_SK).exitCode());
        MagratheaCli.CliResult listBkt = MagratheaCli.execute(
            "bucket", "list",
            "--endpoint", s3Url, "--access-key", ADMIN_AK, "--secret-key", ADMIN_SK);
        assertEquals(0, listBkt.exitCode(), listBkt.stderr());
        assertTrue(listBkt.stdout().contains("cli-ops-bkt"));

        // 3. key create / allow / list / revoke
        MagratheaCli.CliResult keyCreate = MagratheaCli.execute(
            "key", "create",
            "--admin-url", admUrl, "--token", fullToken,
            "--principal", "cli-service-worker", "--bucket", "cli-ops-bkt", "--permission", "READ_ONLY");
        assertEquals(0, keyCreate.exitCode(), keyCreate.stderr());
        String createdAk = MAPPER.readTree(keyCreate.stdout()).get("accessKey").asText();
        assertFalse(createdAk.isBlank());

        assertEquals(0, MagratheaCli.execute(
            "key", "allow", createdAk,
            "--admin-url", admUrl, "--token", fullToken,
            "--bucket", "cli-ops-bkt", "--permission", "READ_WRITE").exitCode());

        MagratheaCli.CliResult keyList = MagratheaCli.execute(
            "key", "list", "--admin-url", admUrl, "--token", fullToken);
        assertEquals(0, keyList.exitCode(), keyList.stderr());
        assertTrue(keyList.stdout().contains(createdAk));

        assertEquals(0, MagratheaCli.execute(
            "key", "revoke", createdAk, "--admin-url", admUrl, "--token", fullToken).exitCode());

        // 4. table list (KA-3 s3tables)
        MagratheaCli.CliResult tblList = MagratheaCli.execute(
            "table", "list", "--endpoint", s3Url, "--access-key", ADMIN_AK, "--secret-key", ADMIN_SK);
        assertEquals(0, tblList.exitCode(), tblList.stderr());

        // 5. replicate configure & status
        assertEquals(0, MagratheaCli.execute(
            "replicate", "configure", "cli-ops-bkt",
            "--endpoint", s3Url, "--access-key", ADMIN_AK, "--secret-key", ADMIN_SK,
            "--target", "arn:aws:s3:::dr-remote-bkt").exitCode());
        MagratheaCli.CliResult replStatus = MagratheaCli.execute(
            "replicate", "status", "cli-ops-bkt",
            "--endpoint", s3Url, "--access-key", ADMIN_AK, "--secret-key", ADMIN_SK);
        assertEquals(0, replStatus.exitCode(), replStatus.stderr());
        assertTrue(replStatus.stdout().contains("dr-remote-bkt"));

        // 6. perf self-benchmark
        MagratheaCli.CliResult perfRes = MagratheaCli.execute(
            "perf",
            "--endpoint", s3Url,
            "--access-key", ADMIN_AK,
            "--secret-key", ADMIN_SK,
            "--bucket", "cli-perf-bkt",
            "--size", "4096",
            "--ops", "16",
            "--concurrency", "4");
        assertEquals(0, perfRes.exitCode(), perfRes.stderr());
        perfReportJson = MAPPER.readTree(perfRes.stdout());
    }

    @Then("every unified CLI command exits with status 0 and {string} reports positive throughput with zero errors")
    public void thenCliPerfReportsPositiveThroughputAndZeroErrors(String perfCmd) {
        assertNotNull(perfReportJson);
        assertEquals(0, perfReportJson.get("errors").asInt());
        assertEquals(32, perfReportJson.get("ops").asInt());
        assertTrue(perfReportJson.get("opsPerSec").asDouble() > 0.0);
    }

    @When("{string} packages the offline distribution into a staging directory")
    public void whenBuildAirgapBundleRuns(String scriptRelPath) throws Exception {
        airgapOutDir = createTempDir("ka5-airgap-");
        Path repoRoot = resolveRepoRoot();
        Path script = repoRoot.resolve(scriptRelPath);
        assertTrue(Files.isRegularFile(script), "Missing script: " + script);

        Process proc = new ProcessBuilder("bash", script.toString(), airgapOutDir.toString())
            .directory(repoRoot.toFile())
            .redirectErrorStream(true)
            .start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(proc.waitFor(30, TimeUnit.SECONDS), "build-airgap-bundle.sh timed out");
        assertEquals(0, proc.exitValue(), output);
    }

    @Then("the generated air-gap archive and its internal {string} manifest verify cleanly alongside Helm chart and Grafana dashboard assets")
    public void thenAirgapArchiveAndChecksumsVerify(String manifestName) throws Exception {
        Path bundleDir = airgapOutDir.resolve("magrathea-airgap-bundle");
        assertTrue(Files.isRegularFile(bundleDir.resolve(manifestName)));
        assertTrue(Files.isRegularFile(bundleDir.resolve("bin/magrathea")));
        assertTrue(Files.isRegularFile(bundleDir.resolve("deploy/helm/magrathea-objectstorage/Chart.yaml")));
        assertTrue(Files.isRegularFile(bundleDir.resolve("deploy/grafana/magrathea-objectstorage-dashboard.json")));

        boolean hasZst = Files.isRegularFile(airgapOutDir.resolve("airgap-install.tar.zst"));
        boolean hasGz = Files.isRegularFile(airgapOutDir.resolve("airgap-install.tar.gz"));
        assertTrue(hasZst || hasGz, "Expected airgap-install.tar.zst or .tar.gz in " + airgapOutDir);

        Process verifyProc = new ProcessBuilder("sha256sum", "-c", manifestName)
            .directory(bundleDir.toFile())
            .redirectErrorStream(true)
            .start();
        String verifyOut = new String(verifyProc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(verifyProc.waitFor(15, TimeUnit.SECONDS));
        assertEquals(0, verifyProc.exitValue(), verifyOut);
    }

    // ─────────────────────────────────────────────────────
    //  Internal Helpers
    // ─────────────────────────────────────────────────────

    private JsonNode issueCliToken(String scopesCsv) throws Exception {
        MagratheaCli.CliResult res = MagratheaCli.execute(
            "token", "issue",
            "--admin-url", "http://127.0.0.1:" + adminPort,
            "--user", ADMIN_AK,
            "--password", ADMIN_SK,
            "--scopes", scopesCsv,
            "--ttl", "600");
        assertEquals(0, res.exitCode(), "token issue failed: " + res.stderr());
        return MAPPER.readTree(res.stdout());
    }

    private HttpResponse<String> sendAdminWithBearer(
            String method, String path, String jsonBody, String bearerToken) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + adminPort + path))
            .timeout(Duration.ofSeconds(5))
            .header("Authorization", "Bearer " + bearerToken);
        if (jsonBody != null) {
            b.header("Content-Type", "application/json");
            b.method(method, HttpRequest.BodyPublishers.ofString(jsonBody, StandardCharsets.UTF_8));
        } else {
            b.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpResponse<String> sendSyncGet(String path) throws Exception {
        String basic = "Basic " + Base64.getEncoder()
            .encodeToString((ADMIN_AK + ":" + ADMIN_SK).getBytes(StandardCharsets.UTF_8));
        return http.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + s3Port + path))
                .header("Authorization", basic)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpResponse<byte[]> sendSigV4(
            String method, String pathAndQuery, byte[] body, Map<String, String> extraHeaders) throws Exception {
        URI uri = URI.create("http://127.0.0.1:" + s3Port + pathAndQuery);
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
        byte[] signingKey = deriveSigV4Key(ADMIN_SK, shortDate, REGION, "s3");
        String signature = HexFormat.of().formatHex(hmacSha256(signingKey, sts));
        String auth = "AWS4-HMAC-SHA256 Credential=" + ADMIN_AK + "/" + scope
            + ", SignedHeaders=" + signedHeaders + ", Signature=" + signature;

        HttpRequest.Builder b = HttpRequest.newBuilder(uri)
            .timeout(Duration.ofSeconds(10))
            .header("Authorization", auth)
            .header("X-Amz-Date", amzDate)
            .header("X-Amz-Content-SHA256", payloadSha);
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

    private static Path resolveRepoRoot() {
        Path cwd = Path.of("").toAbsolutePath();
        if (Files.isRegularFile(cwd.resolve("scripts/build-airgap-bundle.sh"))) {
            return cwd;
        }
        if (cwd.getParent() != null && Files.isRegularFile(cwd.getParent().resolve("scripts/build-airgap-bundle.sh"))) {
            return cwd.getParent();
        }
        throw new IllegalStateException("Cannot resolve objectstorage root from " + cwd);
    }

    private Path createTempDir(String prefix) throws IOException {
        Path d = Files.createTempDirectory(prefix);
        tempDirs.add(d);
        return d;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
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

    private static String sha256Hex(byte[] data) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    }

    private static byte[] deriveSigV4Key(String secret, String shortDate, String region, String service) throws Exception {
        byte[] kDate = hmacSha256(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), shortDate);
        byte[] kRegion = hmacSha256(kDate, region);
        byte[] kService = hmacSha256(kRegion, service);
        return hmacSha256(kService, "aws4_request");
    }

    private static byte[] hmacSha256(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) return;
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }
}
