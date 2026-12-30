package com.example.magrathea.bootstrap.wave3;

import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.FileSystemArtifactGarbageCollector;
import com.example.magrathea.storageengine.application.port.DedupArtifactPinRegistry;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.MembershipChangeProposal;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.RepairCommandResult;
import com.example.magrathea.storageengine.cluster.application.RepairCommands;
import com.example.magrathea.storageengine.cluster.application.RepairHistoryCompactionProposal;
import com.example.magrathea.storageengine.cluster.application.RepairHistoryCompactionResult;
import com.example.magrathea.storageengine.cluster.application.RepairJob;
import com.example.magrathea.storageengine.cluster.application.RepairJobQuery;
import com.example.magrathea.storageengine.cluster.application.RepairRetryPolicy;
import com.example.magrathea.storageengine.cluster.application.RepairSpecification;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

import java.io.IOException;
import java.io.StringReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end Gherkin acceptance step definitions for {@code REQ-WAVE3-001..004} (ADR 0135).
 */
public final class Wave3ParanoidAndClusterParitySteps {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private Path tempRoot;
    private Path storageRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path cryptKeyFile;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    // Cluster mode peers
    private Wave3ClusterTestSupport.ClusterFixture clusterFixture;
    private ClusterNodeRuntime peerB;
    private ClusterNodeRuntime peerC;

    // Scenario 1 & 2 state
    private byte[] v1Payload;
    private byte[] v2Obj1Payload;
    private byte[] v2Obj2Payload;
    private UUID pinnedObsoleteManifestId;
    private List<UUID> pinnedShardIds;
    private FileSystemArtifactGarbageCollector.ReclamationReport pinnedGcReport;

    // Scenario 3 & 4 state
    private String clusterBucket;
    private String clusterV1Id;
    private String clusterV2Id;
    private String clusterDmId;
    private byte[] clusterV1Bytes;
    private byte[] clusterV2Bytes;
    private int competingIfNoneMatchStatus;
    private int staleIfMatchStatus;
    private RepairSpecification activeRepairSpec;
    private RepairHistoryCompactionResult compactionOutcome;

    @After
    public void cleanup() throws IOException {
        stopAll();
        deleteRecursively(tempRoot);
    }

    // ── Scenario 1: PARANOID_MODE v2 HTTP PUT/GET + v1->v2 upgrade ──

    @Given("a live S3 server booted with storage-engine and a paranoid-mode-v1 policy catalog")
    public void bootParanoidV1Server() throws Exception {
        prepareSingleNodeCatalog(false);
        bootSingleNodeServer();
    }

    @When("the client uploads a reference object to {string} under {string} and upgrades the catalog to 4-step {string}")
    public void uploadV1AndUpgradeToV2(String bucket, String v1Policy, String v2Policy)
            throws Exception {
        assertEquals(200, httpPut("/" + bucket, new byte[0], Map.of()).statusCode());
        v1Payload = patternedBytes(75_000, 13);
        HttpResponse<byte[]> putV1 = httpPut(
                "/" + bucket + "/legacy-v1.bin",
                v1Payload,
                Map.of("x-amz-storage-class", "PARANOID_MODE"));
        assertEquals(200, putV1.statusCode());

        // Upgrade catalog to paranoid-mode-v2 (DEDUP + COMPRESS + CRYPT + ERASURE_CODING) and restart
        stopContextOnly();
        writeParanoidPolicyYaml(true);
        bootSingleNodeServer();
    }

    @When("the client uploads two multi-window objects sharing duplicate 64 KiB windows under {string}")
    public void uploadTwoDeduplicatedV2Objects(String v2Policy) throws Exception {
        byte[] winA = patternedBytes(65_536, 51);
        byte[] winB = patternedBytes(65_536, 89);
        v2Obj1Payload = concat(winA, winA);
        v2Obj2Payload = concat(winA, winB);

        assertEquals(200, httpPut(
                "/wave3-paranoid/v2-obj1.bin",
                v2Obj1Payload,
                Map.of("x-amz-storage-class", "PARANOID_MODE")).statusCode());
        assertEquals(200, httpPut(
                "/wave3-paranoid/v2-obj2.bin",
                v2Obj2Payload,
                Map.of("x-amz-storage-class", "PARANOID_MODE")).statusCode());
    }

    @Then("the v2 manifests are persisted at Schema-4 with deduplicated EC shard reuse on disk")
    public void verifySchema4AndShardReuse() throws Exception {
        List<Properties> manifests = loadAllManifestProperties(storageRoot);
        long schema3Count = manifests.stream()
                .filter(p -> "3".equals(p.getProperty("manifest.schemaVersion")))
                .count();
        long schema4Count = manifests.stream()
                .filter(p -> "4".equals(p.getProperty("manifest.schemaVersion")))
                .count();
        assertEquals(1L, schema3Count, "v1 object must remain Schema-3");
        assertEquals(2L, schema4Count, "Both v2 objects must be committed at Schema-4");

        // v1 = 6 shards; v2-obj1 [winA, winA] = +6 shards; v2-obj2 [winA, winB] = +6 shards -> 18 total (not 30!)
        assertEquals(18L, countChunkArtifacts(storageRoot),
                "Expected 18 physical EC shards (6 v1 + 6 winA + 6 winB) proving intra & cross-object dedup");
    }

    @Then("both the legacy Schema-3 v1 object and the deduplicated Schema-4 v2 objects download byte-for-byte via HTTP GET")
    public void verifyHttpDownloadsForV1AndV2() throws Exception {
        HttpResponse<byte[]> getV1 = httpGet("/wave3-paranoid/legacy-v1.bin");
        assertEquals(200, getV1.statusCode());
        assertArrayEquals(v1Payload, getV1.body());

        HttpResponse<byte[]> getObj1 = httpGet("/wave3-paranoid/v2-obj1.bin");
        assertEquals(200, getObj1.statusCode());
        assertArrayEquals(v2Obj1Payload, getObj1.body());

        HttpResponse<byte[]> getObj2 = httpGet("/wave3-paranoid/v2-obj2.bin");
        assertEquals(200, getObj2.statusCode());
        assertArrayEquals(v2Obj2Payload, getObj2.body());
    }

    // ── Scenario 2: Concurrent Dedup Pin Fence vs GC ──

    @Given("an obsolete PARANOID_MODE v2 manifest whose transformed EC shards are pinned by an in-flight deduplicating upload")
    public void prepareObsoletePinnedParanoidV2Manifest() throws Exception {
        prepareSingleNodeCatalog(true);
        bootSingleNodeServer();
        assertEquals(200, httpPut("/wave3-gc", new byte[0], Map.of()).statusCode());
        v2Obj1Payload = patternedBytes(65_536, 107);
        assertEquals(200, httpPut(
                "/wave3-gc/ephemeral.bin",
                v2Obj1Payload,
                Map.of("x-amz-storage-class", "PARANOID_MODE")).statusCode());

        List<Path> manifestFiles = listManifestFiles(storageRoot);
        assertEquals(1, manifestFiles.size());
        String fileName = manifestFiles.get(0).getFileName().toString();
        pinnedObsoleteManifestId = UUID.fromString(
                fileName.substring(0, fileName.length() - ".properties".length()));
        Properties props = new Properties();
        props.load(new StringReader(Files.readString(manifestFiles.get(0))));
        int count = Integer.parseInt(props.getProperty("artifactCount"));
        pinnedShardIds = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            pinnedShardIds.add(UUID.fromString(props.getProperty("artifact." + i + ".artifactId")));
        }

        // Delete ephemeral.bin via HTTP so its manifest becomes unreferenced/obsolete for GC
        assertEquals(204, httpDelete("/wave3-gc/ephemeral.bin").statusCode());
    }

    @When("garbage collection executes concurrently while the in-flight upload commits a second referencing manifest")
    public void executeConcurrentGcAndDeduplicatingUpload() throws Exception {
        FileSystemArtifactGarbageCollector gc =
                new FileSystemArtifactGarbageCollector(storageRoot, DedupArtifactPinRegistry.shared());
        try (DedupArtifactPinRegistry.PinHandle pin =
                     DedupArtifactPinRegistry.shared().pin(pinnedShardIds)) {
            pinnedGcReport = gc.reclaim(pinnedObsoleteManifestId, Set.of());
            assertEquals(200, httpPut(
                    "/wave3-gc/survivor.bin",
                    v2Obj1Payload,
                    Map.of("x-amz-storage-class", "PARANOID_MODE")).statusCode());
        }
    }

    @Then("garbage collection defers deleting the pinned shards during the race and preserves full HTTP GET readability of the committed object")
    public void verifyPinnedShardsAndHttpReadability() throws Exception {
        assertFalse(pinnedGcReport.complete(), "GC must defer reclaiming pinned manifest");
        assertEquals(0, pinnedGcReport.artifactsDeleted());
        assertEquals(6L, countChunkArtifacts(storageRoot),
                "Survivor upload must reuse the 6 pinned shards without duplication");

        HttpResponse<byte[]> getSurvivor = httpGet("/wave3-gc/survivor.bin");
        assertEquals(200, getSurvivor.statusCode());
        assertArrayEquals(v2Obj1Payload, getSurvivor.body());
    }

    // ── Scenario 3: Live 3-Voter mTLS Ratis Cluster HTTP S3 Parity ──

    @Given("a live 3-voter mTLS Ratis S3 cluster booted under {string}")
    public void bootThreeVoterClusterHttpServer(String profiles) throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-wave3-cluster-");
        storageRoot = Files.createDirectories(tempRoot.resolve("se-local"));
        clusterFixture = Wave3ClusterTestSupport.createThreeNodeFixture(tempRoot.resolve("cluster"));

        peerB = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("B"));
        peerC = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("C"));

        List<String> bootArgs = clusterFixture.springBootArgsFor("A", storageRoot);
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
                .profiles("storage-engine", "cluster")
                .run(bootArgs.toArray(String[]::new));
        Environment env = activeContext.getBean(Environment.class);
        activePort = Integer.parseInt(env.getRequiredProperty("local.server.port"));
        httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    @When("the client enables S3 Bucket Versioning on {string} and uploads two conditional object versions followed by a delete marker")
    public void enableClusterVersioningAndUploadConditionalVersions(String bucket) throws Exception {
        this.clusterBucket = bucket;
        assertEquals(200, httpPut("/" + bucket, new byte[0], Map.of()).statusCode());

        String versioningXml = """
                <VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                  <Status>Enabled</Status>
                </VersioningConfiguration>
                """;
        assertEquals(200, httpPut(
                "/" + bucket + "?versioning",
                versioningXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")).statusCode());

        clusterV1Bytes = "cluster-v1-body-bytes".getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> putV1 = httpPut(
                "/" + bucket + "/item.txt",
                clusterV1Bytes,
                Map.of("If-None-Match", "*"));
        assertEquals(200, putV1.statusCode());
        clusterV1Id = putV1.headers().firstValue("x-amz-version-id").orElse(null);
        String v1Etag = putV1.headers().firstValue("ETag").orElseThrow();
        assertNotNull(clusterV1Id);

        competingIfNoneMatchStatus = httpPut(
                "/" + bucket + "/item.txt",
                "duplicate".getBytes(StandardCharsets.UTF_8),
                Map.of("If-None-Match", "*")).statusCode();

        staleIfMatchStatus = httpPut(
                "/" + bucket + "/item.txt",
                "stale".getBytes(StandardCharsets.UTF_8),
                Map.of("If-Match", "\"ffffffffffffffffffffffffffffffff\"")).statusCode();

        clusterV2Bytes = "cluster-v2-updated-bytes".getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> putV2 = httpPut(
                "/" + bucket + "/item.txt",
                clusterV2Bytes,
                Map.of("If-Match", v1Etag));
        assertEquals(200, putV2.statusCode());
        clusterV2Id = putV2.headers().firstValue("x-amz-version-id").orElse(null);
        assertNotNull(clusterV2Id);

        HttpResponse<byte[]> delDm = httpDelete("/" + bucket + "/item.txt");
        assertEquals(204, delDm.statusCode());
        clusterDmId = delDm.headers().firstValue("x-amz-version-id").orElse(null);
        assertNotNull(clusterDmId);
    }

    @Then("a competing If-None-Match {string} upload and a stale If-Match upload are rejected linearizably with HTTP 412 PreconditionFailed")
    public void verifyHttp412PreconditionFailed(String star) {
        assertEquals(412, competingIfNoneMatchStatus);
        assertEquals(412, staleIfMatchStatus);
    }

    @Then("unversioned GET returns HTTP 404 while versioned GET by historical versionId returns the exact committed payload and DeleteBucket returns HTTP 409 BucketNotEmpty until all versions are removed")
    public void verifyVersionedClusterReadsAndBucketNotEmpty() throws Exception {
        assertEquals(404, httpGet("/" + clusterBucket + "/item.txt").statusCode());

        HttpResponse<byte[]> getV1 =
                httpGet("/" + clusterBucket + "/item.txt?versionId=" + clusterV1Id);
        assertEquals(200, getV1.statusCode());
        assertArrayEquals(clusterV1Bytes, getV1.body());

        HttpResponse<byte[]> getV2 =
                httpGet("/" + clusterBucket + "/item.txt?versionId=" + clusterV2Id);
        assertEquals(200, getV2.statusCode());
        assertArrayEquals(clusterV2Bytes, getV2.body());

        // Bucket cannot be deleted while versions & delete markers remain
        assertEquals(409, httpDelete("/" + clusterBucket).statusCode());

        // Permanently delete all 3 version entries, then DeleteBucket succeeds with 204
        assertEquals(204, httpDelete(
                "/" + clusterBucket + "/item.txt?versionId=" + clusterDmId).statusCode());
        assertEquals(204, httpDelete(
                "/" + clusterBucket + "/item.txt?versionId=" + clusterV2Id).statusCode());
        assertEquals(204, httpDelete(
                "/" + clusterBucket + "/item.txt?versionId=" + clusterV1Id).statusCode());
        assertEquals(204, httpDelete("/" + clusterBucket).statusCode());
    }

    // ── Scenario 4: Dynamic Membership + Repair Compaction Across Snapshot ──

    @Given("the live 3-voter mTLS Ratis control plane with active and terminal repair jobs")
    public void prepareClusterWithActiveAndTerminalRepairs() throws Exception {
        bootThreeVoterClusterHttpServer("storage-engine,cluster");
        assertEquals(200, httpPut("/repair-bkt", new byte[0], Map.of()).statusCode());
        assertEquals(200, httpPut(
                "/repair-bkt/obj.bin",
                "repair-target-payload".getBytes(StandardCharsets.UTF_8),
                Map.of()).statusCode());

        ClusterControlPlanePort cp = activeContext.getBean(ClusterControlPlanePort.class);
        ObjectReferenceGeneration ref = cp.objectReference("repair-bkt", "obj.bin").block(TIMEOUT);
        Instant t0 = Instant.parse("2026-12-27T10:00:00Z");
        RepairRetryPolicy policy = new RepairRetryPolicy(
                3, Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofSeconds(30));

        RepairSpecification doneSpec = new RepairSpecification(
                ref.bucket(), ref.objectKey(), ref.generation(), ref.artifactId(),
                Wave3ClusterTestSupport.NODE_B, ref.length(), ref.sha256(),
                ref.topologyEpoch(), ref.policyEpoch(), policy);
        cp.ensureRepair(new RepairCommands.Ensure("w3-ens-1", doneSpec, t0, Wave3ClusterTestSupport.NODE_A))
                .block(TIMEOUT);
        RepairCommandResult claim = cp.claimRepair(new RepairCommands.Claim(
                        "w3-clm-1", doneSpec.jobId(), Wave3ClusterTestSupport.NODE_B, "s1",
                        t0.plusSeconds(1), t0.plusSeconds(20), Wave3ClusterTestSupport.NODE_A))
                .block(TIMEOUT);
        cp.succeedRepair(new RepairCommands.Succeed(
                        "w3-suc-1", doneSpec.jobId(), claim.claimGeneration(),
                        Wave3ClusterTestSupport.NODE_B, "s1", t0.plusSeconds(2),
                        ref.length(), ref.sha256(), "healed"))
                .block(TIMEOUT);

        activeRepairSpec = new RepairSpecification(
                ref.bucket(), ref.objectKey(), ref.generation(), ref.artifactId(),
                Wave3ClusterTestSupport.NODE_C, ref.length(), ref.sha256(),
                ref.topologyEpoch(), ref.policyEpoch(), policy);
        cp.ensureRepair(new RepairCommands.Ensure(
                        "w3-ens-2", activeRepairSpec, t0.plusSeconds(3),
                        Wave3ClusterTestSupport.NODE_A))
                .block(TIMEOUT);
    }

    @When("consensus commits a dynamic voter join and decommission advancing topologyEpoch and executes terminal repair history compaction followed by a snapshot")
    public void commitDynamicMembershipAndCompactionWithSnapshot() {
        ClusterControlPlanePort cp = activeContext.getBean(ClusterControlPlanePort.class);
        ClusterMember nodeD = new ClusterMember(
                "D", Wave3ClusterTestSupport.NODE_D,
                "127.0.0.1", 49_911, "127.0.0.1", 49_912, "zone-d");
        cp.proposeMembershipChange(
                        MembershipChangeProposal.joinVoter("w3-join-d", nodeD, "topology-1", "topology-2"))
                .block(TIMEOUT);
        cp.proposeMembershipChange(
                        MembershipChangeProposal.decommissionVoter(
                                "w3-decom-d", Wave3ClusterTestSupport.NODE_D,
                                "topology-2", "topology-3"))
                .block(TIMEOUT);

        compactionOutcome = cp.compactRepairHistory(
                        new RepairHistoryCompactionProposal(
                                "w3-compact", Instant.parse("2026-12-27T10:05:00Z"), 0))
                .block(TIMEOUT);

        ClusterNodeRuntime runtimeA = activeContext.getBean(ClusterNodeRuntime.class);
        assertTrue(runtimeA.snapshotLocalVoter() >= 0);
        assertTrue(peerB.snapshotLocalVoter() >= 0);
        assertTrue(peerC.snapshotLocalVoter() >= 0);
    }

    @Then("stale-epoch publications are fenced with STALE_TOPOLOGY_EPOCH and terminal SUCCEEDED or OBSOLETE repair jobs are pruned while active obligations survive snapshot reload")
    public void verifyTopologyFenceAndCompactionAcrossReload() throws Exception {
        ClusterControlPlanePort cp = activeContext.getBean(ClusterControlPlanePort.class);
        MembershipSnapshot snap = cp.membership().block(TIMEOUT);
        assertEquals("topology-3", snap.topologyEpoch());
        assertEquals(Set.of(Wave3ClusterTestSupport.NODE_D), snap.decommissioningVoters());

        PublicationProposal stale = new PublicationProposal(
                "repair-bkt", "fenced.bin", 0L, "op-fenced", "art-fenced", 5L, "b".repeat(64),
                "topology-1", "policy-1",
                Set.of(
                        Wave3ClusterTestSupport.NODE_A,
                        Wave3ClusterTestSupport.NODE_B,
                        Wave3ClusterTestSupport.NODE_C),
                List.of(
                        new ReplicaAcknowledgement(
                                "op-fenced", "art-fenced", Wave3ClusterTestSupport.NODE_A,
                                5L, "b".repeat(64), "topology-1", "policy-1", true),
                        new ReplicaAcknowledgement(
                                "op-fenced", "art-fenced", Wave3ClusterTestSupport.NODE_B,
                                5L, "b".repeat(64), "topology-1", "policy-1", true)));
        ControlPlaneException ex = assertThrows(
                ControlPlaneException.class,
                () -> cp.compareAndPublish(stale).block(TIMEOUT));
        assertEquals(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH, ex.code());

        assertEquals(1, compactionOutcome.compactedJobs());
        assertEquals(1, compactionOutcome.activeJobsUntouched());

        // Restart peerB from its SNAPSHOT_VERSION_11 root and verify compacted state + topology-3
        peerB.close();
        peerB = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("B"));
        assertEquals("topology-3", peerB.controlPlane().membership().block(TIMEOUT).topologyEpoch());
        List<RepairJob> jobsAfterReload = peerB.controlPlane()
                .repairJobs(new RepairJobQuery(Set.of(), null))
                .collectList().block(TIMEOUT);
        assertEquals(1, jobsAfterReload.size());
        assertEquals(activeRepairSpec.jobId(), jobsAfterReload.get(0).specification().jobId());
    }

    // ── Single-node catalog & HTTP helpers ──

    private void prepareSingleNodeCatalog(boolean includeDedupV2) throws IOException {
        tempRoot = Files.createTempDirectory("magrathea-wave3-se-");
        storageRoot = Files.createDirectories(tempRoot.resolve("storage"));
        catalogRoot = Files.createDirectories(tempRoot.resolve("catalog"));
        policiesDir = Files.createDirectories(catalogRoot.resolve("policies"));
        Path devicesDir = Files.createDirectories(catalogRoot.resolve("devices"));
        Path disksetsDir = Files.createDirectories(catalogRoot.resolve("disksets"));

        byte[] rawKey = new byte[32];
        for (int i = 0; i < 32; i++) {
            rawKey[i] = (byte) ((0x37 + i * 19) & 0xFF);
        }
        cryptKeyFile = tempRoot.resolve("crypt-keys.properties");
        Files.writeString(
                cryptKeyFile,
                "crypt.key.wave3-crypt-key.gen.1="
                        + Base64.getEncoder().encodeToString(rawKey) + "\n");

        Files.writeString(devicesDir.resolve("local-disk-0.yaml"), """
                deviceId: "local-disk-0"
                storagePath: "%s"
                totalCapacityBytes: 10737418240
                health: "HEALTHY"
                failureDomain: "DISK"
                """.formatted(storageRoot));
        Files.writeString(disksetsDir.resolve("default-diskset.yaml"), """
                diskSetId: "default-diskset"
                failureDomain: "DISK"
                deviceIds:
                  - "local-disk-0"
                """);
        Files.writeString(policiesDir.resolve("standard.yaml"), """
                policyId: "standard"
                version: "1"
                storageClassId: "STANDARD"
                replication:
                  factor: 1
                """);
        writeParanoidPolicyYaml(includeDedupV2);
    }

    private void writeParanoidPolicyYaml(boolean v2WithDedup) throws IOException {
        if (v2WithDedup) {
            Files.writeString(policiesDir.resolve("paranoid.yaml"), """
                    policyId: "paranoid-mode-v2"
                    version: "2"
                    storageClassId: "PARANOID_MODE"
                    dedup:
                      enabled: true
                      scope: "GLOBAL"
                      chunkSizeBytes: 65536
                      algorithm: "SHA256"
                    compression:
                      enabled: true
                      algorithm: "ZSTD"
                      level: 3
                    encryption:
                      enabled: true
                      mode: "ML_KEM_1024_AES_256_GCM"
                      keyReference: "wave3-crypt-key"
                    erasureCoding:
                      enabled: true
                      dataBlocks: 4
                      parityBlocks: 2
                    replication:
                      factor: 1
                    """);
        } else {
            Files.writeString(policiesDir.resolve("paranoid.yaml"), """
                    policyId: "paranoid-mode-v1"
                    version: "1"
                    storageClassId: "PARANOID_MODE"
                    compression:
                      enabled: true
                      algorithm: "ZSTD"
                      level: 3
                    encryption:
                      enabled: true
                      mode: "ML_KEM_1024_AES_256_GCM"
                      keyReference: "wave3-crypt-key"
                    erasureCoding:
                      enabled: true
                      dataBlocks: 4
                      parityBlocks: 2
                    replication:
                      factor: 1
                    """);
        }
    }

    private void bootSingleNodeServer() {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
                .profiles("storage-engine")
                .run(
                        "--server.port=0",
                        "--admin.api.enabled=false",
                        "--webdav.api.enabled=false",
                        "--samba.vfs.enabled=false",
                        "--s3.security.enabled=false",
                        "--storage.engine.filesystem.root=" + storageRoot,
                        "--storage.engine.crypt.key-file=" + cryptKeyFile,
                        "--storage.engine.policies.dir=" + policiesDir,
                        "--storage.engine.devices.dir=" + catalogRoot.resolve("devices"),
                        "--storage.engine.disksets.dir=" + catalogRoot.resolve("disksets"));
        Environment env = activeContext.getBean(Environment.class);
        activePort = Integer.parseInt(env.getRequiredProperty("local.server.port"));
        httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    }

    private HttpResponse<byte[]> httpPut(String pathAndQuery, byte[] body, Map<String, String> headers)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + activePort + pathAndQuery))
                .timeout(TIMEOUT)
                .PUT(HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach(b::header);
        return httpClient.send(b.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private HttpResponse<byte[]> httpGet(String pathAndQuery) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + activePort + pathAndQuery))
                .timeout(TIMEOUT)
                .GET()
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
    }

    private HttpResponse<byte[]> httpDelete(String pathAndQuery) throws Exception {
        HttpRequest req = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + activePort + pathAndQuery))
                .timeout(TIMEOUT)
                .DELETE()
                .build();
        return httpClient.send(req, HttpResponse.BodyHandlers.ofByteArray());
    }

    private static List<Path> listManifestFiles(Path root) throws IOException {
        Path dir = root.resolve("metadata/manifests");
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> s = Files.list(dir)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".properties"))
                    .toList();
        }
    }

    private static List<Properties> loadAllManifestProperties(Path root) throws IOException {
        List<Properties> out = new ArrayList<>();
        for (Path p : listManifestFiles(root)) {
            Properties props = new Properties();
            props.load(new StringReader(Files.readString(p)));
            out.add(props);
        }
        return out;
    }

    private static long countChunkArtifacts(Path root) throws IOException {
        Path chunks = root.resolve("nodes/node-001/chunks");
        if (!Files.isDirectory(chunks)) {
            return 0L;
        }
        try (Stream<Path> s = Files.list(chunks)) {
            return s.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().endsWith(".sha256"))
                    .filter(p -> !p.getFileName().toString().endsWith(".tmp"))
                    .count();
        }
    }

    private static byte[] patternedBytes(int len, int seed) {
        byte[] out = new byte[len];
        for (int i = 0; i < len; i++) {
            out[i] = (byte) ((i * 37 + seed + (i >>> 6)) & 0xFF);
        }
        return out;
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    private void stopContextOnly() {
        if (activeContext != null) {
            try {
                activeContext.close();
            } catch (Exception ignored) {
            }
            activeContext = null;
        }
    }

    private void stopAll() {
        stopContextOnly();
        if (peerC != null) {
            try {
                peerC.close();
            } catch (Exception ignored) {
            }
            peerC = null;
        }
        if (peerB != null) {
            try {
                peerB.close();
            } catch (Exception ignored) {
            }
            peerB = null;
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                }
            });
        }
    }
}
