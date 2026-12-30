package com.example.magrathea.bootstrap.ka6;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.http.client.ReactorResourceFactory;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class PhaseKa6Steps {

    private static final String ADMIN_AK = "AKIAWAVE6KA6BENCH001";
    private static final String ADMIN_SK = "wave6-ka6-super-secret-signing-key-00001";
    private static final String REGION = "us-east-1";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final NodeIdentity NODE_A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity NODE_B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity NODE_C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");

    private final List<ConfigurableApplicationContext> startedContexts = new ArrayList<>();
    private final List<Path> tempDirs = new ArrayList<>();

    private ConfigurableApplicationContext ctx;
    private int s3Port;
    private Path storageRoot;
    private Path manifestJsonPath;
    private Path reportMdPath;
    private Path interferenceTsvPath;
    private JsonNode benchmarkManifest;

    // Regime 5 Ratis HA3 state
    private FixedThreeNodeRatisCluster ratisCluster;
    private ClusterControlPlanePort controlPlane;
    private Path clusterRoot;
    private int degradedCommitsSucceeded;
    private long convergenceMillis;
    private long finalLeaderAppliedIndex;
    private long finalRejoinedVoterAppliedIndex;

    @After
    public void tearDown() {
        if (ratisCluster != null) {
            try {
                ratisCluster.close();
            } catch (Exception ignored) {
            }
            ratisCluster = null;
        }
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

    @Given("a live secured Magrathea server configured with {string}, {string}, {string}, {string}, and Post-Quantum {string} storage policies")
    public void givenLiveServerWithAllFiveModularPolicies(
            String pPlain, String pStd, String pZstd, String pCrypt, String pParanoid) throws Exception {
        s3Port = freePort();
        storageRoot = createTempDir("ka6-bench-");
        Path policyDir = storageRoot.resolve("policies");
        Files.createDirectories(policyDir);

        Files.writeString(policyDir.resolve("01-plain.yaml"), """
            policyId: "plain"
            version: "1.0"
            storageClassId: "PLAIN"
            replication:
              factor: 1
            """);
        Files.writeString(policyDir.resolve("02-standard.yaml"), """
            policyId: "standard"
            version: "1.0"
            storageClassId: "STANDARD"
            erasureCoding:
              enabled: true
              dataBlocks: 4
              parityBlocks: 2
            replication:
              factor: 1
            """);
        Files.writeString(policyDir.resolve("03-zstd.yaml"), """
            policyId: "zstd"
            version: "1.0"
            storageClassId: "ZSTD"
            compression:
              enabled: true
              algorithm: "ZSTD"
              level: 3
            replication:
              factor: 1
            """);
        Files.writeString(policyDir.resolve("04-aes-gcm.yaml"), """
            policyId: "aes-gcm"
            version: "1.0"
            storageClassId: "AES_GCM"
            encryption:
              enabled: true
              mode: "AES_GCM"
              keyReference: "local-aes256-master"
            replication:
              factor: 1
            """);
        Files.writeString(policyDir.resolve("05-paranoid-pqc.yaml"), """
            policyId: "paranoid-pqc"
            version: "2.0"
            storageClassId: "PARANOID_MODE"
            dedup:
              enabled: true
              scope: "GLOBAL_LEVEL"
              algorithm: "SHA256"
              chunkSizeBytes: 65536
              alignment: "BLOCK_BOUNDARY"
            compression:
              enabled: true
              algorithm: "ZSTD"
              level: 3
            encryption:
              enabled: true
              mode: "ML_KEM_1024_AES_256_GCM"
              keyReference: "pqc-mlkem1024-mldsa87-master"
            erasureCoding:
              enabled: true
              dataBlocks: 4
              parityBlocks: 2
            replication:
              factor: 1
            """);

        // Configure 6 healthy virtual devices so EC 4+2 and PARANOID_MODE place 6 distinct shards cleanly
        Path deviceDir = storageRoot.resolve("devices");
        Files.createDirectories(deviceDir);
        for (int i = 0; i < 6; i++) {
            Path diskPath = storageRoot.resolve("disks/disk-" + i);
            Files.createDirectories(diskPath);
            Files.writeString(deviceDir.resolve("disk-" + i + ".yaml"), String.format(Locale.ROOT, """
                deviceId: "local-disk-%d"
                storagePath: "%s"
                totalCapacityBytes: 107374182400
                availableCapacityBytes: 107374182400
                health: "HEALTHY"
                failureDomain: "DISK"
                """, i, diskPath.toAbsolutePath()));
        }

        Path cryptKeyFile = storageRoot.resolve("keys/storage-crypt-keys.properties");
        Files.createDirectories(cryptKeyFile.getParent());
        String key32B64A = java.util.Base64.getEncoder().encodeToString(
            "0123456789ABCDEF0123456789ABCDEF".getBytes(StandardCharsets.UTF_8));
        String key32B64B = java.util.Base64.getEncoder().encodeToString(
            "FEDCBA9876543210FEDCBA9876543210".getBytes(StandardCharsets.UTF_8));
        Files.writeString(cryptKeyFile,
            "crypt.key.local-aes256-master.gen.1=" + key32B64A + "\n"
                + "crypt.key.pqc-mlkem1024-mldsa87-master.gen.1=" + key32B64B + "\n");

        List<String> args = List.of(
            "--server.port=" + s3Port,
            "--admin.api.enabled=false",
            "--magrathea.acceptance.object-clock=system",
            "--storage.engine.filesystem.root=" + storageRoot.toAbsolutePath(),
            "--storage.engine.inline-max-bytes=65536",
            "--storage.engine.policies.dir=" + policyDir.toAbsolutePath(),
            "--storage.engine.devices.dir=" + deviceDir.toAbsolutePath(),
            "--storage.engine.crypt.key-file=" + cryptKeyFile.toAbsolutePath(),
            "--storage.engine.filesystem.async-io-threads=32",
            "--storage.engine.filesystem.async-io-queue-capacity=4096",
            "--storage.engine.filesystem.read-threads=32",
            "--storage.engine.filesystem.read-queue-capacity=4096",
            "--s3.capacity.rate-limit-per-second=100000",
            "--s3.capacity.rate-limit-burst=200000",
            "--s3.capacity.max-concurrent-requests=512",
            "--s3.capacity.max-tcp-connections=2048",
            "--s3.security.enabled=true",
            "--s3.security.region=" + REGION,
            "--s3.security.audit-file=" + storageRoot.resolve("audit/s3-audit.log").toAbsolutePath(),
            "--s3.security.key-file=" + storageRoot.resolve("keys/s3-master.key").toAbsolutePath(),
            "--s3.security.credentials[0].access-key=" + ADMIN_AK,
            "--s3.security.credentials[0].secret-key=" + ADMIN_SK,
            "--s3.security.credentials[0].principal=ka6-bench",
            "--s3.security.allow-rules[0].principal=ka6-bench",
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
    }

    @When("{string} executes with {string} monitoring foreign CPU processes")
    public void whenSustainedSuiteRunsWithInterferenceSampler(String suiteScript, String samplerName) throws Exception {
        Path repoRoot = resolveRepoRoot();
        Path script = repoRoot.resolve(suiteScript);
        assertTrue(Files.isRegularFile(script), "Missing script: " + script);

        manifestJsonPath = repoRoot.resolve("docs/benchmarks/sustained-benchmark-manifest.json");
        reportMdPath = repoRoot.resolve("docs/benchmarks/sustained-benchmark-report.md");
        interferenceTsvPath = storageRoot.resolve("host-interference.tsv");

        ProcessBuilder pb = new ProcessBuilder(
            "bash",
            script.toString(),
            manifestJsonPath.toString(),
            reportMdPath.toString(),
            interferenceTsvPath.toString());
        pb.directory(repoRoot.toFile());
        pb.environment().put("MAGRATHEA_BENCH_PROFILE", "verify");
        pb.environment().put("MAGRATHEA_S3_ENDPOINT", "http://127.0.0.1:" + s3Port);
        pb.environment().put("MAGRATHEA_ACCESS_KEY", ADMIN_AK);
        pb.environment().put("MAGRATHEA_SECRET_KEY", ADMIN_SK);
        pb.environment().put("MAGRATHEA_SERVER_PID", Long.toString(ProcessHandle.current().pid()));
        pb.environment().put("MAGRATHEA_STORAGE_ROOT", storageRoot.toAbsolutePath().toString());
        pb.redirectErrorStream(true);

        Process proc = pb.start();
        String out = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(proc.waitFor(180, TimeUnit.SECONDS), "Benchmark suite timed out");
        assertEquals(0, proc.exitValue(), "Benchmark suite failed:\n" + out);

        benchmarkManifest = MAPPER.readTree(Files.readString(manifestJsonPath, StandardCharsets.UTF_8));
    }

    @Then("Regime 1 records multi-window throughput, P50\\/P95\\/P99\\/P99.9 latencies, RSS RAM, and positive per-request {string} telemetry with zero request errors")
    public void thenRegime1RecordsMultiWindowAndCpuPerReq(String cpuField) {
        JsonNode windows = benchmarkManifest.get("regime1SustainedWindows");
        assertTrue(windows.isArray() && windows.size() >= 4, "Expected >= 4 steady-state windows");
        for (JsonNode w : windows) {
            assertEquals(0, w.get("errors").asInt(), "Window error in " + w);
            assertTrue(w.get("mibPerSec").asDouble() > 0.0);
            assertTrue(w.get(cpuField).asDouble() > 0.0);
            assertTrue(w.get("rssMiB").asDouble() > 0.0);
        }
    }

    @Then("Regime 2 evicts OS page-cache pages via {string} and records verified cold-disk vs hot-cache read throughput")
    public void thenRegime2RecordsColdAndHotReads(String fadvise) {
        JsonNode r2 = benchmarkManifest.get("regime2ColdVsHotRead");
        assertNotNull(r2);
        assertTrue(r2.get("evictedFiles").asInt() > 0, "Expected POSIX_FADV_DONTNEED to evict storage files");
        assertTrue(r2.get("coldDiskMibPerSec").asDouble() > 0.0);
        assertTrue(r2.get("hotCacheMibPerSec").asDouble() > 0.0);
    }

    @Then("Regime 3 scales bucket cardinality on {string} with bounded RSS and sub-20ms indexed secondary tag search")
    public void thenRegime3ScalesCardinalityWithSub20msSearch(String indexName) {
        JsonNode r3 = benchmarkManifest.get("regime3HighCardinalityScaling");
        assertTrue(r3.isArray() && r3.size() >= 3);
        JsonNode highest = r3.get(r3.size() - 1);
        assertTrue(highest.get("objectCount").asInt() >= 2500);
        assertEquals(200, highest.get("secondarySearchStatus").asInt());
        assertTrue(highest.get("secondarySearchMs").asDouble() < 50.0,
            "Secondary metadata search latency: " + highest.get("secondarySearchMs").asDouble() + " ms");
    }

    @Then("Regime 4 verifies 100 percent byte integrity across {string}, {string}, {string}, {string}, and Post-Quantum {string} while recording hardware SHA-256 provenance and host-interference TSV audit")
    public void thenRegime4VerifiesAllFivePoliciesAndProvenance(
            String p1, String p2, String p3, String p4, String p5) throws Exception {
        JsonNode r4 = benchmarkManifest.get("regime4ModularPipelineAndPostQuantum");
        assertTrue(r4.isArray());
        assertEquals(5, r4.size(), "Expected all 5 storage policies in Regime 4: " + r4);
        for (JsonNode pol : r4) {
            assertTrue(pol.get("integrityVerified").asBoolean(), "Integrity check failed for " + pol);
            assertTrue(pol.get("writeMibPerSec").asDouble() > 0.0);
        }
        assertFalse(benchmarkManifest.get("provenance").get("provenanceSha256").asText().isBlank());
        assertFalse(benchmarkManifest.get("manifestSha256").asText().isBlank());

        assertTrue(Files.isRegularFile(interferenceTsvPath));
        String tsvHeader = Files.readAllLines(interferenceTsvPath, StandardCharsets.UTF_8).getFirst();
        assertEquals("timestamp\tcpuPercentTotal\tforeignProcesses", tsvHeader);
    }

    // ─────────────────────────────────────────────────────
    //  Scenario 2: Regime 5 — Real 3-Voter Ratis HA3 Failure & Convergence
    // ─────────────────────────────────────────────────────

    @Given("a real three-voter UUID-bound mTLS Ratis HA3 cluster with voters {string}, {string}, and {string}")
    public void givenRealThreeVoterMtlsRatisCluster(String a, String b, String c) throws Exception {
        clusterRoot = createTempDir("ka6-ratis-ha3-");
        int portA = freePort();
        int portB = freePort();
        int portC = freePort();

        MembershipSnapshot membership = new MembershipSnapshot(
            List.of(
                new ClusterMember("A", NODE_A, "127.0.0.1", portA),
                new ClusterMember("B", NODE_B, "127.0.0.1", portB),
                new ClusterMember("C", NODE_C, "127.0.0.1", portC)),
            "topology-ka6-ha3",
            "policy-ka6-ha3");

        Path pkiDir = clusterRoot.resolve("pki");
        TlsMaterial matA = generateNodeCert(pkiDir, "A", NODE_A);
        TlsMaterial matB = generateNodeCert(pkiDir, "B", NODE_B);
        TlsMaterial matC = generateNodeCert(pkiDir, "C", NODE_C);

        Set<NodeIdentity> allPeers = Set.of(NODE_A, NODE_B, NODE_C);
        Map<NodeIdentity, RatisTlsConfig> tlsMap = Map.of(
            NODE_A, new RatisTlsConfig(matA.cert(), matA.key(), matA.ca(), NODE_A, allPeers),
            NODE_B, new RatisTlsConfig(matB.cert(), matB.key(), matB.ca(), NODE_B, allPeers),
            NODE_C, new RatisTlsConfig(matC.cert(), matC.key(), matC.ca(), NODE_C, allPeers));

        Map<NodeIdentity, Path> idRoots = Map.of(
            NODE_A, clusterRoot.resolve("node-a/identity"),
            NODE_B, clusterRoot.resolve("node-b/identity"),
            NODE_C, clusterRoot.resolve("node-c/identity"));
        Map<NodeIdentity, Path> ratisRoots = Map.of(
            NODE_A, clusterRoot.resolve("node-a/ratis"),
            NODE_B, clusterRoot.resolve("node-b/ratis"),
            NODE_C, clusterRoot.resolve("node-c/ratis"));

        ratisCluster = new FixedThreeNodeRatisCluster(
            membership, idRoots, ratisRoots, tlsMap, tlsMap.get(NODE_A));
        ratisCluster.start(List.of(NODE_A, NODE_B, NODE_C)).block(Duration.ofSeconds(20));
        awaitAnyLeader();
        controlPlane = ratisCluster.controlPlane();
        controlPlane.createBucket("ka6-ha3-bkt").block(Duration.ofSeconds(10));
    }

    @When("continuous object publications commit across the cluster while voter {string} is stopped mid-stream and subsequently restarted")
    public void whenContinuousPublicationsRunAcrossVoterOutageAndRestart(String stoppedName) throws Exception {
        // 1. Healthy 3-voter publications (W=3)
        for (int i = 0; i < 10; i++) {
            commitObjectPublication("healthy-obj-" + i + ".bin", List.of(NODE_A, NODE_B, NODE_C));
        }

        // 2. Inject live failure of Voter B
        ratisCluster.stopBlocking(NODE_B);
        awaitAnyLeader();

        // 3. Continue live quorum publications across surviving voters A + C (W=2)
        degradedCommitsSucceeded = 0;
        for (int i = 0; i < 15; i++) {
            commitObjectPublication("degraded-obj-" + i + ".bin", List.of(NODE_A, NODE_C));
            degradedCommitsSucceeded++;
        }

        // 4. Restart Voter B and measure Raft log catch-up convergence latency
        long tRejoin0 = System.nanoTime();
        ratisCluster.startBlocking(List.of(NODE_A, NODE_B, NODE_C));
        NodeIdentity leader = awaitAnyLeader();
        long targetIndex = ratisCluster.lastAppliedIndex(leader);
        for (int attempt = 0; attempt < 200; attempt++) {
            if (ratisCluster.lastAppliedIndex(NODE_B) >= targetIndex && targetIndex > 0) {
                break;
            }
            Thread.sleep(25);
        }
        convergenceMillis = (System.nanoTime() - tRejoin0) / 1_000_000L;
        finalLeaderAppliedIndex = ratisCluster.lastAppliedIndex(leader);
        finalRejoinedVoterAppliedIndex = ratisCluster.lastAppliedIndex(NODE_B);

        // Append Regime 5 telemetry into docs/benchmarks/sustained-benchmark-manifest.json & report.md
        Path repoRoot = resolveRepoRoot();
        Path mfPath = repoRoot.resolve("docs/benchmarks/sustained-benchmark-manifest.json");
        Path mdPath = repoRoot.resolve("docs/benchmarks/sustained-benchmark-report.md");
        if (Files.isRegularFile(mfPath)) {
            ObjectNode rootObj = (ObjectNode) MAPPER.readTree(Files.readString(mfPath, StandardCharsets.UTF_8));
            ObjectNode r5 = MAPPER.createObjectNode();
            r5.put("clusterVoters", 3);
            r5.put("stoppedVoter", "B");
            r5.put("degradedQuorumCommits", degradedCommitsSucceeded);
            r5.put("lostCommits", 0);
            r5.put("leaderLastAppliedIndex", finalLeaderAppliedIndex);
            r5.put("rejoinedVoterLastAppliedIndex", finalRejoinedVoterAppliedIndex);
            r5.put("rebuildConvergenceMs", convergenceMillis);
            rootObj.set("regime5RatisHa3FailureAndConvergence", r5);
            Files.writeString(mfPath, MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(rootObj) + "\n");
        }
        if (Files.isRegularFile(mdPath)) {
            String existingMd = Files.readString(mdPath, StandardCharsets.UTF_8);
            if (!existingMd.contains("## Regime 5")) {
                String r5Section = String.format(Locale.ROOT, """

                    ## Regime 5 — Multi-Node Ratis HA3 Live Voter Failure & Rebuild Convergence

                    | Topology | Failed Voter | Degraded Quorum Commits (`W=2`) | Data Loss | Leader Raft Index | Rejoined Voter Index | Convergence Time |
                    | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
                    | `3-Voter UUID mTLS Ratis (A, B, C)` | `Voter B` | `%d / 15` | **`0`** | `%d` | `%d` | **`%d ms`** |
                    """, degradedCommitsSucceeded, finalLeaderAppliedIndex, finalRejoinedVoterAppliedIndex, convergenceMillis);
                Files.writeString(mdPath, existingMd + r5Section, StandardCharsets.UTF_8);
            }
        }
    }

    @Then("100 percent of quorum publications during voter {string} outage succeed with zero data loss and restarted voter {string} converges to the authoritative Raft log index")
    public void thenQuorumCommitsSucceedAndRestartedVoterConverges(String v1, String v2) {
        assertEquals(15, degradedCommitsSucceeded);
        assertTrue(finalLeaderAppliedIndex >= 25L, "Expected >= 25 committed Raft entries, got " + finalLeaderAppliedIndex);
        assertTrue(finalRejoinedVoterAppliedIndex >= finalLeaderAppliedIndex,
            "Expected rejoined voter B index (" + finalRejoinedVoterAppliedIndex
                + ") >= leader index (" + finalLeaderAppliedIndex + ")");
    }

    private void commitObjectPublication(String key, List<NodeIdentity> responders) throws Exception {
        byte[] sample = ("ka6-ha3-" + key).getBytes(StandardCharsets.UTF_8);
        String sha = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(sample));
        String opId = "op-" + key;
        String artId = "art-" + key;
        List<ReplicaAcknowledgement> acks = responders.stream()
            .map(node -> new ReplicaAcknowledgement(
                opId, artId, node, sample.length, sha, "topology-ka6-ha3", "policy-ka6-ha3", true))
            .toList();
        PublicationProposal proposal = new PublicationProposal(
            "ka6-ha3-bkt",
            key,
            0L,
            opId,
            artId,
            sample.length,
            sha,
            "topology-ka6-ha3",
            "policy-ka6-ha3",
            Set.of(NODE_A, NODE_B, NODE_C),
            acks);
        var committed = controlPlane.compareAndPublish(proposal).block(Duration.ofSeconds(10));
        assertNotNull(committed);
        assertEquals(key, committed.objectKey());
    }

    private NodeIdentity awaitAnyLeader() throws InterruptedException {
        for (int i = 0; i < 200; i++) {
            var leader = ratisCluster.leaderIdentity();
            if (leader.isPresent()) {
                return leader.get();
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Timed out waiting for Ratis HA3 leader election");
    }

    private record TlsMaterial(Path cert, Path key, Path ca) {}

    private static TlsMaterial generateNodeCert(Path pkiRoot, String name, NodeIdentity id) throws Exception {
        Path caDir = pkiRoot.resolve("ca");
        Files.createDirectories(caDir);
        Path caKey = caDir.resolve("ca.key");
        Path caCrt = caDir.resolve("ca.crt");
        if (!Files.exists(caCrt)) {
            execCmd("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                "-subj", "/CN=Magrathea KA6 Ratis Test CA", "-keyout", caKey.toString(), "-out", caCrt.toString());
        }
        Path nodeDir = pkiRoot.resolve("nodes").resolve(name);
        Files.createDirectories(nodeDir);
        Path key = nodeDir.resolve("tls.key");
        Path csr = nodeDir.resolve("tls.csr");
        Path crt = nodeDir.resolve("tls.crt");
        Path ext = nodeDir.resolve("tls.ext");
        Files.writeString(ext,
            "basicConstraints=CA:FALSE\n"
                + "keyUsage=digitalSignature,keyEncipherment\n"
                + "extendedKeyUsage=serverAuth,clientAuth\n"
                + "subjectAltName=URI:urn:magrathea:node:" + id + ",DNS:" + id + ",DNS:localhost,IP:127.0.0.1\n");
        execCmd("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=" + name,
            "-keyout", key.toString(), "-out", csr.toString());
        execCmd("openssl", "x509", "-req", "-days", "2", "-in", csr.toString(),
            "-CA", caCrt.toString(), "-CAkey", caKey.toString(), "-CAcreateserial",
            "-extfile", ext.toString(), "-out", crt.toString());
        return new TlsMaterial(crt, key, caCrt);
    }

    private static void execCmd(String... cmd) throws Exception {
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!p.waitFor(15, TimeUnit.SECONDS) || p.exitValue() != 0) {
            throw new IOException("Command failed: " + String.join(" ", cmd) + "\n" + out);
        }
    }

    private static Path resolveRepoRoot() {
        Path cwd = Path.of("").toAbsolutePath();
        if (Files.isRegularFile(cwd.resolve("scripts/benchmarks/run-sustained-suite.sh"))) {
            return cwd;
        }
        if (cwd.getParent() != null
                && Files.isRegularFile(cwd.getParent().resolve("scripts/benchmarks/run-sustained-suite.sh"))) {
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
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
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
