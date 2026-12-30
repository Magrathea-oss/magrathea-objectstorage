package com.example.magrathea.bootstrap.wave2;

import com.example.magrathea.admin.application.port.AdminClusterMembershipProvider;
import com.example.magrathea.admin.web.AdminRouter;
import com.example.magrathea.bootstrap.ClusterAdminMembershipProviderConfig;
import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.bootstrap.wave3.Wave3ClusterTestSupport;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.ClusterReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.ClusterReactiveS3ObjectRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.LsmOneMillionKeysXmx512mProbe;
import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.storageengine.application.port.ChunkStorePort;
import com.example.magrathea.storageengine.cluster.application.ClusterEcGeometry;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.PreparedEcShard;
import com.example.magrathea.storageengine.cluster.application.WeightedDynamicEcPlacement;
import com.example.magrathea.storageengine.domain.distributed.DistributedNode;
import com.example.magrathea.storageengine.domain.distributed.DistributedNodeHealth;
import com.example.magrathea.storageengine.domain.distributed.DistributedPlacementPlanner;
import com.example.magrathea.storageengine.domain.distributed.DistributedTopology;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemChunkStorePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Wave2LsmRangeAndDynamicClusterSteps {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final DataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private Path tempDir;

    // Scenario 1 state
    private String xmxFlag;
    private Map<String, Long> lsmProbeMetrics;

    // Scenario 2 state
    private ConfigurableApplicationContext s3AppContext;
    private int s3Port;
    private byte[][] windowPatterns;
    private int[] windowPatternIndexForOrdinal;
    private long totalParanoidLogicalBytes;
    private byte[] actualFooterRangeBytes;
    private byte[] expectedFooterRangeBytes;
    private long footerDiskBytesRead;
    private byte[] actualCrossWindowRangeBytes;
    private byte[] expectedCrossWindowRangeBytes;
    private long crossWindowDiskBytesRead;

    // Scenario 3 state
    private Wave3ClusterTestSupport.ClusterFixture clusterFixture;
    private ClusterNodeRuntime nodeA;
    private ClusterNodeRuntime nodeB;
    private ClusterNodeRuntime nodeC;
    private GrpcReplicaServer nodeDDataServer;
    private FileLocalArtifactStore nodeDArtifacts;
    private int nodeDControlPort;
    private int nodeDDataPort;
    private WebTestClient adminWebClient;
    private double observedWeightRatio;
    private boolean liveReadsAndRestartVerified;

    @After
    public void cleanup() throws Exception {
        if (s3AppContext != null) {
            s3AppContext.close();
            s3AppContext = null;
        }
        if (nodeDDataServer != null) {
            nodeDDataServer.close();
            nodeDDataServer = null;
        }
        if (nodeC != null) {
            nodeC.close();
            nodeC = null;
        }
        if (nodeB != null) {
            nodeB.close();
            nodeB = null;
        }
        if (nodeA != null) {
            nodeA.close();
            nodeA = null;
        }
        if (tempDir != null && Files.exists(tempDir)) {
            try (Stream<Path> walk = Files.walk(tempDir)) {
                for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(p);
                }
            }
            tempDir = null;
        }
    }

    // ── Scenario 1: 1,000,000 keys inside a forked -Xmx512m JVM + < 20 ms secondary search ──

    @Given("a forked JVM hard-capped at {string} opening a pure-Java LSM reference and secondary index")
    public void prepareForkedXmx512mJvm(String flag) throws IOException {
        this.xmxFlag = flag;
        this.tempDir = Files.createTempDirectory("wave2-lsm-1m-");
    }

    @When("the forked JVM indexes {int} object keys across tags, Parquet content-types, storage classes, sizes, and timestamps and restarts the index from disk")
    public void runForkedOneMillionKeyLsmProbe(int keyCount) throws Exception {
        String javaBin = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String classpath = System.getProperty("java.class.path");
        Process proc = new ProcessBuilder(
                javaBin,
                xmxFlag,
                "-cp",
                classpath,
                LsmOneMillionKeysXmx512mProbe.class.getName(),
                tempDir.toString(),
                Integer.toString(keyCount))
            .redirectErrorStream(true)
            .start();

        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int code = proc.waitFor();
        assertEquals(0, code, "Forked " + xmxFlag + " probe failed:\n" + output);

        String resultLine = Arrays.stream(output.split("\\R"))
            .filter(line -> line.startsWith("PROBE_RESULT:"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing PROBE_RESULT in:\n" + output));

        lsmProbeMetrics = new HashMap<>();
        for (String kv : resultLine.substring("PROBE_RESULT:".length()).split(";")) {
            int eq = kv.indexOf('=');
            if (eq > 0) {
                lsmProbeMetrics.put(kv.substring(0, eq), Long.parseLong(kv.substring(eq + 1)));
            }
        }
    }

    @Then("the forked {string} JVM completes without OutOfMemoryError with retained heap below {int} MiB and compacted SSTables on disk")
    public void assertBoundedHeapAndSstables(String expectedFlag, int maxHeapMiB) {
        assertEquals(expectedFlag, this.xmxFlag);
        assertNotNull(lsmProbeMetrics);
        long usedHeapMiB = lsmProbeMetrics.get("usedHeapMiB");
        long sstCount = lsmProbeMetrics.get("sstCount");
        long sparseRamBytes = lsmProbeMetrics.get("sparseRamBytes");
        assertTrue(usedHeapMiB < maxHeapMiB,
            "Expected used heap < " + maxHeapMiB + " MiB for 1,000,000 keys, got " + usedHeapMiB + " MiB");
        assertTrue(sstCount >= 1, "Expected compacted SSTables on disk, got " + sstCount);
        assertTrue(sparseRamBytes < 16L * 1024L * 1024L,
            "Expected packed primitive sparse block index < 16 MiB RAM, got " + sparseRamBytes);
    }

    @Then("secondary searches by exact tag, {string} content-type, byte-size range, and modified-time range each complete in under {int} ms with exact matching keys")
    public void assertSub20msSecondarySearches(String expectedCt, int maxMillis) {
        assertEquals("application/parquet", expectedCt);
        long maxMicros = maxMillis * 1_000L;

        assertEquals(5L, lsmProbeMetrics.get("tagCount"), "Exact tag match count");
        assertEquals(4L, lsmProbeMetrics.get("ctCount"), "Parquet content-type match count");
        assertEquals(3L, lsmProbeMetrics.get("sizeCount"), "Size range match count");
        assertEquals(2L, lsmProbeMetrics.get("mtimeCount"), "Modified-time range match count");

        assertTrue(lsmProbeMetrics.get("tagMicros") < maxMicros,
            "Tag search exceeded 20 ms: " + lsmProbeMetrics.get("tagMicros") + " us");
        assertTrue(lsmProbeMetrics.get("ctMicros") < maxMicros,
            "Content-Type search exceeded 20 ms: " + lsmProbeMetrics.get("ctMicros") + " us");
        assertTrue(lsmProbeMetrics.get("sizeMicros") < maxMicros,
            "Size range search exceeded 20 ms: " + lsmProbeMetrics.get("sizeMicros") + " us");
        assertTrue(lsmProbeMetrics.get("mtimeMicros") < maxMicros,
            "Modified-time range search exceeded 20 ms: " + lsmProbeMetrics.get("mtimeMicros") + " us");
    }

    // ── Scenario 2: Proportional Range GET on 256 MiB Post-Quantum PARANOID_MODE object ──

    @Configuration(proxyBeanMethods = false)
    @org.springframework.context.annotation.Profile("wave2-counting-chunkstore")
    public static class CountingChunkStoreTestConfig {
        static final AtomicLong PHYSICAL_BYTES_READ = new AtomicLong();

        @Bean
        @Primary
        ChunkStorePort countingChunkStorePort(FileSystemStorageCluster cluster) {
            return new FileSystemChunkStorePort(cluster) {
                @Override
                public Mono<byte[]> read(ChunkId chunkId) {
                    return super.read(chunkId)
                        .doOnNext(bytes -> PHYSICAL_BYTES_READ.addAndGet(bytes.length));
                }

                @Override
                public Mono<byte[]> read(StorageArtifactReferenceDescriptor artifact) {
                    return super.read(artifact)
                        .doOnNext(bytes -> PHYSICAL_BYTES_READ.addAndGet(bytes.length));
                }

                @Override
                public Mono<Flux<byte[]>> prepareReadStream(StorageArtifactReferenceDescriptor artifact) {
                    return super.prepareReadStream(artifact)
                        .map(flux -> flux.doOnNext(bytes -> PHYSICAL_BYTES_READ.addAndGet(bytes.length)));
                }

                @Override
                public Mono<Flux<DataBuffer>> prepareReadBufferStream(
                        StorageArtifactReferenceDescriptor artifact,
                        DataBufferFactory bufferFactory) {
                    return super.prepareReadBufferStream(artifact, bufferFactory)
                        .map(flux -> flux.doOnNext(
                            buf -> PHYSICAL_BYTES_READ.addAndGet(buf.readableByteCount())));
                }
            };
        }
    }

    @Given("a {long}-byte multi-window object stored under Post-Quantum {string} with physical disk-read byte accounting")
    public void store256MiBPostQuantumParanoidObject(long totalBytes, String storageClass) throws Exception {
        assertEquals(268_435_456L, totalBytes); // 256 MiB = 256 * 1 MiB windows
        this.totalParanoidLogicalBytes = totalBytes;
        this.tempDir = Files.createTempDirectory("wave2-range-256m-");
        Path storageRoot = Files.createDirectories(tempDir.resolve("storage"));
        Path policyDir = Files.createDirectories(tempDir.resolve("policies"));
        byte[] rawKey = new byte[32];
        for (int i = 0; i < 32; i++) {
            rawKey[i] = (byte) ((0x4B + i * 23) & 0xFF);
        }
        Path cryptKeyFile = tempDir.resolve("crypt-keys.properties");
        Files.writeString(
            cryptKeyFile,
            "crypt.key.crypt-key-001.gen.1="
                + java.util.Base64.getEncoder().encodeToString(rawKey) + "\n");
        Files.writeString(policyDir.resolve("standard.yaml"), """
            policyId: "standard"
            version: "1"
            storageClassId: "STANDARD"
            replication:
              factor: 1
            """);
        Files.writeString(policyDir.resolve("paranoid-pqc.yaml"), """
            policyId: "paranoid-mode-pqc"
            version: "2"
            storageClassId: "PARANOID_MODE"
            dedup:
              enabled: true
              chunkSizeBytes: 1048576
              scope: "GLOBAL"
              algorithm: "SHA256"
            compression:
              enabled: true
              algorithm: "ZSTD"
              level: 3
            encryption:
              enabled: true
              mode: "ML_KEM_1024_AES_256_GCM"
              keyReference: "crypt-key-001"
            replication:
              factor: 1
            erasureCoding:
              enabled: true
              dataBlocks: 4
              parityBlocks: 2
            """);

        this.s3AppContext = new SpringApplicationBuilder(
                MagratheaApplication.class, CountingChunkStoreTestConfig.class)
            .profiles("storage-engine", "developer", "wave2-counting-chunkstore")
            .run(
                "--server.port=0",
                "--admin.api.enabled=false",
                "--webdav.api.enabled=false",
                "--samba.vfs.enabled=false",
                "--timemachine.api.enabled=false",
                "--s3.security.enabled=false",
                "--storage.engine.filesystem.root=" + storageRoot,
                "--storage.engine.crypt.key-file=" + cryptKeyFile,
                "--storage.engine.policies.dir=" + policyDir);
        this.s3Port = Integer.parseInt(
            s3AppContext.getEnvironment().getProperty("local.server.port", "8080"));

        // Build 8 distinct 1-MiB deterministic compressible+structured patterns (unique header 0,
        // unique boundary 127 & 128, unique Parquet footer 255, plus 4 shared interior patterns)
        int windowBytes = 1024 * 1024;
        int windowCount = 256;
        this.windowPatterns = new byte[8][windowBytes];
        for (int p = 0; p < 8; p++) {
            byte[] buf = windowPatterns[p];
            for (int i = 0; i < windowBytes; i++) {
                buf[i] = (byte) ((p * 37 + (i >>> 6) * 13 + (i & 63)) & 0xFF);
            }
            if (p == 7) {
                // Embed canonical Parquet magic "PAR1" at end of footer window
                buf[windowBytes - 4] = 'P';
                buf[windowBytes - 3] = 'A';
                buf[windowBytes - 2] = 'R';
                buf[windowBytes - 1] = '1';
            }
        }
        this.windowPatternIndexForOrdinal = new int[windowCount];
        for (int w = 0; w < windowCount; w++) {
            if (w == 0) {
                windowPatternIndexForOrdinal[w] = 4;
            } else if (w == 127) {
                windowPatternIndexForOrdinal[w] = 5;
            } else if (w == 128) {
                windowPatternIndexForOrdinal[w] = 6;
            } else if (w == 255) {
                windowPatternIndexForOrdinal[w] = 7;
            } else {
                windowPatternIndexForOrdinal[w] = w & 3; // 0..3
            }
        }

        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        HttpResponse<String> mkBucket = client.send(
            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + s3Port + "/lake-parquet"))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(200, mkBucket.statusCode());

        // Stream all 256 MiB without allocating a 256 MiB array in test heap
        InputStream payloadStream = new InputStream() {
            int winIdx = 0;
            int offsetInWin = 0;

            @Override
            public int read() {
                if (winIdx >= windowCount) {
                    return -1;
                }
                int b = windowPatterns[windowPatternIndexForOrdinal[winIdx]][offsetInWin++] & 0xFF;
                if (offsetInWin >= windowBytes) {
                    winIdx++;
                    offsetInWin = 0;
                }
                return b;
            }

            @Override
            public int read(byte[] dst, int off, int len) {
                if (winIdx >= windowCount) {
                    return -1;
                }
                int copied = 0;
                while (copied < len && winIdx < windowCount) {
                    byte[] src = windowPatterns[windowPatternIndexForOrdinal[winIdx]];
                    int take = Math.min(len - copied, windowBytes - offsetInWin);
                    System.arraycopy(src, offsetInWin, dst, off + copied, take);
                    copied += take;
                    offsetInWin += take;
                    if (offsetInWin >= windowBytes) {
                        winIdx++;
                        offsetInWin = 0;
                    }
                }
                return copied;
            }
        };
        HttpResponse<String> putResp = client.send(
            HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + s3Port + "/lake-parquet/events.parquet"))
                .header("x-amz-storage-class", storageClass)
                .header("Content-Type", "application/parquet")
                .header("x-amz-tagging", "dataset=iceberg&tier=pqc")
                .PUT(HttpRequest.BodyPublishers.ofInputStream(() -> payloadStream))
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(200, putResp.statusCode(), "PUT 256 MiB PARANOID_MODE failed: " + putResp.body());

        // Also verify secondary search over HTTP GET /lake-parquet?search&tag-key=dataset&tag-value=iceberg
        HttpResponse<String> searchResp = client.send(
            HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + s3Port
                        + "/lake-parquet?search&tag-key=dataset&tag-value=iceberg&content-type=application/parquet"))
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(200, searchResp.statusCode());
        assertTrue(searchResp.body().contains("\"events.parquet\""), searchResp.body());
        assertTrue(searchResp.body().contains("\"SECONDARY_TAG_EXACT\""), searchResp.body());
    }

    @When("an S3 client requests a {int}-byte Parquet footer suffix Range {string} and a {int}-byte cross-window interior Range {string}")
    public void requestProportionalParquetRanges(
            int footerLen, String suffixRangeHeader, int interiorLen, String interiorRangeHeader)
            throws Exception {
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        int windowBytes = 1024 * 1024;

        // 1. Footer suffix range bytes=-65536 (resides solely in window 255)
        CountingChunkStoreTestConfig.PHYSICAL_BYTES_READ.set(0L);
        HttpResponse<byte[]> footerResp = client.send(
            HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + s3Port + "/lake-parquet/events.parquet"))
                .header("Range", suffixRangeHeader)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(206, footerResp.statusCode());
        this.footerDiskBytesRead = CountingChunkStoreTestConfig.PHYSICAL_BYTES_READ.get();
        this.actualFooterRangeBytes = footerResp.body();
        this.expectedFooterRangeBytes = Arrays.copyOfRange(
            windowPatterns[windowPatternIndexForOrdinal[255]],
            windowBytes - footerLen,
            windowBytes);

        // 2. Interior cross-window range bytes=134184960-134250495 (last 32 KiB of window 127 + first 32 KiB of window 128)
        CountingChunkStoreTestConfig.PHYSICAL_BYTES_READ.set(0L);
        HttpResponse<byte[]> interiorResp = client.send(
            HttpRequest.newBuilder(
                    URI.create("http://127.0.0.1:" + s3Port + "/lake-parquet/events.parquet"))
                .header("Range", interiorRangeHeader)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(206, interiorResp.statusCode());
        this.crossWindowDiskBytesRead = CountingChunkStoreTestConfig.PHYSICAL_BYTES_READ.get();
        this.actualCrossWindowRangeBytes = interiorResp.body();
        this.expectedCrossWindowRangeBytes = new byte[interiorLen];
        int half = interiorLen / 2;
        System.arraycopy(
            windowPatterns[windowPatternIndexForOrdinal[127]], windowBytes - half,
            expectedCrossWindowRangeBytes, 0, half);
        System.arraycopy(
            windowPatterns[windowPatternIndexForOrdinal[128]], 0,
            expectedCrossWindowRangeBytes, half, half);
    }

    @Then("both HTTP 206 Partial Content responses match the exact plaintext slices bit-for-bit")
    public void verifyRangePlaintextEquality() {
        assertArrayEquals(expectedFooterRangeBytes, actualFooterRangeBytes);
        assertEquals('P', actualFooterRangeBytes[actualFooterRangeBytes.length - 4]);
        assertEquals('A', actualFooterRangeBytes[actualFooterRangeBytes.length - 3]);
        assertEquals('R', actualFooterRangeBytes[actualFooterRangeBytes.length - 2]);
        assertEquals('1', actualFooterRangeBytes[actualFooterRangeBytes.length - 1]);
        assertArrayEquals(expectedCrossWindowRangeBytes, actualCrossWindowRangeBytes);
    }

    @Then("the physical bytes read from disk for each 64 KiB Range GET are at most {int} MiB out of the {int} MiB logical object")
    public void verifyProportionalDiskRead(int maxReadMiB, int logicalObjectMiB) {
        assertEquals(256L * 1024L * 1024L, totalParanoidLogicalBytes);
        assertEquals(256, logicalObjectMiB);
        long ceilingBytes = (long) maxReadMiB * 1024L * 1024L;
        assertTrue(footerDiskBytesRead > 0L && footerDiskBytesRead <= ceilingBytes,
            "Footer Range GET read too many disk bytes: " + footerDiskBytesRead + " > " + ceilingBytes);
        assertTrue(crossWindowDiskBytesRead > 0L && crossWindowDiskBytesRead <= ceilingBytes,
            "Cross-window Range GET read too many disk bytes: " + crossWindowDiskBytesRead + " > " + ceilingBytes);
    }

    // ── Scenario 3: Live 3 -> 4 -> 3 Cluster Expansion/Shrink & Heterogeneous Weights via /admin/cluster/membership ──

    @Given("a live 3-voter Ratis and mTLS gRPC cluster {string} with weight {int} and a running 4th mTLS node {string} with weight {int}")
    public void startLiveClusterWithFourthMtlsNode(
            String initialNames, int baseWeight, String fourthName, int fourthWeight) throws Exception {
        assertEquals("A,B,C", initialNames);
        assertEquals(100, baseWeight);
        assertEquals("D", fourthName);
        assertEquals(400, fourthWeight);

        this.tempDir = Files.createTempDirectory("wave2-cluster-dyn-");
        this.clusterFixture = Wave3ClusterTestSupport.createThreeNodeFixture(tempDir);

        // Issue mTLS certificate for Node D signed by the same cluster CA and start D's gRPC replica server!
        Wave3ClusterTestSupport.CertMaterial certD = Wave3ClusterTestSupport.issueCertificate(
            tempDir.resolve("pki"), "D", Wave3ClusterTestSupport.NODE_D);
        Set<Integer> usedPorts = new HashSet<>();
        clusterFixture.nodes().values().forEach(n -> {
            usedPorts.add(n.controlPort());
            usedPorts.add(n.dataPort());
        });
        this.nodeDControlPort = Wave3ClusterTestSupport.allocateSinglePort(usedPorts);
        this.nodeDDataPort = Wave3ClusterTestSupport.allocateSinglePort(usedPorts);
        Path nodeDRoot = Files.createDirectories(tempDir.resolve("nodes/D"));
        this.nodeDArtifacts = new FileLocalArtifactStore(
            Files.createDirectories(nodeDRoot.resolve("objects")),
            Files.createDirectories(nodeDRoot.resolve("tmp")),
            Wave3ClusterTestSupport.NODE_D);
        ReplicaTlsConfig tlsD = new ReplicaTlsConfig(
            certD.certificate(),
            certD.privateKey(),
            certD.caCertificate(),
            Wave3ClusterTestSupport.NODE_D,
            Set.of(
                Wave3ClusterTestSupport.NODE_A,
                Wave3ClusterTestSupport.NODE_B,
                Wave3ClusterTestSupport.NODE_C));
        this.nodeDDataServer = new GrpcReplicaServer(
            new InetSocketAddress("127.0.0.1", nodeDDataPort),
            tlsD,
            nodeDArtifacts,
            new ReplicaTransferMetrics(),
            Duration.ZERO).start();

        this.nodeA = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("A"));
        this.nodeB = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("B"));
        this.nodeC = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("C"));

        AdminClusterMembershipProvider provider =
            new ClusterAdminMembershipProviderConfig().adminClusterMembershipProvider(nodeA);
        AdminRouter router = new AdminRouter(
            emptyProvider(), emptyProvider(), emptyProvider(), emptyProvider(),
            emptyProvider(), emptyProvider(), emptyProvider(), emptyProvider(),
            emptyProvider(), emptyProvider(), singleProvider(provider));
        this.adminWebClient = WebTestClient.bindToRouterFunction(router.adminRoutes()).build();

        adminWebClient.get().uri("/admin/cluster/membership")
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.topologyEpoch").isEqualTo("topology-1")
            .jsonPath("$.totalVoters").isEqualTo(3)
            .jsonPath("$.activePlacementVoters").isEqualTo(3);
    }

    @When("the administrator joins voter {string} with capacityWeight {int} via POST {string}, writes live replicated objects, decommissions {string}, drains obligations, and removes {string}")
    public void executeLiveJoinWeightedWritesDecommissionDrainAndRemove(
            String joinName, int joinWeight, String endpoint, String decomName, String removeName) throws Exception {
        assertEquals("D", joinName);
        assertEquals("D", decomName);
        assertEquals("D", removeName);

        // 1. JOIN_VOTER D with capacityWeight=400 (4 TB vs 1 TB) via POST /admin/cluster/membership
        adminWebClient.post().uri(endpoint)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.ofEntries(
                Map.entry("commandId", "admin-join-d"),
                Map.entry("action", "JOIN_VOTER"),
                Map.entry("expectedTopologyEpoch", "topology-1"),
                Map.entry("nextTopologyEpoch", "topology-2"),
                Map.entry("name", "D"),
                Map.entry("nodeId", Wave3ClusterTestSupport.NODE_D.toString()),
                Map.entry("controlHost", "127.0.0.1"),
                Map.entry("controlPort", nodeDControlPort),
                Map.entry("dataHost", "127.0.0.1"),
                Map.entry("dataPort", nodeDDataPort),
                Map.entry("failureDomain", "zone-d"),
                Map.entry("capacityWeight", joinWeight)))
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.topologyEpoch").isEqualTo("topology-2")
            .jsonPath("$.totalVoters").isEqualTo(4)
            .jsonPath("$.activePlacementVoters").isEqualTo(4);

        // Sync dynamic peers on B and C as well (just as their maintenance tick does)
        MembershipSnapshot afterJoin = nodeA.controlPlane().membership().block(TIMEOUT);
        assertNotNull(afterJoin);
        nodeB.syncDynamicPeers(afterJoin);
        nodeC.syncDynamicPeers(afterJoin);

        // Verify capacityWeight ratio across both whole-object HRW and EC placement on 300 keys
        DistributedPlacementPlanner hrw = new DistributedPlacementPlanner();
        List<DistributedNode> distNodes = afterJoin.activePlacementVoters().stream()
            .map(m -> DistributedNode.weighted(
                m.identity().toString(), m.failureDomain(), "ds-" + m.name(),
                m.dataHost() + ":" + m.dataPort(), DistributedNodeHealth.HEALTHY, m.capacityWeight()))
            .toList();
        DistributedTopology topo = DistributedTopology.of(afterJoin.topologyEpoch(), distNodes);
        int hitsD = 0;
        int hitsA = 0;
        for (int i = 0; i < 400; i++) {
            // Check 1-replica primary winner distribution: weight 400 vs 100+100+100 -> ~400/700 (~57%) vs ~100/700 (~14%)!
            var decision = hrw.planWeighted("weighted-bkt", "obj-" + i, 1, topo);
            String primary = decision.selectedNodeIds().get(0);
            if (primary.equals(Wave3ClusterTestSupport.NODE_D.toString())) {
                hitsD++;
            } else if (primary.equals(Wave3ClusterTestSupport.NODE_A.toString())) {
                hitsA++;
            }
        }
        this.observedWeightRatio = (double) hitsD / Math.max(1, hitsA);

        // Also verify WeightedDynamicEcPlacement across 4 active domains with weight 400 on D (EC 4+2 -> D gets 2 shards, capped at parity=2!)
        WeightedDynamicEcPlacement ecPlanner = new WeightedDynamicEcPlacement();
        List<PreparedEcShard> shards = new ArrayList<>();
        long stripeLen = 4L * 1024L * 1024L;
        for (int s = 0; s < 6; s++) {
            boolean isParity = s >= 4;
            long logicalDataLen = isParity ? 0L : 1024L * 1024L;
            com.example.magrathea.storageengine.cluster.application.PreparedArtifact prepArt =
                new com.example.magrathea.storageengine.cluster.application.PreparedArtifact(
                    "op-ec-test", "art-shard-" + s, Wave3ClusterTestSupport.NODE_A, 1024L * 1024L, "a".repeat(64));
            shards.add(new PreparedEcShard(prepArt, 0L, s, 4, 2, isParity, stripeLen, logicalDataLen));
        }
        List<EcShardReference> ecPlaced = ecPlanner.plan(afterJoin, shards);
        long shardsOnD = ecPlaced.stream().filter(s -> s.location().equals(Wave3ClusterTestSupport.NODE_D)).count();
        assertEquals(2L, shardsOnD, "400-weight voter D must receive maximum survivable 2 shards in EC 4+2");

        // 2. Write live S3 objects during 4-node operation (staging replicas onto live mTLS Node D without downtime!)
        ClusterReactiveBucketRepository bucketRepoA = new ClusterReactiveBucketRepository(nodeA.controlPlane());
        ClusterReactiveS3ObjectRepository objRepoA = new ClusterReactiveS3ObjectRepository(
            nodeA.controlPlane(), nodeA.artifacts(), nodeA.coordinator(), nodeA.ecObjectReader());
        ClusterReactiveS3ObjectRepository objRepoB = new ClusterReactiveS3ObjectRepository(
            nodeB.controlPlane(), nodeB.artifacts(), nodeB.coordinator(), nodeB.ecObjectReader());

        bucketRepoA.save(Bucket.create(
            Bucket.Id.of("dyn-scale-bkt"),
            "dyn-scale-bkt",
            Region.EU_WEST_1,
            com.example.magrathea.objectstore.domain.valueobject.StorageClass.STANDARD)).block(TIMEOUT);
        List<ObjectKey> writtenKeys = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            ObjectKey k = ObjectKey.of("dyn-scale-bkt", "live/item-" + i + ".txt");
            writtenKeys.add(k);
            byte[] payload = ("live-4node-payload-" + i).getBytes(StandardCharsets.UTF_8);
            S3Object pending = ActiveS3Object.createPending(k, "STANDARD", Map.of(), null);
            objRepoA.saveWithContent(pending, Flux.just(BUFFERS.wrap(payload)), "STANDARD").block(TIMEOUT);
        }

        // 3. UPDATE_VOTER_WEIGHT on Node C to 150 via Admin API (triggers SNAPSHOT_VERSION_12 persistence!)
        adminWebClient.post().uri(endpoint)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of(
                "commandId", "admin-weight-c",
                "action", "UPDATE_VOTER_WEIGHT",
                "expectedTopologyEpoch", "topology-2",
                "nextTopologyEpoch", "topology-3",
                "targetNodeId", Wave3ClusterTestSupport.NODE_C.toString(),
                "capacityWeight", 150))
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.topologyEpoch").isEqualTo("topology-3");

        // 4. DECOMMISSION_VOTER D via POST /admin/cluster/membership
        adminWebClient.post().uri(endpoint)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of(
                "commandId", "admin-decom-d",
                "action", "DECOMMISSION_VOTER",
                "expectedTopologyEpoch", "topology-3",
                "nextTopologyEpoch", "topology-4",
                "targetNodeId", Wave3ClusterTestSupport.NODE_D.toString()))
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.topologyEpoch").isEqualTo("topology-4")
            .jsonPath("$.totalVoters").isEqualTo(4)
            .jsonPath("$.activePlacementVoters").isEqualTo(3);

        // Drain any replica obligations off D onto A/B/C by running TRIGGER_REBALANCE + repair dispatch on A, B, C
        for (int round = 0; round < 3; round++) {
            adminWebClient.post().uri(endpoint)
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(Map.of("action", "TRIGGER_REBALANCE"))
                .exchange()
                .expectStatus().isOk();
            nodeA.repairDispatchTask().runCycle().block(TIMEOUT);
            nodeB.repairDispatchTask().runCycle().block(TIMEOUT);
            nodeC.repairDispatchTask().runCycle().block(TIMEOUT);
        }

        // Verify decommissioningDrainObligations == 0 before REMOVE_VOTER
        adminWebClient.get().uri(endpoint)
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.decommissioningDrainObligations").isEqualTo(0);

        // 5. REMOVE_VOTER D (4 -> 3 shrink completed!)
        adminWebClient.post().uri(endpoint)
            .contentType(MediaType.APPLICATION_JSON)
            .bodyValue(Map.of(
                "commandId", "admin-remove-d",
                "action", "REMOVE_VOTER",
                "expectedTopologyEpoch", "topology-4",
                "nextTopologyEpoch", "topology-5",
                "targetNodeId", Wave3ClusterTestSupport.NODE_D.toString()))
            .exchange()
            .expectStatus().isOk()
            .expectBody()
            .jsonPath("$.topologyEpoch").isEqualTo("topology-5")
            .jsonPath("$.totalVoters").isEqualTo(3)
            .jsonPath("$.activePlacementVoters").isEqualTo(3);

        // Shut down Node D completely and verify all 6 objects remain 100% readable from A/B/C!
        nodeDDataServer.close();
        nodeDDataServer = null;
        for (int i = 0; i < writtenKeys.size(); i++) {
            byte[] actual = org.springframework.core.io.buffer.DataBufferUtils
                .join(objRepoB.getContent(writtenKeys.get(i)))
                .map(buf -> {
                    byte[] b = new byte[buf.readableByteCount()];
                    buf.read(b);
                    org.springframework.core.io.buffer.DataBufferUtils.release(buf);
                    return b;
                })
                .block(TIMEOUT);
            assertArrayEquals(
                ("live-4node-payload-" + i).getBytes(StandardCharsets.UTF_8),
                actual);
        }

        // Force SNAPSHOT_VERSION_12 on A, B, C, restart cluster, and verify topology-5 + weight 150 on C + all objects!
        assertTrue(nodeA.snapshotLocalVoter() >= 0);
        assertTrue(nodeB.snapshotLocalVoter() >= 0);
        assertTrue(nodeC.snapshotLocalVoter() >= 0);

        nodeC.close();
        nodeB.close();
        nodeA.close();
        nodeA = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("A"));
        nodeB = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("B"));
        nodeC = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("C"));

        MembershipSnapshot recovered = nodeB.controlPlane().membership().block(TIMEOUT);
        assertNotNull(recovered);
        assertEquals("topology-5", recovered.topologyEpoch());
        assertEquals(3, recovered.voters().size());
        assertEquals(150, recovered.member(Wave3ClusterTestSupport.NODE_C).capacityWeight());
        this.liveReadsAndRestartVerified = true;
    }

    @Then("weighted placement assigns the 400-weight capacity tier at least 2.4x more placements than a 100-weight tier while keeping live objects 100% readable across the 3 -> 4 -> 3 transitions and SNAPSHOT_VERSION_12 restart")
    public void verifyWeightedRatioAndZeroDowntimeLifecycle() {
        assertTrue(observedWeightRatio >= 2.4d,
            "Expected 400-weight vs 100-weight HRW ratio >= 2.4x, got " + observedWeightRatio);
        assertTrue(liveReadsAndRestartVerified);
    }

    private static <T> ObjectProvider<T> emptyProvider() {
        return new ObjectProvider<>() {
            @Override public T getObject(Object... args) { return null; }
            @Override public T getIfAvailable() { return null; }
            @Override public T getIfUnique() { return null; }
            @Override public T getObject() { return null; }
            @Override public Stream<T> stream() { return Stream.empty(); }
            @Override public Stream<T> orderedStream() { return Stream.empty(); }
        };
    }

    private static <T> ObjectProvider<T> singleProvider(T instance) {
        return new ObjectProvider<>() {
            @Override public T getObject(Object... args) { return instance; }
            @Override public T getIfAvailable() { return instance; }
            @Override public T getIfUnique() { return instance; }
            @Override public T getObject() { return instance; }
            @Override public Stream<T> stream() { return Stream.of(instance); }
            @Override public Stream<T> orderedStream() { return Stream.of(instance); }
        };
    }
}
