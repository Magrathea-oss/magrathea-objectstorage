package com.example.magrathea.bootstrap.ka3;

import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.bootstrap.TableStoreBootstrapConfig;
import com.example.magrathea.bootstrap.wave3.Wave3ClusterTestSupport;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.ClusterReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.ClusterReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.storageengine.application.port.ChunkStorePort;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemChunkStorePort;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import com.example.magrathea.tablestore.application.service.ReactiveIcebergCatalogService;
import com.example.magrathea.tablestore.application.service.ReactiveTableBucketService;
import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableRequirement;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.domain.TableSchema.TableField;
import com.example.magrathea.tablestore.domain.TableSnapshot;
import com.example.magrathea.tablestore.domain.TableUpdate;
import com.example.magrathea.tablestore.infrastructure.catalog.ClusterObjectBackedTableCatalogStoreAdapter;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ColumnChunkDescriptor;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ColumnSpec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ParquetFooterMetadata;
import com.example.magrathea.tablestore.infrastructure.warehouse.ObjectStoreTableWarehouseStorageAdapter;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PhaseKa3DataLakeSteps {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private Path tempDir;
    private Path storageRoot;
    private Path policyDir;
    private ConfigurableApplicationContext appContext;
    private int port;
    private HttpClient http;

    // Scenario 1 state
    private String bearerToken;
    private String vendedWarehouseS3Endpoint;
    private String ordersTableUuid;
    private String staleVersionToken;
    private String parquetFile1Key;
    private int parquetFile1Len;
    private String parquetFile2Key;
    private int parquetFile2Len;
    private int staleIcebergRestStatus;
    private int staleS3TablesStatus;

    // Scenario 2 state
    private String agedOrphanKey;
    private String freshFencedKey;

    // Scenario 3 state
    private Wave3ClusterTestSupport.ClusterFixture clusterFixture;
    private ClusterNodeRuntime nodeA;
    private ClusterNodeRuntime nodeB;
    private ClusterNodeRuntime nodeC;
    private ReactiveTableBucketService bucketSvcA;
    private ReactiveIcebergCatalogService catalogSvcA;
    private ReactiveIcebergCatalogService catalogSvcB;

    @Configuration(proxyBeanMethods = false)
    @org.springframework.context.annotation.Profile("ka3-counting-chunkstore")
    public static class Ka3CountingChunkStoreConfig {
        static final AtomicLong BYTES_READ = new AtomicLong();

        @Bean
        @Primary
        ChunkStorePort ka3CountingChunkStorePort(FileSystemStorageCluster cluster) {
            return new FileSystemChunkStorePort(cluster) {
                @Override
                public Mono<byte[]> read(ChunkId chunkId) {
                    return super.read(chunkId).doOnNext(b -> BYTES_READ.addAndGet(b.length));
                }

                @Override
                public Mono<byte[]> read(StorageArtifactReferenceDescriptor artifact) {
                    return super.read(artifact).doOnNext(b -> BYTES_READ.addAndGet(b.length));
                }

                @Override
                public Mono<Flux<byte[]>> prepareReadStream(StorageArtifactReferenceDescriptor artifact) {
                    return super.prepareReadStream(artifact)
                        .map(f -> f.doOnNext(b -> BYTES_READ.addAndGet(b.length)));
                }

                @Override
                public Mono<Flux<DataBuffer>> prepareReadBufferStream(
                        StorageArtifactReferenceDescriptor artifact,
                        DataBufferFactory bufferFactory) {
                    return super.prepareReadBufferStream(artifact, bufferFactory)
                        .map(f -> f.doOnNext(buf -> BYTES_READ.addAndGet(buf.readableByteCount())));
                }
            };
        }
    }

    @After
    public void tearDown() throws Exception {
        if (appContext != null) {
            appContext.close();
            appContext = null;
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
            try (var walk = Files.walk(tempDir)) {
                walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {}
                });
            }
        }
    }

    // ── Scenario 1: Iceberg REST v1 + AWS s3tables + CAS + Parquet Pushdown + Time-Travel + Restart ──

    @Given("a live Magrathea server booted with storage-engine and s3tables-reactive-api-adapter")
    public void bootServerWithS3Tables() throws Exception {
        this.tempDir = Files.createTempDirectory("ka3-lakehouse-");
        this.storageRoot = Files.createDirectories(tempDir.resolve("storage"));
        this.policyDir = Files.createDirectories(tempDir.resolve("policies"));
        Files.writeString(policyDir.resolve("standard.yaml"), """
            policyId: "standard"
            version: "1"
            storageClassId: "STANDARD"
            replication:
              factor: 1
            """);
        this.http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startSingleNodeContext();
    }

    private void startSingleNodeContext() {
        this.appContext = new SpringApplicationBuilder(
                MagratheaApplication.class, Ka3CountingChunkStoreConfig.class)
            .profiles("storage-engine", "developer", "ka3-counting-chunkstore")
            .run(
                "--server.port=0",
                "--admin.api.enabled=false",
                "--webdav.api.enabled=false",
                "--samba.vfs.enabled=false",
                "--timemachine.api.enabled=false",
                "--s3tables.api.enabled=true",
                "--s3.security.enabled=false",
                "--storage.engine.filesystem.root=" + storageRoot,
                "--storage.engine.policies.dir=" + policyDir);
        this.port = Integer.parseInt(
            appContext.getEnvironment().getProperty("local.server.port", "8080"));
    }

    @When("an Iceberg REST client provisions warehouse {string}, namespace {string}, and partitioned v2 table {string} with vended S3 credentials")
    public void provisionIcebergWarehouseNamespaceAndTable(
            String warehouse, String namespace, String tableName) throws Exception {
        // 1. Create Table Bucket via AWS s3tables PUT /tables
        HttpResponse<String> createBucket = sendJson("PUT", "/tables", Map.of("name", warehouse), Map.of());
        assertEquals(200, createBucket.statusCode(), createBucket.body());

        // 2. OAuth2 token exchange via POST /iceberg/v1/oauth/tokens
        HttpResponse<String> tokenResp = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/iceberg/v1/oauth/tokens"))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(
                    "grant_type=client_credentials&client_id=duckdb-user&client_secret=duckdb-secret"))
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(200, tokenResp.statusCode(), tokenResp.body());
        this.bearerToken = MAPPER.readTree(tokenResp.body()).path("access_token").asText();
        assertTrue(bearerToken.startsWith("mgt_ice_"));

        // 3. GET /iceberg/v1/config?warehouse=analytics-lake
        HttpResponse<String> cfgResp = sendJson(
            "GET", "/iceberg/v1/config?warehouse=" + warehouse, null, authHeaders());
        assertEquals(200, cfgResp.statusCode(), cfgResp.body());
        JsonNode cfgJson = MAPPER.readTree(cfgResp.body());
        assertEquals(warehouse, cfgJson.path("overrides").path("prefix").asText());

        // 4. POST /iceberg/v1/{warehouse}/namespaces
        HttpResponse<String> nsResp = sendJson(
            "POST",
            "/iceberg/v1/" + warehouse + "/namespaces",
            Map.of("namespace", List.of(namespace), "properties", Map.of("owner", "analytics-team")),
            authHeaders());
        assertEquals(200, nsResp.statusCode(), nsResp.body());

        // 5. POST /iceberg/v1/{warehouse}/namespaces/{ns}/tables with X-Iceberg-Access-Delegation: vended-credentials
        Map<String, String> headers = new LinkedHashMap<>(authHeaders());
        headers.put("X-Iceberg-Access-Delegation", "vended-credentials");
        Map<String, Object> createTableReq = Map.of(
            "name", tableName,
            "schema", Map.of(
                "type", "struct",
                "schema-id", 0,
                "fields", List.of(
                    Map.of("id", 1, "name", "order_id", "required", true, "type", "long"),
                    Map.of("id", 2, "name", "region", "required", true, "type", "string"),
                    Map.of("id", 3, "name", "amount_cents", "required", true, "type", "long"),
                    Map.of("id", 4, "name", "audit_blob", "required", true, "type", "string"))),
            "partition-spec", Map.of(
                "spec-id", 0,
                "fields", List.of(
                    Map.of("source-id", 2, "field-id", 1000, "name", "region", "transform", "identity"))),
            "properties", Map.of("write.format.default", "parquet"));
        HttpResponse<String> tblResp = sendJson(
            "POST",
            "/iceberg/v1/" + warehouse + "/namespaces/" + namespace + "/tables",
            createTableReq,
            headers);
        assertEquals(200, tblResp.statusCode(), tblResp.body());
        JsonNode tblJson = MAPPER.readTree(tblResp.body());
        assertEquals(2, tblJson.path("metadata").path("format-version").asInt());
        this.ordersTableUuid = tblJson.path("metadata").path("table-uuid").asText();
        this.vendedWarehouseS3Endpoint = tblJson.path("config").path("s3.endpoint").asText();
        assertEquals("duckdb-user", tblJson.path("config").path("s3.access-key-id").asText());
        assertTrue(vendedWarehouseS3Endpoint.startsWith("http://"));

        // Capture initial AWS s3tables versionToken before snapshot commits
        HttpResponse<String> metaLocResp = sendJson(
            "GET",
            "/tables/" + warehouse + "/namespaces/" + namespace + "/tables/" + tableName + "/metadata-location",
            null,
            authHeaders());
        assertEquals(200, metaLocResp.statusCode());
        this.staleVersionToken = MAPPER.readTree(metaLocResp.body()).path("versionToken").asText();
    }

    @When("two Parquet row-group files are committed across snapshots {long} and {long} via {string} while competing stale writers attempt conflicting CAS commits")
    public void commitTwoParquetSnapshotsAndTestCasConflicts(
            long snap1, long snap2, String commitEndpoint) throws Exception {
        List<ColumnSpec> cols = List.of(
            ColumnSpec.int64(1, "order_id"),
            ColumnSpec.utf8(2, "region"),
            ColumnSpec.int64(3, "amount_cents"),
            ColumnSpec.utf8(4, "audit_blob"));

        // Row-group File 1: order_id 10 and 20 (< 150) + large 16 KiB unprojected audit_blob per row!
        byte[] pq1 = PureJavaParquetColumnarCodec.writeParquetFile(cols, List.of(
            Map.of("order_id", 10L, "region", "eu-south-1", "amount_cents", 1500L, "audit_blob", "A".repeat(16_384)),
            Map.of("order_id", 20L, "region", "eu-west-1", "amount_cents", 2500L, "audit_blob", "B".repeat(16_384))));
        this.parquetFile1Key = "sales/orders/data/part-00001.parquet";
        this.parquetFile1Len = pq1.length;
        putS3WarehouseObject("tbl-analytics-lake", parquetFile1Key, "application/parquet", pq1);

        String manifest1Key = "sales/orders/metadata/snap-" + snap1 + ".manifest-list.json";
        String manifest1Uri = "s3://tbl-analytics-lake/" + manifest1Key;
        putS3WarehouseObject(
            "tbl-analytics-lake",
            manifest1Key,
            "application/json",
            MAPPER.writeValueAsBytes(Map.of(
                "snapshot_id", snap1,
                "data_files", List.of(
                    Map.of("file_path", "s3://tbl-analytics-lake/" + parquetFile1Key, "record_count", 2)))));

        // Commit Snapshot 1001 via POST /iceberg/v1/analytics-lake/transactions/commit
        Map<String, Object> tx1 = Map.of(
            "table-changes", List.of(Map.of(
                "identifier", Map.of("namespace", List.of("sales"), "name", "orders"),
                "requirements", List.of(
                    Map.of("type", "assert-table-uuid", "uuid", ordersTableUuid),
                    Map.of("type", "assert-ref-snapshot-id", "ref", "main", "snapshot-id", nullValue()),
                    Map.of("type", "assert-current-schema-id", "current-schema-id", 0),
                    Map.of("type", "assert-last-assigned-field-id", "last-assigned-field-id", 4)),
                "updates", List.of(
                    Map.of("action", "add-snapshot", "snapshot", Map.of(
                        "snapshot-id", snap1,
                        "sequence-number", 1,
                        "timestamp-ms", 1_700_100_000_000L,
                        "manifest-list", manifest1Uri,
                        "summary", Map.of("operation", "append", "added-records", "2"),
                        "schema-id", 0)),
                    Map.of("action", "set-snapshot-ref", "ref-name", "main", "type", "branch", "snapshot-id", snap1)))));
        // Build tx1 cleanly with explicit null snapshot-id in assert-ref-snapshot-id
        String tx1Json = """
            {
              "table-changes": [{
                "identifier": {"namespace": ["sales"], "name": "orders"},
                "requirements": [
                  {"type": "assert-table-uuid", "uuid": "%s"},
                  {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": null},
                  {"type": "assert-current-schema-id", "current-schema-id": 0},
                  {"type": "assert-last-assigned-field-id", "last-assigned-field-id": 4}
                ],
                "updates": [
                  {"action": "add-snapshot", "snapshot": {
                    "snapshot-id": %d,
                    "sequence-number": 1,
                    "timestamp-ms": 1700100000000,
                    "manifest-list": "%s",
                    "summary": {"operation": "append", "added-records": "2"},
                    "schema-id": 0
                  }},
                  {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": %d}
                ]
              }]
            }
            """.formatted(ordersTableUuid, snap1, manifest1Uri, snap1);
        HttpResponse<String> tx1Resp = sendRawJson("POST", commitEndpoint, tx1Json, authHeaders());
        assertEquals(204, tx1Resp.statusCode(), tx1Resp.body());

        // Row-group File 2: order_id 200 and 210 (>= 150) + large 16 KiB unprojected audit_blob per row!
        byte[] pq2 = PureJavaParquetColumnarCodec.writeParquetFile(cols, List.of(
            Map.of("order_id", 200L, "region", "ap-Tokyo", "amount_cents", 9900L, "audit_blob", "C".repeat(16_384)),
            Map.of("order_id", 210L, "region", "us-NYC", "amount_cents", 8800L, "audit_blob", "D".repeat(16_384))));
        this.parquetFile2Key = "sales/orders/data/part-00002.parquet";
        this.parquetFile2Len = pq2.length;
        putS3WarehouseObject("tbl-analytics-lake", parquetFile2Key, "application/parquet", pq2);

        String manifest2Key = "sales/orders/metadata/snap-" + snap2 + ".manifest-list.json";
        String manifest2Uri = "s3://tbl-analytics-lake/" + manifest2Key;
        putS3WarehouseObject(
            "tbl-analytics-lake",
            manifest2Key,
            "application/json",
            MAPPER.writeValueAsBytes(Map.of(
                "snapshot_id", snap2,
                "data_files", List.of(
                    Map.of("file_path", "s3://tbl-analytics-lake/" + parquetFile1Key, "record_count", 2),
                    Map.of("file_path", "s3://tbl-analytics-lake/" + parquetFile2Key, "record_count", 2)))));

        // Commit Snapshot 1002 asserting main == 1001
        Map<String, Object> tx2 = Map.of(
            "table-changes", List.of(Map.of(
                "identifier", Map.of("namespace", List.of("sales"), "name", "orders"),
                "requirements", List.of(
                    Map.of("type", "assert-table-uuid", "uuid", ordersTableUuid),
                    Map.of("type", "assert-ref-snapshot-id", "ref", "main", "snapshot-id", snap1)),
                "updates", List.of(
                    Map.of("action", "add-snapshot", "snapshot", Map.of(
                        "snapshot-id", snap2,
                        "parent-snapshot-id", snap1,
                        "sequence-number", 2,
                        "timestamp-ms", 1_700_100_060_000L,
                        "manifest-list", manifest2Uri,
                        "summary", Map.of("operation", "append", "added-records", "2"),
                        "schema-id", 0)),
                    Map.of("action", "set-snapshot-ref", "ref-name", "main", "type", "branch", "snapshot-id", snap2)))));
        HttpResponse<String> tx2Resp = sendJson("POST", commitEndpoint, tx2, authHeaders());
        assertEquals(204, tx2Resp.statusCode(), tx2Resp.body());

        // Competing stale writer #1 (Iceberg REST) still asserting main == 1001 -> must fail closed with 409!
        HttpResponse<String> staleRestResp = sendJson("POST", commitEndpoint, tx2, authHeaders());
        this.staleIcebergRestStatus = staleRestResp.statusCode();

        // Competing stale writer #2 (AWS s3tables UpdateTableMetadataLocation) with initial staleVersionToken -> 409!
        HttpResponse<String> staleS3TblResp = sendJson(
            "PUT",
            "/tables/analytics-lake/namespaces/sales/tables/orders/metadata-location",
            Map.of(
                "versionToken", staleVersionToken,
                "metadataLocation", "s3://tbl-analytics-lake/sales/orders/metadata/stale.metadata.json"),
            authHeaders());
        this.staleS3TablesStatus = staleS3TblResp.statusCode();
    }

    @Then("both stale Iceberg REST {string} and stale AWS s3tables {string} commits fail closed with HTTP 409 Conflict")
    public void verifyCasConflictStatuses(String restReqName, String s3TablesTokenName) {
        assertEquals(409, staleIcebergRestStatus);
        assertEquals(409, staleS3TablesStatus);
    }

    @Then("a Parquet query for {string} where {string} skips row-group 1 via footer statistics and reads under {int} bytes via column-projected Range GET")
    public void verifyParquetPredicateAndProjectionPushdownOverRangeGet(
            String projectedColsCsv, String predicateExpr, int maxAllowedRangeBytes) throws Exception {
        assertEquals("region,amount_cents", projectedColsCsv);
        assertEquals("order_id >= 150", predicateExpr);

        Ka3CountingChunkStoreConfig.BYTES_READ.set(0L);
        long httpRangeBytesTransferred = 0L;

        // 1. Read File 1 footer via suffix Range: bytes=-512 -> min=10, max=20 < 150 -> SKIP Row Group 1 completely!
        byte[] suffix1 = getS3RangeBytes("tbl-analytics-lake", parquetFile1Key, "bytes=-512");
        httpRangeBytesTransferred += suffix1.length;
        ParquetFooterMetadata footer1 = PureJavaParquetColumnarCodec.readFooterFromSuffixBytes(suffix1);
        assertTrue(footer1.findColumn("order_id").maxInt64() < 150L,
            "Row-group 1 max(order_id) must be < 150 so predicate pushdown skips all data pages");

        // 2. Read File 2 footer via suffix Range: bytes=-512 -> min=200, max=210 >= 150 -> Read ONLY region & amount_cents!
        byte[] suffix2 = getS3RangeBytes("tbl-analytics-lake", parquetFile2Key, "bytes=-512");
        httpRangeBytesTransferred += suffix2.length;
        ParquetFooterMetadata footer2 = PureJavaParquetColumnarCodec.readFooterFromSuffixBytes(suffix2);
        assertTrue(footer2.findColumn("order_id").maxInt64() >= 150L);

        ColumnChunkDescriptor regionChunk = footer2.findColumn("region");
        ColumnChunkDescriptor amountChunk = footer2.findColumn("amount_cents");
        assertNotNull(regionChunk);
        assertNotNull(amountChunk);

        byte[] regionBytes = getS3RangeBytes(
            "tbl-analytics-lake",
            parquetFile2Key,
            "bytes=" + regionChunk.dataPageOffset() + "-" + (regionChunk.dataPageOffset() + regionChunk.totalByteSize() - 1));
        byte[] amountBytes = getS3RangeBytes(
            "tbl-analytics-lake",
            parquetFile2Key,
            "bytes=" + amountChunk.dataPageOffset() + "-" + (amountChunk.dataPageOffset() + amountChunk.totalByteSize() - 1));
        httpRangeBytesTransferred += regionBytes.length + amountBytes.length;

        List<Object> regions = PureJavaParquetColumnarCodec.decodeColumnChunkBytes(regionChunk, regionBytes);
        List<Object> amounts = PureJavaParquetColumnarCodec.decodeColumnChunkBytes(amountChunk, amountBytes);
        assertEquals(List.of("ap-Tokyo", "us-NYC"), regions);
        assertEquals(List.of(9900L, 8800L), amounts);

        // Total Parquet dataset is > 65 KiB (4 * 16 KiB audit_blob), yet pushdown transferred < 4096 bytes!
        assertTrue(parquetFile1Len + parquetFile2Len > 65_536);
        assertTrue(httpRangeBytesTransferred < maxAllowedRangeBytes,
            "Expected HTTP Range pushdown < " + maxAllowedRangeBytes + " bytes, got " + httpRangeBytesTransferred);
    }

    @Then("snapshot time-travel on snapshot {long} returns only initial rows and all Iceberg metadata and Parquet snapshots survive a full server restart")
    public void verifyTimeTravelAndFullServerRestart(long snap1) throws Exception {
        // Time-travel to Snapshot 1001
        HttpResponse<String> ttResp = sendJson(
            "GET",
            "/tables/analytics-lake/namespaces/sales/tables/orders/preview?snapshotId="
                + snap1 + "&columns=order_id,region",
            null,
            authHeaders());
        assertEquals(200, ttResp.statusCode(), ttResp.body());
        JsonNode ttJson = MAPPER.readTree(ttResp.body());
        assertEquals(snap1, ttJson.path("resolvedSnapshotId").asLong());
        assertEquals(2, ttJson.path("rows").size());
        assertEquals(10L, ttJson.path("rows").get(0).path("order_id").asLong());

        // Restart the entire Spring Boot server on the same storageRoot!
        appContext.close();
        appContext = null;
        startSingleNodeContext();

        // Re-authenticate & verify Iceberg REST LoadTable + HEAD snapshot 1002 (4 rows total!)
        HttpResponse<String> loadAfterRestart = sendJson(
            "GET",
            "/iceberg/v1/analytics-lake/namespaces/sales/tables/orders",
            null,
            Map.of());
        assertEquals(200, loadAfterRestart.statusCode(), loadAfterRestart.body());
        JsonNode loadedMeta = MAPPER.readTree(loadAfterRestart.body()).path("metadata");
        assertEquals(ordersTableUuid, loadedMeta.path("table-uuid").asText());
        assertEquals(1002L, loadedMeta.path("current-snapshot-id").asLong());
        assertEquals(2, loadedMeta.path("snapshots").size());

        HttpResponse<String> headPreview = sendJson(
            "GET",
            "/tables/analytics-lake/namespaces/sales/tables/orders/preview?columns=order_id,region",
            null,
            Map.of());
        assertEquals(200, headPreview.statusCode());
        assertEquals(4, MAPPER.readTree(headPreview.body()).path("rows").size());
    }

    // ── Scenario 2: S3 Metadata Tables Bridge (journal & inventory) + Calendar Snapshot Expiration & Orphan Cleanup ──

    @Given("a live Magrathea server with general-purpose S3 bucket {string} bridging journal and inventory metadata into Table Bucket {string}")
    public void setupS3BucketWithMetadataTablesBridge(String s3Bucket, String targetTableBucket) throws Exception {
        bootServerWithS3Tables();

        // Create general-purpose S3 bucket "raw-events"
        HttpResponse<String> mkBkt = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/" + s3Bucket))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(200, mkBkt.statusCode());

        // Enable BucketMetadataTableConfiguration (journal + inventory) targeting Table Bucket "gov-lake"
        String metaTableXml = """
            <MetadataTableConfiguration>
              <MetadataTableRule>
                <Id>ops-bridge-rule</Id>
                <Status>ENABLED</Status>
                <MetadataTableName>ops_audit</MetadataTableName>
                <MetadataTableDatabase>arn:aws:s3tables:local:000000000000:bucket/%s</MetadataTableDatabase>
              </MetadataTableRule>
            </MetadataTableConfiguration>
            """.formatted(targetTableBucket);
        HttpResponse<String> cfgMetaTbl = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/" + s3Bucket + "?metadataTable"))
                .header("Content-Type", "application/xml")
                .POST(HttpRequest.BodyPublishers.ofString(metaTableXml))
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertTrue(cfgMetaTbl.statusCode() == 200 || cfgMetaTbl.statusCode() == 204,
            "metadataTable config status: " + cfgMetaTbl.statusCode() + " " + cfgMetaTbl.body());

        String metaCfgXml = """
            <MetadataConfiguration>
              <MetadataRule>
                <Id>jrn-rule</Id>
                <Status>ENABLED</Status>
                <MetadataResourceType>TABLE</MetadataResourceType>
                <MetadataResourceSubtype>JOURNAL</MetadataResourceSubtype>
              </MetadataRule>
              <MetadataRule>
                <Id>inv-rule</Id>
                <Status>ENABLED</Status>
                <MetadataResourceType>TABLE</MetadataResourceType>
                <MetadataResourceSubtype>INVENTORY</MetadataResourceSubtype>
              </MetadataRule>
            </MetadataConfiguration>
            """;
        HttpResponse<String> cfgMeta = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/" + s3Bucket + "?metadataConfiguration"))
                .header("Content-Type", "application/xml")
                .POST(HttpRequest.BodyPublishers.ofString(metaCfgXml))
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertTrue(cfgMeta.statusCode() == 200 || cfgMeta.statusCode() == 204,
            "metadataConfiguration status: " + cfgMeta.statusCode() + " " + cfgMeta.body());
    }

    @When("S3 clients upload two objects and delete one object in {string}")
    public void mutateS3BucketObjects(String s3Bucket) throws Exception {
        putS3WarehouseObject(s3Bucket, "2026/12/a.json", "application/json", "{\"id\":1}".getBytes(StandardCharsets.UTF_8));
        putS3WarehouseObject(s3Bucket, "2026/12/b.json", "application/json", "{\"id\":2}".getBytes(StandardCharsets.UTF_8));
        HttpResponse<String> delResp = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/" + s3Bucket + "/2026/12/a.json"))
                .DELETE()
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(204, delResp.statusCode());
    }

    @Then("the Iceberg REST catalog exposes queryable Parquet tables {string} and {string} under namespace {string} reflecting the exact mutations and live inventory")
    public void verifyMaterializedJournalAndInventoryIcebergTables(
            String journalTable, String inventoryTable, String ns) throws Exception {
        HttpResponse<String> listResp = sendJson(
            "GET", "/iceberg/v1/gov-lake/namespaces/" + ns + "/tables", null, Map.of());
        assertEquals(200, listResp.statusCode(), listResp.body());
        assertTrue(listResp.body().contains(journalTable), listResp.body());
        assertTrue(listResp.body().contains(inventoryTable), listResp.body());

        // Preview journal rows (2 PUTs + 1 DELETE = 3 journal events in Parquet!)
        HttpResponse<String> jrnPreview = sendJson(
            "GET",
            "/tables/gov-lake/namespaces/" + ns + "/tables/" + journalTable + "/preview?limit=20",
            null,
            Map.of());
        assertEquals(200, jrnPreview.statusCode(), jrnPreview.body());
        JsonNode jrnRows = MAPPER.readTree(jrnPreview.body()).path("rows");
        assertEquals(3, jrnRows.size(), jrnPreview.body());

        // Preview latest inventory snapshot (only "2026/12/b.json" remains live!)
        HttpResponse<String> invPreview = sendJson(
            "GET",
            "/tables/gov-lake/namespaces/" + ns + "/tables/" + inventoryTable + "/preview?limit=20",
            null,
            Map.of());
        assertEquals(200, invPreview.statusCode(), invPreview.body());
        JsonNode invRows = MAPPER.readTree(invPreview.body()).path("rows");
        assertEquals(1, invRows.size(), invPreview.body());
        assertEquals("2026/12/b.json", invRows.get(0).path("object_key").asText());
    }

    @Then("running the table-store snapshot expiration and orphan cleanup tasks reclaims aged snapshots and aged orphan files while preserving active-commit-fenced files")
    public void verifySnapshotExpirationAndFencedOrphanCleanup() throws Exception {
        // Set aggressive maintenance policy (maxSnapshotAgeHours=1, minSnapshotsToKeep=1, orphanMinAgeHours=1)
        HttpResponse<String> maintResp = sendJson(
            "PUT",
            "/tables/gov-lake/maintenance",
            Map.of(
                "snapshotExpirationEnabled", true,
                "maxSnapshotAgeHours", 1,
                "minSnapshotsToKeep", 1,
                "orphanFileCleanupEnabled", true,
                "orphanMinAgeHours", 1),
            Map.of());
        assertEquals(200, maintResp.statusCode(), maintResp.body());

        // Inject an aged historical snapshot (timestamp = now - 10 hours) on ops_audit_inventory
        HttpResponse<String> loadInv = sendJson(
            "GET", "/iceberg/v1/gov-lake/namespaces/s3_metadata/tables/ops_audit_inventory", null, Map.of());
        JsonNode invMeta = MAPPER.readTree(loadInv.body()).path("metadata");
        String invUuid = invMeta.path("table-uuid").asText();
        int snapsBefore = invMeta.path("snapshots").size();
        long activeNowMillis = appContext.getBeanProvider(Clock.class)
            .getIfAvailable(Clock::systemUTC).millis();
        long agedTs = activeNowMillis - (10L * 3_600_000L);
        Map<String, Object> addAgedSnap = Map.of(
            "requirements", List.of(Map.of("type", "assert-table-uuid", "uuid", invUuid)),
            "updates", List.of(Map.of("action", "add-snapshot", "snapshot", Map.of(
                "snapshot-id", 777001L,
                "sequence-number", 99,
                "timestamp-ms", agedTs,
                "manifest-list", "s3://tbl-gov-lake/s3_metadata/ops_audit_inventory/metadata/aged-777001.json",
                "summary", Map.of("operation", "append")))));
        HttpResponse<String> commitAged = sendJson(
            "POST",
            "/iceberg/v1/gov-lake/namespaces/s3_metadata/tables/ops_audit_inventory",
            addAgedSnap,
            Map.of());
        assertEquals(200, commitAged.statusCode(), commitAged.body());

        // Write 1 fresh uncommitted file (must be FENCED and preserved!) and 1 aged orphan file (backdated 10h)
        ReactiveObjectService objSvc = appContext.getBean(ReactiveObjectService.class);
        ReactiveBucketService bktSvc = appContext.getBean(ReactiveBucketService.class);
        this.freshFencedKey = "s3_metadata/ops_audit_inventory/data/uncommitted-active-writer.parquet";
        putS3WarehouseObject("tbl-gov-lake", freshFencedKey, "application/parquet", "PAR1freshPAR1".getBytes(StandardCharsets.UTF_8));

        this.agedOrphanKey = "s3_metadata/ops_audit_inventory/data/abandoned-old-orphan.parquet";
        var whBucket = bktSvc.findByName("tbl-gov-lake").block(TIMEOUT);
        var agedObj = com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object.create(
            ObjectKey.of("tbl-gov-lake", agedOrphanKey),
            "STANDARD",
            Map.of(),
            null,
            com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum.of(java.util.Set.of()),
            12L,
            java.time.ZonedDateTime.ofInstant(Instant.ofEpochMilli(agedTs), java.time.ZoneOffset.UTC));
        objSvc.saveObjectWithContent(
            agedObj,
            Flux.just(new org.springframework.core.io.buffer.DefaultDataBufferFactory().wrap(
                "PAR1orphPAR1".getBytes(StandardCharsets.UTF_8)))).block(TIMEOUT);

        // Execute the two SystemHealthTask beans registered by TableStoreBootstrapConfig!
        Map<String, SystemHealthTask> tasks = appContext.getBeansOfType(SystemHealthTask.class);
        Instant now = Instant.now();
        SystemHealthTask.Context ctx = new SystemHealthTask.Context(
            now.minusSeconds(1), now, now.plusSeconds(30),
            Schedulers.boundedElastic(), 64, 64, 64, 16L * 1024 * 1024, () -> false);

        SystemHealthTask snapTask = tasks.values().stream()
            .filter(t -> TableStoreBootstrapConfig.SNAPSHOT_EXPIRATION_TASK_ID.equals(t.id()))
            .findFirst().orElseThrow();
        SystemHealthTask orphanTask = tasks.values().stream()
            .filter(t -> TableStoreBootstrapConfig.ORPHAN_CLEANUP_TASK_ID.equals(t.id()))
            .findFirst().orElseThrow();

        SystemHealthTask.Result snapRes = snapTask.run(ctx).block(TIMEOUT);
        assertNotNull(snapRes);
        assertTrue(snapRes.deleted() >= 1L, "Expected aged snapshot(s) expired, got " + snapRes);

        SystemHealthTask.Result orphanRes = orphanTask.run(ctx).block(TIMEOUT);
        assertNotNull(orphanRes);
        assertEquals(1L, orphanRes.deleted(), "Expected aged orphan deleted");
        assertTrue(orphanRes.skipped() >= 1L, "Expected fresh uncommitted file fenced/skipped");

        // Verify aged orphan is gone, fresh active-commit file is STILL intact, and aged snapshot 777001 is gone!
        assertTrue(objSvc.findByBucketAndKey(ObjectKey.of("tbl-gov-lake", agedOrphanKey)).blockOptional(TIMEOUT).isEmpty());
        assertTrue(objSvc.findByBucketAndKey(ObjectKey.of("tbl-gov-lake", freshFencedKey)).blockOptional(TIMEOUT).isPresent());

        HttpResponse<String> loadInvAfter = sendJson(
            "GET", "/iceberg/v1/gov-lake/namespaces/s3_metadata/tables/ops_audit_inventory", null, Map.of());
        assertFalse(loadInvAfter.body().contains("777001"), loadInvAfter.body());
        assertTrue(snapsBefore >= 1);
    }

    // ── Scenario 3: 3-Voter Ratis Cluster Linearizable Failover for table-store ──

    @Given("a live 3-voter Ratis and mTLS gRPC cluster running the distributed table-store catalog")
    public void startThreeVoterClusterWithTableStore() throws Exception {
        this.tempDir = Files.createTempDirectory("ka3-cluster-lake-");
        this.clusterFixture = Wave3ClusterTestSupport.createThreeNodeFixture(tempDir);
        this.nodeA = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("A"));
        this.nodeB = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("B"));
        this.nodeC = Wave3ClusterTestSupport.startRuntime(clusterFixture.propertiesByName().get("C"));

        this.catalogSvcA = buildClusterCatalogService(nodeA, true);
        this.catalogSvcB = buildClusterCatalogService(nodeB, false);
    }

    private ReactiveIcebergCatalogService buildClusterCatalogService(
            ClusterNodeRuntime node, boolean saveBucketSvcRef) {
        ClusterReactiveBucketRepository bRepo = new ClusterReactiveBucketRepository(node.controlPlane());
        ClusterReactiveS3ObjectRepository oRepo = new ClusterReactiveS3ObjectRepository(
            node.controlPlane(), node.artifacts(), node.coordinator(), node.ecObjectReader());
        ReactiveBucketService bSvc = new ReactiveBucketService(bRepo, bRepo);
        ReactiveObjectService oSvc = new ReactiveObjectService(oRepo, oRepo, bRepo);
        ClusterObjectBackedTableCatalogStoreAdapter catStore =
            new ClusterObjectBackedTableCatalogStoreAdapter(bSvc, oSvc);
        ObjectStoreTableWarehouseStorageAdapter whStore =
            new ObjectStoreTableWarehouseStorageAdapter(bSvc, oSvc);
        ReactiveTableBucketService tbSvc =
            new ReactiveTableBucketService(catStore, whStore, Clock.systemUTC());
        if (saveBucketSvcRef) {
            this.bucketSvcA = tbSvc;
        }
        return new ReactiveIcebergCatalogService(tbSvc, catStore, whStore, Clock.systemUTC());
    }

    @When("table {string} in warehouse {string} namespace {string} commits snapshot {long} through voter {string} and voter {string} stops")
    public void commitOnVoterAAndStopVoterA(
            String tableName, String warehouse, String ns, long snap1, String writerVoter, String stoppedVoter) {
        assertEquals("A", writerVoter);
        assertEquals("A", stoppedVoter);

        bucketSvcA.createTableBucket(warehouse).block(TIMEOUT);
        catalogSvcA.createNamespace(warehouse, List.of(ns), Map.of("ha", "ratis-3")).block(TIMEOUT);
        TableSchema schema = new TableSchema(
            0, List.of(new TableField(1, "entry_id", true, "long", null)), List.of(1));
        IcebergTable created = catalogSvcA.createTable(
            warehouse, List.of(ns), tableName, schema, PartitionSpec.unpartitioned(), Map.of(), false).block(TIMEOUT);
        assertNotNull(created);

        TableSnapshot s1 = new TableSnapshot(
            snap1, null, 1L, System.currentTimeMillis(),
            "s3://tbl-" + warehouse + "/" + ns + "/" + tableName + "/metadata/snap-" + snap1 + ".json",
            Map.of("operation", "append", "added-records", "10"),
            0);
        IcebergTable afterS1 = catalogSvcA.commitTable(
            warehouse,
            List.of(ns),
            tableName,
            List.of(
                new TableRequirement.AssertTableUuid(created.tableUuid()),
                new TableRequirement.AssertRefSnapshotId("main", null)),
            List.of(
                new TableUpdate.AddSnapshot(s1),
                new TableUpdate.SetSnapshotRef("main", snap1, "branch", null, null, null))).block(TIMEOUT);
        assertNotNull(afterS1);
        assertEquals(snap1, afterS1.currentSnapshotId());

        // Stop voter A to force Ratis leader failover onto B/C!
        nodeA.stopLocalVoter();
    }

    @Then("surviving voter {string} loads snapshot {long}, rejects a stale CAS commit, and commits snapshot {long} across the surviving Ratis quorum without data loss")
    public void verifyVoterBFailoverAndQuorumCommit(String survivorVoter, long snap1, long snap2) {
        assertEquals("B", survivorVoter);

        IcebergTable loadedOnB = catalogSvcB.loadTable("cluster-lake", List.of("core"), "ledger").block(TIMEOUT);
        assertNotNull(loadedOnB);
        assertEquals(snap1, loadedOnB.currentSnapshotId());

        // Stale CAS asserting main == null must fail closed with TableCommitConflictException on survivor B!
        assertThrows(TableCommitConflictException.class, () ->
            catalogSvcB.commitTable(
                "cluster-lake",
                List.of("core"),
                "ledger",
                List.of(new TableRequirement.AssertRefSnapshotId("main", null)),
                List.of()).block(TIMEOUT));

        // Valid CAS asserting main == 5001 commits Snapshot 5002 cleanly across 2-of-3 Ratis quorum!
        TableSnapshot s2 = new TableSnapshot(
            snap2, snap1, 2L, System.currentTimeMillis(),
            "s3://tbl-cluster-lake/core/ledger/metadata/snap-" + snap2 + ".json",
            Map.of("operation", "append", "added-records", "25"),
            0);
        IcebergTable afterS2 = catalogSvcB.commitTable(
            "cluster-lake",
            List.of("core"),
            "ledger",
            List.of(new TableRequirement.AssertRefSnapshotId("main", snap1)),
            List.of(
                new TableUpdate.AddSnapshot(s2),
                new TableUpdate.SetSnapshotRef("main", snap2, "branch", null, null, null))).block(TIMEOUT);
        assertNotNull(afterS2);
        assertEquals(snap2, afterS2.currentSnapshotId());
        assertEquals(2, afterS2.snapshots().size());
    }

    // ── HTTP Helpers ──

    private String baseUrl() {
        return "http://127.0.0.1:" + port;
    }

    private Map<String, String> authHeaders() {
        return bearerToken == null ? Map.of() : Map.of("Authorization", "Bearer " + bearerToken);
    }

    private static Object nullValue() {
        return "";
    }

    private HttpResponse<String> sendJson(
            String method, String pathAndQuery, Object bodyObj, Map<String, String> extraHeaders)
            throws Exception {
        String rawJson = bodyObj == null ? "" : MAPPER.writeValueAsString(bodyObj);
        return sendRawJson(method, pathAndQuery, rawJson, extraHeaders);
    }

    private HttpResponse<String> sendRawJson(
            String method, String pathAndQuery, String rawJson, Map<String, String> extraHeaders)
            throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create(baseUrl() + pathAndQuery))
            .timeout(TIMEOUT);
        if (!rawJson.isEmpty()) {
            b.header("Content-Type", "application/json");
        }
        for (Map.Entry<String, String> e : extraHeaders.entrySet()) {
            b.header(e.getKey(), e.getValue());
        }
        HttpRequest.BodyPublisher pub = rawJson.isEmpty()
            ? HttpRequest.BodyPublishers.noBody()
            : HttpRequest.BodyPublishers.ofString(rawJson);
        b.method(method, pub);
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private void putS3WarehouseObject(String bucket, String key, String contentType, byte[] data)
            throws Exception {
        HttpResponse<String> resp = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/" + bucket + "/" + key))
                .header("Content-Type", contentType)
                .PUT(HttpRequest.BodyPublishers.ofByteArray(data))
                .build(),
            HttpResponse.BodyHandlers.ofString());
        assertEquals(200, resp.statusCode(), "Failed PUT /" + bucket + "/" + key + ": " + resp.body());
    }

    private byte[] getS3RangeBytes(String bucket, String key, String rangeHeader) throws Exception {
        HttpResponse<byte[]> resp = http.send(
            HttpRequest.newBuilder(URI.create(baseUrl() + "/" + bucket + "/" + key))
                .header("Range", rangeHeader)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofByteArray());
        assertEquals(206, resp.statusCode(), "Expected 206 Partial Content on Range " + rangeHeader);
        return resp.body();
    }
}
