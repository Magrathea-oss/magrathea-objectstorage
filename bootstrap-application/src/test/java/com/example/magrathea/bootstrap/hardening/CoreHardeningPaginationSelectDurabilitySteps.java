package com.example.magrathea.bootstrap.hardening;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.storageengine.infrastructure.filesystem.PolicyDurabilityEnforcer;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.*;

public final class CoreHardeningPaginationSelectDurabilitySteps {

    private static final String BUCKET = "harden-bucket";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private Path keyFile;
    private Path auditFile;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    // Scenario 1 state
    private final List<String> pagedV1Keys = new ArrayList<>();
    private final List<String> pagedV1Etags = new ArrayList<>();
    private int v1PageCount;
    private final List<String> pagedVersionPairs = new ArrayList<>();
    private int versionPageCount;
    private HttpResponse<byte[]> invalidVersionMarkerResponse;

    // Scenario 2 state
    private HttpResponse<byte[]> csvLimitSelectResp;
    private HttpResponse<byte[]> gzipCsvSelectResp;
    private HttpResponse<byte[]> largeJsonlSelectResp;
    private int largeJsonlTotalBytes;
    private int expectedMatchedJsonlRows;

    // Scenario 3 state
    private byte[] plainPayload;
    private byte[] groupPayload;
    private byte[] strictPayload;
    private long plainDataForcesDelta;
    private long plainMetaForcesDelta;
    private long plainDirForcesDelta;
    private long groupDataForcesDelta;
    private long groupMetaForcesDelta;
    private long groupDirForcesDelta;
    private long strictMetaForcesDelta;
    private long strictDirForcesDelta;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for core hardening validation")
    public void startHardeningServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-harden-root-");
        catalogRoot = Files.createTempDirectory("magrathea-harden-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies",
            List.of("minio-standard.yaml", "plain-streaming.yaml"));
        writeDurabilityPolicies(policiesDir);
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        keyFile = tempRoot.resolve("security/s3-master.key");
        auditFile = tempRoot.resolve("security/s3-audit.tsv");
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext("storage-engine");
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    // ── Scenario 1: Cursor-paginated ListObjects v1 and ListObjectVersions ──

    @When("the client populates versioned and unversioned keys in bucket {string} including a delete marker and walks ListObjects v1 and ListObjectVersions with max-keys {int}")
    public void populateAndWalkPaginatedListings(String bucketName, int maxKeys) throws Exception {
        // Put 1 unversioned key BEFORE enabling versioning ("null" versionId)
        assertStatus(request("PUT", "/" + bucketName + "/items/a-unversioned", "",
            "unversioned-a".getBytes(StandardCharsets.UTF_8), Map.of("x-amz-storage-class", "PLAIN")),
            200, "PUT a-unversioned");

        // Enable versioning
        String verXml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        assertStatus(request("PUT", "/" + bucketName, "versioning",
            verXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "Enable versioning");

        // Create 3 versions on b-multi, 2 versions + delete marker on c-deleted, and 1 version on d-tail and e-last
        for (int v = 1; v <= 3; v++) {
            assertStatus(request("PUT", "/" + bucketName + "/items/b-multi", "",
                ("b-v" + v).getBytes(StandardCharsets.UTF_8), Map.of("x-amz-storage-class", "PLAIN")),
                200, "PUT b-multi v" + v);
        }
        for (int v = 1; v <= 2; v++) {
            assertStatus(request("PUT", "/" + bucketName + "/items/c-deleted", "",
                ("c-v" + v).getBytes(StandardCharsets.UTF_8), Map.of("x-amz-storage-class", "PLAIN")),
                200, "PUT c-deleted v" + v);
        }
        assertStatus(request("DELETE", "/" + bucketName + "/items/c-deleted", "", new byte[0], Map.of()),
            204, "DELETE c-deleted (insert delete marker)");

        assertStatus(request("PUT", "/" + bucketName + "/items/d-tail", "",
            "d-v1".getBytes(StandardCharsets.UTF_8), Map.of("x-amz-storage-class", "PLAIN")),
            200, "PUT d-tail");
        assertStatus(request("PUT", "/" + bucketName + "/items/e-last", "",
            "e-v1".getBytes(StandardCharsets.UTF_8), Map.of("x-amz-storage-class", "PLAIN")),
            200, "PUT e-last");

        // Walk ListObjects v1 (prefix=items/, max-keys=2) using marker -> NextMarker
        pagedV1Keys.clear();
        pagedV1Etags.clear();
        v1PageCount = 0;
        String marker = "";
        while (true) {
            String query = "prefix=" + enc("items/") + "&max-keys=" + maxKeys
                + (marker.isEmpty() ? "" : "&marker=" + enc(marker));
            HttpResponse<byte[]> resp = request("GET", "/" + bucketName, query, new byte[0], Map.of());
            assertStatus(resp, 200, "ListObjects v1 page");
            String xml = new String(resp.body(), StandardCharsets.UTF_8);
            v1PageCount++;
            List<String> keysInPage = extractAllXmlTags(xml, "Key");
            assertTrue(keysInPage.size() <= maxKeys, "Page exceeded maxKeys: " + xml);
            pagedV1Keys.addAll(keysInPage);
            pagedV1Etags.addAll(extractAllXmlTags(xml, "ETag"));
            boolean truncated = "true".equalsIgnoreCase(extractOptionalXmlTag(xml, "IsTruncated"));
            if (!truncated) {
                break;
            }
            marker = extractOptionalXmlTag(xml, "NextMarker");
            assertNotNull(marker, "Truncated ListObjects v1 response must carry NextMarker: " + xml);
        }

        // Walk ListObjectVersions (prefix=items/, max-keys=2) using key-marker & version-id-marker
        pagedVersionPairs.clear();
        versionPageCount = 0;
        String keyMarker = "";
        String versionIdMarker = "";
        while (true) {
            StringBuilder q = new StringBuilder("versions&prefix=").append(enc("items/"))
                .append("&max-keys=").append(maxKeys);
            if (!keyMarker.isEmpty()) {
                q.append("&key-marker=").append(enc(keyMarker));
            }
            if (!versionIdMarker.isEmpty()) {
                q.append("&version-id-marker=").append(enc(versionIdMarker));
            }
            HttpResponse<byte[]> resp = request("GET", "/" + bucketName, q.toString(), new byte[0], Map.of());
            assertStatus(resp, 200, "ListObjectVersions page");
            String xml = new String(resp.body(), StandardCharsets.UTF_8);
            versionPageCount++;
            List<String> pageEntries = extractVersionAndMarkerPairs(xml);
            assertTrue(pageEntries.size() <= maxKeys, "Version page exceeded maxKeys: " + xml);
            pagedVersionPairs.addAll(pageEntries);
            boolean truncated = "true".equalsIgnoreCase(extractOptionalXmlTag(xml, "IsTruncated"));
            if (!truncated) {
                break;
            }
            keyMarker = extractOptionalXmlTag(xml, "NextKeyMarker");
            versionIdMarker = extractOptionalXmlTag(xml, "NextVersionIdMarker");
            assertNotNull(keyMarker, "Truncated ListObjectVersions must include NextKeyMarker: " + xml);
            assertNotNull(versionIdMarker, "Truncated ListObjectVersions must include NextVersionIdMarker: " + xml);
        }

        invalidVersionMarkerResponse = request(
            "GET", "/" + bucketName, "versions&version-id-marker=orphan-ver", new byte[0], Map.of());
    }

    @Then("ListObjects v1 returns non-overlapping lexicographical pages using marker and NextMarker with exact current keys and ETags, ListObjectVersions traverses every version and delete marker using key-marker and version-id-marker without omission or duplication, and specifying version-id-marker without key-marker fails with HTTP {int} {string}")
    public void verifyPaginatedListings(int expectedErrStatus, String expectedErrCode) {
        // c-deleted has a latest DeleteMarker so ListObjects v1 must list the 4 live keys across 2 pages (2 + 2)
        assertEquals(List.of(
            "items/a-unversioned",
            "items/b-multi",
            "items/d-tail",
            "items/e-last"), pagedV1Keys);
        assertTrue(v1PageCount >= 2, "Expected multiple ListObjects v1 pages, got " + v1PageCount);
        for (String etag : pagedV1Etags) {
            assertNotEquals("\"\"", etag, "ListObjects v1 must emit real committed ETags");
        }

        // Total version entries: 1 (a-unversioned) + 3 (b-multi) + 3 (c-deleted: 1 DM + 2 versions) + 1 (d-tail) + 1 (e-last) = 9 entries across 5 pages!
        assertEquals(9, pagedVersionPairs.size(), "Expected all 9 version/delete-marker entries: " + pagedVersionPairs);
        assertEquals(9, java.util.Set.copyOf(pagedVersionPairs).size(),
            "Cursor pagination across mid-key version boundaries must produce zero duplicates: " + pagedVersionPairs);
        assertEquals(5, versionPageCount, "9 entries at max-keys=2 must span 5 cursor pages");
        assertTrue(pagedVersionPairs.stream().anyMatch(p -> p.startsWith("DM:items/c-deleted:")),
            "DeleteMarker entry must be traversed: " + pagedVersionPairs);

        assertEquals(expectedErrStatus, invalidVersionMarkerResponse.statusCode());
        String errXml = new String(invalidVersionMarkerResponse.body(), StandardCharsets.UTF_8);
        assertTrue(errXml.contains("<Code>" + expectedErrCode + "</Code>"), errXml);
    }

    // ── Scenario 2: Streaming SelectObjectContent (CSV header names + GZIP CSV + >200 KiB JSON Lines) ──

    @When("the client uploads a multi-chunk CSV object with headers, a GZIP-compressed CSV object, and a {int}-byte JSON Lines object and executes streaming SelectObjectContent queries")
    public void uploadAndExecuteStreamingSelectQueries(int minJsonlBytes) throws Exception {
        // 1. Multi-chunk CSV (> 150 KiB) with header names to verify named projection + LIMIT 2 short-circuit
        StringBuilder csv = new StringBuilder("id,username,tier\n");
        int row = 1;
        while (csv.length() < 160_000) {
            String tier = (row % 5 == 0) ? "platinum" : "free";
            csv.append(row).append(",user-").append(row).append(',').append(tier).append('\n');
            row++;
        }
        byte[] csvBytes = csv.toString().getBytes(StandardCharsets.UTF_8);
        assertStatus(request("PUT", "/" + BUCKET + "/select/users-large.csv", "",
            csvBytes, Map.of("x-amz-storage-class", "PLAIN")), 200, "PUT users-large.csv");

        String csvSelectXml = """
            <SelectObjectContentRequest>
              <Expression>SELECT s.username, s.tier FROM S3Object s WHERE s.tier = 'platinum' LIMIT 2</Expression>
              <ExpressionType>SQL</ExpressionType>
              <InputSerialization><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization>
              <OutputSerialization><CSV/></OutputSerialization>
            </SelectObjectContentRequest>
            """;
        csvLimitSelectResp = assertStatus(request("POST", "/" + BUCKET + "/select/users-large.csv", "select",
            csvSelectXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "Select CSV with header names and LIMIT 2");

        // 2. GZIP-compressed CSV object
        String plainGzipCsv = "code,region\nA1,eu-south-1\nB2,us-east-1\nC3,eu-south-1\n";
        ByteArrayOutputStream gzOut = new ByteArrayOutputStream();
        try (GZIPOutputStream gos = new GZIPOutputStream(gzOut)) {
            gos.write(plainGzipCsv.getBytes(StandardCharsets.UTF_8));
        }
        assertStatus(request("PUT", "/" + BUCKET + "/select/regions.csv.gz", "",
            gzOut.toByteArray(), Map.of("x-amz-storage-class", "PLAIN")), 200, "PUT regions.csv.gz");

        String gzipSelectXml = """
            <SelectObjectContentRequest>
              <Expression>SELECT s.code FROM S3Object s WHERE s.region = 'eu-south-1'</Expression>
              <ExpressionType>SQL</ExpressionType>
              <InputSerialization>
                <CompressionType>GZIP</CompressionType>
                <CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV>
              </InputSerialization>
              <OutputSerialization><CSV/></OutputSerialization>
            </SelectObjectContentRequest>
            """;
        gzipCsvSelectResp = assertStatus(request("POST", "/" + BUCKET + "/select/regions.csv.gz", "select",
            gzipSelectXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "Select GZIP CSV");

        // 3. Large JSON Lines object (> 260 KiB, matching > 140 KiB output so >= 3 Records frames of 64 KiB are flushed)
        StringBuilder jsonl = new StringBuilder();
        expectedMatchedJsonlRows = 0;
        int idx = 0;
        String pad = "payload-segment-0123456789abcdef0123456789abcdef";
        while (jsonl.length() < minJsonlBytes) {
            boolean match = (idx % 2 == 0);
            if (match) {
                expectedMatchedJsonlRows++;
            }
            jsonl.append("{\"seq\":").append(idx)
                .append(",\"status\":\"").append(match ? "ACTIVE" : "ARCHIVED").append("\"")
                .append(",\"detail\":\"row-").append(idx).append('-').append(pad).append("\"}\n");
            idx++;
        }
        byte[] jsonlBytes = jsonl.toString().getBytes(StandardCharsets.UTF_8);
        largeJsonlTotalBytes = jsonlBytes.length;
        assertStatus(request("PUT", "/" + BUCKET + "/select/events.jsonl", "",
            jsonlBytes, Map.of("x-amz-storage-class", "PLAIN")), 200, "PUT events.jsonl");

        String jsonlSelectXml = """
            <SelectObjectContentRequest>
              <Expression>SELECT s.seq, s.detail FROM S3Object s WHERE s.status = 'ACTIVE'</Expression>
              <ExpressionType>SQL</ExpressionType>
              <InputSerialization><JSON><Type>LINES</Type></JSON></InputSerialization>
              <OutputSerialization><JSON><Type>LINES</Type></JSON></OutputSerialization>
            </SelectObjectContentRequest>
            """;
        largeJsonlSelectResp = assertStatus(request("POST", "/" + BUCKET + "/select/events.jsonl", "select",
            jsonlSelectXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "Select large JSONL");
    }

    @Then("header-projected CSV with LIMIT 2 short-circuits cleanly, GZIP CSV decompresses and projects matching rows incrementally, and the large JSON Lines query emits multiple bounded 64 KiB Records EventStream frames followed by accurate Stats and End frames")
    public void verifyStreamingSelectResults() {
        List<DecodedFrame> csvFrames = decodeEventStream(csvLimitSelectResp.body());
        assertEquals("user-5,platinum\nuser-10,platinum\n", collectRecordsText(csvFrames));
        String csvStats = extractStatsXml(csvFrames);
        long csvBytesScanned = Long.parseLong(extractOptionalXmlTag(csvStats, "BytesScanned"));
        assertTrue(csvBytesScanned <= 65_536L,
            "LIMIT 2 inside first 64 KiB chunk must short-circuit upstream disk reads, scanned=" + csvBytesScanned);

        List<DecodedFrame> gzFrames = decodeEventStream(gzipCsvSelectResp.body());
        assertEquals("A1\nC3\n", collectRecordsText(gzFrames));

        List<DecodedFrame> jsonlFrames = decodeEventStream(largeJsonlSelectResp.body());
        long recordsFrameCount = jsonlFrames.stream()
            .filter(f -> "Records".equals(f.headers().get(":event-type")))
            .count();
        assertTrue(recordsFrameCount >= 2,
            "Large streaming Select output (> 128 KiB) must flush multiple 64 KiB Records frames, got "
                + recordsFrameCount);
        String jsonlOut = collectRecordsText(jsonlFrames);
        String[] lines = jsonlOut.trim().split("\n");
        assertEquals(expectedMatchedJsonlRows, lines.length);
        assertTrue(lines[0].contains("\"seq\":0") && !lines[0].contains("\"status\""),
            "Projected JSONL must include only seq and detail: " + lines[0]);

        String jsonlStats = extractStatsXml(jsonlFrames);
        assertEquals(String.valueOf(largeJsonlTotalBytes),
            extractOptionalXmlTag(jsonlStats, "BytesScanned"));
        assertEquals("End", jsonlFrames.getLast().headers().get(":event-type"));
    }

    // ── Scenario 3: Opt-in GROUP_COMMIT_FSYNC and STRICT_FSYNC vs default PLAIN ──

    @When("the client uploads objects under {string}, {string}, and {string} storage classes and restarts the server")
    public void uploadAcrossDurabilityProfilesAndRestart(
            String plainClass, String groupClass, String strictClass) throws Exception {
        PolicyDurabilityEnforcer enforcer = PolicyDurabilityEnforcer.shared();

        plainPayload = "plain-zero-force-fastpath-payload-0123456789".getBytes(StandardCharsets.UTF_8);
        enforcer.resetCounters();
        assertStatus(request("PUT", "/" + BUCKET + "/durability/plain.bin", "",
            plainPayload, Map.of("x-amz-storage-class", plainClass)), 200, "PUT PLAIN");
        plainDataForcesDelta = enforcer.dataOnlyFileForces();
        plainMetaForcesDelta = enforcer.metadataFileForces();
        plainDirForcesDelta = enforcer.directoryForces();

        groupPayload = "group-commit-fdatasync-payload-0123456789".getBytes(StandardCharsets.UTF_8);
        enforcer.resetCounters();
        assertStatus(request("PUT", "/" + BUCKET + "/durability/group.bin", "",
            groupPayload, Map.of("x-amz-storage-class", groupClass)), 200, "PUT COMPLIANCE_GROUP");
        groupDataForcesDelta = enforcer.dataOnlyFileForces();
        groupMetaForcesDelta = enforcer.metadataFileForces();
        groupDirForcesDelta = enforcer.directoryForces();

        strictPayload = "strict-fsync-powerloss-barrier-payload-0123456789".getBytes(StandardCharsets.UTF_8);
        enforcer.resetCounters();
        assertStatus(request("PUT", "/" + BUCKET + "/durability/strict.bin", "",
            strictPayload, Map.of("x-amz-storage-class", strictClass)), 200, "PUT COMPLIANCE_STRICT");
        strictMetaForcesDelta = enforcer.metadataFileForces();
        strictDirForcesDelta = enforcer.directoryForces();

        restartContext("storage-engine");
    }

    @Then("PolicyDurabilityEnforcer records zero sync forces for {string}, fdatasync plus batched directory force for {string}, and full metadata force\\(true) plus committed manifest durability.profile {string} for {string}, and all three objects read back byte-for-byte after restart")
    public void verifyDurabilityBarriersAndRestartReadback(
            String plainClass, String groupClass, String expectedStrictProfile, String strictClass)
            throws Exception {
        assertEquals(0L, plainDataForcesDelta, plainClass + " must perform 0 fdatasync calls");
        assertEquals(0L, plainMetaForcesDelta, plainClass + " must perform 0 fsync calls");
        assertEquals(0L, plainDirForcesDelta, plainClass + " must perform 0 directory fsync calls");

        assertTrue(groupDataForcesDelta >= 3L,
            groupClass + " must fdatasync checksum, payload, and manifest in storage engine; got "
                + groupDataForcesDelta);
        assertEquals(0L, groupMetaForcesDelta, groupClass + " must use force(false), not force(true)");
        assertTrue(groupDirForcesDelta >= 2L,
            groupClass + " must batch-force artifact and manifest directories; got "
                + groupDirForcesDelta);

        assertTrue(strictMetaForcesDelta >= 3L,
            strictClass + " must force(true) checksum, payload, and manifest in storage engine; got "
                + strictMetaForcesDelta);
        assertTrue(strictDirForcesDelta >= 2L,
            strictClass + " must force(true) artifact and manifest directories; got "
                + strictDirForcesDelta);

        Properties strictManifest = findManifestForObjectId(BUCKET + "/durability/strict.bin");
        assertEquals(expectedStrictProfile, strictManifest.getProperty("durability.profile"));

        assertArrayEquals(plainPayload,
            assertStatus(request("GET", "/" + BUCKET + "/durability/plain.bin", "", new byte[0], Map.of()),
                200, "GET plain after restart").body());
        assertArrayEquals(groupPayload,
            assertStatus(request("GET", "/" + BUCKET + "/durability/group.bin", "", new byte[0], Map.of()),
                200, "GET group after restart").body());
        assertArrayEquals(strictPayload,
            assertStatus(request("GET", "/" + BUCKET + "/durability/strict.bin", "", new byte[0], Map.of()),
                200, "GET strict after restart").body());
    }

    // ── Helpers ──

    private static void writeDurabilityPolicies(Path dir) throws IOException {
        Files.writeString(dir.resolve("compliance-group.yaml"), """
            policyId: compliance-group
            version: "1.0"
            storageClassId: COMPLIANCE_GROUP
            durabilityProfile: GROUP_COMMIT_FSYNC
            dedup:
              enabled: false
            compression:
              enabled: false
            encryption:
              enabled: false
              mode: NONE
            replication:
              factor: 1
            erasureCoding:
              enabled: false
              dataBlocks: 1
              parityBlocks: 0
            """, StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("compliance-strict.yaml"), """
            policyId: compliance-strict
            version: "1.0"
            storageClassId: COMPLIANCE_STRICT
            durabilityProfile: STRICT_FSYNC
            dedup:
              enabled: false
            compression:
              enabled: false
            encryption:
              enabled: false
              mode: NONE
            replication:
              factor: 1
            erasureCoding:
              enabled: false
              dataBlocks: 1
              parityBlocks: 0
            """, StandardCharsets.UTF_8);
    }

    private Properties findManifestForObjectId(String expectedObjectId) throws IOException {
        Path manifestsDir = tempRoot.resolve("metadata/manifests");
        try (Stream<Path> files = Files.list(manifestsDir)) {
            for (Path file : files.filter(p -> p.toString().endsWith(".properties")).toList()) {
                Properties props = new Properties();
                props.load(new StringReader(Files.readString(file, StandardCharsets.UTF_8)));
                if (expectedObjectId.equals(props.getProperty("objectId"))) {
                    return props;
                }
            }
        }
        fail("No committed manifest found for objectId=" + expectedObjectId);
        return new Properties();
    }

    private record DecodedFrame(Map<String, String> headers, byte[] payload) {}

    private static List<DecodedFrame> decodeEventStream(byte[] raw) {
        List<DecodedFrame> frames = new ArrayList<>();
        ByteBuffer buf = ByteBuffer.wrap(raw);
        while (buf.hasRemaining()) {
            int start = buf.position();
            int totalLen = buf.getInt();
            int headersLen = buf.getInt();
            int preludeCrc = buf.getInt();

            CRC32 crc = new CRC32();
            crc.update(raw, start, 8);
            assertEquals((int) crc.getValue(), preludeCrc, "AWS EventStream prelude CRC32 mismatch");

            int headersEnd = buf.position() + headersLen;
            Map<String, String> headers = new LinkedHashMap<>();
            while (buf.position() < headersEnd) {
                int nameLen = buf.get() & 0xFF;
                byte[] nameBytes = new byte[nameLen];
                buf.get(nameBytes);
                byte type = buf.get();
                assertEquals(7, type, "Expected string header value type");
                int valLen = buf.getShort() & 0xFFFF;
                byte[] valBytes = new byte[valLen];
                buf.get(valBytes);
                headers.put(new String(nameBytes, StandardCharsets.UTF_8),
                    new String(valBytes, StandardCharsets.UTF_8));
            }
            int payloadLen = totalLen - 12 - headersLen - 4;
            byte[] payload = new byte[payloadLen];
            buf.get(payload);
            int msgCrc = buf.getInt();

            CRC32 fullCrc = new CRC32();
            fullCrc.update(raw, start, totalLen - 4);
            assertEquals((int) fullCrc.getValue(), msgCrc, "AWS EventStream message CRC32 mismatch");
            frames.add(new DecodedFrame(headers, payload));
        }
        return frames;
    }

    private static String collectRecordsText(List<DecodedFrame> frames) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (DecodedFrame frame : frames) {
            if ("Records".equals(frame.headers().get(":event-type"))) {
                out.writeBytes(frame.payload());
            }
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    private static String extractStatsXml(List<DecodedFrame> frames) {
        return frames.stream()
            .filter(f -> "Stats".equals(f.headers().get(":event-type")))
            .findFirst()
            .map(f -> new String(f.payload(), StandardCharsets.UTF_8))
            .orElseThrow(() -> new AssertionError("Missing Stats frame in EventStream"));
    }

    private static List<String> extractVersionAndMarkerPairs(String xml) {
        List<String> out = new ArrayList<>();
        Matcher blockMatcher = Pattern.compile("<(Version|DeleteMarker)>(.*?)</\\1>", Pattern.DOTALL).matcher(xml);
        while (blockMatcher.find()) {
            String kind = "DeleteMarker".equals(blockMatcher.group(1)) ? "DM" : "V";
            String body = blockMatcher.group(2);
            String key = extractOptionalXmlTag(body, "Key");
            String ver = extractOptionalXmlTag(body, "VersionId");
            out.add(kind + ":" + key + ":" + ver);
        }
        return out;
    }

    private static List<String> extractAllXmlTags(String xml, String tag) {
        List<String> values = new ArrayList<>();
        Matcher m = Pattern.compile("<" + tag + ">([^<]*)</" + tag + ">").matcher(xml);
        while (m.find()) {
            values.add(m.group(1).replace("&quot;", "\""));
        }
        return values;
    }

    private static String extractOptionalXmlTag(String xml, String tag) {
        Matcher m = Pattern.compile("<" + tag + ">([^<]*)</" + tag + ">").matcher(xml);
        return m.find() ? m.group(1).replace("&quot;", "\"") : null;
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }

    private void startContext(String profiles) {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
            .profiles(profiles.split(","))
            .properties(
                "server.port=0",
                "admin.api.enabled=false",
                "storage.health.enabled=false",
                "storage.engine.integrity.scrub.enabled=false",
                "s3.security.enabled=false",
                "s3.security.key-file=" + keyFile.toAbsolutePath(),
                "s3.security.audit-file=" + auditFile.toAbsolutePath(),
                "storage.engine.filesystem.root=" + tempRoot.toAbsolutePath(),
                "storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                "storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                "storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath())
            .run();
        Environment env = activeContext.getEnvironment();
        activePort = Integer.parseInt(env.getRequiredProperty("local.server.port"));
    }

    private void restartContext(String profiles) {
        stopContext();
        startContext(profiles);
    }

    private void stopContext() {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
    }

    private HttpResponse<byte[]> request(
            String method, String path, String query, byte[] body, Map<String, String> headers)
            throws Exception {
        String uriStr = "http://127.0.0.1:" + activePort + path
            + (query == null || query.isEmpty() ? "" : "?" + query);
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(uriStr))
            .method(method, body == null || body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body));
        headers.forEach(builder::header);
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static HttpResponse<byte[]> assertStatus(HttpResponse<byte[]> response, int expected, String label) {
        if (response.statusCode() != expected) {
            fail(label + " expected HTTP " + expected + " but got " + response.statusCode()
                + " body=" + new String(response.body(), StandardCharsets.UTF_8));
        }
        return response;
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files)
            throws IOException {
        Path dir = root.resolve(resourceDir);
        Files.createDirectories(dir);
        ClassLoader cl = CoreHardeningPaginationSelectDurabilitySteps.class.getClassLoader();
        for (String name : files) {
            try (InputStream in = cl.getResourceAsStream(resourceDir + "/" + name)) {
                assertNotNull(in, "Missing classpath resource " + resourceDir + "/" + name);
                Files.write(dir.resolve(name), in.readAllBytes());
            }
        }
        return dir;
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        List<Path> paths = new ArrayList<>();
        try (Stream<Path> walk = Files.walk(root)) {
            walk.forEach(paths::add);
        }
        paths.sort(Comparator.reverseOrder());
        for (Path p : paths) {
            Files.deleteIfExists(p);
        }
    }
}
