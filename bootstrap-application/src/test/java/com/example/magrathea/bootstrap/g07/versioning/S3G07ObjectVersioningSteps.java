package com.example.magrathea.bootstrap.g07.versioning;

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
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

public final class S3G07ObjectVersioningSteps {

    private static final String BUCKET = "g07-versioning-bucket";
    private static final String SUSPEND_BUCKET = "g07-versioning-suspend-bucket";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    private String version1Id;
    private String version2Id;
    private String deleteMarkerVersionId;
    private String batchUnlockedVersionId;
    private String batchLockedVersionId;
    private String suspendHistoricalVersionId;
    private HttpResponse<byte[]> batchDeleteResponse;
    private String keyUnderTest;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for S3 object versioning")
    public void startServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g07-ver-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g07-ver-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext();
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    // ── Scenario 1: Multi-version Put / Get / Head / ListObjectVersions across restart ──

    @When("the client enables bucket versioning via PutBucketVersioning and stores two versions of {string} via PutObject and restarts the server")
    public void enableVersioningStoreTwoVersionsAndRestart(String key) throws Exception {
        keyUnderTest = key;
        enableVersioning();

        var put1 = assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "",
                "report-version-one-bytes".getBytes(StandardCharsets.UTF_8),
                Map.of("x-amz-meta-rev", "v1")),
            200, "PutObject v1");
        version1Id = requireHeader(put1, "x-amz-version-id", "PutObject v1 versionId");

        var put2 = assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "",
                "report-version-two-updated-bytes".getBytes(StandardCharsets.UTF_8),
                Map.of("x-amz-meta-rev", "v2")),
            200, "PutObject v2");
        version2Id = requireHeader(put2, "x-amz-version-id", "PutObject v2 versionId");

        if (version1Id.equals(version2Id)) {
            throw new AssertionError("Distinct PutObject uploads must assign distinct versionIds: " + version1Id);
        }
        restartContext();
    }

    @Then("GetBucketVersioning reports Enabled and current GetObject and HeadObject return version 2 with its x-amz-version-id")
    public void verifyCurrentIsVersion2AfterRestart() throws Exception {
        var verCfg = assertStatus(request("GET", "/" + BUCKET, "versioning", new byte[0], Map.of()),
            200, "GetBucketVersioning after restart");
        assertContains(bodyStr(verCfg), "<Status>Enabled</Status>", "GetBucketVersioning Enabled");

        var getCur = assertStatus(request("GET", "/" + BUCKET + "/" + keyUnderTest, "", new byte[0], Map.of()),
            200, "GetObject current");
        assertBytes("report-version-two-updated-bytes", getCur.body(), "current GET body");
        assertHeaderEquals(getCur, "x-amz-version-id", version2Id, "current GET versionId");

        var headCur = assertStatus(request("HEAD", "/" + BUCKET + "/" + keyUnderTest, "", new byte[0], Map.of()),
            200, "HeadObject current");
        assertHeaderEquals(headCur, "x-amz-version-id", version2Id, "current HEAD versionId");
        assertHeaderEquals(headCur, "x-amz-meta-rev", "v2", "current HEAD metadata");
    }

    @Then("GetObject and HeadObject with versionId for version 1 return the exact version 1 bytes and metadata")
    public void verifyHistoricalVersion1Readable() throws Exception {
        var getV1 = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + version1Id, new byte[0], Map.of()),
            200, "GetObject ?versionId=v1");
        assertBytes("report-version-one-bytes", getV1.body(), "historical v1 GET body");
        assertHeaderEquals(getV1, "x-amz-version-id", version1Id, "historical v1 GET versionId");
        assertHeaderEquals(getV1, "x-amz-meta-rev", "v1", "historical v1 GET metadata");

        var headV1 = assertStatus(
            request("HEAD", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + version1Id, new byte[0], Map.of()),
            200, "HeadObject ?versionId=v1");
        assertHeaderEquals(headV1, "x-amz-version-id", version1Id, "historical v1 HEAD versionId");
        assertHeaderEquals(headV1, "Content-Length",
            String.valueOf("report-version-one-bytes".length()), "historical v1 HEAD Content-Length");

        // Unknown versionId -> 404 NoSuchVersion
        var missing = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "versionId=nonexistent-v999", new byte[0], Map.of()),
            404, "GetObject unknown versionId");
        assertContains(bodyStr(missing), "NoSuchVersion", "unknown versionId error code");
    }

    @Then("ListObjectVersions returns both versions with IsLatest true for version 2 and false for version 1")
    public void verifyListObjectVersionsTwoEntries() throws Exception {
        var listResp = assertStatus(request("GET", "/" + BUCKET, "versions", new byte[0], Map.of()),
            200, "ListObjectVersions");
        String xml = bodyStr(listResp);
        assertContains(xml, "<VersionId>" + version2Id + "</VersionId><IsLatest>true</IsLatest>", "v2 IsLatest=true");
        assertContains(xml, "<VersionId>" + version1Id + "</VersionId><IsLatest>false</IsLatest>", "v1 IsLatest=false");
    }

    // ── Scenario 2: Delete Markers & Restoration ──

    @When("the client stores two versions of {string}, executes versionless DeleteObject to create a Delete Marker, and restarts the server")
    public void storeTwoVersionsDeleteToCreateMarkerAndRestart(String key) throws Exception {
        keyUnderTest = key;
        enableVersioning();

        version1Id = requireHeader(assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "", "life-v1".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PutObject v1"), "x-amz-version-id", "v1 id");
        version2Id = requireHeader(assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "", "life-v2-latest".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PutObject v2"), "x-amz-version-id", "v2 id");

        var delResp = assertStatus(
            request("DELETE", "/" + BUCKET + "/" + key, "", new byte[0], Map.of()),
            204, "versionless DeleteObject");
        assertHeaderEquals(delResp, "x-amz-delete-marker", "true", "DeleteObject x-amz-delete-marker");
        deleteMarkerVersionId = requireHeader(delResp, "x-amz-version-id", "DeleteMarker versionId");

        restartContext();
    }

    @Then("ListObjectsV2 hides {string} and unversioned GetObject and HeadObject return 404 with x-amz-delete-marker true")
    public void verifyDeleteMarkerHidesCurrentKey(String key) throws Exception {
        var listV2 = assertStatus(request("GET", "/" + BUCKET, "list-type=2", new byte[0], Map.of()),
            200, "ListObjectsV2 after Delete Marker");
        if (bodyStr(listV2).contains("<Key>" + key + "</Key>")) {
            throw new AssertionError("ListObjectsV2 must hide deleted key: " + bodyStr(listV2));
        }

        var getCur = assertStatus(request("GET", "/" + BUCKET + "/" + key, "", new byte[0], Map.of()),
            404, "unversioned GET on Delete Marker");
        assertHeaderEquals(getCur, "x-amz-delete-marker", "true", "GET 404 delete marker header");
        assertHeaderEquals(getCur, "x-amz-version-id", deleteMarkerVersionId, "GET 404 delete marker versionId");

        var headCur = assertStatus(request("HEAD", "/" + BUCKET + "/" + key, "", new byte[0], Map.of()),
            404, "unversioned HEAD on Delete Marker");
        assertHeaderEquals(headCur, "x-amz-delete-marker", "true", "HEAD 404 delete marker header");
        assertHeaderEquals(headCur, "x-amz-version-id", deleteMarkerVersionId, "HEAD 404 delete marker versionId");
    }

    @Then("version-targeted GetObject on the Delete Marker returns 405 MethodNotAllowed while historical version reads still succeed")
    public void verifyDeleteMarkerMethodNotAllowedAndHistoryReadable() throws Exception {
        var getDm = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + deleteMarkerVersionId, new byte[0], Map.of()),
            405, "GET ?versionId=<dm>");
        assertHeaderEquals(getDm, "x-amz-delete-marker", "true", "GET 405 delete marker header");
        assertContains(bodyStr(getDm), "MethodNotAllowed", "GET 405 error code");

        var headDm = assertStatus(
            request("HEAD", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + deleteMarkerVersionId, new byte[0], Map.of()),
            405, "HEAD ?versionId=<dm>");
        assertHeaderEquals(headDm, "x-amz-delete-marker", "true", "HEAD 405 delete marker header");

        var getV1 = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + version1Id, new byte[0], Map.of()),
            200, "GET historical v1 under Delete Marker");
        assertBytes("life-v1", getV1.body(), "v1 bytes under Delete Marker");

        var getV2 = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + version2Id, new byte[0], Map.of()),
            200, "GET historical v2 under Delete Marker");
        assertBytes("life-v2-latest", getV2.body(), "v2 bytes under Delete Marker");
    }

    @Then("ListObjectVersions exposes the DeleteMarker as IsLatest true alongside both historical versions")
    public void verifyListObjectVersionsShowsDeleteMarker() throws Exception {
        var listResp = assertStatus(request("GET", "/" + BUCKET, "versions", new byte[0], Map.of()),
            200, "ListObjectVersions with DeleteMarker");
        String xml = bodyStr(listResp);
        assertContains(xml, "<DeleteMarker>", "DeleteMarker element present");
        assertContains(xml, "<VersionId>" + deleteMarkerVersionId + "</VersionId><IsLatest>true</IsLatest>",
            "DeleteMarker IsLatest=true");
        assertContains(xml, "<VersionId>" + version2Id + "</VersionId><IsLatest>false</IsLatest>",
            "v2 IsLatest=false under DeleteMarker");
        assertContains(xml, "<VersionId>" + version1Id + "</VersionId><IsLatest>false</IsLatest>",
            "v1 IsLatest=false under DeleteMarker");
    }

    @Then("deleting the Delete Marker by versionId restores version 2 as the current readable object across restart")
    public void verifyDeletingDeleteMarkerRestoresV2() throws Exception {
        var delDm = assertStatus(
            request("DELETE", "/" + BUCKET + "/" + keyUnderTest, "versionId=" + deleteMarkerVersionId, new byte[0], Map.of()),
            204, "DELETE ?versionId=<dm>");
        assertHeaderEquals(delDm, "x-amz-delete-marker", "true", "removed DM header");
        assertHeaderEquals(delDm, "x-amz-version-id", deleteMarkerVersionId, "removed DM versionId");

        restartContext();

        var getRestored = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "", new byte[0], Map.of()),
            200, "GET restored v2 after restart");
        assertBytes("life-v2-latest", getRestored.body(), "restored v2 bytes");
        assertHeaderEquals(getRestored, "x-amz-version-id", version2Id, "restored v2 versionId");

        var listV2 = assertStatus(request("GET", "/" + BUCKET, "list-type=2", new byte[0], Map.of()),
            200, "ListObjectsV2 after DM removal");
        assertContains(bodyStr(listV2), "<Key>" + keyUnderTest + "</Key>", "restored key visible in ListObjectsV2");
    }

    // ── Scenario 3: Version-Specific Tagging ──

    @When("the client applies distinct tags via PutObjectTagging to version 1 and version 2 of {string} and restarts the server")
    public void applyIsolatedVersionTagsAndRestart(String key) throws Exception {
        keyUnderTest = key;
        enableVersioning();

        version1Id = requireHeader(assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "", "tagged-v1".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PutObject v1"), "x-amz-version-id", "v1 id");
        version2Id = requireHeader(assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "", "tagged-v2".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PutObject v2"), "x-amz-version-id", "v2 id");

        String tagV1 = "<Tagging><TagSet><Tag><Key>stage</Key><Value>alpha</Value></Tag></TagSet></Tagging>";
        var putTag1 = assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "tagging&versionId=" + version1Id,
                tagV1.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutObjectTagging v1");
        assertHeaderEquals(putTag1, "x-amz-version-id", version1Id, "PutObjectTagging v1 header");

        String tagV2 = "<Tagging><TagSet><Tag><Key>stage</Key><Value>prod</Value></Tag></TagSet></Tagging>";
        var putTag2 = assertStatus(
            request("PUT", "/" + BUCKET + "/" + key, "tagging&versionId=" + version2Id,
                tagV2.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutObjectTagging v2");
        assertHeaderEquals(putTag2, "x-amz-version-id", version2Id, "PutObjectTagging v2 header");

        restartContext();
    }

    @Then("GetObjectTagging returns isolated tags for each versionId and DeleteObjectTagging clears only the targeted version")
    public void verifyIsolatedVersionTagsAndDeleteTagging() throws Exception {
        var getTag1 = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=" + version1Id, new byte[0], Map.of()),
            200, "GetObjectTagging v1");
        assertContains(bodyStr(getTag1), "<Value>alpha</Value>", "v1 tag alpha");
        assertHeaderEquals(getTag1, "x-amz-version-id", version1Id, "GetObjectTagging v1 versionId");

        var getTag2 = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=" + version2Id, new byte[0], Map.of()),
            200, "GetObjectTagging v2");
        assertContains(bodyStr(getTag2), "<Value>prod</Value>", "v2 tag prod");
        assertHeaderEquals(getTag2, "x-amz-version-id", version2Id, "GetObjectTagging v2 versionId");

        var delTag1 = assertStatus(
            request("DELETE", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=" + version1Id, new byte[0], Map.of()),
            204, "DeleteObjectTagging v1");
        assertHeaderEquals(delTag1, "x-amz-version-id", version1Id, "DeleteObjectTagging v1 versionId");

        var getTag1After = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=" + version1Id, new byte[0], Map.of()),
            200, "GetObjectTagging v1 after delete");
        if (bodyStr(getTag1After).contains("<Value>alpha</Value>")) {
            throw new AssertionError("v1 tags should have been cleared: " + bodyStr(getTag1After));
        }

        var getTag2After = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=" + version2Id, new byte[0], Map.of()),
            200, "GetObjectTagging v2 untouched");
        assertContains(bodyStr(getTag2After), "<Value>prod</Value>", "v2 tag preserved after v1 delete");
    }

    @Then("version-specific tagging fails with 404 NoSuchVersion for unknown versionIds and 405 MethodNotAllowed for Delete Markers")
    public void verifyTaggingErrorsForUnknownVersionAndDeleteMarker() throws Exception {
        var missingTag = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=missing-v0", new byte[0], Map.of()),
            404, "GetObjectTagging unknown versionId");
        assertContains(bodyStr(missingTag), "NoSuchVersion", "unknown versionId tagging error");

        var delResp = assertStatus(
            request("DELETE", "/" + BUCKET + "/" + keyUnderTest, "", new byte[0], Map.of()),
            204, "create Delete Marker for tagging test");
        String dmId = requireHeader(delResp, "x-amz-version-id", "dm versionId");

        var dmTag = assertStatus(
            request("GET", "/" + BUCKET + "/" + keyUnderTest, "tagging&versionId=" + dmId, new byte[0], Map.of()),
            405, "GetObjectTagging on Delete Marker");
        assertHeaderEquals(dmTag, "x-amz-delete-marker", "true", "GetObjectTagging 405 delete marker header");
        assertContains(bodyStr(dmTag), "MethodNotAllowed", "GetObjectTagging 405 error code");
    }

    // ── Scenario 4: Batch DeleteObjects, Object Lock, Suspended Versioning, BucketNotEmpty ──

    @When("the client runs batch DeleteObjects with real, absent, and Legal-Hold-protected VersionIds, suspends bucket versioning, and restarts the server")
    public void runBatchDeleteObjectsAndSuspendVersioning() throws Exception {
        enableVersioning();
        assertStatus(
            request("PUT", "/" + BUCKET, "object-lock",
                "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>"
                    .getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "Enable bucket Object Lock");

        batchUnlockedVersionId = requireHeader(assertStatus(
            request("PUT", "/" + BUCKET + "/batch/unlocked.txt", "", "unlocked-v1".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT unlocked.txt"), "x-amz-version-id", "unlocked v1");

        batchLockedVersionId = requireHeader(assertStatus(
            request("PUT", "/" + BUCKET + "/batch/locked.txt", "", "locked-v1".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT locked.txt"), "x-amz-version-id", "locked v1");

        assertStatus(
            request("PUT", "/" + BUCKET + "/batch/locked.txt", "legal-hold",
                "<LegalHold><Status>ON</Status></LegalHold>".getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "PutObjectLegalHold ON");

        String deleteXml = "<Delete>"
            + "<Object><Key>batch/unlocked.txt</Key><VersionId>" + batchUnlockedVersionId + "</VersionId></Object>"
            + "<Object><Key>batch/unlocked.txt</Key><VersionId>absent-v999</VersionId></Object>"
            + "<Object><Key>batch/locked.txt</Key><VersionId>" + batchLockedVersionId + "</VersionId></Object>"
            + "</Delete>";
        batchDeleteResponse = assertStatus(
            request("POST", "/" + BUCKET, "delete", deleteXml.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "Batch DeleteObjects");

        // Suspending versioning is rejected on an Object-Lock-enabled bucket (409 InvalidBucketState),
        // so exercise Suspended versioning on a dedicated non-Object-Lock versioned bucket.
        assertStatus(request("PUT", "/" + SUSPEND_BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket suspend");
        assertStatus(
            request("PUT", "/" + SUSPEND_BUCKET, "versioning",
                "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                    .getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "PutBucketVersioning Enabled on suspend bucket");
        suspendHistoricalVersionId = requireHeader(assertStatus(
            request("PUT", "/" + SUSPEND_BUCKET + "/batch/suspended-doc.txt", "",
                "locked-v1".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT suspended-doc.txt v1"), "x-amz-version-id", "suspended historical v1");
        assertStatus(
            request("PUT", "/" + SUSPEND_BUCKET, "versioning",
                "<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
                    .getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "PutBucketVersioning Suspended");

        restartContext();
    }

    @Then("DeleteObjects permanently removes the unlocked version, reports NoSuchVersion for the absent version, and reports AccessDenied for the locked version")
    public void verifyBatchDeleteObjectsOutcome() throws Exception {
        String xml = bodyStr(batchDeleteResponse);
        assertContains(xml, "<Deleted><Key>batch/unlocked.txt</Key><VersionId>" + batchUnlockedVersionId + "</VersionId>",
            "Deleted unlocked version");
        assertContains(xml, "<Code>NoSuchVersion</Code>", "Absent version error");
        assertContains(xml, "<Code>AccessDenied</Code>", "Locked version AccessDenied");

        assertStatus(
            request("GET", "/" + BUCKET + "/batch/unlocked.txt", "versionId=" + batchUnlockedVersionId, new byte[0], Map.of()),
            404, "unlocked version permanently gone");
        var stillLocked = assertStatus(
            request("GET", "/" + BUCKET + "/batch/locked.txt", "versionId=" + batchLockedVersionId, new byte[0], Map.of()),
            200, "locked version preserved");
        assertBytes("locked-v1", stillLocked.body(), "locked version bytes preserved");
    }

    @Then("PutObject while versioning is Suspended assigns versionId null while preserving historical UUID versions")
    public void verifySuspendedVersioningNullVersion() throws Exception {
        var verCfg = assertStatus(request("GET", "/" + SUSPEND_BUCKET, "versioning", new byte[0], Map.of()),
            200, "GetBucketVersioning Suspended");
        assertContains(bodyStr(verCfg), "<Status>Suspended</Status>", "Suspended status persisted");

        var putNull = assertStatus(
            request("PUT", "/" + SUSPEND_BUCKET + "/batch/suspended-doc.txt", "",
                "suspended-null-version-bytes".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PutObject while Suspended");
        assertHeaderEquals(putNull, "x-amz-version-id", "null", "Suspended PutObject versionId=null");

        // Historical UUID version still readable
        var getUuid = assertStatus(
            request("GET", "/" + SUSPEND_BUCKET + "/batch/suspended-doc.txt", "versionId=" + suspendHistoricalVersionId, new byte[0], Map.of()),
            200, "historical UUID version readable after Suspended put");
        assertBytes("locked-v1", getUuid.body(), "historical UUID bytes intact");

        // Current returns null version bytes
        var getNull = assertStatus(
            request("GET", "/" + SUSPEND_BUCKET + "/batch/suspended-doc.txt", "", new byte[0], Map.of()),
            200, "current GET returns Suspended null version");
        assertBytes("suspended-null-version-bytes", getNull.body(), "Suspended null version bytes");
    }

    @Then("DeleteBucket rejects deletion with 409 BucketNotEmpty while any object version or Delete Marker remains")
    public void verifyDeleteBucketRejectedWhileVersionsRemain() throws Exception {
        var delBucket = assertStatus(
            request("DELETE", "/" + BUCKET, "", new byte[0], Map.of()),
            409, "DeleteBucket while versions remain");
        assertContains(bodyStr(delBucket), "BucketNotEmpty", "DeleteBucket BucketNotEmpty");
    }

    // ── Helpers ──

    private void enableVersioning() throws Exception {
        assertStatus(
            request("PUT", "/" + BUCKET, "versioning",
                "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
                    .getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "PutBucketVersioning Enabled");
    }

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

    private static String requireHeader(HttpResponse<byte[]> resp, String header, String label) {
        String val = resp.headers().firstValue(header).orElse("");
        if (val.isBlank()) {
            throw new AssertionError(label + ": missing header " + header + "; headers=" + resp.headers().map());
        }
        return val;
    }

    private static void assertHeaderEquals(HttpResponse<byte[]> resp, String header, String expected, String label) {
        String actual = resp.headers().firstValue(header).orElse(null);
        if (!expected.equals(actual)) {
            throw new AssertionError(label + ": expected header " + header + "=" + expected + " but got " + actual);
        }
    }

    private static void assertBytes(String expected, byte[] actual, String label) {
        byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);
        if (!Arrays.equals(expectedBytes, actual)) {
            throw new AssertionError(label + ": expected '" + expected + "' but got '"
                + new String(actual, StandardCharsets.UTF_8) + "'");
        }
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
            try (InputStream in = S3G07ObjectVersioningSteps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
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
