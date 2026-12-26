package com.example.magrathea.bootstrap.g07.copy;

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
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

public final class S3G07ConditionalCopySteps {

    private static final String BUCKET = "g07-cond-copy-bucket";

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    private String sourceEtag;
    private String version1Id;
    private String deleteMarkerVersionId;
    private HttpResponse<byte[]> copyV1Resp;
    private HttpResponse<byte[]> partCopyV1Resp;
    private HttpResponse<byte[]> copyDmResp;
    private HttpResponse<byte[]> copyMissingVerResp;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for conditional copy verification")
    public void startServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g07-copy-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g07-copy-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext();
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    // ── Scenario 1: Conditional CopyObject (FAIL + PASS + malformed date + restart) ──

    @When("the client tests failing and succeeding CopyObject conditions \\(if-match, if-none-match, if-modified-since, if-unmodified-since, and malformed date) and restarts the server")
    public void testCopyObjectConditionsAndRestart() throws Exception {
        var putSrc = assertStatus(
            request("PUT", "/" + BUCKET + "/src.txt", "", "source-payload-cond".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT src.txt");
        sourceEtag = requireHeader(putSrc, "ETag", "src ETag");

        assertStatus(
            request("PUT", "/" + BUCKET + "/dst-fail.txt", "", "keep-me-intact".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT dst-fail.txt");

        // 4 failing conditions -> 412 PreconditionFailed
        assertPreconditionFailed(request("PUT", "/" + BUCKET + "/dst-fail.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-match", "\"00000000000000000000000000000000\"")),
            "CopyObject if-match fail");
        assertPreconditionFailed(request("PUT", "/" + BUCKET + "/dst-fail.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-none-match", sourceEtag)),
            "CopyObject if-none-match fail");
        assertPreconditionFailed(request("PUT", "/" + BUCKET + "/dst-fail.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-modified-since", "2099-01-01T00:00:00Z")),
            "CopyObject if-modified-since fail");
        assertPreconditionFailed(request("PUT", "/" + BUCKET + "/dst-fail.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-unmodified-since", "2020-01-01T00:00:00Z")),
            "CopyObject if-unmodified-since fail");

        // Malformed date -> 400 InvalidArgument
        var badDate = assertStatus(request("PUT", "/" + BUCKET + "/dst-fail.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-modified-since", "not-a-valid-date")),
            400, "CopyObject malformed date");
        assertContains(bodyStr(badDate), "InvalidArgument", "malformed date error code");

        // 4 satisfied conditions -> 200 OK
        assertStatus(request("PUT", "/" + BUCKET + "/dst-if-match.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-match", sourceEtag)),
            200, "CopyObject if-match pass");
        assertStatus(request("PUT", "/" + BUCKET + "/dst-if-none-match.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-none-match", "\"ffffffffffffffffffffffffffffffff\"")),
            200, "CopyObject if-none-match pass");
        assertStatus(request("PUT", "/" + BUCKET + "/dst-if-mod.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-modified-since", "2020-01-01T00:00:00Z")),
            200, "CopyObject if-modified-since pass");
        assertStatus(request("PUT", "/" + BUCKET + "/dst-if-unmod.txt", "", new byte[0],
            Map.of("x-amz-copy-source", "/" + BUCKET + "/src.txt",
                   "x-amz-copy-source-if-unmodified-since", "2099-01-01T00:00:00Z")),
            200, "CopyObject if-unmodified-since pass");

        restartContext();
    }

    @Then("every failing condition returns 412 PreconditionFailed without modifying the destination and malformed dates return 400 InvalidArgument")
    public void verifyFailingDestinationIntact() throws Exception {
        var intact = assertStatus(request("GET", "/" + BUCKET + "/dst-fail.txt", "", new byte[0], Map.of()),
            200, "GET dst-fail.txt after restart");
        assertBytes("keep-me-intact", intact.body(), "dst-fail.txt unchanged");
    }

    @Then("every satisfied condition copies the exact source bytes and survives server restart")
    public void verifySatisfiedCopiesSurvivedRestart() throws Exception {
        for (String key : List.of("dst-if-match.txt", "dst-if-none-match.txt", "dst-if-mod.txt", "dst-if-unmod.txt")) {
            var resp = assertStatus(request("GET", "/" + BUCKET + "/" + key, "", new byte[0], Map.of()),
                200, "GET " + key);
            assertBytes("source-payload-cond", resp.body(), key + " body");
        }
    }

    // ── Scenario 2: Conditional UploadPartCopy ──

    @When("the client tests failing and succeeding UploadPartCopy conditions, completes the multipart upload, and restarts the server")
    public void testUploadPartCopyConditionsAndRestart() throws Exception {
        var putSrc = assertStatus(
            request("PUT", "/" + BUCKET + "/mp-src.txt", "", "copied-part-bytes".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT mp-src.txt");
        sourceEtag = requireHeader(putSrc, "ETag", "mp-src ETag");

        var init = assertStatus(request("POST", "/" + BUCKET + "/mp-target.txt", "uploads", new byte[0], Map.of()),
            200, "CreateMultipartUpload");
        String uploadId = extractXml(bodyStr(init), "UploadId");

        // Upload part 1 initial bytes
        var p1 = assertStatus(
            request("PUT", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId + "&partNumber=1",
                "original-part-1|".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "UploadPart 1");
        String p1Etag = requireHeader(p1, "ETag", "part 1 ETag");

        // 4 failing UploadPartCopy conditions against part 1 -> must NOT replace part 1
        assertPreconditionFailed(
            request("PUT", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId + "&partNumber=1", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/mp-src.txt",
                       "x-amz-copy-source-if-match", "\"bad-etag\"")),
            "UploadPartCopy if-match fail");
        assertPreconditionFailed(
            request("PUT", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId + "&partNumber=1", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/mp-src.txt",
                       "x-amz-copy-source-if-none-match", sourceEtag)),
            "UploadPartCopy if-none-match fail");
        assertPreconditionFailed(
            request("PUT", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId + "&partNumber=1", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/mp-src.txt",
                       "x-amz-copy-source-if-modified-since", "2099-01-01T00:00:00Z")),
            "UploadPartCopy if-modified-since fail");
        assertPreconditionFailed(
            request("PUT", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId + "&partNumber=1", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/mp-src.txt",
                       "x-amz-copy-source-if-unmodified-since", "2020-01-01T00:00:00Z")),
            "UploadPartCopy if-unmodified-since fail");

        // Satisfied UploadPartCopy condition for part 2
        var p2 = assertStatus(
            request("PUT", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId + "&partNumber=2", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/mp-src.txt",
                       "x-amz-copy-source-if-match", sourceEtag)),
            200, "UploadPartCopy part 2 pass");
        String p2Etag = requireHeader(p2, "ETag", "part 2 ETag");

        String completeXml = "<CompleteMultipartUpload>"
            + "<Part><PartNumber>1</PartNumber><ETag>" + p1Etag + "</ETag></Part>"
            + "<Part><PartNumber>2</PartNumber><ETag>" + p2Etag + "</ETag></Part>"
            + "</CompleteMultipartUpload>";
        assertStatus(
            request("POST", "/" + BUCKET + "/mp-target.txt", "uploadId=" + uploadId,
                completeXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "CompleteMultipartUpload");

        restartContext();
    }

    @Then("failing conditions return 412 PreconditionFailed leaving the previous part intact while satisfied conditions copy the part and assemble exact bytes after restart")
    public void verifyMultipartAssembledAfterRestart() throws Exception {
        var resp = assertStatus(request("GET", "/" + BUCKET + "/mp-target.txt", "", new byte[0], Map.of()),
            200, "GET mp-target.txt after restart");
        assertBytes("original-part-1|copied-part-bytes", resp.body(), "assembled multipart bytes");
    }

    // ── Scenario 3: CopyObject & UploadPartCopy with ?versionId=<v> ──

    @When("the client enables versioning, writes two versions and a Delete Marker, copies version 1 via CopyObject and UploadPartCopy, and restarts the server")
    public void testVersionedCopySourceAndRestart() throws Exception {
        assertStatus(
            request("PUT", "/" + BUCKET, "versioning",
                "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/xml")),
            200, "Enable versioning");

        var put1 = assertStatus(
            request("PUT", "/" + BUCKET + "/hist/item.txt", "", "historical-v1-content".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT hist/item.txt v1");
        version1Id = requireHeader(put1, "x-amz-version-id", "v1 id");

        assertStatus(
            request("PUT", "/" + BUCKET + "/hist/item.txt", "", "newer-v2-content".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT hist/item.txt v2");

        var del = assertStatus(
            request("DELETE", "/" + BUCKET + "/hist/item.txt", "", new byte[0], Map.of()),
            204, "Create Delete Marker");
        deleteMarkerVersionId = requireHeader(del, "x-amz-version-id", "DM id");

        // CopyObject from historical v1 (even under Delete Marker!)
        copyV1Resp = assertStatus(
            request("PUT", "/" + BUCKET + "/copied/from-v1.txt", "", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/hist/item.txt?versionId=" + version1Id)),
            200, "CopyObject ?versionId=v1");

        // UploadPartCopy from historical v1
        var init = assertStatus(request("POST", "/" + BUCKET + "/copied/mp-from-v1.txt", "uploads", new byte[0], Map.of()),
            200, "CreateMultipartUpload versioned");
        String uploadId = extractXml(bodyStr(init), "UploadId");
        partCopyV1Resp = assertStatus(
            request("PUT", "/" + BUCKET + "/copied/mp-from-v1.txt", "uploadId=" + uploadId + "&partNumber=1", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/hist/item.txt?versionId=" + version1Id)),
            200, "UploadPartCopy ?versionId=v1");
        String p1Etag = requireHeader(partCopyV1Resp, "ETag", "versioned part 1 ETag");
        String completeXml = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>"
            + p1Etag + "</ETag></Part></CompleteMultipartUpload>";
        assertStatus(
            request("POST", "/" + BUCKET + "/copied/mp-from-v1.txt", "uploadId=" + uploadId,
                completeXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "CompleteMultipartUpload versioned");

        // Negative cases: Delete Marker -> 400 InvalidRequest, unknown versionId -> 404 NoSuchVersion
        copyDmResp = assertStatus(
            request("PUT", "/" + BUCKET + "/copied/bad-dm.txt", "", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/hist/item.txt?versionId=" + deleteMarkerVersionId)),
            400, "CopyObject Delete Marker");
        copyMissingVerResp = assertStatus(
            request("PUT", "/" + BUCKET + "/copied/bad-ver.txt", "", new byte[0],
                Map.of("x-amz-copy-source", "/" + BUCKET + "/hist/item.txt?versionId=missing-v404")),
            404, "CopyObject unknown versionId");

        restartContext();
    }

    @Then("both version-targeted copies emit x-amz-copy-source-version-id and persist exact version 1 bytes across restart")
    public void verifyVersionedCopiesSurvivedRestart() throws Exception {
        assertHeaderEquals(copyV1Resp, "x-amz-copy-source-version-id", version1Id, "CopyObject copy-source-version-id");
        assertHeaderEquals(partCopyV1Resp, "x-amz-copy-source-version-id", version1Id, "UploadPartCopy copy-source-version-id");

        var getCopy = assertStatus(request("GET", "/" + BUCKET + "/copied/from-v1.txt", "", new byte[0], Map.of()),
            200, "GET copied/from-v1.txt after restart");
        assertBytes("historical-v1-content", getCopy.body(), "CopyObject v1 bytes");

        var getMp = assertStatus(request("GET", "/" + BUCKET + "/copied/mp-from-v1.txt", "", new byte[0], Map.of()),
            200, "GET copied/mp-from-v1.txt after restart");
        assertBytes("historical-v1-content", getMp.body(), "UploadPartCopy v1 bytes");
    }

    @Then("copying a Delete Marker fails with 400 InvalidRequest while copying an unknown versionId fails with 404 NoSuchVersion")
    public void verifyVersionedCopyNegativeOutcomes() {
        assertContains(bodyStr(copyDmResp), "InvalidRequest", "Delete Marker copy error");
        assertContains(bodyStr(copyMissingVerResp), "NoSuchVersion", "Unknown versionId copy error");
    }

    // ── Helpers ──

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

    private static void assertPreconditionFailed(HttpResponse<byte[]> resp, String label) {
        assertStatus(resp, 412, label);
        assertContains(bodyStr(resp), "PreconditionFailed", label + " error code");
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

    private static String extractXml(String xml, String tag) {
        Matcher m = Pattern.compile("<" + tag + ">(.*?)</" + tag + ">").matcher(xml);
        if (!m.find()) {
            throw new AssertionError("Missing <" + tag + "> in: " + xml);
        }
        return m.group(1);
    }

    private static String bodyStr(HttpResponse<byte[]> resp) {
        return resp.body() == null ? "" : new String(resp.body(), StandardCharsets.UTF_8);
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files) throws IOException {
        Path outDir = root.resolve(resourceDir);
        Files.createDirectories(outDir);
        for (String name : files) {
            try (InputStream in = S3G07ConditionalCopySteps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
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
