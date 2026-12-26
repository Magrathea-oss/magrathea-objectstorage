package com.example.magrathea.bootstrap.g07.lifecycle;

import com.example.magrathea.bootstrap.LocalS3VersionedLifecycleTask;
import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.bootstrap.SystemHealthTask;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.scheduler.Schedulers;

public final class S3G07VersionedLifecycleSteps {

    private static final String BUCKET = "g07-ver-lifecycle-bucket";

    private record SimpleResponse(int statusCode, Map<String, String> headers, byte[] body) {
        String header(String name) {
            return headers.entrySet().stream()
                .filter(e -> e.getKey().equalsIgnoreCase(name))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElse(null);
        }
    }

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private WebClient webClient;
    private Instant currentClock = Instant.parse("2027-01-10T12:00:00Z");

    private String v1Id;
    private String v2Id;
    private String multipartUploadId;

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for versioned lifecycle enforcement at UTC clock {string}")
    public void startServerAtClock(String isoInstant) throws Exception {
        currentClock = Instant.parse(isoInstant);
        tempRoot = Files.createTempDirectory("magrathea-g07-vlife-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g07-vlife-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        webClient = WebClient.builder().build();
        startContext();
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    @When("the client enables versioning, uploads v1 and v2 of {string}, initiates a multipart upload for {string}, configures lifecycle rules \\(Expiration Days, NoncurrentVersionExpiration, ExpiredObjectDeleteMarker, AbortIncompleteMultipartUpload), and restarts with UTC clock advanced by {int} days")
    public void setupVersionedObjectsAndAdvanceClock(String key, String mpKey, int days) throws Exception {
        assertStatus(request("PUT", "/" + BUCKET, "versioning",
            "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".getBytes(StandardCharsets.UTF_8),
            Map.of("Content-Type", "application/xml")), 200, "Enable versioning");

        var p1 = assertStatus(request("PUT", "/" + BUCKET + "/" + key, "",
            "log-v1".getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PUT v1");
        v1Id = p1.header("x-amz-version-id");
        if (v1Id == null || v1Id.isBlank()) throw new AssertionError("Missing v1 versionId");

        // Write v2 (so v1 becomes noncurrent at currentClock)
        var p2 = assertStatus(request("PUT", "/" + BUCKET + "/" + key, "",
            "log-v2".getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PUT v2");
        v2Id = p2.header("x-amz-version-id");
        if (v2Id == null || v2Id.isBlank()) throw new AssertionError("Missing v2 versionId");

        // Initiate multipart upload
        var initMp = assertStatus(request("POST", "/" + BUCKET + "/" + mpKey, "uploads", new byte[0], Map.of()),
            200, "CreateMultipartUpload");
        multipartUploadId = extractXml(bodyStr(initMp), "UploadId");

        // Configure lifecycle rules for prefix "logs/"
        String lifecycleXml = "<LifecycleConfiguration>"
            + "<Rule>"
            + "  <ID>logs-full-versioned-rule</ID>"
            + "  <Status>Enabled</Status>"
            + "  <Filter><Prefix>logs/</Prefix></Filter>"
            + "  <Expiration><Days>1</Days></Expiration>"
            + "  <NoncurrentVersionExpiration><NoncurrentDays>1</NoncurrentDays></NoncurrentVersionExpiration>"
            + "  <AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation></AbortIncompleteMultipartUpload>"
            + "</Rule>"
            + "<Rule>"
            + "  <ID>logs-cleanup-dm</ID>"
            + "  <Status>Enabled</Status>"
            + "  <Filter><Prefix>logs/</Prefix></Filter>"
            + "  <Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>"
            + "</Rule>"
            + "</LifecycleConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "lifecycle",
            lifecycleXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutBucketLifecycleConfiguration");

        // Advance clock by requested days and perform full restart
        currentClock = currentClock.plus(Duration.ofDays(days));
        restartContext();
    }

    @Then("the first versioned lifecycle pass permanently expires v1, inserts a Delete Marker for current v2, and aborts the stale multipart upload")
    public void verifyFirstVersionedLifecyclePass() {
        runVersionedLifecyclePass();

        // v1 should be permanently expired (404 NoSuchVersion)
        assertStatus(request("GET", "/" + BUCKET + "/logs/app.log", "versionId=" + v1Id, new byte[0], Map.of()),
            404, "v1 permanently expired");

        // Current key should now have a Delete Marker (404 + x-amz-delete-marker: true)
        var curGet = assertStatus(request("GET", "/" + BUCKET + "/logs/app.log", "", new byte[0], Map.of()),
            404, "current key hidden by lifecycle Delete Marker");
        if (!"true".equals(curGet.header("x-amz-delete-marker"))) {
            throw new AssertionError("Expected x-amz-delete-marker: true, headers=" + curGet.headers());
        }

        // v2 is now noncurrent and still readable by versionId!
        var getV2 = assertStatus(request("GET", "/" + BUCKET + "/logs/app.log", "versionId=" + v2Id, new byte[0], Map.of()),
            200, "noncurrent v2 still readable before its NoncurrentDays");
        if (!"log-v2".equals(bodyStr(getV2))) {
            throw new AssertionError("Expected log-v2, got " + bodyStr(getV2));
        }

        // Stale multipart upload must have been aborted (ListMultipartUploads omits it)
        var listMp = assertStatus(request("GET", "/" + BUCKET, "uploads", new byte[0], Map.of()),
            200, "ListMultipartUploads after abort");
        if (bodyStr(listMp).contains(multipartUploadId)) {
            throw new AssertionError("Expired multipart upload should have been aborted: " + bodyStr(listMp));
        }
    }

    @Then("a subsequent pass after advancing {int} more days expires noncurrent v2 and then removes the sole-remaining ExpiredObjectDeleteMarker")
    public void verifySubsequentPassesCleanV2AndSoleDeleteMarker(int moreDays) {
        // Advance clock past the Delete Marker's timestamp and restart with new clock
        currentClock = currentClock.plus(Duration.ofDays(moreDays + 5));
        restartContext();
        // Pass 2: removes noncurrent v2, leaving ONLY the Delete Marker
        runVersionedLifecyclePass();
        assertStatus(request("GET", "/" + BUCKET + "/logs/app.log", "versionId=" + v2Id, new byte[0], Map.of()),
            404, "v2 permanently expired");

        // Pass 3: removes the sole-remaining ExpiredObjectDeleteMarker
        runVersionedLifecyclePass();

        var versions = assertStatus(request("GET", "/" + BUCKET, "versions", new byte[0], Map.of()),
            200, "ListObjectVersions after full cleanup");
        if (bodyStr(versions).contains("logs/app.log")) {
            throw new AssertionError("All versions and sole Delete Marker should have been removed: " + bodyStr(versions));
        }
    }

    private void runVersionedLifecyclePass() {
        LocalS3VersionedLifecycleTask task = activeContext.getBean(LocalS3VersionedLifecycleTask.class);
        Instant now = currentClock;
        SystemHealthTask.Context ctx = new SystemHealthTask.Context(
            now, now, now.plusSeconds(60), Schedulers.boundedElastic(),
            100, 100, 100, 1024L * 1024L, () -> false);
        SystemHealthTask.Result res = task.run(ctx).block();
        if (res == null || !"COMPLETED".equals(res.outcome())) {
            throw new AssertionError("Versioned lifecycle task did not complete cleanly: " + res);
        }
    }

    private void startContext() {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
                .profiles("storage-engine")
                .properties(
                        "server.port=0",
                        "admin.server.port=0",
                        "magrathea.object-store.backend=storage-engine",
                        "magrathea.acceptance.object-clock=" + currentClock.toString(),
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

    private SimpleResponse request(String method, String path, String query, byte[] body, Map<String, String> headers) {
        URI uri = URI.create("http://127.0.0.1:" + activePort + path + (query == null || query.isEmpty() ? "" : "?" + query));
        WebClient.RequestBodySpec spec = webClient.method(HttpMethod.valueOf(method)).uri(uri);
        headers.forEach(spec::header);
        WebClient.RequestHeadersSpec<?> ready = (body == null || body.length == 0) ? spec : spec.bodyValue(body);
        return ready.exchangeToMono(resp -> resp.bodyToMono(byte[].class)
                .defaultIfEmpty(new byte[0])
                .map(bytes -> new SimpleResponse(
                    resp.statusCode().value(),
                    resp.headers().asHttpHeaders().toSingleValueMap(),
                    bytes)))
            .block();
    }

    private static SimpleResponse assertStatus(SimpleResponse resp, int expected, String label) {
        if (resp.statusCode() != expected) {
            throw new AssertionError(label + ": expected HTTP " + expected + " but got " + resp.statusCode() + " body=" + bodyStr(resp));
        }
        return resp;
    }

    private static String extractXml(String xml, String tag) {
        Matcher m = Pattern.compile("<" + tag + ">(.*?)</" + tag + ">").matcher(xml);
        if (!m.find()) throw new AssertionError("Missing <" + tag + "> in: " + xml);
        return m.group(1);
    }

    private static String bodyStr(SimpleResponse resp) {
        return resp.body() == null ? "" : new String(resp.body(), StandardCharsets.UTF_8);
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files) throws IOException {
        Path outDir = root.resolve(resourceDir);
        Files.createDirectories(outDir);
        for (String name : files) {
            try (InputStream in = S3G07VersionedLifecycleSteps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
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
