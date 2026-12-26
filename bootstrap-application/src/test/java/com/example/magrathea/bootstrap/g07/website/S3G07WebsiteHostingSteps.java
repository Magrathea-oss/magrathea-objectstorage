package com.example.magrathea.bootstrap.g07.website;

import com.example.magrathea.bootstrap.MagratheaApplication;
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
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.web.reactive.function.client.WebClient;

public final class S3G07WebsiteHostingSteps {

    private static final String BUCKET = "g07-website-bucket";

    private record SimpleResponse(int statusCode, Map<String, String> headers, byte[] body) {
        String header(String name) {
            return headers.entrySet().stream()
                .filter(e -> e.getKey().equalsIgnoreCase(name))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElse("");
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

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for S3 static website hosting")
    public void startServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g07-web-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g07-web-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        webClient = WebClient.builder().build();
        startContext();
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
    }

    @When("the client uploads index.html, docs\\/index.html, errors\\/404.html, and a redirected key, applies PutBucketWebsite, and restarts the server")
    public void uploadWebsiteAssetsAndConfigure() throws Exception {
        assertStatus(request("PUT", "/" + BUCKET + "/index.html", "",
            "<html><body><h1>Magrathea Home</h1></body></html>".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT index.html");
        assertStatus(request("PUT", "/" + BUCKET + "/docs/index.html", "",
            "<html><body><h1>Docs Index</h1></body></html>".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT docs/index.html");
        assertStatus(request("PUT", "/" + BUCKET + "/errors/404.html", "",
            "<html><body><h1>Custom 404 Page</h1></body></html>".getBytes(StandardCharsets.UTF_8), Map.of()),
            200, "PUT errors/404.html");
        assertStatus(request("PUT", "/" + BUCKET + "/old-page.html", "",
            "moved".getBytes(StandardCharsets.UTF_8),
            Map.of("x-amz-website-redirect-location", "/docs/")),
            200, "PUT old-page.html with redirect");

        String websiteXml = "<WebsiteConfiguration>"
            + "<IndexDocument><Suffix>index.html</Suffix></IndexDocument>"
            + "<ErrorDocument><Key>errors/404.html</Key></ErrorDocument>"
            + "</WebsiteConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "website",
            websiteXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutBucketWebsite");

        restartContext();
    }

    @Then("GET and HEAD on root, subdirectory, virtual-hosted endpoint, object redirect, and missing keys serve exact stored HTML, 302\\/301 redirects, and 404 ErrorDocument")
    public void verifyWebsiteServingAfterRestart() throws Exception {
        // Root path-hosted GET
        var rootGet = assertStatus(request("GET", "/_website/" + BUCKET + "/", "", new byte[0], Map.of()),
            200, "GET /_website/{bucket}/");
        assertContains(bodyStr(rootGet), "<h1>Magrathea Home</h1>", "root index HTML");
        assertContains(rootGet.header("Content-Type"), "text/html", "root Content-Type");

        // Root HEAD
        var rootHead = assertStatus(request("HEAD", "/_website/" + BUCKET, "", new byte[0], Map.of()),
            200, "HEAD /_website/{bucket}");
        assertContains(rootHead.header("Content-Type"), "text/html", "HEAD Content-Type");

        // Virtual-hosted endpoint ({bucket}.s3-website.local)
        var vhostGet = assertStatus(request("GET", "/", "", new byte[0],
            Map.of("Host", BUCKET + ".s3-website.local")),
            200, "Virtual-hosted GET /");
        assertContains(bodyStr(vhostGet), "<h1>Magrathea Home</h1>", "vhost root index HTML");

        // Subdirectory without trailing slash -> 302 redirect to /docs/
        var dirRedirect = assertStatus(request("GET", "/_website/" + BUCKET + "/docs", "", new byte[0], Map.of()),
            302, "GET /_website/{bucket}/docs redirect");
        assertEquals("/_website/" + BUCKET + "/docs/",
            dirRedirect.header("Location"), "docs trailing slash redirect");

        // Subdirectory with trailing slash -> 200 docs/index.html
        var docsGet = assertStatus(request("GET", "/_website/" + BUCKET + "/docs/", "", new byte[0], Map.of()),
            200, "GET /_website/{bucket}/docs/");
        assertContains(bodyStr(docsGet), "<h1>Docs Index</h1>", "docs index HTML");

        // Object-level x-amz-website-redirect-location -> 301
        var objRedirect = assertStatus(request("GET", "/_website/" + BUCKET + "/old-page.html", "", new byte[0], Map.of()),
            301, "Object-level website redirect");
        assertEquals("/docs/", objRedirect.header("Location"), "object redirect Location");

        // Missing key -> 404 serving REAL stored errors/404.html bytes!
        var notFound = assertStatus(request("GET", "/_website/" + BUCKET + "/does-not-exist.html", "", new byte[0], Map.of()),
            404, "Missing key ErrorDocument");
        assertContains(bodyStr(notFound), "<h1>Custom 404 Page</h1>", "real stored 404 HTML");
        assertContains(notFound.header("Content-Type"), "text/html", "404 Content-Type");
    }

    @Then("after DeleteBucketWebsite the website endpoint returns 404 NoSuchWebsiteConfiguration")
    public void verifyDeleteBucketWebsiteDisablesServing() throws Exception {
        assertStatus(request("DELETE", "/" + BUCKET, "website", new byte[0], Map.of()),
            204, "DeleteBucketWebsite");
        var resp = assertStatus(request("GET", "/_website/" + BUCKET + "/", "", new byte[0], Map.of()),
            404, "Website disabled after DeleteBucketWebsite");
        assertContains(bodyStr(resp), "NoSuchWebsiteConfiguration", "NoSuchWebsiteConfiguration message");
    }

    @When("the client configures RedirectAllRequestsTo host {string} with protocol {string} via PutBucketWebsite and restarts the server")
    public void configureRedirectAllAndRestart(String host, String protocol) throws Exception {
        String xml = "<WebsiteConfiguration><RedirectAllRequestsTo>"
            + "<HostName>" + host + "</HostName>"
            + "<Protocol>" + protocol + "</Protocol>"
            + "</RedirectAllRequestsTo></WebsiteConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "website",
            xml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutBucketWebsite RedirectAllRequestsTo");
        restartContext();
    }

    @Then("GET and HEAD on both path-hosted and virtual-hosted website endpoints return 301 Moved Permanently to {string}")
    public void verifyRedirectAllEndpoints(String expectedOrigin) throws Exception {
        var pathResp = assertStatus(request("GET", "/_website/" + BUCKET + "/guide/intro.html", "", new byte[0], Map.of()),
            301, "Path-hosted RedirectAllRequestsTo");
        assertEquals(expectedOrigin + "/guide/intro.html",
            pathResp.header("Location"), "Path-hosted 301 Location");

        var vhostResp = assertStatus(request("HEAD", "/guide/intro.html", "", new byte[0],
            Map.of("Host", BUCKET + ".s3-website.local")),
            301, "Virtual-hosted HEAD RedirectAllRequestsTo");
        assertEquals(expectedOrigin + "/guide/intro.html",
            vhostResp.header("Location"), "Virtual-hosted 301 Location");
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

    private static void assertEquals(String expected, String actual, String label) {
        if (!expected.equals(actual)) {
            throw new AssertionError(label + ": expected '" + expected + "' but got '" + actual + "'");
        }
    }

    private static void assertContains(String actual, String expected, String label) {
        if (actual == null || !actual.contains(expected)) {
            throw new AssertionError(label + ": expected '" + expected + "' in: " + actual);
        }
    }

    private static String bodyStr(SimpleResponse resp) {
        return resp.body() == null ? "" : new String(resp.body(), StandardCharsets.UTF_8);
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files) throws IOException {
        Path outDir = root.resolve(resourceDir);
        Files.createDirectories(outDir);
        for (String name : files) {
            try (InputStream in = S3G07WebsiteHostingSteps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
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
