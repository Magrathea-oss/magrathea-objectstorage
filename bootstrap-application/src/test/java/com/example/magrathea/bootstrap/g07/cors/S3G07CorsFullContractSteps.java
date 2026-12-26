package com.example.magrathea.bootstrap.g07.cors;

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

public final class S3G07CorsFullContractSteps {

    private static final String BUCKET = "g07-cors-contract-bucket";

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

    @After
    public void cleanup() throws IOException {
        stopContext();
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server for full S3 CORS verification")
    public void startServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g07-cors-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g07-cors-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        webClient = WebClient.builder().build();
        startContext();
        assertStatus(request("PUT", "/" + BUCKET, "", new byte[0], Map.of()), 200, "CreateBucket");
        assertStatus(request("PUT", "/" + BUCKET + "/records/cors.txt", "",
            "cors-contract-payload".getBytes(StandardCharsets.UTF_8), Map.of()), 200, "PUT records/cors.txt");
    }

    @When("the client installs ordered explicit, subdomain-wildcard, and global-wildcard CORS rules covering all five S3 methods and restarts the server")
    public void installOrderedCorsRulesAndRestart() throws Exception {
        String corsXml = "<CORSConfiguration>"
            + "<CORSRule>"
            + "  <ID>explicit-full-rule</ID>"
            + "  <AllowedOrigin>https://console.example.com</AllowedOrigin>"
            + "  <AllowedMethod>GET</AllowedMethod>"
            + "  <AllowedMethod>PUT</AllowedMethod>"
            + "  <AllowedMethod>HEAD</AllowedMethod>"
            + "  <AllowedMethod>POST</AllowedMethod>"
            + "  <AllowedMethod>DELETE</AllowedMethod>"
            + "  <AllowedHeader>Authorization</AllowedHeader>"
            + "  <AllowedHeader>Content-Type</AllowedHeader>"
            + "  <AllowedHeader>x-amz-*</AllowedHeader>"
            + "  <ExposeHeader>ETag</ExposeHeader>"
            + "  <ExposeHeader>x-amz-version-id</ExposeHeader>"
            + "  <MaxAgeSeconds>600</MaxAgeSeconds>"
            + "</CORSRule>"
            + "<CORSRule>"
            + "  <ID>subdomain-read-rule</ID>"
            + "  <AllowedOrigin>https://*.apps.example.org</AllowedOrigin>"
            + "  <AllowedMethod>GET</AllowedMethod>"
            + "  <AllowedMethod>HEAD</AllowedMethod>"
            + "  <AllowedHeader>Authorization</AllowedHeader>"
            + "  <ExposeHeader>ETag</ExposeHeader>"
            + "  <MaxAgeSeconds>300</MaxAgeSeconds>"
            + "</CORSRule>"
            + "<CORSRule>"
            + "  <ID>public-wildcard-read</ID>"
            + "  <AllowedOrigin>*</AllowedOrigin>"
            + "  <AllowedMethod>GET</AllowedMethod>"
            + "  <ExposeHeader>ETag</ExposeHeader>"
            + "  <MaxAgeSeconds>120</MaxAgeSeconds>"
            + "</CORSRule>"
            + "</CORSConfiguration>";
        assertStatus(request("PUT", "/" + BUCKET, "cors",
            corsXml.getBytes(StandardCharsets.UTF_8), Map.of("Content-Type", "application/xml")),
            200, "PutBucketCors");
        restartContext();
    }

    @Then("GetBucketCors returns the exact persisted ordered rules after restart")
    public void verifyGetBucketCorsAfterRestart() {
        var resp = assertStatus(request("GET", "/" + BUCKET, "cors", new byte[0], Map.of()),
            200, "GetBucketCors after restart");
        String xml = bodyStr(resp);
        int idx1 = xml.indexOf("explicit-full-rule");
        int idx2 = xml.indexOf("subdomain-read-rule");
        int idx3 = xml.indexOf("public-wildcard-read");
        if (idx1 < 0 || idx2 < 0 || idx3 < 0 || !(idx1 < idx2 && idx2 < idx3)) {
            throw new AssertionError("CORS rules must persist in exact order: " + xml);
        }
    }

    @Then("preflight and actual exchanges verify all five methods, documented multi-header S3 requests, credentialed origins, wildcard non-credentialed origins, and denied origins without leaking permission headers")
    public void verifyCompleteCorsContract() {
        // 1. All 5 S3 methods + multi-header S3 request headers on explicit origin -> credentials true
        for (String method : List.of("GET", "PUT", "HEAD", "POST", "DELETE")) {
            var preflight = assertStatus(request("OPTIONS", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
                Map.of("Origin", "https://console.example.com",
                       "Access-Control-Request-Method", method,
                       "Access-Control-Request-Headers", "Authorization, Content-Type, x-amz-date, x-amz-content-sha256, x-amz-meta-trace")),
                200, "Preflight explicit " + method);
            assertEq("https://console.example.com", preflight.header("Access-Control-Allow-Origin"), "explicit ACAO");
            assertEq("true", preflight.header("Access-Control-Allow-Credentials"), "explicit ACAC");
            assertEq("600", preflight.header("Access-Control-Max-Age"), "explicit MaxAge");
            assertContains(preflight.header("Access-Control-Allow-Headers"), "x-amz-date", "echoed x-amz-date");
            assertContains(preflight.header("Access-Control-Expose-Headers"), "x-amz-version-id", "exposed header");
            assertContains(preflight.header("Vary"), "Origin", "preflight Vary Origin");
            assertContains(preflight.header("Vary"), "Access-Control-Request-Method", "preflight Vary Method");
            assertContains(preflight.header("Vary"), "Access-Control-Request-Headers", "preflight Vary Headers");
        }

        // Actual GET from explicit origin
        var actualExplicit = assertStatus(request("GET", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://console.example.com")), 200, "Actual GET explicit");
        assertEq("https://console.example.com", actualExplicit.header("Access-Control-Allow-Origin"), "actual explicit ACAO");
        assertEq("true", actualExplicit.header("Access-Control-Allow-Credentials"), "actual explicit ACAC");
        assertContains(actualExplicit.header("Vary"), "Origin", "actual Vary Origin");

        // 2. Subdomain wildcard origin -> exact origin + credentials true; disallowed method PUT -> 403
        var subPreflight = assertStatus(request("OPTIONS", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://portal.apps.example.org",
                   "Access-Control-Request-Method", "GET",
                   "Access-Control-Request-Headers", "Authorization")),
            200, "Subdomain preflight GET");
        assertEq("https://portal.apps.example.org", subPreflight.header("Access-Control-Allow-Origin"), "subdomain ACAO");
        assertEq("true", subPreflight.header("Access-Control-Allow-Credentials"), "subdomain ACAC");

        var subDenied = assertStatus(request("OPTIONS", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://portal.apps.example.org",
                   "Access-Control-Request-Method", "DELETE")),
            403, "Subdomain denied DELETE");
        assertNullHeader(subDenied, "Access-Control-Allow-Origin", "denied must omit ACAO");
        assertNullHeader(subDenied, "Access-Control-Allow-Credentials", "denied must omit ACAC");

        // 3. Global wildcard origin -> ACAO: * and Access-Control-Allow-Credentials MUST BE ABSENT!
        var wildPreflight = assertStatus(request("OPTIONS", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://third-party.example.net",
                   "Access-Control-Request-Method", "GET")),
            200, "Wildcard preflight GET");
        assertEq("*", wildPreflight.header("Access-Control-Allow-Origin"), "wildcard ACAO");
        assertNullHeader(wildPreflight, "Access-Control-Allow-Credentials", "wildcard must NEVER grant credentials");

        var wildActual = assertStatus(request("GET", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://third-party.example.net")),
            200, "Wildcard actual GET");
        assertEq("*", wildActual.header("Access-Control-Allow-Origin"), "wildcard actual ACAO");
        assertNullHeader(wildActual, "Access-Control-Allow-Credentials", "wildcard actual must NEVER grant credentials");

        // 4. Denied method on unrelated origin (PUT not allowed by wildcard rule) -> 403, no ACAO
        var wildDeniedPut = assertStatus(request("OPTIONS", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://third-party.example.net",
                   "Access-Control-Request-Method", "PUT")),
            403, "Wildcard denied PUT");
        assertNullHeader(wildDeniedPut, "Access-Control-Allow-Origin", "denied PUT must omit ACAO");
        assertContains(bodyStr(wildDeniedPut), "AccessForbidden", "denied PUT error code");

        // 5. Disallowed request header on explicit rule -> 403, no ACAO
        var badHeader = assertStatus(request("OPTIONS", "/" + BUCKET + "/records/cors.txt", "", new byte[0],
            Map.of("Origin", "https://console.example.com",
                   "Access-Control-Request-Method", "GET",
                   "Access-Control-Request-Headers", "X-Forbidden-Custom-Header")),
            403, "Denied custom request header");
        assertNullHeader(badHeader, "Access-Control-Allow-Origin", "denied header must omit ACAO");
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

    private static void assertEq(String expected, String actual, String label) {
        if (!expected.equals(actual)) {
            throw new AssertionError(label + ": expected '" + expected + "' but got '" + actual + "'");
        }
    }

    private static void assertNullHeader(SimpleResponse resp, String header, String label) {
        if (resp.header(header) != null) {
            throw new AssertionError(label + ": expected header " + header + " to be absent, got '" + resp.header(header) + "'");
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
            try (InputStream in = S3G07CorsFullContractSteps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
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
