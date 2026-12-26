package com.example.magrathea.bootstrap.g10;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.webdav.BoundedSpnegoAuthenticator;
import com.example.magrathea.webdav.SpnegoTokenVerifier;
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
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import works.magrathea.security.ports.BoundedExecutionStats;

public final class WebDavG10Steps {

    private static final String REGION = "us-east-1";
    private static final String ACCESS_KEY = "AKIAG10WEBDAVKEY";
    private static final String SECRET_KEY = "g10-webdav-secret-signing-value";
    private static final String PRINCIPAL = "alice";
    private static final String BUCKET = "g10-shared-bucket";
    private static final String OTHER_BUCKET = "g10-other-bucket";
    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
            DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC);

    private Path tempRoot;
    private Path catalogRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private ConfigurableApplicationContext activeContext;
    private int activePort;
    private HttpClient httpClient;

    private CurlResult plaintextBasicResult;
    private byte[] webdavPayload;
    private byte[] s3Payload;

    @After
    public void cleanup() throws IOException {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server with SigV4 security, WebDAV, Protected Basic, and bounded reactive SPNEGO enabled")
    public void startLiveServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g10-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g10-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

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
                        "s3.security.enabled=true",
                        "s3.security.region=" + REGION,
                        "s3.security.key-file=" + tempRoot.resolve("sec/master.key").toAbsolutePath(),
                        "s3.security.credentials[0].access-key=" + ACCESS_KEY,
                        "s3.security.credentials[0].secret-key=" + SECRET_KEY,
                        "s3.security.credentials[0].principal=" + PRINCIPAL,
                        "s3.security.allow-rules[0].principal=" + PRINCIPAL,
                        "s3.security.allow-rules[0].action=*",
                        "s3.security.allow-rules[0].bucket=*",
                        "s3.security.deny-rules[0].principal=" + PRINCIPAL,
                        "s3.security.deny-rules[0].action=*",
                        "s3.security.deny-rules[0].bucket=" + BUCKET,
                        "s3.security.deny-rules[0].key-prefix=restricted/",
                        "webdav.api.enabled=true",
                        "webdav.api.basic-enabled=true",
                        "webdav.api.trust-forwarded-proto=true",
                        "webdav.api.allow-insecure-loopback=false",
                        "webdav.api.spnego-enabled=true",
                        "webdav.api.spnego-max-concurrency=2",
                        "webdav.api.spnego-max-queue-capacity=2",
                        "webdav.api.spnego-timeout-millis=1500",
                        "logging.level.root=WARN")
                .run();
        Environment env = activeContext.getEnvironment();
        activePort = Integer.parseInt(env.getProperty("local.server.port"));
    }

    @When("a real curl WebDAV client attempts plaintext Basic authentication without TLS")
    public void attemptPlaintextBasic() throws Exception {
        plaintextBasicResult = runCurl("OPTIONS", "/webdav", false, null, Map.of());
    }

    @Then("the server rejects plaintext Basic with HTTP 401 and a WWW-Authenticate challenge")
    public void verifyPlaintextRejected() {
        assertEquals(401, plaintextBasicResult.status(), "Plaintext HTTP Basic must be rejected fail-closed");
        String headersLower = plaintextBasicResult.headers().toLowerCase();
        if (!headersLower.contains("www-authenticate:") || !headersLower.contains("basic")) {
            throw new AssertionError("Expected WWW-Authenticate challenge, got headers: " + plaintextBasicResult.headers());
        }
    }

    @When("the real curl WebDAV client executes OPTIONS, MKCOL, PUT, and PROPFIND over protected transport")
    public void executeWebDavWriteWorkflow() throws Exception {
        CurlResult opts = runCurl("OPTIONS", "/webdav", true, null, Map.of());
        assertEquals(200, opts.status(), "WebDAV OPTIONS");
        if (!opts.headers().contains("DAV: 1, 2")) {
            throw new AssertionError("Missing DAV: 1, 2 header: " + opts.headers());
        }

        CurlResult mkBucket = runCurl("MKCOL", "/webdav/" + BUCKET, true, null, Map.of());
        assertEquals(201, mkBucket.status(), "WebDAV MKCOL bucket");
        CurlResult mkOther = runCurl("MKCOL", "/webdav/" + OTHER_BUCKET, true, null, Map.of());
        assertEquals(201, mkOther.status(), "WebDAV MKCOL secondary bucket");

        webdavPayload = "Magrathea-G10-WebDAV-payload-0123456789-verified".getBytes(StandardCharsets.UTF_8);
        CurlResult put = runCurl("PUT", "/webdav/" + BUCKET + "/docs/from-webdav.txt", true, webdavPayload,
                Map.of("X-Amz-Meta-Origin", "curl-webdav"));
        assertEquals(201, put.status(), "WebDAV PUT object");

        CurlResult propfind = runCurl("PROPFIND", "/webdav/" + BUCKET + "/docs", true, null, Map.of("Depth", "1"));
        assertEquals(207, propfind.status(), "WebDAV PROPFIND Depth 1");
        String xml = new String(propfind.body(), StandardCharsets.UTF_8);
        if (!xml.contains("/webdav/" + BUCKET + "/docs/from-webdav.txt")) {
            throw new AssertionError("PROPFIND missing uploaded file: " + xml);
        }
    }

    @Then("a real SigV4 S3 client reads the exact same bytes and custom metadata written through WebDAV")
    public void verifyS3ReadsWebDavObject() throws Exception {
        HttpResponse<byte[]> get = signedS3Request("GET", "/" + BUCKET + "/docs/from-webdav.txt", "", new byte[0], Map.of());
        assertEquals(200, get.statusCode(), "S3 GET of WebDAV-written object");
        if (!Arrays.equals(webdavPayload, get.body())) {
            throw new AssertionError("S3 GET bytes differed from WebDAV PUT bytes");
        }
        String meta = get.headers().firstValue("x-amz-meta-origin").orElse("");
        if (!"curl-webdav".equals(meta)) {
            throw new AssertionError("Expected x-amz-meta-origin=curl-webdav, got: " + meta);
        }
    }

    @When("the real SigV4 S3 client writes a second object into the shared bucket")
    public void writeFromS3() throws Exception {
        s3Payload = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-from-s3".getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> put = signedS3Request(
                "PUT", "/" + BUCKET + "/docs/from-s3.bin", "", s3Payload,
                Map.of("x-amz-meta-source", "sigv4-s3"));
        assertEquals(200, put.statusCode(), "S3 PUT into shared bucket");
    }

    @Then("the real curl WebDAV client lists it via PROPFIND and reads an exact byte slice via HTTP Range")
    public void verifyWebDavReadsS3ObjectAndRange() throws Exception {
        CurlResult propfind = runCurl("PROPFIND", "/webdav/" + BUCKET + "/docs", true, null, Map.of("Depth", "1"));
        assertEquals(207, propfind.status(), "WebDAV PROPFIND after S3 write");
        String xml = new String(propfind.body(), StandardCharsets.UTF_8);
        if (!xml.contains("/webdav/" + BUCKET + "/docs/from-s3.bin")) {
            throw new AssertionError("PROPFIND did not expose S3-written object: " + xml);
        }

        CurlResult rangeGet = runCurl("GET", "/webdav/" + BUCKET + "/docs/from-s3.bin", true, null,
                Map.of("Range", "bytes=10-25"));
        assertEquals(206, rangeGet.status(), "WebDAV Range GET");
        byte[] expectedSlice = Arrays.copyOfRange(s3Payload, 10, 26);
        if (!Arrays.equals(expectedSlice, rangeGet.body())) {
            throw new AssertionError("WebDAV Range slice mismatch: " + new String(rangeGet.body(), StandardCharsets.UTF_8));
        }

        CurlResult head = runCurl("HEAD", "/webdav/" + BUCKET + "/docs/from-s3.bin", true, null, Map.of());
        assertEquals(200, head.status(), "WebDAV HEAD");
        if (!head.headers().toLowerCase().contains("x-amz-meta-source: sigv4-s3")) {
            throw new AssertionError("WebDAV HEAD did not preserve S3 user metadata: " + head.headers());
        }
    }

    @Then("an S3 explicit-deny policy blocks writes and reads to the restricted prefix on both S3 and WebDAV with HTTP 403")
    public void verifySharedPolicyDenial() throws Exception {
        byte[] secret = "should-never-be-written".getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> s3Denied = signedS3Request("PUT", "/" + BUCKET + "/restricted/denied.txt", "", secret, Map.of());
        assertEquals(403, s3Denied.statusCode(), "S3 PUT on restricted/ must return 403");

        CurlResult webdavDeniedPut = runCurl("PUT", "/webdav/" + BUCKET + "/restricted/denied.txt", true, secret, Map.of());
        assertEquals(403, webdavDeniedPut.status(), "WebDAV PUT on restricted/ must return 403");

        CurlResult webdavDeniedGet = runCurl("GET", "/webdav/" + BUCKET + "/restricted/denied.txt", true, null, Map.of());
        assertEquals(403, webdavDeniedGet.status(), "WebDAV GET on restricted/ must return 403");
    }

    @When("the real curl WebDAV client exercises LOCK, un-tokened write conflict, tokened write, UNLOCK, same-bucket MOVE, cross-bucket MOVE conflict, and DELETE")
    public void exerciseLockMoveDelete() throws Exception {
        String path = "/webdav/" + BUCKET + "/docs/from-webdav.txt";
        CurlResult lockResp = runCurl("LOCK", path, true, null, Map.of("Timeout", "Second-120"));
        assertEquals(200, lockResp.status(), "WebDAV LOCK");
        String lockToken = extractHeaderValue(lockResp.headers(), "Lock-Token");
        if (lockToken == null || !lockToken.contains("opaquelocktoken:")) {
            throw new AssertionError("Missing Lock-Token header: " + lockResp.headers());
        }

        // Write without token -> 423 Locked
        byte[] blockedBytes = "blocked-while-locked".getBytes(StandardCharsets.UTF_8);
        CurlResult lockedPut = runCurl("PUT", path, true, blockedBytes, Map.of());
        assertEquals(423, lockedPut.status(), "Un-tokened PUT while locked must return 423 Locked");

        // Write WITH matching token -> 204 No Content
        byte[] updatedBytes = "updated-with-valid-lock-token".getBytes(StandardCharsets.UTF_8);
        CurlResult tokenedPut = runCurl("PUT", path, true, updatedBytes, Map.of("If", "(" + lockToken + ")"));
        assertEquals(204, tokenedPut.status(), "Tokened PUT while locked must succeed with 204");

        // UNLOCK -> 204 No Content
        CurlResult unlockResp = runCurl("UNLOCK", path, true, null, Map.of("Lock-Token", lockToken));
        assertEquals(204, unlockResp.status(), "WebDAV UNLOCK");

        // Cross-bucket MOVE -> explicit 409 Conflict
        CurlResult crossBucketMove = runCurl("MOVE", path, true, null,
                Map.of("Destination", "http://127.0.0.1:" + activePort + "/webdav/" + OTHER_BUCKET + "/moved.txt"));
        assertEquals(409, crossBucketMove.status(), "Cross-bucket MOVE must explicitly return 409 Conflict");

        // Same-bucket MOVE -> 201 Created
        CurlResult sameBucketMove = runCurl("MOVE", path, true, null,
                Map.of("Destination", "http://127.0.0.1:" + activePort + "/webdav/" + BUCKET + "/docs/renamed.txt"));
        assertEquals(201, sameBucketMove.status(), "Same-bucket MOVE");

        // Verify moved bytes via S3 and original deleted
        HttpResponse<byte[]> movedS3 = signedS3Request("GET", "/" + BUCKET + "/docs/renamed.txt", "", new byte[0], Map.of());
        assertEquals(200, movedS3.statusCode(), "S3 GET of moved WebDAV object");
        if (!Arrays.equals(updatedBytes, movedS3.body())) {
            throw new AssertionError("Moved object bytes mismatch");
        }
        HttpResponse<byte[]> oldS3 = signedS3Request("GET", "/" + BUCKET + "/docs/from-webdav.txt", "", new byte[0], Map.of());
        assertEquals(404, oldS3.statusCode(), "Old key should be absent after MOVE");

        // DELETE moved object -> 204
        CurlResult del = runCurl("DELETE", "/webdav/" + BUCKET + "/docs/renamed.txt", true, null, Map.of());
        assertEquals(204, del.status(), "WebDAV DELETE");
    }

    @Then("every WebDAV operation enforces its explicit non-POSIX contract and updates the underlying S3 store")
    public void verifyDeletedInS3() throws Exception {
        HttpResponse<byte[]> deletedS3 = signedS3Request("GET", "/" + BUCKET + "/docs/renamed.txt", "", new byte[0], Map.of());
        assertEquals(404, deletedS3.statusCode(), "Deleted WebDAV object must be absent in S3");
    }

    @Then("reactive SPNEGO authentication executes strictly on the dedicated bounded worker pool off Netty event loops and fails closed under saturation")
    public void verifyBoundedSpnegoIsolationAndSaturation() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<String> observedThread = new AtomicReference<>();

        SpnegoTokenVerifier blockingVerifier = token -> {
            observedThread.set(Thread.currentThread().getName());
            started.countDown();
            try {
                release.await(2, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return SpnegoTokenVerifier.SpnegoVerificationResult.accepted("alice", new byte[]{1, 2, 3});
        };

        String validHeader = "Negotiate " + Base64.getEncoder().encodeToString("kerberos-ticket".getBytes(StandardCharsets.UTF_8));
        try (BoundedSpnegoAuthenticator spnego = new BoundedSpnegoAuthenticator(
                blockingVerifier, 1, 1, Duration.ofSeconds(2), Clock.systemUTC())) {
            // 1st call occupies the single worker thread
            var f1 = spnego.authenticateNegotiateHeader(validHeader).toFuture();
            if (!started.await(2, TimeUnit.SECONDS)) {
                throw new AssertionError("SPNEGO worker did not start");
            }
            // 2nd call fills the queue (capacity 1)
            var f2 = spnego.authenticateNegotiateHeader(validHeader).toFuture();
            // 3rd call must be rejected immediately fail-closed with OVERLOADED
            var third = spnego.authenticateNegotiateHeader(validHeader).block(Duration.ofSeconds(2));
            if (third == null || third.status() != BoundedSpnegoAuthenticator.Status.OVERLOADED) {
                throw new AssertionError("Expected OVERLOADED on saturated SPNEGO pool, got: " + third);
            }
            release.countDown();
            var r1 = f1.get(3, TimeUnit.SECONDS);
            var r2 = f2.get(3, TimeUnit.SECONDS);
            if (r1.status() != BoundedSpnegoAuthenticator.Status.ACCEPTED
                    || r2.status() != BoundedSpnegoAuthenticator.Status.ACCEPTED) {
                throw new AssertionError("Expected queued SPNEGO calls to complete cleanly");
            }
            String worker = observedThread.get();
            if (worker == null || !worker.startsWith(BoundedSpnegoAuthenticator.THREAD_PREFIX)) {
                throw new AssertionError("SPNEGO must run on " + BoundedSpnegoAuthenticator.THREAD_PREFIX + "*, ran on: " + worker);
            }
            BoundedExecutionStats stats = spnego.stats();
            if (stats.rejectedTasks() < 1 || stats.completedTasks() < 2) {
                throw new AssertionError("Unexpected SPNEGO stats: " + stats);
            }
        }
    }

    private CurlResult runCurl(String method, String path, boolean forwardedHttps, byte[] body, Map<String, String> headers)
            throws Exception {
        Path headerFile = Files.createTempFile("webdav-hdr-", ".txt");
        Path bodyOutFile = Files.createTempFile("webdav-out-", ".bin");
        Path bodyInFile = null;
        try {
            List<String> cmd = new ArrayList<>();
            cmd.add("curl");
            cmd.add("-sS");
            cmd.add("--max-time");
            cmd.add("15");
            if ("HEAD".equalsIgnoreCase(method)) {
                cmd.add("--head");
            } else {
                cmd.add("-X");
                cmd.add(method);
            }
            cmd.add("-u");
            cmd.add(ACCESS_KEY + ":" + SECRET_KEY);
            cmd.add("-D");
            cmd.add(headerFile.toAbsolutePath().toString());
            cmd.add("-o");
            cmd.add(bodyOutFile.toAbsolutePath().toString());
            cmd.add("-w");
            cmd.add("%{http_code}");
            if (forwardedHttps) {
                cmd.add("-H");
                cmd.add("X-Forwarded-Proto: https");
            }
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                cmd.add("-H");
                cmd.add(entry.getKey() + ": " + entry.getValue());
            }
            if (body != null) {
                bodyInFile = Files.createTempFile("webdav-in-", ".bin");
                Files.write(bodyInFile, body);
                cmd.add("--data-binary");
                cmd.add("@" + bodyInFile.toAbsolutePath());
            }
            cmd.add("http://127.0.0.1:" + activePort + path);

            Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String stdout = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            int exit = proc.waitFor();
            if (exit != 0) {
                throw new AssertionError("curl failed with exit=" + exit + " output=" + stdout);
            }
            int status = Integer.parseInt(stdout);
            String respHeaders = Files.readString(headerFile, StandardCharsets.UTF_8);
            byte[] respBody = Files.readAllBytes(bodyOutFile);
            return new CurlResult(status, respHeaders, respBody);
        } finally {
            Files.deleteIfExists(headerFile);
            Files.deleteIfExists(bodyOutFile);
            if (bodyInFile != null) {
                Files.deleteIfExists(bodyInFile);
            }
        }
    }

    private HttpResponse<byte[]> signedS3Request(
            String method, String path, String query, byte[] payload, Map<String, String> extraHeaders) throws Exception {
        Instant now = Instant.now();
        String amzDate = AMZ_DATE.format(now);
        String shortDate = SHORT_DATE.format(now);
        String payloadHash = sha256Hex(payload);
        String host = "127.0.0.1:" + activePort;

        TreeMap<String, String> canonicalHeaders = new TreeMap<>();
        canonicalHeaders.put("host", host);
        canonicalHeaders.put("x-amz-content-sha256", payloadHash);
        canonicalHeaders.put("x-amz-date", amzDate);
        for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
            canonicalHeaders.put(entry.getKey().toLowerCase(), entry.getValue().trim());
        }

        StringBuilder ch = new StringBuilder();
        StringBuilder sh = new StringBuilder();
        for (Map.Entry<String, String> entry : canonicalHeaders.entrySet()) {
            ch.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
            if (!sh.isEmpty()) {
                sh.append(';');
            }
            sh.append(entry.getKey());
        }
        String canonicalRequest = method + "\n" + path + "\n" + query + "\n" + ch + "\n" + sh + "\n" + payloadHash;
        String scope = shortDate + "/" + REGION + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
                + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
        byte[] kDate = hmac(("AWS4" + SECRET_KEY).getBytes(StandardCharsets.UTF_8), shortDate);
        byte[] kRegion = hmac(kDate, REGION);
        byte[] kService = hmac(kRegion, "s3");
        byte[] kSigning = hmac(kService, "aws4_request");
        String signature = HexFormat.of().formatHex(hmac(kSigning, stringToSign));

        String authorization = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + scope
                + ", SignedHeaders=" + sh + ", Signature=" + signature;

        URI uri = URI.create("http://" + host + path + (query.isEmpty() ? "" : "?" + query));
        HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                .header("Authorization", authorization)
                .header("x-amz-date", amzDate)
                .header("x-amz-content-sha256", payloadHash);
        for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
            builder.header(entry.getKey(), entry.getValue());
        }
        HttpRequest.BodyPublisher publisher = payload.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(payload);
        builder.method(method, publisher);
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static String extractHeaderValue(String rawHeaders, String name) {
        Pattern p = Pattern.compile("(?im)^" + Pattern.quote(name) + ":\\s*(.+?)\\r?$");
        Matcher m = p.matcher(rawHeaders);
        return m.find() ? m.group(1).trim() : null;
    }

    private static byte[] hmac(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static void assertEquals(int expected, int actual, String label) {
        if (expected != actual) {
            throw new AssertionError(label + ": expected HTTP " + expected + " but got " + actual);
        }
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files) throws IOException {
        Path outDir = root.resolve(resourceDir);
        Files.createDirectories(outDir);
        for (String name : files) {
            try (InputStream in = WebDavG10Steps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
                if (in == null) {
                    throw new IllegalStateException("Missing classpath fixture: " + resourceDir + "/" + name);
                }
                ByteArrayOutputStream buf = new ByteArrayOutputStream();
                in.transferTo(buf);
                Files.write(outDir.resolve(name), buf.toByteArray());
            }
        }
        return outDir;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException ignored) {
                }
            });
        }
    }

    private record CurlResult(int status, String headers, byte[] body) {
    }
}
