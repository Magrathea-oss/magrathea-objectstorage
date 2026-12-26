package com.example.magrathea.bootstrap.g06;

import com.example.magrathea.bootstrap.MagratheaApplication;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

public final class MagratheaG06SignedDurabilitySteps {

    private static final String REGION = "us-east-1";
    private static final String ACCESS_KEY = "AKIAG06SIGNEDKEY";
    private static final String SECRET_KEY = "g06-super-secret-signing-key-value";
    private static final String BUCKET = "g06-signed-bucket";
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

    private byte[] singlePayload;
    private String singleSha256;
    private byte[] multipartCombined;
    private String multipartSha256;

    @After
    public void cleanup() throws IOException {
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a real storage-engine Object Storage server with SigV4 security enabled on a temporary persistent root")
    public void startSignedStorageServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g06-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g06-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext();
    }

    @When("a real SigV4 signed client creates a bucket, writes and retries a single object with custom metadata, completes a 2-part multipart upload, aborts a partial multipart upload, and deletes a temporary object")
    public void executeSignedOperations() throws Exception {
        HttpResponse<byte[]> createBucket = signedRequest("PUT", "/" + BUCKET, "", new byte[0], Map.of());
        assertStatus(createBucket, 200, "CreateBucket");

        // 1. Single object PUT + idempotent retry with custom metadata
        singlePayload = deterministicBytes(128 * 1024, 17);
        singleSha256 = sha256Hex(singlePayload);
        Map<String, String> singleHeaders = Map.of(
                "content-type", "application/octet-stream",
                "x-amz-meta-owner", "g06-suite");
        assertStatus(signedRequest("PUT", "/" + BUCKET + "/single/doc.bin", "", singlePayload, singleHeaders),
                200, "PutObject initial");
        assertStatus(signedRequest("PUT", "/" + BUCKET + "/single/doc.bin", "", singlePayload, singleHeaders),
                200, "PutObject retry");

        // 2. Complete 2-part multipart upload (64 KiB + 64 KiB)
        byte[] part1 = deterministicBytes(64 * 1024, 31);
        byte[] part2 = deterministicBytes(64 * 1024, 59);
        multipartCombined = new byte[part1.length + part2.length];
        System.arraycopy(part1, 0, multipartCombined, 0, part1.length);
        System.arraycopy(part2, 0, multipartCombined, part1.length, part2.length);
        multipartSha256 = sha256Hex(multipartCombined);

        HttpResponse<byte[]> initResp = signedRequest(
                "POST", "/" + BUCKET + "/multipart/archive.bin", "uploads=", new byte[0], Map.of());
        assertStatus(initResp, 200, "CreateMultipartUpload");
        String uploadId = extractXmlTag(new String(initResp.body(), StandardCharsets.UTF_8), "UploadId");

        HttpResponse<byte[]> p1Resp = signedRequest(
                "PUT", "/" + BUCKET + "/multipart/archive.bin",
                "partNumber=1&uploadId=" + uploadId, part1, Map.of());
        assertStatus(p1Resp, 200, "UploadPart 1");
        String etag1 = p1Resp.headers().firstValue("ETag").orElseThrow();

        HttpResponse<byte[]> p2Resp = signedRequest(
                "PUT", "/" + BUCKET + "/multipart/archive.bin",
                "partNumber=2&uploadId=" + uploadId, part2, Map.of());
        assertStatus(p2Resp, 200, "UploadPart 2");
        String etag2 = p2Resp.headers().firstValue("ETag").orElseThrow();

        String completeXml = "<CompleteMultipartUpload>"
                + "<Part><PartNumber>1</PartNumber><ETag>" + etag1 + "</ETag></Part>"
                + "<Part><PartNumber>2</PartNumber><ETag>" + etag2 + "</ETag></Part>"
                + "</CompleteMultipartUpload>";
        HttpResponse<byte[]> completeResp = signedRequest(
                "POST", "/" + BUCKET + "/multipart/archive.bin",
                "uploadId=" + uploadId,
                completeXml.getBytes(StandardCharsets.UTF_8),
                Map.of("content-type", "application/xml"));
        assertStatus(completeResp, 200, "CompleteMultipartUpload");

        // 3. Aborted multipart upload must never become visible
        HttpResponse<byte[]> abortInit = signedRequest(
                "POST", "/" + BUCKET + "/multipart/aborted.bin", "uploads=", new byte[0], Map.of());
        assertStatus(abortInit, 200, "CreateMultipartUpload (abort)");
        String abortUploadId = extractXmlTag(new String(abortInit.body(), StandardCharsets.UTF_8), "UploadId");
        assertStatus(signedRequest(
                "PUT", "/" + BUCKET + "/multipart/aborted.bin",
                "partNumber=1&uploadId=" + abortUploadId, part1, Map.of()),
                200, "UploadPart (abort)");
        assertStatus(signedRequest(
                "DELETE", "/" + BUCKET + "/multipart/aborted.bin",
                "uploadId=" + abortUploadId, new byte[0], Map.of()),
                204, "AbortMultipartUpload");

        // 4. Delete temporary object
        assertStatus(signedRequest(
                "PUT", "/" + BUCKET + "/temp/ephemeral.txt", "",
                "ephemeral-g06".getBytes(StandardCharsets.UTF_8), Map.of()),
                200, "PutObject ephemeral");
        assertStatus(signedRequest(
                "DELETE", "/" + BUCKET + "/temp/ephemeral.txt", "", new byte[0], Map.of()),
                204, "DeleteObject ephemeral");
    }

    @Then("signed reads verify exact SHA-256 bytes and metadata before restart while aborted and deleted objects return 404")
    public void verifyBeforeRestart() throws Exception {
        verifyVisibleAndAbsentState("before restart");
    }

    @When("the Object Storage server is fully stopped and restarted on the same storage root")
    public void restartServerOnSameRoot() {
        activeContext.close();
        activeContext = null;
        startContext();
    }

    @Then("signed reads after restart verify identical SHA-256 bytes and metadata for both single and multipart objects and aborted or deleted objects remain 404")
    public void verifyAfterRestart() throws Exception {
        verifyVisibleAndAbsentState("after restart");
    }

    private void verifyVisibleAndAbsentState(String phase) throws Exception {
        HttpResponse<byte[]> singleHead = signedRequest("HEAD", "/" + BUCKET + "/single/doc.bin", "", new byte[0], Map.of());
        assertStatus(singleHead, 200, "HeadObject single " + phase);
        String ownerMeta = singleHead.headers().firstValue("x-amz-meta-owner").orElse("");
        if (!"g06-suite".equals(ownerMeta)) {
            throw new AssertionError("Expected x-amz-meta-owner=g06-suite " + phase + ", got: " + ownerMeta);
        }

        HttpResponse<byte[]> singleGet = signedRequest("GET", "/" + BUCKET + "/single/doc.bin", "", new byte[0], Map.of());
        assertStatus(singleGet, 200, "GetObject single " + phase);
        if (!singleSha256.equals(sha256Hex(singleGet.body())) || !Arrays.equals(singlePayload, singleGet.body())) {
            throw new AssertionError("Single object SHA-256 mismatch " + phase);
        }

        HttpResponse<byte[]> multiGet = signedRequest("GET", "/" + BUCKET + "/multipart/archive.bin", "", new byte[0], Map.of());
        assertStatus(multiGet, 200, "GetObject multipart " + phase);
        if (!multipartSha256.equals(sha256Hex(multiGet.body())) || !Arrays.equals(multipartCombined, multiGet.body())) {
            throw new AssertionError("Multipart object SHA-256 mismatch " + phase);
        }

        HttpResponse<byte[]> abortedGet = signedRequest("GET", "/" + BUCKET + "/multipart/aborted.bin", "", new byte[0], Map.of());
        assertStatus(abortedGet, 404, "Aborted multipart must be 404 " + phase);

        HttpResponse<byte[]> deletedGet = signedRequest("GET", "/" + BUCKET + "/temp/ephemeral.txt", "", new byte[0], Map.of());
        assertStatus(deletedGet, 404, "Deleted object must be 404 " + phase);
    }

    private void startContext() {
        activeContext = new SpringApplicationBuilder(MagratheaApplication.class)
                .run(
                        "--spring.profiles.active=storage-engine",
                        "--server.port=0",
                        "--admin.server.port=0",
                        "--storage.engine.filesystem.root=" + tempRoot,
                        "--storage.engine.filesystem.node-count=1",
                        "--storage.engine.policies.dir=" + policiesDir,
                        "--storage.engine.devices.dir=" + devicesDir,
                        "--storage.engine.disksets.dir=" + disksetsDir,
                        "--s3.security.enabled=true",
                        "--s3.security.region=" + REGION,
                        "--s3.security.key-file=" + tempRoot.resolve("security/s3-master.key"),
                        "--s3.security.credentials[0].access-key=" + ACCESS_KEY,
                        "--s3.security.credentials[0].secret-key=" + SECRET_KEY,
                        "--s3.security.credentials[0].principal=g06-client",
                        "--s3.security.allow-rules[0].principal=g06-client",
                        "--s3.security.allow-rules[0].action=*",
                        "--s3.security.allow-rules[0].bucket=*"
                );
        activePort = activeContext.getBean(Environment.class)
                .getRequiredProperty("local.server.port", Integer.class);
    }

    private HttpResponse<byte[]> signedRequest(
            String method,
            String path,
            String canonicalQuery,
            byte[] body,
            Map<String, String> extraHeaders) throws Exception {
        Instant now = Instant.now();
        String amzDate = AMZ_DATE.format(now);
        String shortDate = SHORT_DATE.format(now);
        String payloadHash = sha256Hex(body);
        String host = "127.0.0.1:" + activePort;

        TreeMap<String, String> headersToSign = new TreeMap<>();
        headersToSign.put("host", host);
        headersToSign.put("x-amz-content-sha256", payloadHash);
        headersToSign.put("x-amz-date", amzDate);
        for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
            headersToSign.put(entry.getKey().toLowerCase(), entry.getValue().trim());
        }

        StringBuilder canonicalHeaders = new StringBuilder();
        StringBuilder signedHeaders = new StringBuilder();
        for (Map.Entry<String, String> entry : headersToSign.entrySet()) {
            canonicalHeaders.append(entry.getKey()).append(':').append(entry.getValue()).append('\n');
            if (!signedHeaders.isEmpty()) {
                signedHeaders.append(';');
            }
            signedHeaders.append(entry.getKey());
        }

        String canonicalRequest = method + "\n"
                + path + "\n"
                + canonicalQuery + "\n"
                + canonicalHeaders + "\n"
                + signedHeaders + "\n"
                + payloadHash;
        String scope = shortDate + "/" + REGION + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n"
                + amzDate + "\n"
                + scope + "\n"
                + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));

        byte[] kDate = hmac(("AWS4" + SECRET_KEY).getBytes(StandardCharsets.UTF_8), shortDate);
        byte[] kRegion = hmac(kDate, REGION);
        byte[] kService = hmac(kRegion, "s3");
        byte[] kSigning = hmac(kService, "aws4_request");
        String signature = HexFormat.of().formatHex(hmac(kSigning, stringToSign));

        String authorization = "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + scope
                + ", SignedHeaders=" + signedHeaders
                + ", Signature=" + signature;

        String uriString = "http://" + host + path + (canonicalQuery.isEmpty() ? "" : "?" + canonicalQuery);
        HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(URI.create(uriString))
                .header("X-Amz-Date", amzDate)
                .header("X-Amz-Content-Sha256", payloadHash)
                .header("Authorization", authorization);
        for (Map.Entry<String, String> entry : extraHeaders.entrySet()) {
            reqBuilder.header(entry.getKey(), entry.getValue());
        }

        HttpRequest.BodyPublisher publisher = body.length == 0
                ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofByteArray(body);
        reqBuilder.method(method, publisher);

        return httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private static void assertStatus(HttpResponse<byte[]> resp, int expected, String label) {
        if (resp.statusCode() != expected) {
            throw new AssertionError(label + ": expected HTTP " + expected + ", got " + resp.statusCode()
                    + " body=" + new String(resp.body(), StandardCharsets.UTF_8));
        }
    }

    private static String extractXmlTag(String xml, String tag) {
        Matcher m = Pattern.compile("<" + tag + ">([^<]+)</" + tag + ">").matcher(xml);
        if (!m.find()) {
            throw new AssertionError("Missing <" + tag + "> in XML: " + xml);
        }
        return m.group(1).trim();
    }

    private static byte[] deterministicBytes(int length, int seed) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) ((i * 31 + seed) & 0xFF);
        }
        return data;
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static byte[] hmac(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static Path extractCatalogDir(Path catalogRoot, String resourceDir, List<String> files) throws IOException {
        Path targetDir = catalogRoot.resolve(resourceDir);
        Files.createDirectories(targetDir);
        for (String name : files) {
            String cp = resourceDir + "/" + name;
            try (InputStream in = MagratheaG06SignedDurabilitySteps.class.getClassLoader().getResourceAsStream(cp)) {
                if (in == null) {
                    throw new IllegalStateException("Missing classpath catalog resource: " + cp);
                }
                Files.copy(in, targetDir.resolve(name));
            }
        }
        return targetDir;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }
}
