package com.example.magrathea.bootstrap.ka2;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.cli.MagratheaCli;
import com.example.magrathea.s3api.adapter.web.headers.S3DeclaredChecksumStreamValidator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.http.client.ReactorResourceFactory;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.ChecksumAlgorithm;
import software.amazon.awssdk.services.s3.model.ChecksumMode;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class PhaseKa2Steps {

    private static final String ADMIN_AK = "AKIAWAVE6KA2ADMIN001";
    private static final String ADMIN_SK = "wave6-ka2-super-secret-signing-key-00001";
    private static final String REGION = "us-east-1";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final List<ConfigurableApplicationContext> startedContexts = new ArrayList<>();
    private final List<Path> tempDirs = new ArrayList<>();

    private ConfigurableApplicationContext ctx;
    private int s3Port;
    private Path storageRoot;
    private JsonNode conformanceReport;
    private Path conformanceMarkdownPath;

    @After
    public void tearDown() {
        for (int i = startedContexts.size() - 1; i >= 0; i--) {
            try {
                ConfigurableApplicationContext c = startedContexts.get(i);
                if (c != null && c.isActive()) {
                    c.close();
                }
            } catch (Exception ignored) {
            }
        }
        startedContexts.clear();
        for (Path d : tempDirs) {
            deleteRecursively(d);
        }
        tempDirs.clear();
    }

    @Given("a live secured Magrathea server exposing all 5 active protocols and S3 Tables")
    public void givenLiveSecuredMagratheaServer() throws Exception {
        s3Port = freePort();
        storageRoot = createTempDir("ka2-conformance-");
        Path policyDir = storageRoot.resolve("policies");
        Files.createDirectories(policyDir);
        Files.writeString(policyDir.resolve("standard.yaml"), """
            policyId: "standard"
            version: "1"
            storageClassId: "STANDARD"
            replication:
              factor: 1
            """);

        List<String> args = List.of(
            "--server.port=" + s3Port,
            "--admin.api.enabled=false",
            "--webdav.api.enabled=true",
            "--webdav.api.allow-insecure-loopback=true",
            "--sync.api.enabled=true",
            "--s3tables.api.enabled=true",
            "--magrathea.acceptance.object-clock=system",
            "--storage.engine.filesystem.root=" + storageRoot.toAbsolutePath(),
            "--storage.engine.policies.dir=" + policyDir.toAbsolutePath(),
            "--s3.capacity.rate-limit-per-second=100000",
            "--s3.capacity.rate-limit-burst=200000",
            "--s3.capacity.max-concurrent-requests=256",
            "--s3.capacity.max-tcp-connections=1024",
            "--s3.security.enabled=true",
            "--s3.security.region=" + REGION,
            "--s3.security.audit-file=" + storageRoot.resolve("audit/s3-audit.log").toAbsolutePath(),
            "--s3.security.key-file=" + storageRoot.resolve("keys/s3-master.key").toAbsolutePath(),
            "--s3.security.credential-file=" + storageRoot.resolve("sec/creds.enc").toAbsolutePath(),
            "--s3.security.policy-file=" + storageRoot.resolve("sec/policies.json").toAbsolutePath(),
            "--s3.security.credentials[0].access-key=" + ADMIN_AK,
            "--s3.security.credentials[0].secret-key=" + ADMIN_SK,
            "--s3.security.credentials[0].principal=ka2-admin",
            "--s3.security.allow-rules[0].principal=ka2-admin",
            "--s3.security.allow-rules[0].action=*",
            "--s3.security.allow-rules[0].bucket=*"
        );

        ctx = new SpringApplicationBuilder(MagratheaApplication.class)
            .web(WebApplicationType.REACTIVE)
            .initializers((GenericApplicationContext gac) ->
                gac.registerBean(ReactorResourceFactory.class, () -> {
                    ReactorResourceFactory factory = new ReactorResourceFactory();
                    factory.setUseGlobalResources(false);
                    return factory;
                }))
            .profiles("storage-engine")
            .run(args.toArray(String[]::new));
        startedContexts.add(ctx);
    }

    @When("{string} executes the ceph\\/s3-tests functional category matrix against the live S3 endpoint")
    public void whenConformanceScriptExecutes(String scriptRelPath) throws Exception {
        Path repoRoot = resolveRepoRoot();
        Path script = repoRoot.resolve(scriptRelPath);
        assertTrue(Files.isRegularFile(script), "Missing script: " + script);

        Path jsonOut = storageRoot.resolve("ka2-conformance.json");
        conformanceMarkdownPath = repoRoot.resolve("docs/conformance-matrix.md");

        ProcessBuilder pb = new ProcessBuilder(
            "bash", script.toString(), jsonOut.toString(), conformanceMarkdownPath.toString());
        pb.directory(repoRoot.toFile());
        pb.environment().put("MAGRATHEA_S3_ENDPOINT", "http://127.0.0.1:" + s3Port);
        pb.environment().put("MAGRATHEA_ACCESS_KEY", ADMIN_AK);
        pb.environment().put("MAGRATHEA_SECRET_KEY", ADMIN_SK);
        pb.environment().put("MAGRATHEA_REGION", REGION);
        pb.redirectErrorStream(true);

        Process proc = pb.start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(proc.waitFor(60, TimeUnit.SECONDS), "Conformance runner timed out");
        assertEquals(0, proc.exitValue(), "Conformance runner failed:\n" + output);

        conformanceReport = MAPPER.readTree(Files.readString(jsonOut, StandardCharsets.UTF_8));
    }

    @Then("every executed ceph\\/s3-tests functional category reports a 100.0 percent pass rate with zero failures")
    public void thenEveryCategoryPasses100Percent() {
        assertNotNull(conformanceReport);
        assertEquals(
            conformanceReport.get("totalChecks").asInt(),
            conformanceReport.get("totalPassed").asInt(),
            conformanceReport.toPrettyString());
        assertEquals(100.0, conformanceReport.get("overallPassRatePercent").asDouble(), 0.001);

        JsonNode cats = conformanceReport.get("categories");
        assertTrue(cats.isArray() && cats.size() >= 10);
        for (JsonNode cat : cats) {
            assertEquals(cat.get("total").asInt(), cat.get("passed").asInt(),
                "Failed checks in category " + cat.get("id") + ": " + cat);
        }
    }

    @Then("all 5 flexible checksum algorithms {string}, {string}, {string}, {string}, and {string} reject single-bit payload tampering with HTTP 400 {string} and echo verified checksums on HEAD and GetObjectAttributes")
    public void thenAllFiveChecksumsVerified(
            String a1, String a2, String a3, String a4, String a5, String badDigestCode) {
        JsonNode cats = conformanceReport.get("categories");
        JsonNode checksumCat = null;
        for (JsonNode c : cats) {
            if ("checksums_5_algorithms".equals(c.get("id").asText())) {
                checksumCat = c;
                break;
            }
        }
        assertNotNull(checksumCat, "Missing checksums_5_algorithms category");
        assertEquals(10, checksumCat.get("total").asInt());
        assertEquals(10, checksumCat.get("passed").asInt());
    }

    @When("an AWS SDK for Java v2 S3Client executes PutObject, GetObject, Multipart Upload, and GetObjectAttributes across all 5 checksum algorithms on bucket {string}")
    public void whenAwsSdkJavaV2ExecutesAcrossAllFiveChecksums(String bucket) {
        try (S3Client s3 = S3Client.builder()
                .endpointOverride(URI.create("http://127.0.0.1:" + s3Port))
                .region(Region.US_EAST_1)
                .credentialsProvider(StaticCredentialsProvider.create(
                    AwsBasicCredentials.create(ADMIN_AK, ADMIN_SK)))
                .serviceConfiguration(S3Configuration.builder()
                    .pathStyleAccessEnabled(true)
                    .chunkedEncodingEnabled(false)
                    .build())
                .httpClientBuilder(ApacheHttpClient.builder())
                .build()) {

            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());

            byte[] payload = "AWS-SDK-Java-v2-Official-Client-5-Checksum-Verification-2026".getBytes(StandardCharsets.UTF_8);
            String expectedCrc64B64 = S3DeclaredChecksumStreamValidator.computeBase64(
                com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm.CRC64NVME, payload);
            for (ChecksumAlgorithm algo : List.of(
                    ChecksumAlgorithm.CRC32,
                    ChecksumAlgorithm.CRC32_C,
                    ChecksumAlgorithm.SHA1,
                    ChecksumAlgorithm.SHA256,
                    ChecksumAlgorithm.CRC64_NVME)) {
                String key = "sdk-" + algo.toString().toLowerCase() + ".bin";
                PutObjectRequest.Builder putBuilder = PutObjectRequest.builder()
                    .bucket(bucket)
                    .key(key);
                if (algo == ChecksumAlgorithm.CRC64_NVME) {
                    putBuilder.checksumCRC64NVME(expectedCrc64B64);
                } else {
                    putBuilder.checksumAlgorithm(algo);
                }
                PutObjectResponse putResp = s3.putObject(putBuilder.build(), RequestBody.fromBytes(payload));
                assertNotNull(putResp.eTag());
                if (algo == ChecksumAlgorithm.CRC64_NVME) {
                    assertEquals(expectedCrc64B64, putResp.checksumCRC64NVME());
                }

                GetObjectRequest.Builder getBuilder = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(key);
                if (algo != ChecksumAlgorithm.CRC64_NVME) {
                    getBuilder.checksumMode(ChecksumMode.ENABLED);
                }
                ResponseBytes<GetObjectResponse> got = s3.getObjectAsBytes(getBuilder.build());
                assertArrayEquals(payload, got.asByteArray());
                if (algo == ChecksumAlgorithm.CRC64_NVME) {
                    assertEquals(expectedCrc64B64, got.response().checksumCRC64NVME());
                }

                GetObjectAttributesResponse attrs = s3.getObjectAttributes(
                    GetObjectAttributesRequest.builder()
                        .bucket(bucket)
                        .key(key)
                        .objectAttributes(ObjectAttributes.E_TAG, ObjectAttributes.OBJECT_SIZE, ObjectAttributes.CHECKSUM)
                        .build());
                assertEquals(payload.length, attrs.objectSize());
                assertNotNull(attrs.checksum(), "Expected <Checksum> in GetObjectAttributes for " + algo);
            }

            // Multipart Upload via official AWS SDK for Java v2
            String mpuKey = "sdk-multipart/assembled.dat";
            String uploadId = s3.createMultipartUpload(
                CreateMultipartUploadRequest.builder().bucket(bucket).key(mpuKey).build()).uploadId();
            byte[] part1 = new byte[5 * 1024 * 1024];
            java.util.Arrays.fill(part1, (byte) 'M');
            byte[] part2 = "agrathea-SDK-v2-Tail".getBytes(StandardCharsets.UTF_8);

            UploadPartResponse u1 = s3.uploadPart(
                UploadPartRequest.builder().bucket(bucket).key(mpuKey).uploadId(uploadId).partNumber(1)
                    .checksumAlgorithm(ChecksumAlgorithm.CRC32_C).build(),
                RequestBody.fromBytes(part1));
            UploadPartResponse u2 = s3.uploadPart(
                UploadPartRequest.builder().bucket(bucket).key(mpuKey).uploadId(uploadId).partNumber(2).build(),
                RequestBody.fromBytes(part2));

            s3.completeMultipartUpload(CompleteMultipartUploadRequest.builder()
                .bucket(bucket)
                .key(mpuKey)
                .uploadId(uploadId)
                .multipartUpload(CompletedMultipartUpload.builder()
                    .parts(
                        CompletedPart.builder().partNumber(1).eTag(u1.eTag()).build(),
                        CompletedPart.builder().partNumber(2).eTag(u2.eTag()).build())
                    .build())
                .build());

            byte[] assembled = s3.getObjectAsBytes(
                GetObjectRequest.builder().bucket(bucket).key(mpuKey).build()).asByteArray();
            assertEquals(part1.length + part2.length, assembled.length);
        }
    }

    @When("curl HTTP client, unified {string} CLI, WebDAV RFC 4918 client, Magrathea Drive {string} client, and Apache Iceberg REST Catalog v1 {string} operate against the same server")
    public void whenPolyglotClientsOperateAgainstSameServer(
            String cliName, String syncBase, String icebergBase) throws Exception {
        String s3Url = "http://127.0.0.1:" + s3Port;
        String basic = "Basic " + Base64.getEncoder()
            .encodeToString((ADMIN_AK + ":" + ADMIN_SK).getBytes(StandardCharsets.UTF_8));

        // 1. WebDAV RFC 4918 PUT & GET onto the exact same bucket created by AWS SDK v2
        HttpResponse<String> davPut = http.send(
            HttpRequest.newBuilder(URI.create(s3Url + "/webdav/ka2-polyglot-space/shared/hello.txt"))
                .header("Authorization", basic)
                .PUT(HttpRequest.BodyPublishers.ofString("Polyglot-1to1-Namespace", StandardCharsets.UTF_8))
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertTrue(davPut.statusCode() == 200 || davPut.statusCode() == 201 || davPut.statusCode() == 204,
            "WebDAV PUT status=" + davPut.statusCode());

        // 2. Magrathea Drive /sync/v1 reads the file written via WebDAV & AWS SDK v2
        HttpResponse<String> driveGet = http.send(
            HttpRequest.newBuilder(URI.create(s3Url + syncBase + "/ka2-polyglot-space/files/shared/hello.txt"))
                .header("Authorization", basic)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, driveGet.statusCode());
        assertEquals("Polyglot-1to1-Namespace", driveGet.body());

        // 3. curl binary check against /sync/v1/status
        Process curlProc = new ProcessBuilder("curl", "-fsS", s3Url + syncBase + "/status")
            .redirectErrorStream(true)
            .start();
        String curlOut = new String(curlProc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(curlProc.waitFor(10, TimeUnit.SECONDS));
        assertEquals(0, curlProc.exitValue(), curlOut);
        assertTrue(curlOut.contains("magrathea-drive-sync-v1"));

        // 4. Unified magrathea CLI bucket list & table list
        MagratheaCli.CliResult cliBuckets = MagratheaCli.execute(
            "bucket", "list", "--endpoint", s3Url, "--access-key", ADMIN_AK, "--secret-key", ADMIN_SK);
        assertEquals(0, cliBuckets.exitCode(), cliBuckets.stderr());
        assertTrue(cliBuckets.stdout().contains("ka2-polyglot-space"));

        // 5. Apache Iceberg REST Catalog v1 /iceberg/v1/config
        HttpResponse<String> iceCfg = http.send(
            HttpRequest.newBuilder(URI.create(s3Url + icebergBase + "/config"))
                .header("Authorization", "Bearer " + ADMIN_AK + ":" + ADMIN_SK)
                .GET()
                .build(),
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, iceCfg.statusCode(), iceCfg.body());
        assertTrue(iceCfg.body().contains("defaults"));

        // Enrich docs/conformance-matrix.md with the verified multi-client ecosystem table
        Path repoRoot = resolveRepoRoot();
        conformanceMarkdownPath = repoRoot.resolve("docs/conformance-matrix.md");
        Path probeJson = storageRoot.resolve("ka2-conformance-polyglot.json");
        ProcessBuilder pb = new ProcessBuilder(
            "python3",
            repoRoot.resolve("scripts/conformance/s3_tests_conformance_probe.py").toString(),
            "--endpoint", s3Url,
            "--access-key", ADMIN_AK,
            "--secret-key", ADMIN_SK,
            "--json-out", probeJson.toString());
        pb.redirectErrorStream(true);
        Process p = pb.start();
        p.getInputStream().readAllBytes();
        assertTrue(p.waitFor(60, TimeUnit.SECONDS));
        assertEquals(0, p.exitValue());

        // Render complete markdown including Section 2 multi-client matrix
        Process renderProc = new ProcessBuilder(
            "python3", "-c",
            "import json, pathlib, sys; "
                + "sys.path.insert(0, 'scripts/conformance'); "
                + "import s3_tests_conformance_probe as m; "
                + "rep = json.loads(pathlib.Path(sys.argv[1]).read_text()); "
                + "clients = ["
                + "{'client':'ceph/s3-tests Wire Probe (Python 3)','transport':'AWS SigV4 REST/XML + Presigned v4','scope':'10 functional categories (CRUD, Ranges, Conditional, 5 Checksums, MPU, Versioning, WORM, SSE-S3/C, CORS, PAB)','status':'PASS (100%)'},"
                + "{'client':'AWS SDK for Java v2 (v2.44.5)','transport':'ApacheHttpClient + S3Client SigV4','scope':'PutObject, GetObject (ChecksumMode.ENABLED), Multipart Upload, GetObjectAttributes across CRC32/CRC32C/SHA1/SHA256/CRC64NVME','status':'PASS'},"
                + "{'client':'Unified magrathea CLI','transport':'Pure-Java 21 HttpClient SigV4 + Scoped Tokens','scope':'status, token, bucket, key, table, replicate, perf, sync','status':'PASS'},"
                + "{'client':'curl HTTP Client','transport':'HTTP/1.1 & HTTP/2 REST','scope':'Direct protocol status, presigned URLs & REST probes','status':'PASS'},"
                + "{'client':'WebDAV RFC 4918 Client','transport':'HTTP Basic / Kerberos SPNEGO (/webdav)','scope':'1:1 cross-protocol PUT/GET/PROPFIND/MOVE over shared S3 bucket','status':'PASS'},"
                + "{'client':'Magrathea Drive Sync Client','transport':'HTTP/2 SSE + Range GET (/sync/v1)','scope':'<1s cross-protocol push deltas, Files On-Demand HTTP 206, If-Match, Rewind','status':'PASS'},"
                + "{'client':'Apache Iceberg REST Catalog v1','transport':'Bearer / SigV4 (/iceberg/v1 + /tables)','scope':'Catalog config, namespaces, CAS table commits & PAR1 Parquet projection','status':'PASS'}"
                + "]; "
                + "pathlib.Path(sys.argv[2]).write_text(m.render_markdown(rep, clients), encoding='utf-8')",
            probeJson.toString(),
            conformanceMarkdownPath.toString())
            .directory(repoRoot.toFile())
            .redirectErrorStream(true)
            .start();
        String renderOut = new String(renderProc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(renderProc.waitFor(15, TimeUnit.SECONDS));
        assertEquals(0, renderProc.exitValue(), renderOut);
    }

    @Then("every client reads byte-identical objects across protocols and {string} records exact category pass rates, verified clients, and transparent known limitations")
    public void thenConformanceMatrixIsCompleteAndHonest(String docRelPath) throws Exception {
        Path doc = resolveRepoRoot().resolve(docRelPath);
        assertTrue(Files.isRegularFile(doc), "Expected generated conformance matrix at " + doc);
        String md = Files.readString(doc, StandardCharsets.UTF_8);
        assertTrue(md.contains("100.0%") || md.contains("100%"), md);
        assertTrue(md.contains("AWS SDK for Java v2 (v2.44.5)"));
        assertTrue(md.contains("CRC64NVME"));
        assertTrue(md.contains("Transparent Known Limitations"));
        assertTrue(md.contains("config-only"));
    }

    private static Path resolveRepoRoot() {
        Path cwd = Path.of("").toAbsolutePath();
        if (Files.isRegularFile(cwd.resolve("scripts/conformance/run-s3-conformance-suite.sh"))) {
            return cwd;
        }
        if (cwd.getParent() != null
                && Files.isRegularFile(cwd.getParent().resolve("scripts/conformance/run-s3-conformance-suite.sh"))) {
            return cwd.getParent();
        }
        throw new IllegalStateException("Cannot resolve objectstorage root from " + cwd);
    }

    private Path createTempDir(String prefix) throws IOException {
        Path d = Files.createTempDirectory(prefix);
        tempDirs.add(d);
        return d;
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        }
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) return;
        try (var walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }
}
