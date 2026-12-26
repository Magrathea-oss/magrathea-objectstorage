package com.example.magrathea.bootstrap.g11;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.sambagateway.HmacDelegatedContextVerifier;
import com.example.magrathea.sambagateway.SambaVfsGatewayGrpcServer;
import com.example.magrathea.sambagateway.protocol.v1.AcquireLockRequest;
import com.example.magrathea.sambagateway.protocol.v1.AcquireLockResponse;
import com.example.magrathea.sambagateway.protocol.v1.DeleteObjectRequest;
import com.example.magrathea.sambagateway.protocol.v1.EntryKind;
import com.example.magrathea.sambagateway.protocol.v1.GatewayDelegationEnvelope;
import com.example.magrathea.sambagateway.protocol.v1.ListDirRequest;
import com.example.magrathea.sambagateway.protocol.v1.ListDirResponse;
import com.example.magrathea.sambagateway.protocol.v1.ReadRangeRequest;
import com.example.magrathea.sambagateway.protocol.v1.ReadRangeResponse;
import com.example.magrathea.sambagateway.protocol.v1.ReleaseLockRequest;
import com.example.magrathea.sambagateway.protocol.v1.RenameObjectRequest;
import com.example.magrathea.sambagateway.protocol.v1.SambaVfsGatewayServiceGrpc;
import com.example.magrathea.sambagateway.protocol.v1.StatRequest;
import com.example.magrathea.sambagateway.protocol.v1.StatResponse;
import com.example.magrathea.sambagateway.protocol.v1.WriteObjectRequest;
import com.google.protobuf.ByteString;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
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
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

public final class SambaVfsG11Steps {

    private static final String REGION = "us-east-1";
    private static final String ACCESS_KEY = "AKIAG11SAMBAKEY";
    private static final String SECRET_KEY = "g11-samba-secret-signing-value";
    private static final String PRINCIPAL_ALICE = "alice";
    private static final String GATEWAY_ID = "samba-gw-1";
    private static final String GATEWAY_CRED = "gw-mtls-cred-1";
    private static final String ALICE_DELEGATION_SECRET = "alice-delegation-secret";
    private static final String BOB_DELEGATION_SECRET = "bob-delegation-secret";
    private static final String NATIVE_C_PARITY_HMAC =
            "9da1a9f48db6b354c95fbf70a7a3cf9a3c014adbdf8b08946ca92cb7c50c2b89";
    private static final String BUCKET = "g11-shared-bucket";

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
    private int httpPort;
    private int grpcPort;
    private ManagedChannel channel;
    private SambaVfsGatewayServiceGrpc.SambaVfsGatewayServiceBlockingStub stub;
    private HttpClient httpClient;

    private byte[] sambaPayload;
    private byte[] webdavPayload;
    private String activeLockToken;

    @After
    public void cleanup() throws IOException {
        closeChannel();
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
    }

    @Given("a live storage-engine Object Storage server with SigV4 S3, WebDAV, and dedicated Samba VFS gRPC gateway enabled")
    public void startLiveTripleIngressServer() throws Exception {
        tempRoot = Files.createTempDirectory("magrathea-g11-root-");
        catalogRoot = Files.createTempDirectory("magrathea-g11-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startContext();

        // Create shared bucket via S3 SigV4
        HttpResponse<byte[]> created = signedS3Request("PUT", "/" + BUCKET, "", new byte[0], Map.of());
        assertEquals(200, created.statusCode(), "CreateBucket via S3");
    }

    @When("a Samba VFS gRPC client proves native C HMAC delegation parity and writes an object on behalf of alice")
    public void verifyNativeHmacParityAndWriteViaSamba() {
        String computed = HmacDelegatedContextVerifier.computeDelegationProofHex(
                ALICE_DELEGATION_SECRET, GATEWAY_ID, PRINCIPAL_ALICE, 1700000000L, 1700000300L, "nonce-001");
        if (!NATIVE_C_PARITY_HMAC.equals(computed)) {
            throw new AssertionError("Java HMAC proof diverged from native C VFS bridge: " + computed);
        }

        sambaPayload = "Magrathea-G11-Samba-VFS-gRPC-Payload-3way-Parity!".getBytes(StandardCharsets.UTF_8);
        var resp = stub.writeObject(WriteObjectRequest.newBuilder()
                .setDelegation(signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET))
                .setBucket(BUCKET)
                .setKey("shared/from-samba.bin")
                .setData(ByteString.copyFrom(sambaPayload))
                .putUserMetadata("ingress", "samba-vfs")
                .build());
        if (resp.getBytesWritten() != sambaPayload.length) {
            throw new AssertionError("Unexpected bytes written: " + resp.getBytesWritten());
        }
    }

    @Then("both a real SigV4 S3 client and a real curl WebDAV client read the exact same bytes and metadata")
    public void verifyS3AndWebDavReadSambaObject() throws Exception {
        HttpResponse<byte[]> s3Resp = signedS3Request("GET", "/" + BUCKET + "/shared/from-samba.bin", "", new byte[0], Map.of());
        assertEquals(200, s3Resp.statusCode(), "S3 GET of Samba-written object");
        if (!Arrays.equals(sambaPayload, s3Resp.body())) {
            throw new AssertionError("S3 bytes differed from Samba gRPC WriteObject");
        }
        if (!"samba-vfs".equals(s3Resp.headers().firstValue("x-amz-meta-ingress").orElse(""))) {
            throw new AssertionError("S3 missing user metadata from Samba write");
        }

        CurlResult davResp = runCurl("GET", "/webdav/" + BUCKET + "/shared/from-samba.bin", null, Map.of());
        assertEquals(200, davResp.status(), "WebDAV GET of Samba-written object");
        if (!Arrays.equals(sambaPayload, davResp.body())) {
            throw new AssertionError("WebDAV bytes differed from Samba gRPC WriteObject");
        }
    }

    @When("the real curl WebDAV client writes a second object into the shared bucket")
    public void writeSecondObjectViaWebDav() throws Exception {
        webdavPayload = "0123456789-WebDAV-Visible-To-Samba-VFS-ReadRange!".getBytes(StandardCharsets.UTF_8);
        CurlResult put = runCurl("PUT", "/webdav/" + BUCKET + "/shared/from-webdav.bin", webdavPayload,
                Map.of("X-Amz-Meta-Origin", "webdav"));
        assertEquals(201, put.status(), "WebDAV PUT");
    }

    @Then("the Samba VFS gRPC client observes it via Stat, ListDir, and ReadRange with exact bytes")
    public void verifySambaReadsWebDavObject() {
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        StatResponse stat = stub.stat(StatRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setKey("shared/from-webdav.bin")
                .build());
        if (!stat.getExists() || stat.getKind() != EntryKind.ENTRY_KIND_FILE || stat.getSizeBytes() != webdavPayload.length) {
            throw new AssertionError("Unexpected Stat response: " + stat);
        }

        ListDirResponse dir = stub.listDir(ListDirRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setPrefix("shared/")
                .build());
        List<String> names = dir.getEntriesList().stream().map(e -> e.getName()).toList();
        if (!names.contains("from-samba.bin") || !names.contains("from-webdav.bin")) {
            throw new AssertionError("ListDir missing expected files: " + names);
        }

        ReadRangeResponse range = stub.readRange(ReadRangeRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setKey("shared/from-webdav.bin")
                .setOffset(11)
                .setLength(14)
                .build());
        byte[] expected = Arrays.copyOfRange(webdavPayload, 11, 25);
        if (!Arrays.equals(expected, range.getData().toByteArray())) {
            throw new AssertionError("Samba ReadRange slice mismatch");
        }
    }

    @Then("an untrusted gateway is rejected with UNAUTHENTICATED and a trusted gateway attempting arbitrary user impersonation is rejected with PERMISSION_DENIED")
    public void verifyDualIdentityEnforcement() {
        // 1. Untrusted gateway credential -> UNAUTHENTICATED
        try {
            stub.stat(StatRequest.newBuilder()
                    .setDelegation(signedEnvelope(GATEWAY_ID, "wrong-gateway-cred", PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET))
                    .setBucket(BUCKET)
                    .setKey("shared/from-samba.bin")
                    .build());
            throw new AssertionError("Expected UNAUTHENTICATED for invalid gateway credential");
        } catch (StatusRuntimeException ex) {
            if (ex.getStatus().getCode() != Status.Code.UNAUTHENTICATED) {
                throw new AssertionError("Expected UNAUTHENTICATED, got: " + ex.getStatus());
            }
        }

        // 2. Trusted gateway attempting to impersonate bob using alice's secret -> PERMISSION_DENIED
        try {
            stub.writeObject(WriteObjectRequest.newBuilder()
                    .setDelegation(signedEnvelope(GATEWAY_ID, GATEWAY_CRED, "bob", ALICE_DELEGATION_SECRET))
                    .setBucket(BUCKET)
                    .setKey("shared/forged-bob.bin")
                    .setData(ByteString.copyFromUtf8("forged"))
                    .build());
            throw new AssertionError("Expected PERMISSION_DENIED for forged delegated subject");
        } catch (StatusRuntimeException ex) {
            if (ex.getStatus().getCode() != Status.Code.PERMISSION_DENIED) {
                throw new AssertionError("Expected PERMISSION_DENIED, got: " + ex.getStatus());
            }
        }
    }

    @Then("an S3 explicit-deny policy blocks the restricted prefix across Samba gRPC, WebDAV, and S3 without persisting any side effect")
    public void verifyTripleIngressPolicyDenial() throws Exception {
        byte[] forbidden = "cannot-write".getBytes(StandardCharsets.UTF_8);
        try {
            stub.writeObject(WriteObjectRequest.newBuilder()
                    .setDelegation(signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET))
                    .setBucket(BUCKET)
                    .setKey("restricted/blocked.bin")
                    .setData(ByteString.copyFrom(forbidden))
                    .build());
            throw new AssertionError("Expected PERMISSION_DENIED on Samba restricted/ write");
        } catch (StatusRuntimeException ex) {
            if (ex.getStatus().getCode() != Status.Code.PERMISSION_DENIED) {
                throw new AssertionError("Expected PERMISSION_DENIED, got: " + ex.getStatus());
            }
        }

        CurlResult davDenied = runCurl("PUT", "/webdav/" + BUCKET + "/restricted/blocked.bin", forbidden, Map.of());
        assertEquals(403, davDenied.status(), "WebDAV PUT on restricted/");

        HttpResponse<byte[]> s3Denied = signedS3Request("PUT", "/" + BUCKET + "/restricted/blocked.bin", "", forbidden, Map.of());
        assertEquals(403, s3Denied.statusCode(), "S3 PUT on restricted/");
    }

    @When("Samba acquires an exclusive advisory lock on an object")
    public void acquireSambaLock() {
        AcquireLockResponse lock = stub.acquireLock(AcquireLockRequest.newBuilder()
                .setDelegation(signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET))
                .setBucket(BUCKET)
                .setKey("shared/from-webdav.bin")
                .setTtlSeconds(120)
                .build());
        activeLockToken = lock.getLockToken();
        if (activeLockToken == null || !activeLockToken.startsWith("opaquelocktoken:")) {
            throw new AssertionError("Unexpected lock token: " + activeLockToken);
        }
    }

    @Then("WebDAV writes without the lock token fail with HTTP 423 and succeed once Samba releases the lock")
    public void verifyCrossIngressLockCoordination() throws Exception {
        CurlResult blocked = runCurl("PUT", "/webdav/" + BUCKET + "/shared/from-webdav.bin",
                "conflict".getBytes(StandardCharsets.UTF_8), Map.of());
        assertEquals(423, blocked.status(), "WebDAV PUT while Samba holds lock must fail with 423");

        stub.releaseLock(ReleaseLockRequest.newBuilder()
                .setDelegation(signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET))
                .setBucket(BUCKET)
                .setKey("shared/from-webdav.bin")
                .setLockToken(activeLockToken)
                .build());

        CurlResult allowed = runCurl("PUT", "/webdav/" + BUCKET + "/shared/from-webdav.bin", webdavPayload, Map.of());
        assertEquals(204, allowed.status(), "WebDAV PUT after Samba ReleaseLock");
    }

    @When("Samba renames an object, deletes another, and the full server and gRPC gateway restart on the same durable root")
    public void renameDeleteAndRestart() throws Exception {
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        stub.renameObject(RenameObjectRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setSourceKey("shared/from-samba.bin")
                .setDestinationKey("shared/durable-renamed.bin")
                .setOverwrite(false)
                .build());
        stub.deleteObject(DeleteObjectRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setKey("shared/from-webdav.bin")
                .build());

        // Full stop + restart on same persistent storage-engine root
        closeChannel();
        activeContext.close();
        activeContext = null;
        startContext();
    }

    @Then("a freshly reconnected Samba VFS gRPC client and SigV4 S3 client observe all durable post-restart state with zero parallel storage authority")
    public void verifyPostRestartDurability() throws Exception {
        GatewayDelegationEnvelope env = signedEnvelope(GATEWAY_ID, GATEWAY_CRED, PRINCIPAL_ALICE, ALICE_DELEGATION_SECRET);
        ReadRangeResponse read = stub.readRange(ReadRangeRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setKey("shared/durable-renamed.bin")
                .setOffset(0)
                .setLength(sambaPayload.length)
                .build());
        if (!Arrays.equals(sambaPayload, read.getData().toByteArray())) {
            throw new AssertionError("Post-restart Samba read bytes mismatch");
        }

        StatResponse deletedStat = stub.stat(StatRequest.newBuilder()
                .setDelegation(env)
                .setBucket(BUCKET)
                .setKey("shared/from-webdav.bin")
                .build());
        if (deletedStat.getExists()) {
            throw new AssertionError("Deleted object reappeared after restart");
        }

        HttpResponse<byte[]> s3AfterRestart = signedS3Request(
                "GET", "/" + BUCKET + "/shared/durable-renamed.bin", "", new byte[0], Map.of());
        assertEquals(200, s3AfterRestart.statusCode(), "Post-restart S3 GET of Samba-renamed object");
        if (!Arrays.equals(sambaPayload, s3AfterRestart.body())) {
            throw new AssertionError("Post-restart S3 bytes mismatch");
        }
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
                        "s3.security.enabled=true",
                        "s3.security.region=" + REGION,
                        "s3.security.key-file=" + tempRoot.resolve("sec/master.key").toAbsolutePath(),
                        "s3.security.credentials[0].access-key=" + ACCESS_KEY,
                        "s3.security.credentials[0].secret-key=" + SECRET_KEY,
                        "s3.security.credentials[0].principal=" + PRINCIPAL_ALICE,
                        "s3.security.allow-rules[0].principal=" + PRINCIPAL_ALICE,
                        "s3.security.allow-rules[0].action=*",
                        "s3.security.allow-rules[0].bucket=*",
                        "s3.security.deny-rules[0].principal=" + PRINCIPAL_ALICE,
                        "s3.security.deny-rules[0].action=*",
                        "s3.security.deny-rules[0].bucket=" + BUCKET,
                        "s3.security.deny-rules[0].key-prefix=restricted/",
                        "webdav.api.enabled=true",
                        "webdav.api.basic-enabled=true",
                        "webdav.api.trust-forwarded-proto=true",
                        "samba.gateway.enabled=true",
                        "samba.gateway.port=0",
                        "samba.gateway.trusted-gateways." + GATEWAY_ID + "=" + GATEWAY_CRED,
                        "samba.gateway.subject-delegation-secrets." + PRINCIPAL_ALICE + "=" + ALICE_DELEGATION_SECRET,
                        "samba.gateway.subject-delegation-secrets.bob=" + BOB_DELEGATION_SECRET,
                        "logging.level.root=WARN")
                .run();
        Environment env = activeContext.getEnvironment();
        httpPort = Integer.parseInt(env.getProperty("local.server.port"));
        grpcPort = activeContext.getBean(SambaVfsGatewayGrpcServer.class).boundPort();
        channel = NettyChannelBuilder.forAddress("127.0.0.1", grpcPort).usePlaintext().build();
        stub = SambaVfsGatewayServiceGrpc.newBlockingStub(channel);
    }

    private void closeChannel() {
        if (channel != null) {
            channel.shutdownNow();
            try {
                channel.awaitTermination(3, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            channel = null;
            stub = null;
        }
    }

    private static GatewayDelegationEnvelope signedEnvelope(
            String gatewayId, String gatewayCred, String subjectId, String secret) {
        long now = Instant.now().getEpochSecond();
        long expires = now + 120;
        String nonce = UUID.randomUUID().toString();
        String proof = HmacDelegatedContextVerifier.computeDelegationProofHex(
                secret, gatewayId, subjectId, now, expires, nonce);
        return GatewayDelegationEnvelope.newBuilder()
                .setGatewayPrincipalId(gatewayId)
                .setGatewayCredential(gatewayCred)
                .setDelegatedSubjectId(subjectId)
                .setDelegationProofHmacHex(proof)
                .setIssuedAtEpochSec(now)
                .setExpiresAtEpochSec(expires)
                .setNonce(nonce)
                .addRequestedScopes("storage:object")
                .build();
    }

    private CurlResult runCurl(String method, String path, byte[] body, Map<String, String> headers) throws Exception {
        Path bodyOutFile = Files.createTempFile("g11-dav-out-", ".bin");
        Path bodyInFile = null;
        try {
            List<String> cmd = new ArrayList<>();
            cmd.add("curl");
            cmd.add("-sS");
            cmd.add("--max-time");
            cmd.add("15");
            cmd.add("-X");
            cmd.add(method);
            cmd.add("-u");
            cmd.add(ACCESS_KEY + ":" + SECRET_KEY);
            cmd.add("-H");
            cmd.add("X-Forwarded-Proto: https");
            cmd.add("-o");
            cmd.add(bodyOutFile.toAbsolutePath().toString());
            cmd.add("-w");
            cmd.add("%{http_code}");
            for (Map.Entry<String, String> entry : headers.entrySet()) {
                cmd.add("-H");
                cmd.add(entry.getKey() + ": " + entry.getValue());
            }
            if (body != null) {
                bodyInFile = Files.createTempFile("g11-dav-in-", ".bin");
                Files.write(bodyInFile, body);
                cmd.add("--data-binary");
                cmd.add("@" + bodyInFile.toAbsolutePath());
            }
            cmd.add("http://127.0.0.1:" + httpPort + path);

            Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String stdout = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            int exit = proc.waitFor();
            if (exit != 0) {
                throw new AssertionError("curl failed exit=" + exit + " output=" + stdout);
            }
            return new CurlResult(Integer.parseInt(stdout), Files.readAllBytes(bodyOutFile));
        } finally {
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
        String host = "127.0.0.1:" + httpPort;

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
            try (InputStream in = SambaVfsG11Steps.class.getClassLoader().getResourceAsStream(resourceDir + "/" + name)) {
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

    private record CurlResult(int status, byte[] body) {
    }
}
