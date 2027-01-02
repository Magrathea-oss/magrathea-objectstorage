package com.example.magrathea.bootstrap.g11;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.magrathea.bootstrap.MagratheaApplication;
import com.example.magrathea.sambagateway.SambaVfsBinarySocketServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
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
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;

/**
 * End-to-end integration test proving a REAL Samba 4.25.4 {@code /usr/sbin/smbd} daemon
 * loading {@code native/samba-vfs-magrathea/magrathea.so} ({@code vfs_magrathea}) against
 * live Magrathea Object Storage ({@code storage-engine} + S3 SigV4 + WebDAV + Samba VFS
 * binary socket gateway).
 */
final class SambaVfsRealSmbdIntegrationTest {

    private static final String REGION = "us-east-1";
    private static final String ACCESS_KEY = "AKIAREALSMBDKEY";
    private static final String SECRET_KEY = "real-smbd-secret-signing-value";
    private static final String PRINCIPAL_ALICE = "alice";
    private static final String GATEWAY_ID = "samba-gw-1";
    private static final String GATEWAY_CRED = "gw-mtls-cred-1";
    private static final String ALICE_DELEGATION_SECRET = "alice-delegation-secret";
    private static final String BUCKET = "real-smbd-bucket";
    private static final String SHARE = "s3share";
    private static final String SMB_PASS = "MagratheaSmb2027!";

    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE =
            DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC);

    private Path tempRoot;
    private Path catalogRoot;
    private Path sambaRoot;
    private Path stagingDir;
    private Path clientWorkDir;
    private ConfigurableApplicationContext activeContext;
    private Process smbdProcess;
    private int httpPort;
    private int binaryGatewayPort;
    private int smbdPort;
    private HttpClient httpClient;

    @AfterEach
    void tearDown() throws Exception {
        stopSmbd();
        if (activeContext != null) {
            activeContext.close();
            activeContext = null;
        }
        deleteRecursively(tempRoot);
        deleteRecursively(catalogRoot);
        deleteRecursively(sambaRoot);
        deleteRecursively(clientWorkDir);
    }

    @Test
    void realSmbdLoadsMagratheaVfsAndEnforcesFullS3AuthoritativeSemantics() throws Exception {
        Path smbdBin = Path.of("/usr/sbin/smbd");
        Path smbclientBin = Path.of("/usr/sbin/smbclient");
        Path pdbeditBin = Path.of("/usr/sbin/pdbedit");
        Assumptions.assumeTrue(Files.isExecutable(smbdBin), "/usr/sbin/smbd not installed");
        Assumptions.assumeTrue(Files.isExecutable(smbclientBin), "/usr/sbin/smbclient not installed");
        Assumptions.assumeTrue(Files.isExecutable(pdbeditBin), "/usr/sbin/pdbedit not installed");

        Path repoRoot = resolveRepoRoot();
        Path nativeDir = repoRoot.resolve("native/samba-vfs-magrathea");
        Path moduleSo = nativeDir.resolve("magrathea.so");
        Path randomIoProbe = nativeDir.resolve("smbc_random_io_probe");
        assertTrue(Files.exists(moduleSo), "Expected compiled Samba VFS module at " + moduleSo);
        assertTrue(Files.isExecutable(randomIoProbe), "Expected compiled libsmbclient probe at " + randomIoProbe);

        tempRoot = Files.createTempDirectory("magrathea-smbd-engine-");
        catalogRoot = Files.createTempDirectory("magrathea-smbd-catalog-");
        sambaRoot = Files.createTempDirectory("magrathea-smbd-runtime-");
        clientWorkDir = Files.createTempDirectory("magrathea-smbd-client-");

        Path policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        Path devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        Path disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));

        httpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        startMagrathea(policiesDir, devicesDir, disksetsDir);

        // Create bucket with Object Lock enabled so we can test WORM LegalHold=ON via real smbd
        HttpResponse<byte[]> bucketResp = signedS3Request(
                "PUT", "/" + BUCKET, "", new byte[0],
                Map.of("x-amz-bucket-object-lock-enabled", "true"));
        assertEquals(200, bucketResp.statusCode(), "CreateBucket with Object Lock enabled");

        String smbUser = System.getProperty("user.name");
        Path smbConf = prepareSambaConfig(moduleSo, smbUser);
        startSmbd(smbConf);

        // 1. SMB -> S3 & WebDAV (small file + 10 MiB > 8 MiB streaming multipart upload)
        byte[] smallBytes = "Magrathea-Real-smbd-4.25.4-VFS53-Small-Payload!\n".getBytes(StandardCharsets.UTF_8);
        byte[] large10mBytes = new byte[10 * 1024 * 1024];
        new Random(42L).nextBytes(large10mBytes);

        Path localSmall = clientWorkDir.resolve("small.bin");
        Path localLarge = clientWorkDir.resolve("large10m.bin");
        Files.write(localSmall, smallBytes);
        Files.write(localLarge, large10mBytes);

        CmdResult uploadRes = runSmbClient(
                smbUser,
                "mkdir docs; put " + localSmall.toAbsolutePath() + " docs/small.bin; "
                        + "put " + localLarge.toAbsolutePath() + " docs/large10m.bin");
        assertEquals(0, uploadRes.exitCode(), "smbclient upload failed: " + uploadRes.output() + "\n" + readSmbdLogs());

        HttpResponse<byte[]> s3Small = signedS3Request("GET", "/" + BUCKET + "/docs/small.bin", "", new byte[0], Map.of());
        assertEquals(200, s3Small.statusCode(), "S3 GET docs/small.bin");
        assertArrayEquals(smallBytes, s3Small.body(), "S3 small.bin byte mismatch");

        HttpResponse<byte[]> s3Large = signedS3Request("GET", "/" + BUCKET + "/docs/large10m.bin", "", new byte[0], Map.of());
        assertEquals(200, s3Large.statusCode(), "S3 GET docs/large10m.bin");
        assertEquals(sha256Hex(large10mBytes), sha256Hex(s3Large.body()), "S3 10 MiB multipart SHA-256 mismatch");

        CurlResult davSmall = runCurl("GET", "/webdav/" + BUCKET + "/docs/small.bin", null, Map.of());
        assertEquals(200, davSmall.status(), "WebDAV GET docs/small.bin");
        assertArrayEquals(smallBytes, davSmall.body(), "WebDAV small.bin byte mismatch");

        // 2. S3 & WebDAV -> SMB (zero local staging pre-population)
        byte[] fromS3 = "0123456789-ABCDEFGHIJ-KLMNOPQRST-UVWXYZ".getBytes(StandardCharsets.UTF_8);
        byte[] fromDav = "WebDAV-Origin-Visible-Over-Real-SMBD!".getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> putS3 = signedS3Request("PUT", "/" + BUCKET + "/from-s3.txt", "", fromS3, Map.of());
        assertEquals(200, putS3.statusCode(), "S3 PUT from-s3.txt");
        CurlResult putDav = runCurl("PUT", "/webdav/" + BUCKET + "/from-webdav.txt", fromDav, Map.of());
        assertEquals(201, putDav.status(), "WebDAV PUT from-webdav.txt");

        Path outFromS3 = clientWorkDir.resolve("out-from-s3.txt");
        Path outFromDav = clientWorkDir.resolve("out-from-dav.txt");
        CmdResult lsAndGet = runSmbClient(
                smbUser,
                "ls; get from-s3.txt " + outFromS3.toAbsolutePath() + "; "
                        + "get from-webdav.txt " + outFromDav.toAbsolutePath());
        assertEquals(0, lsAndGet.exitCode(), "smbclient ls/get failed: " + lsAndGet.output() + "\n" + readSmbdLogs());
        assertTrue(lsAndGet.output().contains("from-s3.txt"), "smbclient ls missing from-s3.txt: " + lsAndGet.output());
        assertTrue(lsAndGet.output().contains("from-webdav.txt"), "smbclient ls missing from-webdav.txt: " + lsAndGet.output());
        assertArrayEquals(fromS3, Files.readAllBytes(outFromS3), "SMB GET from-s3.txt mismatch");
        assertArrayEquals(fromDav, Files.readAllBytes(outFromDav), "SMB GET from-webdav.txt mismatch");

        // 3. Random-offset partial pwrite & ftruncate via real libsmbclient
        String smbUrl = "smb://127.0.0.1:" + smbdPort + "/" + SHARE + "/from-s3.txt";
        CmdResult probeRes = runCommand(List.of(
                randomIoProbe.toAbsolutePath().toString(),
                smbUrl,
                smbUser,
                SMB_PASS,
                "11",
                "MAGRATHEA!",
                "25"));
        assertEquals(0, probeRes.exitCode(), "smbc_random_io_probe failed: " + probeRes.output());
        HttpResponse<byte[]> patchedS3 = signedS3Request("GET", "/" + BUCKET + "/from-s3.txt", "", new byte[0], Map.of());
        assertEquals(200, patchedS3.statusCode(), "S3 GET patched from-s3.txt");
        assertEquals("0123456789-MAGRATHEA!-KLM",
                new String(patchedS3.body(), StandardCharsets.UTF_8),
                "Random-offset pwrite + ftruncate did not commit exact bytes to S3");

        // 4. rename & rm propagation to S3
        CmdResult renameRm = runSmbClient(smbUser, "rename docs/small.bin docs/renamed.bin; rm from-webdav.txt");
        assertEquals(0, renameRm.exitCode(), "smbclient rename/rm failed: " + renameRm.output());

        HttpResponse<byte[]> renamedGet = signedS3Request("GET", "/" + BUCKET + "/docs/renamed.bin", "", new byte[0], Map.of());
        assertEquals(200, renamedGet.statusCode(), "S3 GET docs/renamed.bin");
        assertArrayEquals(smallBytes, renamedGet.body(), "Renamed object content mismatch");
        assertEquals(404, signedS3Request("GET", "/" + BUCKET + "/docs/small.bin", "", new byte[0], Map.of()).statusCode(),
                "Old key docs/small.bin must be gone");
        assertEquals(404, signedS3Request("GET", "/" + BUCKET + "/from-webdav.txt", "", new byte[0], Map.of()).statusCode(),
                "Deleted key from-webdav.txt must be gone");

        // 5a. S3 BucketPolicy explicit Deny on restricted/* blocks real smbd writes
        String denyPolicy = """
                {
                  "Version": "2012-10-17",
                  "Statement": [
                    {
                      "Sid": "DenyRestrictedPrefix",
                      "Effect": "Deny",
                      "Principal": "*",
                      "Action": ["s3:PutObject", "s3:DeleteObject"],
                      "Resource": "arn:aws:s3:::%s/restricted/*"
                    }
                  ]
                }
                """.formatted(BUCKET);
        HttpResponse<byte[]> policyPut = signedS3Request(
                "PUT", "/" + BUCKET, "policy=", denyPolicy.getBytes(StandardCharsets.UTF_8),
                Map.of("Content-Type", "application/json"));
        assertTrue(policyPut.statusCode() == 200 || policyPut.statusCode() == 204,
                "PutBucketPolicy failed: HTTP " + policyPut.statusCode());

        CmdResult deniedPut = runSmbClient(
                smbUser, "mkdir restricted; put " + localSmall.toAbsolutePath() + " restricted/denied.bin");
        assertTrue(deniedPut.exitCode() != 0 || deniedPut.output().contains("NT_STATUS_ACCESS_DENIED"),
                "Expected NT_STATUS_ACCESS_DENIED on BucketPolicy-denied prefix, got: " + deniedPut.output());
        assertTrue(deniedPut.output().contains("NT_STATUS_ACCESS_DENIED"),
                "Expected NT_STATUS_ACCESS_DENIED in smbclient output: " + deniedPut.output());
        assertEquals(404, signedS3Request("GET", "/" + BUCKET + "/restricted/denied.bin", "", new byte[0], Map.of()).statusCode(),
                "BucketPolicy-denied write must not persist to S3");

        // 5b. WORM Object Lock LegalHold=ON blocks real smbd delete & overwrite
        byte[] legalHoldXml = "<LegalHold xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>ON</Status></LegalHold>"
                .getBytes(StandardCharsets.UTF_8);
        HttpResponse<byte[]> lhResp = signedS3Request(
                "PUT", "/" + BUCKET + "/docs/renamed.bin", "legal-hold=", legalHoldXml,
                Map.of("Content-Type", "application/xml"));
        assertEquals(200, lhResp.statusCode(), "PutObjectLegalHold=ON failed");

        CmdResult wormDel = runSmbClient(smbUser, "rm docs/renamed.bin");
        assertTrue(wormDel.output().contains("NT_STATUS_ACCESS_DENIED"),
                "Expected NT_STATUS_ACCESS_DENIED deleting WORM LegalHold object: " + wormDel.output());

        Path overwriteLocal = clientWorkDir.resolve("overwrite.bin");
        Files.writeString(overwriteLocal, "attempted-worm-overwrite", StandardCharsets.UTF_8);
        CmdResult wormOverwrite = runSmbClient(
                smbUser, "put " + overwriteLocal.toAbsolutePath() + " docs/renamed.bin");
        assertTrue(wormOverwrite.output().contains("NT_STATUS_ACCESS_DENIED"),
                "Expected NT_STATUS_ACCESS_DENIED overwriting WORM LegalHold object: " + wormOverwrite.output());

        HttpResponse<byte[]> wormStillIntact = signedS3Request("GET", "/" + BUCKET + "/docs/renamed.bin", "", new byte[0], Map.of());
        assertEquals(200, wormStillIntact.statusCode(), "WORM-locked object must still exist");
        assertArrayEquals(smallBytes, wormStillIntact.body(), "WORM-locked object bytes must be untouched");

        // 6. Zero-parallel-authority restart proof: stop smbd, wipe entire staging dir, restart smbd, read 10 MiB from S3
        stopSmbd();
        deleteRecursively(stagingDir);
        Files.createDirectories(stagingDir);
        assertFalse(Files.exists(stagingDir.resolve("docs/large10m.bin")), "Staging dir must be empty before restart");

        startSmbd(smbConf);
        Path postRestartLarge = clientWorkDir.resolve("post-restart-large10m.bin");
        CmdResult postRestartRes = runSmbClient(
                smbUser, "ls docs; get docs/large10m.bin " + postRestartLarge.toAbsolutePath());
        assertEquals(0, postRestartRes.exitCode(), "Post-restart smbclient ls/get failed: " + postRestartRes.output());
        assertTrue(postRestartRes.output().contains("large10m.bin"),
                "Post-restart ls docs missing large10m.bin: " + postRestartRes.output());
        assertEquals(sha256Hex(large10mBytes), sha256Hex(Files.readAllBytes(postRestartLarge)),
                "Post-restart 10 MiB SHA-256 mismatch (must hydrate cleanly from S3)");
    }

    private void startMagrathea(Path policiesDir, Path devicesDir, Path disksetsDir) {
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
                        "webdav.api.enabled=true",
                        "webdav.api.basic-enabled=true",
                        "webdav.api.trust-forwarded-proto=true",
                        "samba.gateway.enabled=true",
                        "samba.gateway.port=0",
                        "samba.gateway.binary-socket-enabled=true",
                        "samba.gateway.binary-socket-port=0",
                        "samba.gateway.operation-timeout-millis=30000",
                        "samba.gateway.trusted-gateways." + GATEWAY_ID + "=" + GATEWAY_CRED,
                        "samba.gateway.subject-delegation-secrets." + PRINCIPAL_ALICE + "=" + ALICE_DELEGATION_SECRET,
                        "logging.level.root=WARN")
                .run();
        Environment env = activeContext.getEnvironment();
        httpPort = Integer.parseInt(env.getProperty("local.server.port"));
        binaryGatewayPort = activeContext.getBean(SambaVfsBinarySocketServer.class).boundPort();
    }

    private Path prepareSambaConfig(Path moduleSo, String smbUser) throws Exception {
        stagingDir = createRestrictedDir(sambaRoot.resolve("staging"));
        Path lockDir = createRestrictedDir(sambaRoot.resolve("lock"));
        Path stateDir = createRestrictedDir(sambaRoot.resolve("state"));
        Path cacheDir = createRestrictedDir(sambaRoot.resolve("cache"));
        Path pidDir = createRestrictedDir(sambaRoot.resolve("pid"));
        Path privateDir = createRestrictedDir(sambaRoot.resolve("private"));
        Path ncalrpcDir = createRestrictedDir(sambaRoot.resolve("ncalrpc"));
        createRestrictedDir(ncalrpcDir.resolve("np"));
        Path logsDir = createRestrictedDir(sambaRoot.resolve("logs"));

        try (ServerSocket ss = new ServerSocket(0)) {
            smbdPort = ss.getLocalPort();
        }

        String conf = """
                [global]
                    workgroup = WORKGROUP
                    server string = Magrathea Object Storage SMB VFS Test
                    security = user
                    passdb backend = tdbsam:%s/passdb.tdb
                    interfaces = 127.0.0.1
                    bind interfaces only = yes
                    smb ports = %d
                    disable netbios = yes
                    server min protocol = SMB2
                    load printers = no
                    printing = bsd
                    printcap name = /dev/null
                    disable spoolss = yes
                    lock directory = %s
                    state directory = %s
                    cache directory = %s
                    pid directory = %s
                    private dir = %s
                    ncalrpc dir = %s
                    log file = %s/log.smbd
                    log level = 2
                    max log size = 5000
                    preload modules = %s

                [%s]
                    path = %s
                    read only = no
                    browseable = yes
                    create mask = 0644
                    directory mask = 0755
                    vfs objects = magrathea
                    magrathea:gateway_host = 127.0.0.1
                    magrathea:gateway_port = %d
                    magrathea:bucket = %s
                    magrathea:gateway_principal = %s
                    magrathea:gateway_credential = %s
                    magrathea:subject_id = %s
                    magrathea:subject_secret = %s
                    magrathea:timeout_ms = 25000
                    magrathea:debug_log = %s/vfs-magrathea.log
                """.formatted(
                privateDir.toAbsolutePath(),
                smbdPort,
                lockDir.toAbsolutePath(),
                stateDir.toAbsolutePath(),
                cacheDir.toAbsolutePath(),
                pidDir.toAbsolutePath(),
                privateDir.toAbsolutePath(),
                ncalrpcDir.toAbsolutePath(),
                logsDir.toAbsolutePath(),
                moduleSo.toAbsolutePath(),
                SHARE,
                stagingDir.toAbsolutePath(),
                binaryGatewayPort,
                BUCKET,
                GATEWAY_ID,
                GATEWAY_CRED,
                PRINCIPAL_ALICE,
                ALICE_DELEGATION_SECRET,
                logsDir.toAbsolutePath());

        Path smbConf = sambaRoot.resolve("smb.conf");
        Files.writeString(smbConf, conf, StandardCharsets.UTF_8);

        // Register current UNIX user in isolated tdbsam passdb via pdbedit (works non-root)
        Process pwProc = new ProcessBuilder(
                "/usr/sbin/pdbedit", "-s", smbConf.toAbsolutePath().toString(), "-a", "-t", "-u", smbUser)
                .redirectErrorStream(true)
                .start();
        try (OutputStream os = pwProc.getOutputStream()) {
            os.write((SMB_PASS + "\n" + SMB_PASS + "\n").getBytes(StandardCharsets.UTF_8));
            os.flush();
        }
        String pwOut = new String(pwProc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, pwProc.waitFor(), "pdbedit failed: " + pwOut);
        return smbConf;
    }

    private void startSmbd(Path smbConf) throws Exception {
        Path stdoutLog = sambaRoot.resolve("logs/smbd-stdout.log");
        smbdProcess = new ProcessBuilder(
                "/usr/sbin/smbd", "-F", "--debug-stdout", "-s", smbConf.toAbsolutePath().toString())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(stdoutLog.toFile()))
                .start();
        long deadline = System.currentTimeMillis() + 10_000L;
        while (System.currentTimeMillis() < deadline) {
            if (!smbdProcess.isAlive()) {
                String out = Files.exists(stdoutLog) ? Files.readString(stdoutLog) : "";
                Path logFile = sambaRoot.resolve("logs/log.smbd");
                String logContent = Files.exists(logFile) ? Files.readString(logFile) : "";
                throw new AssertionError("smbd exited prematurely (" + smbdProcess.exitValue()
                        + "): " + out + "\nlog.smbd:\n" + logContent);
            }
            try (Socket s = new Socket()) {
                s.connect(new InetSocketAddress("127.0.0.1", smbdPort), 200);
                return;
            } catch (IOException ignored) {
                Thread.sleep(100);
            }
        }
        throw new AssertionError("Timed out waiting for smbd to listen on 127.0.0.1:" + smbdPort);
    }

    private String readSmbdLogs() {
        StringBuilder sb = new StringBuilder();
        for (String name : List.of("logs/vfs-magrathea.log", "logs/smbd-stdout.log", "logs/log.smbd")) {
            Path p = sambaRoot.resolve(name);
            if (Files.exists(p)) {
                try {
                    String content = Files.readString(p);
                    if (content.length() > 4000) {
                        content = content.substring(content.length() - 4000);
                    }
                    sb.append("=== ").append(name).append(" ===\n").append(content).append("\n");
                } catch (IOException ignored) {
                }
            }
        }
        return sb.toString();
    }

    private void stopSmbd() throws Exception {
        if (smbdProcess != null) {
            smbdProcess.destroy();
            if (!smbdProcess.waitFor(5, TimeUnit.SECONDS)) {
                smbdProcess.destroyForcibly();
                smbdProcess.waitFor(3, TimeUnit.SECONDS);
            }
            smbdProcess = null;
        }
    }

    private CmdResult runSmbClient(String smbUser, String smbCommands) throws Exception {
        return runCommand(List.of(
                "/usr/sbin/smbclient",
                "//127.0.0.1/" + SHARE,
                "-p", Integer.toString(smbdPort),
                "-U", smbUser + "%" + SMB_PASS,
                "--option=client min protocol=SMB2",
                "-c", smbCommands));
    }

    private static CmdResult runCommand(List<String> cmd) throws Exception {
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        boolean finished = p.waitFor(60, TimeUnit.SECONDS);
        if (!finished) {
            p.destroyForcibly();
            throw new AssertionError("Command timed out: " + cmd + "\nOutput: " + output);
        }
        return new CmdResult(p.exitValue(), output);
    }

    private CurlResult runCurl(String method, String path, byte[] body, Map<String, String> headers) throws Exception {
        Path bodyOutFile = Files.createTempFile("smbd-dav-out-", ".bin");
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
                bodyInFile = Files.createTempFile("smbd-dav-in-", ".bin");
                Files.write(bodyInFile, body);
                cmd.add("--data-binary");
                cmd.add("@" + bodyInFile.toAbsolutePath());
            }
            cmd.add("http://127.0.0.1:" + httpPort + path);

            Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String stdout = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            int exit = proc.waitFor();
            assertEquals(0, exit, "curl failed: " + stdout);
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

    private static Path resolveRepoRoot() {
        Path cwd = Path.of("").toAbsolutePath();
        if (Files.isDirectory(cwd.resolve("native/samba-vfs-magrathea"))) {
            return cwd;
        }
        if (cwd.getParent() != null && Files.isDirectory(cwd.getParent().resolve("native/samba-vfs-magrathea"))) {
            return cwd.getParent();
        }
        throw new IllegalStateException("Cannot locate objectstorage repo root from " + cwd);
    }

    private static Path createRestrictedDir(Path dir) throws IOException {
        Files.createDirectories(dir);
        Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"));
        return dir;
    }

    private static byte[] hmac(byte[] key, String data) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(key, "HmacSHA256"));
        return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
    }

    private static String sha256Hex(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static Path extractCatalogDir(Path root, String resourceDir, List<String> files) throws IOException {
        Path outDir = root.resolve(resourceDir);
        Files.createDirectories(outDir);
        for (String name : files) {
            try (InputStream in = SambaVfsRealSmbdIntegrationTest.class.getClassLoader()
                    .getResourceAsStream(resourceDir + "/" + name)) {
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

    private record CmdResult(int exitCode, String output) {
    }

    private record CurlResult(int status, byte[] body) {
    }
}
