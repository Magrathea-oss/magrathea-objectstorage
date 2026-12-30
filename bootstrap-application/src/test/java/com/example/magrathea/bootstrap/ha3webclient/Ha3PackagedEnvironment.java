package com.example.magrathea.bootstrap.ha3webclient;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Destructive, opt-in packaged fixed-HA3 process and volume orchestration. */
final class Ha3PackagedEnvironment implements AutoCloseable {
    static final String NODE_A = "11111111-1111-4111-8111-111111111111";
    static final String NODE_B = "22222222-2222-4222-8222-222222222222";
    static final String NODE_C = "33333333-3333-4333-8333-333333333333";

    private static final Pattern UPSTREAM = Pattern.compile("upstream=([^ ]+)");
    private static final Duration COMMAND_TIMEOUT = Duration.ofMinutes(10);
    private static final Duration CONVERGENCE_TIMEOUT = Duration.ofMinutes(5);

    private final Path root;
    private String composeFile;
    private String composeProjectName = "magrathea-ha3";
    private String volumeNamePrefix = "magrathea-ha3";
    private String javaToolOptions = "";
    private final String accessKey;
    private final String secretKey;
    private final String imageTag;
    private final int s3Port;
    private Map<String, Integer> adminPorts;
    private String resolvedContainerCli;
    private boolean directPodmanHostMode;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final HttpClient adminClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3)).build();
    private boolean started;

    Ha3PackagedEnvironment() {
        this.root = projectRoot();
        this.composeFile = environment("MAGRATHEA_COMPOSE_FILE", "docker-compose.yml");
        this.accessKey = environment("MAGRATHEA_S3_ACCESS_KEY", "ha3-webtest-access");
        this.secretKey = environment("MAGRATHEA_S3_SECRET_KEY",
                "ha3-webtest-secret-value-at-least-32");
        this.imageTag = environment("MAGRATHEA_IMAGE_TAG", "ha3-local");
        this.s3Port = integerEnvironment("MAGRATHEA_S3_PORT", 19443);
        this.adminPorts = Map.of(
                "magrathea-a", integerEnvironment("MAGRATHEA_ADMIN_PORT_A", 9101),
                "magrathea-b", integerEnvironment("MAGRATHEA_ADMIN_PORT_B", 9102),
                "magrathea-c", integerEnvironment("MAGRATHEA_ADMIN_PORT_C", 9103));
    }

    Path root() { return root; }
    String endpoint() { return "https://127.0.0.1:" + s3Port; }
    String composeFile() { return composeFile; }
    String composeProjectName() { return composeProjectName; }
    String volumeNamePrefix() { return volumeNamePrefix; }
    boolean started() { return started; }
    Path caCertificate() { return root.resolve("deploy/ha3/runtime/pki/ca/ca.crt"); }
    String accessKey() { return accessKey; }
    String secretKey() { return secretKey; }
    boolean isDirectPodmanHostMode() { return directPodmanHostMode; }

    synchronized String containerCli() {
        if (resolvedContainerCli != null) {
            return resolvedContainerCli;
        }
        if (runIgnoringFailure(List.of("docker", "version")).exitCode() == 0) {
            resolvedContainerCli = "docker";
        } else if (runIgnoringFailure(List.of("podman", "--version")).exitCode() == 0) {
            resolvedContainerCli = "podman";
        } else {
            resolvedContainerCli = "docker";
        }
        return resolvedContainerCli;
    }

    private boolean hasComposeProvider(String cli) {
        return runIgnoringFailure(List.of(cli, "compose", "version")).exitCode() == 0;
    }

    String containerNameForService(String service) {
        return composeProjectName + "-" + service + "-1";
    }

    void startClean() throws Exception {
        String cli = containerCli();
        requireCommand(cli, "--version");
        if (!Files.isRegularFile(caCertificate())) {
            runChecked(List.of("bash", "deploy/ha3/generate-runtime-secrets.sh"));
        }
        runIgnoringFailure(compose("down", "--volumes", "--remove-orphans"));
        runChecked(compose("up", "--detach"));
        started = true;
        waitAllConverged();
    }

    /**
     * Start the soak deployment from its already preflighted profile under a unique Compose
     * project and volume namespace. The profile path is confined to this checkout, and no command
     * in this soak can down or remove another deployment's fixed HA3 volumes.
     */
    void startClean(Ha3ResourceProfile profile, String runId) throws Exception {
        Path selected = root.resolve(profile.composeFile()).normalize();
        if (!selected.startsWith(root) || !Files.isRegularFile(selected)) {
            throw new IllegalStateException("profile Compose file is missing or escapes the checkout: "
                    + profile.composeFile());
        }
        if (runId == null || !runId.matches("[a-z0-9]{8,24}")) {
            throw new IllegalArgumentException("invalid disposable HA3 soak run id");
        }
        composeFile = root.relativize(selected).toString();
        if (composeFile.endsWith("docker-compose.host-validation.yml")
                && System.getenv("MAGRATHEA_ADMIN_PORT_A") == null) {
            adminPorts = Map.of(
                    "magrathea-a", 19101,
                    "magrathea-b", 19102,
                    "magrathea-c", 19103);
        }
        composeProjectName = "magrathea-ha3-soak-" + runId;
        volumeNamePrefix = profile.volumeNamePrefix() + "-" + runId;
        javaToolOptions = profile.expectedJavaToolOptions() == null
                ? "" : profile.expectedJavaToolOptions();
        if (volumeNamePrefix.length() > 63) {
            throw new IllegalArgumentException("disposable Compose volume prefix is too long");
        }
        String cli = containerCli();
        requireCommand(cli, "--version");
        directPodmanHostMode = "podman".equals(cli)
                && !hasComposeProvider(cli)
                && composeFile.endsWith("docker-compose.host-validation.yml");
        if (!directPodmanHostMode) {
            runChecked(compose("config", "--quiet"));
        }
        if (!profile.limitsAbsent()) {
            throw new IllegalStateException("the selected host-validation Compose file has no declared "
                    + "resource overrides for the requested bounded profile");
        }
        assertHostPortsAvailable();
        if (!Files.isRegularFile(caCertificate())) {
            runChecked(List.of("bash", "deploy/ha3/generate-runtime-secrets.sh"));
        }
        tearDownDeployment();
        try {
            if (directPodmanHostMode) {
                startDirectPodmanHostValidation();
            } else {
                runChecked(compose("up", "--detach"));
            }
            started = true;
            waitAllConverged();
        } catch (Exception failure) {
            tearDownDeployment();
            started = false;
            throw failure;
        }
    }

    private void assertHostPortsAvailable() throws IOException {
        List<Integer> ports = new ArrayList<>(List.of(18001, 18002, 18003,
                18441, 18442, 18443, 19001, 19002, 19003));
        ports.addAll(adminPorts.values());
        ports.add(s3Port);
        for (int port : ports.stream().distinct().toList()) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(false);
                socket.bind(new InetSocketAddress(port));
            } catch (IOException occupied) {
                throw new IOException("abort HA3 soak: host TCP port " + port
                        + " is already occupied; no existing service will be stopped", occupied);
            }
        }
    }

    void stop(String service) throws Exception {
        if (directPodmanHostMode) {
            runChecked(List.of(containerCli(), "stop", "-t", "45", containerNameForService(service)));
            return;
        }
        runChecked(compose("stop", "--timeout", "45", service));
    }

    void start(String service) throws Exception {
        if (directPodmanHostMode) {
            runChecked(List.of(containerCli(), "start", containerNameForService(service)));
            return;
        }
        CommandResult result = runChecked(compose("ps", "-aq", service));
        String container = result.output().trim();
        if (container.isEmpty()) throw new IllegalStateException("missing container for " + service);
        runChecked(List.of(containerCli(), "start", container));
    }

    void restartAll() throws Exception {
        runChecked(compose("restart", "magrathea-a", "magrathea-b", "magrathea-c"));
        waitAllConverged();
    }

    void waitAllConverged() throws Exception {
        waitConverged("magrathea-a", NODE_A);
        waitConverged("magrathea-b", NODE_B);
        waitConverged("magrathea-c", NODE_C);
    }

    void waitSurvivorQuorum(String stoppedService) throws Exception {
        long deadline = System.nanoTime() + CONVERGENCE_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            boolean ready = true;
            for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
                if (service.equals(stoppedService)) continue;
                JsonNode cluster = clusterStatus(service);
                ready &= cluster != null
                        && cluster.path("quorum").path("available").asBoolean(false)
                        && cluster.path("readyForSupportedReads").asBoolean(false)
                        && cluster.path("readyForSupportedWrites").asBoolean(false);
            }
            if (ready) return;
            Thread.sleep(1000);
        }
        throw new IllegalStateException("surviving quorum did not become ready after stopping "
                + stoppedService);
    }

    JsonNode clusterStatus(String service) throws Exception {
        Integer port = adminPorts.get(service);
        if (port == null) throw new IllegalArgumentException("unknown service " + service);
        try {
            HttpRequest request = HttpRequest.newBuilder(
                            URI.create("http://127.0.0.1:" + port + "/admin/backend-status"))
                    .timeout(Duration.ofSeconds(4)).GET().build();
            HttpResponse<String> response = adminClient.send(request,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) return null;
            return objectMapper.readTree(response.body()).path("cluster");
        } catch (IOException failure) {
            return null;
        }
    }

    JsonNode jvmRuntimeMetrics(String service) {
        Integer port = adminPorts.get(service);
        if (port == null) return null;
        try {
            HttpRequest request = HttpRequest.newBuilder(
                            URI.create("http://127.0.0.1:" + port + "/admin/reports/metrics"))
                    .timeout(Duration.ofSeconds(3)).GET().build();
            HttpResponse<String> response = adminClient.send(request,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) return null;
            JsonNode metrics = objectMapper.readTree(response.body()).path("jvmMemoryAndThreads");
            return metrics.isObject() ? metrics : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    /** Raw Admin Control Plane response (status + body) for one node. */
    record AdminResponse(int status, String body) {
        JsonNode json() throws Exception {
            return new ObjectMapper().readTree(body == null ? "" : body);
        }
    }

    AdminResponse adminRequest(String service, String method, String path, String jsonBody) throws Exception {
        Integer port = adminPorts.get(service);
        if (port == null) throw new IllegalArgumentException("unknown service " + service);
        HttpRequest.Builder builder = HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + port + path))
                .timeout(Duration.ofSeconds(15));
        if ("POST".equals(method)) {
            builder.header("Content-Type", "application/json")
                   .POST(HttpRequest.BodyPublishers.ofString(
                           jsonBody == null ? "{}" : jsonBody, StandardCharsets.UTF_8));
        } else {
            builder.GET();
        }
        HttpResponse<String> response = adminClient.send(builder.build(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        return new AdminResponse(response.statusCode(), response.body());
    }

    String serviceForRequest(String marker) throws Exception {
        Thread.sleep(500);
        String logs = directPodmanHostMode
                ? runChecked(List.of(containerCli(), "logs",
                        containerNameForService("s3-load-balancer"))).output()
                : runChecked(compose("logs", "--no-color", "--no-log-prefix",
                        "s3-load-balancer")).output();
        String selected = null;
        for (String line : logs.split("\\R")) {
            if (line.contains(marker)) selected = line;
        }
        if (selected == null) throw new IllegalStateException(
                "NGINX did not record request marker " + marker);
        Matcher matcher = UPSTREAM.matcher(selected);
        if (!matcher.find()) throw new IllegalStateException("missing upstream in " + selected);
        String address = matcher.group(1);
        return switch (address) {
            case "127.0.0.1:19001" -> "magrathea-a";
            case "127.0.0.1:19002" -> "magrathea-b";
            case "127.0.0.1:19003" -> "magrathea-c";
            default -> serviceForContainerAddress(address);
        };
    }

    void removeNodeBVolume() throws Exception {
        stop("magrathea-b");
        runChecked(compose("rm", "--force", "magrathea-b"));
        runIgnoringFailure(compose("rm", "--force", "ha3-secrets-init"));
        runChecked(List.of("docker", "volume", "rm", "magrathea-ha3-node-b"));
        runChecked(List.of("docker", "volume", "create", "magrathea-ha3-node-b"));
        runChecked(List.of("docker", "run", "--rm", "--network", "none",
                "--volume", "magrathea-ha3-node-b:/data", "alpine:3.21", "sh", "-ec",
                "chown 10001:10001 /data && chmod 700 /data"));
    }

    void createEmptyNodeB() throws Exception {
        runChecked(compose("up", "--detach", "--no-deps", "magrathea-b"));
    }

    void assertWrongNodeBIdentityRejected() throws Exception {
        stop("magrathea-b");
        CommandResult wrong = run(compose("run", "--rm", "--no-deps", "-e",
                "MAGRATHEA_CLUSTER_NODE_ID=C", "magrathea-b"), COMMAND_TIMEOUT);
        if (wrong.exitCode() == 0) {
            throw new AssertionError("rebuilt B accepted fixed identity C");
        }
        start("magrathea-b");
        waitAllConverged();
    }

    void captureEvidence(String scenarioSlug) {
        if (!started) return;
        try {
            Path evidence = root.resolve("target/ep10/production-ha/evidence/webtestclient")
                    .resolve(scenarioSlug);
            Files.createDirectories(evidence);
            if (directPodmanHostMode) {
                Files.writeString(evidence.resolve("compose-ps.txt"),
                        runIgnoringFailure(List.of(containerCli(), "ps", "-a",
                                "--filter", "name=" + composeProjectName)).output());
                StringBuilder combinedLogs = new StringBuilder();
                for (String svc : List.of("magrathea-a", "magrathea-b", "magrathea-c", "s3-load-balancer")) {
                    combinedLogs.append("=== ").append(svc).append(" ===\n")
                            .append(runIgnoringFailure(List.of(containerCli(), "logs",
                                    containerNameForService(svc))).output())
                            .append("\n");
                }
                Files.writeString(evidence.resolve("compose.log"), combinedLogs.toString());
            } else {
                Files.writeString(evidence.resolve("compose-ps.txt"),
                        runIgnoringFailure(compose("ps", "-a")).output());
                Files.writeString(evidence.resolve("compose.log"),
                        runIgnoringFailure(compose("logs", "--no-color")).output());
            }
            for (String service : adminPorts.keySet()) {
                JsonNode cluster = clusterStatus(service);
                if (cluster != null) Files.writeString(evidence.resolve(service + "-cluster.json"),
                        objectMapper.writerWithDefaultPrettyPrinter().writeValueAsString(cluster));
            }
        } catch (Exception ignored) {
            // Primary scenario failure remains authoritative.
        }
    }

    @Override public void close() {
        if (!started) return;
        tearDownDeployment();
        started = false;
    }

    private void tearDownDeployment() {
        if (directPodmanHostMode) {
            String cli = containerCli();
            for (String svc : List.of("s3-load-balancer", "magrathea-a", "magrathea-b",
                    "magrathea-c", "ha3-secrets-init")) {
                runIgnoringFailure(List.of(cli, "rm", "-f", containerNameForService(svc)));
            }
            for (String volSuffix : List.of("secrets", "node-a", "node-b", "node-c")) {
                runIgnoringFailure(List.of(cli, "volume", "rm", "-f",
                        volumeNamePrefix + "-" + volSuffix));
            }
            return;
        }
        runIgnoringFailure(compose("down", "--volumes", "--remove-orphans"));
    }

    private void startDirectPodmanHostValidation() throws Exception {
        String cli = containerCli();
        String secretsVol = volumeNamePrefix + "-secrets";
        String nodeAVol = volumeNamePrefix + "-node-a";
        String nodeBVol = volumeNamePrefix + "-node-b";
        String nodeCVol = volumeNamePrefix + "-node-c";
        for (String vol : List.of(secretsVol, nodeAVol, nodeBVol, nodeCVol)) {
            runChecked(List.of(cli, "volume", "create", vol));
        }
        String initScript = "test -s /input/pki/ca/ca.crt && "
                + "test -s /input/security/s3-master.key && "
                + "rm -rf /output/pki /output/security && "
                + "mkdir -p /output/pki/ca /output/pki/nodes /output/pki/load-balancer /output/security && "
                + "cp /input/pki/ca/ca.crt /output/pki/ca/ca.crt && "
                + "cp -R /input/pki/nodes/. /output/pki/nodes/ && "
                + "cp -R /input/pki/load-balancer/. /output/pki/load-balancer/ && "
                + "cp /input/security/s3-master.key /output/security/s3-master.key && "
                + "chown -R 10001:10001 /output && "
                + "find /output -type d -exec chmod 700 {} + && "
                + "find /output -type f -name '*.key' -exec chmod 600 {} + && "
                + "find /output -type f -name '*.crt' -exec chmod 644 {} + && "
                + "chmod 755 /output /output/pki /output/pki/load-balancer /output/pki/ca && "
                + "chmod 644 /output/pki/load-balancer/tls.key && "
                + "for r in /node-a /node-b /node-c; do mkdir -p \"$r\" && chown 10001:10001 \"$r\" && chmod 700 \"$r\"; done";
        runChecked(List.of(
                cli, "run", "--rm", "--network", "none", "--user", "0:0",
                "-v", root.resolve("deploy/ha3/runtime") + ":/input:ro",
                "-v", secretsVol + ":/output",
                "-v", nodeAVol + ":/node-a",
                "-v", nodeBVol + ":/node-b",
                "-v", nodeCVol + ":/node-c",
                "alpine:3.21", "/bin/sh", "-ec", initScript));

        String image = environment("MAGRATHEA_IMAGE", "magrathea/objectstorage") + ":" + imageTag;
        startDirectPodmanNode(cli, image, "magrathea-a", "A", 19001, 19101, nodeAVol, secretsVol);
        startDirectPodmanNode(cli, image, "magrathea-b", "B", 19002, 19102, nodeBVol, secretsVol);
        startDirectPodmanNode(cli, image, "magrathea-c", "C", 19003, 19103, nodeCVol, secretsVol);

        for (int adminPort : List.of(19101, 19102, 19103)) {
            waitAdminHealth(adminPort);
        }

        // Write a rootless-safe nginx config copy that puts temp/pid under /tmp instead of /var/cache/nginx
        String baseNginx = Files.readString(root.resolve("deploy/ha3/nginx-host-validation.conf"),
                StandardCharsets.UTF_8);
        String rootlessNginx = "pid /tmp/nginx.pid;\n" + baseNginx.replace(
                "http {",
                "http {\n    client_body_temp_path /tmp/client_temp;\n"
                        + "    proxy_temp_path /tmp/proxy_temp;\n"
                        + "    fastcgi_temp_path /tmp/fastcgi_temp;\n"
                        + "    uwsgi_temp_path /tmp/uwsgi_temp;\n"
                        + "    scgi_temp_path /tmp/scgi_temp;");
        Path runtimeNginxConf = root.resolve("target/ep10/production-ha/nginx-host-validation-" + composeProjectName + ".conf");
        Files.createDirectories(runtimeNginxConf.getParent());
        Files.writeString(runtimeNginxConf, rootlessNginx, StandardCharsets.UTF_8);

        runChecked(List.of(
                cli, "run", "-d",
                "--name", containerNameForService("s3-load-balancer"),
                "--network", "host",
                "--pids-limit", "0",
                "--security-opt", "no-new-privileges:true",
                "--tmpfs", "/tmp:rw,nosuid,size=64m,mode=1777",
                "-v", runtimeNginxConf + ":/etc/nginx/nginx.conf:ro",
                "-v", secretsVol + ":/run/magrathea:ro",
                "nginx:1.27-alpine"));
    }

    private void startDirectPodmanNode(
            String cli, String image, String service, String nodeLetter,
            int serverPort, int adminPort, String dataVol, String secretsVol) throws Exception {
        List<String> cmd = new ArrayList<>(List.of(
                cli, "run", "-d",
                "--name", containerNameForService(service),
                "--network", "host",
                "--read-only",
                "--tmpfs", "/tmp:rw,exec,nosuid,size=256m,mode=1777",
                "--pids-limit", "0",
                "--security-opt", "no-new-privileges:true",
                "--cap-drop", "ALL",
                "--stop-timeout", "45",
                "-v", dataVol + ":/app/data/node",
                "-v", secretsVol + ":/run/magrathea:ro",
                "-e", "JAVA_TOOL_OPTIONS=" + javaToolOptions,
                "-e", "SPRING_PROFILES_ACTIVE=storage-engine,cluster",
                "-e", "MAGRATHEA_OBJECT_STORE_BACKEND=storage-engine",
                "-e", "S3_API_ENABLED=true",
                "-e", "ADMIN_API_ENABLED=true",
                "-e", "SERVER_SHUTDOWN=graceful",
                "-e", "SPRING_LIFECYCLE_TIMEOUT_PER_SHUTDOWN_PHASE=30s",
                "-e", "SERVER_PORT=" + serverPort,
                "-e", "ADMIN_SERVER_PORT=" + adminPort,
                "-e", "MAGRATHEA_CLUSTER_NODE_ID=" + nodeLetter,
                "-e", "STORAGE_ENGINE_FILESYSTEM_ROOT=/app/data/node/storage-engine",
                "-e", "STORAGE_ENGINE_POLICIES_DIR=/app/config/storage-policies",
                "-e", "STORAGE_ENGINE_DEVICES_DIR=/app/config/storage-devices",
                "-e", "STORAGE_ENGINE_DISKSETS_DIR=/app/config/disk-sets",
                "-e", "MAGRATHEA_CLUSTER_TOPOLOGY_EPOCH=fixed-ha3-v1",
                "-e", "MAGRATHEA_CLUSTER_POLICY_EPOCH=replica-n3-w2-v1",
                "-e", "MAGRATHEA_CLUSTER_ROOTS_IDENTITY=/app/data/node/identity",
                "-e", "MAGRATHEA_CLUSTER_ROOTS_RATIS=/app/data/node/ratis",
                "-e", "MAGRATHEA_CLUSTER_ROOTS_OBJECTS=/app/data/node/objects",
                "-e", "MAGRATHEA_CLUSTER_ROOTS_TEMPORARY=/app/data/node/temporary",
                "-e", "MAGRATHEA_CLUSTER_ROOTS_RUNTIME=/app/data/node/runtime",
                "-e", "MAGRATHEA_CLUSTER_TLS_CONTROL_TRUST_CERTIFICATE=/run/magrathea/pki/ca/ca.crt",
                "-e", "MAGRATHEA_CLUSTER_TLS_DATA_TRUST_CERTIFICATE=/run/magrathea/pki/ca/ca.crt",
                "-e", "MAGRATHEA_CLUSTER_TLS_CONTROL_CERTIFICATE=/run/magrathea/pki/nodes/" + nodeLetter + "/control.crt",
                "-e", "MAGRATHEA_CLUSTER_TLS_CONTROL_PRIVATE_KEY=/run/magrathea/pki/nodes/" + nodeLetter + "/control.key",
                "-e", "MAGRATHEA_CLUSTER_TLS_DATA_CERTIFICATE=/run/magrathea/pki/nodes/" + nodeLetter + "/data.crt",
                "-e", "MAGRATHEA_CLUSTER_TLS_DATA_PRIVATE_KEY=/run/magrathea/pki/nodes/" + nodeLetter + "/data.key",
                "-e", "MAGRATHEA_CLUSTER_PEERS_0_NAME=A",
                "-e", "MAGRATHEA_CLUSTER_PEERS_0_ID=11111111-1111-4111-8111-111111111111",
                "-e", "MAGRATHEA_CLUSTER_PEERS_0_CONTROL_ADDRESS=127.0.0.1:18001",
                "-e", "MAGRATHEA_CLUSTER_PEERS_0_DATA_ADDRESS=127.0.0.1:18441",
                "-e", "MAGRATHEA_CLUSTER_PEERS_0_FAILURE_DOMAIN=failure-domain-a",
                "-e", "MAGRATHEA_CLUSTER_PEERS_1_NAME=B",
                "-e", "MAGRATHEA_CLUSTER_PEERS_1_ID=22222222-2222-4222-8222-222222222222",
                "-e", "MAGRATHEA_CLUSTER_PEERS_1_CONTROL_ADDRESS=127.0.0.1:18002",
                "-e", "MAGRATHEA_CLUSTER_PEERS_1_DATA_ADDRESS=127.0.0.1:18442",
                "-e", "MAGRATHEA_CLUSTER_PEERS_1_FAILURE_DOMAIN=failure-domain-b",
                "-e", "MAGRATHEA_CLUSTER_PEERS_2_NAME=C",
                "-e", "MAGRATHEA_CLUSTER_PEERS_2_ID=33333333-3333-4333-8333-333333333333",
                "-e", "MAGRATHEA_CLUSTER_PEERS_2_CONTROL_ADDRESS=127.0.0.1:18003",
                "-e", "MAGRATHEA_CLUSTER_PEERS_2_DATA_ADDRESS=127.0.0.1:18443",
                "-e", "MAGRATHEA_CLUSTER_PEERS_2_FAILURE_DOMAIN=failure-domain-c",
                "-e", "STORAGE_HEALTH_CRON=*/5 * * * * *",
                "-e", "STORAGE_HEALTH_JITTER=0s",
                "-e", "MAGRATHEA_CLUSTER_ANTI_ENTROPY_PAGE_SIZE=64",
                "-e", "S3_SECURITY_ENABLED=true",
                "-e", "S3_SECURITY_REGION=us-east-1",
                "-e", "S3_SECURITY_CREDENTIALS_0_ACCESS_KEY=" + accessKey,
                "-e", "S3_SECURITY_CREDENTIALS_0_SECRET_KEY=" + secretKey,
                "-e", "S3_SECURITY_CREDENTIALS_0_PRINCIPAL=ha3-operator",
                "-e", "S3_SECURITY_ALLOW_RULES_0_PRINCIPAL=ha3-operator",
                "-e", "S3_SECURITY_ALLOW_RULES_0_ACTION=*",
                "-e", "S3_SECURITY_ALLOW_RULES_0_BUCKET=*",
                "-e", "S3_SECURITY_ALLOW_RULES_0_KEY_PREFIX=",
                "-e", "S3_SECURITY_KEY_FILE=/run/magrathea/security/s3-master.key",
                "-e", "S3_SECURITY_AUDIT_FILE=/app/data/node/runtime/s3-security-audit.jsonl",
                "-e", "ADMIN_SECURITY_ENABLED=false",
                image));
        runChecked(cmd);
    }

    private void waitAdminHealth(int adminPort) throws Exception {
        long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        while (System.nanoTime() < deadline) {
            try {
                HttpRequest req = HttpRequest.newBuilder(
                                URI.create("http://127.0.0.1:" + adminPort + "/admin/health"))
                        .timeout(Duration.ofSeconds(3)).GET().build();
                HttpResponse<String> resp = adminClient.send(req,
                        HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                if (resp.statusCode() == 200) {
                    return;
                }
            } catch (IOException ignored) {
                // still booting
            }
            Thread.sleep(1000);
        }
        throw new IllegalStateException("Node admin health did not become HTTP 200 on port " + adminPort);
    }

    private void waitConverged(String service, String expectedNode) throws Exception {
        long deadline = System.nanoTime() + CONVERGENCE_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            JsonNode cluster = clusterStatus(service);
            if (cluster != null
                    && expectedNode.equals(cluster.path("localNodeId").asText())
                    && cluster.path("quorum").path("available").asBoolean(false)
                    && cluster.path("readyForSupportedReads").asBoolean(false)
                    && cluster.path("readyForSupportedWrites").asBoolean(false)
                    && cluster.path("members").size() == 3
                    && allMembersServing(cluster.path("members"))
                    && cluster.path("convergence").path("placementScanComplete")
                            .asBoolean(false)
                    && cluster.path("convergence").path("targetsInspected").asLong(-1)
                            >= cluster.path("convergence").path("exactTargetsObserved").asLong(0)
                    && cluster.path("convergence").path("corruptTargetsObserved").asLong(-1) == 0
                    && cluster.path("repairs").path("backlog").asLong(-1) == 0
                    && cluster.path("repairs").path("integrityFailures").asLong(-1) == 0
                    && !cluster.path("degraded").asBoolean(true)) {
                return;
            }
            Thread.sleep(1000);
        }
        throw new IllegalStateException("Admin status did not converge for " + service);
    }

    private static boolean allMembersServing(JsonNode members) {
        if (members == null || !members.isObject() || members.size() != 3) {
            return false;
        }
        for (JsonNode member : members.valueStream().toList()) {
            if (!member.path("serving").asBoolean(false)) {
                return false;
            }
        }
        return true;
    }

    private String serviceForContainerAddress(String address) throws Exception {
        String ip = address.substring(0, address.lastIndexOf(':'));
        for (String service : List.of("magrathea-a", "magrathea-b", "magrathea-c")) {
            String container = runChecked(compose("ps", "-q", service)).output().trim();
            String candidate = runChecked(List.of("docker", "inspect", "-f",
                    "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container))
                    .output().trim();
            if (candidate.equals(ip)) return service;
        }
        throw new IllegalStateException("cannot map NGINX upstream " + address);
    }

    private List<String> compose(String... arguments) {
        List<String> command = new ArrayList<>(List.of(containerCli(), "compose", "-p",
                composeProjectName, "-f", composeFile));
        command.addAll(Arrays.asList(arguments));
        return command;
    }

    private CommandResult runChecked(List<String> command) throws Exception {
        CommandResult result = run(command, COMMAND_TIMEOUT);
        if (result.exitCode() != 0) {
            throw new IllegalStateException("command failed (" + result.exitCode() + "): "
                    + String.join(" ", command) + "\n" + result.output());
        }
        return result;
    }

    private CommandResult runIgnoringFailure(List<String> command) {
        try {
            return run(command, COMMAND_TIMEOUT);
        } catch (Exception failure) {
            return new CommandResult(-1, failure.toString());
        }
    }

    private CommandResult run(List<String> command, Duration timeout) throws Exception {
        ProcessBuilder processBuilder = new ProcessBuilder(command)
                .directory(root.toFile()).redirectErrorStream(true);
        Map<String, String> environment = processBuilder.environment();
        environment.put("MAGRATHEA_S3_ACCESS_KEY", accessKey);
        environment.put("MAGRATHEA_S3_SECRET_KEY", secretKey);
        environment.put("MAGRATHEA_IMAGE_TAG", imageTag);
        environment.put("MAGRATHEA_HA3_VOLUME_PREFIX", volumeNamePrefix);
        environment.put("MAGRATHEA_JAVA_TOOL_OPTIONS", javaToolOptions);
        environment.put("COMPOSE_PROJECT_NAME", composeProjectName);
        Process process = processBuilder.start();
        ByteArrayOutputStream captured = new ByteArrayOutputStream();
        Thread reader = Thread.ofVirtual().name("ha3-command-output").start(() -> {
            try {
                process.getInputStream().transferTo(captured);
            } catch (IOException failure) {
                throw new IllegalStateException(failure);
            }
        });
        boolean exited = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!exited) {
            process.destroyForcibly();
            reader.join(Duration.ofSeconds(5));
            throw new IllegalStateException("command timed out: " + String.join(" ", command));
        }
        reader.join();
        return new CommandResult(process.exitValue(), captured.toString(StandardCharsets.UTF_8));
    }

    private void requireCommand(String... command) throws Exception {
        runChecked(List.of(command));
    }

    private static Path projectRoot() {
        String configured = System.getProperty("magrathea.project.root");
        if (configured != null && !configured.isBlank()) {
            return Path.of(configured).toAbsolutePath().normalize();
        }
        Path current = Path.of("").toAbsolutePath().normalize();
        if (Files.isRegularFile(current.resolve("pom.xml"))
                && Files.isDirectory(current.resolve("deploy/ha3"))) return current;
        Path parent = current.getParent();
        if (parent != null && Files.isDirectory(parent.resolve("deploy/ha3"))) return parent;
        throw new IllegalStateException("cannot locate Magrathea project root from " + current);
    }

    private static String environment(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static int integerEnvironment(String name, int fallback) {
        return Integer.parseInt(environment(name, Integer.toString(fallback)));
    }

    private record CommandResult(int exitCode, String output) {
        private CommandResult {
            Objects.requireNonNull(output, "output");
        }
    }
}
