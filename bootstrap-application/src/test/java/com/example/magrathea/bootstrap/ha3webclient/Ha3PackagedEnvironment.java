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
    private final String accessKey;
    private final String secretKey;
    private final String imageTag;
    private final int s3Port;
    private final Map<String, Integer> adminPorts;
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

    void startClean() throws Exception {
        requireCommand("docker", "version");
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
        composeProjectName = "magrathea-ha3-soak-" + runId;
        volumeNamePrefix = profile.volumeNamePrefix() + "-" + runId;
        if (volumeNamePrefix.length() > 63) {
            throw new IllegalArgumentException("disposable Compose volume prefix is too long");
        }
        requireCommand("docker", "version");
        runChecked(compose("config", "--quiet"));
        if (!profile.limitsAbsent()) {
            throw new IllegalStateException("the selected host-validation Compose file has no declared "
                    + "resource overrides for the requested bounded profile");
        }
        if (!profile.jvmDefaultsUnrestricted()) {
            throw new IllegalStateException("the selected host-validation Compose file cannot enforce "
                    + "the profile's JVM ceilings");
        }
        assertHostPortsAvailable();
        if (!Files.isRegularFile(caCertificate())) {
            runChecked(List.of("bash", "deploy/ha3/generate-runtime-secrets.sh"));
        }
        runIgnoringFailure(compose("down", "--volumes", "--remove-orphans"));
        try {
            runChecked(compose("up", "--detach"));
            started = true;
            waitAllConverged();
        } catch (Exception failure) {
            runIgnoringFailure(compose("down", "--volumes", "--remove-orphans"));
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
        runChecked(compose("stop", "--timeout", "45", service));
    }

    void start(String service) throws Exception {
        CommandResult result = runChecked(compose("ps", "-aq", service));
        String container = result.output().trim();
        if (container.isEmpty()) throw new IllegalStateException("missing container for " + service);
        runChecked(List.of("docker", "start", container));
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
        String logs = runChecked(compose("logs", "--no-color", "--no-log-prefix",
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
            Files.writeString(evidence.resolve("compose-ps.txt"),
                    runIgnoringFailure(compose("ps", "-a")).output());
            Files.writeString(evidence.resolve("compose.log"),
                    runIgnoringFailure(compose("logs", "--no-color")).output());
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
        runIgnoringFailure(compose("down", "--volumes", "--remove-orphans"));
        started = false;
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
                    && cluster.path("convergence").path("placementScanComplete")
                            .asBoolean(false)
                    && cluster.path("convergence").path("targetsInspected").asLong(-1)
                            == cluster.path("convergence").path("exactTargetsObserved").asLong(-2)
                    && cluster.path("convergence").path("missingTargetsObserved").asLong(-1) == 0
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
        List<String> command = new ArrayList<>(List.of("docker", "compose", "-p",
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
