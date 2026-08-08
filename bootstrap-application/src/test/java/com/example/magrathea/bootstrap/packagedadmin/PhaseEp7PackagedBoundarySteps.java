package com.example.magrathea.bootstrap.packagedadmin;

import com.jayway.jsonpath.JsonPath;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Black-box acceptance glue for the repackaged bootstrap JVM. */
public class PhaseEp7PackagedBoundarySteps {

    private static final Duration START_TIMEOUT = Duration.ofSeconds(45);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3);

    private final HttpClient client = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(500))
        .build();

    private boolean s3Enabled;
    private boolean adminEnabled;
    private int s3Port;
    private int adminPort;
    private ServerSocket s3Reservation;
    private ServerSocket adminReservation;
    private Path scenarioRoot;
    private Path logFile;
    private Process process;
    private Integer exitCode;

    @After
    public void stopPackagedApplication() throws Exception {
        closeReservations();
        if (process == null || !process.isAlive()) {
            return;
        }
        process.destroy();
        if (!process.waitFor(15, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            assertThat(process.waitFor(10, TimeUnit.SECONDS))
                .as("packaged application terminates after forced shutdown; log=%s", logText())
                .isTrue();
        }
    }

    @Given("bootstrap configuration enables the S3 Data Plane and disables the Admin Control Plane")
    public void enableS3AndDisableAdmin() throws Exception {
        configureBoundaries(true, false);
    }

    @Given("bootstrap configuration disables the S3 Data Plane and enables the Admin Control Plane")
    public void disableS3AndEnableAdmin() throws Exception {
        configureBoundaries(false, true);
    }

    @Given("bootstrap configuration disables the S3 Data Plane and the Admin Control Plane")
    public void disableBothBoundaries() throws Exception {
        configureBoundaries(false, false);
    }

    @Given("bootstrap configuration enables the S3 Data Plane and the Admin Control Plane on different ephemeral ports")
    public void enableBothBoundaries() throws Exception {
        configureBoundaries(true, true);
    }

    @When("the application starts with an ephemeral S3 port")
    public void startWithEphemeralS3Port() throws Exception {
        startPackagedApplication();
    }

    @When("the application starts with Admin security disabled for the trusted test boundary")
    public void startWithTrustedAdminBoundary() throws Exception {
        startPackagedApplication();
    }

    @When("the application starts with reserved S3 and Admin ports")
    public void startWithReservedPorts() throws Exception {
        startPackagedApplication();
    }

    @Then("the reserved Admin port refuses TCP connections")
    public void reservedAdminPortRefusesConnections() {
        assertPortRefusesConnections(adminPort);
    }

    @Then("the reserved S3 port refuses TCP connections")
    public void reservedS3PortRefusesConnections() {
        assertPortRefusesConnections(s3Port);
    }

    @Then("an S3 ListBuckets request on the S3 port returns status {int} with content type {string}")
    public void listBucketsOnS3Port(int status, String contentType) throws Exception {
        invokeAwsCliListBuckets();
        HttpResponse<byte[]> response = request("GET", s3Port, "/", "application/xml");
        assertThat(response.statusCode()).isEqualTo(status);
        assertContentType(response, contentType);
    }

    @Then("GET {string} on the S3 port returns status {int}")
    public void getOnS3Port(String path, int status) throws Exception {
        assertThat(request("GET", s3Port, path, "*/*").statusCode()).isEqualTo(status);
    }

    @Then("GET {string} on the S3 port returns status {int} without HTML content")
    public void getOnS3PortWithoutHtml(String path, int status) throws Exception {
        HttpResponse<byte[]> response = request("GET", s3Port, path, "text/html");
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Content-Type").orElse(""))
            .as("S3 listener must not publish the Admin HTML asset")
            .doesNotContainIgnoringCase("text/html");
    }

    @Then("GET {string} on the Admin port returns status {int} with content type {string}")
    public void getOnAdminPort(String path, int status, String contentType) throws Exception {
        HttpResponse<byte[]> response = request("GET", adminPort, path, "application/json");
        assertThat(response.statusCode()).isEqualTo(status);
        assertContentType(response, contentType);
        assertThat(adminPort).isNotEqualTo(s3Port);
    }

    @Then("PUT {string} on the Admin port returns status {int}")
    public void putOnAdminPort(String path, int status) throws Exception {
        assertThat(request("PUT", adminPort, path, "*/*").statusCode()).isEqualTo(status);
    }

    @Then("the Admin-only bootstrap keeps the process alive until lifecycle shutdown")
    public void adminOnlyBootstrapKeepsProcessAlive() throws Exception {
        assertThat(process).isNotNull();
        assertThat(process.isAlive())
            .as("Admin-only packaged JVM remains alive; log=%s", logText())
            .isTrue();
        assertThat(request("GET", adminPort, "/admin/health", "application/json").statusCode())
            .isEqualTo(200);
    }

    @Then("startup completes without a boundary initialization failure")
    public void startupCompletesWithoutBoundaryFailure() {
        assertThat(exitCode)
            .as("listenerless packaged JVM exit code; log=%s", logText())
            .isZero();
    }

    private void configureBoundaries(boolean enableS3, boolean enableAdmin) throws Exception {
        assertThat(scenarioRoot).as("one boundary configuration per scenario").isNull();
        s3Enabled = enableS3;
        adminEnabled = enableAdmin;
        scenarioRoot = Path.of("target", "ep7-packaged-boundary", UUID.randomUUID().toString())
            .toAbsolutePath();
        Files.createDirectories(scenarioRoot.resolve("home"));
        Files.createDirectories(scenarioRoot.resolve("tmp"));
        logFile = scenarioRoot.resolve("application.log");
        s3Reservation = reserveLoopbackPort();
        adminReservation = reserveLoopbackPort();
        s3Port = s3Reservation.getLocalPort();
        adminPort = adminReservation.getLocalPort();
        assertThat(s3Port).isNotEqualTo(adminPort);
    }

    private void startPackagedApplication() throws Exception {
        assertThat(process).as("packaged process starts once per scenario").isNull();
        releaseEnabledPortReservations();

        Path jar = Path.of(requiredProperty("packaged.application.jar")).toAbsolutePath().normalize();
        assertThat(jar).as("repackaged application JAR").isRegularFile();

        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-jar");
        command.add(jar.toString());
        command.add("--server.port=" + s3Port);
        command.add("--s3.api.enabled=" + s3Enabled);
        command.add("--admin.api.enabled=" + adminEnabled);
        command.add("--admin.server.port=" + adminPort);
        command.add("--admin.security.enabled=false");
        command.add("--spring.profiles.active=storage-engine");
        command.add("--storage.engine.filesystem.root=" + scenarioRoot.resolve("storage"));
        command.add("--storage.engine.filesystem.node-count=1");
        command.add("--spring.main.banner-mode=off");
        command.add("--logging.level.root=WARN");

        ProcessBuilder builder = new ProcessBuilder(command)
            .directory(scenarioRoot.toFile())
            .redirectErrorStream(true)
            .redirectOutput(logFile.toFile());
        builder.environment().clear();
        builder.environment().put("HOME", scenarioRoot.resolve("home").toString());
        builder.environment().put("TMPDIR", scenarioRoot.resolve("tmp").toString());
        builder.environment().put("LANG", "C.UTF-8");
        process = builder.start();

        try {
            if (s3Enabled || adminEnabled) {
                awaitEnabledBoundaries();
            } else {
                awaitListenerlessExit();
            }
        } finally {
            closeReservations();
        }
    }

    private void awaitEnabledBoundaries() throws Exception {
        long deadline = System.nanoTime() + START_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            if (!process.isAlive()) {
                exitCode = process.exitValue();
                throw new AssertionError("packaged application exited before readiness with code "
                    + exitCode + "; log=" + logText());
            }
            boolean s3Ready = !s3Enabled || statusOrUnavailable(s3Port, "/", "application/xml") == 200;
            boolean adminReady = !adminEnabled
                || statusOrUnavailable(adminPort, "/admin/health", "application/json") == 200;
            if (s3Ready && adminReady) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("packaged application did not become ready within "
            + START_TIMEOUT + "; log=" + logText());
    }

    private void awaitListenerlessExit() throws Exception {
        if (!process.waitFor(START_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new AssertionError("listenerless packaged application did not exit within "
                + START_TIMEOUT + "; log=" + logText());
        }
        exitCode = process.exitValue();
    }

    private int statusOrUnavailable(int port, String path, String accept)
            throws InterruptedException {
        try {
            return request("GET", port, path, accept).statusCode();
        } catch (IOException unavailable) {
            return -1;
        }
    }

    private HttpResponse<byte[]> request(String method, int port, String path, String accept)
            throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder()
            .uri(URI.create("http://127.0.0.1:" + port + path))
            .timeout(REQUEST_TIMEOUT)
            .header("Accept", accept);
        if ("PUT".equals(method)) {
            request.PUT(HttpRequest.BodyPublishers.noBody());
        } else {
            request.GET();
        }
        return client.send(request.build(), HttpResponse.BodyHandlers.ofByteArray());
    }

    private void invokeAwsCliListBuckets() throws Exception {
        Path stdout = scenarioRoot.resolve("aws-list-buckets.json");
        Path stderr = scenarioRoot.resolve("aws-list-buckets.stderr.log");
        List<String> command = List.of(
            awsExecutable(),
            "--no-sign-request",
            "--endpoint-url", "http://127.0.0.1:" + s3Port,
            "--region", "us-east-1",
            "--cli-connect-timeout", "3",
            "--cli-read-timeout", "5",
            "s3api", "list-buckets",
            "--output", "json",
            "--no-cli-pager");
        ProcessBuilder builder = new ProcessBuilder(command)
            .directory(scenarioRoot.toFile())
            .redirectOutput(stdout.toFile())
            .redirectError(stderr.toFile());
        String path = System.getenv().getOrDefault("PATH", "/usr/bin:/bin");
        builder.environment().clear();
        builder.environment().put("PATH", path);
        builder.environment().put("HOME", scenarioRoot.resolve("home").toString());
        builder.environment().put("TMPDIR", scenarioRoot.resolve("tmp").toString());
        builder.environment().put("AWS_EC2_METADATA_DISABLED", "true");
        builder.environment().put("AWS_CLI_AUTO_PROMPT", "off");
        builder.environment().put("AWS_PAGER", "");
        builder.environment().put("LANG", "C.UTF-8");

        Process aws = builder.start();
        if (!aws.waitFor(20, TimeUnit.SECONDS)) {
            aws.destroyForcibly();
            aws.waitFor(5, TimeUnit.SECONDS);
            throw new AssertionError("AWS CLI ListBuckets exceeded 20 seconds");
        }
        String error = Files.isRegularFile(stderr) ? Files.readString(stderr) : "";
        assertThat(aws.exitValue())
            .as("AWS CLI ListBuckets exit code; stderr=%s", error)
            .isZero();
        String output = Files.readString(stdout);
        List<?> buckets = JsonPath.read(output, "$.Buckets");
        assertThat(buckets).as("AWS CLI ListBuckets result").isEmpty();
    }

    private static void assertContentType(HttpResponse<?> response, String expected) {
        assertThat(response.headers().firstValue("Content-Type"))
            .as("response Content-Type")
            .hasValueSatisfying(actual -> assertThat(actual).startsWith(expected));
    }

    private static String awsExecutable() {
        String configured = System.getProperty("aws.executable");
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        Path standard = Path.of("/usr/bin/aws");
        return Files.isExecutable(standard) ? standard.toString() : "aws";
    }

    private static ServerSocket reserveLoopbackPort() throws IOException {
        ServerSocket socket = new ServerSocket();
        socket.setReuseAddress(false);
        socket.bind(new InetSocketAddress("127.0.0.1", 0));
        return socket;
    }

    private void releaseEnabledPortReservations() throws IOException {
        if (s3Enabled) {
            s3Reservation.close();
            s3Reservation = null;
        }
        if (adminEnabled) {
            adminReservation.close();
            adminReservation = null;
        }
    }

    private void closeReservations() throws IOException {
        if (s3Reservation != null) {
            s3Reservation.close();
            s3Reservation = null;
        }
        if (adminReservation != null) {
            adminReservation.close();
            adminReservation = null;
        }
    }

    private static void assertPortRefusesConnections(int port) {
        assertThatThrownBy(() -> {
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1", port), 300);
            }
        }).isInstanceOf(IOException.class);
    }

    private String logText() {
        if (logFile == null || !Files.isRegularFile(logFile)) {
            return "<no application log>";
        }
        try {
            byte[] bytes = Files.readAllBytes(logFile);
            int start = Math.max(0, bytes.length - 16_384);
            return new String(bytes, start, bytes.length - start, StandardCharsets.UTF_8);
        } catch (IOException error) {
            return "<unreadable application log: " + error.getMessage() + ">";
        }
    }

    private static String requiredProperty(String name) {
        String value = System.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new AssertionError("Missing required system property: " + name);
        }
        return value;
    }
}
