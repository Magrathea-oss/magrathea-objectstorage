package com.example.magrathea.bootstrap.lifecycle;

import tools.jackson.databind.JsonNode;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Black-box S3 runners over an isolated real storage-engine JVM and its health calendar. */
public final class S3LifecycleExpirationSteps {

    private static final String BUCKET = "lifecycle-expiration-archive";
    private static final String TASK_ID = "local-s3-lifecycle-expiration";
    private static final String ROOT_MARKER = ".lifecycle-expiration-owned-test-root";
    private static final tools.jackson.databind.ObjectMapper JSON =
            new tools.jackson.databind.ObjectMapper();

    private String clientName;
    private String requirement;
    private Path storageRoot;
    private Path processLog;
    private Process application;
    private Instant objectClock;
    private long lifecycleBaselineCycles = -1;
    private int s3Port;
    private int adminPort;
    private WebTestClient s3Client;
    private WebTestClient adminClient;

    @Before
    public void resetScenario() throws Exception {
        stopApplication();
        clientName = null;
        requirement = null;
        storageRoot = null;
        processLog = null;
        application = null;
        objectClock = null;
        lifecycleBaselineCycles = -1;
        s3Client = null;
        adminClient = null;
    }

    @After
    public void stopScenarioApplication() throws Exception {
        stopApplication();
    }

    @Given("the {string} runner uses the storage-engine profile, real S3 listener, and isolated persistent root {string} for requirement {string}")
    public void selectValidationMode(String client, String root, String requirement) throws Exception {
        this.clientName = client;
        this.requirement = requirement;
        this.storageRoot = Path.of(root).toAbsolutePath().normalize();
        if (!"REQ-S3-007-F".equals(requirement) && !"REQ-S3-007-G".equals(requirement)
                && !"REQ-S3-007-H".equals(requirement)) {
            throw new AssertionError("Unexpected lifecycle requirement: " + requirement);
        }
        prepareOwnedRoot(storageRoot);
        processLog = storageRoot.resolveSibling(
                storageRoot.getFileName() + "-process.log");
    }

    @Given("bucket {string} exists with versioning and object-lock configuration disabled")
    public void createUnversionedUnlockedBucket(String bucket) throws Exception {
        requireRunning();
        assertEquals(BUCKET, bucket);
        if (isAwsCli()) {
            AwsResult result = aws("s3api", "create-bucket", "--bucket", bucket);
            assertEquals(0, result.exitCode(), result.output());
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.put().uri("/" + bucket)
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(),
                "CreateBucket returned " + result.getStatus() + ": " + bodyText(result.getResponseBody()));
    }

    @Given("the controlled object clock is set to {string}")
    public void startAtControlledObjectTime(String instant) throws Exception {
        if (application != null) {
            throw new IllegalStateException("controlled clock can be set only before process startup");
        }
        startApplication(Instant.parse(instant));
    }

    @When("the {string} stores object {string} in bucket {string} with bytes {string}")
    public void storeObject(String client, String key, String bucket, String content) throws Exception {
        assertEquals(clientName, client);
        assertEquals(BUCKET, bucket);
        byte[] bytes = content.getBytes(StandardCharsets.UTF_8);
        if (isAwsCli()) {
            Path body = storageRoot.resolve(".put-object-" + UUID.randomUUID());
            Files.write(body, bytes);
            try {
                AwsResult result = aws("s3api", "put-object", "--bucket", bucket,
                        "--key", key, "--body", body.toString());
                assertEquals(0, result.exitCode(), result.output());
            } finally {
                Files.deleteIfExists(body);
            }
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.put()
                .uri(objectUri(bucket, key))
                .contentType(MediaType.APPLICATION_OCTET_STREAM)
                .bodyValue(bytes)
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(),
                "PutObject returned " + result.getStatus() + ": " + bodyText(result.getResponseBody()));
    }

    @When("the storage-engine process restarts on the same persistent root after the controlled object clock advances by {string}")
    public void restartWithAdvancedObjectClock(String durationText) throws Exception {
        requireRunning();
        Instant advanced = objectClock.plus(Duration.parse(durationText));
        stopApplication();
        startApplication(advanced);
    }

    @When("the {string} calls PutBucketLifecycleConfiguration to apply enabled lifecycle rule {string} to bucket {string} for prefix {string} with expiration after {int} day")
    public void putLifecycleRule(String client, String ruleId, String bucket,
                                 String prefix, int days) throws Exception {
        assertEquals(clientName, client);
        assertEquals(BUCKET, bucket);
        if (isAwsCli()) {
            String configuration = "{\"Rules\":[{\"ID\":\"" + ruleId
                    + "\",\"Filter\":{\"Prefix\":\"" + prefix
                    + "\"},\"Status\":\"Enabled\",\"Expiration\":{\"Days\":"
                    + days + "}}]}";
            AwsResult result = aws("s3api", "put-bucket-lifecycle-configuration",
                    "--bucket", bucket, "--lifecycle-configuration", configuration);
            assertEquals(0, result.exitCode(), result.output());
            return;
        }
        String xml = "<LifecycleConfiguration><Rule><ID>" + ruleId
                + "</ID><Status>Enabled</Status><Filter><Prefix>" + prefix
                + "</Prefix></Filter><Expiration><Days>" + days
                + "</Days></Expiration></Rule></LifecycleConfiguration>";
        EntityExchangeResult<byte[]> result = s3Client.put()
                .uri("/" + bucket + "?lifecycle")
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(xml)
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(),
                "PutBucketLifecycleConfiguration returned " + result.getStatus()
                        + ": " + bodyText(result.getResponseBody()));
    }

    @When("the {string} calls PutBucketLifecycleConfiguration to apply enabled lifecycle rule {string} to bucket {string} for prefix {string} with expiration date {string}")
    public void putLifecycleRuleWithDate(String client, String ruleId, String bucket,
                                         String prefix, String date) throws Exception {
        assertEquals(clientName, client);
        assertEquals(BUCKET, bucket);
        if (isAwsCli()) {
            var rule = Map.of("ID", ruleId, "Filter", Map.of("Prefix", prefix),
                    "Status", "Enabled", "Expiration", Map.of("Date", date));
            String configuration = JSON.writeValueAsString(Map.of("Rules", List.of(rule)));
            AwsResult result = aws("s3api", "put-bucket-lifecycle-configuration",
                    "--bucket", bucket, "--lifecycle-configuration", configuration);
            assertEquals(0, result.exitCode(), result.output());
            return;
        }
        String xml = "<LifecycleConfiguration><Rule><ID>" + ruleId
                + "</ID><Status>Enabled</Status><Filter><Prefix>" + prefix
                + "</Prefix></Filter><Expiration><Date>" + date
                + "</Date></Expiration></Rule></LifecycleConfiguration>";
        EntityExchangeResult<byte[]> result = s3Client.put()
                .uri("/" + bucket + "?lifecycle")
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(xml)
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(),
                "PutBucketLifecycleConfiguration returned " + result.getStatus()
                        + ": " + bodyText(result.getResponseBody()));
    }

    @Then("the {string} calls GetBucketLifecycleConfiguration and reads back exactly one enabled {string} rule for prefix {string} with expiration after {int} day")
    public void readBackLifecycleRule(String client, String ruleId, String prefix, int days)
            throws Exception {
        assertEquals(clientName, client);
        if (isAwsCli()) {
            AwsResult result = aws("s3api", "get-bucket-lifecycle-configuration",
                    "--bucket", BUCKET);
            assertEquals(0, result.exitCode(), result.output());
            JsonNode rules = JSON.readTree(result.output()).path("Rules");
            assertEquals(1, rules.size(), result.output());
            JsonNode rule = rules.get(0);
            assertEquals(ruleId, rule.path("ID").asText(), result.output());
            assertEquals("Enabled", rule.path("Status").asText(), result.output());
            JsonNode prefixNode = rule.path("Filter").path("Prefix");
            if (prefixNode.isMissingNode()) {
                prefixNode = rule.path("Prefix");
            }
            assertEquals(prefix, prefixNode.asText(), result.output());
            assertEquals(days, rule.path("Expiration").path("Days").asInt(), result.output());
            captureLifecycleBaseline();
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.get()
                .uri("/" + BUCKET + "?lifecycle")
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(),
                "GetBucketLifecycleConfiguration returned " + result.getStatus());
        String xml = bodyText(result.getResponseBody());
        assertEquals(1, count(xml, "<Rule>"), xml);
        assertTrue(xml.contains("<ID>" + ruleId + "</ID>"), xml);
        assertTrue(xml.contains("<Status>Enabled</Status>"), xml);
        assertTrue(xml.contains("<Filter><Prefix>" + prefix + "</Prefix></Filter>"), xml);
        assertTrue(xml.contains("<Days>" + days + "</Days>"), xml);
        captureLifecycleBaseline();
    }

    @Then("the {string} calls GetBucketLifecycleConfiguration and reads back exactly one enabled {string} rule for prefix {string} with expiration date {string}")
    public void readBackLifecycleRuleWithDate(String client, String ruleId, String prefix, String date)
            throws Exception {
        assertEquals(clientName, client);
        if (isAwsCli()) {
            AwsResult result = aws("s3api", "get-bucket-lifecycle-configuration",
                    "--bucket", BUCKET);
            assertEquals(0, result.exitCode(), result.output());
            JsonNode rules = JSON.readTree(result.output()).path("Rules");
            assertEquals(1, rules.size(), result.output());
            JsonNode rule = rules.get(0);
            assertEquals(ruleId, rule.path("ID").asText(), result.output());
            assertEquals("Enabled", rule.path("Status").asText(), result.output());
            JsonNode prefixNode = rule.path("Filter").path("Prefix");
            if (prefixNode.isMissingNode()) {
                prefixNode = rule.path("Prefix");
            }
            assertEquals(prefix, prefixNode.asText(), result.output());
            assertEquals(expirationInstant(date), expirationInstant(
                    rule.path("Expiration").path("Date").asText()), result.output());
            captureLifecycleBaseline();
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.get()
                .uri("/" + BUCKET + "?lifecycle")
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(),
                "GetBucketLifecycleConfiguration returned " + result.getStatus());
        String xml = bodyText(result.getResponseBody());
        assertEquals(1, count(xml, "<Rule>"), xml);
        assertTrue(xml.contains("<ID>" + ruleId + "</ID>"), xml);
        assertTrue(xml.contains("<Status>Enabled</Status>"), xml);
        assertTrue(xml.contains("<Filter><Prefix>" + prefix + "</Prefix></Filter>"), xml);
        assertTrue(xml.contains("<Date>" + date + "</Date>"), xml);
        captureLifecycleBaseline();
    }

    private void captureLifecycleBaseline() throws Exception {
        lifecycleBaselineCycles = readBackendStatus().path("maintenance")
                .path("cyclesCompleted").asLong();
    }

    @When("the next independent calendar-owned lifecycle-maintenance page completes")
    public void waitForScheduledLifecyclePage() throws Exception {
        requireRunning();
        if (lifecycleBaselineCycles < 0) {
            throw new IllegalStateException("lifecycle rule setup did not capture a calendar baseline");
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        String lastStatus = "<not observed>";
        while (System.nanoTime() < deadline) {
            JsonNode status = readBackendStatus();
            lastStatus = status.toString();
            JsonNode maintenance = status.path("maintenance");
            JsonNode task = maintenance.path("tasks").path(TASK_ID);
            if (maintenance.path("cyclesCompleted").asLong() > lifecycleBaselineCycles
                    && task.path("outcome").asText().startsWith("COMPLETED")
                    && task.path("failed").asLong() == 0) {
                return;
            }
            if (application == null || !application.isAlive()) {
                throw new AssertionError("storage-engine process exited before maintenance completed\n"
                        + readLogTail());
            }
            Thread.sleep(100);
        }
        throw new AssertionError("no independent calendar-owned lifecycle page completed; last Admin status: "
                + lastStatus + "\n" + readLogTail());
    }

    @Then("GetObject for {string} in bucket {string} returns {int} with S3 error {string}")
    public void getObjectReturnsS3Error(String key, String bucket, int expectedStatus,
                                        String expectedCode) throws Exception {
        if (isAwsCli()) {
            Path output = storageRoot.resolve(".missing-download-" + UUID.randomUUID());
            AwsResult result = aws("s3api", "get-object", "--bucket", bucket,
                    "--key", key, output.toString());
            try {
                assertTrue(result.exitCode() != 0, result.output());
                assertTrue(result.output().contains(expectedCode), result.output());
            } finally {
                Files.deleteIfExists(output);
            }
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.get()
                .uri(objectUri(bucket, key))
                .exchange().expectBody(byte[].class).returnResult();
        assertEquals(expectedStatus, result.getStatus().value(), bodyText(result.getResponseBody()));
        assertTrue(bodyText(result.getResponseBody()).contains("<Code>" + expectedCode + "</Code>"),
                bodyText(result.getResponseBody()));
    }

    @Then("ListObjectsV2 for bucket {string} omits {string}")
    public void listOmitsExpiredKey(String bucket, String key) throws Exception {
        if (isAwsCli()) {
            AwsResult result = aws("s3api", "list-objects-v2", "--bucket", bucket);
            assertEquals(0, result.exitCode(), result.output());
            JsonNode listing = JSON.readTree(result.output());
            assertFalse(result.output().contains(key), result.output());
            assertEquals(2, listing.path("Contents").size(), result.output());
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.get()
                .uri("/" + bucket + "?list-type=2")
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(), bodyText(result.getResponseBody()));
        String xml = bodyText(result.getResponseBody());
        assertFalse(xml.contains("<Key>" + key + "</Key>"), xml);
        assertTrue(xml.contains("<Key>tmp/current-report.json</Key>"), xml);
        assertTrue(xml.contains("<Key>retained/expired-report.json</Key>"), xml);
    }

    @Then("ListObjectsV2 for bucket {string} contains only {string}")
    public void listContainsOnly(String bucket, String expectedKey) throws Exception {
        if (isAwsCli()) {
            AwsResult result = aws("s3api", "list-objects-v2", "--bucket", bucket);
            assertEquals(0, result.exitCode(), result.output());
            JsonNode contents = JSON.readTree(result.output()).path("Contents");
            assertEquals(1, contents.size(), result.output());
            assertEquals(expectedKey, contents.get(0).path("Key").asText(), result.output());
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.get()
                .uri("/" + bucket + "?list-type=2")
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(), bodyText(result.getResponseBody()));
        String xml = bodyText(result.getResponseBody());
        assertEquals(1, count(xml, "<Key>"), xml);
        assertTrue(xml.contains("<Key>" + expectedKey + "</Key>"), xml);
    }

    @Then("GetObject for {string} in bucket {string} returns exact bytes {string}")
    public void getObjectReturnsExactBytes(String key, String bucket, String expected)
            throws Exception {
        byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);
        if (isAwsCli()) {
            Path output = storageRoot.resolve(".download-" + UUID.randomUUID());
            AwsResult result = aws("s3api", "get-object", "--bucket", bucket,
                    "--key", key, output.toString());
            assertEquals(0, result.exitCode(), result.output());
            try {
                assertArrayEquals(expectedBytes, Files.readAllBytes(output));
            } finally {
                Files.deleteIfExists(output);
            }
            return;
        }
        EntityExchangeResult<byte[]> result = s3Client.get()
                .uri(objectUri(bucket, key))
                .exchange().expectBody(byte[].class).returnResult();
        assertEquals(200, result.getStatus().value(), bodyText(result.getResponseBody()));
        assertArrayEquals(expectedBytes, result.getResponseBody());
    }

    private void startApplication(Instant instant) throws Exception {
        objectClock = instant;
        s3Port = freePort();
        adminPort = freePort();
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add(S3LifecycleAcceptanceApplication.class.getName());
        command.add("--spring.profiles.active=storage-engine");
        command.add("--spring.main.banner-mode=off");
        command.add("--server.port=" + s3Port);
        command.add("--admin.server.port=" + adminPort);
        command.add("--admin.api.enabled=true");
        command.add("--admin.security.enabled=false");
        command.add("--s3.security.enabled=false");
        command.add("--storage.engine.filesystem.root=" + storageRoot);
        command.add("--storage.engine.policies.dir=" + repositoryRoot()
                .resolve("storage-engine-reactive-infrastructure/src/main/resources/storage-policies"));
        command.add("--storage.health.enabled=true");
        command.add("--storage.health.cron=*/1 * * * * *");
        command.add("--storage.health.zone=UTC");
        command.add("--storage.health.jitter=0s");
        command.add("--storage.health.maximum-cycle-duration=5s");
        command.add("--storage.health.maximum-records=64");
        command.add("--storage.health.maximum-deletions=64");
        command.add("--storage.health.readiness-required=false");
        command.add("--storage.engine.integrity.scrub.enabled=false");
        command.add("--magrathea.acceptance.object-clock=" + instant);

        ProcessBuilder builder = new ProcessBuilder(command)
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(processLog.toFile()));
        builder.environment().put("AWS_ACCESS_KEY_ID", "lifecycle-test-access");
        builder.environment().put("AWS_SECRET_ACCESS_KEY", "lifecycle-test-secret");
        builder.environment().put("AWS_DEFAULT_REGION", "us-east-1");
        builder.environment().put("AWS_EC2_METADATA_DISABLED", "true");
        builder.environment().put("AWS_PAGER", "");
        builder.environment().remove("AWS_PROFILE");
        application = builder.start();
        s3Client = webClient(s3Port);
        adminClient = webClient(adminPort);
        awaitReady();
    }

    private void awaitReady() throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        Throwable lastFailure = null;
        while (System.nanoTime() < deadline) {
            if (application == null || !application.isAlive()) {
                throw new AssertionError("storage-engine process exited during startup\n" + readLogTail());
            }
            try {
                s3Client.get().uri("/").exchange()
                        .expectStatus().isOk();
                adminClient.get().uri("/admin/live").exchange()
                        .expectStatus().isOk();
                return;
            } catch (Throwable failure) {
                lastFailure = failure;
                Thread.sleep(100);
            }
        }
        throw new AssertionError("storage-engine listeners did not become ready\n" + readLogTail(),
                lastFailure);
    }

    private JsonNode readBackendStatus() throws Exception {
        EntityExchangeResult<byte[]> result = adminClient.get().uri("/admin/backend-status")
                .exchange().expectBody(byte[].class).returnResult();
        assertTrue(result.getStatus().is2xxSuccessful(), bodyText(result.getResponseBody()));
        return JSON.readTree(result.getResponseBody());
    }

    private AwsResult aws(String... arguments) throws Exception {
        List<String> command = new ArrayList<>();
        command.add("aws");
        command.addAll(List.of(arguments));
        command.add("--endpoint-url");
        command.add("http://127.0.0.1:" + s3Port);
        command.add("--region");
        command.add("us-east-1");
        command.add("--no-cli-pager");
        command.add("--output");
        command.add("json");
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().put("AWS_ACCESS_KEY_ID", "lifecycle-test-access");
        builder.environment().put("AWS_SECRET_ACCESS_KEY", "lifecycle-test-secret");
        builder.environment().put("AWS_DEFAULT_REGION", "us-east-1");
        builder.environment().put("AWS_EC2_METADATA_DISABLED", "true");
        builder.environment().put("AWS_PAGER", "");
        builder.environment().remove("AWS_PROFILE");
        Process cli = builder.start();
        byte[] output;
        try (var stream = cli.getInputStream()) {
            if (!cli.waitFor(30, TimeUnit.SECONDS)) {
                cli.destroyForcibly();
                throw new AssertionError("AWS CLI timed out: " + command);
            }
            output = stream.readAllBytes();
        }
        return new AwsResult(cli.exitValue(), new String(output, StandardCharsets.UTF_8));
    }

    private void stopApplication() throws Exception {
        Process process = application;
        application = null;
        if (process == null) {
            return;
        }
        process.destroy();
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            if (!process.waitFor(5, TimeUnit.SECONDS)) {
                throw new AssertionError("test-owned storage-engine process would not stop");
            }
        }
    }

    private void prepareOwnedRoot(Path root) throws IOException {
        if (!Files.exists(root)) {
            Files.createDirectories(root);
            Files.writeString(root.resolve(ROOT_MARKER), "owned by S3 lifecycle acceptance tests\n");
            return;
        }
        Path marker = root.resolve(ROOT_MARKER);
        if (!Files.isRegularFile(marker)) {
            try (var entries = Files.list(root)) {
                if (entries.findAny().isPresent()) {
                    throw new IOException("Refusing to clear unmarked lifecycle test root: " + root);
                }
            }
            Files.writeString(marker, "owned by S3 lifecycle acceptance tests\n");
            return;
        }
        try (var paths = Files.walk(root)) {
            for (Path path : paths.filter(candidate -> !candidate.equals(root)
                            && !candidate.equals(marker))
                    .sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private void requireRunning() {
        if (clientName == null || application == null || !application.isAlive()) {
            throw new IllegalStateException("lifecycle acceptance listener is not running");
        }
    }

    private boolean isAwsCli() {
        return "AWS CLI".equals(clientName);
    }

    private static WebTestClient webClient(int port) {
        return WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + port)
                .responseTimeout(Duration.ofSeconds(10))
                .build();
    }

    private static String objectUri(String bucket, String key) {
        return "/" + bucket + "/" + key;
    }

    private static String bodyText(byte[] bytes) {
        return bytes == null ? "" : new String(bytes, StandardCharsets.UTF_8);
    }

    private static Instant expirationInstant(String value) {
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException timestampNotParseable) {
            return LocalDate.parse(value).atStartOfDay(ZoneOffset.UTC).toInstant();
        }
    }

    private static int count(String value, String token) {
        int count = 0;
        int offset = 0;
        while ((offset = value.indexOf(token, offset)) >= 0) {
            count++;
            offset += token.length();
        }
        return count;
    }

    private String readLogTail() {
        if (processLog == null || !Files.isRegularFile(processLog)) {
            return "<no process log>";
        }
        try {
            String log = Files.readString(processLog);
            return log.substring(Math.max(0, log.length() - 16_000));
        } catch (IOException failure) {
            return "<failed to read process log: " + failure + ">";
        }
    }

    private static Path repositoryRoot() throws IOException {
        Path current = Path.of(System.getProperty("user.dir")).toAbsolutePath().normalize();
        while (current != null) {
            if (Files.isDirectory(current.resolve(
                    "storage-engine-reactive-infrastructure/src/main/resources/storage-policies"))) {
                return current;
            }
            current = current.getParent();
        }
        throw new IOException("Could not locate the repository storage-policy catalog");
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    private record AwsResult(int exitCode, String output) { }
}
