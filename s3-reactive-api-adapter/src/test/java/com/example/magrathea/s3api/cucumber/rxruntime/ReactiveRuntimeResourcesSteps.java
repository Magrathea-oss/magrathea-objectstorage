package com.example.magrathea.s3api.cucumber.rxruntime;

import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class ReactiveRuntimeResourcesSteps {
    private final JsonMapper json = new JsonMapper();
    private Path root;
    private Path jar;
    private Path provenance;
    private String profile;
    private int nodeCount;
    private JsonNode receipt;

    @Given("RX-00 runtime validation uses the Docker-built bootstrap artifact")
    public void packagedArtifact() {
        root = Path.of("").toAbsolutePath();
        while (root != null && !Files.isRegularFile(root.resolve("scripts/reactive-inventory/runtime-resources.py"))) {
            root = root.getParent();
        }
        assertNotNull(root, "repository root not found");
        String artifact = System.getProperty("rx00.runtime.jar");
        String evidence = System.getProperty("rx00.runtime.provenance");
        assertNotNull(artifact, "supply -Drx00.runtime.jar from the Docker builder");
        assertNotNull(evidence, "supply -Drx00.runtime.provenance from the Docker builder receipt");
        jar = Path.of(artifact).toAbsolutePath();
        provenance = Path.of(evidence).toAbsolutePath();
        assertTrue(Files.isRegularFile(jar));
        assertTrue(Files.isRegularFile(provenance));
    }

    @Given("profile {string} runs in {string} isolated JVMs beneath {string}")
    public void profiles(String selected, String count, String directory) {
        assertEquals("target/rx00-runtime-resources", directory);
        profile = selected;
        nodeCount = Integer.parseInt(count);
        assertEquals(selected.contains("cluster") ? 3 : 1, nodeCount);
    }

    @Given("the storage-engine profile has an Admin port occupied by the validation harness")
    public void occupiedPort() {
        profile = "storage-engine";
        nodeCount = 1;
    }

    @When("the production listeners serve the RX-00 resource baseline workload")
    public void workload() throws Exception { run("normal"); }

    @When("the production application fails to bind its Admin listener")
    public void failedStartup() throws Exception { run("bind-failure"); }

    @When("ordinary java -jar processes serve the RX-00 resource baseline workload")
    public void ordinaryLaunchers() throws Exception { run("plain"); }

    @When("{int} peer-authenticated control TLS sessions complete and disconnect from node {string} without a Ratis command")
    public void ratisOwnership(int sessions, String node) throws Exception {
        assertEquals(4, sessions);
        assertEquals("A", node);
        run("ratis-ownership");
    }

    private void run(String mode) throws Exception {
        Files.createDirectories(root.resolve("target"));
        Path output = Files.createTempFile(root.resolve("target"), "rx00-runtime-", ".json");
        Path log = Path.of(output + ".log");
        Process process = new ProcessBuilder("python3", root.resolve("scripts/reactive-inventory/runtime-resources.py").toString(),
                "--root", root.toString(), "--jar", jar.toString(), "--provenance", provenance.toString(),
                "--output", output.toString(), "--profile", profile, "--mode", mode)
                .directory(root.toFile()).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(480, TimeUnit.SECONDS), "runtime harness timed out: " + log);
            assertEquals(0, process.exitValue(), "runtime harness failed; inspect " + log + " and " + output);
            receipt = json.readTree(output.toFile());
            assertFalse(receipt.has("harness_failure"));
            assertEquals(nodeCount, receipt.path("nodes").size());
            assertEquals(profile, receipt.path("profile").asText());
            var pids = new HashSet<Long>();
            var roots = new HashSet<String>();
            for (JsonNode node : receipt.path("nodes")) {
                assertTrue(pids.add(node.path("pid").asLong()));
                for (JsonNode path : node.path("roots")) assertTrue(roots.add(path.asText()), "shared persistent root");
                assertEquals("com.example.magrathea.bootstrap.MagratheaApplication", node.at("/primary_sources/0").asText());
            }
        } finally {
            if (process.isAlive()) {
                List<ProcessHandle> descendants = process.descendants().toList();
                descendants.forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
                process.waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    @Then("bucket {string} contains the exact {int}-byte object {string}")
    public void objectBytes(String bucket, int length, String key) throws Exception {
        JsonNode workload = receipt.path("workload");
        assertEquals(bucket, workload.path("bucket").asText());
        assertEquals(key, workload.path("key").asText());
        byte[] expected = new byte[length];
        for (int offset = 0; offset < length; offset++) expected[offset] = (byte) ((offset * 31 + 17) & 255);
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(expected));
        assertEquals(digest, workload.path("sha256").asText());
        assertEquals(nodeCount, workload.path("reads").size());
        for (JsonNode read : workload.path("reads")) {
            assertEquals(length, read.path("bytes").asInt());
            assertEquals(digest, read.path("sha256").asText());
            assertEquals(length, read.at("/metadata/ContentLength").asInt());
            assertEquals("application/octet-stream", read.at("/metadata/ContentType").asText());
            assertEquals(workload.at("/put/ETag").asText(), read.at("/metadata/ETag").asText());
        }
    }

    @Then("Admin health is read from each real listener without exposing a diagnostic endpoint")
    public void adminListeners() {
        for (JsonNode node : receipt.path("nodes")) {
            assertTrue(node.at("/admin_health/url").asText().endsWith("/admin/health"));
            assertEquals(200, node.at("/admin_health/status").asInt());
            assertEquals("ok", node.at("/admin_health/body/status").asText());
            assertEquals("configuration-as-code", node.at("/admin_health/body/mode").asText());
            assertEquals("/admin/health", node.at("/admin_health/body/_links/self/href").asText());
            if ("plain".equals(receipt.path("mode").asText())) assertTrue(node.path("listener_ready").asBoolean());
            else assertTrue(node.at("/ready/startup_succeeded").asBoolean());
        }
    }

    @Then("multipart requests and cluster expiry share one unambiguous part-store bean")
    public void sharedMultipartStore() {
        for (JsonNode node : receipt.path("nodes")) {
            JsonNode store = node.at("/workload/multipart_store_workload");
            assertEquals(1, store.path("candidate_names").size());
            assertTrue(store.path("handler_shares_instance").asBoolean());
            assertFalse(store.path("primary").asBoolean(true));
            assertFalse(store.path("second_cluster_definition").asBoolean(true));
            if (nodeCount == 3) {
                assertEquals("clusterMultipartPartReclaimStore", store.at("/candidate_names/0").asText());
                assertEquals("com.example.magrathea.bootstrap.ClusterMultipartPartReclaimStore", store.path("class").asText());
                assertEquals(1, store.path("aliases").size());
                assertEquals("clusterS3MultipartPartStore", store.at("/aliases/0").asText());
                assertTrue(store.path("expiry_shares_instance").asBoolean());
            } else {
                assertEquals("s3MultipartPartStore", store.at("/candidate_names/0").asText());
                assertTrue(store.path("aliases").isEmpty());
            }
        }
    }

    @Then("the resource receipt identifies packaged library hashes, selected beans and observed executors")
    public void resourceIdentity() {
        assertTrue(receipt.at("/packaging/jar_sha256").asText().matches("[a-f0-9]{64}"));
        assertTrue(receipt.at("/packaging/builder_image_id").asText().startsWith("sha256:"));
        assertFalse(receipt.path("packaged_libraries").isEmpty());
        for (JsonNode hash : receipt.path("packaged_libraries")) assertTrue(hash.asText().matches("[a-f0-9]{64}"));
        assertEquals(3, receipt.path("classpath_roles").size());
        for (JsonNode node : receipt.path("nodes")) {
            JsonNode sample = node.path("workload");
            assertEquals(2, sample.path("processors").asInt());
            assertFalse(sample.path("beans_workload").isEmpty());
            assertFalse(sample.path("executors_workload").isEmpty());
            assertTrue(sample.path("beans_workload").toString().contains("FileS3SecurityAuditSink"));
            assertTrue(sample.path("executors_workload").toString().contains("BoundedFilesystemAsyncIoExecutor"));
            assertEquals("ch.qos.logback.classic.LoggerContext", sample.path("logger_factory").asText());
            assertFalse(sample.path("root_appenders").isEmpty());
            assertTrue(sample.path("observation_gaps_workload").isArray());
        }
    }

    @Then("HTTP resources are distinguished from data gRPC and relocated Ratis resources")
    public void transports() {
        for (JsonNode node : receipt.path("nodes")) {
            String resources = node.at("/workload/resources_workload").toString();
            assertTrue(resources.contains("io.netty."), "HTTP transport not captured");
            assertTrue(resources.contains("bean/adminWebServer"), "Admin resource owner missing");
            assertTrue(resources.contains("context/"), "S3 resource owner missing");
            if (nodeCount == 3) {
                assertTrue(resources.contains("io.grpc.netty.shaded."), "application gRPC transport not captured");
                assertTrue(resources.contains("org.apache.ratis.thirdparty."), "relocated Ratis transport not captured");
                assertTrue(resources.contains("NameResolver"), "selected gRPC resolver not captured");
                boolean dataTls = false;
                boolean controlTls = false;
                for (JsonNode resource : node.at("/workload/resources_workload")) {
                    if (!resource.has("resource_kind") || !"tls-context".equals(resource.path("resource_kind").asText())) continue;
                    String type = resource.path("class").asText();
                    dataTls |= type.startsWith("io.grpc.netty.shaded.");
                    controlTls |= type.startsWith("org.apache.ratis.thirdparty.");
                }
                assertTrue(dataTls, "selected data gRPC TLS provider not captured");
                assertTrue(controlTls, "selected control gRPC TLS provider not captured");
            }
        }
    }

    @Then("context-close return, executor termination samples and process exit are recorded separately")
    public void closeEvidence() {
        for (JsonNode node : receipt.path("nodes")) {
            assertTrue(node.has("exit_code"));
            assertTrue(node.has("forced_cleanup"));
            assertFalse(node.path("process_alive_after_cleanup").asBoolean());
            if (node.has("closed")) {
                assertTrue(node.at("/closed/context_close_entered").asBoolean());
                assertTrue(node.at("/closed/context_close_returned").asBoolean());
                assertFalse(node.at("/closed/executors_after_observation_delay").isEmpty());
                for (JsonNode executor : node.at("/closed/executors_after_observation_delay")) {
                    assertTrue(executor.has("shutdown"));
                    assertTrue(executor.has("terminated"));
                }
            } else {
                assertTrue(node.has("close_observation_failure"));
            }
            if (node.path("forced_cleanup").asBoolean()) assertFalse(node.path("exit_without_forced_cleanup").asBoolean());
        }
    }

    @Then("the ordinary launchers use no diagnostic main and exit after requested SIGTERM without forced cleanup")
    public void ordinaryLauncherShutdown() {
        assertEquals("plain", receipt.path("mode").asText());
        assertEquals(1, receipt.path("classpath_roles").size());
        assertEquals("ordinary packaged java -jar", receipt.at("/classpath_roles/0").asText());
        for (JsonNode node : receipt.path("nodes")) {
            var command = new java.util.ArrayList<String>();
            node.path("java_command").forEach(argument -> command.add(argument.asText()));
            assertTrue(command.contains("-jar"));
            assertEquals(jar.toString(), command.get(command.indexOf("-jar") + 1));
            assertFalse(command.contains("-cp"));
            assertFalse(command.contains("RuntimeResources"));
            assertFalse(node.has("ready"), "ordinary startup must not invent an observer sample");
            assertEquals("SIGTERM", node.path("requested_shutdown_signal").asText());
            assertEquals(node.path("requested_shutdown_exit").asInt(), node.path("exit_code").asInt());
            assertTrue(List.of(0, 143).contains(node.path("exit_code").asInt()));
            assertFalse(node.path("forced_cleanup").asBoolean(true));
            assertFalse(node.path("process_alive_after_cleanup").asBoolean(true));
        }
    }

    @Then("server callbacks and TLS negotiators identify the same actual Ratis shared executor")
    public void ratisOwnerIdentity() {
        for (JsonNode node : receipt.path("nodes")) {
            JsonNode snapshot = node.at("/workload/ratis_ownership_workload");
            assertOwnershipAvailable(snapshot);
            assertEquals(3, snapshot.path("servers").size());
            for (JsonNode server : snapshot.path("servers")) {
                assertTrue(server.path("callback_matches_executor").asBoolean());
                assertTrue(server.path("negotiator_matches_executor").asBoolean());
                assertTrue(server.path("callback_pool_matches_resource").asBoolean());
                assertTrue(server.path("tls_pool_matches_resource").asBoolean());
            }
        }
    }

    @Then("each disconnected diagnostic session leaves one additional holder reference after its transport closes")
    public void retainedConnectionBorrows() {
        JsonNode observation = receipt.path("ratis_ownership");
        assertEquals("A", observation.path("target_node").asText());
        assertEquals("B", observation.path("certificate_peer").asText());
        assertEquals("CERT_REQUIRED", observation.at("/client_verification/mode").asText());
        assertTrue(observation.at("/client_verification/check_hostname").asBoolean());
        assertTrue(observation.at("/client_verification/strict_x509").asBoolean());
        assertEquals(4, observation.path("sessions").size());
        JsonNode previous = null;
        for (JsonNode session : observation.path("sessions")) {
            assertTrue(session.path("handshake_completed").asBoolean());
            assertEquals("h2", session.path("alpn").asText());
            assertTrue(session.path("client_socket_closed").asBoolean());
            assertEquals(0, session.path("ratis_commands_sent").asInt(-1));
            JsonNode before = session.path("before");
            JsonNode connected = session.path("connected");
            JsonNode disconnected = session.path("disconnected");
            for (JsonNode snapshot : List.of(before, connected, disconnected)) assertOwnershipAvailable(snapshot);
            assertEquals(before.path("executor_identity").asText(), connected.path("executor_identity").asText());
            assertEquals(before.path("executor_identity").asText(), disconnected.path("executor_identity").asText());
            assertEquals(before.path("reference_count").asInt() + 1, connected.path("reference_count").asInt());
            assertEquals(connected.path("reference_count").asInt(), disconnected.path("reference_count").asInt());
            assertEquals(before.path("transport_count").asInt() + 1, connected.path("transport_count").asInt());
            assertEquals(before.path("transport_count").asInt(), disconnected.path("transport_count").asInt());
            int targetPort = observation.path("target_control_port").asInt();
            for (int index = 0; index < before.path("servers").size(); index++) {
                JsonNode original = before.path("servers").get(index);
                JsonNode active = connected.path("servers").get(index);
                JsonNode closed = disconnected.path("servers").get(index);
                assertEquals(original.path("identity").asText(), active.path("identity").asText());
                assertEquals(original.path("identity").asText(), closed.path("identity").asText());
                int increment = original.path("port").asInt() == targetPort ? 1 : 0;
                assertEquals(original.path("transport_count").asInt() + increment, active.path("transport_count").asInt());
                assertEquals(original.path("transport_count").asInt(), closed.path("transport_count").asInt());
            }
            if (previous != null) {
                assertEquals(previous.path("reference_count").asInt(), before.path("reference_count").asInt());
                assertEquals(previous.path("transport_count").asInt(), before.path("transport_count").asInt());
            }
            previous = disconnected;
        }
    }

    @Then("every node still reads the exact S3 object after the diagnostic sessions")
    public void readsAfterOwnershipProbe() {
        JsonNode reads = receipt.at("/ratis_ownership/reads_after_sessions");
        assertEquals(nodeCount, reads.size());
        for (JsonNode read : reads) {
            assertEquals(8192, read.path("bytes").asInt());
            assertEquals(receipt.at("/workload/sha256").asText(), read.path("sha256").asText());
            assertEquals(8192, read.at("/metadata/ContentLength").asInt());
            assertEquals("application/octet-stream", read.at("/metadata/ContentType").asText());
            assertEquals(receipt.at("/workload/put/ETag").asText(), read.at("/metadata/ETag").asText());
        }
    }

    @Then("terminated Ratis listeners and positive unreleased executor references remain distinct at close and after 2 and 10 seconds")
    public void ratisCloseOwnership() {
        for (JsonNode node : receipt.path("nodes")) {
            assertTrue(node.at("/closed/context_close_returned").asBoolean());
            String identity = node.at("/workload/ratis_ownership_workload/executor_identity").asText();
            for (String phase : List.of("at_context_close", "after_2s", "after_10s")) {
                JsonNode snapshot = node.path("closed").path("ratis_ownership_" + phase);
                assertOwnershipAvailable(snapshot);
                assertEquals(identity, snapshot.path("executor_identity").asText());
                assertTrue(snapshot.path("holder_entry_present").asBoolean());
                assertTrue(snapshot.path("reference_count").asInt() > 0);
                assertFalse(snapshot.path("destroy_task_scheduled").asBoolean(true));
                assertFalse(snapshot.at("/executor/shutdown").asBoolean(true));
                assertFalse(snapshot.at("/executor/terminated").asBoolean(true));
                assertEquals(0, snapshot.path("transport_count").asInt(-1));
                for (JsonNode server : snapshot.path("servers")) {
                    assertTrue(server.path("shutdown").asBoolean());
                    assertTrue(server.path("terminated").asBoolean());
                    assertTrue(server.path("netty_terminated").asBoolean());
                    assertFalse(server.path("callback_present").asBoolean(true));
                }
            }
            assertTrue(node.at("/closed/ratis_ownership_after_2s/elapsed_after_context_close_ms").asLong() >= 2000);
            assertTrue(node.at("/closed/ratis_ownership_after_10s/elapsed_after_context_close_ms").asLong() >= 10000);
        }
    }

    @Then("ownership observation neither mutates the pool nor leaves a validation process running")
    public void readOnlyOwnership() {
        assertEquals("ratis-ownership", receipt.path("mode").asText());
        assertTrue(receipt.path("probe_sources_sha256").size() >= 2);
        for (JsonNode node : receipt.path("nodes")) {
            assertEquals("read-only; no pool get/return, shutdown or GC", node.at("/closed/ratis_ownership_after_10s/observer_actions").asText());
            assertEquals(0, node.path("exit_code").asInt(-1));
            assertFalse(node.path("forced_cleanup").asBoolean(true));
            assertFalse(node.path("process_alive_after_cleanup").asBoolean(true));
        }
    }

    private void assertOwnershipAvailable(JsonNode snapshot) {
        assertTrue(snapshot.path("available").asBoolean(), "Ratis ownership snapshot unavailable: " + snapshot);
        assertTrue(snapshot.path("reference_count").isIntegralNumber());
        assertFalse(snapshot.path("executor_identity").asText().isBlank());
    }

    @Then("baseline observations do not approve numerical budgets, native residuals or RX-01")
    public void limitedEvidence() {
        for (String field : List.of("runtime_validated", "native_residuals_approved", "rx01_authorized", "application_modified")) {
            assertTrue(receipt.has(field));
            assertFalse(receipt.path(field).asBoolean());
        }
    }

    @Then("the failed application reports its bind failure rather than a successful startup")
    public void bindFailure() {
        JsonNode failed = receipt.at("/nodes/0/failed");
        assertFalse(failed.path("startup_succeeded").asBoolean(true));
        assertTrue(failed.path("startup_failure").toString().contains("BindException")
                || failed.path("startup_failure").toString().contains("ChannelBindException"));
        assertTrue(failed.path("failure_handler_returned").asBoolean());
        assertTrue(receipt.at("/nodes/0/admin_port_held_by_harness").asBoolean());
    }

    @Then("the receipt distinguishes captured resources, close observations and forced process cleanup")
    public void failedResources() {
        JsonNode node = receipt.at("/nodes/0");
        assertFalse(node.at("/failed/executors_after_failure_handler").isEmpty());
        assertFalse(node.at("/failed/executors_after_observation_delay").isEmpty());
        assertTrue(node.has("forced_cleanup"));
        assertTrue(node.has("exit_code"));
        assertFalse(node.path("process_alive_after_cleanup").asBoolean());
        assertFalse(node.path("failed").has("context_close_returned"),
                "failed-start sampling does not observe the diagnostic main's explicit context.close call");
    }

    @Then("no failed-start observation is generalized to universal partial-start drain")
    public void noUniversalDrain() { limitedEvidence(); }
}
