package com.example.magrathea.s3api.cucumber.rx;

import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HashMap;
import java.util.Map;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

public class ReactiveExecutionInventorySteps {
    private final JsonMapper mapper = JsonMapper.builder().build();
    private Path root;
    private Path temporary;
    private Path fixture;
    private Path fixtureSource;
    private JsonNode inventory;
    private JsonNode before;
    private String firstBytes;
    private String secondBytes;
    private final List<String> invalidOutputs = new ArrayList<>();
    private Path alteredReviews;
    private String reviewFailure;
    private Path alteredSizing;
    private String sizingFailure;
    private Path alteredDesignContract;
    private Path alteredApproval;
    private String approvalFailure;

    @Given("validation mode {string} is selected for RX-00")
    public void validationMode(String mode) throws IOException {
        assertThat(mode).isEqualTo("Java 21 AST and inventory contract validation");
        root = Path.of("").toAbsolutePath().normalize();
        while (!Files.isRegularFile(root.resolve("AGENTS.md"))) {
            root = root.getParent();
            assertThat(root).as("repository root").isNotNull();
        }
        Files.createDirectories(root.resolve("target"));
        temporary = Files.createTempDirectory(root.resolve("target"), "rx00-contract-");
    }

    private String run(int expectedExit, String... arguments) throws Exception {
        List<String> command = new ArrayList<>(List.of("python3",
                root.resolve("scripts/generate-reactive-method-inventory.py").toString()));
        command.addAll(List.of(arguments));
        Path log = temporary.resolve("process-" + System.nanoTime() + ".log");
        Process process = new ProcessBuilder(command).directory(root.toFile())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertThat(process.waitFor(240, TimeUnit.SECONDS)).as("inventory completes").isTrue();
            String output = Files.readString(log);
            assertThat(process.exitValue()).as(output).isEqualTo(expectedExit);
            return output;
        } finally {
            if (process.isAlive()) {
                process.descendants().forEach(ProcessHandle::destroyForcibly);
                process.destroyForcibly();
                process.waitFor(10, TimeUnit.SECONDS);
            }
        }
    }

    @When("the execution inventory is generated from the current production sources")
    public void generateProduction() throws Exception {
        Path output = temporary.resolve("production");
        run(0, "--output-dir", output.toString());
        inventory = mapper.readTree(Files.readString(output.resolve("execution-inventory.json")));
    }

    @Then("every production Java file has a content SHA-256 and an inventory entry")
    public void everyProductionFile() throws Exception {
        Set<String> expected = new HashSet<>();
        try (var paths = Files.walk(root)) {
            paths.filter(Files::isRegularFile).map(root::relativize).map(Path::toString)
                    .filter(p -> p.matches("[^/]+/src/main/java/.*\\.java"))
                    .forEach(expected::add);
        }
        Set<String> actual = new HashSet<>();
        for (JsonNode file : inventory.get("files")) {
            String path = file.get("path").asText();
            assertThat(actual.add(path)).isTrue();
            assertThat(file.get("sha256").asText()).isEqualTo(HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(root.resolve(path)))));
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Then("all 125 original candidate paths and all file-ledger anchors have review ownership")
    public void initialOwnership() throws IOException {
        Set<String> initial = new HashSet<>(Files.readAllLines(root.resolve(
                "docs/roadmaps/reactive-execution-initial-candidates.txt")));
        Set<String> covered = new HashSet<>();
        for (JsonNode file : inventory.get("files")) {
            assertThat(file.get("review_owner").asText()).isNotBlank();
            assertThat(file.get("waves").size()).isGreaterThan(0);
            if (file.get("initial_candidate").asBoolean()) {
                assertThat(file.get("ledger_anchor").asBoolean()).isTrue();
                covered.add(file.get("path").asText());
            }
        }
        assertThat(covered).hasSize(125).containsExactlyInAnyOrderElementsOf(initial);
        assertThat(inventory.at("/summary/unassigned_initial_candidates").asInt()).isZero();
    }

    @Then("constructors, field initializers, methods and nested callbacks retain distinct source scopes")
    public void scopeKinds() {
        Set<String> kinds = new HashSet<>();
        Set<String> ids = new HashSet<>();
        for (JsonNode scope : inventory.get("scopes")) {
            kinds.add(scope.get("kind").asText());
            assertThat(ids.add(scope.get("id").asText())).isTrue();
        }
        assertThat(kinds).contains("constructor", "field", "method", "lambda", "type");
    }

    @Then("every scope records its enclosing type, signature, source span, outbound calls and possible inbound callers")
    public void exactScopes() {
        for (JsonNode scope : inventory.get("scopes")) {
            assertThat(scope.get("type").asText()).isNotBlank();
            assertThat(scope.get("signature").asText()).isNotBlank();
            assertThat(scope.get("start_utf16").asLong()).isGreaterThanOrEqualTo(0);
            assertThat(scope.get("end_utf16").asLong()).isGreaterThan(scope.get("start_utf16").asLong());
            assertThat(scope.has("outbound")).isTrue();
            assertThat(scope.has("inbound_key")).isTrue();
        }
        Map<String, JsonNode> byId = new HashMap<>();
        scopes().forEach(scope -> byId.put(scope.get("id").asText(), scope));
        for (JsonNode candidates : inventory.get("caller_index")) {
            for (JsonNode candidate : candidates) {
                JsonNode scope = byId.get(candidate.get("scope").asText());
                assertThat(scope).isNotNull();
                assertThat(scope.get("outbound").get(candidate.get("outbound_index").asInt())).isNotNull();
            }
        }
    }

    @Then("call candidates are labelled syntactic rather than resolved runtime dispatch")
    public void syntacticCallers() {
        assertThat(inventory.get("caller_semantics").asText()).contains("syntactic", "not overload/type/dispatch resolution");
    }

    @Then("no runtime remediation or native residual is declared validated by inventory generation")
    public void noRuntimePromotion() {
        assertThat(inventory.at("/gate/runtime_validated").asBoolean()).isFalse();
        for (JsonNode scope : inventory.get("scopes")) {
            assertThat(scope.get("review_status").asText()).startsWith("syntax-only;");
        }
    }

    @Given("a disposable source fixture contains a constructor, a file initializer, an overloaded method, a lambda and an anonymous callback")
    public void sourceFixture() throws IOException {
        fixture = temporary.resolve("fixture");
        fixtureSource = fixture.resolve("probe/src/main/java/review/ScopeFixture.java");
        Files.createDirectories(fixtureSource.getParent());
        Files.writeString(fixture.resolve("pom.xml"), """
                <project xmlns="http://maven.apache.org/POM/4.0.0"><modules><module>probe</module></modules></project>
                """);
        Files.writeString(fixtureSource, """
                package review;
                import java.nio.file.Files;
                import java.nio.file.Path;
                public class ScopeFixture {
                    Path path = Path.of("target/rx00-fixture/cursor.json");
                    byte[] bytes = Files.readAllBytes(path);
                    static { System.getProperty("rx00.fixture"); }
                    ScopeFixture() { Files.exists(path); }
                    void inspect(int page) { String.join(",", "one", "two"); }
                    void inspect(String page) { collaborator.unresolved(page); }
                    void execute() {
                        publisher.doOnError(error -> Files.deleteIfExists(path));
                        executor.execute(new Runnable() {
                            public void run() { Thread.sleep(1); Files.size(path); }
                        });
                    }
                }
                """);
    }

    private String fixtureInventory(String directory) throws Exception {
        Path output = temporary.resolve(directory);
        run(0, "--syntax-only", "--root", fixture.toString(), "--output-dir", output.toString());
        return Files.readString(output.resolve("execution-inventory.json"));
    }

    @When("the execution inventory is generated from the disposable fixture")
    public void generateFixture() throws Exception {
        inventory = mapper.readTree(fixtureInventory("fixture-output"));
    }

    private List<JsonNode> scopes() {
        List<JsonNode> scopes = new ArrayList<>();
        inventory.get("scopes").forEach(scopes::add);
        return scopes;
    }

    private JsonNode scopeWithCall(String name) {
        return scopes().stream().filter(scope -> {
            for (JsonNode call : scope.get("outbound")) if (call.get("name").asText().equals(name)) return true;
            return false;
        }).findFirst().orElseThrow();
    }

    @Then("the file initializer and callback native calls belong to their own source scopes")
    public void nativeScopes() {
        assertThat(scopeWithCall("readAllBytes").get("kind").asText()).isEqualTo("field");
        assertThat(scopeWithCall("getProperty").get("kind").asText()).isEqualTo("initializer");
        assertThat(scopeWithCall("deleteIfExists").get("kind").asText()).isEqualTo("lambda");
        JsonNode callback = scopeWithCall("size");
        assertThat(callback.get("name").asText()).isEqualTo("run");
        assertThat(callback.get("type").asText()).contains("<anonymous@");
    }

    @Then("each overloaded method has a distinct inventory identity")
    public void overloadIdentity() {
        List<JsonNode> methods = scopes().stream().filter(s -> s.get("name").asText().equals("inspect")).toList();
        assertThat(methods).hasSize(2);
        assertThat(methods.getFirst().get("id")).isNotEqualTo(methods.getLast().get("id"));
        assertThat(methods.getFirst().get("signature")).isNotEqualTo(methods.getLast().get("signature"));
    }

    @Then("the callback retains the enclosing subscription operator as syntax evidence")
    public void callbackOperator() {
        assertThat(scopeWithCall("deleteIfExists").get("argument_operator").asText()).isEqualTo("doOnError");
        assertThat(scopeWithCall("size").get("argument_operator").asText()).isEqualTo("execute");
    }

    @Then("{string} is recorded as computation and {string} as a wait candidate")
    public void joiningIsNotWaiting(String join, String sleep) {
        assertThat(join).isEqualTo("String.join");
        assertThat(sleep).isEqualTo("Thread.sleep");
        String joined = scopeWithCall("join").get("outbound").toString();
        assertThat(joined).contains("computation-candidate").doesNotContain("wait-candidate");
        assertThat(scopeWithCall("sleep").get("outbound").toString()).contains("wait-candidate");
    }

    @Then("an unresolved collaborator call is retained without inventing a resolved target")
    public void unresolvedCall() {
        assertThat(scopeWithCall("unresolved").get("outbound").toString())
                .contains("collaborator", "unresolved").doesNotContain("resolved_target");
    }

    @Then("every file-ledger anchor names a source-evidenced budget or a blocking budget decision")
    public void budgetOwnership() {
        for (JsonNode file : inventory.get("files")) {
            assertThat(file.get("blocking_decision_refs").size()).isGreaterThan(0);
            for (JsonNode ref : file.get("blocking_decision_refs")) {
                assertThat(inventory.at("/contracts/decisions").has(ref.asText())).isTrue();
            }
        }
    }

    @Then("each design envelope bounds active work, pending work, retained bytes, input bytes, page records, deadline, retry attempts, retry age and shutdown drain")
    public void finiteEnvelopes() {
        for (JsonNode envelope : inventory.at("/contracts/proposals")) {
            for (String key : List.of("active", "pending", "retained_bytes", "input_bytes", "frame_bytes", "page_records",
                    "deadline_ms", "retry_attempts", "retry_age_ms", "shutdown_drain_ms")) {
                assertThat(envelope.get(key).isIntegralNumber()).as(key).isTrue();
                assertThat(envelope.get(key).asLong()).as(key).isGreaterThanOrEqualTo(0);
            }
            assertThat(envelope.get("status").asText())
                    .isIn("proposed-not-approved", "accepted-design-not-runtime-validated");
        }
    }

    @Then("each envelope states admission, rejection, cancellation, terminal-cleanup reservation and its review owner")
    public void terminalContract() {
        for (JsonNode envelope : inventory.at("/contracts/proposals")) {
            for (String field : List.of("admission", "rejection", "cancellation", "terminal_cleanup", "owner")) {
                assertThat(envelope.get(field).asText()).as(field).isNotBlank();
            }
            assertThat(envelope.get("cleanup_active").asInt()).isPositive();
            assertThat(envelope.get("cleanup_retained_bytes").asLong()).isPositive();
        }
    }

    @Then("the observed shared AIO defaults remain {int} workers and {int} queued tasks")
    public void aioDefaults(int active, int pending) { defaults("OBS-AIO", active, pending); }

    @Then("the observed reader defaults remain {int} workers and {int} queued tasks")
    public void readerDefaults(int active, int pending) { defaults("OBS-READ", active, pending); }

    private void defaults(String id, int active, int pending) {
        assertThat(inventory.at("/contracts/observed/" + id + "/active").asInt()).isEqualTo(active);
        assertThat(inventory.at("/contracts/observed/" + id + "/pending").asInt()).isEqualTo(pending);
    }

    @Then("library workers, reflection, inherited dispatch and profile selection remain explicit review obligations")
    public void implicitObligations() {
        assertThat(inventory.get("obligations").toString()).contains("library workers", "reflection", "inherited", "profile selection");
    }

    @Then("unresolved technical reviews prevent the inventory from reporting RX-00 ready for implementation")
    public void readinessBlocked() {
        assertThat(inventory.at("/gate/ready_for_next_wave").asBoolean()).isFalse();
        assertThat(inventory.at("/contracts/decisions/RXD-002/status").asText()).isEqualTo("review-required");
    }

    @When("the same fixture is inventoried twice without a source change")
    public void repeatedGeneration() throws Exception {
        firstBytes = fixtureInventory("first");
        secondBytes = fixtureInventory("second");
        before = mapper.readTree(firstBytes);
    }

    @Then("both machine-readable inventories are byte-identical")
    public void repeatable() { assertThat(firstBytes).isEqualTo(secondBytes); }

    @When("a native call is added to the disposable fixture")
    public void sourceDrift() throws Exception {
        Files.writeString(fixtureSource, Files.readString(fixtureSource).replace("Files.exists(path);", "Files.exists(path); Files.isReadable(path);"));
        inventory = mapper.readTree(fixtureInventory("changed"));
    }

    @Then("the source digest and the attributed call inventory change")
    public void driftDetected() {
        assertThat(inventory.get("files")).isNotEqualTo(before.get("files"));
        assertThat(scopeWithCall("isReadable").get("kind").asText()).isEqualTo("constructor");
        assertThat(before.toString()).doesNotContain("isReadable");
    }

    @When("an execution envelope has an omitted byte bound or a negative queue limit")
    public void invalidEnvelopes() throws Exception {
        for (String field : List.of("retained_bytes", "pending")) {
            ObjectNode contracts = (ObjectNode) mapper.readTree(Files.readString(root.resolve(
                    "docs/roadmaps/reactive-execution-contracts.json")));
            ObjectNode envelope = (ObjectNode) contracts.at("/proposals/PROP-EXPIRY");
            if (field.equals("pending")) envelope.put(field, -1); else envelope.remove(field);
            Path invalid = temporary.resolve(field + ".json");
            Files.writeString(invalid, mapper.writeValueAsString(contracts));
            invalidOutputs.add(run(1, "--validate-contracts", "--contracts", invalid.toString()));
        }
    }

    @Then("contract validation fails with the exact missing or invalid budget dimension")
    public void invalidDimensions() {
        assertThat(invalidOutputs).hasSize(2);
        assertThat(invalidOutputs.getFirst()).contains("missing budget dimension retained_bytes");
        assertThat(invalidOutputs.getLast()).contains("invalid budget dimension pending: -1");
    }

    @Then("no success report is emitted for that invalid contract")
    public void noFalseSuccess() { invalidOutputs.forEach(output -> assertThat(output).doesNotContain("OK:")); }

    @Then("each manual boundary review binds exact AST scopes to checked source SHA-256 identities")
    public void reviewedIdentities() throws Exception {
        JsonNode reviews = inventory.get("manual_reviews");
        assertThat(reviews).as("source-bound manual review catalog").isNotNull();
        assertThat(reviews.size()).isGreaterThan(0);
        Set<String> knownScopes = new HashSet<>();
        scopes().forEach(scope -> knownScopes.add(scope.get("id").asText()));
        for (JsonNode review : reviews) {
            for (JsonNode id : review.get("scope_ids")) assertThat(knownScopes).contains(id.asText());
            for (var source : review.get("source_guards").properties()) {
                assertThat(source.getValue().asText()).isEqualTo(HexFormat.of().formatHex(
                        MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(root.resolve(source.getKey())))));
            }
        }
    }

    @Then("each review records callers, profile selection, trigger, provider, disposition and budget decisions")
    public void reviewContexts() {
        for (JsonNode review : inventory.get("manual_reviews")) {
            for (String field : List.of("callers", "profile", "trigger", "provider", "disposition", "budget_refs")) {
                assertThat(review.has(field)).as(field).isTrue();
                assertThat(review.get(field).toString()).isNotIn("[]", "\"\"", "null");
            }
        }
    }

    @Then("each review covers assembly, subscription, onNext, success, empty, error, cancellation, retry and lifecycle termination")
    public void reviewedTerminals() {
        for (JsonNode review : inventory.get("manual_reviews")) {
            for (String terminal : List.of("assembly", "subscription", "onNext", "success", "empty", "error", "cancellation", "retry", "lifecycle")) {
                assertThat(review.get("terminals").get(terminal).asText()).as(terminal).isNotBlank();
            }
        }
    }

    @Then("the multipart cluster review separates logical reference retirement from order-66 physical artifact deletion")
    public void deletionUnits() {
        assertThat(inventory.at("/manual_reviews/RXB-RETIREMENT/effects/deletion").asText())
                .contains("Logical reference removal only", "Multipart physical retirement", "order-66");
        assertThat(inventory.at("/manual_reviews/RXB-MULTIPART-PHYSICAL-CLEANUP/effects/deletion").asText())
                .contains("One exact local file unlink", "distinct", "directory force");
    }

    @Then("the signed expiry review records V2 policy and activity revalidation with frozen historical V1 semantics")
    public void expiryAuthorityGaps() {
        assertThat(inventory.at("/manual_reviews/RXB-AUTHORITY/effects/activity").asText())
                .contains("ExpireV2", "current committed multipart state", "strict cutoff", "committed policy", "V1 command semantics remain historical");
        assertThat(inventory.at("/manual_reviews/RXB-EXPIRY/effects/age").asText())
                .contains("consensus-committed MultipartExpiryPolicy", "whole cycle is inert while the policy is absent");
    }

    @Then("manually reviewed scopes remain separate from runtime-validated or approved native residuals")
    public void reviewedIsNotValidated() {
        assertThat(inventory.at("/gate/ready_for_next_wave").asBoolean()).isFalse();
        for (JsonNode review : inventory.get("manual_reviews")) {
            assertThat(review.get("status").asText()).isEqualTo("source-reviewed-runtime-pending");
            assertThat(review.get("runtime_validated").asBoolean()).isFalse();
            assertThat(review.get("native_residual_approved").asBoolean()).isFalse();
        }
    }

    @Given("a copy of the reviewed-boundary catalog has {string} in review {string}")
    public void alteredReview(String defect, String id) throws IOException {
        ObjectNode catalog = (ObjectNode) mapper.readTree(Files.readString(root.resolve(
                "docs/roadmaps/reactive-execution-reviewed-boundaries.json")));
        ObjectNode review = (ObjectNode) catalog.get("reviews").get(id);
        switch (defect) {
            case "changed source digest" -> {
                ObjectNode guards = (ObjectNode) review.get("source_guards");
                guards.put(guards.properties().iterator().next().getKey(), "0".repeat(64));
            }
            case "nonexistent scope" -> review.putArray("scope_ids").add("missing.java@1:method");
            case "omitted cancellation path" -> ((ObjectNode) review.get("terminals")).remove("cancellation");
            case "missing budget decision" -> review.remove("budget_refs");
            default -> throw new IllegalArgumentException(defect);
        }
        alteredReviews = temporary.resolve("altered-reviews.json");
        Files.writeString(alteredReviews, mapper.writeValueAsString(catalog));
    }

    @When("the execution inventory is generated with that altered review catalog")
    public void invalidReviewGeneration() throws Exception {
        reviewFailure = run(1, "--reviews", alteredReviews.toString(), "--output-dir", temporary.resolve("invalid-output").toString());
    }

    @Then("generation fails identifying review {string} and {string}")
    public void preciseReviewFailure(String id, String diagnostic) {
        assertThat(reviewFailure).contains(id, diagnostic);
    }

    @Then("no reviewed inventory success is emitted")
    public void invalidReviewHasNoSuccess() {
        assertThat(reviewFailure).doesNotContain("OK:");
        assertThat(temporary.resolve("invalid-output/execution-inventory.json")).doesNotExist();
    }

    @Then("every observed numeric default binds a checked source expression and explicit unit conversion")
    public void numericProvenance() throws IOException {
        JsonNode evidence = inventory.get("numeric_provenance");
        assertThat(evidence).as("validated numeric source-text provenance").isNotNull();
        int count = 0;
        for (var observation : inventory.at("/contracts/observed").properties()) {
            for (var field : observation.getValue().properties()) {
                if (!field.getValue().isNumber()) continue;
                count++;
                JsonNode binding = evidence.get(observation.getKey() + "." + field.getKey());
                assertThat(binding.get("value").asLong()).isEqualTo(field.getValue().asLong());
                assertThat(Files.readString(root.resolve(binding.get("source").asText())))
                        .contains(binding.get("literal").asText());
                assertThat(binding.get("expression").asText()).isNotBlank();
                assertThat(binding.get("conversion").asText()).isIn("identity", "seconds-to-ms", "minutes-to-ms");
            }
        }
        assertThat(evidence.size()).isEqualTo(count);
    }

    @Then("{int} requests with a {long}-byte PUT ceiling yield a {long}-byte configured input allowance")
    public void putAllowance(int requests, long bytes, long allowance) {
        allowance("CALC-S3-PUT", "single_put_bytes", requests, bytes, allowance);
    }

    @Then("{int} requests with a {long}-byte part ceiling yield a {long}-byte configured input allowance")
    public void partAllowance(int requests, long bytes, long allowance) {
        allowance("CALC-S3-PART", "part_bytes", requests, bytes, allowance);
    }

    private void allowance(String id, String field, int requests, long bytes, long allowance) {
        assertThat(inventory.at("/numeric_provenance/OBS-S3.active/value").asInt()).isEqualTo(requests);
        assertThat(inventory.at("/numeric_provenance/OBS-S3." + field + "/value").asLong()).isEqualTo(bytes);
        assertThat(inventory.at("/contracts/calculations/" + id + "/value").asLong())
                .isEqualTo(allowance).isEqualTo(Math.multiplyExact(requests, bytes));
    }

    @Then("both calculations remain configuration arithmetic rather than runtime or heap bounds")
    public void allowancesAreNotHeap() {
        for (JsonNode calculation : inventory.at("/contracts/calculations")) {
            assertThat(calculation.get("kind").asText()).isEqualTo("configured-input-allowance");
            assertThat(calculation.get("runtime_bound").asBoolean()).isFalse();
            assertThat(calculation.get("exclusions").size()).isGreaterThan(0);
            assertThat(calculation.get("blocking_decisions").size()).isGreaterThan(0);
        }
        assertThat(inventory.at("/gate/ready_for_next_wave").asBoolean()).isFalse();
    }

    @Then("the request, replay, encryption, audit and AIO source reviews retain separate byte and terminal obligations")
    public void requestBoundaryGaps() {
        for (String id : List.of("RXB-REQUEST-ADMISSION", "RXB-AUTH-REPLAY", "RXB-SSE", "RXB-AUDIT", "RXB-FILESYSTEM-AIO")) {
            JsonNode gaps = inventory.at("/manual_reviews/" + id + "/budget_gaps");
            assertThat(gaps.path("retained_bytes").asText()).as(id).isNotBlank();
            assertThat(gaps.path("actual_terminal").asText()).as(id).isNotBlank();
        }
    }

    @Then("the 1024-entry audit queue does not borrow the integrity observer's 65536-byte record buffer as an append limit")
    public void auditQueueIsNotByteBudget() {
        assertThat(inventory.at("/numeric_provenance/OBS-AUDIT.pending/value").asInt()).isEqualTo(1024);
        assertThat(inventory.at("/manual_reviews/RXB-AUDIT/budget_gaps/retained_bytes").asText())
                .contains("65536", "observer", "not an append limit");
        assertThat(inventory.at("/contracts/observed/OBS-AUDIT").has("retained_bytes")).isFalse();
    }

    @Then("signed challenges distinguish UTF-16 text limits from bytes and post-allocation attestation bounds")
    public void signedTimeBounds() {
        assertThat(inventory.at("/numeric_provenance/OBS-TIME-CHALLENGE.text_length/value").asInt()).isEqualTo(256);
        assertThat(inventory.at("/numeric_provenance/OBS-TIME-CHALLENGE.text_length/unit").asText())
                .isEqualTo("utf16-code-units");
        assertThat(inventory.at("/numeric_provenance/OBS-TIME-ATTESTATION.certificate_bytes/value").asInt()).isEqualTo(8192);
        assertThat(inventory.at("/numeric_provenance/OBS-TIME-ATTESTATION.signature_bytes/value").asInt()).isEqualTo(1024);
        assertThat(inventory.at("/numeric_provenance/OBS-TIME-PROOF.attestations/value").asInt()).isEqualTo(3);
        assertThat(inventory.at("/manual_reviews/RXB-SIGNED-TIME/budget_gaps/retained_bytes").asText())
                .contains("decodes whole supplied input", "copies before size checks", "not preallocation");
    }

    @Given("a copy of the execution contract catalog has sizing defect {string}")
    public void sizingDefect(String defect) throws IOException {
        ObjectNode catalog = (ObjectNode) mapper.readTree(Files.readString(root.resolve(
                "docs/roadmaps/reactive-execution-contracts.json")));
        ObjectNode s3 = (ObjectNode) catalog.at("/observed/OBS-S3");
        ObjectNode bindings = (ObjectNode) s3.get("numeric_bindings");
        switch (defect) {
            case "changed observed request cap" -> s3.put("active", 17);
            case "missing numeric binding" -> bindings.remove("active");
            case "unsupported source expression" -> ((ObjectNode) bindings.get("active")).put("expression", "Runtime.getRuntime()");
            case "wrong duration conversion" -> ((ObjectNode) bindings.get("deadline_ms")).put("conversion", "minutes-to-ms");
            case "discarded duration conversion" -> {
                s3.put("deadline_ms", 300);
                ((ObjectNode) bindings.get("deadline_ms")).put("conversion", "identity");
            }
            case "incorrect PUT product" -> ((ObjectNode) catalog.at("/calculations/CALC-S3-PUT")).put("value", 4294967295L);
            case "unknown part factor" -> ((ObjectNode) catalog.at("/calculations/CALC-S3-PART"))
                    .putArray("factors").add("OBS-S3.active").add("OBS-S3.missing_part_bytes");
            case "promoted heap bound" -> ((ObjectNode) catalog.at("/calculations/CALC-S3-PUT")).put("runtime_bound", true);
            case "executor instead of request cap" -> ((ObjectNode) catalog.at("/calculations/CALC-S3-PUT"))
                    .putArray("factors").add("OBS-AIO.active").add("OBS-S3.single_put_bytes");
            default -> throw new IllegalArgumentException(defect);
        }
        alteredSizing = temporary.resolve("sizing.json");
        Files.writeString(alteredSizing, mapper.writeValueAsString(catalog));
    }

    @When("that sizing catalog is validated against the current production source")
    public void invalidSizing() throws Exception {
        sizingFailure = run(1, "--validate-contracts", "--contracts", alteredSizing.toString());
    }

    @Then("sizing validation fails with {string} and emits no success")
    public void sizingDiagnostic(String diagnostic) {
        assertThat(sizingFailure).contains(diagnostic).doesNotContain("OK:");
    }

    @Then("approval {string} binds ADR 0105, ADR 0106 and the exact PROP-EXPIRY envelope")
    public void checkedDesignApproval(String id) throws Exception {
        JsonNode approval = inventory.get("design_approval");
        assertThat(approval).as("checked, explicit design-only approval").isNotNull();
        assertThat(approval.get("id").asText()).isEqualTo(id);
        assertThat(approval.get("scope").asText()).isEqualTo("design-only");
        assertThat(approval.get("user_response").asText()).isEqualTo("ok");
        assertThat(approval.get("adr_sha256").size()).isEqualTo(2);
        for (var adr : approval.get("adr_sha256").properties()) {
            assertThat(adr.getValue().asText()).isEqualTo(HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(root.resolve(adr.getKey())))));
            assertThat(Files.readString(root.resolve(adr.getKey()))).contains("Status: Accepted", "RXA-001");
        }
        assertThat(approval.get("envelope_sha256").has("PROP-EXPIRY")).isTrue();
        assertThat(inventory.at("/contracts/proposals/PROP-EXPIRY/status").asText())
                .isEqualTo("accepted-design-not-runtime-validated");
        assertThat(inventory.at("/contracts/proposals/PROP-EXPIRY/approval_ref").asText()).isEqualTo(id);
    }

    @Then("decisions {string} are accepted as design while {string} remain open")
    public void decisionStates(String accepted, String open) {
        for (String id : accepted.split(",")) {
            assertThat(inventory.at("/contracts/decisions/" + id + "/status").asText()).isEqualTo("accepted-design");
            assertThat(inventory.at("/contracts/decisions/" + id + "/approval_ref").asText()).isEqualTo("RXA-001");
        }
        Set<String> actualOpen = new HashSet<>();
        assertThat(inventory.at("/gate/open_decisions").isArray()).isTrue();
        inventory.at("/gate/open_decisions").forEach(n -> actualOpen.add(n.asText()));
        assertThat(actualOpen).containsExactlyInAnyOrder(open.split(","));
        for (String id : open.split(",")) {
            assertThat(inventory.at("/contracts/decisions/" + id + "/status").asText()).isEqualTo("review-required");
        }
    }

    @Then("approved expiry keeps {int} examined records, {int} encoded bytes and {int} retained bytes")
    public void acceptedEnvelope(int records, int encoded, int retained) {
        JsonNode envelope = inventory.at("/contracts/proposals/PROP-EXPIRY");
        assertThat(envelope.get("page_records").asInt()).isEqualTo(records);
        assertThat(envelope.get("frame_bytes").asInt()).isEqualTo(encoded);
        assertThat(envelope.get("retained_bytes").asInt()).isEqualTo(retained);
        assertThat(envelope.get("shutdown_drain_ms").asInt()).isEqualTo(30000);
        assertThat(envelope.get("active").asInt()).isEqualTo(1);
        assertThat(envelope.get("pending").asInt()).isZero();
    }

    @Then("neither approval nor source-review counts authorize RX-01, runtime validation or individual native residuals")
    public void approvalIsNotExecution() {
        JsonNode approval = inventory.get("design_approval");
        assertThat(approval.get("rx01_authorized").isBoolean()).isTrue();
        assertThat(approval.get("rx01_authorized").asBoolean()).isFalse();
        assertThat(approval.get("runtime_validated").isBoolean()).isTrue();
        assertThat(approval.get("runtime_validated").asBoolean()).isFalse();
        assertThat(approval.get("native_residuals_approved").isArray()).isTrue();
        assertThat(approval.get("native_residuals_approved").size()).isZero();
        assertThat(inventory.at("/gate/ready_for_next_wave").asBoolean()).isFalse();
        reviewedIsNotValidated();
    }

    @Then("the closure report names unresolved decisions and distinguishes missing scope reviews from missing file ownership")
    public void closureGaps() {
        Set<String> targets = new HashSet<>();
        scopes().stream().filter(s -> s.get("manual_review_refs").size() > 0)
                .forEach(s -> targets.add(s.get("path").asText()));
        long missing = scopes().stream().filter(s -> s.get("manual_review_refs").size() == 0).count();
        assertThat(inventory.at("/gate/scopes_without_manual_review").asLong()).isEqualTo(missing).isPositive();
        assertThat(inventory.at("/gate/unassigned_initial_candidates").asInt()).isZero();
        List<String> gaps = new ArrayList<>();
        for (JsonNode file : inventory.get("files")) {
            if (file.get("ledger_anchor").asBoolean() && !targets.contains(file.get("path").asText())) {
                gaps.add(file.get("path").asText());
            }
            for (JsonNode ref : file.get("blocking_decision_refs")) {
                assertThat(inventory.at("/contracts/decisions/" + ref.asText() + "/status").asText())
                        .isIn("review-required", "approval-required");
            }
        }
        Set<String> actual = new HashSet<>();
        assertThat(inventory.at("/gate/ledger_files_without_targeted_review").isArray()).isTrue();
        inventory.at("/gate/ledger_files_without_targeted_review").forEach(n -> actual.add(n.asText()));
        assertThat(actual).isNotEmpty().containsExactlyInAnyOrderElementsOf(gaps);
    }

    @Given("copies of the execution contract and design approval have approval defect {string}")
    public void approvalDefect(String defect) throws IOException {
        ObjectNode catalog = (ObjectNode) mapper.readTree(Files.readString(root.resolve(
                "docs/roadmaps/reactive-execution-contracts.json")));
        ObjectNode approval = (ObjectNode) mapper.readTree(Files.readString(root.resolve(
                "docs/roadmaps/reactive-execution-design-approval.json")));
        ObjectNode envelope = (ObjectNode) catalog.at("/proposals/PROP-EXPIRY");
        ObjectNode guards = (ObjectNode) approval.get("adr_sha256");
        switch (defect) {
            case "changed encoded reply ceiling" -> envelope.put("frame_bytes", 131072);
            case "missing approval reference" -> envelope.remove("approval_ref");
            case "accepted an unreviewed decision" -> {
                ObjectNode decision = (ObjectNode) catalog.at("/decisions/RXD-006");
                decision.put("status", "accepted-design");
                decision.put("approval_ref", "RXA-001");
            }
            case "altered accepted decision" -> ((ObjectNode) catalog.at("/decisions/RXD-004"))
                    .put("resolution", "Query-only tests may close RX-01 without physical retirement.");
            case "promoted runtime validation" -> approval.put("runtime_validated", true);
            case "blanket native approval" -> approval.putArray("native_residuals_approved").add("all-native-calls");
            case "authorized RX-01" -> approval.put("rx01_authorized", true);
            case "stale ADR identity" -> guards.put(guards.properties().iterator().next().getKey(), "0".repeat(64));
            case "omitted ADR identity" -> guards.remove(guards.properties().iterator().next().getKey());
            default -> throw new IllegalArgumentException(defect);
        }
        alteredDesignContract = temporary.resolve("design-contract.json");
        alteredApproval = temporary.resolve("design-approval.json");
        Files.writeString(alteredDesignContract, mapper.writeValueAsString(catalog));
        Files.writeString(alteredApproval, mapper.writeValueAsString(approval));
    }

    @When("those copied design inputs are validated against the current production source")
    public void invalidApproval() throws Exception {
        approvalFailure = run(1, "--validate-contracts", "--contracts", alteredDesignContract.toString(),
                "--approvals", alteredApproval.toString());
    }

    @Then("approval validation fails with {string} and emits no success")
    public void approvalDiagnostic(String diagnostic) {
        assertThat(approvalFailure).contains(diagnostic).doesNotContain("OK:");
    }

    @After
    public void cleanFixture() throws IOException {
        if (temporary != null) {
            try (var paths = Files.walk(temporary)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            }
        }
    }
}
