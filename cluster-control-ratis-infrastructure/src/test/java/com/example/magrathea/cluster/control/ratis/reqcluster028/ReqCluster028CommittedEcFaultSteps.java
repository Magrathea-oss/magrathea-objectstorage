package com.example.magrathea.cluster.control.ratis.reqcluster028;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.CommittedEcShardFaultAdapter;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterObjectMetadata;
import com.example.magrathea.storageengine.cluster.application.ClusterStorageLayout;
import com.example.magrathea.storageengine.cluster.application.EcPublicationProposal;
import com.example.magrathea.storageengine.cluster.application.EcReferencePublicationService;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.fault.application.CommittedEcShardTarget;
import com.example.magrathea.storageengine.fault.application.DeterministicStorageFaultInjectionPort;
import com.example.magrathea.storageengine.fault.application.FaultAction;
import com.example.magrathea.storageengine.fault.application.FaultBlastRadius;
import com.example.magrathea.storageengine.fault.application.FaultDecision;
import com.example.magrathea.storageengine.fault.application.FaultEvent;
import com.example.magrathea.storageengine.fault.application.FaultEvidence;
import com.example.magrathea.storageengine.fault.application.FaultInjectionActivation;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.FaultOutcome;
import com.example.magrathea.storageengine.fault.application.FaultOutcomeCode;
import com.example.magrathea.storageengine.fault.application.FaultPlan;
import com.example.magrathea.storageengine.fault.application.FaultRule;
import com.example.magrathea.storageengine.fault.application.FaultSemanticPoint;
import com.example.magrathea.storageengine.fault.application.StorageFaultInjectionPort;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Real Ratis and filesystem evidence for the bounded ADR 0030 committed-shard subset. */
public final class ReqCluster028CommittedEcFaultSteps {
    private static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    private static final Path ROOT = Path.of("target/ep10/fault-injection");
    private static final Path NODE_A_ROOT = ROOT.resolve("node-a");
    private static final Path QUARANTINE = ROOT.resolve("quarantine");
    private static final String BUCKET = "ep10-ec-fault-archive";
    private static final String KEY = "evidence/2026/faults/stripe-0.bin";
    private static final String REFERENCE_OPERATION = "ec-fi-reference-001";
    private static final String MODE = "fixed EC 4+2 committed-shard fault tooling with real Ratis reference, filesystem inspection, bounded evidence, and lifecycle restoration";
    private static final Duration WAIT = Duration.ofSeconds(15);

    private MembershipSnapshot membership;
    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort control;
    private ObjectReferenceGeneration reference;
    private FileLocalArtifactStore aStore;
    private final Map<Integer, byte[]> pristine = new HashMap<>();
    private final Map<Integer, String> shardHashes = new HashMap<>();
    private FaultPlan plan;
    private DeterministicStorageFaultInjectionPort activePort;
    private StorageFaultInjectionPort selectedPort;
    private CommittedEcShardFaultAdapter adapter;
    private FaultEvent event;
    private CommittedEcShardFaultAdapter.ActionResult actionResult;
    private CommittedEcShardFaultAdapter.ActionResult repeatedResult;
    private List<FaultEvidence> firstTrace;
    private String targetDifference;
    private Map<Path, String> beforeRejectedAction;
    private boolean activationChecksPassed;
    private boolean planValidationPassed;
    private boolean deterministicOrderPassed;
    private boolean saturationPassed;

    @Before
    public void reset() throws Exception {
        deleteRecursively(ROOT);
        membership = membership();
        pristine.clear();
        shardHashes.clear();
        plan = null;
        activePort = null;
        selectedPort = null;
        adapter = null;
        event = null;
        actionResult = null;
        repeatedResult = null;
        firstTrace = List.of();
        targetDifference = null;
        beforeRejectedAction = Map.of();
        activationChecksPassed = false;
        planValidationPassed = false;
        deterministicOrderPassed = false;
        saturationPassed = false;
    }

    @After
    public void close() {
        if (adapter != null) adapter.close();
        if (cluster != null) cluster.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        require(MODE.equals(mode), "unexpected validation mode");
        require("REQ-CLUSTER-028".equals(requirement), "unexpected requirement");
    }

    @Given("current consensus generation {int} for bucket {string} and key {string} authoritatively names schema-{int} stripe {int} shards A={string}, B={string}, and C={string}")
    public void currentAuthority(
            int generation, String bucket, String key, int schema, int stripe,
            String a, String b, String c) throws Exception {
        require(generation == 1 && schema == 3 && stripe == 0, "unexpected authority facts");
        require(BUCKET.equals(bucket) && KEY.equals(key), "unexpected authority namespace");
        require(a.equals("0,3") && b.equals("1,4") && c.equals("2,5"),
                "unexpected fixed placement");
        ensureAuthority();
    }

    @When("no dedicated fault-injection profile and enable property are active")
    public void disabledComposition() {
        selectedPort = FaultInjectionActivation.compose(Set.of(), false, null, Map.of());
        event = event(target(0), "ec-fi-disabled-event");
        FaultDecision decision = selectedPort.evaluate(event);
        require(decision.status() == FaultDecision.Status.NO_FAULT,
                "disabled port fired a fault");
    }

    @Then("the disabled StorageFaultInjectionPort returns only {string} without a plan, counter, scheduler, evidence record, quarantine directory, or filesystem side effect")
    public void disabledIsInert(String expected) throws Exception {
        require(expected.equals("NO_FAULT") && !selectedPort.active(),
                "disabled composition is unexpectedly active");
        require(selectedPort.evidence().isEmpty() && !Files.exists(QUARANTINE),
                "disabled composition created evidence or quarantine state");
        assertExact(0);
        assertExact(3);
    }

    @Then("a supplied plan without profile {string}, property {string}, or an identical canonical plan hash on every participant fails before any shard event")
    public void activationFailsClosed(String profile, String property) {
        require(profile.equals(FaultInjectionActivation.PROFILE)
                        && property.equals(FaultInjectionActivation.ENABLE_PROPERTY + "=true"),
                "unexpected activation guards");
        FaultPlan candidate = unavailablePlan("activation-plan", "activation-op", target(0));
        expectCode(FaultInjectionException.Code.ACTIVATION_REJECTED, () ->
                FaultInjectionActivation.compose(Set.of(), true, candidate, hashes(candidate)));
        expectCode(FaultInjectionException.Code.ACTIVATION_REJECTED, () ->
                FaultInjectionActivation.compose(Set.of(FaultInjectionActivation.PROFILE),
                        false, candidate, hashes(candidate)));
        Map<String, String> mismatched = new LinkedHashMap<>(hashes(candidate));
        mismatched.put(C.toString(), "0".repeat(64));
        expectCode(FaultInjectionException.Code.ACTIVATION_REJECTED, () ->
                FaultInjectionActivation.compose(Set.of(FaultInjectionActivation.PROFILE),
                        true, candidate, mismatched));
        activationChecksPassed = true;
    }

    @Then("profile {string} combined with active fault injection fails before serving requests")
    public void productionRejected(String profile) {
        require(profile.equals("production") && activationChecksPassed,
                "activation guard checks are incomplete");
        FaultPlan candidate = unavailablePlan("production-plan", "production-op", target(0));
        expectCode(FaultInjectionException.Code.ACTIVATION_REJECTED, () ->
                FaultInjectionActivation.compose(
                        Set.of(FaultInjectionActivation.PROFILE, profile), true,
                        candidate, hashes(candidate)));
    }

    @Given("the active schema-{int} plan {string} binds operation {string} to generation {int}, stripe {int}, shard {int}, artifact {string}, node A, stored length {int}, and its committed SHA-{int}")
    public void activeExactPlan(
            int schema, String planId, String operation, int generation, int stripe,
            int shard, String artifact, int length, int shaBits) throws Exception {
        ensureAuthority();
        require(schema == 2 && generation == 1 && stripe == 0 && length == 1_048_576
                        && shaBits == 256 && artifact.equals("ec-s0-shard-" + shard),
                "unexpected exact plan facts");
        CommittedEcShardTarget target = target(shard);
        require(target.artifactId().equals(artifact), "artifact identity differs");
        if (planId.contains("unavailable")) {
            plan = unavailablePlan(planId, operation, target);
        } else {
            plan = corruptPlan(planId, operation, target, 65_535, 90);
        }
        activate(plan);
        event = event(target, operation + "-event");
    }

    @Given("action {string} is selected at {string} with blast radius {string}")
    public void unavailableAction(String action, String point, String radius) {
        require(plan.rules().get(0).action() == FaultAction.parse(action),
                "unavailable action differs");
        require(plan.rules().get(0).semanticPoint() == FaultSemanticPoint.valueOf(point),
                "semantic point differs");
        require(plan.blastRadius() == FaultBlastRadius.valueOf(radius),
                "blast radius differs");
    }

    @Given("action {string} selects absolute offset {int} and non-zero XOR mask {int} at {string}")
    public void corruptionAction(String action, int offset, int mask, String point) {
        FaultRule rule = plan.rules().get(0);
        require(rule.action() == FaultAction.parse(action)
                        && rule.absoluteOffset() == offset && rule.xorMask() == mask
                        && rule.semanticPoint() == FaultSemanticPoint.valueOf(point),
                "corruption action coordinates differ");
    }

    @When("the node-A adapter applies the exact committed-shard event beneath {string} and experiment quarantine root {string}")
    public void applyUnavailable(String nodeRoot, String quarantineRoot) throws Exception {
        require(Path.of(nodeRoot).equals(NODE_A_ROOT)
                        && Path.of(quarantineRoot).equals(QUARANTINE),
                "unexpected fault roots");
        adapter = new CommittedEcShardFaultAdapter(activePort, aStore, A, QUARANTINE);
        actionResult = adapter.apply(reference, event).toCompletableFuture().join();
    }

    @Then("shard {int} is observably absent while its pristine bytes are durably quarantined and the authoritative Ratis generation, checksum, artifact identity, and location remain unchanged")
    public void unavailableAndAuthorityUnchanged(int shard) throws Exception {
        require(actionResult.outcomeCode() == FaultOutcomeCode.APPLIED,
                "unavailable action was not applied");
        require(!aStore.publishedExists("ec-s0-shard-" + shard),
                "selected shard remains visible");
        Path pristinePath = QUARANTINE.resolve(actionResult.decisionId())
                .resolve("pristine.artifact");
        require(Files.isRegularFile(pristinePath)
                        && sha256(pristinePath).equals(shardHashes.get(shard)),
                "pristine quarantine bytes differ");
        assertReferenceUnchanged();
    }

    @Then("replaying the same event ID returns the same decision without moving another file or consuming another fire count")
    public void unavailableReplayIsIdempotent() {
        repeatedResult = adapter.apply(reference, event).toCompletableFuture().join();
        require(repeatedResult.equals(actionResult) && adapter.appliedCount() == 1
                        && activePort.evaluationCount() == 1
                        && activePort.fireCount(plan.rules().get(0).ruleId()) == 1,
                "event replay consumed additional state");
    }

    @Then("evidence contains only bounded opaque IDs, typed coordinates, {string}, and {string} without payload bytes, object keys, filesystem paths, credentials, certificates, or free-form exceptions")
    public void redactedEvidence(String status, String outcome) {
        List<FaultEvidence> evidence = activePort.evidence();
        require(evidence.size() == 2
                        && evidence.get(0).decisionStatus().name().equals(status)
                        && evidence.get(1).outcomeCode().name().equals(outcome),
                "decision/outcome evidence differs");
        String rendered = evidence.toString();
        for (String forbidden : List.of(KEY, ROOT.toString(), "credential", "certificate",
                HexFormat.of().formatHex(pristine.get(0)))) {
            require(!rendered.contains(forbidden), "evidence leaked forbidden content");
        }
        require(rendered.length() < 8_192, "evidence is not bounded");
    }

    @When("lifecycle-owned teardown restores the experiment")
    public void lifecycleRestore() {
        adapter.restoreAll().toCompletableFuture().join();
        adapter.restoreAll().toCompletableFuture().join();
    }

    @Then("shard {int} again has exact committed length and SHA-{int}, quarantine is empty, and repeated teardown is idempotent")
    public void unavailableRestored(int shard, int shaBits) throws Exception {
        require(shaBits == 256, "unexpected checksum");
        assertExact(shard);
        require(!Files.exists(QUARANTINE), "quarantine was not removed");
    }

    @When("the node-A adapter applies that exact event twice with the same event ID")
    public void applyCorruptionTwice() throws Exception {
        adapter = new CommittedEcShardFaultAdapter(activePort, aStore, A, QUARANTINE);
        actionResult = adapter.apply(reference, event).toCompletableFuture().join();
        repeatedResult = adapter.apply(reference, event).toCompletableFuture().join();
    }

    @Then("exactly one byte differs by XOR mask {int}, the stored SHA-{int} no longer equals the committed SHA-{int}, and no checksum, reference, location, or durable acknowledgement is rewritten")
    public void exactlyOneByteDiffers(int mask, int storedBits, int committedBits) throws Exception {
        require(mask == 90 && storedBits == 256 && committedBits == 256,
                "unexpected corruption assertion");
        byte[] original = pristine.get(3);
        byte[] changed = Files.readAllBytes(aStore.publishedPath("ec-s0-shard-3"));
        int differences = 0;
        for (int index = 0; index < original.length; index++) {
            if (original[index] != changed[index]) {
                differences++;
                require(index == 65_535
                                && ((original[index] ^ changed[index]) & 0xff) == mask,
                        "unexpected corrupted byte or mask");
            }
        }
        require(differences == 1 && !sha256(aStore.publishedPath("ec-s0-shard-3"))
                        .equals(shardHashes.get(3)),
                "corruption did not produce one committed-checksum mismatch");
        assertReferenceUnchanged();
    }

    @Then("the second evaluation returns the original decision and outcome without toggling the byte or consuming another fire count")
    public void corruptionReplayIsIdempotent() {
        require(repeatedResult.equals(actionResult) && activePort.evaluationCount() == 1
                        && activePort.fireCount(plan.rules().get(0).ruleId()) == 1,
                "corruption replay changed deterministic state");
    }

    @Then("repeating the same plan and logical event sequence from pristine state produces the same decision IDs and redacted evidence trace")
    public void repeatFromPristine() throws Exception {
        firstTrace = activePort.evidence();
        adapter.restoreAll().toCompletableFuture().join();
        DeterministicStorageFaultInjectionPort secondPort = activateNew(plan);
        try (CommittedEcShardFaultAdapter second = new CommittedEcShardFaultAdapter(
                secondPort, aStore, A, QUARANTINE)) {
            CommittedEcShardFaultAdapter.ActionResult secondResult = second.apply(reference, event)
                    .toCompletableFuture().join();
            require(secondResult.decisionId().equals(actionResult.decisionId())
                            && secondPort.evidence().equals(firstTrace),
                    "repeated pristine run produced a different deterministic trace");
            second.restoreAll().toCompletableFuture().join();
        }
    }

    @Then("shard {int} is byte-for-byte equal to its pristine committed bytes and quarantine is empty")
    public void corruptShardRestored(int shard) throws Exception {
        assertExact(shard);
        require(Arrays.equals(pristine.get(shard),
                        Files.readAllBytes(aStore.publishedPath("ec-s0-shard-" + shard))),
                "restored shard bytes differ");
        require(!Files.exists(QUARANTINE), "quarantine was not removed");
    }

    @Given("an active schema-{int} exact committed-shard plan differs from current authority by {string}")
    public void mismatchedTarget(int schema, String difference) throws Exception {
        require(schema == 2, "unexpected schema");
        ensureAuthority();
        targetDifference = difference;
        CommittedEcShardTarget target = target(0);
        if (difference.equals("stale reference generation")) {
            target = copyTarget(target, target.referenceIdentity(), 2, target.artifactId(),
                    target.nodeId(), target.sha256());
        } else if (difference.equals("different artifact identity")) {
            target = copyTarget(target, target.referenceIdentity(), 1, "ec-s0-shard-other",
                    target.nodeId(), target.sha256());
        } else if (difference.equals("different committed SHA-256")) {
            target = copyTarget(target, target.referenceIdentity(), 1, target.artifactId(),
                    target.nodeId(), "0".repeat(64));
        } else if (difference.equals("different transport-neutral node location")) {
            target = copyTarget(target, target.referenceIdentity(), 1, target.artifactId(),
                    B.toString(), target.sha256());
        } else if (difference.equals("stored shard bytes differ from committed SHA-256")) {
            byte[] changed = pristine.get(0).clone();
            changed[0] ^= 1;
            Files.write(aStore.publishedPath(target.artifactId()), changed);
        } else if (difference.equals("symlinked artifact escaping the storage root")) {
            Path destination = aStore.publishedPath(target.artifactId());
            Path outside = ROOT.resolve("outside-shard.artifact").toAbsolutePath();
            Files.move(destination, outside);
            Files.createSymbolicLink(destination, outside);
        } else {
            throw new IllegalArgumentException("unrecognized target difference");
        }
        plan = unavailablePlan("mismatch-plan", "mismatch-op", target);
        activate(plan);
        event = event(target, "mismatch-event");
        adapter = new CommittedEcShardFaultAdapter(activePort, aStore, A, QUARANTINE);
        beforeRejectedAction = filesystemHashes(ROOT);
    }

    @When("the node-A adapter resolves and applies the bound event")
    public void applyMismatchedTarget() {
        actionResult = adapter.apply(reference, event).toCompletableFuture().join();
    }

    @Then("the action outcome is {string} and no committed shard byte, authoritative reference, acknowledgement, or unrelated file changes")
    public void mismatchRejected(String outcome) throws Exception {
        require(actionResult.outcomeCode() == FaultOutcomeCode.valueOf(outcome),
                "target mismatch did not return the closed rejection outcome");
        require(filesystemHashes(ROOT).equals(beforeRejectedAction),
                "rejected action changed filesystem state");
        assertReferenceUnchanged();
    }

    @Then("no raw path, wildcard, alternate shard, or fallback target is selected")
    public void noFallbackTarget() {
        require(adapter.appliedCount() == 0 && activePort.evidence().size() == 2,
                "rejected target selected a fallback or omitted evidence");
    }

    @Then("lifecycle teardown remains safe and idempotent")
    public void rejectedTeardownSafe() {
        adapter.restoreAll().toCompletableFuture().join();
        adapter.restoreAll().toCompletableFuture().join();
    }

    @Given("schema-{int} plans use one stable operation, exact committed targets, maximum fire count {int} per rule, evaluation budget {int}, and evidence budget {int}")
    public void finitePlanContract(int schema, int fireCount, int evaluations, int evidence) throws Exception {
        require(schema == 2 && fireCount == 1 && evaluations == 16 && evidence == 32,
                "unexpected finite plan contract");
        ensureAuthority();
    }

    @Then("a {string} plan may target at most {int} unique shards in stripe {int}")
    public void recoverableRadius(String radius, int maximum, int stripe) {
        FaultPlan accepted = FaultPlan.create("recoverable-two", FaultBlastRadius.valueOf(radius),
                false, 16, 32, List.of(
                        FaultRule.unavailable("r0", "radius-op", target(0)),
                        FaultRule.unavailable("r1", "radius-op", target(1))));
        require(maximum == 2 && stripe == 0 && accepted.rules().size() == 2,
                "recoverable blast radius differs");
    }

    @Then("an {string} plan must target exactly {int} unique shards in stripe {int} and forbids repair publication")
    public void blockedRadius(String radius, int exact, int stripe) {
        FaultPlan accepted = FaultPlan.create("blocked-three", FaultBlastRadius.valueOf(radius),
                false, 16, 32, List.of(
                        FaultRule.unavailable("b0", "blocked-op", target(0)),
                        FaultRule.unavailable("b1", "blocked-op", target(1)),
                        FaultRule.unavailable("b2", "blocked-op", target(2))));
        require(exact == 3 && stripe == 0 && accepted.rules().size() == 3
                        && !accepted.repairPublicationAllowed(),
                "EXPECT_BLOCKED contract differs");
    }

    @Then("{int} {string} targets, fewer or more than {int} {string} targets, duplicate targets, mixed stripes, mixed generations, unknown actions, out-of-range offsets, non-canonical hashes, zero budgets, and unbounded selectors fail closed")
    public void invalidPlansFailClosed(
            int recoverableCount, String recoverable, int blockedCount, String blocked) {
        require(recoverableCount == 3 && blockedCount == 3,
                "unexpected invalid plan examples");
        FaultRule r0 = FaultRule.unavailable("i0", "invalid-op", target(0));
        FaultRule r1 = FaultRule.unavailable("i1", "invalid-op", target(1));
        FaultRule r2 = FaultRule.unavailable("i2", "invalid-op", target(2));
        expectInvalid(() -> FaultPlan.create("invalid-recoverable",
                FaultBlastRadius.valueOf(recoverable), false, 16, 32,
                List.of(r0, r1, r2)));
        expectInvalid(() -> FaultPlan.create("invalid-blocked-two",
                FaultBlastRadius.valueOf(blocked), false, 16, 32, List.of(r0, r1)));
        expectInvalid(() -> FaultPlan.create("invalid-blocked-four",
                FaultBlastRadius.valueOf(blocked), false, 16, 32,
                List.of(r0, r1, r2, FaultRule.unavailable("i3", "invalid-op", target(3)))));
        expectInvalid(() -> FaultPlan.create("invalid-duplicate",
                FaultBlastRadius.RECOVERABLE, false, 16, 32, List.of(r0, r0)));
        CommittedEcShardTarget stripeOne = new CommittedEcShardTarget(
                REFERENCE_OPERATION, 1, 1, 3, "ec-s1-shard-3", A.toString(),
                1_048_576, shardHashes.get(3));
        expectInvalid(() -> FaultPlan.create("invalid-stripe",
                FaultBlastRadius.RECOVERABLE, false, 16, 32,
                List.of(r0, FaultRule.unavailable("is", "invalid-op", stripeOne))));
        CommittedEcShardTarget generationTwo = copyTarget(target(1), REFERENCE_OPERATION,
                2, target(1).artifactId(), target(1).nodeId(), target(1).sha256());
        expectInvalid(() -> FaultPlan.create("invalid-generation",
                FaultBlastRadius.RECOVERABLE, false, 16, 32,
                List.of(r0, FaultRule.unavailable("ig", "invalid-op", generationTwo))));
        expectCode(FaultInjectionException.Code.UNSUPPORTED_ACTION,
                () -> FaultAction.parse("ARBITRARY_FILESYSTEM_MUTATION"));
        expectInvalid(() -> FaultRule.corrupt("offset", "invalid-op", target(0),
                1_048_576, 1));
        FaultPlan valid = unavailablePlan("valid-hash", "invalid-op", target(0));
        expectCode(FaultInjectionException.Code.NON_CANONICAL_HASH, () -> new FaultPlan(
                2, valid.planId(), "0".repeat(64), valid.blastRadius(), false,
                16, 32, valid.rules()));
        expectInvalid(() -> FaultPlan.create("zero-budget", FaultBlastRadius.RECOVERABLE,
                false, 0, 0, List.of(r0)));
        expectInvalid(() -> new CommittedEcShardTarget("*", 1, 0, 0,
                "ec-s0-shard-0", A.toString(), 1_048_576, shardHashes.get(0)));
        expectCode(FaultInjectionException.Code.UNSUPPORTED_SCHEMA, () -> new FaultPlan(
                99, valid.planId(), valid.canonicalHash(), valid.blastRadius(), false,
                16, 32, valid.rules()));
        planValidationPassed = true;
    }

    @When("the same finite event set is evaluated in forward and reverse callback order")
    public void evaluateOrderIndependently() {
        require(planValidationPassed, "invalid plan checks did not complete");
        List<FaultRule> rules = List.of(
                FaultRule.unavailable("order-0", "order-op", target(0)),
                FaultRule.unavailable("order-1", "order-op", target(1)));
        FaultPlan orderPlan = FaultPlan.create("order-plan", FaultBlastRadius.RECOVERABLE,
                false, 16, 32, rules);
        List<FaultEvent> events = List.of(
                event(target(0), "order-event-0", "order-op"),
                event(target(1), "order-event-1", "order-op"));
        DeterministicStorageFaultInjectionPort forward = activateNew(orderPlan);
        for (FaultEvent candidate : events) evaluateAndRecord(forward, candidate);
        DeterministicStorageFaultInjectionPort reverse = activateNew(orderPlan);
        List<FaultEvent> reversed = new ArrayList<>(events);
        java.util.Collections.reverse(reversed);
        for (FaultEvent candidate : reversed) evaluateAndRecord(reverse, candidate);
        deterministicOrderPassed = forward.evidence().equals(reverse.evidence())
                && forward.evidence().size() == 4;
    }

    @Then("decisions and evidence ordered by deterministic decision ID are identical and never exceed their configured budgets")
    public void deterministicEvidence() {
        require(deterministicOrderPassed, "callback order changed deterministic evidence");
    }

    @Then("one blocked filesystem action plus four queued idempotent actions are accepted while the next submission fails as {string} without another fire")
    public void boundedExecutorSaturation(String expectedCode) throws Exception {
        FaultPlan saturationPlan = unavailablePlan("saturation-plan", "saturation-op", target(0));
        DeterministicStorageFaultInjectionPort saturationPort = activateNew(saturationPlan);
        FaultEvent saturationEvent = event(target(0), "saturation-event", "saturation-op");
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean();
        CommittedEcShardFaultAdapter.ExecutionGate gate = () -> {
            if (first.compareAndSet(false, true)) {
                entered.countDown();
                if (!release.await(5, TimeUnit.SECONDS)) {
                    throw new IOException("saturation gate timed out");
                }
            }
        };
        try (CommittedEcShardFaultAdapter saturated = new CommittedEcShardFaultAdapter(
                saturationPort, aStore, A, QUARANTINE, gate)) {
            List<CompletionStage<CommittedEcShardFaultAdapter.ActionResult>> accepted = new ArrayList<>();
            accepted.add(saturated.apply(reference, saturationEvent));
            require(entered.await(5, TimeUnit.SECONDS), "filesystem worker did not block");
            for (int index = 0; index < saturated.queueCapacity(); index++) {
                accepted.add(saturated.apply(reference, saturationEvent));
            }
            CompletionStage<CommittedEcShardFaultAdapter.ActionResult> rejected =
                    saturated.apply(reference, saturationEvent);
            try {
                rejected.toCompletableFuture().join();
                throw new AssertionError("saturated submission unexpectedly succeeded");
            } catch (CompletionException failure) {
                Throwable cause = failure.getCause();
                require(cause instanceof FaultInjectionException exception
                                && exception.code().name().equals(expectedCode),
                        "unexpected saturation outcome");
            }
            release.countDown();
            List<CommittedEcShardFaultAdapter.ActionResult> results = accepted.stream()
                    .map(stage -> stage.toCompletableFuture().join()).toList();
            require(results.stream().distinct().count() == 1
                            && saturationPort.evaluationCount() == 1
                            && saturationPort.fireCount(saturationPlan.rules().get(0).ruleId()) == 1,
                    "accepted idempotent work consumed another decision or fire");
            saturated.restoreAll().toCompletableFuture().join();
        } finally {
            release.countDown();
        }
        saturationPassed = true;
    }

    @Then("this tooling creates no health scanner, repair job, transfer, replacement publication, rebalance, cleanup, generalized chaos, or production-readiness claim")
    public void boundedToolingOnly() {
        require(deterministicOrderPassed && saturationPassed
                        && cluster != null && reference.erasureCoded(),
                "bounded tooling evidence is incomplete");
    }

    private void ensureAuthority() throws Exception {
        if (reference != null) return;
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        Map<NodeIdentity, TestCertificateAuthority.Material> materials = Map.of(
                A, authority.create("A", A), B, authority.create("B", B),
                C, authority.create("C", C));
        Map<NodeIdentity, Path> identityRoots = roots("identity");
        Map<NodeIdentity, Path> ratisRoots = roots("ratis");
        Map<NodeIdentity, RatisTlsConfig> tls = new LinkedHashMap<>();
        for (NodeIdentity node : List.of(A, B, C)) {
            TestCertificateAuthority.Material material = materials.get(node);
            tls.put(node, new RatisTlsConfig(material.certificate(), material.key(),
                    material.ca(), node, Set.of(A, B, C)));
        }
        cluster = new FixedThreeNodeRatisCluster(
                membership, identityRoots, ratisRoots, tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(WAIT);
        control = cluster.controlPlane();

        aStore = new FileLocalArtifactStore(NODE_A_ROOT.resolve("objects"),
                NODE_A_ROOT.resolve("temporary"), A);
        List<EcShardReference> shards = new ArrayList<>();
        List<ReplicaAcknowledgement> acknowledgements = new ArrayList<>();
        MessageDigest objectDigest = MessageDigest.getInstance("SHA-256");
        for (int index = 0; index < 6; index++) {
            byte[] bytes = shardBytes(index);
            String hash = hex(MessageDigest.getInstance("SHA-256").digest(bytes));
            shardHashes.put(index, hash);
            pristine.put(index, bytes);
            if (index == 0 || index == 3) seedA(index, bytes);
            NodeIdentity location = List.of(A, B, C).get(index % 3);
            EcShardReference shard = new EcShardReference(0, index, index >= 4,
                    EcShardReference.STRIPE_BYTES,
                    index < 4 ? EcShardReference.SHARD_BYTES : 0,
                    "ec-s0-shard-" + index, EcShardReference.SHARD_BYTES,
                    hash, location);
            shards.add(shard);
            acknowledgements.add(new ReplicaAcknowledgement(REFERENCE_OPERATION,
                    shard.artifactId(), location, shard.storedLength(), shard.sha256(),
                    membership.topologyEpoch(), membership.policyEpoch(), true));
            if (index < 4) objectDigest.update(bytes);
        }
        EcPublicationProposal proposal = new EcPublicationProposal(BUCKET, KEY, 0,
                REFERENCE_OPERATION, EcShardReference.STRIPE_BYTES,
                hex(objectDigest.digest()), membership.topologyEpoch(), membership.policyEpoch(),
                shards, acknowledgements, new ClusterObjectMetadata("STANDARD", Map.of(),
                Map.of(), "", Instant.parse("2026-07-14T18:00:00Z")));
        reference = new EcReferencePublicationService(control).publish(proposal).block(WAIT);
        require(reference != null && reference.storageLayout() == ClusterStorageLayout.EC_4_2,
                "authoritative EC reference was not committed");
    }

    private void seedA(int index, byte[] bytes) throws Exception {
        String artifact = "ec-s0-shard-" + index;
        try (LocalArtifactPort.IncomingSink sink = aStore.beginIncoming(
                "seed-fi-shard-" + index, artifact)) {
            for (int offset = 0; offset < bytes.length; offset += 65_536) {
                sink.accept(ByteBuffer.wrap(bytes, offset, Math.min(65_536,
                        bytes.length - offset)));
            }
            sink.publish();
        }
    }

    private void activate(FaultPlan selected) {
        selectedPort = FaultInjectionActivation.compose(
                Set.of(FaultInjectionActivation.PROFILE), true, selected, hashes(selected));
        activePort = (DeterministicStorageFaultInjectionPort) selectedPort;
    }

    private DeterministicStorageFaultInjectionPort activateNew(FaultPlan selected) {
        return (DeterministicStorageFaultInjectionPort) FaultInjectionActivation.compose(
                Set.of(FaultInjectionActivation.PROFILE), true, selected, hashes(selected));
    }

    private Map<String, String> hashes(FaultPlan selected) {
        return Map.of(A.toString(), selected.canonicalHash(),
                B.toString(), selected.canonicalHash(),
                C.toString(), selected.canonicalHash());
    }

    private FaultPlan unavailablePlan(
            String planId, String operation, CommittedEcShardTarget target) {
        return FaultPlan.create(planId, FaultBlastRadius.RECOVERABLE, false, 4, 8,
                List.of(FaultRule.unavailable(planId + "-rule", operation, target)));
    }

    private FaultPlan corruptPlan(
            String planId, String operation, CommittedEcShardTarget target,
            long offset, int mask) {
        return FaultPlan.create(planId, FaultBlastRadius.RECOVERABLE, false, 4, 8,
                List.of(FaultRule.corrupt(planId + "-rule", operation, target, offset, mask)));
    }

    private FaultEvent event(CommittedEcShardTarget target, String eventId) {
        return event(target, eventId, plan == null ? "disabled-op" : plan.rules().get(0).operationId());
    }

    private FaultEvent event(
            CommittedEcShardTarget target, String eventId, String operation) {
        return new FaultEvent(eventId, operation,
                FaultSemanticPoint.AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE,
                target);
    }

    private CommittedEcShardTarget target(int shardIndex) {
        EcShardReference shard = reference.ecShards().stream()
                .filter(candidate -> candidate.stripeIndex() == 0
                        && candidate.shardIndex() == shardIndex)
                .findFirst().orElseThrow();
        return new CommittedEcShardTarget(reference.operationId(), reference.generation(),
                shard.stripeIndex(), shard.shardIndex(), shard.artifactId(),
                shard.location().toString(), shard.storedLength(), shard.sha256());
    }

    private static CommittedEcShardTarget copyTarget(
            CommittedEcShardTarget target, String referenceIdentity, long generation,
            String artifact, String node, String sha) {
        return new CommittedEcShardTarget(referenceIdentity, generation,
                target.stripeIndex(), target.shardIndex(), artifact, node,
                target.storedLength(), sha);
    }

    private void assertReferenceUnchanged() {
        ObjectReferenceGeneration current = control.objectReference(BUCKET, KEY).block(WAIT);
        require(reference.equals(current), "fault action changed authoritative Ratis reference");
    }

    private void assertExact(int shard) throws Exception {
        Path path = aStore.publishedPath("ec-s0-shard-" + shard);
        require(Files.isRegularFile(path) && Files.size(path) == 1_048_576
                        && sha256(path).equals(shardHashes.get(shard)),
                "shard does not match committed facts");
    }

    private static void evaluateAndRecord(
            DeterministicStorageFaultInjectionPort port, FaultEvent event) {
        FaultDecision decision = port.evaluate(event);
        require(decision instanceof FaultDecision.Fire,
                "exact deterministic order event did not fire");
        port.recordOutcome(new FaultOutcome(decision.decisionId(), FaultOutcomeCode.APPLIED));
    }

    private Map<Path, String> filesystemHashes(Path root) throws Exception {
        if (!Files.exists(root)) return Map.of();
        Map<Path, String> hashes = new LinkedHashMap<>();
        try (Stream<Path> walk = Files.walk(root)) {
            for (Path path : walk.filter(Files::isRegularFile).sorted().toList()) {
                if (!path.startsWith(ROOT.resolve("three-node"))) {
                    hashes.put(root.relativize(path), sha256(path));
                }
            }
        }
        return Map.copyOf(hashes);
    }

    private static byte[] shardBytes(int shardIndex) {
        byte[] bytes = new byte[Math.toIntExact(EcShardReference.SHARD_BYTES)];
        for (int index = 0; index < bytes.length; index++) {
            bytes[index] = (byte) ((index * 31 + shardIndex * 17) % 251);
        }
        return bytes;
    }

    private static MembershipSnapshot membership() {
        return new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", 21801,
                        "127.0.0.1", 21901, "zone-a"),
                new ClusterMember("B", B, "127.0.0.1", 21802,
                        "127.0.0.1", 21902, "zone-b"),
                new ClusterMember("C", C, "127.0.0.1", 21803,
                        "127.0.0.1", 21903, "zone-c")),
                "topology-1", "policy-1");
    }

    private static Map<NodeIdentity, Path> roots(String child) {
        return Map.of(A, ROOT.resolve("three-node/node-a").resolve(child),
                B, ROOT.resolve("three-node/node-b").resolve(child),
                C, ROOT.resolve("three-node/node-c").resolve(child));
    }

    private static String sha256(Path path) throws Exception {
        return hex(MessageDigest.getInstance("SHA-256")
                .digest(Files.readAllBytes(path)));
    }

    private static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    private static void expectInvalid(Runnable action) {
        expectCode(FaultInjectionException.Code.INVALID_PLAN, action);
    }

    private static void expectCode(FaultInjectionException.Code code, Runnable action) {
        try {
            action.run();
            throw new AssertionError("expected fault-injection failure " + code);
        } catch (FaultInjectionException expected) {
            require(expected.code() == code,
                    "unexpected fault-injection code " + expected.code());
        }
    }

    private static void deleteRecursively(Path path) throws Exception {
        if (!Files.exists(path)) return;
        try (Stream<Path> walk = Files.walk(path)) {
            for (Path entry : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(entry);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
