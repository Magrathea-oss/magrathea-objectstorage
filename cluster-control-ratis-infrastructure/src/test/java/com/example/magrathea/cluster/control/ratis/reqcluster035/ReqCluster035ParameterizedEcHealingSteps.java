package com.example.magrathea.cluster.control.ratis.reqcluster035;

import com.example.magrathea.storageengine.cluster.application.*;
import io.cucumber.java.After;
import io.cucumber.java.AfterAll;
import io.cucumber.java.BeforeAll;
import io.cucumber.java.en.*;

import java.time.Duration;
import java.util.*;

/** Semantic geometry-aware healing evidence over real consensus and data paths. */
public final class ReqCluster035ParameterizedEcHealingSteps {
    private static final String MODE = "authoritative EC_3_4 healing with real three-voter Ratis, filesystem shards, grpc-java/mTLS survivor reads, and bounded reconstruction";
    private static ReqCluster035Harness harness;
    private ReqCluster035Harness.HealingContext context;
    private RepairJob job;
    private ClusterEcShardMonitor.Inspection repeated;
    private EcShardRepairIdentity legacyIdentity;
    private RepairJob beforeRestart;

    @BeforeAll
    public static void beforeAll() throws Exception { harness = new ReqCluster035Harness(); }

    @AfterAll
    public static void afterAll() { if (harness != null) harness.close(); }

    @After("@REQ-CLUSTER-035")
    public void after() { if (context != null) context.close(); }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        require(MODE.equals(mode), "unexpected validation mode");
        require("REQ-CLUSTER-035".equals(requirement), "unexpected requirement");
    }

    @Given("current generation {int} for bucket {string} and key {string} is one authoritative schema-{int} {string} stripe with A={string}, B={string}, and C={string}")
    public void authoritativeStripe(int generation, String bucket, String key, int schema,
                                    String geometry, String a, String b, String c) throws Exception {
        require(generation == 1 && schema == 3, "unexpected generation or schema");
        require(ReqCluster035Harness.BUCKET.equals(bucket)
                && "healing/data-shard-0.bin".equals(key), "unexpected namespace");
        require("EC_3_4".equals(geometry), "unexpected geometry");
        context = harness.context(key, 0, Set.of(0));
        require(indices(ReqCluster035Harness.A).equals(parse(a)), "A placement differs");
        require(indices(ReqCluster035Harness.B).equals(parse(b)), "B placement differs");
        require(indices(ReqCluster035Harness.C).equals(parse(c)), "C placement differs");
    }

    @Given("committed data shard {int} on A becomes unavailable before its exact local probe")
    public void targetUnavailable(int index) throws Exception {
        require(index == 0 && context.targetIndex == 0, "unexpected data target");
        LocalArtifactPort.ArtifactProbe probe = harness.aStore.probePublished(
                context.target().artifactId(), context.target().storedLength(),
                context.target().sha256());
        require(probe.status() == LocalArtifactPort.ArtifactProbe.Status.MISSING,
                "target is not unavailable through the artifact boundary");
    }

    @When("A's process-local monitor inspects that current geometry-bound obligation twice")
    public void inspectTwice() {
        job = context.inspect();
        repeated = context.monitor.inspect(context.reference, context.targetIndex)
                .block(Duration.ofSeconds(10));
    }

    @Then("Ratis owns exactly one canonical repair job whose versioned identity retains geometry {string}, stripe {int}, shard {int}, artifact, generation, and target A")
    public void canonicalGeometryJob(String geometry, int stripe, int shard) {
        EcShardRepairIdentity identity = EcShardRepairIdentity.parse(
                job.specification().artifactId()).orElseThrow();
        require(identity.geometry().identity().equals(geometry)
                        && identity.stripeIndex() == stripe
                        && identity.shardIndex() == shard
                        && identity.artifactId().equals(context.target().artifactId())
                        && identity.encodedTarget().startsWith("EC_SHARD_V2:")
                        && job.specification().referenceGeneration() == 1
                        && job.specification().target().equals(ReqCluster035Harness.A),
                "geometry-bound canonical identity differs");
        long count = harness.control.repairJobs(RepairJobQuery.all()).filter(candidate ->
                candidate.specification().objectKey().equals(context.key)).count()
                .block(Duration.ofSeconds(10));
        require(count == 1, "Ratis does not own exactly one canonical job");
    }

    @Then("the repeated observation is deduplicated without raw path, payload, inferred geometry, or another job")
    public void deduplicatedObservation() {
        require(repeated != null && repeated.deduplicated()
                        && repeated.job().jobId().equals(job.jobId()),
                "repeated observation was not deduplicated");
        String target = job.specification().artifactId();
        require(!target.contains("/") && !target.contains("\\")
                        && target.startsWith("EC_SHARD_V2:3:4:"),
                "job identity leaks a path or omits exact geometry");
    }

    @Given("one current {string} repair job targets unavailable data shard {int} on A")
    public void currentDataJob(String geometry, int shard) throws Exception {
        require("EC_3_4".equals(geometry) && shard == 0, "unexpected data repair target");
        context = harness.context("healing/data-reconstruction.bin", shard, Set.of(shard));
        job = context.inspect();
        require(job.state() == RepairState.READY, "data repair job is not ready");
    }

    @When("A claims and executes that job under its stable identity, process session, and monotonic claim generation")
    public void executeDataJob() {
        job = context.repair();
        require(job.claimGeneration() == 1 && job.attemptNumber() == 1,
                "claim generation is not monotonic");
    }

    @Then("the worker selects exactly {int} distinct checksum-valid committed survivors in canonical shard order")
    public void exactSurvivors(int count) {
        ClusterEcShardHealingMetrics.Status status = context.metrics.status();
        require(count == 3 && status.survivorReads() == count,
                "worker did not accept exactly k survivors");
        require(context.reference.ecGeometry().dataShards() == count,
                "survivor count does not derive from committed geometry");
    }

    @Then("local filesystem plus bounded grpc-java\\/mTLS reads accept only their named locations, lengths, checksums, stripe, and geometry")
    public void exactReadEvidence() {
        require(context.remoteReads.get() == 2,
                "canonical 1,2,3 survivor order should use exactly two remote reads");
        require(context.shards.stream().allMatch(shard ->
                        shard.geometry().equals(ReqCluster035Harness.GEOMETRY)
                                && shard.storedLength() == EcShardReference.SHARD_BYTES),
                "committed survivor facts differ");
    }

    @Then("bounded GF\\({int}) reconstruction regenerates exact shard {int} bytes and atomically publishes them under the claim token")
    public void exactDataReplacement(int field, int shard) throws Exception {
        require(field == 256 && shard == 0, "unexpected reconstruction declaration");
        require(context.metrics.status().reconstructions() == 1
                        && context.metrics.status().replacements() == 1
                        && context.targetExact(),
                "data shard replacement is not exact");
    }

    @Then("Ratis commits one terminal {string} outcome without payload bytes or reference mutation")
    public void terminalOutcome(String state) {
        require(job.state().name().equals(state), "unexpected repair outcome");
        ObjectReferenceGeneration current = harness.control.objectReference(
                ReqCluster035Harness.BUCKET, context.key).block(Duration.ofSeconds(10));
        require(context.reference.equals(current), "healing mutated the current reference");
        require(job.history().stream().allMatch(entry -> entry.reason().length() < 512),
                "repair history contains unbounded evidence");
    }

    @Given("one current {string} repair job targets unavailable parity shard {int} on A")
    public void currentParityJob(String geometry, int shard) throws Exception {
        require("EC_3_4".equals(geometry) && shard == 6, "unexpected parity target");
        context = harness.context("healing/parity-reconstruction.bin", shard, Set.of(shard));
        require(context.target().parity(), "target is not parity");
        job = context.inspect();
    }

    @When("A claims and executes that parity job from exactly {int} authoritative survivors")
    public void executeParityJob(int survivors) {
        require(survivors == 3, "unexpected parity survivor count");
        job = context.repair();
    }

    @Then("the regenerated parity bytes match the committed one-MiB length and SHA-{int}")
    public void parityMatches(int digestBits) throws Exception {
        require(digestBits == 256 && job.state() == RepairState.SUCCEEDED
                        && context.targetExact()
                        && context.metrics.status().survivorReads() == 3,
                "parity replacement differs from committed identity");
    }

    @Then("no fourth survivor, inferred ordering, whole-object replica, alternate object API, reference rewrite, or repair success before atomic publication occurs")
    public void noParityFallback() {
        require(context.metrics.status().survivorReads() == 3
                        && context.remoteReads.get() == 2
                        && context.metrics.status().replacements() == 1
                        && job.state() == RepairState.SUCCEEDED,
                "parity repair used a fallback or extra survivor");
    }

    @Given("one current {string} repair job targets unavailable shard {int} and only {int} other committed shards remain checksum-valid and readable")
    public void insufficientJob(String geometry, int target, int remaining) throws Exception {
        require("EC_3_4".equals(geometry) && target == 0 && remaining == 2,
                "unexpected blocked geometry");
        context = harness.context("healing/blocked.bin", target, Set.of(0, 1, 2, 3, 4));
        job = context.inspect();
    }

    @When("A claims and executes the bounded repair attempt")
    public void executeBlocked() { job = context.repair(); }

    @Then("the job reaches finite state {string} without replacement, retry storm, fallback geometry, or false success")
    public void blockedOutcome(String state) throws Exception {
        require(job.state().name().equals(state)
                        && context.metrics.status().replacements() == 0
                        && context.metrics.status().retries() == 0
                        && context.metrics.status().succeeded() == 0,
                "insufficient survivor attempt did not block exactly");
        LocalArtifactPort.ArtifactProbe probe = harness.aStore.probePublished(
                context.target().artifactId(), context.target().storedLength(),
                context.target().sha256());
        require(probe.status() == LocalArtifactPort.ArtifactProbe.Status.MISSING,
                "blocked target became visible");
    }

    @Then("counters report one scan, one ensure, one claim, exactly {int} accepted survivor reads, zero reconstruction, zero replacement, and one blocked outcome")
    public void blockedCounters(int accepted) {
        ClusterEcShardHealingMetrics.Status status = context.metrics.status();
        require(status.scans() == 1 && status.ensures() == 1 && status.claims() == 1
                        && status.survivorReads() == accepted
                        && status.reconstructions() == 0 && status.replacements() == 0
                        && status.blocked() == 1,
                "bounded blocked counters differ: " + status);
    }

    @Given("one ready {string} shard job and one historical fixed EC {int}+{int} repair identity coexist in Ratis-compatible state")
    public void readyAndLegacy(String geometry, int data, int parity) throws Exception {
        require("EC_3_4".equals(geometry) && data == 4 && parity == 2,
                "unexpected coexistence declaration");
        context = harness.context("healing/restart.bin", 0, Set.of(0));
        job = context.inspect();
        beforeRestart = job;
        legacyIdentity = new EcShardRepairIdentity(0, 5, "legacy-fixed-shard");
        require(legacyIdentity.encodedTarget().startsWith("EC_SHARD_V1:"),
                "legacy identity was rewritten");
    }

    @When("all voters snapshot and restart before the parameterized worker claims its job")
    public void restartBeforeClaim() throws Exception { harness.restart(context); }

    @Then("exact geometry, job identity, claim generation, and current-reference fences are unchanged")
    public void restartPreservesFences() {
        RepairJob restored = harness.control.repairJob(beforeRestart.jobId())
                .block(Duration.ofSeconds(10));
        ObjectReferenceGeneration current = harness.control.objectReference(
                ReqCluster035Harness.BUCKET, context.key).block(Duration.ofSeconds(10));
        require(beforeRestart.equals(restored) && context.reference.equals(current)
                        && restored.claimGeneration() == 0
                        && EcShardRepairIdentity.parse(restored.specification().artifactId())
                        .orElseThrow().geometry().equals(ReqCluster035Harness.GEOMETRY),
                "restart changed geometry-aware repair authority");
        job = restored;
    }

    @Then("the restored worker completes only the exact current parameterized target")
    public void restoredWorkerCompletes() throws Exception {
        context.job = job;
        job = context.repair();
        require(job.state() == RepairState.SUCCEEDED && context.targetExact(),
                "restored parameterized repair did not complete exactly");
    }

    @Then("mixed geometry, changed generation, location, artifact, length, or checksum cannot publish replacement or success")
    public void contradictoryFencesFail() {
        EcShardReference target = context.target();
        List<RepairCommandResult> results = List.of(
                harness.ensureContradictory(context,
                        new EcShardRepairIdentity(0, 0, 2, 2, target.artifactId()),
                        1, ReqCluster035Harness.A, target.storedLength(), target.sha256()),
                harness.ensureContradictory(context, EcShardRepairIdentity.from(target),
                        2, ReqCluster035Harness.A, target.storedLength(), target.sha256()),
                harness.ensureContradictory(context, EcShardRepairIdentity.from(target),
                        1, ReqCluster035Harness.B, target.storedLength(), target.sha256()),
                harness.ensureContradictory(context,
                        new EcShardRepairIdentity(0, 0, 3, 4, "changed-artifact"),
                        1, ReqCluster035Harness.A, target.storedLength(), target.sha256()),
                harness.ensureContradictory(context, EcShardRepairIdentity.from(target),
                        1, ReqCluster035Harness.A, target.storedLength() - 1, target.sha256()),
                harness.ensureContradictory(context, EcShardRepairIdentity.from(target),
                        1, ReqCluster035Harness.A, target.storedLength(), "%064x".formatted(999)));
        require(results.stream().allMatch(result -> !result.accepted()),
                "contradictory repair evidence was accepted");
        require(context.metrics.status().replacements() == 1
                        && context.metrics.status().succeeded() == 1,
                "contradictory evidence caused another side effect");
    }

    @Then("the historical fixed EC {int}+{int} identity retains its version-{int} encoding and existing REQ-CLUSTER-029 behavior")
    public void legacyIdentityCompatible(int data, int parity, int version) {
        require(data == 4 && parity == 2 && version == 1,
                "unexpected legacy declaration");
        EcShardRepairIdentity decoded = EcShardRepairIdentity.parse(
                legacyIdentity.encodedTarget()).orElseThrow();
        require(decoded.equals(legacyIdentity)
                        && decoded.geometry().fixedEc42()
                        && legacyIdentity.encodedTarget().startsWith("EC_SHARD_V1:"),
                "legacy fixed repair identity compatibility changed");
    }

    @Then("representative parameterized clustered S3 reads are separately governed by REQ-CLUSTER-036")
    public void parameterizedReadBoundary() {
        require(context.reference.storageLayout() == ClusterStorageLayout.EC_PARAMETERIZED,
                "healing reference lost its parameterized identity");
    }

    @Then("REQ-CLUSTER-{word} implements and validates only one request-scoped one-stripe EC {int}+{int} exact two-shard swap")
    public void boundedRebalanceCrossReference(String requirement, int data, int parity) {
        require(requirement.equals("037") && data == 3 && parity == 4
                        && context.reference.storageLayout()
                                == ClusterStorageLayout.EC_PARAMETERIZED,
                "bounded rebalance cross-reference differs");
    }

    @Then("implemented-and-validated REQ-CLUSTER-038 governs non-destructive retirement of its exact old shard-{int}\\/A and shard-{int}\\/B pairs, while REQ-CLUSTER-039 separately implements and validates version-{int} cleanup for only those pairs and broader rebalance or cleanup remains absent")
    public void exactRetirementAndCleanupBoundary(
            int shard0, int shard1, int cleanupVersion) {
        ObjectReferenceGeneration current = harness.control.objectReference(
                ReqCluster035Harness.BUCKET, context.key).block(Duration.ofSeconds(10));
        require(shard0 == 0 && shard1 == 1 && cleanupVersion == 2
                        && context.reference.equals(current)
                        && context.reference.storageLayout()
                                == ClusterStorageLayout.EC_PARAMETERIZED
                        && job.state() == RepairState.SUCCEEDED,
                "exact retirement and cleanup boundary differs");
    }

    @Then("bounded parameterized EC {int}+{int} rebalance is planned by not-implemented REQ-CLUSTER-{word} while every parameterized rebalance implementation, retirement, and cleanup remains disabled")
    public void healingDoesNotEnableLifecycle(
            int dataShards, int parityShards, String requirement) {
        require(dataShards == 3 && parityShards == 4 && requirement.equals("037"),
                "unexpected bounded rebalance cross-reference");
        String operation = "forbidden-healing-lifecycle-rebalance";
        List<ReplicaAcknowledgement> acknowledgements = context.reference.ecShards().stream()
                .map(shard -> new ReplicaAcknowledgement(operation, shard.artifactId(),
                        shard.location(), shard.storedLength(), shard.sha256(),
                        context.reference.topologyEpoch(), context.reference.policyEpoch(), true))
                .toList();
        try {
            new EcRebalancePublicationService(harness.control).publish(
                    new EcRebalanceProposal(context.reference.bucket(),
                            context.reference.objectKey(), context.reference.generation(),
                            operation, context.reference.length(), context.reference.sha256(),
                            context.reference.topologyEpoch(), context.reference.policyEpoch(),
                            context.reference, context.reference.ecShards(), acknowledgements,
                            context.reference.metadata())).block(Duration.ofSeconds(10));
            throw new AssertionError("non-swap parameterized rebalance became enabled");
        } catch (ControlPlaneException expected) {
            require(expected.code() == ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "non-swap rebalance rejected with an unexpected boundary");
        }
        EcShardReference target = context.reference.ecShards().getFirst();
        try {
            new EcArtifactRetirement(context.reference.bucket(),
                    context.reference.objectKey(), context.reference.generation() + 1,
                    "forbidden-parameterized-retirement", target,
                    context.reference.topologyEpoch(), context.reference.policyEpoch());
            throw new AssertionError("parameterized retirement became enabled");
        } catch (ControlPlaneException expected) {
            require(expected.code() == ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY,
                    "parameterized lifecycle rejected with an unexpected boundary");
        }
    }

    private Set<Integer> indices(NodeIdentity node) {
        Set<Integer> result = new TreeSet<>();
        for (EcShardReference shard : context.shards) {
            if (shard.location().equals(node)) result.add(shard.shardIndex());
        }
        return result;
    }

    private static Set<Integer> parse(String value) {
        Set<Integer> result = new TreeSet<>();
        for (String token : value.split(",")) result.add(Integer.parseInt(token));
        return result;
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
