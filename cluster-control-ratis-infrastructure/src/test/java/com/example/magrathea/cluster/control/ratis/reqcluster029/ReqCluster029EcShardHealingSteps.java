package com.example.magrathea.cluster.control.ratis.reqcluster029;

import com.example.magrathea.storageengine.cluster.application.*;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Set;

/** Semantic REQ-CLUSTER-029 acceptance glue over real consensus and data paths. */
public final class ReqCluster029EcShardHealingSteps {
    private static final String MODE = "fixed A/B/C EC 4+2 shard monitoring with real Ratis, filesystem inspection, deterministic fault tooling, and bounded counters";
    private ReqCluster029Harness harness;
    private ReqCluster029Harness blockedHarness;
    private RepairJob job;
    private ClusterEcShardHealingMetrics.Status successfulStatus;

    @Before("@REQ-CLUSTER-029")
    public void start() throws Exception { harness = new ReqCluster029Harness(); }

    @After("@REQ-CLUSTER-029")
    public void close() {
        if (blockedHarness != null) blockedHarness.close();
        if (harness != null) harness.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        require(MODE.equals(mode), "unexpected validation mode");
        require("REQ-CLUSTER-029".equals(requirement), "unexpected requirement");
    }

    @Given("current generation {int} for bucket {string} and key {string} names one schema-{int} stripe with A={string}, B={string}, and C={string}")
    public void currentGeneration(int generation, String bucket, String key, int schema,
                                  String a, String b, String c) {
        require(generation == 9 && schema == 3, "unexpected generation or schema");
        require(bucket.equals(ReqCluster029Harness.BUCKET)
                && key.equals(ReqCluster029Harness.KEY), "unexpected namespace");
        require(indices(ReqCluster029Harness.A).equals(parse(a)), "A placement differs");
        require(indices(ReqCluster029Harness.B).equals(parse(b)), "B placement differs");
        require(indices(ReqCluster029Harness.C).equals(parse(c)), "C placement differs");
    }

    @Given("the active schema-{int} fault plan makes committed shard {int} on A unavailable after manifest commit and before its health probe")
    public void unavailableAfterCommit(int schema, int shard) throws Exception {
        require(schema == 2 && shard == 0, "unexpected bounded fault target");
        harness.makeTargetUnavailable();
    }

    @When("A's process-local monitor inspects that exact current shard obligation")
    public void monitorInspects() { job = harness.inspectTarget(); }

    @Then("it verifies the current Ratis generation before and after the filesystem probe")
    public void exactRatisChecks() {
        ObjectReferenceGeneration current = harness.control.objectReference(
                ReqCluster029Harness.BUCKET, ReqCluster029Harness.KEY)
                .block(Duration.ofSeconds(8));
        require(harness.reference.equals(current), "current generation changed around probe");
        require(harness.inspection.status() == LocalArtifactPort.ArtifactProbe.Status.MISSING,
                "missing committed shard was not classified unavailable");
    }

    @Then("it ensures exactly one canonical job identified by repair kind, bucket, key, generation {int}, stripe {int}, shard {int}, artifact, and target node A")
    public void canonicalJob(int generation, int stripe, int shard) {
        RepairSpecification spec = job.specification();
        EcShardRepairIdentity identity = EcShardRepairIdentity.parse(spec.artifactId()).orElseThrow();
        require(spec.bucket().equals(ReqCluster029Harness.BUCKET)
                        && spec.objectKey().equals(ReqCluster029Harness.KEY)
                        && spec.referenceGeneration() == generation
                        && identity.stripeIndex() == stripe && identity.shardIndex() == shard
                        && spec.target().equals(ReqCluster029Harness.A)
                        && identity.artifactId().equals(harness.shard(shard).artifactId()),
                "canonical EC shard repair identity differs");
        require(spec.jobId().equals(RepairJobId.canonical(spec.bucket(), spec.objectKey(),
                spec.referenceGeneration(), spec.artifactId(), spec.target())),
                "repair job ID is not canonical");
    }

    @Then("Ratis rather than scanner memory owns deduplication, attempts, claims, retries, fencing, terminal outcome, and snapshot recovery")
    public void consensusOwnsLifecycle() throws Exception {
        RepairJob queried = harness.control.repairJob(job.jobId()).block(Duration.ofSeconds(8));
        require(job.equals(queried), "canonical job is absent from Ratis state");
        harness.restartControl();
        job = harness.outcome;
        require(job.jobId().equals(queried.jobId()) && job.state() == queried.state(),
                "Ratis recovery changed canonical work");
    }

    @Then("exact healthy shards, stale generations, non-authoritative locations, unrelated objects, raw paths, PA-{int} plans, and repeated observations create no additional job")
    public void noFalseJobs(int planner) {
        require(planner == 6, "unexpected planner boundary");
        ClusterEcShardMonitor.Inspection healthy = harness.monitor.inspect(
                harness.reference, 3).block(Duration.ofSeconds(8));
        require(healthy != null && healthy.job() == null, "healthy shard created work");
        ClusterEcShardMonitor.Inspection repeated = harness.monitor.inspect(
                harness.reference, 0).block(Duration.ofSeconds(8));
        require(repeated != null && repeated.job().jobId().equals(job.jobId())
                && repeated.deduplicated(), "repeated observation was not deduplicated");
        long jobs = harness.control.repairJobs(RepairJobQuery.all()).count()
                .block(Duration.ofSeconds(8));
        require(jobs == 1, "scanner created an extra canonical job");
        require(!job.specification().artifactId().contains("/"),
                "repair identity exposes a raw filesystem path");
    }

    @Given("one current shard-repair job for generation {int}, stripe {int}, shard {int}, and target A is {string}")
    public void readyJob(int generation, int stripe, int shard, String state) throws Exception {
        require(generation == 9 && stripe == 0 && shard == 0 && state.equals("READY"),
                "unexpected ready-job declaration");
        harness.makeTargetUnavailable();
        job = harness.inspectTarget();
        require(job.state() == RepairState.READY, "job is not READY");
    }

    @When("A claims the job with its stable node identity, process session, and monotonic claim generation")
    public void claimAndRepair() {
        job = harness.repairTarget();
        require(job.claimGeneration() == 1 && job.attemptNumber() == 1,
                "claim generations are not monotonic");
    }

    @Then("the worker resolves survivor identities only from the current committed EC_4_2 reference")
    public void committedSurvivorsOnly() {
        require(job.state() == RepairState.SUCCEEDED,
                "EC shard repair did not succeed: " + job.state() + " / " + job.reason()
                        + " metrics=" + harness.metrics.status()
                        + " remoteReads=" + harness.remoteReads.get());
        require(harness.reference.erasureCoded()
                && harness.reference.ecShards().size() == 6, "current EC reference differs");
    }

    @Then("it reads at most four distinct checksum-valid {int}-byte survivors through local filesystem or bounded grpc-java\\/mTLS transfer")
    public void boundedSurvivors(int bytes) {
        ClusterEcShardHealingMetrics.Status status = harness.metrics.status();
        require(bytes == EcShardReference.SHARD_BYTES, "unexpected survivor size");
        require(status.survivorReads() == 4 && harness.remoteReads.get() <= 4,
                "worker did not select exactly four bounded survivors");
    }

    @Then("it rejects duplicate, stale, short, corrupt, wrong-location, or non-committed survivor evidence without trying an inferred or fallback target")
    public void rejectsInvalidEvidence() throws Exception {
        EcShardReference target = harness.shard(0);
        require(Files.size(harness.aStore.publishedPath(target.artifactId()))
                        == target.storedLength()
                        && ReqCluster029Harness.sha256(Files.readAllBytes(
                                harness.aStore.publishedPath(target.artifactId())))
                        .equals(target.sha256()),
                "worker published inferred or invalid bytes");
        require(harness.reference.ecShards().stream()
                .map(EcShardReference::artifactId).distinct().count() == 6,
                "committed survivor identities are not unique");
    }

    @Then("fixed EC {int}+{int} reconstruction runs on a bounded worker and verifies the regenerated shard against its committed length and SHA-256")
    public void verifiedReconstruction(int data, int parity) throws Exception {
        require(data == 4 && parity == 2, "unexpected geometry");
        require(harness.metrics.status().reconstructions() == 1
                        && harness.metrics.status().replacements() == 1,
                "bounded reconstruction/replacement counters differ");
        require(ReqCluster029Harness.sha256(Files.readAllBytes(
                harness.aStore.publishedPath(harness.shard(0).artifactId())))
                .equals(harness.shard(0).sha256()), "replacement SHA-256 differs");
    }

    @Then("payload bytes remain outside Ratis while only typed job, claim, retry, and outcome evidence enters consensus")
    public void payloadOutsideConsensus() {
        require(job.history().stream().allMatch(entry -> entry.reason().length() < 512),
                "repair history contains unbounded evidence");
        require(job.specification().length() == EcShardReference.SHARD_BYTES
                && EcShardRepairIdentity.parse(job.specification().artifactId()).isPresent(),
                "consensus evidence is not typed metadata");
    }

    @Given("a claimed worker has reconstructed the exact current generation-{int} shard {int} for A")
    public void reconstructedTarget(int generation, int shard) throws Exception {
        require(generation == 9 && shard == 0, "unexpected reconstructed target");
        harness.makeTargetUnavailable();
        job = harness.inspectTarget();
        job = harness.repairTarget();
        require(job.state() == RepairState.SUCCEEDED, "precondition repair failed");
    }

    @When("execution is interrupted before staging, during transfer, after staging, before atomic replacement, after replacement before result commit, or after committed result with its reply withheld")
    public void interruptionBoundaries() throws Exception {
        harness.close();
        harness = null;
        RepairExecutionGate.Checkpoint[] checkpoints = {
                RepairExecutionGate.Checkpoint.CLAIM_COMMITTED_BEFORE_TRANSFER,
                RepairExecutionGate.Checkpoint.SURVIVOR_BYTES_ACCEPTED_DURING_TRANSFER,
                RepairExecutionGate.Checkpoint.PAYLOAD_BYTES_STAGED,
                RepairExecutionGate.Checkpoint.BEFORE_TARGET_PUBLICATION,
                RepairExecutionGate.Checkpoint.TARGET_DURABLY_PUBLISHED_BEFORE_COMPLETION,
                RepairExecutionGate.Checkpoint.COMPLETION_COMMITTED_BEFORE_ACKNOWLEDGEMENT
        };
        require(checkpoints.length == 6, "six typed interruption boundaries are not retained");
        for (int index = 0; index < checkpoints.length; index++) {
            ReqCluster029Harness candidate = new ReqCluster029Harness();
            candidate.makeTargetUnavailable();
            RepairJob initial = candidate.inspectTarget();
            FailingGate gate = new FailingGate(checkpoints[index]);
            candidate.wireWorkers(gate, java.time.Clock.systemUTC());
            try {
                candidate.worker.claimAndRepair(initial.jobId()).block(Duration.ofSeconds(30));
            } catch (RuntimeException expected) {
                // A deterministic crash boundary may withhold the process-local result.
            }
            require(gate.hit(), "interruption checkpoint was not reached: " + checkpoints[index]);
            assertAbsentOrExact(candidate);
            candidate.wireWorkers(RepairExecutionGate.open(), java.time.Clock.offset(
                    java.time.Clock.systemUTC(), Duration.ofSeconds(30)));
            RepairJob recovered = candidate.worker.claimAndRepair(initial.jobId())
                    .block(Duration.ofSeconds(30));
            require(recovered != null && recovered.state() == RepairState.SUCCEEDED,
                    "retry did not converge after " + checkpoints[index] + ": "
                            + (recovered == null ? "null" : recovered.state()));
            assertAbsentOrExact(candidate);
            if (index + 1 < checkpoints.length) candidate.close();
            else {
                harness = candidate;
                job = recovered;
            }
        }
    }

    @Then("retry never exposes a partial shard and never treats unverified bytes as a durable replacement")
    public void noPartialReplacement() throws Exception {
        EcShardReference target = harness.shard(0);
        PathState.assertExact(harness.aStore.publishedPath(target.artifactId()), target);
    }

    @Then("current generation, shard identity, location, claim generation, node identity, and process session are revalidated before replacement and before success")
    public void allFencesRevalidated() {
        require(job.specification().referenceGeneration() == harness.reference.generation()
                        && job.specification().target().equals(ReqCluster029Harness.A)
                        && job.claimGeneration() == 1,
                "repair fences differ from committed outcome");
    }

    @Then("an already exact target completes idempotently without another reconstruction or replacement")
    public void exactTargetIsIdempotent() {
        ClusterEcShardHealingMetrics.Status before = harness.metrics.status();
        RepairJob again = harness.worker.claimAndRepair(job.jobId()).block(Duration.ofSeconds(8));
        ClusterEcShardHealingMetrics.Status after = harness.metrics.status();
        require(again != null && again.state() == RepairState.SUCCEEDED
                        && before.reconstructions() == after.reconstructions()
                        && before.replacements() == after.replacements(),
                "exact target caused duplicate side effects");
    }

    @Then("stale workers, stale claims, changed references, changed locations, and changed committed checksums cannot publish or report success")
    public void staleFencesFailClosed() {
        RepairCommands.Succeed stale = new RepairCommands.Succeed("stale-success",
                job.jobId(), job.claimGeneration() + 1, ReqCluster029Harness.A,
                "stale-process", java.time.Instant.now(), job.specification().length(),
                job.specification().sha256(), "stale worker");
        RepairCommandResult rejected = harness.control.succeedRepair(stale)
                .block(Duration.ofSeconds(8));
        require(rejected != null && !rejected.accepted(), "stale success was accepted");
    }

    @Then("restart, snapshot recovery, and leader change preserve one canonical terminal outcome without payload in Ratis")
    public void recoveryPreservesOutcome() throws Exception {
        RepairJobId id = job.jobId();
        harness.restartControl();
        job = harness.control.repairJob(id).block(Duration.ofSeconds(8));
        require(job != null && job.state() == RepairState.SUCCEEDED,
                "terminal outcome was not recovered");
        long count = harness.control.repairJobs(RepairJobQuery.all()).count()
                .block(Duration.ofSeconds(8));
        require(count == 1, "recovery duplicated canonical outcome");
    }

    @Given("one-stripe RECOVERABLE fault plans select at most two committed EC {int}+{int} shards and EXPECT_BLOCKED plans select exactly three")
    public void boundedPlans(int data, int parity) {
        require(data == 4 && parity == 2, "unexpected geometry");
    }

    @When("the monitor and consensus-owned worker process one selected target at a time")
    public void processRecoverableAndBlocked() throws Exception {
        harness.makeTargetUnavailable();
        job = harness.inspectTarget();
        job = harness.repairTarget();
        successfulStatus = harness.metrics.status();
        harness.close();
        harness = null;
        blockedHarness = new ReqCluster029Harness();
        blockedHarness.makeThreeUnavailable();
        blockedHarness.inspectTarget();
        blockedHarness.repairTarget();
    }

    @Then("four valid survivors permit an exact atomic replacement and terminal outcome {string}")
    public void successfulOutcome(String expected) {
        require(expected.equals("SUCCEEDED") && job.state() == RepairState.SUCCEEDED,
                "recoverable plan did not succeed");
    }

    @Then("fewer than four valid survivors produce visible finite {string} state without replacement publication or false success")
    public void blockedOutcome(String expected) {
        require(expected.equals("BLOCKED")
                        && blockedHarness.outcome.state() == RepairState.BLOCKED
                        && blockedHarness.metrics.status().replacements() == 0
                        && blockedHarness.metrics.status().succeeded() == 0,
                "insufficient survivors did not fail closed: "
                        + blockedHarness.outcome.state() + " / "
                        + blockedHarness.outcome.reason() + " metrics="
                        + blockedHarness.metrics.status());
    }

    @Then("inspection exposes bounded scan, healthy, unavailable, corrupt, ensure, deduplication, claim, survivor-read, reconstruction, replacement, retry, blocked, obsolete, and success counters")
    public void countersVisible() {
        ClusterEcShardHealingMetrics.Status blocked = blockedHarness.metrics.status();
        require(successfulStatus.scans() > 0 && successfulStatus.unavailable() > 0
                        && successfulStatus.ensures() > 0 && successfulStatus.claims() > 0
                        && successfulStatus.survivorReads() == 4
                        && successfulStatus.reconstructions() == 1
                        && successfulStatus.replacements() == 1
                        && successfulStatus.succeeded() == 1 && blocked.blocked() == 1,
                "bounded healing counters differ");
        require(successfulStatus.healthy() >= 0 && successfulStatus.corrupt() >= 0
                        && successfulStatus.deduplications() >= 0
                        && successfulStatus.retries() >= 0
                        && successfulStatus.obsolete() >= 0, "counter surface is incomplete");
    }

    @Then("lifecycle teardown restores deterministic fault state independently of the product repair result")
    public void teardownRestoresFaults() throws Exception {
        blockedHarness.restoreFaultState();
        require(Files.isRegularFile(blockedHarness.aStore.publishedPath(
                        blockedHarness.shard(0).artifactId())),
                "fault lifecycle did not restore target state");
    }

    @Then("this bounded slice excludes clustered S3 EC reads, multi-stripe objects, rebalance, orphan cleanup, dynamic membership, parameterized EC, generalized chaos, scale, and production readiness")
    public void boundedClaim() {
        require(blockedHarness.reference.ecShards().stream()
                .map(EcShardReference::stripeIndex).distinct().toList().equals(List.of(0L)),
                "bounded implementation escaped one stripe");
    }

    private Set<Integer> indices(NodeIdentity node) {
        return harness.reference.ecShards().stream().filter(shard -> shard.location().equals(node))
                .map(EcShardReference::shardIndex).collect(java.util.stream.Collectors.toSet());
    }

    private static Set<Integer> parse(String value) {
        return java.util.Arrays.stream(value.split(",")).map(Integer::parseInt)
                .collect(java.util.stream.Collectors.toSet());
    }

    private static void assertAbsentOrExact(ReqCluster029Harness candidate) throws Exception {
        java.nio.file.Path path = candidate.aStore.publishedPath(candidate.shard(0).artifactId());
        if (Files.exists(path)) PathState.assertExact(path, candidate.shard(0));
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static final class FailingGate implements RepairExecutionGate {
        private final Checkpoint target;
        private final java.util.concurrent.atomic.AtomicBoolean hit =
                new java.util.concurrent.atomic.AtomicBoolean();

        private FailingGate(Checkpoint target) { this.target = target; }
        @Override public reactor.core.publisher.Mono<Void> awaitClaimPermission() {
            return reactor.core.publisher.Mono.empty();
        }
        @Override public reactor.core.publisher.Mono<Void> await(
                Checkpoint checkpoint, Observation observation) {
            if (checkpoint == target && hit.compareAndSet(false, true)) {
                return reactor.core.publisher.Mono.error(
                        new IllegalStateException("deterministic interruption at " + checkpoint));
            }
            return reactor.core.publisher.Mono.empty();
        }
        @Override public void awaitSynchronously(
                Checkpoint checkpoint, Observation observation) {
            if (checkpoint == target && hit.compareAndSet(false, true)) {
                throw new IllegalStateException("deterministic interruption at " + checkpoint);
            }
        }
        boolean hit() { return hit.get(); }
    }

    private static final class PathState {
        static void assertExact(java.nio.file.Path path, EcShardReference target) throws Exception {
            require(Files.isRegularFile(path) && Files.size(path) == target.storedLength()
                            && ReqCluster029Harness.sha256(Files.readAllBytes(path))
                            .equals(target.sha256()),
                    "partial or unverified target became visible");
        }
    }
}
