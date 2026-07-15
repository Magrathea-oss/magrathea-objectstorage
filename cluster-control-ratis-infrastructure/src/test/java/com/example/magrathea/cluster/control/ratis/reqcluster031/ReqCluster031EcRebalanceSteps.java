package com.example.magrathea.cluster.control.ratis.reqcluster031;

import com.example.magrathea.storageengine.cluster.application.*;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Semantic REQ-CLUSTER-031 acceptance glue over real consensus and shard paths. */
public final class ReqCluster031EcRebalanceSteps {
    private ReqCluster031Harness harness;

    @Before("@REQ-CLUSTER-031")
    public void start() throws Exception { harness = new ReqCluster031Harness(); }

    @After("@REQ-CLUSTER-031")
    public void close() { if (harness != null) harness.close(); }

    @Given("current generation {int} contains one schema-{int} EC_4_2 stripe with A={string}, B={string}, and C={string}")
    public void currentGeneration(int generation, int schema, String a, String b, String c) {
        require(generation == 13 && schema == 3, "unexpected generation or schema");
        require(harness.generation13.generation() == 13
                        && indices(harness.originalShards, ReqCluster031Harness.A).equals(parse(a))
                        && indices(harness.originalShards, ReqCluster031Harness.B).equals(parse(b))
                        && indices(harness.originalShards, ReqCluster031Harness.C).equals(parse(c)),
                "original fixed placement differs");
    }

    @Given("rebalance operation {string} targets A={string}, B={string}, and C={string} while retaining two shards in each failure domain")
    public void rebalanceTargets(String operation, String a, String b, String c) {
        require(operation.equals(ReqCluster031Harness.OPERATION),
                "unexpected rebalance operation");
        require(indices(harness.targetShards, ReqCluster031Harness.A).equals(parse(a))
                        && indices(harness.targetShards, ReqCluster031Harness.B).equals(parse(b))
                        && indices(harness.targetShards, ReqCluster031Harness.C).equals(parse(c)),
                "target placement differs");
        require(harness.targetShards.stream().collect(Collectors.groupingBy(
                        EcShardReference::location, Collectors.counting()))
                        .values().stream().allMatch(count -> count == 2),
                "target placement reduces failure-domain diversity");
    }

    @When("coordinator A verifies all six current shard identities and stages only moved shards {int} and {int} through bounded filesystem or grpc-java\\/mTLS transfer")
    public void executeRebalance(int first, int second) {
        require(first == 0 && second == 1, "unexpected bounded moved-shard set");
        harness.executeSuccess();
    }

    @Then("four unchanged obligations and two newly durable targets produce six exact operation-bound acknowledgements")
    public void sixExactAcknowledgements() throws Exception {
        List<ReplicaAcknowledgement> acknowledgements =
                harness.prepared.proposal().acknowledgements();
        require(acknowledgements.size() == 6
                        && acknowledgements.stream().allMatch(ack -> ack.durable()
                                && ack.operationId().equals(ReqCluster031Harness.OPERATION)
                                && harness.targetShards.stream().anyMatch(target ->
                                        target.artifactId().equals(ack.artifactId())
                                                && target.location().equals(ack.node())
                                                && target.storedLength() == ack.length()
                                                && target.sha256().equals(ack.sha256())))
                        && harness.metrics.status().unchangedObligations() == 4
                        && harness.metrics.status().movedCopies() == 2,
                "six exact rebalance acknowledgements were not produced");
        require(Files.exists(harness.path(ReqCluster031Harness.B,
                                harness.target(0).artifactId()))
                        && Files.exists(harness.path(ReqCluster031Harness.A,
                                harness.target(1).artifactId())),
                "moved target copies are not durable");
    }

    @Then("Ratis atomically commits generation {int} only after the current reference, membership, topology epoch, policy epoch, target layout, lengths, and SHA-256 values are revalidated")
    public void ratisCommits(int generation) {
        require(generation == 14 && harness.outcome.generation() == generation
                        && harness.outcome.operationId().equals(ReqCluster031Harness.OPERATION)
                        && harness.outcome.ecShards().equals(harness.targetShards)
                        && harness.metrics.status().publications() == 1,
                "atomic Ratis placement transition differs");
    }

    @Then("generation {int} preserves the logical object length, SHA-256, ETag, and four-of-six one-node-loss reconstructability without payload in consensus")
    public void preservesObject(int generation) {
        require(generation == 14
                        && harness.outcome.length() == harness.logicalObject.length
                        && harness.outcome.sha256().equals(
                                ReqCluster031Harness.sha256(harness.logicalObject))
                        && Arrays.equals(harness.logicalObject, harness.readCurrent()),
                "rebalanced logical object differs");
        Map<NodeIdentity, Long> perNode = harness.outcome.ecShards().stream()
                .collect(Collectors.groupingBy(EcShardReference::location,
                        Collectors.counting()));
        require(perNode.size() == 3 && perNode.values().stream()
                        .allMatch(count -> count == 2),
                "one-node loss no longer leaves four survivors");
        require(harness.outcome.toString().length() < 8_192,
                "consensus placement evidence is unexpectedly payload-sized");
    }

    @Then("the generation-{int} reference remains authoritative until that single placement transition commits")
    public void oldReferenceUntilCommit(int generation) {
        require(generation == 13 && harness.currentBeforePublish.equals(harness.generation13),
                "target copies became authoritative before commit");
    }

    @Given("current generation {int} is readable and destination B rejects moved shard {int} before a durable acknowledgement because capacity is unavailable")
    public void capacityFailure(int generation, int shard) {
        require(generation == 13 && shard == 0
                        && Arrays.equals(harness.logicalObject, harness.readCurrent()),
                "capacity-failure precondition differs");
        harness.executeCapacityFailure();
    }

    @When("the bounded rebalance operation evaluates its six target obligations")
    public void evaluateFailedOperation() {
        require(harness.failure instanceof TransferException,
                "capacity failure did not terminate the transfer");
    }

    @Then("no generation-{int} placement reference is committed and generation {int} remains exactly readable from its original locations")
    public void originalReferenceRemains(int absent, int current) {
        ObjectReferenceGeneration reference = harness.control.objectReference(
                ReqCluster031Harness.BUCKET, ReqCluster031Harness.KEY)
                .block(Duration.ofSeconds(8));
        require(absent == 14 && current == 13 && reference != null
                        && reference.equals(harness.generation13)
                        && Arrays.equals(harness.logicalObject, harness.readCurrent()),
                "failed rebalance changed the authoritative reference");
    }

    @Then("no missing, short, corrupt, wrong-node, wrong-operation, stale-epoch, or non-durable evidence counts as a target acknowledgement")
    public void invalidEvidenceRejected() { harness.assertInvalidAcknowledgementsRejected(); }

    @Then("any moved shard staged before failure remains unpublished by consensus and unreachable pending separately fenced cleanup")
    public void stagedBytesRemainUnreachable() {
        ObjectReferenceGeneration current = harness.control.objectReference(
                ReqCluster031Harness.BUCKET, ReqCluster031Harness.KEY)
                .block(Duration.ofSeconds(8));
        require(current != null && current.ecShards().equals(harness.originalShards)
                        && current.ecShards().stream().noneMatch(shard ->
                                shard.shardIndex() == 0
                                        && shard.location().equals(ReqCluster031Harness.B)),
                "staged target became authoritative after failure");
    }

    @Then("the failed rebalance never deletes an original shard or reduces the current four-survivor threshold")
    public void originalsRemain() {
        require(harness.originalShards.stream().allMatch(shard -> Files.exists(
                        harness.path(shard.location(), shard.artifactId())))
                        && harness.originalShards.stream().collect(Collectors.groupingBy(
                                EcShardReference::location, Collectors.counting()))
                                .values().stream().allMatch(count -> count == 2),
                "failed rebalance removed an original obligation");
    }

    @Given("both moved shards for generation {int} are durably staged at their proposed targets")
    public void movedShardsStaged(int generation) {
        require(generation == 13, "unexpected stale-publication generation");
        harness.prepared = harness.coordinator.prepare(harness.request)
                .block(Duration.ofSeconds(30));
        require(harness.prepared != null
                        && Files.exists(harness.path(ReqCluster031Harness.B,
                                harness.target(0).artifactId()))
                        && Files.exists(harness.path(ReqCluster031Harness.A,
                                harness.target(1).artifactId())),
                "both moved target copies were not staged");
    }

    @When("the current object generation, topology epoch, policy epoch, membership, or exact target layout changes before publication")
    public void currentReferenceChanges() { harness.prepareThenSupersedeAfterExistingCopy(); }

    @Then("the stale rebalance proposal cannot rewrite the newer current reference or report success")
    public void staleProposalFails() {
        require(harness.failure instanceof ControlPlaneException
                        && harness.outcome.generation() == 14
                        && harness.outcome.operationId().equals("competing-generation-14")
                        && harness.outcome.ecShards().equals(harness.originalShards),
                "stale rebalance rewrote the competing reference");
    }

    @Then("copied bytes remain non-authoritative and payload-free failure evidence identifies a typed stale-generation, stale-topology, or stale-policy outcome")
    public void staleEvidence() {
        ControlPlaneException failure = (ControlPlaneException) harness.failure;
        require(Set.of(ControlPlaneException.Code.STALE_GENERATION,
                        ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH,
                        ControlPlaneException.Code.STALE_POLICY_EPOCH)
                        .contains(failure.code())
                        && Files.exists(harness.path(ReqCluster031Harness.B,
                                harness.target(0).artifactId()))
                        && harness.metrics.status().fenced() >= 1,
                "stale copied bytes or typed outcome differ");
    }

    @Then("neither retry nor scanner memory can convert stale copied bytes into an acknowledgement for a different operation")
    public void staleRetryCannotPublish() {
        try {
            harness.coordinator.rebalance(harness.request).block(Duration.ofSeconds(10));
            throw new AssertionError("stale retry unexpectedly succeeded");
        } catch (RuntimeException expected) {
            require(harness.control.objectReference(ReqCluster031Harness.BUCKET,
                            ReqCluster031Harness.KEY).block(Duration.ofSeconds(8))
                            .operationId().equals("competing-generation-14"),
                    "stale retry changed the current operation");
        }
    }

    @Given("Ratis committed generation {int} for operation {string} but its success response was withheld")
    public void committedResponseWithheld(int generation, String operation) {
        require(generation == 14 && operation.equals(ReqCluster031Harness.OPERATION),
                "unexpected replay precondition");
        harness.commitWithheldThenReplay();
    }

    @When("coordinator A restarts and replays that operation against observed generation {int}")
    public void coordinatorReplays(int generation) {
        require(generation == 13 && harness.outcome != null,
                "coordinator replay did not return an outcome");
    }

    @Then("it recognizes the exact committed operation and returns generation {int} without publishing generation {int}")
    public void exactReplay(int committed, int forbidden) {
        require(committed == 14 && forbidden == 15
                        && harness.outcome.generation() == committed
                        && harness.outcome.operationId().equals(ReqCluster031Harness.OPERATION)
                        && harness.control.objectReference(ReqCluster031Harness.BUCKET,
                                ReqCluster031Harness.KEY).block(Duration.ofSeconds(8))
                                .generation() == committed,
                "replay published another generation");
        harness.assertNonExactReplayRejected();
    }

    @Then("no shard is transferred, restaged, deleted, or acknowledged a second time")
    public void noRepeatedSideEffect() {
        require(harness.metrics.status().movedCopies() == 2
                        && harness.metrics.status().publications() == 1
                        && harness.originalShards.stream().allMatch(shard -> Files.exists(
                                harness.path(shard.location(), shard.artifactId()))),
                "replay repeated or deleted a shard side effect");
    }

    @Then("bounded payload-free counters expose validation, unchanged obligations, moved copies, publication, replay, failure, and fencing outcomes")
    public void boundedCounters() {
        EcRebalanceMetrics.Status status = harness.metrics.status();
        require(status.validations() == 1 && status.unchangedObligations() == 4
                        && status.movedCopies() == 2 && status.publications() == 1
                        && status.replays() == 1 && status.failures() == 1,
                "rebalance counters differ: " + status);
    }

    @Then("this slice performs no old-location deletion, automated scheduler scan, dynamic membership, multi-stripe rebalance, parameterized EC, or production-readiness claim")
    public void boundedExclusions() {
        require(harness.outcome.ecShards().stream()
                        .allMatch(shard -> shard.stripeIndex() == 0)
                        && harness.membership.voters().size() == 3
                        && harness.originalShards.stream().allMatch(shard -> Files.exists(
                                harness.path(shard.location(), shard.artifactId()))),
                "bounded rebalance exclusions differ");
    }

    private static Set<Integer> indices(
            List<EcShardReference> shards, NodeIdentity node) {
        return shards.stream().filter(shard -> shard.location().equals(node))
                .map(EcShardReference::shardIndex).collect(Collectors.toSet());
    }

    private static Set<Integer> parse(String value) {
        return Arrays.stream(value.split(",")).map(Integer::parseInt)
                .collect(Collectors.toSet());
    }

    private static void require(boolean condition, String message) {
        ReqCluster031Harness.require(condition, message);
    }
}
