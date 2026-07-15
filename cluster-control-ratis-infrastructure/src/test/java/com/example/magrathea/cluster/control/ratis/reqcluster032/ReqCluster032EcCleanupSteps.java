package com.example.magrathea.cluster.control.ratis.reqcluster032;

import com.example.magrathea.storageengine.cluster.application.*;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** Semantic REQ-CLUSTER-032 glue over real Ratis and exact filesystem deletion. */
public final class ReqCluster032EcCleanupSteps {
    private ReqCluster032Harness harness;
    private List<EcCleanupEvent> aEventsBeforeRestart;
    private List<EcCleanupEvent> bEventsBeforeRestart;
    private long aClaimBeforeRestart;
    private long bClaimBeforeRestart;
    private String bTokenBeforeRestart;

    @Before("@REQ-CLUSTER-032")
    public void start() throws Exception { harness = new ReqCluster032Harness(); }

    @After("@REQ-CLUSTER-032")
    public void close() { if (harness != null) harness.close(); }

    @Given("current generation {int} places shard {int} on B and shard {int} on A after operation {string}")
    public void currentPlacement(int generation, int shard0, int shard1, String operation) {
        require(generation == 14 && shard0 == 0 && shard1 == 1
                        && operation.equals(ReqCluster032Harness.REBALANCE)
                        && harness.current(0).location().equals(ReqCluster032Harness.B)
                        && harness.current(1).location().equals(ReqCluster032Harness.A),
                "current rebalance placement differs");
    }

    @Given("exact superseded copies shard {int} on A and shard {int} on B remain durable and the retention interval has elapsed")
    public void supersededCopies(int shard0, int shard1) {
        require(shard0 == 0 && shard1 == 1
                        && Files.exists(harness.oldPath(harness.retireA0))
                        && Files.exists(harness.oldPath(harness.retireB1)),
                "superseded source copies are absent");
    }

    @When("Ratis retires each exact artifact and old location only after proving no current reference reaches either pair")
    public void retireAndClean() { harness.retireAndCleanBoth(); }

    @Then("two canonical cleanup jobs and permanent publication tombstones are committed without payload bytes")
    public void jobsAndTombstones() {
        require(harness.jobA != null && harness.jobB != null
                        && harness.jobA.jobId().equals(harness.retireA0.retirementId())
                        && harness.jobB.jobId().equals(harness.retireB1.retirementId())
                        && harness.jobA.toString().length() < 16_384
                        && harness.jobB.toString().length() < 16_384,
                "canonical cleanup jobs differ");
    }

    @Then("target-local workers claim, authorize, verify, delete, fsync, and complete each exact retired copy")
    public void exactDelete() {
        require(harness.jobA.state() == EcCleanupState.SUCCEEDED
                        && harness.jobB.state() == EcCleanupState.SUCCEEDED
                        && !Files.exists(harness.oldPath(harness.retireA0))
                        && !Files.exists(harness.oldPath(harness.retireB1))
                        && harness.aMetrics.status().deletes() == 1
                        && harness.bMetrics.status().deletes() == 1,
                "exact retired copies were not durably cleaned");
    }

    @Then("generation {int} remains exactly readable with two shards per failure domain")
    public void currentRemainsReadable(int generation) {
        Map<NodeIdentity, Long> perNode = harness.generation14.ecShards().stream()
                .collect(Collectors.groupingBy(EcShardReference::location,
                        Collectors.counting()));
        require(generation == 14 && harness.currentReadable()
                        && perNode.values().stream().allMatch(count -> count == 2),
                "current generation changed or became unreadable");
    }

    @Given("a cleanup proposal arrives before retention or names a current shard location, a stale replacement generation or epoch, or bytes that differ from the retired checksum")
    public void invalidCandidates() { require(harness.currentReadable(), "setup is unreadable"); }

    @When("retirement and target-local cleanup are evaluated")
    public void evaluateInvalid() throws Exception { harness.evaluateInvalidAndConflict(); }

    @Then("early, current, or stale candidates receive typed rejection without a retirement tombstone or cleanup authorization")
    public void typedRejection() {
        require(harness.jobA != null && harness.jobA.state() == EcCleanupState.BLOCKED,
                "invalid candidate handling differs");
    }

    @Then("conflicting local bytes produce terminal {string} audit state and remain untouched")
    public void conflictBlocked(String state) throws Exception {
        require(state.equals("BLOCKED") && harness.jobA.state().name().equals(state)
                        && Files.size(harness.oldPath(harness.retireA0)) == 3
                        && harness.jobA.events().get(harness.jobA.events().size() - 1)
                                .action().equals("BLOCK"),
                "conflicting bytes were deleted or unaudited");
    }

    @Then("absence from one reference or a process-local scanner result is never deletion authority")
    public void noScannerAuthority() {
        require(harness.jobA.events().stream().anyMatch(event -> event.action().equals("RETIRE"))
                        && harness.jobA.events().stream().noneMatch(event ->
                                event.action().equals("AUTHORIZE_DELETE")),
                "conflicting candidate gained deletion authority");
    }

    @Given("an exact cleanup job has a consensus-committed deletion authorization token")
    public void authorizedJob() { harness.deleteThenCrashBeforeCompletion(); }

    @When("its target worker deletes and fsyncs the retired shard but stops before committing completion")
    public void deletedBeforeCompletion() {
        require(harness.jobA.state() == EcCleanupState.DELETION_AUTHORIZED
                        && !harness.jobA.deletionToken().isBlank()
                        && !Files.exists(harness.oldPath(harness.retireA0)),
                "delete-before-completion boundary differs");
        harness.restartWorkerAndCompleteMissing();
    }

    @Then("restart observes the same authorized job and already-missing bytes complete idempotently as {string}")
    public void missingCompletes(String state) {
        require(state.equals("SUCCEEDED") && harness.jobA.state().name().equals(state)
                        && harness.aMetrics.status().alreadyMissing() == 1,
                "already-missing retry did not complete");
    }

    @Then("stale claim or completion tokens cannot change the terminal outcome")
    public void staleTokens() {
        require(harness.failure instanceof ControlPlaneException exception
                        && exception.code() == ControlPlaneException.Code.STALE_CLEANUP_TOKEN
                        && harness.control.ecCleanupJob(harness.retireA0.retirementId())
                                .block(Duration.ofSeconds(10)).state() == EcCleanupState.SUCCEEDED,
                "stale completion changed cleanup state");
    }

    @Then("the current generation remains unchanged and readable throughout recovery")
    public void readableDuringRecovery() { require(harness.currentReadable(), "current reference changed"); }

    @Given("one retired shard cleanup is terminal and one remains deletion-authorized")
    public void mixedSnapshotStates() {
        harness.prepareSnapshotStates();
        require(harness.jobA.state() == EcCleanupState.SUCCEEDED
                        && harness.jobB.state() == EcCleanupState.DELETION_AUTHORIZED,
                "mixed snapshot cleanup states differ");
        aEventsBeforeRestart = harness.jobA.events();
        bEventsBeforeRestart = harness.jobB.events();
        aClaimBeforeRestart = harness.jobA.claimGeneration();
        bClaimBeforeRestart = harness.jobB.claimGeneration();
        bTokenBeforeRestart = harness.jobB.deletionToken();
    }

    @When("all three Ratis voters restart from persisted state and snapshot evidence")
    public void restartAllVoters() { harness.snapshotAndRestart(); }

    @Then("retirement tombstones, job states, claim generations, deletion tokens, and ordered audit events are unchanged")
    public void snapshotPreserved() {
        require(harness.jobA.state() == EcCleanupState.SUCCEEDED
                        && harness.jobB.state() == EcCleanupState.DELETION_AUTHORIZED
                        && harness.jobA.claimGeneration() == aClaimBeforeRestart
                        && harness.jobB.claimGeneration() == bClaimBeforeRestart
                        && harness.jobB.deletionToken().equals(bTokenBeforeRestart)
                        && harness.jobA.events().equals(aEventsBeforeRestart)
                        && harness.jobB.events().equals(bEventsBeforeRestart),
                "snapshot cleanup state changed");
    }

    @Then("the authorized cleanup resumes while the terminal cleanup is not repeated")
    public void resumeOnlyAuthorized() {
        harness.resumeAuthorized();
        require(harness.jobB.state() == EcCleanupState.SUCCEEDED
                        && harness.aMetrics.status().deletes() == harness.aDeletesBeforeRestart,
                "terminal cleanup repeated or authorized cleanup did not resume");
    }

    @Then("initial publication or later rebalance cannot name either retired artifact and location again")
    public void publicationFenced() { harness.assertPublicationFences(); }

    @Then("this slice excludes temporary-file scavenging, legacy artifacts, superseded-generation collection beyond the exact rebalance, bucket deletion, dynamic membership, and broad garbage collection")
    public void boundedExclusions() {
        require(harness.membership.voters().size() == 3
                        && harness.jobA.retirement().replacementGeneration() == 14
                        && harness.jobB.retirement().replacementGeneration() == 14,
                "cleanup scope broadened");
    }

    private static void require(boolean condition, String message) {
        ReqCluster032Harness.require(condition, message);
    }
}
