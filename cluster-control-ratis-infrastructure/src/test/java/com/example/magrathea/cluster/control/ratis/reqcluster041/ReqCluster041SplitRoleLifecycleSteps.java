package com.example.magrathea.cluster.control.ratis.reqcluster041;

import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.util.Map;

/** Explicit scenario glue for the six bounded REQ-CLUSTER-041 lifecycle examples. */
public final class ReqCluster041SplitRoleLifecycleSteps {
    private final ReqCluster041Harness harness = new ReqCluster041Harness();

    @Before
    public void reset() throws Exception {
        harness.reset();
    }

    @After
    public void close() {
        harness.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        harness.assertValidationMode(mode, requirement);
    }

    @Given("clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from {string}")
    public void fixedNodes(String configuration) throws Exception {
        require(configuration.equals("Fixed node configuration"), "unexpected fixed-node table");
        harness.assertFixedConfiguration();
    }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-{int} {string}")
    public void exactFixture(String path, int length, int bits, String sha) throws Exception {
        require(bits == 256, "unexpected fixture digest algorithm");
        harness.assertFixture(path, length, sha);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} forbid degraded writes and fallback targets")
    public void fixedPolicy(String topology, String policy, int n, int w) {
        harness.assertPolicy(topology, policy, n, w);
    }

    @Given("every role transition, readiness wait, replica RPC, publication-barrier wait, committed-state query, and teardown has a finite {int}-second deadline, each replica payload frame is no larger than {int} bytes, and no operation retries more than once")
    public void finiteBounds(int seconds, int frameBytes) {
        harness.assertFiniteBounds(seconds, frameBytes);
    }

    @Given("each stable UUID owns independently closeable control-voter and replica-data-server role handles that preserve its configured address, UUID-bound certificate, and role-specific roots across restart")
    public void independentRoleHandles() {
        harness.assertIndependentRoleHandles();
    }

    @Given("the deterministic publication barrier observes terminal transfer outcomes and accepted durable acknowledgements after exact copies but before a reference command is constructed or submitted to Ratis")
    public void publicationBarrierContract() {
        harness.assertBarrierContract();
    }

    @Given("payload-free lifecycle, active-role, transfer, acknowledgement, preparation, proposal, uncertain-submission, commit, query, non-authoritative-artifact, and leaked-resource counters begin at zero")
    public void zeroCounters() {
        harness.assertCountersStartAtZero();
    }

    @Given("operation {string} writes bucket {string}, key {string}, and artifact {string}")
    public void normalOperation(String operation, String bucket, String key, String artifact)
            throws Exception {
        require(operation.equals("put-split-role-normal-041-0001")
                        && bucket.equals("ep10-lifecycle-resilience")
                        && key.equals("whole-object/normal-041.bin")
                        && artifact.equals("whole-split-role-041-0001"),
                "normal operation declaration differs");
        harness.configure(operation, artifact, bucket, key);
    }

    @Given("operation {string} uses artifact {string} for bucket {string} and key {string}")
    public void lifecycleOperation(String operation, String artifact, String bucket, String key)
            throws Exception {
        Map<String, String> expectedArtifacts = Map.of(
                "put-split-role-b-data-down-041-0001", "whole-split-role-041-0002",
                "put-split-role-bc-data-down-041-0001", "whole-split-role-041-0003",
                "put-split-role-control-loss-041-0001", "whole-split-role-041-0004",
                "put-split-role-retry-041-0001", "whole-split-role-041-0005");
        Map<String, String> expectedKeys = Map.of(
                "put-split-role-b-data-down-041-0001", "whole-object/b-data-down-041.bin",
                "put-split-role-bc-data-down-041-0001", "whole-object/bc-data-down-041.bin",
                "put-split-role-control-loss-041-0001", "whole-object/control-loss-041.bin",
                "put-split-role-retry-041-0001", "whole-object/retry-041.bin");
        require(expectedArtifacts.get(operation).equals(artifact)
                        && expectedKeys.get(operation).equals(key)
                        && bucket.equals("ep10-lifecycle-resilience"),
                "lifecycle operation declaration differs");
        harness.configure(operation, artifact, bucket, key);
    }

    @When("coordinator A writes the fixture locally and streams it once to B and C through their authenticated replica-data servers")
    public void normalTransfer() {
        harness.prepare();
    }

    @Then("exactly three distinct current-epoch durable acknowledgements are accepted: one local acknowledgement from A and one remote RPC acknowledgement from each of B and C")
    public void threeAcknowledgements() {
        harness.assertAccepted(ReqCluster041Harness.A, ReqCluster041Harness.B,
                ReqCluster041Harness.C);
    }

    @Then("the exact final artifacts at {string}, {string}, and {string} each have length {int} and the fixture SHA-{int}")
    public void threeExactPaths(String aPath, String bPath, String cPath, int length, int bits)
            throws Exception {
        require(aPath.equals("target/ep10/three-node/node-a/objects/whole-split-role-041-0001.artifact")
                        && bPath.equals("target/ep10/three-node/node-b/objects/whole-split-role-041-0001.artifact")
                        && cPath.equals("target/ep10/three-node/node-c/objects/whole-split-role-041-0001.artifact")
                        && length == 134 && bits == 256,
                "normal final artifact paths differ");
        harness.assertExactArtifacts(ReqCluster041Harness.A, ReqCluster041Harness.B,
                ReqCluster041Harness.C);
    }

    @When("the publication barrier releases with all three control voters and all three replica-data servers active")
    public void normalBarrierRelease() {
        harness.assertMembership(3, 3);
        harness.publish();
        harness.readBack();
    }

    @Then("Ratis proposal, submission, commit, and current-reference readback each report exactly one publication of generation {int} naming A, B, and C")
    public void normalPublication(int generation) {
        require(generation == 1, "normal generation differs");
        harness.assertPublished(ReqCluster041Harness.A, ReqCluster041Harness.B,
                ReqCluster041Harness.C);
    }

    @Then("counters report {int} attempted and {int} successful remote transfers, {int} accepted and {int} rejected durable acknowledgements, {int} Ratis submission, {int} uncertain submissions, {int} committed publication, and {int} committed-state query")
    public void normalCounters(int attempts, int successes, int accepted, int rejected,
                               int submissions, int uncertain, int commits, int queries) {
        require(attempts == 2 && successes == 2 && accepted == 3 && rejected == 0
                        && submissions == 1 && uncertain == 0 && commits == 1 && queries == 1,
                "normal counter declaration differs");
        harness.assertNormalCounters();
    }

    @Then("no duplicate generation, duplicate acknowledgement, unpublished temporary artifact, success-before-commit signal, or operation-owned resource remains")
    public void normalCleanup() throws Exception {
        harness.assertFiniteCleanup();
    }

    @Given("only B's replica-data-server handle is closed and becomes unavailable within {int} seconds while B's control voter remains active")
    public void closeBData(int seconds) {
        require(seconds == 5, "B-data stop deadline differs");
        harness.closeData(ReqCluster041Harness.B);
        harness.assertMembership(3, 2);
    }

    @When("coordinator A writes locally and makes one bounded remote transfer attempt to B and C")
    public void transferWithBDataDown() {
        harness.prepare();
    }

    @Then("A and C alone return exactly two distinct exact durable acknowledgements and B returns no RPC acknowledgement")
    public void exactAAndCAcknowledgements() {
        harness.assertAccepted(ReqCluster041Harness.A, ReqCluster041Harness.C);
    }

    @Then("B has neither {string} nor {string}")
    public void bHasNoOperationArtifact(String temporary, String published) throws Exception {
        harness.assertNoArtifact(ReqCluster041Harness.B, temporary, published);
    }

    @Then("A and C each retain one exact {int}-byte final artifact with the fixture SHA-{int}")
    public void aAndCExact(int length, int bits) throws Exception {
        require(length == 134 && bits == 256, "A/C exact artifact declaration differs");
        harness.assertExactArtifacts(ReqCluster041Harness.A, ReqCluster041Harness.C);
    }

    @When("the publication barrier releases")
    public void releaseAtExactW2() {
        harness.publish();
        harness.readBack();
    }

    @Then("exactly one generation {int} reference naming only A and C is proposed, committed, and read back without a degraded target substitution")
    public void publishAAndC(int generation) {
        require(generation == 1, "A/C generation differs");
        harness.assertPublished(ReqCluster041Harness.A, ReqCluster041Harness.C);
    }

    @Then("Ratis membership remains exactly the unchanged A\\/B\\/C UUID set with {int} active voters, topology epoch {string}, and policy epoch {string}")
    public void unchangedMembership(int voters, String topology, String policy) {
        harness.assertPolicy(topology, policy, 3, 2);
        harness.assertMembership(voters, 2);
    }

    @Then("counters report {int} remote transfer attempts, {int} success, {int} failure, {int} accepted durable acknowledgements, {int} completed B-data stop, {int} committed publication, {int} uncertain submissions, {int} active control voters, and {int} active replica-data servers")
    public void bDataDownCounters(int attempts, int success, int failure, int accepted,
                                  int stops, int commits, int uncertain, int controls, int data) {
        require(attempts == 2 && success == 1 && failure == 1 && accepted == 2 && stops == 1
                        && commits == 1 && uncertain == 0 && controls == 3 && data == 2,
                "B-data-down counter declaration differs");
        harness.assertBDataDownCounters();
    }

    @Given("only the B and C replica-data-server handles are closed within {int} seconds while all three A\\/B\\/C control voters remain active members")
    public void closeBAndCData(int seconds) {
        require(seconds == 5, "B/C-data stop deadline differs");
        harness.closeData(ReqCluster041Harness.B, ReqCluster041Harness.C);
        harness.assertMembership(3, 1);
    }

    @When("coordinator A writes its exact local artifact and one permitted remote attempt to each of B and C terminates without durable acknowledgement")
    public void transferWithBAndCDataDown() {
        harness.prepare();
    }

    @Then("only A contributes one accepted current-epoch durable acknowledgement")
    public void onlyAAcknowledges() {
        harness.assertAccepted(ReqCluster041Harness.A);
    }

    @Then("publication preparation refuses explicitly below W={int} before constructing, proposing, or submitting a Ratis reference command")
    public void refuseBelowW(int w) {
        require(w == 2, "write quorum differs");
        harness.publish();
        harness.assertBelowWFailure();
    }

    @Then("no generation, object reference, success signal, reduced-durability mode, fallback target, or retry is created")
    public void noAuthorityBelowW() {
        harness.assertBelowWFailure();
    }

    @Then("B and C contain no final or temporary artifact for the operation while every operation-owned stream, timer, sink, temporary file handle, and RPC handle closes within {int} seconds")
    public void noRemoteArtifactsBelowW(int seconds) throws Exception {
        require(seconds == 5, "below-W cleanup deadline differs");
        harness.assertNoOperationArtifacts(ReqCluster041Harness.B, ReqCluster041Harness.C);
        harness.assertFiniteCleanup();
    }

    @Then("counters report {int} failed remote transfer attempts, {int} accepted durable acknowledgement, {int} below-W2 preparation refusal, {int} reference commands, {int} Ratis proposals, {int} submissions, {int} uncertain submissions, and {int} committed publications")
    public void belowWCounters(int failed, int accepted, int refusals, int commands,
                               int proposals, int submissions, int uncertain, int commits) {
        require(failed == 2 && accepted == 1 && refusals == 1 && commands == 0
                        && proposals == 0 && submissions == 0 && uncertain == 0 && commits == 0,
                "below-W counter declaration differs");
        harness.assertBelowWCounters();
    }

    @Then("finite teardown inspection reports {int} unpublished temporary artifacts, {int} active operation handles, and {int} leaked resources")
    public void finiteTeardown(int temporary, int handles, int leaked) throws Exception {
        require(temporary == 0 && handles == 0 && leaked == 0, "finite teardown declaration differs");
        harness.assertFiniteCleanup();
    }

    @When("A, B, and C finish exact durable copies and the publication barrier observes exactly three accepted acknowledgements")
    public void prepareControlLoss() {
        harness.armControlLossBarrier();
        harness.prepare();
        harness.assertAccepted(ReqCluster041Harness.A, ReqCluster041Harness.B,
                ReqCluster041Harness.C);
    }

    @Then("all three final artifact paths have length {int} and the fixture SHA-{int} while no reference command has been constructed or submitted")
    public void copiedBeforeControlLoss(int length, int bits) throws Exception {
        require(length == 134 && bits == 256, "control-loss copied artifact declaration differs");
        harness.assertExactArtifacts(ReqCluster041Harness.A, ReqCluster041Harness.B,
                ReqCluster041Harness.C);
        harness.assertNoReferenceCommandBeforeControlLoss();
    }

    @When("the barrier closes only the B and C control-voter handles and waits at most {int} seconds for A to report loss of leader readiness while their replica-data servers remain alive at {string} and {string}")
    public void closeControlsAtBarrier(int seconds, String bAddress, String cAddress) {
        require(seconds == 5 && bAddress.equals("127.0.0.1:19902")
                        && cAddress.equals("127.0.0.1:19903"),
                "control-loss barrier declaration differs");
        harness.publishThroughControlLossBarrier();
    }

    @Then("A is the only active Ratis voter, no voter is leader-ready, and control quorum is lost before reference proposal or commit")
    public void oneControlVoter() {
        harness.assertControlQuorumLostBeforeProposal();
    }

    @When("the barrier releases and coordinator A evaluates publication")
    public void evaluateAfterControlLoss() {
        harness.releaseControlLossBarrierAndAwaitPublication();
        harness.assertControlLossFailure();
    }

    @Then("it reports failure without a Ratis proposal, uncertain submission, committed reference, generation, or success signal")
    public void failBeforeControlProposal() {
        harness.assertControlLossFailure();
    }

    @Then("the three copied artifacts are retained as complete but non-authoritative bytes and cannot be resolved through the object-reference query")
    public void retainNonAuthoritativeCopies() throws Exception {
        harness.assertNonAuthoritativeCopies();
    }

    @When("only B and C control voters restart from {string} and {string} and restored quorum performs one committed-state query")
    public void restartControlsAndQuery(String bRoot, String cRoot) {
        require(bRoot.equals("target/ep10/three-node/node-b/ratis")
                        && cRoot.equals("target/ep10/three-node/node-c/ratis"),
                "control restart roots differ");
        harness.restartControlsAndQueryAbsence();
    }

    @Then("the query proves that the operation and generation are absent without fabricating a commit or another durable acknowledgement")
    public void committedAbsence() {
        harness.assertControlLossFailure();
    }

    @Then("the fixed membership, stable UUIDs, role addresses, topology epoch, policy epoch, and still-running B and C data-server instances are unchanged")
    public void stableRolesAfterControlRestart() throws Exception {
        harness.assertStableRolesAfterControlRestart();
    }

    @Then("counters report {int} accepted acknowledgements, {int} reference commands, {int} Ratis proposals, {int} submissions, {int} uncertain submissions, {int} committed publications, {int} committed-state query, {int} retained non-authoritative artifacts, and exactly {int} completed control-role transitions")
    public void controlLossCounters(int accepted, int commands, int proposals, int submissions,
                                    int uncertain, int commits, int queries, int artifacts,
                                    int transitions) {
        require(accepted == 3 && commands == 0 && proposals == 0 && submissions == 0
                        && uncertain == 0 && commits == 0 && queries == 1 && artifacts == 3
                        && transitions == 4,
                "control-loss counter declaration differs");
        harness.assertControlLossCounters();
    }

    @Given("the B and C replica-data-server handles are closed while every A\\/B\\/C control voter stays active")
    public void closeDataForRetry() {
        harness.closeData(ReqCluster041Harness.B, ReqCluster041Harness.C);
        harness.assertMembership(3, 1);
    }

    @When("attempt {int} writes A's exact local artifact and its single remote calls to B and C fail")
    public void firstRetryAttempt(int attempt) throws Exception {
        require(attempt == 1, "first attempt number differs");
        harness.prepare();
        harness.captureStableRetryState();
    }

    @Then("publication refuses below W={int} with one accepted A acknowledgement and zero Ratis submissions")
    public void firstRetryRefusal(int w) {
        require(w == 2, "retry write quorum differs");
        harness.assertAccepted(ReqCluster041Harness.A);
        harness.publish();
        harness.assertBelowWFailure();
    }

    @When("only B's stopped replica-data-server role restarts at {string} from its original object and temporary roots with the same UUID-bound certificate")
    public void restartBData(String address) throws Exception {
        require(address.equals("127.0.0.1:19902"), "B-data restart address differs");
        harness.restartData(ReqCluster041Harness.B);
    }

    @Then("B's continuously running control voter, all stable UUID files, fixed membership, topology epoch {string}, and policy epoch {string} are byte-for-byte unchanged")
    public void stableRetryIdentity(String topology, String policy) throws Exception {
        harness.assertPolicy(topology, policy, 3, 2);
        harness.assertStableRetryState();
    }

    @When("the same operation and artifact execute attempt {int} as the only permitted retry while C's data server remains unavailable")
    public void exactRetry(int attempt) {
        require(attempt == 2, "retry attempt number differs");
        harness.prepareRetryAttempt();
        harness.publish();
        harness.readBack();
    }

    @Then("A's existing exact artifact and acknowledgement are replayed without rewrite, B writes exactly one final artifact and contributes exactly one new acknowledgement, and C contributes no artifact or acknowledgement")
    public void retryArtifactsAndAcknowledgements() throws Exception {
        harness.assertStableRetryState();
        harness.assertRetryDeduplication();
    }

    @Then("the accepted acknowledgement set is exactly A and B with no duplicate accepted acknowledgement or duplicate final artifact")
    public void retryAcknowledgementSet() throws Exception {
        harness.assertRetryDeduplication();
    }

    @Then("compare-and-publish commits and reads back exactly one generation {int}, while proposal, submission, and committed-publication counters never exceed one")
    public void retryPublishesOnce(int generation) {
        require(generation == 1, "retry generation differs");
        harness.assertPublished(ReqCluster041Harness.A, ReqCluster041Harness.B);
    }

    @Then("counters report {int} bounded remote transfer attempts, {int} success, {int} failures, {int} accepted durable acknowledgements, {int} duplicate acknowledgements accepted, {int} below-W2 refusal, {int} completed data-role transitions, {int} Ratis submission, {int} uncertain submissions, and {int} committed publication")
    public void retryCounters(int attempts, int successes, int failures, int accepted,
                              int duplicates, int refusals, int transitions, int submissions,
                              int uncertain, int commits) {
        require(attempts == 4 && successes == 1 && failures == 3 && accepted == 2
                        && duplicates == 0 && refusals == 1 && transitions == 3
                        && submissions == 1 && uncertain == 0 && commits == 1,
                "retry counter declaration differs");
        harness.assertRetryCounters();
    }

    @Then("restarting or closing a process-local role handle alone creates no acknowledgement, generation, membership change, epoch change, retry authority, or publication authority")
    public void roleTransitionCreatesNoAuthority() throws Exception {
        harness.assertStableRetryState();
        harness.assertRetryCounters();
    }

    @Given("the ordinary fixed A\\/B\\/C EP-{int} N={int}\\/W={int} path and ADR 0030 REQ-CLUSTER-{word} validation modes remain selected without a lifecycle action")
    public void compatibilityModes(int ep, int n, int w, String requirement) {
        require(ep == 10 && n == 3 && w == 2 && requirement.equals("040"),
                "compatibility boundary declaration differs");
    }

    @When("REQ-CLUSTER-{word} independent role controls and publication observations are available but unused")
    public void exerciseCompatibility(String requirement) throws Exception {
        require(requirement.equals("041"), "compatibility requirement differs");
        harness.verifyCompatibilityBoundary();
    }

    @Then("normal whole-object writes still require exact durable acknowledgements before one Ratis-committed reference and still read back only the committed generation")
    public void normalCompatibility() {
        harness.assertCompatibilityVerified();
    }

    @Then("REQ-CLUSTER-{word} retains its closed schema-{int} replica-frame action, canonical compatibility, deterministic evidence, {int}-byte maximum frame, UUID-bound mTLS, filesystem, cancellation, and finite-resource behavior")
    public void req040Compatibility(String requirement, int schema, int frameBytes) {
        require(requirement.equals("040") && schema == 1 && frameBytes == 65_536,
                "REQ-CLUSTER-040 compatibility declaration differs");
        harness.assertCompatibilityVerified();
    }

    @Then("the {int} payload bytes and every payload excerpt remain on the direct replica-data path and are absent from lifecycle evidence, counters, Ratis commands, logs, results, events, and snapshots")
    public void payloadFreeControlPlane(int length) throws Exception {
        require(length == 134, "payload length differs");
        harness.assertPayloadFreeRatis();
    }

    @Then("role controls remain internal validation mechanisms and expose no S3, Admin, public gRPC, storage-engine object, membership, or generic network-fault API")
    public void internalRoleBoundary() {
        harness.assertInternalRoleBoundary();
    }

    @Then("REQ-CLUSTER-{word} remains {string} for asymmetric packet direction, packet delay or reorder, stale leaders, split brain, duplicate live identity, repeated coordinator changes, two-node-loss availability, dynamic membership, broader scale, and production readiness")
    public void broadPartitionStatus(String requirement, String status) {
        harness.assertNoBroadClaims(status, Integer.parseInt(requirement), 10);
    }

    @Then("this bounded fixed-role slice does not upgrade broad REQ-CLUSTER-{word}, complete EP-{int}, or claim generalized partition tolerance")
    public void noBroadUpgrade(String requirement, int ep) {
        harness.assertNoBroadClaims("not implemented", Integer.parseInt(requirement), ep);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
