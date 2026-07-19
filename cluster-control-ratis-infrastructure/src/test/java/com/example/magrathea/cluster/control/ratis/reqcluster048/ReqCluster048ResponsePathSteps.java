package com.example.magrathea.cluster.control.ratis.reqcluster048;

import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.ReqCluster048TestFacade;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Dedicated Story BDD glue for established-stream Ratis peer response-path loss. */
public final class ReqCluster048ResponsePathSteps {
    private final ReqCluster048TestFacade harness = new ReqCluster048TestFacade();

    @Before
    public void startScenario() throws Exception { harness.reset(); }

    @After
    public void stopScenario() { harness.close(); }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        harness.validationMode(mode, requirement);
    }

    @Given("clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from {string}")
    public void fixedNodes(String source) throws Exception { harness.fixedNodes(source); }

    @Given("exactly three real RaftServer voters remain running with these unchanged routes:")
    public void routes(DataTable table) { harness.routes(table); }

    @Given("only peer proxy targets {string}, {string}, and {string} are fault-controlled; direct server backends, client endpoints, admin endpoints, replica-data endpoints, and filesystem roots remain direct")
    public void peerTargets(String a, String b, String c) {
        harness.onlyPeerTargets(a, b, c);
    }

    @Given("the proxy-addressed peer group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, codec, retry policy, server and admin bindings, and exact target-to-backend mapping")
    public void proxyGroup() { harness.proxyGroup(); }

    @Given("each proxy handles only arbitrary opaque TCP stream chunks and byte counts without terminating TLS, presenting a certificate, decrypting traffic, or parsing or classifying TLS records, HTTP\\/2, gRPC, protobuf, Ratis, Raft, requests, responses, commands, terms, indexes, or payloads")
    public void opaqueContract() { harness.opaqueContract(); }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-256 {string}")
    public void fixture(String path, int length, String sha) throws Exception {
        harness.fixture(path, length, sha);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} require distinct exact durable acknowledgements and forbid degraded writes and fallback targets")
    public void policy(String topology, String policy, int n, int w) {
        harness.policy(topology, policy, n, w);
    }

    @Given("operation {string} is the only application command admitted during the fault attempt, with no unrelated command in flight")
    public void onlyOperation(String operation) { harness.onlyOperation(operation); }

    @Given("baseline stability and pre-stepdown capture each have a finite {int}-second deadline, stepdown and sole-leader convergence each have a finite {int}-second deadline, complete samples cover at least {int} second at a fixed cadence no greater than {int} milliseconds, and every client attempt, query, route transition, connection close, convergence check, cancellation, and teardown has a finite {int}-second deadline")
    public void deadlines(int baseline, int election, int sampleSeconds,
                          int cadenceMillis, int operationLimit) {
        harness.deadlines(baseline, election, sampleSeconds, cadenceMillis, operationLimit);
    }

    @Given("payload-free direction-state, direction-epoch, fence, connection, forwarded-chunk, discarded-chunk, voter, term, log-index, commit-index, applied-index, leader-sample, client-outcome, command, reference, generation, submission, and resource counters begin at zero")
    public void countersBeginAtZero() { harness.countersBeginAtZero(); }

    @Given("operation {string} uses artifact {string} for bucket {string} and key {string}")
    public void operation(String operation, String artifact, String bucket, String key) {
        harness.configureOperation(operation, artifact, bucket, key);
    }

    @When("the {int}-byte fixture is written exactly once at A and streamed exactly once to B and C through direct replica-data endpoints {string} and {string}")
    public void prepareArtifacts(int length, String b, String c) throws Exception {
        harness.prepareArtifacts(length, b, c);
    }

    @Then("exact final artifacts at {string}, {string}, and {string} each have length {int} and the fixture SHA-256")
    public void artifacts(String a, String b, String c, int length) throws Exception {
        harness.assertArtifacts(a, b, c, length);
    }

    @Then("exactly these three distinct current-epoch durable acknowledgement identities are accepted without traversing a peer proxy:")
    public void acknowledgements(DataTable table) { harness.assertAcknowledgements(table); }

    @Then("no compare-and-publish command has been submitted and no committed or current object reference exists for that operation and artifact")
    public void noCommandOrReference() throws Exception {
        harness.assertNoCommandOrReference();
    }

    @Given("SOURCE_TO_PEER and PEER_TO_SOURCE are both {string} at A target {string}, B target {string}, and C target {string}")
    public void directionsForward(String state, String a, String b, String c) {
        harness.assertAllForward(state, a, b, c);
    }

    @When("ordinary end-to-end Ratis activity establishes the finite non-empty B connection set {string} and C connection set {string} through their exact proxy targets and direct backends")
    public void establishConnections(String bSet, String cSet) throws Exception {
        harness.establishConnections(bSet, cSet);
    }

    @Then("bounded direct leadership inspection observes A as the sole leader at recorded term {string} continuously for {int} second while B and C identify A")
    public void stableA(String term, int seconds) throws Exception {
        harness.observeStableA(term, seconds);
    }

    @Then("every exact open connection in {string} and {string} has positive forwarded opaque TCP stream bytes in SOURCE_TO_PEER and PEER_TO_SOURCE on that same connection before activation")
    public void connectionForwarding(String bSet, String cSet) {
        harness.assertConnectionForwarding(bSet, cSet);
    }

    @Then("direct diagnostic inspection records this exact correlated baseline at A, B, and C:")
    public void baseline(DataTable table) throws Exception { harness.captureBaseline(table); }

    @Then("the selected operation remains absent from each state machine and from the consensus-committed current-reference query")
    public void selectedAbsent() throws Exception { harness.assertSelectedAbsent(); }

    @Then("connection acceptance and positive forwarded-byte observations do not classify TLS establishment, peer identity, leadership, a Ratis exchange, or application authority")
    public void connectionBoundary() { harness.assertConnectionEvidenceBoundary(); }

    @Given("the forwarding baseline, prepared artifacts, three acknowledgement identities, correlated log baseline, and exact established connection sets for operation {string} are bound to experiment {string}")
    public void forwardingBaseline(String operation, String experiment) throws Exception {
        harness.bindBaseline(operation, experiment);
    }

    @Given("control direction epoch {string} and activation fence {string} bind only PEER_TO_SOURCE at B target {string} and C target {string} for those exact established connections")
    public void directionControl(String epoch, String fence, String b, String c) {
        harness.bindDirectionControl(epoch, fence, b, c);
    }

    @When("one fenced activation changes every bound B and C PEER_TO_SOURCE pump in place from {string} to {string}")
    public void activate(String from, String to) { harness.activateResponseDiscard(from, to); }

    @Then("the exact target-wide direction state is B PEER_TO_SOURCE {string} and C PEER_TO_SOURCE {string} for every source using either target, with no mixed target, connection, epoch, or fence accepted")
    public void targetWideDiscard(String b, String c) {
        harness.assertTargetWideDiscard(b, c);
    }

    @Then("SOURCE_TO_PEER remains {string} on every B and C connection, and A remains {string} in SOURCE_TO_PEER and PEER_TO_SOURCE")
    public void otherDirections(String b, String a) {
        harness.assertOtherDirectionsForward(b, a);
    }

    @Then("activation does not close either side, replace, reconnect, or await a fresh connection in {string} or {string}")
    public void activationNoClose(String bSet, String cSet) {
        harness.assertActivationDidNotClose(bSet, cSet);
    }

    @When("one exact compare-and-publish command using the prepared operation, artifact, three acknowledgement identities, topology epoch, policy epoch, and expected generation {int} is submitted only to A at direct client endpoint {string}")
    public void pinnedCommand(int generation, String endpoint) throws Exception {
        harness.submitPinnedCommand(generation, endpoint);
    }

    @Then("client attempt {string} remains pinned to A with no B-or-C fallback, leader following, parallel submission, retry, payload copy, or acknowledgement creation")
    public void pinnedAttempt(String attempt) throws Exception {
        harness.assertPinnedAttempt(attempt);
    }

    @When("bounded direct diagnostics capture A, B, and C before A ceases to report leader at {string}")
    public void preStepdownCapture(String term) throws Exception {
        harness.captureBeforeStepdown(term);
    }

    @Then("exactly one new entry at term {string} and index {string} beyond the correlated baseline is present at A, B, and C")
    public void exactCapturedEntry(String term, String index) {
        harness.assertExactCapturedEntry(term, index);
    }

    @Then("no other application log entry exists beyond {string} during the capture")
    public void noOtherEntry(String baseline) { harness.assertNoOtherEntry(baseline); }

    @Then("the selected entry has not applied at A, B, or C, no committed or current object reference or authoritative generation exists, and the client has not reported success")
    public void noApplyOrAuthority() throws Exception {
        harness.assertNotAppliedOrAuthoritative();
    }

    @Then("proxy evidence reports only arbitrary discarded opaque TCP stream chunks and byte totals for the exact B\\/C PEER_TO_SOURCE epoch and connections and never classifies any chunk as a request, response, acknowledgement, term, index, command outcome, or commit")
    public void discardEvidence() throws Exception { harness.assertDiscardEvidence(); }

    @Then("if the complete three-voter capture misses its finite window, observes A step down first, loses a bound connection, needs a replacement connection, or sees an epoch or fence conflict, the scenario fails closed without an inferred log, apply, client, or authority result")
    public void captureFailsClosed() { harness.assertCaptureFailsClosed(); }

    @Given("the exact initial-term entry is present at A, B, and C without apply or reference, B\\/C PEER_TO_SOURCE discard remains active, all upstream directions remain forwarding, and client attempt {string} is still bound only to A")
    public void capturedFault(String attempt) throws Exception {
        harness.establishCapturedFault(attempt);
    }

    @When("actual Apache Ratis leader-state inspection observes A lose its response-confirmed majority and step down within {int} seconds")
    public void awaitStepdown(int seconds) throws Exception { harness.awaitAStepDown(seconds); }

    @Then("A is observed as nonleader rather than being replaced by elapsed time, discarded-byte counts, follower log presence, or a harness role")
    public void observedNonLeader() { harness.assertAObservedNonLeader(); }

    @When("ordinary election proceeds while A target {string} remains bidirectionally forwarding")
    public void electionThroughA(String target) throws Exception {
        harness.ordinaryElectionThroughA(target);
    }

    @Then("exactly one sole leader converges in the closed set B or C at term {string}")
    public void higherLeader(String term) { harness.assertHigherLeader(term); }

    @Then("the converged term is strictly greater than {string}")
    public void higherTerm(String initial) { harness.assertHigherTerm(initial); }

    @Then("direct Ratis state shows A at the higher term reporting the sole new leader and retaining at least the pending index \"baseline-log-index + 1\"; the fixed topology makes A the only response-capable second-voter path, but vote content is not inspected and proxy traffic is not authority")
    public void reachableA() { harness.assertAIsReachableMajorityVoter(); }

    @Then("A, B, and C remain running with fixed membership, UUIDs, routes, and trust")
    public void runningFixed() { harness.assertRunningFixed(); }

    @When("complete correlated A\\/B\\/C leadership samples are collected for at least {int} second at the configured finite cadence")
    public void leadershipSamples(int seconds) throws Exception {
        harness.sampleLeadership(seconds);
    }

    @Then("no complete sample reports more than one leader-ready voter and every leader-ready sample names only the same converged B-or-C leader")
    public void stableLeaderSamples() { harness.assertStableHigherLeaderSamples(); }

    @When("the exact pinned-A client attempt completes at the actual Apache Ratis client boundary within its finite deadline")
    public void completePinnedAttempt() throws Exception { harness.completePinnedAttempt(); }

    @Then("its result is non-success and belongs to exactly one closed category:")
    public void allowedOutcome(DataTable table) { harness.assertAllowedOutcome(table); }

    @Then("success, an unclassified exception, a synthetic harness failure, alternate-peer completion, or an unbounded wait is rejected")
    public void rejectedOutcomes() { harness.assertRejectedOutcomeClasses(); }

    @Then("the actual non-success does not prove rollback, authoritative absence, non-commit, or safe retry")
    public void outcomeUncertain() { harness.assertOutcomeUncertain(); }

    @Then("proxy direction state, chunks, bytes, or connection observations neither determine nor classify the client outcome")
    public void proxyOutcomeBoundary() { harness.assertProxyDoesNotClassifyOutcome(); }

    @Given("the sole higher-term B-or-C leader, reachable A, exact pending entry at {string} and {string} present at A, B, and C, and actual pinned-A non-success have been observed")
    public void higherLeaderAndOutcome(String term, String index) throws Exception {
        harness.establishHigherLeaderAndOutcome(term, index);
    }

    @Given("before an authoritative query, the prior client non-success and local term and index evidence establish neither committed state nor authoritative absence and prove neither rollback, non-commit, nor safe retry")
    public void preQueryUncertainty() { harness.assertPreQueryUncertainty(); }

    @Given("no second application command, client retry, payload copy, or acknowledgement creation is permitted during the fault epoch")
    public void noSecondFaultCommand() { harness.assertNoSecondFaultCommand(); }

    @When("ordinary Apache Ratis higher-term progress occurs through the new-leader+A majority while B\\/C PEER_TO_SOURCE remains {string}")
    public void higherTermProgress(String state) throws Exception {
        harness.observeHigherTermProgress(state);
    }

    @When("bounded consensus-committed and current-reference inspection queries the selected operation and artifact through the converged leader")
    public void queryFaultState() throws Exception { harness.queryFaultCommittedState(); }

    @Then("the authoritative query returns {string} with the exact generation {int} reference naming A, B, and C")
    public void faultQueryPresent(String result, int generation) {
        harness.assertFaultQueryPresent(result, generation);
    }

    @Then("that query establishes that the pending command committed through the new-leader+A majority without another application command")
    public void faultCommitAuthority() throws Exception {
        harness.assertFaultCommitThroughHigherLeaderAndA();
    }

    @Then("the new leader and A expose the same exact generation {int} current reference, with one committed command and no generation {int}")
    public void faultLeaderAndAReference(int generation, int generationTwo)
            throws Exception {
        harness.assertFaultLeaderAndAReference(generation, generationTwo);
    }

    @Then("C may temporarily lag that commit or apply index during response discard without invalidating the new-leader+A committed result or granting C independent authority")
    public void laggingC() throws Exception { harness.assertLaggingCFence(); }

    @Given("the fault-epoch authoritative query recorded {string} with exact generation {int} for operation {string} while B\\/C PEER_TO_SOURCE discard epoch {string} remained active")
    public void faultEpochPresent(String result, int generation, String operation,
                                  String epoch) throws Exception {
        harness.establishFaultEpochPresent(result, generation, operation, epoch);
    }

    @When("restoration epoch {string} advances the fence and idempotently changes B and C PEER_TO_SOURCE to {string}")
    public void restore(String epoch, String state) {
        harness.restoreResponseForward(epoch, state);
    }

    @Then("B and C SOURCE_TO_PEER and PEER_TO_SOURCE are both {string} and A remains bidirectionally forwarding on the unchanged target-to-backend mappings")
    public void restoredDirections(String state) { harness.assertRestoredDirections(state); }

    @Then("every discarded opaque TCP stream chunk remains irretrievably discarded with zero retained, buffered, delayed, or blindly replayed bytes")
    public void noReplay() { harness.assertLossyNoReplay(); }

    @When("only after forwarding is restored both sides of every connection in {string} and {string} are closed")
    public void closeFaultConnections(String bSet, String cSet) throws Exception {
        harness.closeFaultConnections(bSet, cSet);
    }

    @Then("replacement connections have new identities, both directions forward, and ordinary Ratis is permitted to establish fresh end-to-end UUID-mTLS within the finite convergence deadline")
    public void replacementConnections() throws Exception {
        harness.awaitReplacementConnections();
    }

    @Then("direct Ratis inspection observes one sole leader and all three voters connected and converged without a lifecycle, identity, trust, membership, or forced-leadership change")
    public void restoredConvergence() throws Exception { harness.awaitRestoredConvergence(); }

    @Then("proxy connection acceptance and forwarded opaque TCP stream chunks are not fresh-handshake, certificate, peer-identity, Ratis, command, apply, or commit evidence")
    public void freshConnectionBoundary() { harness.assertFreshConnectionEvidenceBoundary(); }

    @When("the coordinator first resolves operation {string} through a consensus-committed current-reference query after restoration and before any application command or client retry")
    public void resolveAfterRestore(String operation) throws Exception {
        harness.resolveAfterRestore(operation);
    }

    @Then("the authoritative query returns {string} with the exact generation {int} current reference naming A, B, and C")
    public void postRestoreQueryPresent(String result, int generation) {
        harness.assertPostRestoreQueryPresent(result, generation);
    }

    @Then("zero compare-and-publish commands, application submissions, client retries, or blind wire replays occur after restoration")
    public void zeroPostRestoreWork() {
        harness.assertZeroPostRestoreCommandsAndRetries();
    }

    @When("ordinary Ratis replication and state-machine application converge within {int} seconds")
    public void finalConvergence(int seconds) throws Exception {
        harness.convergeFinalState(seconds);
    }

    @Then("A, B, and C expose the same exact generation {int} current reference naming A, B, and C at the same relevant committed and applied index")
    public void finalGeneration(int generation) throws Exception {
        harness.assertFinalGeneration(generation);
    }

    @Then("the original fault-era command remains the only authoritative command and generation {int} remains the only generation")
    public void originalOnlyAuthority(int generation) {
        harness.assertOriginalFaultCommandOnly(generation);
    }

    @Then("no artifact byte is recopied, no acknowledgement is recreated or duplicated, no generation {int} is created, and no duplicate publication authority exists")
    public void noRecopy(int generationTwo) throws Exception {
        harness.assertNoRecopyOrGenerationTwo(generationTwo);
    }

    @Given("every control and observation key fixes one experiment, scenario, voter, target proxy, direct backend, direction, direction epoch, fence, established connection, baseline term and indexes, new term and index, leader sample, client endpoint and attempt, operation, artifact, acknowledgement, expected generation, query, and deadline before activation")
    public void controlCoordinates() throws Exception { harness.assertControlCoordinates(); }

    @Given("listeners, accepted sockets, both directional pumps, buffers, queues, counters, tasks, timers, clients, executors, samples, observations, and retained records have explicit finite capacities and one deterministic owner")
    public void resourceBounds() { harness.assertResourceBounds(); }

    @Given("evidence is payload-free and contains only bounded structured coordinates and route, connection, opaque TCP stream chunk, byte, voter, term, index, sample, outcome, generation, authority, and resource counts without opaque-byte excerpts, plaintext, command content, payloads, bucket or object keys, filesystem paths, headers, credentials, certificates, private keys, secrets, or free-form exception text")
    public void payloadFree() { harness.assertPayloadFreeEvidence(); }

    @When("identical activation, restoration, close, observation, query, cancellation, or teardown commands are repeated or concurrently observed for the same key")
    public void idempotentControls() throws Exception { harness.exerciseIdempotentControls(); }

    @Then("each first transition occurs exactly once and every identical repetition returns its first result without another target selection, direction change, connection selection, command, copy, acknowledgement, submission, generation, or authority")
    public void firstTransitionsOnly() { harness.assertFirstTransitionsOnly(); }

    @Then("a missing, duplicate, stale, late, incomplete, conflicting, closed, expired, or unknown coordinate fails closed without wildcard selection, retargeting, modulo replacement, source-pair fallback, opposite-direction fallback, inferred client outcome, or inferred authority")
    public void conflictsFailClosed() { harness.assertConflictsFailClosed(); }

    @When("the experiment succeeds, fails, expires, is cancelled, or closes")
    public void closeExperiment() { harness.closeExperiment(); }

    @Then("teardown restores B\\/C PEER_TO_SOURCE forwarding before closing fault-era connections, closes every listener, socket side, pump, buffer, queue, client, task, timer, sample, executor, observation, record, and operation-owned handle, and preserves direct routes")
    public void teardownOrder() { harness.assertTeardownOrder(); }

    @Then("terminal counters report zero active controls, retained chunks, open listeners, open sockets, active pumps, buffered bytes, queued tasks, timers, clients, executor threads, observations, records, or leaked resources")
    public void terminalZero() { harness.assertTerminalZero(); }

    @Then("production source, configuration, APIs, fixed membership, UUID-bound mTLS, N={int}\\/W={int}, publication authority, proxy308\\/backend198\\/client197\\/admin196\\/data199 routes, state machine, codec, group, identity persistence, snapshots, and filesystem semantics remain unchanged")
    public void productionCompatibility(int n, int w) {
        if (n != 3 || w != 2) throw new AssertionError("publication policy differs");
        harness.assertProductionCompatibility();
    }

    @Then("REQ-CLUSTER-041 through REQ-CLUSTER-047 retain their established validation modes, statuses, boundaries, semantics, and evidence without upgrade or reinterpretation")
    public void priorCompatibility() { harness.assertPriorCompatibility(); }

    @Then("B\\/C PEER_TO_SOURCE control is target-wide for every source reaching the target and is not a source-specific source-to-target pair filter, pair matrix, two-component partition, IP filter, or firewall")
    public void targetWideBoundary() { harness.assertTargetWideBoundary(); }

    @Then("the proxy acts only on opaque TCP stream chunks; this slice excludes IP-packet, TCP-segment, TLS-record, HTTP\\/2-frame, gRPC, protobuf, Ratis, Raft-request, Raft-response, heartbeat, vote, append, acknowledgement, command, and payload parsing or selective filtering")
    public void excludedProtocolScope() { harness.assertExcludedProtocolScope(); }

    @Then("this slice excludes fresh-handshake or connection-establishment loss as evidence, delay, reordering, duplication, mutation, corruption, bandwidth control, buffered replay, client-response loss, voter lifecycle or identity changes, forced leadership, membership change, and wider topology")
    public void excludedFaultScope() { harness.assertExcludedFaultScope(); }

    @Then("this slice excludes long or arbitrary partitions, repeated leader churn or recovery cycles, proof over unsampled instants, broad split-brain tolerance, readiness, availability, scale, production activation, and production chaos")
    public void excludedBroadScope() { harness.assertExcludedBroadScope(); }

    @Then("broad REQ-CLUSTER-018 remains {string}, REQ-CLUSTER-017 and EP-10 remain {string}, and this RED slice claims no implementation or semantic-validation evidence")
    public void backlog(String cluster018, String partial) {
        harness.assertBacklog(cluster018, partial);
    }

    @Then("broad REQ-CLUSTER-018 remains {string}, REQ-CLUSTER-017 and EP-10 remain {string}, and this GREEN slice has implementation and semantic-validation evidence from two actual 6-scenario\\/147-step passes")
    public void greenBacklog(String cluster018, String partial) {
        harness.assertGreenBacklog(cluster018, partial, 6, 147);
    }
}
