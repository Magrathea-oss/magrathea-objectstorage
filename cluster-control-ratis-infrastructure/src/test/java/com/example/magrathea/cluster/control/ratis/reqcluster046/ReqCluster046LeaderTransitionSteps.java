package com.example.magrathea.cluster.control.ratis.reqcluster046;

import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.ReqCluster046TestFacade;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Dedicated Story BDD glue for the bounded REQ-CLUSTER-046 leader transition. */
public final class ReqCluster046LeaderTransitionSteps {
    private final ReqCluster046TestFacade harness = new ReqCluster046TestFacade();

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
    public void onlyPeerTargets(String a, String b, String c) {
        harness.onlyPeerTargets(a, b, c);
    }

    @Given("the proxy-addressed peer group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, codec, retry policy, and server and admin bindings while replacing only advertised peer targets with the matching proxy targets")
    public void proxyGroup() { harness.proxyGroup(); }

    @Given("each proxy forwards or discards arbitrary opaque TCP stream chunks without terminating TLS, presenting a certificate, decrypting traffic, or parsing TLS records, Ratis messages, heartbeats, votes, append entries, requests, replies, commands, terms, indexes, or payloads")
    public void opaqueContract() { harness.opaqueContract(); }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-{int} {string}")
    public void fixture(String path, int length, int bits, String sha) throws Exception {
        harness.fixture(path, length, bits, sha);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} require distinct exact durable acknowledgements and forbid degraded writes and fallback targets")
    public void policy(String topology, String policy, int n, int w) {
        harness.policy(topology, policy, n, w);
    }

    @Given("all peer routes initially forward bidirectionally and bounded direct leadership inspection establishes A as the sole stable leader at recorded initial term {string} before the first scenario action")
    public void stableInitialLeader(String term) throws Exception {
        harness.stableInitialLeader(term);
    }

    @Given("the test election timeout is finite and bounded so that election convergence is required within {int} seconds rather than disabled or extended beyond the experiment deadline")
    public void electionTimeout(int seconds) {
        require(seconds == 10, "election declaration differs");
        harness.electionTimeout();
    }

    @Given("each election or leadership-transfer wait has a finite {int}-second deadline, and each real request, replica operation, committed-state query, applied-index convergence check, route transition, cancellation, and teardown has a finite {int}-second deadline")
    public void deadlines(int electionSeconds, int operationSeconds) {
        harness.deadlines(electionSeconds, operationSeconds);
    }

    @Given("payload-free leader-sample, term, route-state, accepted-connection, closed-connection, forwarded-chunk, discarded-chunk, forwarded-byte, discarded-byte, replica-copy, acknowledgement, client-attempt, actual-not-leader, submitted, committed, applied-index, replay, and leaked-resource counters begin at zero")
    public void counters() { harness.countersBeginAtZero(); }

    @Given("proxy targets {string}, {string}, and {string} are each bound to direct server backends {string}, {string}, and {string} respectively")
    public void exactTargets(String a, String b, String c, String aa, String bb, String cc) {
        harness.exactTargets(a, b, c, aa, bb, cc);
    }

    @When("bounded direct leadership inspection samples all three running voters while every peer route remains bidirectionally forwarding")
    public void sampleForwardingLeadership() { harness.sampleForwardingLeadership(); }

    @Then("exactly one leader-ready voter is observed and it is A at recorded term {string}")
    public void leaderA(String term) { harness.assertLeaderA(term); }

    @Then("B and C identify A as leader in that same term without any membership or process-lifecycle change")
    public void followersReportA() { harness.followersReportA(); }

    @When("one preflight peer connection per target forwards opaque bytes in both directions within {int} seconds")
    public void preflight(int seconds) throws Exception { harness.preflight(seconds); }

    @Then("each proxy reports a positive forwarded-byte count, zero discarded bytes, and its exact configured target and backend")
    public void forwardingEvidence() { harness.assertForwardingEvidence(); }

    @Then("proxy evidence makes no claim about TLS plaintext, heartbeat, vote, append, term, leader, commit, or payload semantics")
    public void proxyEvidenceBoundary() { harness.assertOpaqueEvidenceBoundary(); }

    @Given("experiment {string} binds target-wide source-to-peer discard to B ingress {string} and C ingress {string} while A ingress {string} remains bidirectionally forwarding")
    public void selectPartition(String experiment, String b, String c, String a) {
        harness.selectPartition(experiment, b, c, a);
    }

    @When("B and C ingress switches to discard and every existing peer connection accepted by either selected proxy is closed before the election observation begins")
    public void activatePartition() throws Exception { harness.activatePartition(); }

    @Then("new and reconnected source-to-B and source-to-C opaque stream chunks are discarded from their first byte without stopping A, B, or C")
    public void partitionTraffic() { harness.assertPartitionTraffic(); }

    @Then("no availability, request-success, publication, or authoritative-absence guarantee is made during the transient election or no-leader window")
    public void transientBoundary() { harness.transientBoundary(); }

    @When("the bounded election oracle samples actual Ratis leadership and terms for at most {int} seconds")
    public void awaitElection(int seconds) throws Exception { harness.awaitHigherTermLeader(seconds); }

    @Then("A steps down and exactly one converged leader in B or C is leader-ready at a term strictly higher than {string}")
    public void higherTermLeader(String term) { harness.assertHigherTermLeader(term); }

    @Then("all three configured voters remain running without a lifecycle or membership operation")
    public void runningThree() { harness.assertRunningWithoutLifecycle(); }

    @Then("the converged new leader and A report that same higher term and leader, forming the exact reachable two-voter majority")
    public void majorityReportsLeader() { harness.assertMajorityReportsLeader(); }

    @Then("the new leader's outbound peer route forwards opaque bytes through A target {string} while B and C target ingresses remain discard")
    public void routeThroughA(String a) { harness.assertNewLeaderRouteThroughA(a); }

    @When("all three voters are sampled repeatedly for a finite post-convergence observation window")
    public void postConvergenceSamples() throws Exception { harness.samplePostConvergence(); }

    @Then("no sample contains simultaneous leader-ready observations, while the unavailable third follower may remain behind the converged term or index")
    public void noSimultaneousLeader() { harness.assertNoSimultaneousLeader(); }

    @Given("experiment {string} has converged exactly one higher-term leader in B or C through the reachable new-leader-plus-A majority while B and C target ingresses remain discard")
    public void convergedPartition(String experiment) throws Exception {
        harness.establishConvergedPartition(experiment);
    }

    @Given("experiment {string} has converged one higher-term leader in B or C and fenced old A while B and C target ingresses remain discard")
    public void convergedAndFencedPartition(String experiment) throws Exception {
        harness.establishConvergedAndFencedPartition(experiment);
    }

    @Given("exact client request {string} is bound only to old A at direct client endpoint {string} with no alternate peer selected for that attempt")
    public void pinnedRequest(String request, String endpoint) {
        harness.bindPinnedRequest(request, endpoint);
    }

    @When("the exact-peer direct Ratis client sends that one request to old A within {int} seconds")
    public void sendPinnedRequest(int seconds) throws Exception { harness.sendPinnedRequest(seconds); }

    @Then("the actual Ratis client boundary returns NotLeader rather than success, timeout, connection refusal, or a synthetic harness exception")
    public void actualNotLeader() { harness.assertActualNotLeader(); }

    @Then("the actual NotLeader result suggests the same B-or-C peer identified by the sole converged-leader oracle")
    public void suggestedLeader() { harness.assertSuggestedLeader(); }

    @Then("no state-machine shortcut, leadership boolean, inferred term, or proxy state substitutes for the returned Ratis result")
    public void pinnedBoundary() { harness.assertPinnedBoundary(); }

    @Then("for that request the proxies supply only opaque forwarded-byte and discarded-byte counters and never claim to observe or classify a request, response, redirect, NotLeader result, term, or leader")
    public void proxyCountersOnly() { harness.assertProxyCountersOnly(); }

    @Given("operation {string} uses artifact {string} for bucket {string} and key {string}")
    public void operation(String operation, String artifact, String bucket, String key) {
        harness.configureOperation(operation, artifact, bucket, key);
    }

    @When("the {int}-byte fixture is written exactly once at A and streamed exactly once to B and C through direct replica-data endpoints {string} and {string}")
    public void prepareArtifacts(int length, String b, String c) throws Exception {
        harness.prepareArtifacts(length, b, c);
    }

    @Then("exact final artifacts at {string}, {string}, and {string} each have length {int} and the fixture SHA-{int}")
    public void artifacts(String a, String b, String c, int length, int bits) throws Exception {
        harness.assertArtifacts(a, b, c, length, bits);
    }

    @Then("exactly three distinct current-epoch durable acknowledgements from A, B, and C are received on the direct replica-data path and accepted for that operation and artifact without traversing a peer proxy")
    public void acknowledgements() { harness.assertAcknowledgements(); }

    @Given("fixed ordinary Apache Ratis client peer ordering preserves A at {string} as the first configured peer, followed by B at {string} and C at {string}")
    public void ordinaryClientGroup(String a, String b, String c) {
        harness.assertFixedOrdinaryClientPeerOrder(a, b, c);
    }

    @When("that ordinary Apache Ratis client independently discovers and follows the actual current leader and compare-and-publishes the exact acknowledged reference within {int} seconds")
    public void publish(int seconds) throws Exception {
        harness.publishWithIndependentLeaderDiscovery(seconds);
    }

    @Then("the converged B-or-C leader and A majority commit exactly one generation {int} reference naming data locations A, B, and C")
    public void committedGeneration(int generation) throws Exception {
        harness.assertCommittedGeneration(generation);
    }

    @Then("committed-state inspection at the converged leader and A returns the same operation, artifact, acknowledgement identities, generation, and reference")
    public void committedDetails() throws Exception { harness.assertCommittedStateDetails(); }

    @Then("no payload recopy, generation {int}, duplicate acknowledgement, second command authority, or second publication authority occurs")
    public void noDuplicateAuthority(int generation) throws Exception {
        harness.assertNoDuplicateAuthority(generation);
    }

    @Then("the third follower whose target ingress remains unavailable may lag and is not required for the W=2 commit")
    public void thirdMayLag() { harness.assertThirdMayLag(); }

    @Given("operation {string} and artifact {string} are committed exactly once as generation {int} through the converged B-or-C leader and A while B and C target ingresses remain discard")
    public void committedPartition(String operation, String artifact, int generation)
            throws Exception {
        harness.establishCommittedPartition(operation, artifact, generation);
    }

    @Given("the exact three {int}-byte artifacts and their three durable acknowledgement identities are recorded before restoration")
    public void recordedArtifacts(int length) throws Exception {
        harness.assertRecordedArtifacts(length);
    }

    @When("B ingress {string} and C ingress {string} are restored idempotently to bidirectional forwarding within {int} seconds")
    public void restore(String b, String c, int seconds) throws Exception {
        harness.restorePartition(b, c, seconds);
    }

    @Then("route restoration itself grants no replica data-copy, acknowledgement, client-retry, command, replay, or generation authority")
    public void restorationNoAuthority() throws Exception {
        harness.assertRestorationNoAuthority();
    }

    @Then("ordinary opaque peer traffic, including heartbeat, vote, and append traffic, may resume over the restored routes without proxy interpretation")
    public void restoredOpaqueTraffic() {
        harness.assertRestoredOpaqueTrafficBoundary();
    }

    @When("ordinary Ratis reconciliation is separately observed through the restored routes for at most {int} seconds")
    public void reconcile(int seconds) throws Exception { harness.reconcile(seconds); }

    @Then("A, B, and C converge to the same relevant commit and applied indexes and the exact same generation {int} reference")
    public void convergedReference(int generation) throws Exception {
        harness.assertConvergedReference(generation);
    }

    @When("ordinary Ratis leadership transfer moves leadership from the current B-or-C leader to A within {int} seconds")
    public void transferToA(int seconds) throws Exception { harness.transferToA(seconds); }

    @Then("exactly one leader-ready voter is A, no post-transfer sample contains simultaneous leader-ready observations, and the term is not lower than the post-election term")
    public void transferredToA() throws Exception { harness.assertTransferredToA(); }

    @When("an ordinary direct client replays the exact same operation through A with unchanged operation, artifact, acknowledgement, topology-epoch, policy-epoch, and expected-generation identities within {int} seconds")
    public void replay(int seconds) throws Exception { harness.replay(seconds); }

    @Then("replay returns the same generation {int} and reference naming A, B, and C")
    public void replayResult(int generation) { harness.assertReplay(generation); }

    @Then("no artifact bytes are recopied, no generation {int} is created, and no duplicate acknowledgement, command authority, or publication authority exists")
    public void noRecopy(int generation) throws Exception { harness.assertNoRecopy(generation); }

    @Then("the bounded sequence records exactly two coordinator changes, network-induced A to B-or-C and transferred B-or-C to A, without claiming arbitrary repeated changes")
    public void twoChanges() { harness.assertTwoCoordinatorChanges(); }

    @Given("every control key fixes one experiment ID, peer ID, proxy target, direct backend, direction, connection, client group, request or operation ID, attempt, recorded initial term, observed higher term, selected current leader, and deadline before activation")
    public void controlKey() { harness.assertControlKeyContract(); }

    @Given("the three proxy listeners accept only a finite configured connection count, each connection owns two bounded direction pumps, and retained chunks, sockets, channels, clients, tasks, timers, samples, queued work, executors, and executor threads have explicit finite limits and one owner")
    public void resources() { harness.assertResourceBounds(); }

    @When("identical activation, discard, connection-close, forwarding, restoration, election observation, cancellation, transfer, replay, and close commands are repeated, reordered, or concurrently observed for the same control key")
    public void idempotentControls() { harness.exerciseIdempotentControls(); }

    @Then("each first state transition occurs once and each repeated identical command returns its first outcome without another route transition, connection selection, request, election assertion, replica copy, acknowledgement, submission, commit, transfer, replay, or generation")
    public void firstTransitionsOnly() { harness.assertFirstTransitionsOnly(); }

    @Then("a duplicate, stale, conflicting, expired, closed, or unknown experiment, peer, endpoint, direction, connection, client, request, operation, attempt, term, leader, or deadline fails closed without selecting a wildcard, other peer, opposite direction, replacement connection, modulo target, or inferred authority")
    public void conflictsFailClosed() { harness.assertConflictsFailClosed(); }

    @Then("evidence remains payload-free and proxies expose only bounded route, connection, opaque chunk, byte, restoration, and resource counters without protocol interpretation")
    public void payloadFreeEvidence() { harness.assertPayloadFreeEvidence(); }

    @When("the experiment succeeds, fails, expires, is cancelled, or closes")
    public void closeExperiment() { harness.closeExperiment(); }

    @Then("all routes restore to forwarding and every accepted or connecting socket, channel, listener, pump, client, task, timer, sample, queued item, executor, executor thread, and operation-owned handle closes in deterministic order within {int} seconds")
    public void closed(int seconds) { harness.assertClosed(seconds); }

    @Then("terminal counters report zero active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, or leaked resources")
    public void terminalZero() { harness.assertTerminalZero(); }

    @Then("REQ-CLUSTER-041 through REQ-CLUSTER-045 retain their established validation modes, statuses, direct boundaries, and semantics unchanged, including REQ-CLUSTER-045's stable-term one-second scope")
    public void priorCompatibility() { harness.assertPriorCompatibility(); }

    @Then("proxy308, peer198, client197, admin196, direct data199, stable UUID, UUID-bound mTLS, fixed membership, N=3\\/W=2, production state-machine, codec, group, snapshot, filesystem, and publication-authority compatibility remain unchanged")
    public void compatibilityBoundary() { harness.assertCompatibilityBoundary(); }

    @Then("this slice excludes split brain, simultaneous-leader acceptance, source-specific pair filtering, long partitions, successful operations during transition, message or packet delay, reordering, duplication or mutation, response loss, leader churn beyond the exact two changes, voter lifecycle changes, duplicate live identity, dynamic membership, wider topology, scale, readiness, and production availability")
    public void excludedScope() { harness.assertExcludedScope(); }

    @Then("broad REQ-CLUSTER-018 remains {string}, broad REQ-CLUSTER-017 and EP-10 remain {string}, and no result upgrades REQ-CLUSTER-045 or claims generalized partition tolerance")
    public void broadBacklog(String cluster018, String partial) {
        harness.assertBacklog(cluster018, partial, partial);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
