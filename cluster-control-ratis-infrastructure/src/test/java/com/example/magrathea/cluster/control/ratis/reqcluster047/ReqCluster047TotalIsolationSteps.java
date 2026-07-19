package com.example.magrathea.cluster.control.ratis.reqcluster047;

import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.ReqCluster047TestFacade;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Dedicated Story BDD glue for bounded total target-ingress isolation. */
public final class ReqCluster047TotalIsolationSteps {
    private final ReqCluster047TestFacade harness = new ReqCluster047TestFacade();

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

    @Given("each proxy forwards or discards arbitrary opaque TCP stream chunks without terminating TLS, presenting a certificate, decrypting traffic, or parsing TLS records, HTTP\\/2, gRPC, protobuf, Ratis messages, heartbeats, votes, append entries, snapshots, requests, replies, commands, terms, indexes, or payloads")
    public void opaqueContract() { harness.opaqueContract(); }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-256 {string}")
    public void fixture(String path, int length, String sha) throws Exception {
        harness.fixture(path, length, sha);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} require distinct exact durable acknowledgements and forbid degraded writes and fallback targets")
    public void policy(String topology, String policy, int n, int w) {
        harness.policy(topology, policy, n, w);
    }

    @Given("all peer routes initially forward bidirectionally and bounded direct leadership inspection establishes A as the sole stable leader at recorded term {string} before the first scenario action")
    public void stableInitialLeader(String term) throws Exception {
        harness.stableInitialLeader(term);
    }

    @Given("the election-timeout wait and ordinary recovery each have a finite 10-second deadline, the complete post-stepdown observation lasts at least 3 seconds at a fixed finite cadence, and each request, replica operation, route transition, connection close, committed-state query, replay, cancellation, and teardown has a finite 5-second deadline")
    public void deadlines() { harness.deadlines(); }

    @Given("payload-free route-state, accepted-connection, closed-connection, forwarded-chunk, discarded-chunk, leader-sample, term, candidate, client-attempt, actual-outcome, replica-copy, acknowledgement, proposed, submitted, applied, committed, reference, replay, and leaked-resource counters begin at zero")
    public void counters() { harness.countersBeginAtZero(); }

    @Given("proxy targets {string}, {string}, and {string} are each bound to direct server backends {string}, {string}, and {string} respectively")
    public void targets(String a, String b, String c,
                        String aa, String bb, String cc) {
        harness.exactTargets(a, b, c, aa, bb, cc);
    }

    @Given("operation {string} uses artifact {string} for bucket {string} and key {string}")
    public void operation(String operation, String artifact, String bucket, String key) {
        harness.configureOperation(operation, artifact, bucket, key);
    }

    @When("bounded direct inspection samples all three running voters and committed state while every peer route remains bidirectionally forwarding")
    public void inspectForwarding() throws Exception { harness.inspectForwardingBaseline(); }

    @Then("exactly one leader-ready voter is observed and it is A at recorded term {string}")
    public void leaderA(String term) { harness.assertLeaderA(term); }

    @Then("B and C identify A as leader in that term without a voter lifecycle, membership, identity, or routing change")
    public void followersReportA() { harness.followersReportA(); }

    @Then("no committed generation or object reference exists for the selected operation and artifact")
    public void noSelectedReference() throws Exception { harness.assertNoSelectedReference(); }

    @When("one bounded opaque untrusted TCP\\/TLS connectivity probe per target crosses its proxy target and backend bidirectionally within {int} seconds")
    public void opaqueConnectivityProbe(int seconds) throws Exception {
        harness.opaqueConnectivityProbe(seconds);
    }

    @Then("each proxy reports the probe's positive forwarded-byte count, zero discarded bytes, and exact configured target and backend")
    public void probeForwardingEvidence() {
        harness.assertProbeForwardingEvidence();
    }

    @Then("the probes are not Apache Ratis peer connections; actual Ratis peer use of the proxy-addressed routes is evidenced separately by A's observed stable leadership with B and C identifying A")
    public void probeAndActualPeerEvidenceBoundary() {
        harness.assertProbeAndActualPeerEvidenceBoundary();
    }

    @Then("neither probe nor proxy evidence makes any protocol-semantics claim about TLS plaintext, heartbeat, vote, append, term, leader, apply, commit, reference, or payload content")
    public void opaqueEvidenceBoundary() { harness.assertOpaqueEvidenceBoundary(); }

    @Given("experiment {string} binds target-wide source-to-peer discard to A ingress {string}, B ingress {string}, and C ingress {string}")
    public void isolationControl(String experiment, String a, String b, String c) {
        harness.selectIsolation(experiment, a, b, c);
    }

    @When("all three target ingresses transition from forwarding to discard and every peer connection accepted before or during activation is closed on both sides before isolation observation begins")
    public void activateIsolation() throws Exception { harness.activateAllIsolation(); }

    @Then("the exact route-state set is A {string}, B {string}, and C {string} with no mixed forwarding route accepted")
    public void allDiscard(String a, String b, String c) {
        require(a.equals("DISCARD") && b.equals("DISCARD") && c.equals("DISCARD"),
                "declared route state differs");
        harness.assertAllDiscard();
    }

    @Then("each new or reconnected source-to-peer opaque stream is discarded from its first byte without reaching direct backend {string}, {string}, or {string}")
    public void discardedReconnects(String a, String b, String c) {
        harness.assertDiscardedReconnectBytes(a, b, c);
    }

    @Then("A, B, and C all remain running without a lifecycle, membership, identity, or direct-route change")
    public void runningThree() { harness.assertRunningWithoutChanges(); }

    @When("actual Ratis leadership is sampled until old A steps down within {int} seconds")
    public void awaitStepdown(int seconds) throws Exception { harness.awaitAStepDown(seconds); }

    @Then("A is observed as nonleader rather than being replaced by an elapsed-time inference, proxy counter, or harness role")
    public void observedNonLeader() { harness.assertAObservedNonLeader(); }

    @When("complete correlated samples of A, B, and C are repeated at the configured finite cadence for at least 3 seconds after A steps down")
    public void sampleZeroLeaders() throws Exception { harness.sampleZeroLeaders(); }

    @Then("every complete sample observes zero leader-ready voters, all three voters running, and no support sufficient for the N=3\\/W=2 majority")
    public void everySampleZero() { harness.assertEverySampleZero(); }

    @Then("no complete sample observes more than one leader-ready voter")
    public void neverMultipleLeaders() { harness.assertNeverMultipleLeaders(); }

    @Then("terms may increase, candidates may change, votes may be retried, and voters may report different current terms without invalidating the no-majority observation")
    public void termEvolution() { harness.assertTermEvolutionBoundary(); }

    @Then("the finite sampled observation makes no request-success, latency, availability, stable-term, eventual-election, unsampled-instant, failover, or production-readiness claim")
    public void finiteObservationBoundary() { harness.assertFiniteObservationBoundary(); }

    @Given("total target-ingress isolation is active, all discard-era connection closures are complete, and the bounded oracle has observed zero leader-ready voters")
    public void isolatedTopology() throws Exception { harness.establishIsolation(); }

    @Given("these exact leader-required requests are independently bound without alternate-peer fallback:")
    public void pinnedRequests(DataTable table) { harness.bindPinnedRequests(table); }

    @When("each exact-peer direct Apache Ratis client sends its one request within its own 5-second deadline")
    public void sendPinnedRequests() throws Exception { harness.sendPinnedRequests(); }

    @Then("each actual client or server outcome is non-success and belongs to exactly one closed category:")
    public void allowedOutcomes(DataTable table) { harness.assertAllowedOutcomes(table); }

    @Then("a present peer suggestion in an actual NotLeader result remains non-authoritative because no voter is leader-ready and is neither followed nor upgraded to availability")
    public void suggestionsNonAuthoritative() {
        harness.assertSuggestionsNonAuthoritative();
    }

    @Then("no request succeeds, applies, commits, creates an object reference, or establishes a leader or outcome for another endpoint")
    public void pinnedNoSuccessOrApply() throws Exception {
        harness.assertPinnedNoSuccessOrApply();
    }

    @Then("no direct state-machine shortcut, synthesized harness exception, proxy-derived result, inferred authority, fallback routing, unclassified exception, or unbounded wait substitutes for an actual Ratis outcome")
    public void actualOutcomeBoundary() { harness.assertActualOutcomeBoundary(); }

    @Then("the proxies expose only opaque route, connection, chunk, and byte counters and never interpret a request, response, redirect, NotLeader result, timeout, quorum result, term, or leader")
    public void proxyOutcomeBoundary() { harness.assertProxyOutcomeBoundary(); }

    @When("the {int}-byte fixture is written exactly once at A and streamed exactly once to B and C through direct replica-data endpoints {string} and {string}")
    public void prepareArtifacts(int length, String b, String c) throws Exception {
        harness.prepareArtifacts(length, b, c);
    }

    @Then("exact final artifacts at {string}, {string}, and {string} each have length {int} and the fixture SHA-256")
    public void artifacts(String a, String b, String c, int length) throws Exception {
        harness.assertArtifacts(a, b, c, length);
    }

    @Then("exactly three distinct current-epoch durable acknowledgements from A, B, and C are accepted for that operation and artifact on direct routes")
    public void acknowledgements() { harness.assertAcknowledgements(); }

    @Given("A, B, and C target ingresses have all changed to discard, every existing peer connection is closed, and the bounded no-leader observation has begun")
    public void isolatePreparedPublication() throws Exception {
        harness.isolatePreparedPublication();
    }

    @When("one exact compare-and-publish attempt with the prepared operation, artifact, acknowledgement identities, topology epoch, policy epoch, and expected generation is pinned to A at {string}")
    public void pinnedPublication(String endpoint) throws Exception {
        harness.sendPinnedPublication(endpoint);
    }

    @Then("the attempt may be proposed, submitted, or appended locally before or during term and candidate evolution, so no absence of proposal, submission, or local append is asserted")
    public void localAppendBoundary() { harness.assertLocalAppendBoundary(); }

    @Then("the coordinator receives no success within 5 seconds and the actual result is NotLeader with no currently authoritative suggested leader, timeout, or quorum-unavailable")
    public void uncertainNonSuccess() { harness.assertUncertainNonSuccess(); }

    @Then("a complete committed-state snapshot stable for 1 second records no applied or committed command and no object-reference generation for that operation and artifact at A, B, or C")
    public void stableAbsence() throws Exception { harness.sampleStableAbsence(); }

    @Then("the exact local state-machine references remain absent while any local log position, copy, acknowledgement, proxy count, or endpoint outcome remains non-authoritative")
    public void localReferencesAbsent() throws Exception {
        harness.assertLocalReferencesAbsent();
    }

    @Then("the exact A\\/B\\/C artifacts and acknowledgements cannot be resolved as an authoritative object reference during total isolation")
    public void preparedEvidenceNonAuthoritative() throws Exception {
        harness.assertPreparedEvidenceNonAuthoritative();
    }

    @Given("the uncertain attempt for operation {string} and artifact {string} left exact {int}-byte artifacts and three accepted acknowledgement identities at A, B, and C but no applied or committed reference in the stable isolation snapshot")
    public void uncertainAttempt(String operation, String artifact, int length)
            throws Exception {
        harness.establishUncertainAttempt(operation, artifact, length);
    }

    @Given("the original client outcome did not establish whether a local pending log entry can commit after quorum connectivity returns")
    public void originalOutcomeUncertain() { harness.assertOriginalOutcomeUncertain(); }

    @When("A ingress {string}, B ingress {string}, and C ingress {string} restore idempotently to bidirectional forwarding and every discard-era connection closes before fresh forwarding connections are accepted")
    public void restoreAll(String a, String b, String c) throws Exception {
        harness.restoreAll(a, b, c);
    }

    @Then("each peer target retains its exact direct backend, and route restoration itself grants no command-application, data-copy, acknowledgement, client-retry, or independent-publication authority")
    public void restorationNoAuthority() throws Exception {
        harness.assertRestorationNoAuthority();
    }

    @Then("opaque peer messages, including votes, heartbeats, and appends, may resume; any resulting election, leadership, reconciliation, application, or commit outcome is observed only in the subsequent recovery steps")
    public void restoredOpaqueTrafficBoundary() {
        harness.assertRestoredOpaqueTrafficBoundary();
    }

    @When("ordinary Apache Ratis election and reconciliation proceed without forced leadership, leadership transfer, voter restart, synthetic election, or membership change for at most {int} seconds")
    public void ordinaryRecovery(int seconds) throws Exception {
        harness.awaitOrdinaryRecovery(seconds);
    }

    @Then("exactly one sole leader in A, B, or C converges while all three voters remain running and no complete recovery sample observes simultaneous leader-ready voters")
    public void soleLeaderRecovery() { harness.assertSoleLeaderRecovery(); }

    @Then("ordinary peer reconciliation may either commit the original pending command as generation 1 or leave the selected committed state absent")
    public void originalResolution() throws Exception { harness.inspectOriginalResolution(); }

    @When("the coordinator first resolves the uncertain attempt from consensus-committed state and then performs one exact same-operation retry with unchanged operation, artifact, acknowledgement, topology-epoch, policy-epoch, and expected-generation identities")
    public void resolveAndRetry() throws Exception { harness.resolveAndRetry(); }

    @Then("whether restored reconciliation completed the original command or the retry completes it, exactly one authoritative generation 1 reference naming A, B, and C is returned")
    public void generationOne() { harness.assertGenerationOne(); }

    @Then("all three voters converge to that same committed reference and relevant commit and applied indexes")
    public void convergedReference() throws Exception {
        harness.assertConvergedReferenceAndIndexes();
    }

    @Then("no artifact byte is recopied, no acknowledgement is recreated or duplicated, no generation 2 is created, and no duplicate command or publication authority exists")
    public void noDuplicateAuthority() throws Exception {
        harness.assertNoDuplicateAuthority();
    }

    @Given("every control and observation key fixes one experiment, scenario, voter, peer target, proxy listener, direct backend, connection, direction, route state, baseline term, sample, request, client attempt, operation, artifact, acknowledgement, expected generation, and deadline before activation")
    public void controlCoordinates() { harness.assertControlCoordinates(); }

    @Given("listeners, accepted sockets, both direction pumps, retained chunks, buffers, queues, tasks, timers, clients, executors, observations, and records have explicit finite capacities and one deterministic owner")
    public void resourceBounds() { harness.assertResourceBounds(); }

    @When("identical activation, discard, connection-close, observation, request, restoration, reconciliation, replay, cancellation, and teardown commands are repeated, reordered, or concurrently observed for the same key")
    public void idempotentControls() { harness.exerciseIdempotentControls(); }

    @Then("each first state transition occurs exactly once and every identical repetition returns its first outcome without another route transition, target selection, connection selection, request, copy, acknowledgement, submission, commit, retry, generation, or authority")
    public void firstTransitionsOnly() { harness.assertFirstTransitionsOnly(); }

    @Then("a missing, duplicate, stale, incomplete, conflicting, expired, closed, late, or unknown coordinate fails closed without wildcard selection, retargeting, modulo replacement, alternate-peer fallback, synthesized success, zero-leader inference, or authority inference")
    public void conflictsFailClosed() { harness.assertConflictsFailClosed(); }

    @Then("evidence remains payload-free and contains only bounded structured coordinates, route and resource counts, voter term and sample facts, actual outcome categories, indexes, generations, and committed authority without opaque bytes, plaintext, Ratis command content, payloads, bucket or object keys, filesystem paths, headers, credentials, certificates, keys, secrets, or free-form exception text")
    public void payloadFreeEvidence() { harness.assertPayloadFreeEvidence(); }

    @When("the experiment succeeds, fails, expires, is cancelled, or closes")
    public void closeExperiment() { harness.closeExperiment(); }

    @Then("all three routes restore idempotently to forwarding and every accepted or connecting socket, channel, listener, pump, retained chunk, buffer, client, task, timer, sample, queued item, executor, executor thread, observation, record, and operation-owned handle closes in deterministic order within {int} seconds")
    public void closed(int seconds) { harness.assertClosed(seconds); }

    @Then("terminal counters report zero active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, observations, records, or leaked resources")
    public void terminalZero() { harness.assertTerminalZero(); }

    @Then("REQ-CLUSTER-045 and REQ-CLUSTER-046 retain their established validation modes, implemented-and-validated statuses, direct-route boundaries, semantics, and evidence without upgrade or reinterpretation")
    public void priorCompatibility() { harness.assertPriorCompatibility(); }

    @Then("proxy308, backend198, client197, admin196, data199, stable UUID, UUID-bound mTLS, fixed membership, N=3\\/W=2, production state-machine, codec, group, identity persistence, snapshots, filesystem, and publication-authority compatibility remain unchanged")
    public void compatibilityBoundary() { harness.assertCompatibilityBoundary(); }

    @Then("total A\\/B\\/C target-ingress isolation is not a source-specific pair filter, pair matrix, two-component partition, IP-packet or firewall model, voter stop, or production availability claim")
    public void totalIsolationBoundary() { harness.assertTotalIsolationBoundary(); }

    @Then("this slice excludes long or arbitrary partitions, delayed, reordered, duplicated, or mutated bytes or messages, selective response loss, protocol-aware faults, Byzantine behavior, equivocation, state corruption, duplicate live identity, TLS or trust changes, voter lifecycle changes, forced leadership, membership change, wider topology, repeated recovery cycles, scale, capacity, readiness, two-node availability, production activation, and production chaos")
    public void excludedScope() { harness.assertExcludedScope(); }

    @Then("broad REQ-CLUSTER-018 remains {string}, broad REQ-CLUSTER-017 and EP-10 remain {string}, and no sampled result claims broad split-brain proof, generalized partition tolerance, or production readiness")
    public void backlog(String cluster018, String partial) {
        harness.assertBacklog(cluster018, partial, partial);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
