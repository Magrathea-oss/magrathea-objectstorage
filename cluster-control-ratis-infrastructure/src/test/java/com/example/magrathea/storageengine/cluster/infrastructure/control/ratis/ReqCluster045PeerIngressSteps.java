package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Story BDD glue for actual target-wide Ratis peer-ingress isolation. */
public final class ReqCluster045PeerIngressSteps {
    private final ReqCluster045Harness harness = new ReqCluster045Harness();

    @Before
    public void startScenario() throws Exception { harness.reset(); }

    @After
    public void stopScenario() { harness.close(); }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        harness.assertValidationMode(mode, requirement);
    }

    @Given("clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from {string}")
    public void fixedNodes(String source) throws Exception { harness.assertFixedConfiguration(source); }

    @Given("the peer-group Ratis proxy routes are:")
    public void routes(DataTable table) { harness.assertIngressRoutes(table.asMaps()); }

    @Given("the proxy-addressed peer-group Ratis client preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, retry policy, codec, and direct peer, server, and admin addresses while replacing only the three peer-group addresses with the proxy ingresses")
    public void alternateGroup() { harness.assertAlternateGroup(); }

    @Given("replica-data streaming remains direct at {string}, {string}, and {string} without traversing a peer proxy")
    public void directReplicaData(String a, String b, String c) {
        harness.assertReplicaDataEndpoints(a, b, c);
    }

    @Given("the coordinator uses the direct client endpoint at {string} for direct Ratis client operations, separate from the proxy-addressed peer-group client")
    public void directCoordinator(String endpoint) { harness.assertDirectClientEndpoint(endpoint); }

    @Given("stable leader A is elected with all proxy routes forwarding bidirectionally before the first scenario action")
    public void stableLeader() throws Exception { harness.assertStableLeaderA(); }

    @Given("each test election timeout exceeds the 1-second bounded publication observation window, and no term or leader change occurs within any claimed stable observation window")
    public void electionTimeout() { harness.assertElectionTimeout(); }

    @Given("each proxy defaults to bidirectional forwarding of opaque TCP bytes, never terminates TLS, presents a certificate, decrypts traffic, or parses TLS records, Ratis messages, Raft requests, Raft replies, commands, or payloads")
    public void opaqueContract() { harness.assertOpaqueProxyContract(); }

    @Given("a selected target-wide ingress control may discard all opaque source-to-peer TCP stream chunks from the first byte of any accepted connection bound to the selected peer proxy ingress; it never delays, buffers, loses, duplicates, reorders, or mutates peer-to-source bytes")
    public void discardContract() { harness.assertDiscardContract(); }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-{int} {string}")
    public void fixture(String path, int length, int bits, String sha) throws Exception {
        harness.assertFixture(path, length, bits, sha);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} require distinct exact durable acknowledgements and forbid degraded writes and fallback targets")
    public void policy(String topology, String policy, int n, int w) {
        harness.assertPolicy(topology, policy, n, w);
    }

    @Given("every peer proxy accept, connection preflight, direction activation, replica RPC, wait, direction release, retry, committed-state query, and teardown has a finite {int}-second deadline")
    public void deadline(int seconds) { harness.assertDeadline(seconds); }

    @Given("payload-free accepted-connection, closed-connection, direction-selected, direction-activated, direction-released, forwarding-refused, remote-attempt, acknowledgement-received, acknowledgement-reuse, below-W2-refused, proposed, submitted, committed, direct-query, and leaked-resource counters begin at zero")
    public void countersStartAtZero() { harness.assertCountersStartAtZero(); }

    @Given("all proxy routes {string}, {string}, and {string} forward bidirectionally")
    public void allForward(String a, String b, String c) { harness.assertAllRoutesForward(a, b, c); }

    @Given("operation {string} uses artifact {string} for bucket {string} and key {string}")
    public void operation(String operation, String artifact, String bucket, String key) {
        harness.configureOperation(operation, artifact, bucket, key);
    }

    @When("coordinator A writes the 134-byte fixture locally and streams it once directly to B and C through their real replica-data endpoints at {string} and {string}")
    public void prepareExplicit(String b, String c) throws Exception {
        harness.assertReplicaDataEndpoints("127.0.0.1:19901", b, c);
        harness.prepareExactCopies();
    }

    @When("coordinator A writes the 134-byte fixture locally and streams it once to B and C through their real replica-data endpoints")
    public void prepare() throws Exception { harness.prepareExactCopies(); }

    @When("coordinator A directly writes the {int}-byte fixture locally and streams it once to B and C through their real replica-data endpoints")
    public void prepareDirect(int length) throws Exception {
        require(length == 134, "fixture length differs");
        harness.prepareExactCopies();
    }

    @Then("the exact final artifacts at {string}, {string}, and {string} each have length {int} and the fixture SHA-{int}")
    public void artifacts(String a, String b, String c, int length, int bits) throws Exception {
        harness.assertExactArtifacts(a, b, c, length, bits);
    }

    @Then("the exact final artifacts at A, B, and C each have length {int} and the fixture SHA-{int}")
    public void artifactsAtNodes(int length, int bits) throws Exception {
        harness.assertExactArtifacts("A", "B", "C", length, bits);
    }

    @Then("exactly three distinct durable acknowledgements are accepted")
    public void acknowledgements() { harness.assertAcknowledgements(); }

    @Then("exactly three distinct current-epoch durable acknowledgements from A, B, and C are accepted for that operation and artifact")
    public void currentAcknowledgements() { harness.assertAcknowledgements(); }

    @When("the coordinator uses the direct client endpoint at {string} to compare-and-publish")
    public void publish(String endpoint) throws Exception {
        harness.assertDirectClientEndpoint(endpoint);
        harness.publishDirect();
    }

    @Then("the current leader replicates the committed reference to all three peer proxies and the direct peer quorum commits exactly one generation {int} naming A, B, and C")
    public void committed(int generation) throws Exception { harness.assertCommitted(generation); }

    @Then("every active voter's applied index converges to the same committed index without lag")
    public void converged() throws Exception { harness.assertAppliedIndexesConverged(); }

    @Then("counters report {int} direct remote replica-copy attempts, {int} remote copy successes, {int} accepted acknowledgements, {int} Ratis submission, {int} committed generation, and {int} discarded peer bytes")
    public void baselineCounters(int copies, int successes, int acknowledgements,
                                 int submissions, int commits, int discarded) {
        harness.assertBaselineCounters(copies, successes, acknowledgements,
                submissions, commits, discarded);
    }

    @Given("proxy ingress {string} is selected to discard all source-to-B opaque TCP peer-stream chunks from the first byte of every accepted connection, while A ingress {string} and C ingress {string} remain bidirectionally forwarding")
    public void isolateB(String b, String a, String c) throws Exception {
        harness.isolateFollowerB(b, a, c);
    }

    @Given("proxy ingresses {string} and {string} are selected to discard all source-to-B and source-to-C opaque peer-stream chunks from the first byte of every accepted connection, while A ingress {string} remains bidirectionally forwarding")
    public void isolateBC(String b, String c, String a) throws Exception {
        harness.isolateBC(b, c, a);
    }

    @Given("stable leader A is the confirmed current leader in a fixed three-voter term")
    public void confirmLeader() throws Exception { harness.assertStableLeaderA(); }

    @Then("Ratis majority A+C commits exactly one generation {int} naming the A, B, and C data locations through the direct peer quorum")
    public void majorityCommit(int generation) throws Exception {
        harness.assertMajorityCommit(generation);
    }

    @Then("B's applied index lags behind A and C because no peer-group request reached B through the blocked ingress")
    public void bLags() throws Exception { harness.assertBLags(); }

    @When("the coordinator restores proxy ingress {string} to bidirectional forwarding")
    public void restoreB(String ingress) throws Exception { harness.restoreB(ingress); }

    @Then("restoration alone creates no replica copy, acknowledgement, client attempt, submission, commit, reference, or generation")
    public void restorationNoAuthority() { harness.assertRestorationAloneNoAuthority(); }

    @When("ordinary peer catch-up replicates the committed index to B over the restored ingress")
    public void catchup() throws Exception { harness.awaitPeerCatchup(); }

    @Then("B's applied index converges to the exact committed index and reference without recopying any artifact bytes")
    public void bConverges() throws Exception { harness.assertAppliedIndexesConverged(); }

    @Then("counters report {int} accepted data acknowledgements, {int} Ratis submission, {int} committed generation, {int} selected blocked peer ingress, {int} peer catch-up convergence, and {int} duplicate artifact publications")
    public void followerCounters(int acknowledgements, int submissions, int commits,
                                 int selected, int catchup, int duplicates) {
        harness.assertFollowerCounters(acknowledgements, submissions, commits,
                selected, catchup, duplicates);
    }

    @Then("A may append the reference proposal locally but cannot commit or apply it within the {int}-second bounded observation window because the peer majority \\(B+C) is unreachable through the peer-group proxies")
    public void noCommitWithin(int seconds) throws Exception {
        harness.assertNotCommittedWithin(seconds);
    }

    @Then("the coordinator receives no success signal from Ratis within the bounded deadline")
    public void noSuccess() throws Exception { harness.assertCoordinatorNoSuccess(); }

    @Then("evidence captured by the committed-state query during the stable {int}-second observation records no committed generation or reference for that operation and artifact, even if a later step reports that captured observation")
    public void capturedStateAbsent(int seconds) {
        harness.assertCapturedCommittedStateAbsent(seconds);
    }

    @Then("the three exact artifacts remain present but non-authoritative and cannot be resolved through the object-reference query during the partition")
    public void nonAuthoritative() throws Exception { harness.assertArtifactsNonAuthoritative(); }

    @Then("the scenario does NOT assert that no proposal or submission reached A's voter, because the outcome of a local append with unreachable majority is inherently uncertain until majority is restored")
    public void uncertainBoundary() { harness.assertUncertainLocalAppendBoundary(); }

    @Given("the uncertain attempt of operation {string} and artifact {string} completed the B+C ingress isolation path with exact 134-byte artifacts at A, B, and C, their three accepted acknowledgements, no committed generation within the observation window, and no Ratis submission confirmed")
    public void uncertainAttempt(String operation, String artifact) throws Exception {
        harness.setupUncertainAttempt(operation, artifact);
    }

    @Given("every attempt-1 peer proxy connection, retry task, timer, and opaque chunk is cancelled or closed before restoration, and no proxy buffers bytes for later delivery")
    public void closeAttemptConnections() throws Exception { harness.closeAttemptConnections(); }

    @When("proxy ingresses {string} and {string} are restored to bidirectional forwarding")
    public void restoreBC(String b, String c) throws Exception { harness.restoreBC(b, c); }

    @Then("restoration itself grants no new data copy, acknowledgement, client retry, or independent publication authority")
    public void restorationItselfNoNewAuthority() throws Exception {
        harness.assertRestorationItselfNoNewAuthority();
    }

    @Then("if A already accepted the uncertain log entry, ordinary Ratis replication may carry that pending entry through the restored B and C peer paths and commit generation {int}")
    public void pendingReplicationMayCommit(int generation) throws Exception {
        harness.observePendingReplicationAfterRestore(generation);
    }

    @When("the coordinator resolves the committed state by querying the restored quorum")
    public void resolve() throws Exception { harness.resolveCommittedState(); }

    @Then("if generation {int} is already committed, the committed result exists and the operation is already authoritative")
    public void committedIfResolved(int generation) { harness.assertCommittedIfResolved(generation); }

    @When("the coordinator executes one exact same-operation retry with the same operation, artifact, acknowledgement identities, topology epoch, and policy epoch")
    public void retry() throws Exception { harness.retrySameOperation(); }

    @Then("whether the original command completed on restoration or the retry completes it, the retry returns exactly one generation {int} with the same reference naming A, B, and C")
    public void retryGeneration(int generation) { harness.assertRetryGeneration(generation); }

    @Then("zero recopy of artifact bytes occurs, no generation {int} is created, and at most one authoritative generation exists for that operation")
    public void noRecopy(int generation) throws Exception {
        harness.assertNoRecopyAndOneAuthority(generation);
    }

    @Then("counters report exactly {int} committed generation from original pending replication or retry completion, {int} second or duplicate submissions caused by restoration or proxy buffering, {int} proxy-buffer-derived authority, {int} duplicate artifact publications, and {int} duplicate accepted acknowledgements")
    public void retryCounters(int committedGenerations,
                              int restorationOrProxyDuplicateSubmissions,
                              int proxyBufferDerivedAuthority,
                              int duplicatePublications,
                              int duplicateAcknowledgements) {
        harness.assertRetryCounters(committedGenerations,
                restorationOrProxyDuplicateSubmissions, proxyBufferDerivedAuthority,
                duplicatePublications, duplicateAcknowledgements);
    }

    @Given("every target-ingress control key fixes one experiment ID, peer ID, proxy ingress, direct peer endpoint, source-to-peer direction, and client attempt before activation")
    public void controlKey() { harness.assertControlKeyContract(); }

    @Given("the three proxy listeners accept only a finite configured connection count, each connection owns two direction pumps, each pump retains at most one opaque TCP stream chunk of at most {int} bytes, and sockets, channels, tasks, timers, queued work, and executor threads have explicit finite limits")
    public void resourceBounds(int bytes) { harness.assertResourceBounds(bytes); }

    @When("identical activation, discard, forwarding, restoration, cancellation, and close commands are repeated, reordered, or concurrently observed for the same control key")
    public void idempotentControls() throws Exception { harness.exerciseIdempotentControls(); }

    @Then("each first state transition occurs and increments its counter exactly once and every repeated identical command returns the first outcome without another route transition, client attempt, request, acknowledgement, submission, or commit")
    public void transitionsOnce() { harness.assertFirstTransitionsOnly(); }

    @Then("a conflicting experiment, peer ID, endpoint, direction, expired deadline, closed connection, or unknown control fails closed without selecting a wildcard, other peer, opposite direction, earlier connection, later connection, or modulo replacement")
    public void conflictsFailClosed() { harness.assertConflictsFailClosed(); }

    @Then("proxy counters distinguish accepted and closed connections, active forwarding and discard routes, opaque chunks and bytes forwarded or discarded, route restorations, maximum retained chunks, and owned resources without inferring packet, TLS, Ratis, Raft, request, response, command, submission, or commit semantics")
    public void proxyCounters() { harness.assertProxyCounterBoundary(); }

    @Then("bounded evidence contains only stable control identifiers, endpoint and direction identifiers, finite timestamps or durations, terminal reason codes, and numeric counters, with no opaque byte excerpt, plaintext, Ratis content, bucket, object key, filesystem path, header, credential, certificate, key, secret, or free-form exception text")
    public void redactedEvidence() { harness.assertEvidenceRedacted(); }

    @When("any experiment succeeds, fails, expires, is cancelled, or closes")
    public void closeExperiment() { harness.closeExperiment(); }

    @Then("every route restores to forwarding and every retained chunk, accepted or connecting socket, channel, listener, client, task, timer, queued item, executor, executor thread, and operation-owned handle closes within {int} seconds")
    public void closedWithin(int seconds) { harness.assertClosedWithin(seconds); }

    @Then("terminal counters report {int} active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, or leaked resources and cannot manufacture data, acknowledgement, quorum, publication, or retry authority")
    public void terminalCounters(int zero) { harness.assertTerminalCounters(zero); }

    @Given("REQ-CLUSTER-041, REQ-CLUSTER-042, REQ-CLUSTER-043, and REQ-CLUSTER-044 retain their established fixed A\\/B\\/C validation modes and status")
    public void priorSlices() { harness.assertPriorSlices(); }

    @When("the REQ-CLUSTER-045 peer-group proxy ingress controls and observations are available and validated")
    public void controlsValidated() {
        harness.assertValidationMode("fixed A/B/C custom test-source Ratis acceptance harness"
                        + " with production state machine, codec, group ID, UUID-bound mTLS, and snapshot;"
                        + " test-only TLS-transparent peer-group TCP proxies; finite payload-free counters;"
                        + " and committed-state inspection", "REQ-CLUSTER-045");
    }

    @Then("REQ-CLUSTER-041 retains independent control-voter and replica-data-server lifecycles, exact retry, quorum publication, and committed-state behavior unchanged")
    public void req041() { harness.assertReq041(); }

    @Then("REQ-CLUSTER-042 retains receiver-observed delay, declared-offset substitution, duplicate sink presentation, manual demand, deadline fencing, and default compatibility unchanged")
    public void req042() { harness.assertReq042(); }

    @Then("REQ-CLUSTER-043 retains only its TLS-transparent directional replica-data stream-loss behavior on A-to-B and A-to-C data routes unchanged")
    public void req043() { harness.assertReq043(); }

    @Then("REQ-CLUSTER-044 preserves the coordinator-only Ratis client-ingress boundary with peer198\\/client197\\/proxy298 semantics unchanged")
    public void req044() { harness.assertReq044(); }

    @Then("REQ-CLUSTER-045 preserves the peer-group proxy boundary with proxy308\\/peer198\\/client197\\/admin196 semantics; peer transport carries election and heartbeat messages but the stable 1-second window does not validate elections, stale leaders, or long partition outcomes")
    public void peerBoundary() { harness.assertPeerBoundary(); }

    @Then("its proxies remain test-only opaque TCP acceptance-harness resources with no production startup, configuration, S3, Admin, public gRPC, storage-engine object, membership, durability, quorum, or publication authority")
    public void testOnly() { harness.assertTestOnlyBoundary(); }

    @Then("target-wide ingress is peer-scoped rather than source-specific pair isolation; REQ-CLUSTER-045 is not a source-specific pair-loss scenario")
    public void peerScoped() { harness.assertExcludedScope(); }

    @Then("this RED peer-ingress slice excludes leader isolation, long partition, message delay or reorder or duplication, split brain, duplicate live node identity, dynamic membership, scale, readiness, or production availability")
    public void excluded() { harness.assertExcludedScope(); }

    @Then("REQ-CLUSTER-018 remains {string} for broad partition semantics, REQ-CLUSTER-017 and EP-10 remain {string}, and no peer-ingress result claims generalized partition tolerance or production readiness")
    public void broadBoundary(String broad, String partial) {
        harness.assertBroadBoundary(broad, partial);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
