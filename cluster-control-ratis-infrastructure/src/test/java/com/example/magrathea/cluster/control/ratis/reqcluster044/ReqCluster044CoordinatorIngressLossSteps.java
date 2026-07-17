package com.example.magrathea.cluster.control.ratis.reqcluster044;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Explicit Story BDD glue for bounded coordinator-only Ratis client-ingress loss. */
public final class ReqCluster044CoordinatorIngressLossSteps {
    private final ReqCluster044Harness harness = new ReqCluster044Harness();

    @Before
    public void startScenario() throws Exception {
        harness.reset();
    }

    @After
    public void stopScenario() {
        harness.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        harness.assertValidationMode(mode, requirement);
    }

    @Given("clean nodes A, B, and C use the stable UUIDs, control and replica addresses, identity, Ratis, object, temporary, and runtime roots from {string}")
    public void fixedNodes(String source) throws Exception {
        harness.assertFixedConfiguration(source);
    }

    @Given("the coordinator-only Ratis client-ingress routes are:")
    public void ingressRoutes(DataTable table) {
        harness.assertIngressRoutes(table.asMaps());
    }

    @Given("the coordinator's alternate Ratis client group preserves the fixed group identity, peer IDs, UUID-bound mTLS parameters, retry policy, codec, and direct peer, server, and admin addresses while replacing only its three client-ingress addresses with the proxy ingresses")
    public void alternateClientGroup() {
        harness.assertAlternateClientGroup();
    }

    @Given("every A\\/B\\/C voter stays active and every election, heartbeat, log replication, snapshot, and other voter-to-voter path remains direct on the unchanged Ratis endpoints without traversing a proxy")
    public void directPeerPaths() throws Exception {
        harness.assertDirectPeerPaths();
    }

    @Given("coordinator A writes its local filesystem artifact directly and streams replica bytes directly to B at {string} and C at {string} through real grpc-java UUID-bound mTLS without traversing a Ratis ingress proxy")
    public void directReplicaData(String b, String c) {
        harness.assertDirectReplicaData(b, c);
    }

    @Given("each ingress proxy forwards both directions by default, owns no certificate or peer identity, and never terminates TLS or parses TLS records, Ratis requests, redirects, replies, commands, or payloads")
    public void opaqueProxyContract() {
        harness.assertOpaqueProxyContract();
    }

    @Given("a selected ingress control may only discard arbitrary coordinator-to-voter opaque TCP stream chunks from the first byte of its bound connection before those bytes reach the direct client target; it never delays, buffers, loses, duplicates, reorders, or mutates voter-to-coordinator bytes")
    public void discardContract() {
        harness.assertDiscardContract();
    }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-{int} {string}")
    public void fixture(String path, int length, int shaBits, String sha) throws Exception {
        harness.assertFixture(path, length, shaBits, sha);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} require distinct exact durable acknowledgements and forbid degraded writes and fallback targets")
    public void policy(String topology, String policy, int n, int w) {
        harness.assertPolicy(topology, policy, n, w);
    }

    @Given("every leadership observation, proxy transition, replica RPC, coordinator client attempt, redirect outcome, wait, direct committed-state query, retry, cancellation, and teardown has a finite {int}-second deadline")
    public void deadline(int seconds) {
        harness.assertDeadline(seconds);
    }

    @Given("payload-free route-selected, route-activated, route-restored, accepted-connection, closed-connection, forwarded-chunk, discarded-chunk, forwarded-byte, discarded-byte, replica-copy, acknowledgement, acknowledgement-reuse, client-attempt, redirect-observed, leader-unreachable, submitted, committed, direct-query, and leaked-resource counters begin at zero")
    public void countersStartAtZero() {
        harness.assertCountersStartAtZero();
    }

    @Given("experiment {string} leaves coordinator ingress routes {string}, {string}, and {string} forwarding bidirectionally")
    public void forwardingExperiment(String experiment, String a, String b, String c) {
        harness.forwardingExperiment(experiment, a, b, c);
    }

    @Given("operation {string} uses artifact {string} for bucket {string} and key {string}")
    public void operation(String operation, String artifact, String bucket, String key) {
        harness.configureOperation(operation, artifact, bucket, key);
    }

    @When("coordinator A writes the fixture locally and streams it once directly to B and C through their real replica-data endpoints")
    public void prepareThroughDirectData() throws Exception {
        harness.prepareExactCopies();
    }

    @Then("the exact final artifacts at {string}, {string}, and {string} each have length {int} and the fixture SHA-{int}")
    public void exactArtifacts(String a, String b, String c, int length, int shaBits) throws Exception {
        harness.assertExactArtifacts(a, b, c, length, shaBits);
    }

    @Then("exactly three distinct current-epoch durable acknowledgements from A, B, and C are accepted for that operation and artifact")
    public void acknowledgements() {
        harness.assertAcknowledgements();
    }

    @When("the coordinator routes one compare-and-publish operation through its proxy-addressed Ratis client group")
    public void routedPublish() throws Exception {
        harness.publishRouted();
    }

    @Then("the current leader uses the unchanged direct A\\/B\\/C peer quorum to commit exactly one generation {int} reference naming A, B, and C")
    public void committed(int generation) throws Exception {
        harness.assertCommitted(generation);
    }

    @Then("one routed committed-state readback returns that exact operation, artifact, generation, acknowledgement set, topology epoch, and policy epoch")
    public void routedReadback() throws Exception {
        harness.routedReadback();
        harness.assertReadback();
    }

    @Then("counters report {int} direct remote replica-copy attempts, {int} remote copy successes, {int} accepted acknowledgements, {int} Ratis submission, {int} committed generation, {int} committed-state readback, {int} discarded bytes, and {int} leaked resources")
    public void baselineCounters(int copies, int successes, int acknowledgements, int submissions,
                                 int commits, int readbacks, int discarded, int leaked) {
        harness.assertBaselineCounters(copies, successes, acknowledgements, submissions,
                commits, readbacks, discarded, leaked);
    }

    @Given("experiment {string} binds coordinator-to-voter discard from the first byte on proxy routes {string}, {string}, and {string}")
    public void allDiscardExperiment(String experiment, String a, String b, String c) {
        harness.allDiscardExperiment(experiment, a, b, c);
    }

    @When("coordinator A directly creates the exact A, B, and C filesystem artifacts and receives their three exact durable acknowledgements")
    public void prepareExactCopies() throws Exception {
        harness.prepareExactCopies();
    }

    @Then("each final artifact has length {int} and the fixture SHA-{int} and no Ratis ingress control changes, rejects, or upgrades any acknowledgement")
    public void ingressDoesNotAffectAcknowledgements(int length, int shaBits) throws Exception {
        harness.assertIngressDidNotAffectAcknowledgements(length, shaBits);
    }

    @When("the coordinator makes one bounded compare-and-publish attempt through its proxy-addressed Ratis client group")
    public void boundedFailedPublish() throws Exception {
        harness.publishRoutedExpectFailure();
    }

    @Then("every accepted coordinator connection discards its opaque coordinator-to-voter chunks before any TLS handshake or Ratis request bytes reach the bound client target")
    public void discardedBeforeVoterReceipt() {
        harness.assertDiscardedBeforeVoterReceipt();
    }

    @Then("the client attempt fails within {int} seconds with no voter-accepted reference command, Ratis submission, committed generation, reference, or success signal")
    public void failedWithoutAuthority(int seconds) {
        harness.assertFailedWithoutAuthority(seconds);
    }

    @Then("proxy connection state and discarded byte counts provide no claim about TLS records, requests, commands, voters, submissions, or commits")
    public void opaqueProxyEvidence() {
        harness.assertProxyEvidenceOpaque();
    }

    @When("the failed client attempt and all its connections are terminal and a separate direct committed-state inspector queries the healthy quorum")
    public void directQueryAfterFailure() throws Exception {
        harness.directQueryAbsent();
    }

    @Then("the authoritative query proves that operation {string}, artifact {string}, and any generation for them are absent")
    public void authoritativeAbsence(String operation, String artifact) {
        harness.assertAbsent(operation, artifact);
    }

    @Then("counters report {int} selected and activated discard routes, {int} accepted data acknowledgements, {int} failed coordinator client attempt, {int} Ratis submissions, {int} committed generations, and {int} direct committed-state query")
    public void allDiscardCounters(int selected, int acknowledgements, int failed,
                                   int submissions, int commits, int directQueries) {
        harness.assertAllDiscardCounters(selected, acknowledgements, failed,
                submissions, commits, directQueries);
    }

    @Given("bounded direct leadership inspection identifies A at {string} as the current leader and B at {string} as the selected current nonleader in the same stable term")
    public void leaderAndNonLeader(String a, String b) throws Exception {
        harness.assertLeaderAndNonLeader(a, b);
    }

    @Given("experiment {string} forwards only B ingress {string} bidirectionally while coordinator-to-voter ingress on A at {string} and C at {string} discards from the first byte")
    public void nonLeaderOnly(String experiment, String b, String a, String c) {
        harness.nonLeaderOnlyExperiment(experiment, b, a, c);
    }

    @Given("operation {string} has exact {int}-byte A, B, and C artifacts and three accepted durable acknowledgements for artifact {string}")
    public void preparedNonLeaderOperation(String operation, int length, String artifact) throws Exception {
        harness.configurePreparedOperation(operation, length, artifact);
    }

    @When("the bounded coordinator client attempt reaches B through the only forwarding ingress")
    public void reachNonLeader() throws Exception {
        harness.reachSelectedNonLeader();
    }

    @Then("the ordinary Ratis client protocol boundary observes B's nonleader outcome and redirect identifying current leader A")
    public void redirectToA() {
        harness.assertRedirectToA();
    }

    @When("the client adapter follows that leader identity through A's configured proxy ingress")
    public void followRedirect() throws Exception {
        harness.followRedirectToBlockedLeader();
    }

    @Then("A's selected coordinator-to-voter direction discards opaque stream chunks before TLS or request bytes reach A and the adapter reports the indicated leader unreachable within {int} seconds")
    public void leaderUnreachable(int seconds) {
        harness.assertLeaderUnreachable(seconds);
    }

    @Then("no object-reference state mutation, Ratis submission, committed generation, reference, success signal, or retry outside that bounded client attempt occurs")
    public void noMutationOrRetry() throws Exception {
        harness.assertNoMutationOrRetry();
    }

    @Then("a direct committed-state query proves the operation and artifact absent while the direct A\\/B\\/C peer quorum remains healthy and unchanged")
    public void absentAndHealthyQuorum() throws Exception {
        harness.assertAbsentAndHealthyDirectQuorum();
    }

    @Then("only the client adapter records the nonleader and leader-unreachable protocol outcomes; proxy evidence records only endpoint, direction, connection state, and opaque forwarded or discarded byte counts and never claims to observe a redirect payload")
    public void redirectEvidenceBoundary() {
        harness.assertRedirectEvidenceBoundary();
    }

    @Given("bounded direct leadership inspection identifies A at {string} as the current leader in a stable three-voter term")
    public void currentLeaderA(String a) throws Exception {
        harness.assertLeader(a);
    }

    @Given("experiment {string} forwards only A ingress {string} bidirectionally while coordinator-to-voter ingress on B at {string} and C at {string} discards from the first byte")
    public void leaderOnly(String experiment, String a, String b, String c) {
        harness.leaderOnlyExperiment(experiment, a, b, c);
    }

    @Given("operation {string} uses artifact {string} with exact A, B, and C filesystem copies and their three distinct durable acknowledgements")
    public void preparedLeaderOperation(String operation, String artifact) throws Exception {
        harness.configurePreparedOperation(operation, artifact);
    }

    @When("the coordinator compare-and-publishes through A's forwarding proxy ingress")
    public void publishThroughLeader() throws Exception {
        harness.publishRouted();
    }

    @Then("A accepts exactly one reference command and replicates it to B and C only over the unchanged direct voter-to-voter paths")
    public void leaderAcceptedOneCommand() throws Exception {
        harness.assertLeaderAcceptedOneCommand();
    }

    @Then("the healthy direct peer majority commits and applies exactly one generation {int} reference naming A, B, and C despite B and C being unreachable only through coordinator client ingress")
    public void directMajorityCommit(int generation) throws Exception {
        harness.assertDirectMajorityCommit(generation);
    }

    @Then("direct committed-state inspection of the fixed group reads back the same generation from quorum state")
    public void directReadback() throws Exception {
        harness.directReadback();
        harness.assertReadback();
    }

    @Then("peer-group inspection reports the unchanged three UUID peer IDs, {int} active voters, direct peer endpoints {string}, {string}, and {string}, and no peer connection through a proxy")
    public void peerGroup(int voters, String a, String b, String c) {
        harness.assertPeerGroup(voters, a, b, c);
    }

    @Then("counters report {int} accepted data acknowledgements, {int} coordinator client attempt, {int} Ratis submission, {int} committed generation, {int} direct readback, {int} selected blocked client ingresses, and {int} peer-quorum failures")
    public void leaderOnlyCounters(int acknowledgements, int attempts, int submissions,
                                   int commits, int readbacks, int blocked, int quorumFailures) {
        harness.assertLeaderOnlyCounters(acknowledgements, attempts, submissions,
                commits, readbacks, blocked, quorumFailures);
    }

    @Given("attempt {int} of operation {string} and artifact {string} completed the all-ingress-discard path with exact {int}-byte artifacts at A, B, and C, their three accepted acknowledgements, no voter-accepted request, no Ratis submission, and no generation")
    public void failedRetrySetup(int attempt, String operation, String artifact, int length) throws Exception {
        harness.setupFailedRetry(attempt, operation, artifact, length);
    }

    @Given("every attempt-{int} client connection, retry task, timer, and opaque chunk is cancelled or closed before restoration, and no proxy buffers bytes for later delivery")
    public void failedAttemptTerminal(int attempt) throws Exception {
        harness.assertAttemptTerminal(attempt);
    }

    @When("experiment {string} idempotently restores all three coordinator ingress routes to bidirectional forwarding")
    public void restoreAll(String experiment) {
        harness.restoreAll(experiment);
    }

    @Then("restoration alone creates no replica copy, acknowledgement, client attempt, request, submission, retry, commit, reference, or success authority")
    public void restoreNoAuthority() throws Exception {
        harness.assertRestoreNoAuthority();
    }

    @When("attempt {int} executes as the one permitted retry with the exact same operation, artifact, acknowledgement identities, topology epoch, and policy epoch")
    public void retrySameOperation(int attempt) throws Exception {
        harness.retrySameOperation(attempt);
    }

    @Then("A, B, and C reuse their exact final artifacts and durable acknowledgements without another filesystem publication or grpc-java replica transfer")
    public void noRecopy() throws Exception {
        harness.assertNoRecopyOnRetry();
    }

    @Then("compare-and-publish makes at most one Ratis submission and commits and reads back exactly one generation {int} naming A, B, and C")
    public void retryCommitted(int generation) throws Exception {
        harness.assertRetryCommitted(generation);
    }

    @Then("the terminal attempt-{int} client and discarded bytes cannot later reach a voter, submit a command, produce a response, increment an acknowledgement, or create another generation after restoration")
    public void noLateAttempt(int attempt) throws Exception {
        harness.assertNoLateAttempt(attempt);
    }

    @Then("counters report {int} coordinator client attempts, {int} failed pre-request attempt, {int} same-operation retry, {int} retry replica-copy attempts, {int} reused acknowledgements, {int} Ratis submission, {int} committed generation, {int} late attempt-{int} submissions, and {int} duplicate generations")
    public void retryCounters(int attempts, int failed, int retries, int retryCopies,
                              int reusedAcks, int submissions, int commits,
                              int lateSubmissions, int lateAttempt, int duplicates) {
        harness.assertRetryCounters(attempts, failed, retries, retryCopies, reusedAcks,
                submissions, commits, lateSubmissions, lateAttempt, duplicates);
    }

    @Given("each control key fixes one experiment ID, operation ID, client attempt, peer ID, proxy ingress, direct peer endpoint, and coordinator-to-voter or voter-to-coordinator direction before activation")
    public void controlKeyContract() {
        harness.assertControlKeyContract();
    }

    @Given("the three listeners accept only a finite configured connection count, each connection owns two direction pumps, each pump retains at most one opaque TCP stream chunk of at most {int} bytes, and sockets, channels, tasks, timers, queued work, and executor threads have explicit finite limits")
    public void resourceBounds(int bytes) {
        harness.assertResourceBounds(bytes);
    }

    @When("identical activation, discard, forwarding, restoration, cancellation, and close commands are repeated, reordered, or concurrently observed for the same control key")
    public void idempotentControls() {
        harness.exerciseIdempotentControls();
    }

    @Then("each first state transition occurs and increments its counter exactly once and every repeated identical command returns the first outcome without another route transition, client attempt, request, acknowledgement, submission, or commit")
    public void firstTransitionsOnly() {
        harness.assertFirstTransitionsOnly();
    }

    @Then("a conflicting experiment, operation, attempt, peer ID, endpoint, direction, expired deadline, closed connection, or unknown control fails closed without selecting a wildcard, other peer, opposite direction, earlier connection, later connection, or modulo replacement")
    public void conflictsFailClosed() {
        harness.assertConflictsFailClosed();
    }

    @Then("proxy counters distinguish accepted and closed connections, active forwarding and discard routes, opaque chunks and bytes forwarded or discarded, route restorations, maximum retained chunks, and owned resources without inferring packet, TLS, Ratis, redirect, request, response, command, submission, or commit semantics")
    public void proxyCounterBoundary() {
        harness.assertProxyCountersSemanticBoundary();
    }

    @Then("bounded evidence contains only stable control identifiers, endpoint and direction identifiers, finite timestamps or durations, terminal reason codes, and numeric counters, with no opaque byte excerpt, plaintext, Ratis content, bucket, object key, filesystem path, header, credential, certificate, key, secret, or free-form exception text")
    public void redactedEvidence() {
        harness.assertEvidenceRedacted();
    }

    @When("any experiment succeeds, fails, expires, is cancelled, or closes")
    public void closeExperiment() {
        harness.closeExperiment();
    }

    @Then("every route restores to forwarding and every retained chunk, accepted or connecting socket, channel, listener, client, task, timer, queued item, executor, executor thread, and operation-owned handle closes within {int} seconds")
    public void closedWithin(int seconds) {
        harness.assertClosedWithin(seconds);
    }

    @Then("terminal counters report {int} active controls, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, clients, executor threads, or leaked resources and cannot manufacture data, acknowledgement, quorum, publication, or retry authority")
    public void terminalCounters(int zero) {
        harness.assertTerminalCounters(zero);
    }

    @Given("REQ-CLUSTER-041, REQ-CLUSTER-042, and REQ-CLUSTER-043 retain their established fixed A\\/B\\/C validation modes and status")
    public void priorSlices() {
        harness.assertPriorSlices(41, 42, 43);
    }

    @When("the REQ-CLUSTER-044 alternate coordinator client group, ingress proxies, controls, and observations are available and validated through GREEN test runs")
    public void alternateHarnessValidated() {
        harness.assertAlternateHarnessUnused(44);
    }

    @Then("REQ-CLUSTER-041 retains independent control-voter and replica-data-server lifecycles, exact retry, quorum publication, and committed-state behavior unchanged")
    public void req041Compatibility() {
        harness.assertReq041Compatibility(41);
    }

    @Then("REQ-CLUSTER-042 retains receiver-observed delay, declared-offset substitution, duplicate sink presentation, manual demand, deadline fencing, and default compatibility unchanged")
    public void req042Compatibility() {
        harness.assertReq042Compatibility(42);
    }

    @Then("REQ-CLUSTER-043 retains only its TLS-transparent directional replica-data stream-loss behavior on A-to-B and A-to-C data routes unchanged")
    public void req043Compatibility() {
        harness.assertReq043Compatibility(43);
    }

    @Then("REQ-CLUSTER-044 preserves the coordinator-only Ratis client-ingress boundary with peer198\\/client197\\/proxy298 semantics; all voter processes, direct peer routes \\(19801\\/19802\\/19803\\), client targets \\(19701\\/19702\\/19703\\), proxy ingresses \\(29801\\/29802\\/29803\\), peer IDs, group identity, UUID-bound mTLS, replica-data routes, topology epoch, policy epoch, and N=3\\/W=2 authority remain unchanged")
    public void req044Boundary() {
        harness.assertReq044Boundary(44, 3, 2);
    }

    @Then("its proxies remain test-only opaque TCP acceptance-harness resources with no production startup, configuration, S3, Admin, public gRPC, storage-engine object, membership, durability, quorum, or publication authority")
    public void testOnlyBoundary() {
        harness.assertTestOnlyBoundary();
    }

    @Then("this GREEN coordinator-ingress slice is not a Ratis peer partition, quorum loss, voter stop, response-loss or uncertain-commit case, stale-leader case, forced election, split brain, duplicate live identity, repeated coordinator change, dynamic membership, TCP or IP delay, reordering or duplication, wider topology, scale, readiness, or production availability")
    public void excludedScope() {
        harness.assertExcludedScope();
    }

    @Then("broad REQ-CLUSTER-018 remains {string}, broad REQ-CLUSTER-017 and EP-10 remain {string}, and no coordinator-ingress result claims generalized partition tolerance or production readiness")
    public void broadBoundary(String broadStatus, String partialStatus) {
        harness.assertBroadBoundary(18, broadStatus, 17, 10, partialStatus);
    }
}
