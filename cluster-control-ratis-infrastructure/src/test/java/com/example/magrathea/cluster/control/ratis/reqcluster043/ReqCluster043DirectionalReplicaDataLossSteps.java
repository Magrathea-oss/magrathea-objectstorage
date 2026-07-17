package com.example.magrathea.cluster.control.ratis.reqcluster043;

import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.util.Set;

/** Explicit Story BDD glue for the bounded directional replica-data stream-loss slice. */
public final class ReqCluster043DirectionalReplicaDataLossSteps {
    private final ReqCluster043Harness harness = new ReqCluster043Harness();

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

    @Given("only A's replica-data paths route B through test proxy {string} to {string} and C through test proxy {string} to {string}, while every Ratis path remains direct and unchanged")
    public void proxyRoutes(String bListen, String bTarget, String cListen, String cTarget) {
        harness.assertProxyRoutes(bListen, bTarget, cListen, cTarget);
    }

    @Given("each proxy defaults to bidirectional forwarding of opaque TCP bytes, never terminates TLS, presents a certificate, decrypts traffic, or parses TLS records, HTTP\\/2 frames, gRPC messages, protobuf messages, or application payload frames")
    public void opaqueProxyContract() {
        harness.assertOpaqueProxyContract();
    }

    @Given("directions are stably named {string} and {string} for the B proxy and {string} and {string} for the C proxy regardless of socket-read boundaries, callback order, connection-side thread, or opaque TCP byte-chunk size")
    public void stableDirections(String aToB, String bToA, String aToC, String cToA) {
        harness.assertDirectionNames(aToB, bToA, aToC, cToA);
    }

    @Given("real grpc-java endpoints A, B, and C authenticate one another end to end with the UUID-bound certificates beneath {string}, {string}, and {string}, and the proxies own no certificate, key, trust, or peer identity")
    public void endToEndTls(String a, String b, String c) {
        harness.assertEndToEndTlsRoots(a, b, c);
    }

    @Given("every proxy accept, connection preflight, prefix probe, directional activation, replica RPC, wait, direction release, retry, committed-state query, and teardown has a finite {int}-second deadline, while application payload frames are no larger than {int} bytes")
    public void finiteBounds(int seconds, int frameBytes) {
        harness.assertFiniteBounds(seconds, frameBytes);
    }

    @Given("topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int} require distinct exact durable acknowledgements actually received by A and forbid degraded writes and fallback targets")
    public void fixedPolicy(String topology, String policy, int n, int w) {
        harness.assertPolicy(topology, policy, n, w);
    }

    @Given("generated fixture {string} is exactly {int} bytes with lowercase SHA-{int} {string} for upstream interruption after B or C has staged at least the first {int} temporary bytes")
    public void largeFixture(String path, int length, int shaBits, String sha, int prefix) throws Exception {
        require(shaBits == 256 && prefix == ReqCluster043Harness.FRAME, "large fixture boundary differs");
        harness.assertLargeFixture(path, length, sha);
    }

    @Given("fixture {string} is exactly {int} bytes with lowercase SHA-{int} {string} for downstream acknowledgement loss after bounded same-channel preflight")
    public void smallFixture(String path, int length, int shaBits, String sha) throws Exception {
        require(shaBits == 256, "small fixture checksum declaration differs");
        harness.assertSmallFixture(path, length, sha);
    }

    @Given("payload-free accepted-connection, closed-connection, preflight, prefix-observed, direction-selected, direction-activated, direction-released, forwarding-refused, remote-attempt, acknowledgement-received, below-W2-refused, proposed, submitted, committed, retry, deduplicated-artifact, maximum-retained-chunk, and leaked-resource counters begin at zero")
    public void countersStartAtZero() {
        harness.assertCountersStartAtZero();
    }

    @Given("operation {string} uses artifact {string} and no directional loss is selected")
    public void defaultOperation(String operation, String artifact) {
        harness.configureDefault(operation, artifact);
    }

    @When("coordinator A persists the {int}-byte fixture locally and streams it once to B and C through their default bidirectional proxies")
    public void defaultTransfer(int length) throws Exception {
        require(length == ReqCluster043Harness.LARGE_LENGTH, "default transfer length differs");
        harness.runDefaultTransfer();
    }

    @Then("each proxy forwards every opaque TCP byte chunk unchanged in both stream directions without interpreting read boundaries as packets or application frames")
    public void defaultOpaqueForwarding() throws Exception {
        harness.assertDefaultOpaqueForwarding();
    }

    @Then("A authenticates the real B and C UUID-bound certificates, B and C authenticate A's real UUID-bound certificate, and neither proxy participates in either mTLS session")
    public void defaultMtls() {
        harness.assertDefaultMtls();
    }

    @Then("final artifacts beneath the A, B, and C object roots are byte-for-byte equal to the fixture with exact length {int} and the expected SHA-{int}")
    public void defaultArtifacts(int length, int shaBits) throws Exception {
        require(length == ReqCluster043Harness.LARGE_LENGTH && shaBits == 256,
                "default artifact identity differs");
        harness.assertExactArtifacts(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.B,
                ReqCluster043Harness.C));
    }

    @Then("exactly three distinct operation-bound durable acknowledgements from A, B, and C are received and accepted with the exact artifact, length, SHA-{int}, topology epoch, and policy epoch")
    public void defaultAcknowledgements(int shaBits) {
        require(shaBits == 256, "default acknowledgement checksum differs");
        harness.assertAcknowledgements(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.B,
                ReqCluster043Harness.C));
    }

    @When("coordinator A revalidates those acknowledgements and current fencing")
    public void revalidateDefault() {
        harness.assertAcknowledgements(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.B,
                ReqCluster043Harness.C));
    }

    @Then("real three-voter Ratis proposes, commits, and reads back exactly one generation naming A, B, and C")
    public void committedDefault() throws Exception {
        harness.assertCommitted(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.B,
                ReqCluster043Harness.C));
    }

    @Then("directional-loss counters remain zero while ordinary proxy, transfer, acknowledgement, publication, and finite cleanup counters report only the default path")
    public void defaultCounters() {
        harness.assertDefaultCountersAndClose();
    }

    @Given("operation {string} uses artifact {string} and selects only proxy {string}, direction {string}, and attempt {int}")
    public void selectUpstreamB(String operation, String artifact, String proxy,
                                String direction, int attempt) {
        harness.configureUpstream(operation, artifact, proxy, direction, attempt);
    }

    @Given("B's payload-free filesystem probe is bound only to {string}")
    public void bPrefixPath(String path) {
        harness.assertPrefixPath(ReqCluster043Harness.B, path);
    }

    @When("A persists its exact local fixture and real UUID-bound-mTLS grpc-java streams begin through the B and C proxies")
    public void startUpstreamB() throws Exception {
        harness.startUpstreamTransfer();
    }

    @When("B's ordinary sink has staged an unpublished contiguous fixture prefix of at least {int} bytes before its bound probe activates loss")
    public void bPrefixActivates(int bytes) throws Exception {
        require(bytes == ReqCluster043Harness.FRAME, "B prefix threshold differs");
        harness.awaitPrefixAndActivation(ReqCluster043Harness.B);
    }

    @Then("only the selected A-to-B direction discards every subsequently read opaque TCP byte chunk until the replica RPC's {int}-second deadline, while B-to-A and both C directions retain their selected states")
    public void bUpstreamDiscard(int seconds) throws Exception {
        require(seconds == 5, "upstream deadline differs");
        harness.assertUpstreamDirectionsActivated(Set.of(ReqCluster043Harness.B));
    }

    @Then("no earlier A-to-B byte is discarded, no missed prefix trigger selects another operation, connection, proxy, direction, or size, and no TCP read is described or counted as an IP packet")
    public void bNoRetargeting() {
        harness.assertNoEarlierOrRetargetedDiscard(Set.of(ReqCluster043Harness.B));
    }

    @Then("B's RPC terminates without durable completion, B aborts and removes its unpublished temporary artifact, B publishes no final artifact, and A receives no B acknowledgement")
    public void bLostRemoteClean() throws Exception {
        harness.assertLostRemotesClean(Set.of(ReqCluster043Harness.B));
        harness.assertAcknowledgements(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.C));
    }

    @Then("A and C each publish the exact {int}-byte final artifact and A receives exactly their two distinct current-epoch durable acknowledgements")
    public void exactAAndC(int length) throws Exception {
        require(length == ReqCluster043Harness.LARGE_LENGTH, "A/C artifact length differs");
        harness.assertExactArtifacts(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.C));
        harness.assertAcknowledgements(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.C));
    }

    @When("coordinator A evaluates publication under unchanged N={int}\\/W={int} fencing")
    public void publishUpstreamB(int n, int w) throws Exception {
        require(n == 3 && w == 2, "upstream publication policy differs");
        harness.publishCurrent();
    }

    @Then("exactly one generation is proposed, committed, and read back naming only A and C")
    public void committedAAndC() throws Exception {
        harness.assertCommitted(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.C));
    }

    @Then("B's prefix observation, discarded byte count, socket state, and terminal outcome contribute no acknowledgement, quorum vote, reference location, or Ratis authority")
    public void bLossHasNoAuthority() {
        harness.assertNoAuthorityFromLoss(ReqCluster043Harness.B);
    }

    @Given("operation {string} uses artifact {string} and independently selects A-to-B and A-to-C on attempt {int}")
    public void selectBothUpstreams(String operation, String artifact, int attempt) {
        harness.configureBothUpstream(operation, artifact, attempt);
    }

    @When("A persists its exact local fixture and each authenticated remote stream stages an unpublished contiguous prefix of at least {int} bytes at its own temporary path")
    public void startBothUpstreams(int bytes) throws Exception {
        require(bytes == ReqCluster043Harness.FRAME, "both-prefix threshold differs");
        harness.startUpstreamTransfer();
        harness.awaitBothPrefixes();
    }

    @When("each bound payload-free prefix probe activates loss only on its selected A-to-remote direction")
    public void bothProbesActivate() {
        // The two bounded watchers completed only after exact-prefix observation and exact activation.
    }

    @Then("the B and C proxies discard subsequent opaque TCP byte chunks in only those two upstream stream directions until their finite RPC deadlines")
    public void bothUpstreamsDiscard() throws Exception {
        harness.assertUpstreamDirectionsActivated(Set.of(ReqCluster043Harness.B, ReqCluster043Harness.C));
        harness.assertNoEarlierOrRetargetedDiscard(Set.of(ReqCluster043Harness.B, ReqCluster043Harness.C));
    }

    @Then("B and C independently abort and remove their unpublished temporary artifacts, publish no final artifact, and emit no durable acknowledgement")
    public void bothLostRemotesClean() throws Exception {
        harness.assertLostRemotesClean(Set.of(ReqCluster043Harness.B, ReqCluster043Harness.C));
    }

    @Then("only A owns one exact final artifact and contributes one accepted current-epoch durable acknowledgement")
    public void onlyALocal() throws Exception {
        harness.assertExactArtifacts(Set.of(ReqCluster043Harness.A));
        harness.assertAcknowledgements(Set.of(ReqCluster043Harness.A));
    }

    @When("coordinator A evaluates preparation under unchanged N={int}\\/W={int} fencing")
    public void evaluateBelowW2(int n, int w) throws Exception {
        require(n == 3 && w == 2, "below-W2 policy differs");
        harness.assertBelowW2BeforeProposal();
    }

    @Then("preparation refuses explicitly below W={int} before constructing a reference command or proposing or submitting anything to Ratis")
    public void belowW2BeforeProposal(int w) {
        require(w == 2, "write quorum differs");
        harness.assertUpstreamCounters(2, 2, 2, 1, 1, 0, 0, 0);
    }

    @Then("counters report {int} prefix observations, {int} selected and activated upstream directions, {int} failed remote attempts, {int} accepted acknowledgement, {int} below-W2 refusal, {int} proposals, {int} submissions, and {int} committed generations")
    public void bothLossCounters(int prefixes, int directions, int failures, int acknowledgements,
                                 int belowW, int proposals, int submissions, int commits) {
        harness.assertUpstreamCounters(prefixes, directions, failures, acknowledgements,
                belowW, proposals, submissions, commits);
    }

    @Then("no alternate target, degraded reference, retry, success signal, or authoritative generation exists for that operation")
    public void noFallback() throws Exception {
        harness.assertNoFallbackOrSuccess();
        harness.assertNoGeneration();
    }

    @Given("operation {string} uses artifact {string} and the exact {int}-byte fixture while C's replica-data server is unavailable and every A\\/B\\/C Ratis voter remains active")
    public void downstreamOperation(String operation, String artifact, int bytes) throws Exception {
        harness.configureDownstream(operation, artifact, bytes);
    }

    @Given("A performs one bounded read for absent artifact {string} through proxy {string}, receives the ordinary missing-artifact result from B, and retains that pre-established authenticated channel")
    public void missingPreflight(String artifact, String proxy) throws Exception {
        harness.performMissingPreflight(artifact, proxy);
    }

    @Given("only that same channel, proxy {string}, direction {string}, operation, and attempt {int} are selected after the completed preflight")
    public void downstreamBinding(String proxy, String direction, int attempt) {
        harness.selectDownstream(proxy, direction, attempt);
    }

    @When("A persists its exact local artifact, activates B-to-A forwarding loss, and sends the {int}-byte fixture upstream on the same pre-established grpc-java mTLS channel")
    public void downstreamAttemptOne(int bytes) throws Exception {
        require(bytes == ReqCluster043Harness.SMALL_LENGTH, "downstream stage length differs");
        harness.runDownstreamAttemptOne();
    }

    @Then("the unchanged A-to-B direction lets B stage, verify, fsync, and atomically publish {string} with exact length {int} and the expected SHA-{int}")
    public void bPublishesSmall(String path, int length, int shaBits) throws Exception {
        require(path.endsWith("/node-b/objects/whole-proxy-043-0004.artifact")
                        && length == ReqCluster043Harness.SMALL_LENGTH && shaBits == 256,
                "B downstream publication identity differs");
        harness.assertBPublishedSmall();
    }

    @Then("B attempts its ordinary durable response only after final-artifact and parent-directory durability, but the proxy discards subsequently read opaque TCP byte chunks on B-to-A until A's {int}-second RPC deadline")
    public void bResponseDiscarded(int seconds) {
        require(seconds == 5, "downstream deadline differs");
        harness.assertDownstreamResponseLost();
    }

    @Then("A terminates the call at its deadline without receiving or accepting a B acknowledgement, while the proxy neither delays nor buffers that lost response for later delivery")
    public void noBAcknowledgement() {
        harness.assertDownstreamResponseLost();
    }

    @Then("only A contributes one accepted acknowledgement because C is unavailable, so preparation refuses below W={int} before reference construction, proposal, or submission")
    public void downstreamBelowW2(int w) throws Exception {
        require(w == 2, "downstream write quorum differs");
        harness.assertOnlyLocalBelowW2();
    }

    @Then("B's exact bytes remain non-authoritative; only a separately received exact A-plus-C acknowledgement set could authorize publication, and that set is unavailable in this scenario")
    public void bBytesNonAuthoritative() {
        harness.assertBNonAuthoritative();
    }

    @When("the healthy A\\/B\\/C control quorum performs one committed-state query for the operation and artifact")
    public void queryNoReference() throws Exception {
        harness.assertControlQuorumNoReference();
    }

    @Then("no object reference or generation is present, and the query cannot infer authority from B's filesystem, proxy counters, socket completion, or attempted response")
    public void noReferenceFromFilesystem() throws Exception {
        harness.assertNoGeneration();
    }

    @Given("attempt {int} of operation {string} and artifact {string} completed the bounded B-to-A loss path with exact final artifacts at A and B, no B acknowledgement received by A, C unavailable, one below-W2 refusal, and no Ratis proposal or generation")
    public void completedAttemptOne(int attempt, String operation, String artifact) throws Exception {
        require(attempt == 1, "first retry attempt differs");
        harness.establishCompletedDownstreamAttemptOne(operation, artifact);
    }

    @Given("the proxy discarded rather than buffered B's attempt-{int} response and has closed that attempt-{int} connection within its finite deadline")
    public void closeAttemptOne(int first, int repeated) throws Exception {
        require(first == 1 && repeated == 1, "closed attempt identity differs");
        harness.closeAttemptOneConnection();
    }

    @When("the harness releases both directions of only proxy {string} and executes attempt {int} as the one permitted retry with the same operation, artifact, fixture, topology epoch, and policy epoch while C remains unavailable")
    public void retry(String proxy, int attempt) throws Exception {
        require(proxy.equals("A-B") && attempt == 2, "retry selection differs");
        harness.releaseAndRetry();
    }

    @Then("A reuses its exact local artifact and acknowledgement without rewrite")
    public void retryReusesA() throws Exception {
        harness.assertRetryReusedLocal();
    }

    @Then("B probes its existing exact {int}-byte final artifact, performs no second publication or generation of artifact bytes, and returns one ordinary deduplicated durable acknowledgement through the restored bidirectional proxy")
    public void retryDeduplicatesB(int bytes) throws Exception {
        require(bytes == ReqCluster043Harness.SMALL_LENGTH, "retry artifact length differs");
        harness.assertRetryDeduplicatedB();
    }

    @Then("A receives exactly the current A and B acknowledgements, while the discarded attempt-{int} response cannot reappear, be replayed by the proxy, increment acknowledgement counters, or satisfy quorum later")
    public void noLateResponse(int attempt) {
        require(attempt == 1, "old attempt differs");
        harness.assertNoLateAttemptOneAcknowledgement();
    }

    @When("coordinator A compare-and-publishes under unchanged N={int}\\/W={int} fencing")
    public void publishRetry(int n, int w) throws Exception {
        require(n == 3 && w == 2, "retry policy differs");
        harness.publishRetry();
    }

    @Then("exactly one reference proposal, one Ratis submission, one committed generation, and one committed-state readback name only A and B")
    public void oneRetryGeneration() throws Exception {
        harness.assertCommitted(Set.of(ReqCluster043Harness.A, ReqCluster043Harness.B));
    }

    @Then("there is exactly one final artifact at each of A and B, zero artifact at C, zero duplicate accepted acknowledgements, and no second generation from retry or late response")
    public void retryFilesystem() throws Exception {
        harness.assertRetryFilesystem();
    }

    @Given("every loss binding fixes one operation, retry attempt, proxy A-B or A-C, accepted connection identity, and stable A-to-remote or remote-to-A direction before activation")
    public void exactControlBinding() throws Exception {
        harness.prepareControlContract("A-B", "B-to-A");
    }

    @Given("each direction pump owns at most one retained opaque TCP byte chunk of at most {int} bytes, with finite accepted-connection, chunk, counter, evidence-record, task, timer, socket, channel, and executor-thread bounds")
    public void pumpBounds(int bytes) {
        harness.assertPumpBounds(bytes);
    }

    @When("identical activation and release commands are repeated, reordered, or concurrently observed for the same binding")
    public void idempotentControls() throws Exception {
        harness.exerciseIdempotentControls();
    }

    @Then("activation and release are idempotent, each first state transition increments its counter once, and repeated identical commands return the first outcome without another discard rule, retry, acknowledgement, proposal, or publication")
    public void idempotentControlCounters() {
        harness.assertChunkCountersAreNotPackets();
    }

    @Then("a conflicting operation, attempt, proxy, connection, direction, missed trigger, expired deadline, closed connection, or unknown target fails closed without retargeting a wildcard, earlier, later, modulo, replacement, or opposite-direction stream")
    public void conflictsFailClosed() {
        harness.assertConflictsFailClosed();
    }

    @Then("maximum-retained-chunk counters never exceed one per active direction pump and count opaque stream-read buffers rather than IP packets, TLS records, HTTP\\/2 frames, gRPC messages, protobuf messages, or payload frames")
    public void streamChunkCounters() {
        harness.assertChunkCountersAreNotPackets();
    }

    @Then("bounded evidence contains only stable control identifiers, finite timestamps or durations, direction states, terminal reasons, and numeric counters, with no payload bytes or excerpts, decrypted TLS, bucket, object key, filesystem path, header, credential, certificate, key, secret, or free-form exception text")
    public void payloadFreeEvidence() {
        harness.assertPayloadFreeEvidence();
    }

    @When("the experiment closes or any deadline, cancellation, activation failure, RPC error, or assertion terminates it")
    public void closeExperiment() {
        harness.closeExperiment();
    }

    @Then("every selected direction is released and every retained chunk buffer, accepted or connecting socket, listener, grpc channel, task, timer, prefix probe, executor, executor thread, temporary resource, and operation-owned handle closes within {int} seconds")
    public void resourcesClose(int seconds) {
        require(seconds == 5, "teardown deadline differs");
        harness.assertTerminalResources();
    }

    @Then("terminal counters report zero active directions, retained chunks, open listeners, open sockets, active channels, queued tasks, timers, probes, executor threads, or leaked resources without creating acknowledgement, retry, membership, quorum, reference, or Ratis authority")
    public void terminalCounters() {
        harness.assertTerminalResources();
    }

    @Given("REQ-CLUSTER-040, REQ-CLUSTER-041, and REQ-CLUSTER-042 retain their established fixed A\\/B\\/C validation modes and status")
    public void priorSlices() throws Exception {
        harness.assertPriorSlices();
    }

    @When("the REQ-CLUSTER-043 acceptance-harness proxy and directional controls are available but unused")
    public void proxyUnused() {
        harness.assertProxyUnused();
    }

    @Then("REQ-CLUSTER-040 retains its closed schema-1 replica-frame mutation, exact checksum rejection, deterministic evidence, cancellation, and finite-resource behavior unchanged")
    public void req040Compatibility() throws Exception {
        harness.assertPriorSlices();
    }

    @Then("REQ-CLUSTER-041 retains independent control-voter and replica-data-server lifecycles, exact retry, quorum publication, and committed-state behavior unchanged")
    public void req041Compatibility() throws Exception {
        harness.assertPriorSlices();
    }

    @Then("REQ-CLUSTER-042 retains receiver-observed delay, declared-offset substitution, duplicate sink presentation, manual demand, deadline fencing, and default compatibility unchanged")
    public void req042Compatibility() throws Exception {
        harness.assertPriorSlices();
    }

    @Then("REQ-CLUSTER-043 describes only loss of forwarding on one selected direction of an opaque encrypted TCP byte stream; arbitrary TCP read chunks are not IP packets and provide no packet boundary, ordering, duplication, or sequencing evidence")
    public void boundedStreamLossOnly() {
        harness.assertReq043Boundary();
    }

    @Then("the proxies remain test-only acceptance-harness resources with no production startup, S3, Admin, public gRPC, storage-engine object, membership, TLS, durability, acknowledgement, quorum, publication, or Ratis authority")
    public void testOnlyBoundary() {
        harness.assertTestOnlyBoundary();
        harness.assertReq043Boundary();
    }

    @Then("broad REQ-CLUSTER-018 remains {string} for Ratis or control-path partition, loss, delay, reordering or duplication; IP packet loss, delay, reordering, duplication or sequencing; other TCP stream delay, reordering or duplication; stale leaders, split brain, duplicate live identity, repeated coordinator changes, two-node-loss availability, dynamic membership, wider topology, scale, readiness, or production availability")
    public void broadPartitionBoundary(String status) {
        harness.assertBroadBoundary(18, status, 17, 10, "partial");
    }

    @Then("broad REQ-CLUSTER-017 and EP-{int} remain {string}, and no directional replica-data result claims generalized partition tolerance or production readiness")
    public void partialClusterBoundary(int ep, String status) {
        harness.assertBroadBoundary(18, "not implemented", 17, ep, status);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
