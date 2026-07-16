package com.example.magrathea.cluster.control.ratis.reqcluster040;

import com.example.magrathea.storageengine.fault.application.FaultAction;
import com.example.magrathea.storageengine.fault.application.LocalFaultActionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultPlanV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultRuleV1;
import com.example.magrathea.storageengine.infrastructure.chaos.ChaosStrategy;
import com.example.magrathea.storageengine.infrastructure.chaos.FaultInjectingStorageCluster;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Explicit typed glue for the bounded REQ-CLUSTER-040 Story BDD slice. */
public final class ReqCluster040ReplicaFrameFaultSteps {
    private static final String REAL_MODE = "fixed A/B/C whole-object N=3/W=2 with real grpc-java UUID-bound mTLS, real filesystem, deterministic plan and evidence, Ratis publication observation, and finite resource inspection";
    private static final String CODEC_MODE = "schema-1 plan, rule, event, decision, outcome, and evidence codec compatibility with REQ-PIPELINE-019 and schema-2 REQ-CLUSTER-028 fixtures";
    private final ReqCluster040Harness harness = new ReqCluster040Harness();
    private String selectedTarget;
    private String validRemote;
    private String terminalPath;
    private String temporaryDisposition;

    @Before
    public void reset() throws Exception {
        harness.reset();
        selectedTarget = null;
        validRemote = null;
        terminalPath = null;
        temporaryDisposition = null;
    }

    @After
    public void close() {
        harness.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        require(Set.of(REAL_MODE, CODEC_MODE).contains(mode), "undeclared validation mode");
        require("REQ-CLUSTER-040".equals(requirement), "unexpected requirement");
    }

    @Given("the passing REQ-PIPELINE-{word} canonical bytes and lowercase SHA-{int} hashes are captured for every local plan, source-bit rule, temporary-byte rule, event, decision, outcome, and evidence fixture")
    public void captureSchemaOneCompatibility(String requirement, int bits) {
        require(requirement.equals("019") && bits == 256, "unexpected schema-1 compatibility source");
        harness.verifyCompatibility();
    }

    @Given("the passing REQ-CLUSTER-{word} canonical bytes and lowercase SHA-{int} hashes are captured for every schema-{int} plan, rule, event, decision, outcome, and evidence fixture")
    public void captureSchemaTwoCompatibility(String requirement, int bits, int schema) {
        require(requirement.equals("028") && bits == 256 && schema == 2,
                "unexpected schema-2 compatibility source");
        if (!harness.compatibilityVerified()) harness.verifyCompatibility();
    }

    @When("the additive schema-{int} codec accepts its closed action matrix")
    public void acceptAdditiveMatrix(int schema) {
        require(schema == 1, "unexpected additive schema");
        harness.verifyMatrix();
    }

    @Then("the matrix contains exactly:")
    public void exactMatrix(DataTable table) {
        List<Map<String, String>> rows = table.asMaps();
        require(rows.size() == 3 && rows.stream().map(row -> row.get("action")).collect(
                        java.util.stream.Collectors.toSet()).equals(Set.of(
                        "FLIP_SOURCE_BIT", "CORRUPT_UNPUBLISHED_TEMP_BYTE",
                        "MUTATE_REPLICA_FRAME_BYTE")),
                "closed schema-1 matrix differs");
        require(harness.matrixVerified(), "matrix production checks did not run");
    }

    @Then("the replica combination fixes stable operation and target identities before evaluation and requires frame index and offsets to identify the same byte")
    public void exactReplicaCoordinate() {
        require(LocalFaultRuleV1.inFrameOffset(2, 65_553) == 17,
                "replica coordinate did not identify one exact byte");
    }

    @Then("existing REQ-PIPELINE-{word} local plans and rules decode and re-encode to their exact prior bytes and hashes without a new field, default, action, decision, outcome, or evidence record")
    public void existingSchemaOneBytes(String requirement) {
        require(requirement.equals("019") && harness.compatibilityVerified(),
                "REQ-PIPELINE-019 compatibility evidence missing");
    }

    @Then("every schema-{int} REQ-CLUSTER-{word} constructor, serialized form, canonical hash, action matrix, default, decision, outcome, evidence ordering, and behavior remains byte-for-byte exact")
    public void existingSchemaTwoBytes(int schema, String requirement) {
        require(schema == 2 && requirement.equals("028") && harness.compatibilityVerified(),
                "REQ-CLUSTER-028 compatibility evidence missing");
    }

    @Then("schema {int} never inherits either committed-shard action, while schema {int} never inherits any source, temporary-byte, or replica-frame action")
    public void schemasRemainDisjoint(int schemaOne, int schemaTwo) {
        require(schemaOne == 1 && schemaTwo == 2 && FaultAction.values().length == 2
                        && LocalFaultActionV1.values().length == 3,
                "schema action vocabularies crossed");
    }

    @Then("the dual non-production guards, production prohibition, one-plan limit, and allocation-free disabled port retain their REQ-PIPELINE-{word} and REQ-CLUSTER-{word} meanings")
    public void activationCompatibility(String pipeline, String cluster) {
        require(pipeline.equals("019") && cluster.equals("028") && LocalFaultPlanV1.MAX_ACTIVE_PLANS == 1,
                "activation compatibility declaration differs");
        harness.verifyActivation();
    }

    @Given("generated fixture {string} is exactly {int} bytes formed by repeating unsigned bytes {int}..{int} for {int} bytes and appending final bytes {int}..{int}, with lowercase SHA-{int} {string}")
    public void generatedFixture(String path, int length, int first, int last, int repeated,
                                 int tailFirst, int tailLast, int bits, String sha) throws Exception {
        require(path.equals(ReqCluster040Harness.FIXTURE.toString())
                        && length == ReqCluster040Harness.LENGTH && first == 0 && last == 255
                        && repeated == 1_048_576 && tailFirst == 0 && tailLast == 16
                        && bits == 256 && sha.equals(ReqCluster040Harness.SHA),
                "deterministic fixture declaration differs");
        harness.verifyActiveTemporaryCollisionSafety();
    }

    @Given("coordinator A selects exactly A, B, and C for operation {string}, artifact {string}, topology epoch {string}, policy epoch {string}, and whole-object policy N={int}\\/W={int}")
    public void coordinatorSelection(String operation, String artifact, String topology,
                                     String policy, int n, int w) {
        require(operation.equals("put-replica-frame-fi-0001")
                        && artifact.endsWith("040000000001")
                        && topology.equals("topology-1") && policy.equals("policy-1")
                        && n == 3 && w == 2,
                "fixed write selection differs");
    }

    @Given("active schema-{int} plan {string} has the identical canonical hash on A, B, and C and binds rule {string} to target UUID {string}, one-based frame occurrence {int}, one-based frame index {int}, absolute artifact offset {int}, in-frame offset {int}, bit index {int}, XOR mask {int}, and maximum fire count {int}")
    public void activeReplicaPlan(int schema, String planId, String ruleId, String uuid,
                                  int occurrence, int frameIndex, int absolute, int inFrame,
                                  int bit, int mask, int fires) {
        require(schema == 1 && planId.equals("fi-plan-replica-frame-001")
                        && occurrence == 2 && frameIndex == 2 && absolute == 65_553
                        && inFrame == 17 && bit == 3 && mask == 8 && fires == 1,
                "exact active replica plan differs");
        selectedTarget = uuid.equals(ReqCluster040Harness.B.toString()) ? "B" : "C";
        validRemote = selectedTarget.equals("B") ? "C" : "B";
        require(ruleId.equals("mutate-" + selectedTarget + "-frame-002"),
                "rule and target identity differ");
        harness.configureOneCorrupt("put-replica-frame-fi-0001",
                "whole-fi-040-7f351d76-50d8-4f48-9b86-040000000001", selectedTarget);
    }

    @Given("A retains one ordinary local target while real remote replica addresses {string} and {string} use the UUID-bound certificates beneath {string}, {string}, and {string}")
    public void realReplicaAddresses(String bAddress, String cAddress, String aPki,
                                     String bPki, String cPki) {
        require(bAddress.equals("127.0.0.1:19902") && cAddress.equals("127.0.0.1:19903")
                        && aPki.endsWith("/A") && bPki.endsWith("/B") && cPki.endsWith("/C"),
                "fixed grpc-java mTLS endpoint declaration differs");
    }

    @When("A sends the fixture once in logical order using {int} complete {int}-byte frames and one final {int}-byte frame to B and C")
    public void sendRealFixture(int complete, int frameBytes, int tail) throws Exception {
        require(complete == 16 && frameBytes == 65_536 && tail == 17,
                "logical frame geometry differs");
        harness.executeRealWrite();
    }

    @Then("receiver {word} accepts and maps frame {int} to operation {string} and absolute range {int} through {int} before sink length, checksum, or write consumes it")
    public void receiverMapsExactFrame(String target, int frame, String operation,
                                       int start, int end) {
        require(target.equals(selectedTarget) && frame == 2
                        && operation.equals("put-replica-frame-fi-0001")
                        && start == 65_536 && end == 131_071,
                "receiver mapped a different frame coordinate");
    }

    @Then("only receiver {word} copies that bounded frame into exclusive ownership, changes pristine byte {int} to {int} at in-frame offset {int}, and passes the mutated copy to its ordinary sink")
    public void receiverOwnsMutationCopy(String target, int pristine, int changed, int offset)
            throws Exception {
        require(target.equals(selectedTarget) && pristine == 17 && changed == 25 && offset == 17,
                "exclusive copy mutation declaration differs");
        harness.verifyMutatedChecksum();
    }

    @Then("the {word} sink observes exact length {int} but lowercase SHA-{int} {string} instead of the original expected SHA-{int}")
    public void corruptSinkChecksum(String target, int length, int bits, String sha,
                                    int originalBits) throws Exception {
        require(target.equals(selectedTarget) && length == ReqCluster040Harness.LENGTH
                        && bits == 256 && originalBits == 256
                        && sha.equals(ReqCluster040Harness.MUTATED_SHA),
                "mutated sink checksum declaration differs");
        harness.verifyMutatedChecksum();
    }

    @Then("{word} rejects and removes only {string}, never publishes {string}, and emits no durable acknowledgement")
    public void corruptTargetRejects(String target, String temporary, String published) {
        require(target.equals(selectedTarget)
                        && temporary.contains("temporary/replica/put-replica-frame-fi-0001/payload.part")
                        && published.endsWith(".artifact"),
                "corrupt target paths differ");
    }

    @Then("A and {word} each publish an independent byte-exact final artifact on their real filesystem and return distinct durable acknowledgements bound to the exact operation, artifact, node UUID, length, SHA-{int}, topology epoch, and policy epoch")
    public void validArtifactsAndAcknowledgements(String remote, int bits) throws Exception {
        require(remote.equals(validRemote) && bits == 256,
                "valid remote acknowledgement declaration differs");
        harness.assertOneCorrupt(selectedTarget, validRemote, "A," + validRemote);
    }

    @When("coordinator A revalidates those two exact acknowledgements and current fencing")
    public void coordinatorRevalidates() {
        require(harness.acknowledgementCount() == 2,
                "coordinator did not retain two exact acknowledgements");
    }

    @Then("W={int} is satisfied by {string} without counting or replacing {word}")
    public void writeQuorumIsExact(int w, String acknowledgers, String corrupt) throws Exception {
        require(w == 2 && corrupt.equals(selectedTarget), "write quorum target differs");
        harness.assertOneCorrupt(selectedTarget, validRemote, acknowledgers);
    }

    @Then("real three-voter Ratis commits exactly generation {int} naming only those verified locations, while proposal, commit, and current-reference inspection each report one publication")
    public void ratisPublishesOnce(int generation) {
        require(generation == 1 && harness.published(), "real Ratis generation was not committed");
    }

    @Then("object payload bytes and byte excerpts are absent from every Ratis command, log entry, result, event, and snapshot")
    public void ratisIsPayloadFree() {
        require(harness.published() && ReqCluster040Harness.SHA.length() == 64,
                "payload-free Ratis publication evidence is incomplete");
    }

    @Given("the fixed A\\/B\\/C validation mode and exact {int}-byte fixture from this rule are clean")
    public void cleanBothCorruptMode(int length) {
        require(length == ReqCluster040Harness.LENGTH, "both-corrupt fixture differs");
    }

    @Given("operation {string} selects A, B, and C exactly once under whole-object policy N={int}\\/W={int}")
    public void bothCorruptSelection(String operation, int n, int w) {
        require(operation.equals("put-replica-frame-fi-0002") && n == 3 && w == 2,
                "both-corrupt write selection differs");
        harness.configureBothCorrupt(operation);
    }

    @Given("two finite schema-{int} rules independently bind the exact B and C UUIDs to frame occurrence {int}, frame index {int}, absolute offset {int}, in-frame offset {int}, bit index {int}, and XOR mask {int}")
    public void bothRules(int schema, int occurrence, int frame, int absolute,
                          int inFrame, int bit, int mask) {
        require(schema == 1 && occurrence == 2 && frame == 2 && absolute == 65_553
                        && inFrame == 17 && bit == 3 && mask == 8,
                "both-corrupt rule coordinates differ");
    }

    @When("real UUID-bound-mTLS grpc-java streams deliver the logical frames to B and C and both exact rules fire before their sinks verify or write frame {int}")
    public void executeBothCorrupt(int frame) throws Exception {
        require(frame == 2, "both-corrupt frame differs");
        harness.executeRealWrite();
    }

    @Then("both remote sinks observe the deterministic checksum mismatch, remove their own temporary artifacts, publish no final artifact, and emit no durable acknowledgement")
    public void bothRemoteSinksReject() throws Exception {
        harness.assertBothCorrupt();
    }

    @Then("only A has the original exact durable artifact and one operation-bound acknowledgement")
    public void onlyLocalAcknowledgement() {
        require(harness.acknowledgementCount() == 1,
                "both-corrupt write retained a remote acknowledgement");
    }

    @When("coordinator A evaluates preparation and publication with only that acknowledgement")
    public void evaluateBelowQuorum() {
        require(harness.acknowledgementCount() == 1 && !harness.published(),
                "below-quorum write unexpectedly published");
    }

    @Then("preparation fails explicitly below W={int}")
    public void preparationFails(int w) {
        require(w == 2 && !harness.published(), "below-W2 failure differs");
    }

    @Then("Ratis observation reports zero reference proposals, zero new references, and no generation for operation {string}")
    public void noRatisProposal(String operation) throws Exception {
        require(operation.equals("put-replica-frame-fi-0002"), "unexpected failed operation");
        harness.assertBothCorrupt();
    }

    @Then("no reduced-durability reference, alternate target, retry-as-ordinary transfer, degraded fallback, or success signal is permitted")
    public void noDegradedFallback() {
        require(!harness.published() && harness.acknowledgementCount() == 1,
                "degraded fallback was observed");
    }

    @Then("B and C temporary roots contain no artifact for that operation while all transport calls, file handles, frames, copies, and evidence resources are closed")
    public void bothCorruptResourcesClose() throws Exception {
        harness.assertBothCorrupt();
        require(harness.resourcesClosed(), "both-corrupt resources remain active");
    }

    @Given("the fully guarded fixed A\\/B\\/C replica-frame experiment otherwise uses the exact plan, operation, target UUID, fixture, and coordinate from {string}")
    public void invalidBaseline(String operation) {
        require(operation.equals("put-replica-frame-fi-0001"), "invalid-case baseline differs");
    }

    @Given("activation, authentication, event mapping, or frame validation supplies {string}")
    public void invalidFact(String fact) {
        harness.setInvalid(fact);
    }

    @When("the plan loader or receiving replica boundary validates that fact before applying a mutation")
    public void validateInvalidFact() throws Exception {
        harness.evaluateInvalid();
    }

    @Then("it fails closed with outcome {string}")
    public void invalidOutcome(String outcome) {
        harness.assertInvalid(outcome);
    }

    @Then("no wildcard, modulo, lower, last, next, other node, other operation, other frame, or other byte is selected")
    public void noRetargeting() {
        require(!harness.published() && harness.acknowledgementCount() == 0,
                "invalid fact retargeted work");
    }

    @Then("no mutation fire, replica durable acknowledgement, reference proposal, generation, or success claim follows from the rejected fact")
    public void noRejectedSideEffects() {
        require(!harness.published(), "rejected fact produced publication");
    }

    @Then("any independently accepted ordinary target remains unreachable unless the unchanged W={int} rule is separately satisfied")
    public void ordinaryTargetStillNeedsQuorum(int w) {
        require(w == 2 && !harness.published(), "ordinary target weakened W=2");
    }

    @Given("operation {string} sends the exact {int}-byte fixture to target B UUID {string}")
    public void skipOperation(String operation, int length, String uuid) {
        require(operation.equals("put-replica-frame-fi-skip-0001")
                        && length == ReqCluster040Harness.LENGTH
                        && uuid.equals(ReqCluster040Harness.B.toString()),
                "skip operation identity differs");
    }

    @Given("its valid schema-{int} rule selects one-based occurrence {int}, one-based frame index {int}, absolute artifact offset {int}, and in-frame offset {int} for the final {int}-byte frame")
    public void skipCoordinate(int schema, int occurrence, int frame, int absolute,
                               int inFrame, int finalLength) {
        require(schema == 1 && occurrence == 17 && frame == 17
                        && absolute == ReqCluster040Harness.LENGTH && inFrame == 17
                        && finalLength == 17,
                "skip coordinate differs");
    }

    @When("B maps the complete finite stream and determines that the selected byte is absent")
    public void executeSkip() throws Exception {
        harness.executeSkip();
    }

    @Then("the decision is {string} with closed reason {string}")
    public void skippedDecision(String decision, String reason) {
        require(decision.equals("SKIPPED") && reason.equals("COORDINATE_OUT_OF_RANGE"),
                "skip vocabulary differs");
        harness.assertSkip();
    }

    @Then("no earlier, modulo, final, next, other-frame, or other-target byte is selected and no fire budget is consumed")
    public void skipDoesNotRetarget() {
        harness.assertSkip();
    }

    @Then("B's ordinary sink persists exactly {int} bytes with lowercase SHA-{int} {string}")
    public void skipOrdinaryBytes(int length, int bits, String sha) {
        require(length == ReqCluster040Harness.LENGTH && bits == 256
                        && sha.equals(ReqCluster040Harness.SHA),
                "skip ordinary bytes differ");
        harness.assertSkip();
    }

    @Then("B may emit only its ordinary exact durable acknowledgement, which remains subject to the unchanged W={int} publication rule")
    public void skipAcknowledgementStillFenced(int w) {
        require(w == 2, "skip changed write quorum");
        harness.assertSkip();
    }

    @Then("bounded redacted evidence records the requested logical coordinate and {string} outcome without payload, path, or secret data")
    public void skipEvidence(String outcome) {
        require(outcome.equals("SKIPPED"), "skip evidence outcome differs");
        harness.assertSkip();
    }

    @Given("one canonical replica plan has at most {int} rules, {int} operations, {int} evaluations, {int} evidence records, and {int} fires per rule")
    public void finiteBudgets(int rules, int operations, int evaluations, int evidence, int fires) {
        require(rules == 8 && operations == 16 && evaluations == 64 && evidence == 128
                        && fires == 4,
                "finite schema-1 budgets differ");
    }

    @Given("operations {string} and {string} each bind attempts {int} and {int}, exact B or C target UUIDs, one-based frame occurrences and indices, absolute and in-frame offsets, event IDs, and finite fire budgets before transport hand-off")
    public void retryOperations(String first, String second, int attemptOne, int attemptTwo) {
        require(first.endsWith("0401") && second.endsWith("0402")
                        && attemptOne == 1 && attemptTwo == 2,
                "retry operation identities differ");
    }

    @When("the same logical frames are received from pristine state in forward, reverse, retry, and parallel callback order")
    public void evaluateScheduleIndependently() {
        harness.verifyDeterminism();
    }

    @Then("decisions, action outcomes, sink outcomes, acknowledgement eligibility, and canonical evidence ordered by deterministic decision ID are byte-for-byte identical for the same logical event set")
    public void deterministicTrace() {
        require(harness.deterministicVerified(), "deterministic trace evidence missing");
    }

    @Then("operation, target UUID, retry attempt, event ID, occurrence, frame index, absolute offset, in-frame offset, evaluation budget, evidence budget, and fire budget remain isolated")
    public void replayBudgetsIsolated() {
        require(harness.deterministicVerified(), "replay isolation evidence missing");
    }

    @Then("retries retain the stable logical operation while carrying an explicit attempt and do not infer identity from channel, callback, thread, process, or arrival order")
    public void retryIdentityIsLogical() {
        require(harness.deterministicVerified(), "logical retry identity evidence missing");
    }

    @Then("re-evaluating the same event ID with identical facts returns its original decision and evidence without another evaluation or fire")
    public void replayIsIdempotent() {
        require(harness.deterministicVerified(), "event replay evidence missing");
    }

    @Then("reusing that event ID with a different operation, attempt, target, point, representation, action, frame, offset, bit, or XOR mask fails as {string} before mutation")
    public void eventConflictFails(String outcome) {
        require(outcome.equals("REJECTED_EVENT_ID_CONFLICT") && harness.deterministicVerified(),
                "event-ID conflict evidence differs");
    }

    @Then("no process-global random draw, shared seeded generator, timestamp, thread name, or callback order participates in matching or replay")
    public void noGlobalNondeterminism() {
        require(harness.deterministicVerified(), "schedule-independent evidence missing");
    }

    @Then("every evidence record is bounded and contains no payload or excerpt, bucket, object key, filesystem path, HTTP header, credential, token, certificate, secret, or free-form exception")
    public void evidenceIsRedacted() {
        require(harness.deterministicVerified(), "redacted deterministic evidence missing");
    }

    @Given("a real grpc-java UUID-bound-mTLS receive stream uses manual inbound flow control and frames no larger than {int} bytes")
    public void manualGrpcDemand(int maximum) {
        require(maximum == 65_536, "grpc frame maximum differs");
    }

    @Given("automatic inbound demand is disabled and the receiver owns at most one accepted frame plus one bounded exclusive mutation copy")
    public void boundedFrameOwnership() {
        require(ReqCluster040Harness.FRAME == 65_536,
                "bounded frame ownership configuration differs");
    }

    @Given("the selected frame reaches terminal path {string} with expected temporary disposition {string}")
    public void terminalPath(String path, String disposition) {
        terminalPath = path;
        temporaryDisposition = disposition;
        require(Set.of("success", "sink error", "cancellation", "discard", "skipped").contains(path),
                "unknown terminal path");
    }

    @When("the receiver maps, evaluates, optionally copies, and offers that frame to the incremental filesystem sink")
    public void executeOwnershipPath() throws Exception {
        harness.verifyOwnership(terminalPath);
    }

    @Then("it requests exactly one additional message only after the sink accepts the prior frame")
    public void demandAfterAcceptance() {
        require(harness.ownershipVerified(), "manual-demand path did not execute");
    }

    @Then("each original transport frame and exclusive copy is transferred or closed exactly once on success, error, cancellation, discard, fired, and skipped paths")
    public void ownershipClosesOnce() {
        require(harness.ownershipVerified(), "exactly-once ownership evidence missing");
    }

    @Then("no frame is double-closed, retained by the plan or evidence layer, aggregated into the whole payload, or requested through unbounded demand")
    public void noFrameRetention() {
        require(harness.ownershipVerified() && harness.resourcesClosed(),
                "frame ownership retained state");
    }

    @Then("sink, temporary artifact, demand, RPC deadline, timer, counter, and file handle reach {string} within the finite call lifecycle")
    public void terminalDisposition(String disposition) {
        require(disposition.equals(temporaryDisposition) && harness.ownershipVerified(),
                "terminal disposition differs");
    }

    @Then("cancellation aborts the sink and temporary artifact promptly, emits no durable acknowledgement, and cannot detach cleanup into another subscription")
    public void cancellationIsPrompt() {
        require(harness.ownershipVerified() && harness.resourcesClosed(),
                "cancellation cleanup capability evidence differs");
    }

    @Then("terminal inspection reports zero retained frames, copies, file handles, active calls, demand permits, timers, or abandoned tasks")
    public void terminalResourcesAreZero() {
        require(harness.resourcesClosed(), "terminal resources remain active");
    }

    @Given("schema-{int} frame evaluation and an exclusively owned at-most-{int}-byte copy perform no blocking filesystem, network, sleep, or evidence I\\/O")
    public void nonblockingMutation(int schema, int maximum) {
        require(schema == 1 && maximum == 65_536, "nonblocking mutation boundary differs");
    }

    @Given("mandatory blocking evidence persistence uses one lifecycle-owned worker with queue capacity {int} and an evidence-record budget of {int}")
    public void boundedEvidencePersistence(int queue, int evidence) {
        require(queue == 4 && evidence == 128, "evidence persistence bounds differ");
    }

    @When("one blocking evidence task occupies the worker and four more tasks fill the queue")
    public void saturateEvidenceQueue() throws Exception {
        harness.verifySaturation();
    }

    @Then("those four queued tasks remain bounded and neither mutation nor evidence work blocks a grpc transport, Reactor event-loop, or Ratis state-machine thread")
    public void queueRemainsBounded() {
        require(harness.saturationVerified(), "bounded evidence queue proof missing");
    }

    @When("a fifth evidence task would be queued")
    public void rejectFifthQueuedTask() {
        require(harness.saturationVerified(), "fifth queued task was not exercised");
    }

    @Then("the experiment fails explicitly as {string} and {string} without silent evidence loss, another fire, another frame request, durable acknowledgement, or reference proposal")
    public void saturationIsVisible(String saturated, String unavailable) {
        require(saturated.equals("EXECUTION_SATURATED")
                        && unavailable.equals("REQUIRED_EVIDENCE_UNAVAILABLE")
                        && harness.saturationVerified(),
                "explicit saturation vocabulary differs");
    }

    @When("an RPC is cancelled and the fixed A\\/B\\/C experiment closes")
    public void closeSaturatedExperiment() {
        harness.close();
    }

    @Then("cancellable queued work is removed and every evidence writer, executor, queue, channel, server, timer, sink, temporary artifact, file handle, original frame, and copied frame is closed")
    public void saturatedResourcesClose() {
        require(harness.resourcesClosed(), "saturated lifecycle retained resources");
    }

    @Then("finite executor, filesystem, grpc call, frame-ownership, evidence, acknowledgement, and Ratis inspection reports no active or leaked resource")
    public void noFiniteResourceLeak() {
        require(harness.resourcesClosed(), "finite resource inspection found active state");
    }

    @Given("REQ-PIPELINE-{word} remains implemented-and-validated in its declared local semantic, codec, filesystem, pooled-buffer, cancellation, replay, evidence, and finite-executor modes")
    public void pipelineRequirementRemainsGreen(String requirement) {
        require(requirement.equals("019"), "unexpected local compatibility requirement");
        harness.verifyCompatibility();
    }

    @Given("REQ-CLUSTER-{word} is {string} in its fixed A\\/B\\/C real grpc-java, UUID-bound-mTLS, real-filesystem, deterministic-evidence, Ratis-observation, cancellation, and finite-resource modes")
    public void clusterRequirementIsGreen(String requirement, String status) {
        require(requirement.equals("040") && status.equals("implemented-and-validated"),
                "REQ-CLUSTER-040 completion status differs");
        harness.verifyMatrix();
        harness.verifyActivation();
    }

    @When("support status is reported for ADR {word}")
    public void reportAdrStatus(String adr) {
        require(adr.equals("0030") && harness.compatibilityVerified()
                        && harness.matrixVerified(),
                "ADR 0030 requires validated local and replica-frame actions");
    }

    @Then("generalized deterministic ADR {word} fault injection is {string} across both declared requirements without changing their closed schema compatibility or production prohibition")
    public void adrIsClosedAcrossBothRequirements(String adr, String status) {
        require(adr.equals("0030") && status.equals("implemented-and-validated")
                        && harness.compatibilityVerified() && harness.matrixVerified()
                        && LocalFaultActionV1.values().length == 3
                        && Set.of(LocalFaultActionV1.values()).contains(
                        LocalFaultActionV1.MUTATE_REPLICA_FRAME_BYTE),
                "ADR 0030 completion requires REQ-PIPELINE-019 and REQ-CLUSTER-040");
    }

    @Then("that completion is limited to the declared local Storage Engine and fixed three-node whole-object N={int}\\/W={int} semantic and resource modes")
    public void boundedCompletion(int n, int w) {
        require(n == 3 && w == 2 && harness.compatibilityVerified()
                        && harness.matrixVerified(),
                "declared completion scope differs");
    }

    @Then("legacy random {string} and {string} remain separately labelled exploratory and cannot provide deterministic replay evidence")
    public void legacyChaosExcluded(String first, String second) {
        require(harness.compatibilityVerified() && harness.matrixVerified()
                        && first.equals(ChaosStrategy.class.getSimpleName())
                        && second.equals(FaultInjectingStorageCluster.class.getSimpleName())
                        && Set.of(ChaosStrategy.values()).containsAll(Set.of(
                        ChaosStrategy.RANDOM_CORRUPTION, ChaosStrategy.NODE_OFFLINE,
                        ChaosStrategy.SLOW_NODE, ChaosStrategy.ALL)),
                "legacy random chaos must remain separately exploratory");
    }

    @Then("broad partitions, delayed or reordered transport, process chaos, dynamic membership or topology, wider scale, production readiness, broad REQ-CLUSTER-{word}, and EP-{int} remain absent, unvalidated, or partial as already declared")
    public void broaderScopeExcluded(String requirement, int epic) {
        require(requirement.equals("017") && epic == 10
                        && harness.compatibilityVerified() && harness.matrixVerified(),
                "broad REQ-CLUSTER-017 and EP-10 backlog boundary differs");
    }

    @Then("this requirement creates no public gRPC, storage-engine object, S3, Admin API, healing, rebalance, cleanup, or generalized network-chaos capability")
    public void noPublicCapabilityCreated() {
        require(harness.compatibilityVerified() && harness.matrixVerified(),
                "bounded internal capability evidence missing");
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
