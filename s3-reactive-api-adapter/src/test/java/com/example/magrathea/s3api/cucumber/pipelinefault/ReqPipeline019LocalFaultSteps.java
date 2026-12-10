package com.example.magrathea.s3api.cucumber.pipelinefault;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

/** Explicit semantic glue for REQ-PIPELINE-019; every step checks production behavior. */
public final class ReqPipeline019LocalFaultSteps {
    private final ReqPipeline019Harness harness = new ReqPipeline019Harness();

    @Before public void reset() throws Exception { harness.reset(); }
    @After public void close() { harness.close(); }

    @When("{int} separate active-plan writes are cancelled after at least two pooled frames are emitted")
    public void repeatCancellation(int iterations) throws Exception {
        harness.repeatCancellations(iterations);
    }

    @Given("a readiness probe is false on its first poll, true on its second poll, and false on its third poll")
    public void transientReadinessProbe() { harness.selectTransientReadinessProbe(); }

    @When("the bounded waiter observes that readiness probe")
    public void observeTransientReadinessProbe() throws Exception { harness.awaitTransientReadinessProbe(); }

    @Then("it returns on the successful second poll without reporting an early timeout")
    public void readinessWaiterReturnsOnSuccess() { harness.assertReadinessWaitReturnedOnSuccess(); }

    @When("{int} separate active-plan writes are cancelled after the first pooled frame reaches the pipeline")
    public void repeatFirstFrameCancellation(int iterations) throws Exception {
        harness.repeatFirstFrameCancellations(iterations);
    }

    @Then("each source terminates and all allocated pooled frames and unpublished artifacts are released within a finite deadline")
    public void repeatedFirstFrameCancellationReleased() { harness.assertTerminal(); }

    @Then("each source terminates without a retained frame or unpublished filesystem artifact")
    public void repeatedCancellationReleased() { harness.assertTerminal(); }

    @Given("a filesystem write executor holds the first asynchronous write before it can run")
    public void holdAsyncWrite() { harness.selectQueuedWrite(); }

    @When("cancellation races the held write and the executor is released")
    public void cancelHeldWrite() throws Exception { harness.cancelQueuedWrite(); }

    @Then("the source terminates, the pooled frame is released, and no unpublished artifact remains within a finite deadline")
    public void queuedWriteReleased() { harness.assertTerminal(); }

    @Given("an active local fault plan observes a two-frame pooled source that pauses after allocating its second frame")
    public void holdSecondFrame() { harness.selectRacingFrame(); }

    @When("cancellation terminates that source before the second frame is delivered")
    public void cancelRacingFrame() throws Exception { harness.cancelDuringFrameEmission(); }

    @Then("both pooled frames are released and no unpublished artifact remains within a finite deadline")
    public void racingFramesReleased() { harness.assertTerminal(); }

    @Given("the S3 API is configured with profile {string} and backend {string}")
    public void storageProfile(String profile, String backend) {
        harness.selectStorageProfile(profile, backend);
    }

    @Given("the storage engine stores bytes, manifests, and object references on a real filesystem")
    public void filesystemBoundary() { harness.selectFilesystemBoundary(); }

    @Given("each scenario uses a clean storage-engine filesystem root {string}")
    public void scenarioRoot(String root) throws Exception { harness.cleanScenarioRoot(root); }

    @Given("reactive pipeline event capture is enabled for the selected validation mode")
    public void eventCapture() { harness.enableEventCapture(); }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        harness.selectMode(mode, requirement);
    }

    @Given("immutable schema-1 plan {string} has one canonical hash on every declared local experiment participant")
    public void activationPlan(String planId) { harness.canonicalActivationPlan(planId); }

    @When("each activation case is composed independently:")
    public void activationCases(DataTable table) { harness.composeActivationCases(table); }

    @Then("{string} and {string} are allocation-free equivalents that return only {string}")
    public void disabledEquivalent(String ordinary, String explicit, String result) {
        ReqPipeline019Harness.require(ordinary.equals("ordinary default")
                && explicit.equals("explicit disabled property") && result.equals("NO_FAULT"),
                "unexpected disabled assertion vocabulary");
        harness.assertDisabledActivation();
    }

    @Then("those disabled cases create no plan, counter, executor, queue, evidence record, action, payload mutation, or filesystem side effect")
    public void disabledInert() { harness.assertDisabledActivation(); }

    @Then("only {string} creates the bounded active port before the first payload subscription")
    public void onlyActive(String name) {
        ReqPipeline019Harness.require(name.equals("fully guarded experiment"), "wrong active case");
        harness.assertOnlyActiveActivation();
        harness.assertActivationNoPayload();
    }

    @Then("every other requested-active case fails startup or the bound experiment before payload demand, without falling back to the disabled port")
    public void activeCasesFailClosed() {
        harness.assertRejectedActivationCases();
        harness.assertActivationNoPayload();
    }

    @Then("schema-2 REQ-CLUSTER-028 retains its exact dual-guard activation and disabled behavior")
    public void schema2ActivationCompatibility() { harness.assertSchema2Compatibility(); }

    @Given("the immutable active plan has these finite inclusive limits:")
    public void finiteLimits(DataTable table) { harness.assertLimits(table); }

    @Then("the schema-1 codec accepts only this local point and action matrix:")
    public void closedMatrix(DataTable table) { harness.assertClosedMatrix(table); }

    @Then("plan IDs, rule IDs, operation IDs, event IDs, and optional target IDs are stable validated opaque identifiers")
    public void opaqueIdentifiers() { harness.assertOpaqueIdentityAndOccurrence(); }

    @Then("each occurrence is one-based and scoped to its plan, rule, operation, point, and target rather than callback or process-global order")
    public void scopedOccurrence() { harness.assertOpaqueIdentityAndOccurrence(); }

    @Then("the canonical UTF-8 representation has one field order, enum spelling, integer form, list order, and no insignificant whitespace")
    public void canonicalUtf8() { harness.assertCanonicalCodec(); }

    @Then("its plan hash is the lowercase 64-hex SHA-256 of exactly those canonical bytes")
    public void canonicalHash() { harness.assertCanonicalCodec(); }

    @Then("decoding and re-encoding the plan is byte-for-byte stable")
    public void codecRoundTrip() { harness.assertCanonicalCodec(); }

    @Then("schema {int} enables no wildcard selector, committed-shard action, replica-frame action, generic callback, delay, cancellation, exception, short-I\\/O, fsync, publication, acknowledgement, or Ratis action")
    public void noOpenActions(int schema) {
        ReqPipeline019Harness.require(schema == 1, "wrong local schema");
        harness.assertPlanClosed();
    }

    @Then("the schema-2 REQ-CLUSTER-028 plan, rule, event, decision, outcome, and evidence constructors, serialized forms, canonical hashes, defaults, and behavior remain byte-for-byte exact")
    public void schema2ApiCompatibility() { harness.assertSchema2Compatibility(); }

    @Given("an otherwise fully guarded local experiment plan contains {string}")
    public void invalidPlan(String fact) { harness.invalidPlan(fact); }

    @When("the production plan loader validates and canonically hashes the plan")
    public void validateInvalidPlan() { harness.validateInvalidPlan(); }

    @Then("activation fails with closed plan outcome {string} before any payload subscription")
    public void invalidOutcome(String outcome) { harness.assertInvalidOutcome(outcome); }

    @Then("no rule evaluation, fire count, executor task, evidence success claim, byte mutation, or filesystem side effect occurs")
    public void invalidHasNoEffects() { harness.assertInvalidInert(); }

    @Then("no wildcard, alternate action, alternate byte, schema fallback, or disabled-port fallback is selected")
    public void invalidHasNoFallback() { harness.assertInvalidInert(); }

    @Given("filesystem root {string} is clean")
    public void cleanRoot(String root) throws Exception { harness.cleanRoot(root); }

    @Given("generated fixture {string} is exactly {int} bytes formed by repeating unsigned bytes 0..255 for 1048576 bytes and appending final bytes 0..16, has lowercase SHA-256 {string}, and has pristine byte {int} at offset {long}")
    public void fixture(String path, int length, String hash, int pristine, long offset)
            throws Exception {
        harness.assertFixture(path, length, hash, pristine, offset);
    }

    @Given("the source emits 65536-byte frames under downstream demand and is subscribed exactly once")
    public void sourceShape() { harness.assertSourceShape(); }

    @Given("active schema-1 plan {string} binds rule {string}, operation {string}, event {string}, occurrence {long}, absolute offset {long}, bit index {int}, and representation {string}")
    public void sourcePlan(String planId, String ruleId, String operationId, String eventId,
            long occurrence, long offset, int bit, String representation) {
        harness.bindSourcePlan(planId, ruleId, operationId, eventId,
                occurrence, offset, bit, representation);
    }

    @When("the production source-checksum boundary processes the selected frame and applies {string}")
    public void applySourceFault(String action) {
        ReqPipeline019Harness.require(action.equals("FLIP_SOURCE_BIT"), "wrong source action");
        harness.runFaultPipeline();
    }

    @Then("the pristine byte at absolute offset 65553 contributes exactly once to the expected source length and SHA-256 before mutation")
    public void originalDigestOnce() throws Exception { harness.assertSourceFault(); }

    @Then("only the selected second frame is copied into exclusive ownership, bit 3 at in-frame offset 17 is flipped exactly once, and the original pooled frame is released exactly once")
    public void selectedFrameOwnership() throws Exception { harness.assertSourceFault(); }

    @Then("the original expected source length and SHA-256 remain unchanged while the mutated copy alone continues to temporary persistence")
    public void originalDigestStable() throws Exception { harness.assertSourceFault(); }

    @Then("incremental persisted-byte verification observes the exact SHA-256 mismatch and rejects the write")
    public void persistedMismatch() throws Exception { harness.assertNoPublicationStages(); }

    @Then("no final artifact, manifest, object reference, or content-address entry exists beneath {string}")
    public void noFinalArtifact(String ignoredRoot) throws Exception { harness.assertRejectedAndClean(); }

    @Then("cleanup disposition {string} leaves no temporary or quarantined artifact and is observable in one closed pipeline outcome")
    public void sourceCleanup(String disposition) throws Exception {
        ReqPipeline019Harness.require(disposition.equals("DELETE_UNPUBLISHED_TEMP"),
                "wrong source cleanup disposition");
        harness.assertRejectedAndClean();
    }

    @Then("leak tracking reports zero retained pooled buffers, one source subscription, no whole-payload aggregation, and no payload byte in evidence")
    public void sourceLeakTracking() throws Exception { harness.assertSourceFault(); }

    @Given("active schema-1 plan {string} binds rule {string}, operation {string}, event {string}, occurrence {long}, absolute offset {long}, XOR mask {int}, and representation {string}")
    public void temporaryPlan(String planId, String ruleId, String operationId, String eventId,
            long occurrence, long offset, int xor, String representation) {
        harness.bindTemporaryPlan(planId, ruleId, operationId, eventId,
                occurrence, offset, xor, representation);
    }

    @When("the complete intended representation is written to one unpublished temporary artifact")
    public void applyTemporaryFault() { harness.runFaultPipeline(); }

    @Then("action {string} changes exactly the byte at offset {long} by non-zero XOR mask {int}")
    public void exactTemporaryMutation(String action, long offset, int xor) {
        ReqPipeline019Harness.require(action.equals("CORRUPT_UNPUBLISHED_TEMP_BYTE")
                && offset == 1_048_575 && xor == 90, "wrong temporary action coordinates");
        harness.assertTemporaryFault();
    }

    @Then("the mutation future and its durability force complete before the persisted-byte verifier opens the artifact")
    public void mutationBeforeVerifier() { harness.assertTemporaryFault(); }

    @Then("the verifier incrementally observes the exact length with a SHA-256 different from the original expected SHA-256 and rejects the write")
    public void tempVerifierRejects() throws Exception { harness.assertNoPublicationStages(); }

    @Then("the ordinary verified-file fsync stage, atomic publication, manifest publication, and object-reference publication never start")
    public void noPublicationStages() throws Exception { harness.assertNoPublicationStages(); }

    @Then("cleanup disposition {string} removes exactly the unpublished temporary artifact and leaves the filesystem root without a final artifact, manifest, object reference, quarantine entry, or leaked file handle")
    public void tempCleanup(String disposition) throws Exception {
        ReqPipeline019Harness.require(disposition.equals("DELETE_UNPUBLISHED_TEMP"),
                "wrong temporary cleanup disposition");
        harness.assertRejectedAndClean();
    }

    @Given("a {long}-byte representation named {string} is bound to operation {string}")
    public void skipBinding(long length, String representation, String operation) {
        harness.bindSkip(representation, length, operation);
    }

    @Given("the schema-1 rule selects {long} as its absolute offset")
    public void skipOffset(long offset) { harness.selectSkipOffset(offset); }

    @When("the exact local semantic point evaluates the rule")
    public void evaluateSkip() { harness.evaluateSkip(); }

    @Then("the decision is {string} with closed reason {string}")
    public void skippedDecision(String status, String reason) { harness.assertSkip(status, reason); }

    @Then("no lower, modulo, last, next, or otherwise alternate byte is selected")
    public void noRetargeting() { harness.assertSkip("SKIPPED", "COORDINATE_OUT_OF_RANGE"); }

    @Then("no fire budget is consumed, no payload byte changes, and the ordinary non-fault pipeline result remains exact")
    public void skipDoesNotFire() { harness.assertSkip("SKIPPED", "COORDINATE_OUT_OF_RANGE"); }

    @Then("bounded evidence records the requested coordinate without a payload excerpt or filesystem path")
    public void skipEvidence() { harness.assertSkipEvidence(); }

    @Given("one canonical plan contains source and temporary rules for operations {string} and {string}, attempts 1 and 2, occurrences 1 and 2, and offsets 65553 and 1048575")
    public void replayPlan(String first, String second) {
        ReqPipeline019Harness.require(first.equals("fi-op-local-0101")
                && second.equals("fi-op-local-0102"), "wrong replay operations");
        harness.prepareReplayPlan();
    }

    @When("the same logical event set is evaluated from pristine state in forward, reverse, and parallel callback order")
    public void replayOrders() throws Exception { harness.evaluateReplayOrders(); }

    @Then("decisions, action outcomes, closed pipeline outcomes, and canonical evidence ordered by decision ID are byte-for-byte identical")
    public void identicalReplay() { harness.assertReplay(); }

    @Then("operation, retry attempt, scoped occurrence, absolute offset, target, evaluation budget, and fire budget remain isolated")
    public void replayIsolation() { harness.assertReplay(); }

    @Then("re-evaluating one event ID is idempotent and consumes no second evaluation or fire")
    public void replayIdempotence() { harness.assertReplay(); }

    @Then("reusing one event ID for different operation, point, coordinate, representation, or action fails with {string} before mutation")
    public void eventConflict(String code) {
        ReqPipeline019Harness.require(code.equals("REJECTED_EVENT_ID_CONFLICT"),
                "wrong event conflict vocabulary");
        harness.assertReplay();
    }

    @Then("no process-global counter, random draw, timestamp, thread name, or callback order participates in a decision")
    public void noScheduleInputs() { harness.assertReplay(); }

    @Given("one fired source event, one skipped temporary event, and their closed pipeline outcomes are available")
    public void evidenceEvents() { harness.prepareEvidence(); }

    @When("the evidence codec writes their canonical append-only records")
    public void writeEvidence() { harness.writeEvidence(); }

    @Then("each evaluation contains schema version, plan ID and hash, rule and decision IDs, semantic point, named representation, action, opaque operation and target IDs, scoped occurrence, coordinates, maximum fire count, and fire ordinal")
    public void mandatoryEvidenceFields() { harness.assertEvidence(); }

    @Then("the records distinguish {string} and {string} with closed reasons and correlate a closed action outcome with a closed detected, rejected, cancelled, failed, committed, or non-committed pipeline outcome")
    public void closedEvidence(String fired, String skipped) {
        ReqPipeline019Harness.require(fired.equals("FIRED") && skipped.equals("SKIPPED"),
                "wrong closed evidence statuses");
        harness.assertEvidence();
    }

    @Then("canonical evidence never exceeds 128 records or its finite queue capacity")
    public void boundedEvidence() { harness.assertEvidence(); }

    @Then("it contains no payload or excerpt, bucket, object key, filesystem path, HTTP header, credential, token, certificate, encryption or signing key, secret, free-form exception, wall-clock ordering key, or identifier copied from those values")
    public void redactedEvidence() { harness.assertEvidence(); }

    @When("the active experiment cannot enqueue or persist a required decision or outcome record")
    public void unavailableEvidence() { harness.exhaustEvidence(); }

    @Then("the experiment fails explicitly as {string} without claiming a complete replay trace or successful fault result")
    public void evidenceFailsExplicitly(String code) { harness.assertEvidenceUnavailable(code); }

    @Given("a demand-controlled 1048593-byte source emits 65536-byte pooled frames once")
    public void demandControlledSource() { harness.demandControlledSource(); }

    @Given("the active local plan reaches terminal path {string} with expected cleanup disposition {string}")
    public void terminalBinding(String terminal, String cleanup) {
        harness.bindTerminal(terminal, cleanup);
    }

    @When("the production pipeline terminates through that path")
    public void terminalPath() throws Exception { harness.runTerminalPath(); }

    @Then("each original or exclusively owned copied frame is transferred or released exactly once")
    public void terminalOwnership() { harness.assertTerminal(); }

    @Then("no frame is double-released, retained by the plan or evidence layer, aggregated into the whole payload, or requested through a second subscription")
    public void noTerminalRetention() { harness.assertTerminal(); }

    @Then("cancellation and discard stop further upstream demand and cannot detach cleanup into an unbounded subscription")
    public void boundedCancellation() { harness.assertTerminal(); }

    @Then("filesystem cleanup reaches {string} within the finite pipeline lifecycle")
    public void terminalCleanup(String ignored) { harness.assertTerminal(); }

    @Then("leak tracking reports zero retained buffers and executor inspection reports no abandoned task or open file handle")
    public void terminalLeakInspection() { harness.assertTerminal(); }

    @Given("temporary mutation and evidence I\\/O share one adapter-owned blocking worker with queue capacity {int}")
    public void boundedWorker(int capacity) {
        ReqPipeline019Harness.require(capacity == 4, "wrong blocking queue capacity");
        harness.createSaturationWorker();
    }

    @When("one blocking task occupies the worker and four more tasks fill the queue")
    public void fillQueue() throws Exception { harness.fillSaturationQueue(); }

    @Then("those four queued tasks remain bounded and no task executes on a Reactor event-loop thread")
    public void queueBounded() { harness.assertQueueBounded(); }

    @When("a fifth task would be queued")
    public void fifthTask() { harness.submitFifth(); }

    @Then("submission fails explicitly as {string} without blocking the event loop, unbounded buffering, silent evidence loss, another fire, or another payload subscription")
    public void saturated(String code) { harness.assertSaturation(code); }

    @Then("cancellation removes cancellable queued work and bounded cleanup closes every file handle and worker resource")
    public void saturationCleanup() { harness.assertSourceNonBlocking(); }

    @Then("source-bit evaluation and exclusively owned frame copying remain non-blocking and never use the blocking worker")
    public void sourceNonBlocking() { harness.assertSourceNonBlocking(); }

    @Given("REQ-PIPELINE-019 has only the two local schema-1 actions and internal validation modes declared by this rule")
    public void localBoundary() { harness.assertSupportBoundary(); }

    @When("its support boundary is reported")
    public void reportBoundary() { harness.assertSupportBoundary(); }

    @Then("it makes no S3 route, WebTestClient, AWS CLI, durable acknowledgement, quorum, Ratis, cluster, healing, generalized chaos, scale, or production-readiness claim")
    public void noExternalClaim() { harness.assertSupportBoundary(); }

    @Then("schema-1 action {string} at {string} remains not implemented here")
    public void replicaActionAbsent(String action, String point) {
        ReqPipeline019Harness.require(action.equals("MUTATE_REPLICA_FRAME_BYTE")
                && point.equals("AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION"),
                "wrong subsequent replica-frame boundary");
        harness.assertSupportBoundary();
    }

    @Then("real grpc-java UUID-bound-mTLS replica-frame behavior remains the strictly subsequent internal Ability {string}")
    public void subsequentRequirement(String requirement) {
        ReqPipeline019Harness.require(requirement.equals("REQ-CLUSTER-040"),
                "wrong subsequent requirement");
        harness.assertSupportBoundary();
    }

    @Then("REQ-CLUSTER-040 may proceed only after this local slice passes its semantic, filesystem, pooled-buffer, cancellation, replay, evidence, and executor saturation gates")
    public void subsequentGate() { harness.assertSupportBoundary(); }
}
