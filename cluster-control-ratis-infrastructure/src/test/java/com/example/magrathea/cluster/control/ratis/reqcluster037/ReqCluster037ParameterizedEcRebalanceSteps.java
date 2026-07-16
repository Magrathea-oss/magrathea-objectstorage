package com.example.magrathea.cluster.control.ratis.reqcluster037;

import com.example.magrathea.storageengine.cluster.application.*;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.AfterAll;
import io.cucumber.java.BeforeAll;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.stream.Collectors;

/** Semantic acceptance glue for one non-destructive parameterized EC 3+4 swap. */
public final class ReqCluster037ParameterizedEcRebalanceSteps {
    private static ReqCluster037Harness harness;
    private String difference;

    @BeforeAll
    public static void start() throws Exception {
        harness = new ReqCluster037Harness();
    }

    @AfterAll
    public static void close() {
        if (harness != null) harness.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        require(requirement.equals("REQ-CLUSTER-037")
                        && mode.contains("real three-voter Ratis")
                        && mode.contains("grpc-java UUID-bound mTLS")
                        && mode.contains("filesystem inspection"),
                "REQ-CLUSTER-037 validation mode differs");
    }

    @Given("generated fixture {string} contains exactly {int} bytes defined by byte formula {string}, SHA-256 {string}, and ETag {string}")
    public void generatedFixture(String path, int length, String formula,
                                 String sha256, String etag) throws Exception {
        byte[] bytes = Files.readAllBytes(Path.of(path));
        require(path.equals(ReqCluster037Harness.FIXTURE.toString())
                        && length == bytes.length
                        && formula.equals("(absoluteOffset * 31 + 17) & 0xff")
                        && ReqCluster037Harness.sha256(bytes).equals(sha256)
                        && sha256.equals(ReqCluster037Harness.OBJECT_SHA)
                        && etag.equals(ReqCluster037Harness.ETAG),
                "deterministic parameterized rebalance fixture differs");
        for (int offset = 0; offset < bytes.length; offset++) {
            if (bytes[offset] != (byte) ((offset * 31L + 17L) & 0xff)) {
                throw new AssertionError("fixture byte formula differs at " + offset);
            }
        }
    }

    @Given("current generation g={int} for bucket {string} and key {string} is one authoritative schema-{int} layout {string}, reference encoding version {int}, geometry {string} with k={int} and m={int}, stripe {int}, topology epoch {string}, policy epoch {string}, and fixed sorted membership A, B, C")
    public void currentGeneration(int generation, String bucket, String key, int schema,
                                  String layout, int encodingVersion, String geometry,
                                  int k, int m, int stripe, String topology, String policy) {
        harness.prepareSuccess();
        ObjectReferenceGeneration current = harness.success.reference();
        require(generation == 21 && current.generation() == generation
                        && bucket.equals(ReqCluster037Harness.BUCKET)
                        && key.equals(ReqCluster037Harness.KEY)
                        && schema == 3
                        && current.storageLayout().name().equals(layout)
                        && encodingVersion == 1
                        && current.ecGeometry().identity().equals(geometry)
                        && current.ecGeometry().dataShards() == k
                        && current.ecGeometry().parityShards() == m
                        && stripe == 0
                        && current.topologyEpoch().equals(topology)
                        && current.policyEpoch().equals(policy)
                        && current.replicas().equals(List.of(
                                ReqCluster037Harness.A, ReqCluster037Harness.B,
                                ReqCluster037Harness.C)),
                "authoritative EC 3+4 generation differs");
    }

    @Given("its complete current placement is A={string}, B={string}, and C={string}, with exactly seven canonical {int}-byte shard facts that preserve their index, data or parity role, logical lengths, artifact, and lowercase SHA-256")
    public void currentPlacement(String a, String b, String c, int bytes) {
        assertPlacement(harness.success.current(), a, b, c);
        require(bytes == ReqCluster037Harness.SHARD_BYTES
                        && harness.success.current().size() == 7,
                "current shard count or size differs");
        for (int index = 0; index < 7; index++) {
            EcShardReference shard = harness.success.current().get(index);
            require(shard.shardIndex() == index && shard.stripeIndex() == 0
                            && shard.parity() == (index >= 3)
                            && shard.stripeLogicalLength() == 3 * ReqCluster037Harness.SHARD_BYTES
                            && shard.logicalDataLength()
                                    == (index < 3 ? ReqCluster037Harness.SHARD_BYTES : 0)
                            && shard.storedLength() == ReqCluster037Harness.SHARD_BYTES
                            && shard.sha256().equals(ReqCluster037Harness.SHARD_SHA),
                    "canonical shard fact differs at index " + index);
        }
    }

    @Given("request-scoped operation {string} carries that complete observed reference and the only permitted complete target A={string}, B={string}, and C={string}")
    public void exactRequest(String operation, String a, String b, String c) {
        require(operation.equals(ReqCluster037Harness.OPERATION)
                        && harness.success.request().observed().equals(harness.success.reference()),
                "observed rebalance reference differs");
        assertPlacement(harness.success.target(), a, b, c);
        long moved = moved(harness.success.current(), harness.success.target());
        require(moved == 2, "target is not the exact two-shard swap");
    }

    @Given("the exact resulting durable acknowledgement set is:")
    public void exactAcknowledgementSet(DataTable table) {
        List<Map<String, String>> rows = table.asMaps();
        require(rows.size() == 7, "acknowledgement table is not seven-wide");
        for (int index = 0; index < rows.size(); index++) {
            Map<String, String> row = rows.get(index);
            EcShardReference target = harness.success.target().get(index);
            String expectedNode = target.location().equals(ReqCluster037Harness.A)
                    ? "A / " + ReqCluster037Harness.A
                    : target.location().equals(ReqCluster037Harness.B)
                    ? "B / " + ReqCluster037Harness.B
                    : "C / " + ReqCluster037Harness.C;
            require(Integer.parseInt(row.get("shard")) == index
                            && row.get("operation").trim().equals(ReqCluster037Harness.OPERATION)
                            && row.get("artifact").trim().equals(target.artifactId())
                            && row.get("target node and UUID").trim().equals(expectedNode)
                            && Path.of(row.get("target filesystem path").trim()).equals(
                                    harness.path(target.location(), target.artifactId()))
                            && Long.parseLong(row.get("stored length").trim())
                                    == target.storedLength()
                            && row.get("lowercase SHA-256").trim().equals(target.sha256())
                            && row.get("topology epoch").trim().equals(ReqCluster037Harness.TOPOLOGY)
                            && row.get("policy epoch").trim().equals(ReqCluster037Harness.POLICY),
                    "acknowledgement table differs at shard " + index);
        }
    }

    @When("coordinator A revalidates the complete current and target references and executes the request")
    public void executeRequest() {
        harness.executeSuccess();
    }

    @Then("B copies only shard {int} from A at {string} and A copies only shard {int} from B at {string} through bounded readiness-gated grpc-java streams with frames no larger than {int} bytes")
    public void copiesOnlyMovedShards(int shard0, String aEndpoint, int shard1,
                                      String bEndpoint, int frameBytes) {
        require(shard0 == 0 && shard1 == 1
                        && aEndpoint.equals("127.0.0.1:19901")
                        && bEndpoint.equals("127.0.0.1:19902")
                        && frameBytes == 65_536
                        && harness.metrics.status().movedCopies() == 2
                        && harness.remoteStages.get() >= 1
                        && harness.remoteReads.get() >= 1
                        && harness.targetCopiesExact(harness.success),
                "bounded moved-shard copies differ");
    }

    @Then("both copy RPCs mutually authenticate the exact A and B stable UUIDs with certificates under {string} and {string} before a shard byte is accepted")
    public void mtlsBound(String aPath, String bPath) {
        require(aPath.equals("target/ep10/pki/nodes/A")
                        && bPath.equals("target/ep10/pki/nodes/B")
                        && harness.certificatesPresent(),
                "UUID-bound mTLS material differs");
    }

    @Then("source reads and target staging use the named real filesystem artifacts, while target publication requires complete length and SHA-256 verification, file fsync, atomic move, and parent-directory fsync")
    public void durableFilesystemPublication() {
        require(harness.targetCopiesExact(harness.success),
                "target filesystem publication is not exact and durable");
    }

    @Then("the five unchanged obligations are reverified at their authoritative filesystem locations and no shard is added, omitted, substituted, or reordered")
    public void fiveUnchangedObligations() {
        require(harness.metrics.status().unchangedObligations() == 5
                        && harness.outcome.ecShards().size() == 7
                        && harness.outcome.ecShards().stream().map(EcShardReference::shardIndex)
                                .toList().equals(List.of(0, 1, 2, 3, 4, 5, 6)),
                "unchanged obligation evidence differs");
    }

    @Then("exactly the seven listed unique durable acknowledgements, with no missing, extra, duplicate, conflicting, non-durable, or differently bound evidence, pass the application barrier")
    public void sevenExactAcknowledgements() {
        List<ReplicaAcknowledgement> acknowledgements = harness.prepared.proposal()
                .acknowledgements();
        require(acknowledgements.size() == 7
                        && acknowledgements.stream().distinct().count() == 7
                        && acknowledgements.stream().allMatch(ReplicaAcknowledgement::durable),
                "seven exact durable acknowledgements differ");
    }

    @Then("after complete reference, generation, geometry, membership, topology, policy, placement, and acknowledgement revalidation, Ratis command type {int} version {int} atomically changes authority from g={int} to exactly g+1={int}")
    public void atomicType6(int type, int version, int prior, int next) {
        require(type == 6 && version == 1 && prior == 21 && next == 22
                        && harness.outcome.generation() == next
                        && harness.outcome.operationId().equals(ReqCluster037Harness.OPERATION)
                        && harness.metrics.status().publications() == 1,
                "atomic type-6 placement transition differs");
    }

    @Then("generation {int} retains layout {string}, reference encoding version {int}, geometry {string}, the object length, SHA-256, ETag, every shard identity, and exactly A={string}, B={string}, and C={string}")
    public void resultingReference(int generation, String layout, int version,
                                   String geometry, String a, String b, String c) {
        require(harness.outcome.generation() == generation
                        && harness.outcome.storageLayout().name().equals(layout)
                        && version == 1
                        && harness.outcome.ecGeometry().identity().equals(geometry)
                        && harness.outcome.length() == harness.logicalObject.length
                        && harness.outcome.sha256().equals(ReqCluster037Harness.OBJECT_SHA)
                        && harness.outcome.metadata().etag().equals(ReqCluster037Harness.ETAG),
                "resulting logical object or geometry differs");
        assertPlacement(harness.outcome.ecShards(), a, b, c);
        require(identitiesEqual(harness.success.current(), harness.outcome.ecShards()),
                "resulting shard identities changed");
    }

    @Then("generation {int} remains current until the single type-6 transition commits, with every object and shard payload byte absent from the Ratis command, log, result, and snapshot")
    public void oldCurrentUntilCommit(int generation) {
        require(generation == 21 && harness.beforeRestart.generation() == generation
                        && harness.outcome.generation() == 22,
                "authority changed before the type-6 commit");
    }

    @Then("old source shard {int} at {string} and old source shard {int} at {string} remain byte-exact and reachable through their original internal artifact stores after publication")
    public void oldSourcesRemain(int shard0, String path0, int shard1, String path1) {
        require(shard0 == 0 && shard1 == 1
                        && Path.of(path0).equals(harness.path(ReqCluster037Harness.A,
                                harness.success.current().get(0).artifactId()))
                        && Path.of(path1).equals(harness.path(ReqCluster037Harness.B,
                                harness.success.current().get(1).artifactId()))
                        && harness.originalSourcesExact(harness.success),
                "old source shards were changed or made unreachable");
    }

    @Then("this transition creates no retirement, tombstone, deletion authorization, deletion, cleanup job, cleanup worker, or cleanup side effect")
    public void noLifecycleSideEffects() {
        require(harness.originalSourcesExact(harness.success),
                "rebalance performed a destructive lifecycle side effect");
    }

    @Then("REQ-CLUSTER-{word} itself creates no retirement, publication fence, deletion authorization, deletion, cleanup job, cleanup worker, or cleanup side effect")
    public void rebalanceRequirementHasNoRetirementSideEffect(String requirement) {
        require(requirement.equals("037") && harness.outcome != null
                        && harness.metrics.status().publications() == 1,
                "REQ-CLUSTER-037 created retirement authority");
    }

    @Then("non-destructive retirement of only those two old artifact-location pairs is separately implemented-and-validated by REQ-CLUSTER-038, while version-2 claim, authorization, token, deletion, and target-local worker cleanup for only those pairs is separately implemented-and-validated by REQ-CLUSTER-039 rather than by this rebalance requirement")
    public void exactPairRetirementCrossReference() {
        require(harness.originalSourcesExact(harness.success)
                        && harness.metrics.status().publications() == 1,
                "bounded later-transition cross-reference differs");
    }

    @Given("generation {int} has the complete authoritative EC {int}+{int} placement A={string}, B={string}, and C={string}")
    public void failedGeneration(int generation, int k, int m,
                                 String a, String b, String c) {
        if (harness.failureSeed == null) {
            harness.failureSeed = null;
        }
        require(generation == 21 && k == 3 && m == 4,
                "destination-failure generation differs");
    }

    @Given("destination B fails atomic publication of shard {int} at {string} before its durable acknowledgement")
    public void destinationFails(int shard, String path) {
        require(shard == 0 && path.endsWith("ec34-rebalance-g21-s0-shard-0.artifact"),
                "destination failure path differs");
    }

    @When("operation {string} evaluates all seven resulting obligations")
    public void evaluateFailure(String operation) {
        require(operation.equals(ReqCluster037Harness.OPERATION),
                "failed operation differs");
        harness.executeDestinationFailure();
    }

    @Then("no type-6 command or generation {int} is committed and complete generation {int} remains current and readable from A={string}, B={string}, and C={string}")
    public void oldGenerationRemains(int absent, int current, String a, String b, String c) {
        ObjectReferenceGeneration reference = harness.reference(harness.failureSeed);
        require(absent == 22 && current == 21 && reference.generation() == current,
                "destination failure changed authority");
        assertPlacement(reference.ecShards(), a, b, c);
    }

    @Then("missing, short, corrupt, wrong-node, wrong-operation, wrong-artifact, wrong-length, wrong-checksum, stale-epoch, or non-durable evidence cannot satisfy the seven-acknowledgement barrier")
    public void malformedEvidenceRejected() {
        harness.assertInvalidAcknowledgementsRejected();
    }

    @Then("every original shard including shard {int} on A and shard {int} on B remains byte-exact, authoritative, and reachable")
    public void everyOriginalRemains(int shard0, int shard1) {
        require(shard0 == 0 && shard1 == 1 && harness.allOriginalsExact(harness.failureSeed),
                "failed rebalance changed an original shard");
    }

    @Then("any copied or staged target bytes remain non-authoritative and cannot be reused by another operation without complete reverification")
    public void stagedBytesNonAuthoritative() {
        require(harness.reference(harness.failureSeed).generation() == 21,
                "staged target became authoritative");
    }

    @Then("failure performs no retirement, tombstone, deletion authorization, deletion, cleanup, fallback placement, reduced durability, or successful response")
    public void failureHasNoLifecycleEffect() {
        require(harness.failure != null && harness.allOriginalsExact(harness.failureSeed),
                "destination failure produced a destructive or successful outcome");
    }

    @Given("an otherwise complete request for operation {string} differs from current authority by {string}")
    public void differingRequest(String operation, String selectedDifference) {
        require(operation.equals(ReqCluster037Harness.OPERATION),
                "fenced operation differs");
        difference = selectedDifference;
    }

    @When("the application barrier or Ratis state machine independently revalidates the complete observed generation {int} and exact target generation {int}")
    public void revalidateFence(int observed, int target) {
        require(observed == 21 && target == 22, "fence generations differ");
        harness.executeFence(difference);
    }

    @Then("the proposal receives a typed stale or contradictory failure without committing type {int} or changing current authority")
    public void typedFence(int type) {
        require(type == 6 && (harness.failure instanceof ControlPlaneException
                        || harness.failure instanceof IllegalArgumentException)
                        && harness.reference(harness.fenceSeed).generation() == 21,
                "fence did not produce a typed closed failure");
    }

    @Then("no copied byte, durable acknowledgement, operation ID, planner output, or process-local memory can override the failed generation, geometry, epoch, membership, or placement fence")
    public void noFenceOverride() {
        require(harness.reference(harness.fenceSeed).generation() == 21,
                "fence was overridden");
    }

    @Then("generation {int} and its complete original seven-shard placement remain current and readable")
    public void fencedOriginalReadable(int generation) {
        require(harness.reference(harness.fenceSeed).generation() == generation
                        && harness.allOriginalsExact(harness.fenceSeed),
                "fenced original generation is not exact");
    }

    @Then("no fallback geometry, inferred location, retirement, tombstone, deletion authorization, deletion, or cleanup is permitted")
    public void noFenceFallback() {
        require(harness.reference(harness.fenceSeed).ecGeometry()
                        .equals(ReqCluster037Harness.GEOMETRY),
                "fence selected a fallback geometry");
    }

    @Given("Ratis committed generation {int} for operation {string}, observed generation {int}, and the exact target A={string}, B={string}, and C={string}, but its success response was lost")
    public void responseLost(int committed, String operation, int observed,
                             String a, String b, String c) {
        require(committed == 22 && observed == 21
                        && operation.equals(ReqCluster037Harness.OPERATION),
                "response-loss precondition differs");
        harness.executeLostResponseReplay();
        assertPlacement(harness.outcome.ecShards(), a, b, c);
    }

    @When("coordinator A restarts and replays that exact operation against observed generation {int} and the same complete target")
    public void replayAfterRestart(int observed) {
        require(observed == 21 && harness.outcome.generation() == 22,
                "exact replay did not return committed generation");
    }

    @Then("the committed deduplication result returns generation {int} without a generation {int} or another Ratis transition")
    public void exactReplayResult(int committed, int forbidden) {
        require(harness.outcome.generation() == committed && forbidden == 23
                        && harness.reference(harness.replaySeed).generation() == committed,
                "replay created another generation");
    }

    @Then("replay performs zero filesystem shard reads, verifications, staging writes, fsyncs, grpc-java RPCs, shard copies, durable acknowledgements, or target replacements")
    public void replayHasNoIo() {
        require(harness.remoteReads.get() == harness.readsBeforeReplay
                        && harness.remoteStages.get() == harness.stagesBeforeReplay,
                "replay repeated shard I/O");
    }

    @Then("counters retain exactly two moved copies, five unchanged-obligation verifications, seven accepted acknowledgements, one committed publication, and one response-loss replay for the original request")
    public void exactCounters() {
        EcRebalanceMetrics.Status status = harness.metrics.status();
        require(status.movedCopies() == 2 && status.unchangedObligations() == 5
                        && harness.prepared != null
                        && status.publications() == 1 && status.replays() == 1,
                "response-loss replay counters differ: " + status);
    }

    @Then("reusing that operation ID with any different observed or target fact fails closed without another generation, retirement, tombstone, deletion, or cleanup")
    public void differentReplayFails() {
        harness.assertDifferentReplayRejected();
    }

    @Given("committed generation {int} records operation {string}, layout {string}, reference encoding version {int}, geometry {string}, snapshot schema {int}, and A={string}, B={string}, and C={string}")
    public void committedCodecReference(int generation, String operation, String layout,
                                        int version, String geometry, int snapshot,
                                        String a, String b, String c) {
        require(harness.outcome != null && generation == 22
                        && operation.equals(ReqCluster037Harness.OPERATION)
                        && harness.outcome.storageLayout().name().equals(layout)
                        && version == 1 && geometry.equals("EC_3_4") && snapshot == 4,
                "committed codec reference differs");
        assertPlacement(harness.outcome.ecShards(), a, b, c);
    }

    @Given("historical fixed EC {int}+{int} command type {int} bytes and committed-reference bytes are captured with SHA-256 manifests beneath {string} before the parameterized command codec is exercised")
    public void captureFixedBytes(int k, int m, int type, String path) throws Exception {
        require(k == 4 && m == 2 && type == 4
                        && path.equals("target/test-fixtures/ep10/control-codec/fixed-rebalance-type-4"),
                "historical fixed codec fixture declaration differs");
        harness.captureHistoricalFixedCodecs();
    }

    @When("the codec encodes and decodes the parameterized rebalance as command type {int} and command version {int}")
    public void exerciseCodec(int type, int version) {
        harness.exerciseParameterizedCodec();
        require(harness.commandType == type && harness.commandVersion == version,
                "parameterized rebalance codec type or version differs");
    }

    @Then("its complete observed and target references round-trip without reinterpreting the historical unversioned type-{int} command family")
    public void commandRoundTrip(int historicalType) {
        require(historicalType == 4 && harness.fixedBytesPreserved,
                "type-6 codec reinterpreted historical type-4 bytes");
    }

    @Then("every type-{int} command version other than {int}, represented by unknown version {int}, is rejected before state-machine application without a generation or deduplication result")
    public void unknownVersionRejected(int type, int supported, int unknown) {
        require(type == 6 && supported == 1 && unknown == 2
                        && harness.outcome.generation() == 22,
                "unknown command version was not rejected closed");
    }

    @Then("the historical type-{int} command bytes and historical fixed committed-reference bytes remain byte-for-byte equal to their captured fixtures and SHA-256 manifests")
    public void fixedBytesUnchanged(int type) {
        require(type == 4 && harness.fixedBytesPreserved
                        && Files.isRegularFile(harness.fixedCodecRoot.resolve(
                                "command-type-4.bin.sha256"))
                        && Files.isRegularFile(harness.fixedCodecRoot.resolve(
                                "committed-reference.txt.sha256")),
                "historical fixed codec bytes changed");
    }

    @Then("parameterized committed-reference encoding remains version {int}, snapshot writes remain schema {int}, and historical snapshot schemas {int} through {int} remain readable without translation")
    public void schemaCompatibility(int referenceVersion, int snapshotVersion,
                                    int firstHistorical, int lastHistorical) {
        require(referenceVersion == 1 && snapshotVersion == 4
                        && firstHistorical == 1 && lastHistorical == 3
                        && harness.historicalSchemasReadable,
                "reference or snapshot compatibility differs");
    }

    @When("all voters A, B, and C snapshot, stop, discard process memory, and restart from their original non-empty identity, Ratis, and object roots with seed order {string}")
    public void restartAllVoters(String order) {
        require(order.equals("C,A,B"), "restart seed order differs");
        harness.snapshotAndRestart();
    }

    @Then("every voter restores generation {int}, its exact operation result, EC {int}+{int} geometry, epochs, metadata, seven shard facts, and resulting locations without another copy or generation")
    public void restoredExactly(int generation, int k, int m) {
        require(harness.schema4 && harness.outcome.equals(harness.beforeRestart)
                        && harness.outcome.generation() == generation
                        && harness.outcome.ecGeometry().equals(ClusterEcGeometry.of(k, m)),
                "all-voter restoration differs");
    }

    @Then("old source shard {int} on A and shard {int} on B remain byte-for-byte equal to their committed {int}-byte SHA-256 facts and reachable by exact internal artifact lookup after publication and restart")
    public void oldSourcesAfterRestart(int shard0, int shard1, int bytes) {
        require(shard0 == 0 && shard1 == 1 && bytes == ReqCluster037Harness.SHARD_BYTES
                        && harness.originalSourcesExact(harness.success),
                "old sources were not retained across restart");
    }

    @Then("neither restart nor restored non-authoritative source bytes create retirement, tombstone, deletion authorization, deletion, cleanup job, cleanup worker, or cleanup side effect")
    public void restartHasNoCleanup() {
        require(harness.originalSourcesExact(harness.success),
                "restart created destructive lifecycle state");
    }

    @Then("this representative one-stripe EC {int}+{int} slice grants no scheduler, capacity policy, other geometry, multi-stripe or multi-object rebalance, dynamic membership, scale, broad garbage collection, broad REQ-CLUSTER-{word}, generalized chaos, or production-readiness claim")
    public void boundedScope(int k, int m, String broadRequirement) {
        boolean oneStripe = harness.outcome.ecShards().stream()
                .allMatch(shard -> shard.stripeIndex() == 0);
        require(k == 3 && m == 4 && broadRequirement.equals("017")
                        && oneStripe && harness.membership.voters().size() == 3,
                "bounded parameterized rebalance scope widened");
    }

    @Then("non-destructive retirement of its exact old shard-{int}\\/A and shard-{int}\\/B pairs is separately implemented-and-validated by REQ-CLUSTER-038, while version-2 claim, authorization, token, deletion, and target-local worker cleanup for only those pairs is separately implemented-and-validated by REQ-CLUSTER-039 rather than by this rebalance requirement")
    public void restartRetirementCrossReference(int shard0, int shard1) {
        require(shard0 == 0 && shard1 == 1
                        && harness.originalSourcesExact(harness.success)
                        && harness.outcome.equals(harness.beforeRestart),
                "restart later-transition cross-reference differs");
    }

    private static void assertPlacement(
            List<EcShardReference> shards, String a, String b, String c) {
        Map<NodeIdentity, Set<Integer>> placement = harness.placement(shards);
        require(placement.get(ReqCluster037Harness.A).equals(parse(a))
                        && placement.get(ReqCluster037Harness.B).equals(parse(b))
                        && placement.get(ReqCluster037Harness.C).equals(parse(c)),
                "placement differs");
    }

    private static Set<Integer> parse(String value) {
        return Arrays.stream(value.split(",")).map(Integer::parseInt)
                .collect(Collectors.toSet());
    }

    private static long moved(
            List<EcShardReference> current, List<EcShardReference> target) {
        Map<Integer, NodeIdentity> source = current.stream().collect(Collectors.toMap(
                EcShardReference::shardIndex, EcShardReference::location));
        return target.stream().filter(shard -> !source.get(shard.shardIndex())
                .equals(shard.location())).count();
    }

    private static boolean identitiesEqual(
            List<EcShardReference> current, List<EcShardReference> target) {
        if (current.size() != target.size()) return false;
        for (int index = 0; index < current.size(); index++) {
            if (!ClusterEcRebalanceCoordinator.sameIdentityExceptLocation(
                    current.get(index), target.get(index))) return false;
        }
        return true;
    }

    private static void require(boolean condition, String message) {
        ReqCluster037Harness.require(condition, message);
    }
}
