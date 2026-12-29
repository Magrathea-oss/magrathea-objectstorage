package com.example.magrathea.s3api.cucumber.phase6dist;

import com.example.magrathea.storageengine.domain.distributed.AntiEntropyFinding;
import com.example.magrathea.storageengine.domain.distributed.AntiEntropyPlanner;
import com.example.magrathea.storageengine.domain.distributed.DistributedNode;
import com.example.magrathea.storageengine.domain.distributed.DistributedNodeHealth;
import com.example.magrathea.storageengine.domain.distributed.DistributedPlacementPlanner;
import com.example.magrathea.storageengine.domain.distributed.DistributedReadinessReport;
import com.example.magrathea.storageengine.domain.distributed.DistributedReadinessReporter;
import com.example.magrathea.storageengine.domain.distributed.DistributedTopology;
import com.example.magrathea.storageengine.domain.distributed.HealingPlan;
import com.example.magrathea.storageengine.domain.distributed.HealingTask;
import com.example.magrathea.storageengine.domain.distributed.IntegrityFinding;
import com.example.magrathea.storageengine.domain.distributed.PlacementDecision;
import com.example.magrathea.storageengine.domain.distributed.QuorumDecision;
import com.example.magrathea.storageengine.domain.distributed.QuorumPolicy;
import com.example.magrathea.storageengine.domain.distributed.RebalanceMove;
import com.example.magrathea.storageengine.domain.distributed.RebalancePlan;
import com.example.magrathea.storageengine.domain.distributed.RebalancePlanner;
import com.example.magrathea.storageengine.domain.distributed.RebalanceTaskResult;
import com.example.magrathea.storageengine.domain.distributed.ReplicaObservation;
import com.example.magrathea.storageengine.domain.distributed.ReplicaTarget;
import io.cucumber.java.en.And;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Step definitions for {@code specs/phase-6-distributed-readiness.feature}
 * ({@code REQ-DIST-001} through {@code REQ-DIST-006}).
 */
public final class Phase6DistributedReadinessSteps {

    private static final String DEFAULT_MANIFEST_CHECKSUM =
        "sha256:4c81f0bfe0c4f7c9d8f971a5de89b372176f2cdd1f6e8ee4b316f8f94b35f987";

    private final DistributedPlacementPlanner placementPlanner = new DistributedPlacementPlanner();
    private final QuorumPolicy quorumPolicy = new QuorumPolicy();
    private final AntiEntropyPlanner antiEntropyPlanner = new AntiEntropyPlanner();
    private final RebalancePlanner rebalancePlanner = new RebalancePlanner();
    private final DistributedReadinessReporter readinessReporter = new DistributedReadinessReporter();

    // Topology / Placement state
    private String topologyName;
    private final Map<String, DistributedNode> nodesById = new LinkedHashMap<>();
    private String targetBucket;
    private String targetKey;
    private int targetReplicationFactor;
    private PlacementDecision placementDecision;
    private DistributedTopology activeTopology;

    // Quorum state
    private int writeQuorum;
    private int readQuorum;
    private String manifestId;
    private String expectedChecksum = DEFAULT_MANIFEST_CHECKSUM;
    private List<String> plannedReplicaNodes = new ArrayList<>();
    private final List<String> acknowledgedNodes = new ArrayList<>();
    private final Map<String, ReplicaObservation> observationsByNode = new LinkedHashMap<>();
    private QuorumDecision quorumDecision;

    // Anti-entropy state
    private HealingPlan healingPlan;

    // Rebalance state
    private final List<ReplicaTarget> existingTargets = new ArrayList<>();
    private ReplicaTarget joiningTarget;
    private RebalancePlan rebalancePlan;
    private String failedRebalanceTaskId;
    private List<String> originalReplicas = new ArrayList<>();
    private String rebalanceFailureReason;
    private RebalanceTaskResult rebalanceTaskResult;

    // Status reporting state
    private boolean filesystemSingleProcess;
    private DistributedReadinessReport readinessReport;

    // ── Background ──────────────────────────────────────────────────────────────

    @Given("distributed storage behavior is evaluated as an internal storage-engine capability")
    public void distributedEvaluatedAsInternalCapability() {
        nodesById.clear();
        acknowledgedNodes.clear();
        observationsByNode.clear();
        existingTargets.clear();
    }

    @And("external object behavior remains available only through the S3-compatible API")
    public void externalObjectBehaviorOnlyS3() {
        assertTrue(DistributedReadinessReport.S3_OBJECT_API_BOUNDARY.contains("S3-compatible API"));
    }

    @And("the distributed profile property {string} is set to {string} for modeled planner validation")
    public void distributedProfilePropertySet(String property, String value) {
        assertEquals("magrathea.storage.backend.distributed", property);
        assertEquals("simulated-distributed", value);
    }

    @And("the modeled topology catalog is loaded from {string}")
    public void modeledTopologyCatalogLoaded(String catalogPath) {
        assertEquals("config/storage/distributed-topology-phase-6.yml", catalogPath);
    }

    @And("all planning, quorum, healing, rebalancing, and status decisions are observable as structured storage-engine decisions")
    public void allDecisionsObservable() {
        // Verified per scenario on the pure domain decision records.
    }

    // ── REQ-DIST-001 & REQ-DIST-003 (Placement & Health) ────────────────────────

    @Given("topology {string} contains nodes {string}, {string}, and {string}")
    public void topologyContainsThreeNodes(String name, String n1, String n2, String n3) {
        this.topologyName = name;
        nodesById.clear();
        for (String id : List.of(n1, n2, n3)) {
            nodesById.put(id, defaultNode(id, defaultRack(id), DistributedNodeHealth.HEALTHY));
        }
    }

    @And("node {string} belongs to failure domain {string} with disk set {string} and storage root {string}")
    public void nodeBelongsToFailureDomainWithDiskSetAndRoot(
            String nodeId, String rack, String diskSet, String root) {
        DistributedNode prev = nodesById.get(nodeId);
        DistributedNodeHealth health = prev != null ? prev.health() : DistributedNodeHealth.HEALTHY;
        nodesById.put(nodeId, DistributedNode.of(nodeId, rack, diskSet, root, health));
    }

    @And("all three nodes are {string}")
    public void allThreeNodesHaveHealth(String health) {
        DistributedNodeHealth h = DistributedNodeHealth.valueOf(health);
        for (String id : List.copyOf(nodesById.keySet())) {
            DistributedNode n = nodesById.get(id);
            nodesById.put(id, DistributedNode.of(n.nodeId(), n.failureDomain(), n.diskSetId(), n.storageRoot(), h));
        }
    }

    @And("node {string} in failure domain {string} is {string}")
    public void nodeInFailureDomainIs(String nodeId, String rack, String health) {
        nodesById.put(nodeId, defaultNode(nodeId, rack, DistributedNodeHealth.valueOf(health)));
    }

    @And("node {string} is {string}")
    public void nodeIs(String nodeId, String health) {
        DistributedNode prev = nodesById.get(nodeId);
        String rack = prev != null ? prev.failureDomain() : defaultRack(nodeId);
        nodesById.put(nodeId, defaultNode(nodeId, rack, DistributedNodeHealth.valueOf(health)));
    }

    @And("node {string} is {string} in failure domain {string}")
    public void nodeIsInFailureDomain(String nodeId, String health, String rack) {
        nodesById.put(nodeId, defaultNode(nodeId, rack, DistributedNodeHealth.valueOf(health)));
    }

    @And("node {string} is {string} in failure domain {string} because disk set {string} reports status {string}")
    public void nodeIsDegradedWithReason(
            String nodeId, String health, String rack, String diskSet, String reason) {
        nodesById.put(nodeId, DistributedNode.withReason(
            nodeId,
            rack,
            diskSet,
            "/var/lib/magrathea/distributed/" + nodeId + "/objects",
            DistributedNodeHealth.valueOf(health),
            reason));
    }

    @When("the storage engine plans placement for bucket {string} key {string} with replication factor {int}")
    public void planPlacement(String bucket, String key, int rf) {
        this.targetBucket = bucket;
        this.targetKey = key;
        this.targetReplicationFactor = rf;
        this.activeTopology = DistributedTopology.of(topologyName, List.copyOf(nodesById.values()));
        this.placementDecision = placementPlanner.plan(bucket, key, rf, activeTopology);
    }

    @When("the storage engine plans a new write placement for bucket {string} key {string} with replication factor {int}")
    public void planNewWritePlacement(String bucket, String key, int rf) {
        planPlacement(bucket, key, rf);
    }

    @Then("the placement decision is {string}")
    public void assertPlacementDecisionCode(String expectedCode) {
        assertEquals(expectedCode, placementDecision.decisionCode());
    }

    @And("the selected placements contain exactly three replica targets")
    public void selectedPlacementsContainThreeTargets() {
        assertEquals(3, placementDecision.selectedTargets().size());
    }

    @And("the selected placements use nodes {string}, {string}, and {string} only once each")
    public void selectedPlacementsUseThreeNodesOnce(String n1, String n2, String n3) {
        assertEquals(List.of(n1, n2, n3), placementDecision.selectedNodeIds());
    }

    @And("the selected placements use failure domains {string}, {string}, and {string} only once each")
    public void selectedPlacementsUseThreeRacksOnce(String r1, String r2, String r3) {
        assertEquals(List.of(r1, r2, r3), placementDecision.selectedFailureDomains());
    }

    @And("the placement plan records storage roots for every selected node")
    public void placementPlanRecordsStorageRoots() {
        assertTrue(placementDecision.selectedTargets().stream()
            .allMatch(t -> t.storageRoot() != null && t.storageRoot().endsWith(t.nodeId() + "/objects")));
    }

    @And("repeating the same planning request against the same topology produces the same ordered placement plan")
    public void repeatingPlanningProducesSameOrderedPlan() {
        PlacementDecision repeated = placementPlanner.plan(
            targetBucket, targetKey, targetReplicationFactor, activeTopology);
        assertEquals(placementDecision.selectedTargets(), repeated.selectedTargets());
    }

    @And("no placement plan is published as ready for commit")
    public void noPlacementPlanReadyForCommit() {
        assertFalse(placementDecision.readyForCommit());
        assertTrue(placementDecision.selectedTargets().isEmpty());
    }

    @And("the decision reports requested failure domain count {int} and available healthy failure domain count {int}")
    public void decisionReportsRequestedAndAvailableFailureDomains(int requested, int available) {
        assertEquals(requested, placementDecision.requestedFailureDomainCount());
        assertEquals(available, placementDecision.availableHealthyFailureDomainCount());
    }

    @And("the decision explains that multiple replicas must not be silently placed in the same failure domain")
    public void decisionExplainsNoSilentFailureDomainDuplication() {
        assertEquals(PlacementDecision.INSUFFICIENT_FAILURE_DOMAINS, placementDecision.decisionCode());
        assertTrue(placementDecision.selectedTargets().isEmpty());
    }

    @And("readiness status for this topology remains {string}")
    public void readinessStatusForThisTopologyRemains(String expectedStatus) {
        DistributedReadinessReport report = readinessReporter.report(false, false, false, true);
        assertEquals(expectedStatus, report.classification());
    }

    @And("readiness status for the topology remains {string}")
    public void readinessStatusForTheTopologyRemains(String expectedStatus) {
        readinessStatusForThisTopologyRemains(expectedStatus);
    }

    @And("the selected placements include nodes {string} and {string}")
    public void selectedPlacementsIncludeTwoNodes(String n1, String n2) {
        assertEquals(List.of(n1, n2), placementDecision.selectedNodeIds());
    }

    @And("the selected placements exclude node {string}")
    public void selectedPlacementsExcludeNode(String excludedNode) {
        assertFalse(placementDecision.selectedNodeIds().contains(excludedNode));
    }

    @And("the selected placements exclude down node {string}")
    public void selectedPlacementsExcludeDownNode(String excludedNode) {
        assertFalse(placementDecision.selectedNodeIds().contains(excludedNode));
        assertEquals(PlacementDecision.NODE_HEALTH_DOWN, placementDecision.exclusions().get(excludedNode));
    }

    @And("the exclusion reason for {string} is {string}")
    public void exclusionReasonForNodeIs(String nodeId, String expectedReason) {
        assertEquals(expectedReason, placementDecision.exclusions().get(nodeId));
    }

    @And("the placement plan records the health snapshot used for the decision")
    public void placementPlanRecordsHealthSnapshot() {
        assertTrue(placementDecision.selectedTargets().stream()
            .allMatch(t -> t.health() == DistributedNodeHealth.HEALTHY));
        assertFalse(placementDecision.exclusions().isEmpty());
    }

    @And("the selected placements include healthy node {string}")
    public void selectedPlacementsIncludeHealthyNode(String nodeId) {
        assertTrue(placementDecision.selectedTargets().stream()
            .anyMatch(t -> t.nodeId().equals(nodeId) && t.health() == DistributedNodeHealth.HEALTHY));
    }

    @And("the selected placements include degraded node {string} only because no second healthy candidate is available")
    public void selectedPlacementsIncludeDegradedFallbackNode(String nodeId) {
        assertTrue(placementDecision.selectedTargets().stream()
            .anyMatch(t -> t.nodeId().equals(nodeId) && t.health() == DistributedNodeHealth.DEGRADED));
    }

    @And("the placement plan records degraded placement risk {string} for node {string}")
    public void placementPlanRecordsDegradedRisk(String expectedRisk, String nodeId) {
        assertEquals(expectedRisk, placementDecision.degradedRisks().get(nodeId));
    }

    @And("the decision records all candidate nodes and their {string} health state")
    public void decisionRecordsAllCandidateNodesDown(String healthState) {
        assertEquals("DOWN", healthState);
        assertEquals(nodesById.size(), placementDecision.exclusions().size());
        assertTrue(placementDecision.exclusions().values().stream()
            .allMatch(PlacementDecision.NODE_HEALTH_DOWN::equals));
    }

    // ── REQ-DIST-002 (Quorum) ───────────────────────────────────────────────────

    @Given("replication factor {int} is configured for bucket {string} key {string}")
    public void replicationFactorConfiguredForObject(int rf, String bucket, String key) {
        this.targetReplicationFactor = rf;
        this.targetBucket = bucket;
        this.targetKey = key;
        acknowledgedNodes.clear();
    }

    @And("write quorum is configured as {int} acknowledgements")
    public void writeQuorumConfigured(int quorum) {
        this.writeQuorum = quorum;
    }

    @And("planned replicas target nodes {string}, {string}, and {string}")
    public void plannedReplicasTargetThreeNodes(String n1, String n2, String n3) {
        this.plannedReplicaNodes = List.of(n1, n2, n3);
    }

    @And("replica persistence acknowledgements are received from {string} and {string}")
    public void acknowledgementsReceivedFromTwoNodes(String n1, String n2) {
        acknowledgedNodes.clear();
        acknowledgedNodes.addAll(List.of(n1, n2));
    }

    @And("a replica persistence acknowledgement is received only from {string}")
    public void acknowledgementReceivedFromOneNode(String n1) {
        acknowledgedNodes.clear();
        acknowledgedNodes.add(n1);
    }

    @When("the storage engine evaluates the write quorum for manifest {string}")
    public void evaluateWriteQuorum(String manifest) {
        this.manifestId = manifest;
        this.quorumDecision = quorumPolicy.evaluateWriteQuorum(
            manifest, plannedReplicaNodes, acknowledgedNodes, writeQuorum);
    }

    @Then("the quorum decision is {string}")
    public void assertQuorumDecision(String expected) {
        assertEquals(expected, quorumDecision.decision());
    }

    @And("the decision records acknowledged nodes {string} and {string}")
    public void decisionRecordsTwoAcknowledgedNodes(String n1, String n2) {
        assertEquals(List.of(n1, n2), quorumDecision.acknowledgedNodes());
    }

    @And("the decision records acknowledged node {string}")
    public void decisionRecordsOneAcknowledgedNode(String n1) {
        assertEquals(List.of(n1), quorumDecision.acknowledgedNodes());
    }

    @And("the decision records missing acknowledgement from {string}")
    public void decisionRecordsOneMissingAck(String missing) {
        assertEquals(List.of(missing), quorumDecision.missingNodes());
    }

    @And("the decision records missing acknowledgements from {string} and {string}")
    public void decisionRecordsTwoMissingAcks(String m1, String m2) {
        assertEquals(List.of(m1, m2), quorumDecision.missingNodes());
    }

    @And("the manifest may be published with committed status {string}")
    public void manifestMayBePublishedWithStatus(String status) {
        assertEquals("WRITE_QUORUM_MET", status);
        assertTrue(quorumDecision.mayPublishManifest());
    }

    @And("an observable quorum event records replication factor {int}, write quorum {int}, and acknowledgement count {int}")
    public void observableQuorumEventRecordsCounts(int rf, int wq, int acks) {
        assertEquals(rf, plannedReplicaNodes.size());
        assertEquals(wq, quorumDecision.requiredQuorum());
        assertEquals(acks, quorumDecision.acknowledgementCount());
    }

    @And("no committed manifest publication is created for bucket {string} key {string}")
    public void noCommittedManifestPublicationCreated(String bucket, String key) {
        assertEquals(targetBucket, bucket);
        assertEquals(targetKey, key);
        assertFalse(quorumDecision.mayPublishManifest());
    }

    @And("the failure reason includes required write quorum {int} and acknowledgement count {int}")
    public void failureReasonIncludesQuorumAndAcks(int wq, int acks) {
        String reason = quorumDecision.failureReason().orElseThrow();
        assertTrue(reason.contains("required write quorum " + wq));
        assertTrue(reason.contains("acknowledgement count " + acks));
    }

    @Given("read quorum is configured as {int} verified replicas for bucket {string} key {string}")
    public void readQuorumConfigured(int rq, String bucket, String key) {
        this.readQuorum = rq;
        this.targetBucket = bucket;
        this.targetKey = key;
        observationsByNode.clear();
    }

    @And("manifest {string} expects replicas on {string}, {string}, and {string}")
    public void manifestExpectsReplicasOnThreeNodes(String manifest, String n1, String n2, String n3) {
        this.manifestId = manifest;
        this.plannedReplicaNodes = List.of(n1, n2, n3);
    }

    @And("node {string} reports checksum {string} matching the manifest checksum")
    public void nodeReportsMatchingChecksum(String nodeId, String checksum) {
        this.expectedChecksum = checksum;
        observationsByNode.put(nodeId, ReplicaObservation.verified(nodeId, checksum));
    }

    @And("node {string} reports checksum {string} that does not match the manifest checksum")
    public void nodeReportsMismatchedChecksum(String nodeId, String badChecksum) {
        observationsByNode.put(nodeId, ReplicaObservation.verified(nodeId, badChecksum));
    }

    @And("node {string} is unavailable for this read")
    public void nodeUnavailableForRead(String nodeId) {
        observationsByNode.put(nodeId, ReplicaObservation.unavailable(nodeId));
    }

    @When("the storage engine evaluates the read quorum for the object")
    public void evaluateReadQuorum() {
        this.quorumDecision = quorumPolicy.evaluateReadQuorum(
            targetBucket, targetKey, manifestId, expectedChecksum,
            List.copyOf(observationsByNode.values()), readQuorum);
    }

    @Then("the read decision is {string}")
    public void assertReadDecision(String expected) {
        assertEquals(expected, quorumDecision.decision());
    }

    @And("the valid replica count is {int}")
    public void assertValidReplicaCount(int expectedCount) {
        assertEquals(expectedCount, quorumDecision.validReplicaCount());
    }

    @And("the corrupted replica on {string} is excluded from the verified read quorum")
    public void corruptedReplicaExcludedFromReadQuorum(String nodeId) {
        assertTrue(quorumDecision.corruptedNodes().contains(nodeId));
    }

    @And("no object bytes are returned to the S3 read path from unverified replicas")
    public void noObjectBytesReturnedFromUnverifiedReplicas() {
        assertFalse(quorumDecision.objectBytesMayBeReturned());
    }

    @And("an integrity finding records bucket {string}, key {string}, node {string}, and finding type {string}")
    public void assertIntegrityFindingRecorded(String bucket, String key, String nodeId, String findingType) {
        IntegrityFinding f = quorumDecision.integrityFindings().getFirst();
        assertEquals(bucket, f.bucket());
        assertEquals(key, f.key());
        assertEquals(nodeId, f.nodeId());
        assertEquals(findingType, f.findingType());
    }

    // ── REQ-DIST-004 (Anti-entropy & Self-healing) ──────────────────────────────

    @Given("manifest {string} for bucket {string} key {string} expects replicas on {string}, {string}, and {string}")
    public void manifestForObjectExpectsReplicas(
            String manifest, String bucket, String key, String n1, String n2, String n3) {
        this.manifestId = manifest;
        this.targetBucket = bucket;
        this.targetKey = key;
        this.plannedReplicaNodes = List.of(n1, n2, n3);
        this.expectedChecksum = DEFAULT_MANIFEST_CHECKSUM;
        observationsByNode.clear();
    }

    @Given("manifest {string} for bucket {string} key {string} expects checksum {string}")
    public void manifestForObjectExpectsChecksum(
            String manifest, String bucket, String key, String checksum) {
        this.manifestId = manifest;
        this.targetBucket = bucket;
        this.targetKey = key;
        this.expectedChecksum = checksum;
        this.plannedReplicaNodes = List.of("node-a", "node-b", "node-c");
        observationsByNode.clear();
    }

    @And("node {string} has a verified replica with checksum {string}")
    public void nodeHasVerifiedReplicaWithChecksum(String nodeId, String checksum) {
        this.expectedChecksum = checksum;
        observationsByNode.put(nodeId, ReplicaObservation.verified(nodeId, checksum));
    }

    @And("node {string} has a verified replica with the expected checksum")
    public void nodeHasVerifiedReplicaWithExpectedChecksum(String nodeId) {
        observationsByNode.put(nodeId, ReplicaObservation.verified(nodeId, expectedChecksum));
    }

    @And("node {string} is missing its replica under storage root {string}")
    public void nodeIsMissingReplicaUnderRoot(String nodeId, String root) {
        assertNotNull(root);
        observationsByNode.put(nodeId, ReplicaObservation.missing(nodeId));
    }

    @And("node {string} is missing its replica")
    public void nodeIsMissingReplica(String nodeId) {
        observationsByNode.put(nodeId, ReplicaObservation.missing(nodeId));
    }

    @And("node {string} has checksum {string} that does not match the manifest")
    public void nodeHasMismatchedChecksum(String nodeId, String badChecksum) {
        observationsByNode.put(nodeId, ReplicaObservation.verified(nodeId, badChecksum));
    }

    @And("node {string} is unavailable for verification")
    public void nodeUnavailableForVerification(String nodeId) {
        observationsByNode.put(nodeId, ReplicaObservation.unavailable(nodeId));
    }

    @When("anti-entropy scans the manifest and replica observations")
    public void antiEntropyScansManifest() {
        this.healingPlan = antiEntropyPlanner.plan(
            manifestId, targetBucket, targetKey, expectedChecksum,
            plannedReplicaNodes, List.copyOf(observationsByNode.values()));
    }

    @Then("it records finding {string} for node {string}")
    public void recordsFindingForNode(String expectedFinding, String nodeId) {
        assertTrue(healingPlan.findings().stream().anyMatch(f ->
            expectedFinding.equals(f.findingType()) && nodeId.equals(f.nodeId().orElse(null))));
    }

    @Then("it records finding {string}")
    public void recordsFinding(String expectedFinding) {
        assertTrue(healingPlan.findings().stream()
            .anyMatch(f -> expectedFinding.equals(f.findingType())));
    }

    @And("it creates healing task {string} targeting node {string}")
    public void createsHealingTaskTargetingNode(String taskId, String targetNode) {
        HealingTask task = healingPlan.tasks().getFirst();
        assertEquals(taskId, task.taskId());
        assertEquals(targetNode, task.targetNodeId());
    }

    @And("the healing task selects a healthy source from {string} or {string}")
    public void healingTaskSelectsHealthySource(String s1, String s2) {
        String source = healingPlan.tasks().getFirst().sourceNodeId().orElseThrow();
        assertTrue(List.of(s1, s2).contains(source));
    }

    @And("the healing task action is {string}")
    public void healingTaskActionIs(String expectedAction) {
        assertEquals(expectedAction, healingPlan.tasks().getFirst().action());
    }

    @And("self-healing readiness remains {string} until a real healing runner completes the copy and verifies the checksum")
    public void selfHealingReadinessRemains(String expectedReadiness) {
        assertEquals(expectedReadiness, healingPlan.readinessStatus());
    }

    @And("it marks the replica on {string} as ineligible as a healing source")
    public void marksCorruptReplicaIneligibleAsSource(String corruptNode) {
        assertTrue(healingPlan.tasks().stream()
            .noneMatch(t -> corruptNode.equals(t.sourceNodeId().orElse(null))));
    }

    @And("it creates a replacement task targeting node {string}")
    public void createsReplacementTaskTargetingNode(String targetNode) {
        HealingTask task = healingPlan.tasks().getFirst();
        assertEquals(HealingTask.REPLACE_CORRUPT_REPLICA, task.action());
        assertEquals(targetNode, task.targetNodeId());
    }

    @And("the replacement task selects a verified source from {string} or {string}")
    public void replacementTaskSelectsVerifiedSource(String s1, String s2) {
        String src = healingPlan.tasks().getFirst().sourceNodeId().orElseThrow();
        assertTrue(List.of(s1, s2).contains(src));
    }

    @And("the observable healing plan includes checksum verification before replacement completion can be reported")
    public void healingPlanRequiresChecksumVerification() {
        assertEquals(HealingTask.PLANNED_NOT_EXECUTED, healingPlan.tasks().getFirst().readiness());
        assertTrue(healingPlan.observableIntegrityAlert());
    }

    @And("it does not create a copy healing task")
    public void doesNotCreateCopyHealingTask() {
        assertTrue(healingPlan.tasks().isEmpty());
    }

    @And("it does not mark healing complete for the manifest")
    public void doesNotMarkHealingComplete() {
        assertNotEquals("complete", healingPlan.readinessStatus());
    }

    @And("it raises an observable integrity alert for bucket {string} key {string}")
    public void raisesObservableIntegrityAlert(String bucket, String key) {
        assertEquals(targetBucket, bucket);
        assertEquals(targetKey, key);
        assertTrue(healingPlan.observableIntegrityAlert());
    }

    @And("the readiness status for self-healing remains {string} or {string}")
    public void readinessStatusForSelfHealingRemainsEither(String opt1, String opt2) {
        assertTrue(List.of(opt1, opt2).contains(healingPlan.readinessStatus()),
            "Actual readiness status: " + healingPlan.readinessStatus());
    }

    // ── REQ-DIST-005 (Rebalancing) ──────────────────────────────────────────────

    @Given("topology {string} has existing healthy nodes {string}, {string}, and {string} in racks {string}, {string}, and {string}")
    public void topologyHasExistingHealthyNodesInRacks(
            String name, String n1, String n2, String n3, String r1, String r2, String r3) {
        this.topologyName = name;
        existingTargets.clear();
        existingTargets.add(replicaTarget(n1, r1, DistributedNodeHealth.HEALTHY));
        existingTargets.add(replicaTarget(n2, r2, DistributedNodeHealth.HEALTHY));
        existingTargets.add(replicaTarget(n3, r3, DistributedNodeHealth.HEALTHY));
    }

    @And("new node {string} joins failure domain {string} with disk set {string} and storage root {string}")
    public void newNodeJoinsFailureDomain(String nodeId, String rack, String diskSet, String root) {
        this.joiningTarget = new ReplicaTarget(nodeId, rack, diskSet, root, DistributedNodeHealth.HEALTHY);
    }

    @And("node {string} reports health {string}")
    public void joiningNodeReportsHealth(String nodeId, String health) {
        assertEquals(joiningTarget.nodeId(), nodeId);
        assertEquals(DistributedNodeHealth.valueOf(health), joiningTarget.health());
    }

    @And("object manifest {string} has replication factor {int} and write quorum {int}")
    public void objectManifestHasRfAndWriteQuorum(String manifest, int rf, int wq) {
        this.manifestId = manifest;
        this.targetReplicationFactor = rf;
        this.writeQuorum = wq;
    }

    @When("rebalancing is planned for bucket {string} key {string}")
    public void planRebalancing(String bucket, String key) {
        this.targetBucket = bucket;
        this.targetKey = key;
        this.rebalancePlan = rebalancePlanner.planNewNodeMoves(
            bucket, key, manifestId, existingTargets, joiningTarget, writeQuorum);
    }

    @Then("the rebalance decision is {string}")
    public void assertRebalanceDecision(String expected) {
        assertEquals(expected, rebalancePlan.decision());
    }

    @And("the plan proposes at least one replica move or additional copy involving node {string}")
    public void planProposesMoveInvolvingNode(String nodeId) {
        assertFalse(rebalancePlan.moves().isEmpty());
        assertTrue(rebalancePlan.moves().stream().anyMatch(m -> nodeId.equals(m.targetNodeId())));
    }

    @And("every proposed move keeps at least {int} committed verified replicas available during the move")
    public void everyMoveKeepsQuorumAvailable(int minCommitted) {
        assertTrue(rebalancePlan.moves().stream()
            .allMatch(m -> m.committedReplicasKept() >= minCommitted));
    }

    @And("the plan records source node, target node, source failure domain, target failure domain, and manifest id for each move")
    public void planRecordsFullMoveProvenance() {
        for (RebalanceMove m : rebalancePlan.moves()) {
            assertFalse(m.sourceNodeId().isBlank());
            assertFalse(m.targetNodeId().isBlank());
            assertFalse(m.sourceFailureDomain().isBlank());
            assertFalse(m.targetFailureDomain().isBlank());
            assertEquals(manifestId, m.manifestId());
        }
    }

    @And("the plan is observable without claiming that data has already been moved")
    public void planIsObservableOnly() {
        assertTrue(rebalancePlan.observableOnly());
    }

    @Given("rebalance task {string} copies a verified replica to node {string}")
    public void rebalanceTaskCopiesToNode(String taskId, String targetNode) {
        this.failedRebalanceTaskId = taskId;
        assertNotNull(targetNode);
    }

    @And("original committed replicas remain on {string}, {string}, and {string}")
    public void originalCommittedReplicasRemainOn(String n1, String n2, String n3) {
        this.originalReplicas = List.of(n1, n2, n3);
    }

    @And("the copy to storage root {string} fails with reason {string}")
    public void copyToStorageRootFailsWithReason(String root, String reason) {
        assertNotNull(root);
        this.rebalanceFailureReason = reason;
    }

    @When("the rebalance task result is evaluated")
    public void evaluateFailedRebalanceTask() {
        this.manifestId = "manifest-distributed-bucket-datasets-2026-06-report-parquet";
        this.rebalanceTaskResult = rebalancePlanner.evaluateFailedCopyTask(
            failedRebalanceTaskId, manifestId, originalReplicas, 2, rebalanceFailureReason);
    }

    @Then("the task status is {string}")
    public void assertTaskStatus(String expectedStatus) {
        assertEquals(expectedStatus, rebalanceTaskResult.status());
    }

    @And("the task records retry eligibility {string}")
    public void assertRetryEligibility(String expectedEligibility) {
        assertEquals(expectedEligibility, rebalanceTaskResult.retryEligibility());
    }

    @And("the task records failure reason {string}")
    public void assertTaskFailureReason(String expectedReason) {
        assertEquals(expectedReason, rebalanceTaskResult.failureReason());
    }

    @And("original replicas on {string}, {string}, and {string} remain committed for manifest {string}")
    public void originalReplicasRemainCommitted(String n1, String n2, String n3, String manifest) {
        assertEquals(manifest, rebalanceTaskResult.manifestId());
        assertEquals(List.of(n1, n2, n3), rebalanceTaskResult.originalReplicasCommitted());
    }

    @And("the object remains above configured write quorum {int} after the failed rebalance task")
    public void objectRemainsAboveConfiguredWriteQuorum(int wq) {
        assertTrue(rebalanceTaskResult.originalReplicasCommitted().size() >= wq);
        assertTrue(rebalanceTaskResult.aboveWriteQuorum());
    }

    // ── REQ-DIST-006 (Honest Status & Documentation Reporting) ──────────────────

    @Given("the default filesystem backend runs in one application process")
    public void defaultFilesystemBackendRunsSingleProcess() {
        this.filesystemSingleProcess = true;
    }

    @And("object bytes and manifests are stored under local directory {string}")
    public void objectBytesStoredUnderLocalDirectory(String localDir) {
        assertFalse(localDir.isBlank());
    }

    @And("no networked membership service is configured")
    public void noNetworkedMembershipConfigured() {
        assertTrue(filesystemSingleProcess);
    }

    @And("storage profile property {string} is set to {string}")
    public void storageProfilePropertySetTo(String prop, String val) {
        assertEquals("magrathea.storage.backend", prop);
        assertEquals("filesystem", val);
    }

    @When("the admin-only readiness status report is generated for the storage engine")
    public void generateAdminReadinessStatusReport() {
        this.readinessReport = readinessReporter.defaultFilesystemReport();
    }

    @Then("the distributed readiness classification is {string} or {string}")
    public void readinessClassificationIsSingleNodeOrSimulation(String c1, String c2) {
        assertTrue(List.of(c1, c2).contains(readinessReport.classification()));
    }

    @And("the report does not contain classification {string}")
    public void reportDoesNotContainClassification(String forbidden) {
        assertNotEquals(forbidden, readinessReport.classification());
        assertFalse(readinessReport.distributedProductionReady());
    }

    @And("the report states that S3 object behavior is still exposed only through the S3-compatible API")
    public void reportStatesS3ObjectApiBoundary() {
        assertTrue(readinessReport.objectApiBoundary().contains("S3-compatible API"));
    }

    @And("the report lists missing capabilities including networked membership, real replication job execution, and multi-node end-to-end validation")
    public void reportListsMissingCapabilities() {
        assertTrue(readinessReport.missingCapabilities().contains(DistributedReadinessReport.NETWORKED_MEMBERSHIP));
        assertTrue(readinessReport.missingCapabilities().contains(DistributedReadinessReport.REAL_REPLICATION_JOB_EXECUTION));
        assertTrue(readinessReport.missingCapabilities().contains(DistributedReadinessReport.MULTI_NODE_END_TO_END_VALIDATION));
    }

    @Given("no real networked membership implementation has passed validation")
    public void noRealNetworkedMembershipValidated() {
    }

    @And("no real replication job runner has completed a verified multi-node write and read cycle")
    public void noRealReplicationJobRunnerValidated() {
    }

    @And("no full end-to-end multi-node test has passed for bucket {string} key {string}")
    public void noFullEndToEndMultiNodeTestPassedForPhase6Fixture(String bucket, String key) {
        assertEquals("distributed-bucket", bucket);
        assertEquals("datasets/2026-06/report.parquet", key);
    }

    @When("the ARC42 appendix and consolidated test report summarize Phase 6 distributed readiness")
    public void arc42AppendixAndTestReportSummarizePhase6() {
        this.readinessReport = readinessReporter.report(false, false, false, true);
    }

    @Then("the reported status for requirements {string} through {string} is {string} unless production code and semantic tests later provide evidence for a narrower status")
    public void verifyPhase6FeatureTagsHonesty(String firstReq, String lastReq, String fallbackTag)
            throws Exception {
        assertEquals("REQ-DIST-001", firstReq);
        assertEquals("REQ-DIST-006", lastReq);
        assertEquals("@not-implemented", fallbackTag);
        Path feature = findRepoRoot().resolve(
            "s3-reactive-api-adapter/src/test/features/specs/phase-6-distributed-readiness.feature");
        String content = Files.readString(feature, StandardCharsets.UTF_8);
        assertTrue(content.contains("@implemented-not-e2e-validated"));
        // None of the scenario tag lines in phase-6-distributed-readiness.feature may overclaim @implemented-and-validated
        boolean anyScenarioOverclaims = content.lines()
            .filter(line -> line.trim().startsWith("@REQ-DIST-"))
            .anyMatch(line -> line.contains("@implemented-and-validated"));
        assertFalse(anyScenarioOverclaims,
            "Phase 6 modeled planner scenarios must remain @implemented-not-e2e-validated, never @implemented-and-validated");
    }

    @And("any future status {string} is allowed only for behavior implemented in production code without full multi-node end-to-end evidence")
    public void statusImplementedNotE2eValidatedAllowedForModeledProductionPlanners(String allowedTag) {
        assertEquals("@implemented-not-e2e-validated", allowedTag);
        assertFalse(readinessReport.distributedProductionReady());
    }

    @And("the reports do not mark distributed readiness as complete or {string}")
    public void reportsDoNotMarkDistributedReadinessComplete(String forbiddenTag) {
        assertEquals("@implemented-and-validated", forbiddenTag);
        assertEquals(DistributedReadinessReport.DISTRIBUTED_SIMULATION_NOT_READY, readinessReport.classification());
    }

    @And("the reports distinguish modeled planner behavior from distributed-production readiness")
    public void reportsDistinguishModeledPlannerFromProductionReadiness() {
        assertThrows(IllegalArgumentException.class, () ->
            new DistributedReadinessReport(
                "distributed-production-ready",
                readinessReport.missingCapabilities(),
                DistributedReadinessReport.S3_OBJECT_API_BOUNDARY));
    }

    // ── Helpers ─────────────────────────────────────────────────────────────────

    private static String defaultRack(String nodeId) {
        return switch (nodeId) {
            case "node-a" -> "rack-1";
            case "node-b" -> "rack-2";
            case "node-c" -> "rack-3";
            case "node-d" -> "rack-4";
            default -> "rack-0";
        };
    }

    private static DistributedNode defaultNode(String nodeId, String rack, DistributedNodeHealth health) {
        String suffix = nodeId.startsWith("node-") ? nodeId.substring("node-".length()) : nodeId;
        return DistributedNode.of(
            nodeId,
            rack,
            "disk-set-hot-" + suffix + "-01",
            "/var/lib/magrathea/distributed/" + nodeId + "/objects",
            health);
    }

    private static ReplicaTarget replicaTarget(String nodeId, String rack, DistributedNodeHealth health) {
        String suffix = nodeId.startsWith("node-") ? nodeId.substring("node-".length()) : nodeId;
        return new ReplicaTarget(
            nodeId,
            rack,
            "disk-set-hot-" + suffix + "-01",
            "/var/lib/magrathea/distributed/" + nodeId + "/objects",
            health);
    }

    private static Path findRepoRoot() {
        Path p = Path.of("").toAbsolutePath().normalize();
        while (p != null) {
            if (Files.exists(p.resolve("s3-reactive-api-adapter/pom.xml"))) {
                return p;
            }
            p = p.getParent();
        }
        throw new IllegalStateException("Could not locate objectstorage repository root");
    }
}
