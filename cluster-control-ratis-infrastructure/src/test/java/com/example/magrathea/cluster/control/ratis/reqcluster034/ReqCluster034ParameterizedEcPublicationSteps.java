package com.example.magrathea.cluster.control.ratis.reqcluster034;

import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.ParameterizedEcCodecEvidence;
import io.cucumber.java.AfterAll;
import io.cucumber.java.BeforeAll;
import io.cucumber.java.en.*;
import java.time.Duration;
import java.util.*;

/** Executable evidence for versioned parameterized publication and fixed-only lifecycle fencing. */
public final class ReqCluster034ParameterizedEcPublicationSteps {
    private static ReqCluster034Harness harness;

    private ClusterEcGeometry geometry;
    private EcPublicationProposal proposal;
    private ObjectReferenceGeneration outcome;
    private ObjectReferenceGeneration beforeRestart;
    private ObjectReferenceGeneration replayed;
    private ObjectReferenceGeneration legacy;
    private List<ClusterEcGeometry> safe;
    private int accepted;
    private int rejected;
    private int publicationsBeforeFailures;
    private int parameterizedCommandType;
    private int parameterizedCommandLength;
    private int legacyCommandType;
    private String key;

    @BeforeAll
    public static void beforeAll() throws Exception {
        harness = new ReqCluster034Harness();
    }

    @AfterAll
    public static void afterAll() {
        if (harness != null) harness.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        Assertions.assertEquals("REQ-CLUSTER-034", requirement);
        Assertions.assertTrue(mode.contains("Ratis"));
    }

    @Given("all {int} fixed-three-node-safe geometries have one complete deterministically placed schema-3 stripe")
    public void allSafeGeometries(int expected) {
        safe = harness.safeGeometries();
        Assertions.assertEquals(expected, safe.size());
        safe.forEach(geometry -> {
            List<EcShardReference> shards = harness.shards(geometry,
                    "all-safe-" + geometry.dataShards() + '-' + geometry.parityShards());
            Assertions.assertEquals(geometry.totalShards(), shards.size());
            Assertions.assertEquals(3, shards.stream().map(EcShardReference::location).distinct().count());
        });
    }

    @When("the parameterized publication barrier evaluates exact operation, artifact, location, length, SHA-256, topology epoch, and policy epoch evidence")
    public void evaluateEveryBarrier() {
        accepted = 0;
        for (ClusterEcGeometry candidate : safe) {
            String suffix = candidate.dataShards() + "-" + candidate.parityShards();
            ObjectReferenceGeneration reference = harness.publish(candidate,
                    "all-safe/" + suffix + ".bin", "all-safe-" + suffix);
            Assertions.assertNotNull(reference);
            accepted++;
        }
    }

    @Then("each geometry accepts exactly k+m unique durable acknowledgements")
    public void everyGeometryAccepted() {
        Assertions.assertEquals(34, accepted);
        for (ClusterEcGeometry candidate : safe) {
            ObjectReferenceGeneration reference = harness.reference("all-safe/"
                    + candidate.dataShards() + '-' + candidate.parityShards() + ".bin");
            Assertions.assertEquals(candidate.totalShards(), reference.ecShards().size());
            Assertions.assertEquals(candidate, reference.ecGeometry());
        }
    }

    @Then("missing, conflicting, stale-geometry, wrong-location, wrong-operation, or non-durable evidence invokes no consensus command")
    public void malformedEvidenceNeverInvokesConsensus() {
        ClusterEcGeometry candidate = ClusterEcGeometry.of(3, 4);
        publicationsBeforeFailures = harness.consensusPublications.get();
        EcPublicationProposal base = harness.proposal(candidate, "barrier/rejected.bin",
                "barrier-rejected", 0, ReqCluster034Harness.TOPOLOGY,
                ReqCluster034Harness.POLICY, true);
        expectFailure(() -> new EcReferencePublicationService(harness.countingControl)
                .publish(harness.proposal(candidate, "barrier/missing.bin", "missing", 0,
                        ReqCluster034Harness.TOPOLOGY, ReqCluster034Harness.POLICY, false)).block());
        expectFailure(() -> publishWithAcknowledgements(base, conflicting(base)));
        expectFailure(() -> publishWithShards(base, mixedGeometry(base.shards())));
        expectFailure(() -> publishWithAcknowledgements(base,
                replaceAcknowledgement(base, 0, acknowledgement(base, 0,
                        "wrong-operation", base.shards().get(0).location(), true))));
        expectFailure(() -> publishWithAcknowledgements(base,
                replaceAcknowledgement(base, 0, acknowledgement(base, 0,
                        base.operationId(), ReqCluster034Harness.B, true))));
        expectFailure(() -> publishWithAcknowledgements(base,
                replaceAcknowledgement(base, 0, acknowledgement(base, 0,
                        base.operationId(), base.shards().get(0).location(), false))));
        Assertions.assertEquals(publicationsBeforeFailures,
                harness.consensusPublications.get());
    }

    @Given("geometry {string} has seven exact durable acknowledgements for generation {int} under topology epoch {string} and policy epoch {string}")
    public void exactEc34(String identity, int generation, String topology, String policy) {
        Assertions.assertEquals("EC_3_4", identity);
        Assertions.assertEquals(0, generation);
        geometry = ClusterEcGeometry.of(3, 4);
        key = "geometry/ec-3-4.bin";
        proposal = harness.proposal(geometry, key, "publish-ec-3-4-g1", 0,
                topology, policy, true);
        Assertions.assertEquals(7, proposal.acknowledgements().size());
    }

    @When("the versioned parameterized publication command is committed for bucket {string} and key {string}")
    public void commitParameterized(String bucket, String expectedKey) {
        Assertions.assertEquals(ReqCluster034Harness.BUCKET, bucket);
        Assertions.assertEquals(key, expectedKey);
        outcome = new EcReferencePublicationService(harness.countingControl)
                .publish(proposal).block(Duration.ofSeconds(20));
        parameterizedCommandType = ParameterizedEcCodecEvidence.commandType(proposal);
        parameterizedCommandLength = ParameterizedEcCodecEvidence.commandLength(proposal);
        beforeRestart = outcome;
    }

    @Then("generation {int} records layout {string}, geometry {string}, all seven shard identities, and no payload bytes")
    public void exactParameterizedReference(int generation, String layout, String identity) {
        Assertions.assertEquals(generation, outcome.generation());
        Assertions.assertEquals(ClusterStorageLayout.valueOf(layout), outcome.storageLayout());
        Assertions.assertEquals(identity, outcome.ecGeometry().identity());
        Assertions.assertEquals(7, outcome.ecShards().size());
        Assertions.assertTrue(parameterizedCommandLength < 8_192,
                "bounded metadata command unexpectedly contains bulk payload");
    }

    @Then("the command encoding is distinct from legacy fixed EC {int}+{int} publication")
    public void distinctEncoding(int k, int m) {
        EcPublicationProposal fixed = harness.proposal(ClusterEcGeometry.of(k, m),
                "codec/fixed.bin", "codec-fixed", 0, ReqCluster034Harness.TOPOLOGY,
                ReqCluster034Harness.POLICY, true);
        legacyCommandType = ParameterizedEcCodecEvidence.commandType(fixed);
        Assertions.assertEquals(5, parameterizedCommandType);
        Assertions.assertEquals(3, legacyCommandType);
        Assertions.assertTrue(
                ParameterizedEcCodecEvidence.rejectsUnknownParameterizedCommandVersion(proposal));
        Assertions.assertTrue(
                ParameterizedEcCodecEvidence.preservesHistoricalFixedEc42Command(fixed));
    }

    @When("all voters snapshot and restart from their original non-empty identity and Ratis roots")
    public void snapshotRestart() {
        harness.snapshotAndRestart();
    }

    @Then("the same generation, geometry, shard facts, and locations are restored exactly")
    public void restoredExactly() {
        outcome = harness.reference(key);
        Assertions.assertEquals(beforeRestart, outcome);
        Assertions.assertTrue(harness.latestSnapshotsUseSchema4);
        Assertions.assertEquals(beforeRestart,
                ParameterizedEcCodecEvidence.referenceRoundTrip(beforeRestart));
        Assertions.assertTrue(ParameterizedEcCodecEvidence
                .rejectsUnknownParameterizedReferenceVersion(beforeRestart));
    }

    @Given("generation {int} for operation {string} was committed but its success response was lost")
    public void responseWasLost(int expectedGeneration, String operation) {
        geometry = ClusterEcGeometry.of(3, 4);
        key = "replay/ec-3-4.bin";
        proposal = harness.proposal(geometry, key, operation, 0,
                ReqCluster034Harness.TOPOLOGY, ReqCluster034Harness.POLICY, true);
        ObjectReferenceGeneration ignored = new EcReferencePublicationService(harness.countingControl)
                .publish(proposal).block(Duration.ofSeconds(20));
        Assertions.assertEquals(expectedGeneration, Objects.requireNonNull(ignored).generation());
        beforeRestart = ignored;
    }

    @When("the exact operation is replayed against prior generation {int}")
    public void replay(int prior) {
        Assertions.assertEquals(prior, proposal.priorGeneration());
        replayed = new EcReferencePublicationService(harness.countingControl)
                .publish(proposal).block(Duration.ofSeconds(20));
    }

    @Then("Ratis returns generation {int} without committing generation {int} or changing any geometry fact")
    public void replayIsIdempotent(int returned, int forbidden) {
        Assertions.assertEquals(returned, replayed.generation());
        Assertions.assertNotEquals(forbidden, replayed.generation());
        Assertions.assertEquals(beforeRestart, replayed);
    }

    @Then("a separate legacy EC {int}+{int} reference still uses layout {string} and its historical shard encoding")
    public void legacyCoexists(int k, int m, String layout) {
        EcPublicationProposal legacyProposal = harness.proposal(ClusterEcGeometry.of(k, m),
                "legacy/ec-4-2.bin", "legacy-ec-4-2-g1", 0,
                ReqCluster034Harness.TOPOLOGY, ReqCluster034Harness.POLICY, true);
        legacy = new EcReferencePublicationService(harness.countingControl)
                .publish(legacyProposal).block(Duration.ofSeconds(20));
        Assertions.assertEquals(ClusterStorageLayout.valueOf(layout), legacy.storageLayout());
        Assertions.assertEquals(3, ParameterizedEcCodecEvidence.commandType(legacyProposal));
        Assertions.assertTrue(ParameterizedEcCodecEvidence
                .preservesHistoricalFixedEc42Command(legacyProposal));
        Assertions.assertEquals(legacy,
                ParameterizedEcCodecEvidence.referenceRoundTrip(legacy));
    }

    @Then("restart restores both layouts without translating either reference")
    public void restartRestoresBoth() {
        harness.snapshotAndRestart();
        Assertions.assertTrue(harness.latestSnapshotsUseSchema4);
        Assertions.assertEquals(replayed, harness.reference(key));
        Assertions.assertEquals(legacy, harness.reference("legacy/ec-4-2.bin"));
    }

    @Given("a complete {string} proposal was prepared against generation {int} and committed fixed A\\/B\\/C membership")
    public void preparedForFencing(String identity, int prior) {
        Assertions.assertEquals("EC_3_4", identity);
        geometry = ClusterEcGeometry.of(3, 4);
        proposal = harness.proposal(geometry, "fencing/rejected.bin", "fencing-base",
                prior, ReqCluster034Harness.TOPOLOGY, ReqCluster034Harness.POLICY, true);
        publicationsBeforeFailures = harness.consensusPublications.get();
    }

    @When("its k, m, shard geometry, placement, topology epoch, policy epoch, or prior generation differs at the publication or consensus validation boundary")
    public void rejectContradictions() {
        expectFailure(() -> publishWithShards(proposal, mixedGeometry(proposal.shards())));
        expectFailure(() -> publishWithShards(proposal, wrongPlacement(proposal.shards())));
        expectFailure(() -> harness.publish(geometry, "fencing/stale-topology.bin",
                "stale-topology", 0, "topology-stale", ReqCluster034Harness.POLICY, true));
        expectFailure(() -> harness.publish(geometry, "fencing/stale-policy.bin",
                "stale-policy", 0, ReqCluster034Harness.TOPOLOGY, "policy-stale", true));
        expectFailure(() -> harness.publish(geometry, "fencing/stale-generation.bin",
                "stale-generation", 7, ReqCluster034Harness.TOPOLOGY,
                ReqCluster034Harness.POLICY, true));
        expectFailure(() -> harness.shards(ClusterEcGeometry.of(3, 1), "unsafe-3-1"));
    }

    @Then("every stale or contradictory proposal receives a typed failure without an authoritative reference")
    public void typedFailures() {
        Assertions.assertEquals(6, rejected);
        Assertions.assertNull(harness.reference("fencing/rejected.bin"));
        Assertions.assertNull(harness.reference("fencing/stale-topology.bin"));
        Assertions.assertNull(harness.reference("fencing/stale-policy.bin"));
        Assertions.assertNull(harness.reference("fencing/stale-generation.bin"));
        Assertions.assertTrue(harness.consensusPublications.get() > publicationsBeforeFailures,
                "epoch and generation failures must be validated by the state machine");
    }

    @Then("no fallback to EC {int}+{int}, reduced shard set, whole-object replication, or payload-in-Ratis path is permitted")
    public void noFallback(int k, int m) {
        Assertions.assertEquals(4, k); Assertions.assertEquals(2, m);
        Assertions.assertNull(harness.reference("fencing/rejected.bin"));
    }

    @Given("one current authoritative {string} generation is available after restart")
    public void parameterizedAfterRestart(String identity) {
        geometry = ClusterEcGeometry.of(3, 4);
        key = "lifecycle/ec-3-4.bin";
        beforeRestart = harness.publish(geometry, key, "lifecycle-ec-3-4-g1");
        harness.snapshotAndRestart();
        outcome = harness.reference(key);
        Assertions.assertEquals(identity, outcome.ecGeometry().identity());
    }

    @When("parameterized rebalance, retirement, or cleanup evaluates that reference")
    public void fixedOnlyLifecyclesEvaluate() {
        expectFailure(() -> new EcRebalancePublicationService(harness.rawControl)
                .publish(new EcRebalanceProposal(outcome.bucket(), outcome.objectKey(),
                        outcome.generation(), "forbidden-rebalance", outcome.length(),
                        outcome.sha256(), outcome.topologyEpoch(), outcome.policyEpoch(),
                        outcome.ecShards(), acknowledgements(outcome, "forbidden-rebalance"),
                        outcome.metadata())).block());
        rejectUnboundedRetirementAndCleanup();
    }

    @When("parameterized retirement, tombstone, deletion, or cleanup evaluates that reference")
    public void unboundedDestructiveLifecyclesEvaluate() {
        rejectUnboundedRetirementAndCleanup();
        expectFailure(() -> harness.rawControl.claimEcCleanup(new EcCleanupCommands.Claim(
                "forbidden-parameterized-claim",
                EcArtifactRetirementId.canonicalParameterized(outcome.bucket(),
                        outcome.objectKey(), outcome.generation(), outcome.ecShards().get(0)),
                ReqCluster034Harness.A, "forbidden-session", java.time.Instant.EPOCH,
                java.time.Instant.EPOCH.plusSeconds(1))).block());
    }

    private void rejectUnboundedRetirementAndCleanup() {
        expectFailure(() -> new EcArtifactRetirement(outcome.bucket(), outcome.objectKey(),
                outcome.generation() + 1, "forbidden-retirement",
                outcome.ecShards().get(0), outcome.topologyEpoch(), outcome.policyEpoch()));
        expectFailure(() -> new EcArtifactRetirement(outcome.bucket(), outcome.objectKey(),
                outcome.generation() + 1, "forbidden-cleanup",
                outcome.ecShards().get(1), outcome.topologyEpoch(), outcome.policyEpoch()));
    }

    @Then("each operation fails closed before placement transition, tombstone, or deletion authorization")
    @Then("each destructive lifecycle operation fails closed before retirement, tombstone, deletion authorization, deletion, or cleanup side effects")
    public void lifecycleFailuresAreClosed() {
        Assertions.assertEquals(3, rejected);
        Assertions.assertEquals(beforeRestart, harness.reference(key));
    }

    @Then("parameterized healing is separately governed by REQ-CLUSTER-035 and representative clustered S3 reads by REQ-CLUSTER-036")
    public void laterRequirementsRemainNecessary() {
        Assertions.assertEquals(ClusterStorageLayout.EC_PARAMETERIZED,
                harness.reference(key).storageLayout());
    }

    @Then("bounded parameterized EC {int}+{int} rebalance is planned by not-implemented REQ-CLUSTER-{word} while every parameterized rebalance implementation, retirement, and cleanup remains disabled")
    public void publicationDoesNotEnableLifecycle(
            int dataShards, int parityShards, String requirement) {
        Assertions.assertEquals(3, dataShards);
        Assertions.assertEquals(4, parityShards);
        Assertions.assertEquals("037", requirement);
        Assertions.assertEquals(3, rejected);
        Assertions.assertEquals(beforeRestart, harness.reference(key));
    }

    @Then("REQ-CLUSTER-{word} implements and validates only one request-scoped one-stripe EC {int}+{int} exact two-shard swap")
    public void boundedRebalanceCrossReference(String requirement, int data, int parity) {
        Assertions.assertEquals("037", requirement);
        Assertions.assertEquals(3, data);
        Assertions.assertEquals(4, parity);
        Assertions.assertEquals(beforeRestart, harness.reference(key));
    }

    @Then("implemented-and-validated REQ-CLUSTER-038 governs non-destructive retirement of its exact old shard-{int}\\/A and shard-{int}\\/B pairs, while REQ-CLUSTER-039 separately implements and validates version-{int} cleanup for only those pairs and broader rebalance or cleanup remains absent")
    public void exactRetirementAndCleanupBoundary(
            int shard0, int shard1, int cleanupVersion) {
        Assertions.assertEquals(0, shard0);
        Assertions.assertEquals(1, shard1);
        Assertions.assertEquals(2, cleanupVersion);
        Assertions.assertEquals(3, rejected);
        Assertions.assertEquals(beforeRestart, harness.reference(key));
        Assertions.assertEquals(ClusterStorageLayout.EC_PARAMETERIZED,
                harness.reference(key).storageLayout());
    }

    private void publishWithAcknowledgements(
            EcPublicationProposal base, List<ReplicaAcknowledgement> acknowledgements) {
        new EcReferencePublicationService(harness.countingControl).publish(copy(
                base, base.shards(), acknowledgements)).block();
    }

    private void publishWithShards(
            EcPublicationProposal base, List<EcShardReference> shards) {
        new EcReferencePublicationService(harness.countingControl).publish(copy(
                base, shards, acknowledgements(base, shards))).block();
    }

    private static EcPublicationProposal copy(
            EcPublicationProposal base,
            List<EcShardReference> shards,
            List<ReplicaAcknowledgement> acknowledgements) {
        return new EcPublicationProposal(base.bucket(), base.objectKey(), base.priorGeneration(),
                base.operationId(), base.objectLength(), base.objectSha256(),
                base.topologyEpoch(), base.policyEpoch(), shards, acknowledgements,
                base.metadata());
    }

    private static List<ReplicaAcknowledgement> acknowledgements(
            EcPublicationProposal base, List<EcShardReference> shards) {
        return shards.stream().map(shard -> new ReplicaAcknowledgement(base.operationId(),
                shard.artifactId(), shard.location(), shard.storedLength(), shard.sha256(),
                base.topologyEpoch(), base.policyEpoch(), true)).toList();
    }

    private static List<ReplicaAcknowledgement> acknowledgements(
            ObjectReferenceGeneration reference, String operation) {
        return reference.ecShards().stream().map(shard -> new ReplicaAcknowledgement(operation,
                shard.artifactId(), shard.location(), shard.storedLength(), shard.sha256(),
                reference.topologyEpoch(), reference.policyEpoch(), true)).toList();
    }

    private static List<ReplicaAcknowledgement> conflicting(EcPublicationProposal base) {
        List<ReplicaAcknowledgement> result = new ArrayList<>(base.acknowledgements());
        EcShardReference shard = base.shards().get(0);
        result.add(new ReplicaAcknowledgement(base.operationId(), shard.artifactId(),
                shard.location(), shard.storedLength(), "%064x".formatted(999),
                base.topologyEpoch(), base.policyEpoch(), true));
        return result;
    }

    private static ReplicaAcknowledgement acknowledgement(
            EcPublicationProposal base, int index, String operation,
            NodeIdentity location, boolean durable) {
        EcShardReference shard = base.shards().get(index);
        return new ReplicaAcknowledgement(operation, shard.artifactId(), location,
                shard.storedLength(), shard.sha256(), base.topologyEpoch(),
                base.policyEpoch(), durable);
    }

    private static List<ReplicaAcknowledgement> replaceAcknowledgement(
            EcPublicationProposal base, int index, ReplicaAcknowledgement replacement) {
        List<ReplicaAcknowledgement> result = new ArrayList<>(base.acknowledgements());
        result.set(index, replacement);
        return result;
    }

    private static List<EcShardReference> mixedGeometry(List<EcShardReference> source) {
        List<EcShardReference> result = new ArrayList<>(source);
        EcShardReference original = source.get(0);
        result.set(0, new EcShardReference(0, 0, 2, 2, false,
                2 * EcShardReference.SHARD_BYTES, EcShardReference.SHARD_BYTES,
                original.artifactId(), original.storedLength(), original.sha256(),
                original.location()));
        return result;
    }

    private static List<EcShardReference> wrongPlacement(List<EcShardReference> source) {
        List<EcShardReference> result = new ArrayList<>(source);
        EcShardReference original = source.get(0);
        result.set(0, new EcShardReference(original.stripeIndex(), original.shardIndex(),
                original.dataShards(), original.parityShards(), original.parity(),
                original.stripeLogicalLength(), original.logicalDataLength(),
                original.artifactId(), original.storedLength(), original.sha256(),
                ReqCluster034Harness.B));
        return result;
    }

    private void expectFailure(Runnable action) {
        try {
            action.run();
            Assertions.fail("operation should fail closed");
        } catch (Throwable expected) {
            if (expected instanceof AssertionError assertion) throw assertion;
            Throwable root = expected;
            while (root.getCause() != null) root = root.getCause();
            Assertions.assertTrue(root instanceof ControlPlaneException
                            || root instanceof IllegalArgumentException,
                    "unexpected failure: " + root);
            rejected++;
        }
    }

    private static final class Assertions {
        private Assertions() { }
        static void assertEquals(Object expected, Object actual) {
            if (expected instanceof Number expectedNumber
                    && actual instanceof Number actualNumber) {
                if (Double.compare(expectedNumber.doubleValue(), actualNumber.doubleValue()) == 0) {
                    return;
                }
            } else if (Objects.equals(expected, actual)) {
                return;
            }
            {
                throw new AssertionError("expected <" + expected + "> but was <" + actual + ">");
            }
        }
        static void assertNotEquals(Object unexpected, Object actual) {
            if (Objects.equals(unexpected, actual)) {
                throw new AssertionError("did not expect <" + actual + ">");
            }
        }
        static void assertTrue(boolean condition) { assertTrue(condition, "condition is false"); }
        static void assertTrue(boolean condition, String message) {
            if (!condition) throw new AssertionError(message);
        }
        static void assertNull(Object value) {
            if (value != null) throw new AssertionError("expected null but was <" + value + ">");
        }
        static void assertNotNull(Object value) {
            if (value == null) throw new AssertionError("expected a non-null value");
        }
        static void fail(String message) { throw new AssertionError(message); }
    }
}
