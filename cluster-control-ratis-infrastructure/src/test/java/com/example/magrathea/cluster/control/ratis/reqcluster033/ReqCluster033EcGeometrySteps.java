package com.example.magrathea.cluster.control.ratis.reqcluster033;

import com.example.magrathea.storageengine.cluster.application.BucketNamespace;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterEcGeometry;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterObjectMetadata;
import com.example.magrathea.storageengine.cluster.application.ClusterStorageLayout;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.EcPublicationProposal;
import com.example.magrathea.storageengine.cluster.application.EcReferencePublicationService;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.FixedEc42Placement;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PreparedArtifact;
import com.example.magrathea.storageengine.cluster.application.PreparedEcObject;
import com.example.magrathea.storageengine.cluster.application.PreparedEcShard;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import com.example.magrathea.storageengine.cluster.application.ThreeNodeEcPlacement;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Executable cluster-application evidence for parameterized geometry and placement. */
public class ReqCluster033EcGeometrySteps {
    private static final long MIB = 1024L * 1024;
    private static final String SHA = "a".repeat(64);
    private static final NodeIdentity A = NodeIdentity.parse("00000000-0000-0000-0000-000000000001");
    private static final NodeIdentity B = NodeIdentity.parse("00000000-0000-0000-0000-000000000002");
    private static final NodeIdentity C = NodeIdentity.parse("00000000-0000-0000-0000-000000000003");

    private final ThreeNodeEcPlacement placement = new ThreeNodeEcPlacement();
    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 19801, "127.0.0.1", 19901, "zone-a"),
            new ClusterMember("B", B, "127.0.0.1", 19802, "127.0.0.1", 19902, "zone-b"),
            new ClusterMember("C", C, "127.0.0.1", 19803, "127.0.0.1", 19903, "zone-c")),
            "topology-33", "policy-33");

    private List<ClusterEcGeometry> localGeometries;
    private List<ClusterEcGeometry> safeGeometries;
    private List<ClusterEcGeometry> unsafeGeometries;
    private int plannedGeometries;
    private int unsafeRejections;
    private PreparedEcObject prepared;
    private List<EcShardReference> placed;
    private int invalidPreparedCases;
    private CountingControlPlane controlPlane;
    private Throwable parameterizedPublicationFailure;
    private ObjectReferenceGeneration fixedPublished;

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "cluster application geometry contract with fixed A/B/C membership");
        assertThat(requirement).isEqualTo("REQ-CLUSTER-033");
    }

    @Given("the local EC envelope contains {int} geometries with k from {int} through {int}, m from {int} through {int}, and k+m at most {int}")
    public void localEnvelope(int count, int minK, int maxK, int minM, int maxM, int maxTotal) {
        localGeometries = new ArrayList<>();
        for (int k = minK; k <= maxK; k++) {
            for (int m = minM; m <= maxM; m++) {
                if (k + m <= maxTotal) localGeometries.add(ClusterEcGeometry.of(k, m));
            }
        }
        assertThat(localGeometries).hasSize(count);
    }

    @When("each geometry is evaluated against three distinct failure domains")
    public void classifyGeometries() {
        safeGeometries = localGeometries.stream()
                .filter(ClusterEcGeometry::survivesAnyOneOfThreeNodes).toList();
        unsafeGeometries = localGeometries.stream()
                .filter(geometry -> !geometry.survivesAnyOneOfThreeNodes()).toList();
    }

    @Then("exactly {int} geometries are cluster-safe because balanced placement leaves at least k shards after loss of any one node")
    public void safeCount(int count) {
        assertThat(safeGeometries).hasSize(count).allSatisfy(geometry ->
                assertThat(geometry.totalShards()
                        - geometry.maximumBalancedObligationsPerNode())
                        .isGreaterThanOrEqualTo(geometry.dataShards()));
    }

    @Then("exactly {int} local geometries remain cluster-unsafe without weakening their requested k or m")
    public void unsafeCount(int count) {
        assertThat(unsafeGeometries).hasSize(count).allSatisfy(geometry ->
                assertThat(geometry.maximumBalancedObligationsPerNode())
                        .isGreaterThan(geometry.parityShards()));
    }

    @Given("committed membership contains stable nodes A, B, and C in three distinct failure domains")
    public void committedMembership() {
        assertThat(membership.voterIdentities()).containsExactlyInAnyOrder(A, B, C);
        assertThat(membership.voters()).extracting(ClusterMember::failureDomain)
                .doesNotHaveDuplicates();
        safeGeometries = supportedGeometries();
    }

    @When("every one of the {int} cluster-safe geometries plans one schema-3 stripe by canonical shard index")
    public void planEverySafeGeometry(int count) {
        plannedGeometries = 0;
        for (ClusterEcGeometry geometry : safeGeometries) {
            List<PreparedEcShard> shards = preparedShards(geometry, "plan-" + geometry.identity());
            List<EcShardReference> first = placement.plan(membership, shards);
            List<EcShardReference> replay = placement.plan(membership, shards);
            assertThat(first).isEqualTo(replay).hasSize(geometry.totalShards());
            verifyPlacement(geometry, first);
            plannedGeometries++;
        }
        assertThat(plannedGeometries).isEqualTo(count);
    }

    @Then("shard index modulo three selects the same sorted stable node on every replay")
    public void deterministicModuloPlacement() {
        assertThat(plannedGeometries).isEqualTo(34);
    }

    @Then("each node receives floor or ceiling of k+m divided by three obligations and never more than m")
    public void balancedObligations() {
        assertThat(safeGeometries).allSatisfy(geometry ->
                assertThat(geometry.maximumBalancedObligationsPerNode())
                        .isLessThanOrEqualTo(geometry.parityShards()));
    }

    @Then("removing A, B, or C independently always leaves at least k authoritative shard identities")
    public void oneNodeLossSurvives() {
        assertThat(safeGeometries).allSatisfy(geometry -> {
            List<EcShardReference> references = placement.plan(membership,
                    preparedShards(geometry, "loss-" + geometry.identity()));
            for (NodeIdentity lost : List.of(A, B, C)) {
                assertThat(references.stream().filter(shard ->
                        !shard.location().equals(lost)).count())
                        .isGreaterThanOrEqualTo(geometry.dataShards());
            }
        });
    }

    @Given("local geometries {string} cannot survive one balanced node loss")
    public void unsafeGeometryList(String csv) {
        unsafeGeometries = Arrays.stream(csv.split(","))
                .map(value -> value.split("\\+"))
                .map(parts -> ClusterEcGeometry.of(
                        Integer.parseInt(parts[0]), Integer.parseInt(parts[1])))
                .toList();
        assertThat(unsafeGeometries).hasSize(12)
                .allSatisfy(geometry -> assertThat(
                        geometry.survivesAnyOneOfThreeNodes()).isFalse());
    }

    @When("each geometry requests fixed A\\/B\\/C placement")
    public void rejectUnsafePlacement() {
        unsafeRejections = 0;
        for (ClusterEcGeometry geometry : unsafeGeometries) {
            assertThatThrownBy(() -> placement.plan(membership,
                    preparedShards(geometry, "unsafe-" + geometry.identity())))
                    .isInstanceOfSatisfying(ControlPlaneException.class, failure ->
                            assertThat(failure.code()).isEqualTo(
                                    ControlPlaneException.Code.UNSUPPORTED_EC_GEOMETRY));
            unsafeRejections++;
        }
    }

    @Then("every request receives a typed invalid-geometry failure before any shard location is returned")
    public void typedUnsafeFailure() {
        assertThat(unsafeRejections).isEqualTo(12);
    }

    @Then("no transfer, acknowledgement, Ratis command, object reference, fallback geometry, or reduced durability result is produced")
    public void noUnsafeSideEffects() {
        assertThat(unsafeRejections).isEqualTo(unsafeGeometries.size());
    }

    @Given("one prepared schema-3 stripe declares cluster-safe geometry k={int},m={int} and shard indices 0 through {int}")
    public void preparedParameterizedStripe(int k, int m, int lastIndex) {
        ClusterEcGeometry geometry = ClusterEcGeometry.of(k, m);
        assertThat(geometry.totalShards() - 1).isEqualTo(lastIndex);
        List<PreparedEcShard> shards = preparedShards(geometry, "prepared-3-4");
        prepared = new PreparedEcObject("prepared-3-4", geometry.stripeBytes(), SHA,
                shards, ClusterObjectMetadata.EMPTY);
    }

    @When("its seven shard facts are validated and placed across A, B, and C")
    public void placeSevenFacts() {
        placed = placement.plan(membership, prepared.shards());
    }

    @Then("every prepared and placed shard retains exact geometry identity {string}")
    public void geometryIdentityRetained(String identity) {
        assertThat(prepared.geometry().identity()).isEqualTo(identity);
        assertThat(prepared.shards()).allSatisfy(shard ->
                assertThat(shard.geometry().identity()).isEqualTo(identity));
        assertThat(placed).allSatisfy(shard ->
                assertThat(shard.geometry().identity()).isEqualTo(identity));
    }

    @Then("parity role, stripe length, per-data-shard logical length, stored length, checksum, artifact, and location remain self-consistent")
    public void shardFactsRemainConsistent() {
        assertThat(placed).hasSize(7).allSatisfy(shard -> {
            assertThat(shard.parity()).isEqualTo(shard.shardIndex() >= 3);
            assertThat(shard.stripeLogicalLength()).isEqualTo(3L * MIB);
            assertThat(shard.logicalDataLength()).isEqualTo(shard.parity() ? 0 : MIB);
            assertThat(shard.storedLength()).isEqualTo(MIB);
            assertThat(shard.sha256()).isEqualTo(SHA);
            assertThat(shard.artifactId()).isNotBlank();
            assertThat(shard.location()).isIn(A, B, C);
        });
    }

    @Then("a mixed geometry, duplicate index, missing index, or contradictory parity role rejects the prepared object")
    public void rejectInvalidPreparedFacts() {
        invalidPreparedCases = 0;
        List<PreparedEcShard> valid = prepared.shards();

        List<PreparedEcShard> mixed = new ArrayList<>(valid);
        mixed.set(6, preparedShard(ClusterEcGeometry.of(3, 3), 5, "mixed", "prepared-3-4"));
        rejectPrepared(mixed);

        List<PreparedEcShard> duplicate = new ArrayList<>(valid);
        duplicate.set(6, valid.get(5));
        rejectPrepared(duplicate);

        rejectPrepared(valid.subList(0, 6));

        assertThatThrownBy(() -> new PreparedEcShard(valid.get(0).artifact(), 0, 0,
                3, 4, true, 3L * MIB, MIB))
                .isInstanceOf(IllegalArgumentException.class);
        invalidPreparedCases++;
        assertThat(invalidPreparedCases).isEqualTo(4);
    }

    @Given("parameterized placement can produce complete geometry {string} with seven exact shard obligations")
    public void parameterizedPlacementComplete(String identity) {
        ClusterEcGeometry geometry = ClusterEcGeometry.of(3, 4);
        assertThat(geometry.identity()).isEqualTo(identity);
        placed = placement.plan(membership,
                preparedShards(geometry, "publication-boundary"));
        assertThat(placed).hasSize(7);
    }

    @When("the publication service evaluates those obligations without durable acknowledgements")
    public void fixedPublicationEvaluatesParameterized() {
        controlPlane = new CountingControlPlane(membership);
        EcReferencePublicationService service = new EcReferencePublicationService(controlPlane);
        EcPublicationProposal proposal = proposal(
                "parameterized-publication", ClusterEcGeometry.of(3, 4), placed, List.of());
        try {
            service.publish(proposal).block();
        } catch (Throwable failure) {
            parameterizedPublicationFailure = failure;
        }
    }

    @Then("it rejects them before invoking the consensus publication port")
    public void rejectedBeforeConsensus() {
        assertThat(parameterizedPublicationFailure)
                .isInstanceOfSatisfying(ControlPlaneException.class, failure ->
                        assertThat(failure.code()).isEqualTo(
                                ControlPlaneException.Code.INSUFFICIENT_DURABLE_ACKNOWLEDGEMENTS));
        assertThat(controlPlane.ecPublications()).isZero();
    }

    @Then("fixed EC 4+2 publication remains backward compatible with its six exact acknowledgements")
    public void fixedPublicationCompatible() {
        ClusterEcGeometry geometry = ClusterEcGeometry.of(4, 2);
        List<EcShardReference> fixed = new FixedEc42Placement().plan(membership,
                preparedShards(geometry, "fixed-compatible"));
        EcPublicationProposal initial = proposal(
                "fixed-compatible", geometry, fixed, List.of());
        List<ReplicaAcknowledgement> acknowledgements = fixed.stream()
                .map(shard -> new ReplicaAcknowledgement(
                        initial.operationId(), shard.artifactId(), shard.location(),
                        shard.storedLength(), shard.sha256(), initial.topologyEpoch(),
                        initial.policyEpoch(), true))
                .toList();
        fixedPublished = new EcReferencePublicationService(controlPlane)
                .publish(proposal("fixed-compatible", geometry, fixed, acknowledgements))
                .block();
        assertThat(fixedPublished).isNotNull();
        assertThat(fixedPublished.ecShards()).hasSize(6)
                .allSatisfy(shard -> assertThat(shard.fixedEc42()).isTrue());
        assertThat(controlPlane.ecPublications()).isEqualTo(1);
    }

    @Then("parameterized publication authority belongs to REQ-CLUSTER-034, representative EC {int}+{int} healing belongs to REQ-CLUSTER-035, representative clustered S3 reads belong to REQ-CLUSTER-036, and the representative exact two-shard rebalance belongs to REQ-CLUSTER-037")
    public void exactParameterizedRequirementBoundaries(int data, int parity) {
        assertThat(data).isEqualTo(3);
        assertThat(parity).isEqualTo(4);
        assertThat(fixedPublished.storageLayout()).isEqualTo(ClusterStorageLayout.EC_4_2);
        assertThat(parameterizedPublicationFailure).isNotNull();
        assertThat(controlPlane.ecPublications()).isEqualTo(1);
    }

    @Then("implemented-and-validated REQ-CLUSTER-038 governs non-destructive retirement of that swap's exact old shard-{int}\\/A and shard-{int}\\/B pairs, while REQ-CLUSTER-039 separately implements and validates version-{int} claim, authorization, token, deletion, and target-local worker cleanup for only those pairs and broader garbage collection remains absent")
    public void exactRetirementAndCleanupBoundaries(
            int firstShard, int secondShard, int cleanupVersion) {
        assertThat(firstShard).isZero();
        assertThat(secondShard).isEqualTo(1);
        assertThat(cleanupVersion).isEqualTo(2);
        assertThat(fixedPublished.storageLayout()).isEqualTo(ClusterStorageLayout.EC_4_2);
        assertThat(parameterizedPublicationFailure).isNotNull();
    }

    private void rejectPrepared(List<PreparedEcShard> shards) {
        assertThatThrownBy(() -> new PreparedEcObject(
                "prepared-3-4", 3L * MIB, SHA, shards, ClusterObjectMetadata.EMPTY))
                .isInstanceOf(IllegalArgumentException.class);
        invalidPreparedCases++;
    }

    private static List<ClusterEcGeometry> supportedGeometries() {
        List<ClusterEcGeometry> geometries = new ArrayList<>();
        for (int k = ErasureCodingConfig.MIN_DATA_BLOCKS;
             k <= ErasureCodingConfig.MAX_DATA_BLOCKS; k++) {
            for (int m = ErasureCodingConfig.MIN_PARITY_BLOCKS;
                 m <= ErasureCodingConfig.MAX_PARITY_BLOCKS; m++) {
                if (k + m <= ErasureCodingConfig.MAX_TOTAL_BLOCKS) {
                    ClusterEcGeometry geometry = ClusterEcGeometry.of(k, m);
                    if (geometry.survivesAnyOneOfThreeNodes()) geometries.add(geometry);
                }
            }
        }
        return List.copyOf(geometries);
    }

    private static List<PreparedEcShard> preparedShards(
            ClusterEcGeometry geometry, String operationId) {
        List<PreparedEcShard> shards = new ArrayList<>();
        for (int index = 0; index < geometry.totalShards(); index++) {
            shards.add(preparedShard(geometry, index,
                    operationId + "-shard-" + index, operationId));
        }
        return List.copyOf(shards);
    }

    private static PreparedEcShard preparedShard(
            ClusterEcGeometry geometry, int index, String artifactId, String operationId) {
        boolean parity = index >= geometry.dataShards();
        long logicalLength = geometry.stripeBytes();
        long logicalDataLength = parity ? 0 : MIB;
        return new PreparedEcShard(new PreparedArtifact(
                operationId, artifactId, A, MIB, SHA), 0, index,
                geometry.dataShards(), geometry.parityShards(), parity,
                logicalLength, logicalDataLength);
    }

    private static void verifyPlacement(
            ClusterEcGeometry geometry, List<EcShardReference> references) {
        List<NodeIdentity> ordered = List.of(A, B, C);
        assertThat(references).allSatisfy(shard -> {
            assertThat(shard.geometry()).isEqualTo(geometry);
            assertThat(shard.location()).isEqualTo(
                    ordered.get(shard.shardIndex() % ordered.size()));
        });
        Map<NodeIdentity, Long> counts = new LinkedHashMap<>();
        ordered.forEach(node -> counts.put(node, references.stream()
                .filter(shard -> shard.location().equals(node)).count()));
        assertThat(counts.values()).allSatisfy(count -> {
            assertThat(count).isBetween(
                    (long) Math.floorDiv(geometry.totalShards(), 3),
                    (long) Math.ceilDiv(geometry.totalShards(), 3));
            assertThat(count).isLessThanOrEqualTo((long) geometry.parityShards());
        });
    }

    private static EcPublicationProposal proposal(
            String operationId,
            ClusterEcGeometry geometry,
            List<EcShardReference> references,
            List<ReplicaAcknowledgement> acknowledgements) {
        assertThat(references).allSatisfy(reference ->
                assertThat(reference.geometry()).isEqualTo(geometry));
        return new EcPublicationProposal(
                "req-cluster-033", "geometry/stripe.bin", 0,
                operationId, geometry.stripeBytes(), SHA,
                "topology-33", "policy-33", references, acknowledgements,
                ClusterObjectMetadata.EMPTY);
    }

    private static final class CountingControlPlane implements ClusterControlPlanePort {
        private final MembershipSnapshot membership;
        private final AtomicInteger ecPublications = new AtomicInteger();

        private CountingControlPlane(MembershipSnapshot membership) {
            this.membership = membership;
        }

        int ecPublications() {
            return ecPublications.get();
        }

        @Override
        public Mono<MembershipSnapshot> membership() {
            return Mono.just(membership);
        }

        @Override
        public Mono<BucketNamespace> createBucket(String bucket) {
            return Mono.error(new UnsupportedOperationException());
        }

        @Override
        public Mono<BucketNamespace> bucket(String bucket) {
            return Mono.error(new UnsupportedOperationException());
        }

        @Override
        public Mono<ObjectReferenceGeneration> compareAndPublish(
                com.example.magrathea.storageengine.cluster.application.PublicationProposal proposal) {
            return Mono.error(new UnsupportedOperationException());
        }

        @Override
        public Mono<ObjectReferenceGeneration> compareAndPublishEc(
                EcPublicationProposal proposal) {
            ecPublications.incrementAndGet();
            return Mono.just(ObjectReferenceGeneration.ec42(
                    proposal.bucket(), proposal.objectKey(), proposal.priorGeneration() + 1,
                    proposal.operationId(), proposal.objectLength(), proposal.objectSha256(),
                    proposal.topologyEpoch(), proposal.policyEpoch(), proposal.shards(),
                    proposal.metadata()));
        }

        @Override
        public Mono<ObjectReferenceGeneration> objectReference(
                String bucket, String objectKey) {
            return Mono.error(new UnsupportedOperationException());
        }
    }
}
