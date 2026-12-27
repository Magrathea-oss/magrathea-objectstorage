package com.example.magrathea.bootstrap.wave3;

import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.ClusterReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.ClusterReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.aggregate.ActiveS3Object;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.AbacConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import com.example.magrathea.objectstore.domain.valueobject.DeleteObjectVersionOutcome;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;
import com.example.magrathea.objectstore.domain.valueobject.Region;
import com.example.magrathea.objectstore.domain.valueobject.StorageClass;
import com.example.magrathea.objectstore.reactive.repository.application.DeleteMarkerMethodNotAllowedException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectWritePreconditionFailedException;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPage;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionPageQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectVersionRepository;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ControlPlaneException;
import com.example.magrathea.storageengine.cluster.application.MembershipChangeProposal;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;
import com.example.magrathea.storageengine.cluster.application.PublicationProposal;
import com.example.magrathea.storageengine.cluster.application.RepairCommandResult;
import com.example.magrathea.storageengine.cluster.application.RepairCommands;
import com.example.magrathea.storageengine.cluster.application.RepairHistoryCompactionProposal;
import com.example.magrathea.storageengine.cluster.application.RepairHistoryCompactionResult;
import com.example.magrathea.storageengine.cluster.application.RepairJob;
import com.example.magrathea.storageengine.cluster.application.RepairJobQuery;
import com.example.magrathea.storageengine.cluster.application.RepairRetryPolicy;
import com.example.magrathea.storageengine.cluster.application.RepairSpecification;
import com.example.magrathea.storageengine.cluster.application.RepairState;
import com.example.magrathea.storageengine.cluster.application.ReplicaAcknowledgement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Real 3-voter mTLS Apache Ratis + gRPC mechanism verification suite for ADR 0135 Part B:
 * consensus bucket config & deletion, conditional CAS, S3 object versioning & delete markers,
 * per-object metadata/tags/legal-hold/retention/rename, dynamic voter membership reconfiguration,
 * terminal repair history compaction, and {@code SNAPSHOT_VERSION_11} restart durability.
 */
class ClusterParityVersioningCasMembershipCompactionTest {

    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();
    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @TempDir
    Path tempRoot;

    @Test
    void threeVoterRatisClusterDeliversConditionalCasVersioningConfigDynamicMembershipAndCompactionAcrossSnapshotRestart()
            throws Exception {
        Wave3ClusterTestSupport.ClusterFixture fixture =
                Wave3ClusterTestSupport.createThreeNodeFixture(tempRoot);

        ClusterNodeRuntime nodeA = null;
        ClusterNodeRuntime nodeB = null;
        ClusterNodeRuntime nodeC = null;
        try {
            nodeA = Wave3ClusterTestSupport.startRuntime(fixture.propertiesByName().get("A"));
            nodeB = Wave3ClusterTestSupport.startRuntime(fixture.propertiesByName().get("B"));
            nodeC = Wave3ClusterTestSupport.startRuntime(fixture.propertiesByName().get("C"));

            ClusterReactiveBucketRepository bucketRepoA =
                    new ClusterReactiveBucketRepository(nodeA.controlPlane());
            ClusterReactiveBucketRepository bucketRepoB =
                    new ClusterReactiveBucketRepository(nodeB.controlPlane());
            ClusterReactiveS3ObjectRepository objectRepoA = new ClusterReactiveS3ObjectRepository(
                    nodeA.controlPlane(),
                    nodeA.artifacts(),
                    nodeA.coordinator(),
                    nodeA.ecObjectReader());
            ClusterReactiveS3ObjectRepository objectRepoB = new ClusterReactiveS3ObjectRepository(
                    nodeB.controlPlane(),
                    nodeB.artifacts(),
                    nodeB.coordinator(),
                    nodeB.ecObjectReader());

            // 1. Consensus Bucket Config & Versioning persistence visible on all cluster nodes
            Bucket created = Bucket.create(
                            Bucket.Id.generate(),
                            "wave3-cluster-bkt",
                            Region.EU_WEST_1,
                            StorageClass.STANDARD)
                    .withVersioningEnabled()
                    .withAbacConfiguration(AbacConfiguration.of(List.of(
                            AbacConfiguration.AbacRule.of(
                                    "r1",
                                    "alice",
                                    "arn:aws:s3:::wave3-cluster-bkt/*",
                                    "s3:GetObject",
                                    List.of()))));
            bucketRepoA.save(created).block(TIMEOUT);

            Bucket seenOnB = bucketRepoB.findByName("wave3-cluster-bkt").block(TIMEOUT);
            assertNotNull(seenOnB);
            assertTrue(seenOnB.versioningEnabled(), "Versioning state must replicate via Ratis");
            assertEquals(Region.EU_WEST_1, seenOnB.region());
            assertEquals(
                    1,
                    bucketRepoB.findAbacConfiguration("wave3-cluster-bkt")
                            .block(TIMEOUT).rules().size());

            // 2. Linearizable Conditional Writes (If-None-Match: * & If-Match)
            ObjectKey docKey = ObjectKey.of("wave3-cluster-bkt", "docs/report.txt");
            byte[] v1Bytes = "version-one-payload".getBytes(StandardCharsets.UTF_8);
            byte[] v2Bytes = "version-two-updated-payload".getBytes(StandardCharsets.UTF_8);

            S3ObjectVersionRepository.VersionedWriteResult v1Write = objectRepoA
                    .saveVersionedWithContent(
                            pending(docKey, Map.of("author", "alice")),
                            fluxOf(v1Bytes),
                            "STANDARD",
                            new ConditionalWritePrecondition(null, "*"),
                            true)
                    .block(TIMEOUT);
            assertNotNull(v1Write);
            assertNotNull(v1Write.versionId());
            String v1Etag = v1Write.object().etag();

            // Competing If-None-Match: * from Node B MUST fail with ObjectWritePreconditionFailedException
            assertThrows(
                    ObjectWritePreconditionFailedException.class,
                    () -> objectRepoB.saveVersionedWithContent(
                                    pending(docKey, Map.of()),
                                    fluxOf("conflict".getBytes(StandardCharsets.UTF_8)),
                                    "STANDARD",
                                    new ConditionalWritePrecondition(null, "*"),
                                    true)
                            .block(TIMEOUT));

            // Stale If-Match MUST fail with ObjectWritePreconditionFailedException
            assertThrows(
                    ObjectWritePreconditionFailedException.class,
                    () -> objectRepoA.saveVersionedWithContent(
                                    pending(docKey, Map.of()),
                                    fluxOf(v2Bytes),
                                    "STANDARD",
                                    new ConditionalWritePrecondition("\"00000000000000000000000000000000\"", null),
                                    true)
                            .block(TIMEOUT));

            // Matching If-Match succeeds and creates v2
            S3ObjectVersionRepository.VersionedWriteResult v2Write = objectRepoA
                    .saveVersionedWithContent(
                            pending(docKey, Map.of("author", "bob")),
                            fluxOf(v2Bytes),
                            "STANDARD",
                            new ConditionalWritePrecondition(v1Etag, null),
                            true)
                    .block(TIMEOUT);
            assertNotNull(v2Write.versionId());

            // 3. Per-object tags, LegalHold, Retention, and Version-isolated tagging
            objectRepoA.updateVersionTags(docKey, v1Write.versionId(), Map.of("stage", "archive"))
                    .block(TIMEOUT);
            objectRepoA.updateVersionTags(docKey, v2Write.versionId(), Map.of("stage", "live"))
                    .block(TIMEOUT);
            assertEquals(
                    Map.of("stage", "archive"),
                    objectRepoB.findVersionTags(docKey, v1Write.versionId()).block(TIMEOUT));
            assertEquals(
                    Map.of("stage", "live"),
                    objectRepoB.findVersionTags(docKey, v2Write.versionId()).block(TIMEOUT));

            objectRepoA.saveLegalHold(
                    docKey.bucket(), docKey, LegalHold.apply()).block(TIMEOUT);
            ObjectLockConfiguration.RetentionPeriod retention =
                    ObjectLockConfiguration.RetentionPeriod.startingNow(Duration.ofDays(10));
            objectRepoA.saveRetention(docKey.bucket(), docKey, retention).block(TIMEOUT);
            assertTrue(
                    objectRepoB.findLegalHold(docKey.bucket(), docKey).block(TIMEOUT).status());
            assertEquals(
                    Duration.ofDays(10),
                    objectRepoB.findRetention(docKey.bucket(), docKey).block(TIMEOUT).duration());

            // 4. DeleteMarker hides unversioned lookup while preserving v1 & v2 reads;
            // DeleteBucket rejects non-empty bucket with versions!
            DeleteObjectVersionOutcome dmOutcome =
                    objectRepoA.createDeleteMarker(docKey, true).block(TIMEOUT);
            assertTrue(dmOutcome.deleteMarker());
            String dmVersionId = dmOutcome.deleteMarkerVersionId();
            assertNotNull(dmVersionId);

            assertNull(objectRepoB.findByBucketAndKey(docKey).block(TIMEOUT),
                    "Unversioned GET/HEAD must observe absence behind DeleteMarker");
            assertArrayEquals(
                    v1Bytes,
                    readFlux(objectRepoA.prepareVersionContent(docKey, v1Write.versionId()).block(TIMEOUT)));
            assertArrayEquals(
                    v2Bytes,
                    readFlux(objectRepoA.prepareVersionContent(docKey, v2Write.versionId()).block(TIMEOUT)));

            // Tagging a DeleteMarker must fail with DeleteMarkerMethodNotAllowedException
            assertThrows(
                    DeleteMarkerMethodNotAllowedException.class,
                    () -> objectRepoA.findVersionTags(docKey, dmVersionId).block(TIMEOUT));

            // Bucket occupancy & consensus DeleteBucket guard while versions exist
            assertTrue(objectRepoB.hasObjectsInBucket("wave3-cluster-bkt").block(TIMEOUT));
            assertThrows(
                    IllegalStateException.class,
                    () -> bucketRepoA.delete(seenOnB).block(TIMEOUT));

            // Paginated ListObjectVersions returns [DeleteMarker, v2, v1]
            S3ObjectVersionPage page1 = objectRepoB.listVersionsPage(
                    new S3ObjectVersionPageQuery("wave3-cluster-bkt", "docs/", "", "", 2, List.of()))
                    .block(TIMEOUT);
            assertTrue(page1.truncated());
            assertEquals(2, page1.entries().size());
            assertTrue(page1.entries().get(0).deleteMarker());
            assertEquals(v2Write.versionId(), page1.entries().get(1).versionId());

            // Deleting the DeleteMarker promotes v2 back to active live object!
            objectRepoA.deleteVersion(docKey, dmVersionId).block(TIMEOUT);
            S3Object promoted = objectRepoB.findByBucketAndKey(docKey).block(TIMEOUT);
            assertNotNull(promoted, "Deleting top DeleteMarker must promote surviving v2");
            assertArrayEquals(v2Bytes, readFlux(objectRepoA.getContent(docKey)));

            // Atomic RenameObject moves key + version history to docs/renamed.txt
            ObjectKey renamedKey = ObjectKey.of("wave3-cluster-bkt", "docs/renamed.txt");
            objectRepoA.renameObject("wave3-cluster-bkt", docKey, renamedKey).block(TIMEOUT);
            assertNull(objectRepoB.findByBucketAndKey(docKey).block(TIMEOUT));
            assertNotNull(objectRepoB.findByBucketAndKey(renamedKey).block(TIMEOUT));
            List<ObjectVersionEntry> migratedVersions =
                    objectRepoB.listVersions("wave3-cluster-bkt", "docs/renamed.txt")
                            .collectList().block(TIMEOUT);
            assertEquals(2, migratedVersions.size());

            // 5. Terminal Repair History Compaction (Risk #23)
            ClusterControlPlanePort cp = nodeA.controlPlane();
            ObjectReferenceGeneration liveRef =
                    cp.objectReference("wave3-cluster-bkt", "docs/renamed.txt").block(TIMEOUT);
            Instant baseTime = Instant.parse("2026-12-27T09:00:00Z");
            RepairRetryPolicy retryPolicy = new RepairRetryPolicy(
                    3, Duration.ofSeconds(1), Duration.ofSeconds(10), Duration.ofSeconds(30));

            // Job 1 on target B -> claim & succeed (terminal SUCCEEDED)
            RepairSpecification specB = new RepairSpecification(
                    liveRef.bucket(), liveRef.objectKey(), liveRef.generation(),
                    liveRef.artifactId(), Wave3ClusterTestSupport.NODE_B,
                    liveRef.length(), liveRef.sha256(),
                    liveRef.topologyEpoch(), liveRef.policyEpoch(), retryPolicy);
            cp.ensureRepair(new RepairCommands.Ensure("ens-b", specB, baseTime, Wave3ClusterTestSupport.NODE_A))
                    .block(TIMEOUT);
            RepairCommandResult claimB = cp.claimRepair(new RepairCommands.Claim(
                            "clm-b", specB.jobId(), Wave3ClusterTestSupport.NODE_B, "sess-b",
                            baseTime.plusSeconds(1), baseTime.plusSeconds(15),
                            Wave3ClusterTestSupport.NODE_A))
                    .block(TIMEOUT);
            assertTrue(claimB.accepted());
            RepairCommandResult succB = cp.succeedRepair(new RepairCommands.Succeed(
                            "suc-b", specB.jobId(), claimB.claimGeneration(),
                            Wave3ClusterTestSupport.NODE_B, "sess-b",
                            baseTime.plusSeconds(2), liveRef.length(), liveRef.sha256(),
                            "verified replica repair"))
                    .block(TIMEOUT);
            assertEquals(RepairState.SUCCEEDED, succB.state());

            // Job 2 on target C -> keep READY (active obligation — must NOT be compacted!)
            RepairSpecification specC = new RepairSpecification(
                    liveRef.bucket(), liveRef.objectKey(), liveRef.generation(),
                    liveRef.artifactId(), Wave3ClusterTestSupport.NODE_C,
                    liveRef.length(), liveRef.sha256(),
                    liveRef.topologyEpoch(), liveRef.policyEpoch(), retryPolicy);
            cp.ensureRepair(new RepairCommands.Ensure("ens-c", specC, baseTime.plusSeconds(3), Wave3ClusterTestSupport.NODE_A))
                    .block(TIMEOUT);

            RepairHistoryCompactionResult compacted = cp.compactRepairHistory(
                            new RepairHistoryCompactionProposal(
                                    "compact-1", baseTime.plusSeconds(10), 0))
                    .block(TIMEOUT);
            assertEquals(1, compacted.compactedJobs());
            assertTrue(compacted.compactedCommandResults() >= 3);
            assertEquals(0, compacted.remainingTerminalJobs());
            assertEquals(1, compacted.activeJobsUntouched());
            List<RepairJob> remainingJobs = cp.repairJobs(new RepairJobQuery(Set.of(), null))
                    .collectList().block(TIMEOUT);
            assertEquals(1, remainingJobs.size());
            assertEquals(specC.jobId(), remainingJobs.get(0).specification().jobId());

            // 6. Consensus Dynamic Voter Membership Reconfiguration & topologyEpoch Fencing (Risk #17)
            ClusterMember voterD = new ClusterMember(
                    "D", Wave3ClusterTestSupport.NODE_D,
                    "127.0.0.1", 49_901, "127.0.0.1", 49_902, "zone-d");
            MembershipSnapshot afterJoin = cp.proposeMembershipChange(
                            MembershipChangeProposal.joinVoter(
                                    "join-d", voterD, "topology-1", "topology-2"))
                    .block(TIMEOUT);
            assertEquals("topology-2", afterJoin.topologyEpoch());
            assertEquals(4, afterJoin.voters().size());

            // Stale topology-1 publication MUST be fenced with STALE_TOPOLOGY_EPOCH
            PublicationProposal staleEpochProposal = new PublicationProposal(
                    "wave3-cluster-bkt",
                    "stale-epoch.bin",
                    0L,
                    "op-stale",
                    "art-stale",
                    4L,
                    "a".repeat(64),
                    "topology-1",
                    "policy-1",
                    Set.of(
                            Wave3ClusterTestSupport.NODE_A,
                            Wave3ClusterTestSupport.NODE_B,
                            Wave3ClusterTestSupport.NODE_C),
                    List.of(
                            new ReplicaAcknowledgement(
                                    "op-stale", "art-stale", Wave3ClusterTestSupport.NODE_A,
                                    4L, "a".repeat(64), "topology-1", "policy-1", true),
                            new ReplicaAcknowledgement(
                                    "op-stale", "art-stale", Wave3ClusterTestSupport.NODE_B,
                                    4L, "a".repeat(64), "topology-1", "policy-1", true)));
            ControlPlaneException staleEx = assertThrows(
                    ControlPlaneException.class,
                    () -> cp.compareAndPublish(staleEpochProposal).block(TIMEOUT));
            assertEquals(ControlPlaneException.Code.STALE_TOPOLOGY_EPOCH, staleEx.code());

            // Decommission D -> topology-3, activePlacementVoters excludes D
            MembershipSnapshot afterDecom = cp.proposeMembershipChange(
                            MembershipChangeProposal.decommissionVoter(
                                    "decom-d", Wave3ClusterTestSupport.NODE_D,
                                    "topology-2", "topology-3"))
                    .block(TIMEOUT);
            assertEquals("topology-3", afterDecom.topologyEpoch());
            assertEquals(Set.of(Wave3ClusterTestSupport.NODE_D), afterDecom.decommissioningVoters());
            assertEquals(3, afterDecom.activePlacementVoters().size());
            assertFalse(afterDecom.activePlacementVoters().contains(voterD));

            // Refuses decommissioning a 2nd voter when fewer than 3 active voters would remain!
            ControlPlaneException underQuorum = assertThrows(
                    ControlPlaneException.class,
                    () -> cp.proposeMembershipChange(
                                    MembershipChangeProposal.decommissionVoter(
                                            "decom-c-illegal", Wave3ClusterTestSupport.NODE_C,
                                            "topology-3", "topology-illegal"))
                            .block(TIMEOUT));
            assertEquals(ControlPlaneException.Code.INVALID_MEMBERSHIP, underQuorum.code());

            // 7. Force SNAPSHOT_VERSION_11 on all 3 voters, stop all 3 nodes, restart, and verify 100% recovery!
            assertTrue(nodeA.snapshotLocalVoter() >= 0);
            assertTrue(nodeB.snapshotLocalVoter() >= 0);
            assertTrue(nodeC.snapshotLocalVoter() >= 0);

            nodeC.close();
            nodeB.close();
            nodeA.close();
            nodeA = null;
            nodeB = null;
            nodeC = null;

            nodeA = Wave3ClusterTestSupport.startRuntime(fixture.propertiesByName().get("A"));
            nodeB = Wave3ClusterTestSupport.startRuntime(fixture.propertiesByName().get("B"));
            nodeC = Wave3ClusterTestSupport.startRuntime(fixture.propertiesByName().get("C"));

            MembershipSnapshot recoveredMembership = nodeB.controlPlane().membership().block(TIMEOUT);
            assertEquals("topology-3", recoveredMembership.topologyEpoch());
            assertEquals(4, recoveredMembership.voters().size());
            assertEquals(
                    Set.of(Wave3ClusterTestSupport.NODE_D),
                    recoveredMembership.decommissioningVoters());

            ClusterReactiveBucketRepository recoveredBucketRepo =
                    new ClusterReactiveBucketRepository(nodeB.controlPlane());
            ClusterReactiveS3ObjectRepository recoveredObjRepo =
                    new ClusterReactiveS3ObjectRepository(
                            nodeB.controlPlane(),
                            nodeB.artifacts(),
                            nodeB.coordinator(),
                            nodeB.ecObjectReader());

            Bucket recoveredBucket =
                    recoveredBucketRepo.findByName("wave3-cluster-bkt").block(TIMEOUT);
            assertNotNull(recoveredBucket);
            assertTrue(recoveredBucket.versioningEnabled());
            assertEquals(
                    2,
                    recoveredObjRepo.listVersions("wave3-cluster-bkt", "docs/renamed.txt")
                            .collectList().block(TIMEOUT).size());
            List<RepairJob> recoveredRepairs = nodeB.controlPlane()
                    .repairJobs(new RepairJobQuery(Set.of(), null))
                    .collectList().block(TIMEOUT);
            assertEquals(1, recoveredRepairs.size(),
                    "Compacted terminal repair job must not reappear after SNAPSHOT_VERSION_11 reload");

            // Remove remaining versions and delete empty bucket cleanly in consensus
            recoveredObjRepo.deleteVersion(renamedKey, v2Write.versionId()).block(TIMEOUT);
            recoveredObjRepo.deleteVersion(renamedKey, v1Write.versionId()).block(TIMEOUT);
            assertFalse(recoveredObjRepo.hasObjectsInBucket("wave3-cluster-bkt").block(TIMEOUT));
            recoveredBucketRepo.delete(recoveredBucket).block(TIMEOUT);
            assertNull(recoveredBucketRepo.findByName("wave3-cluster-bkt").block(TIMEOUT));
        } finally {
            if (nodeC != null) nodeC.close();
            if (nodeB != null) nodeB.close();
            if (nodeA != null) nodeA.close();
        }
    }

    private static S3Object pending(ObjectKey key, Map<String, String> userMeta) {
        return ActiveS3Object.createPending(key, "STANDARD", userMeta, null);
    }

    private static Flux<DataBuffer> fluxOf(byte[] bytes) {
        return Flux.just(BUFFERS.wrap(bytes.clone()));
    }

    private static byte[] readFlux(Flux<DataBuffer> flux) {
        DataBuffer joined = DataBufferUtils.join(flux).block(TIMEOUT);
        if (joined == null) {
            return new byte[0];
        }
        try {
            byte[] out = new byte[joined.readableByteCount()];
            joined.read(out);
            return out;
        } finally {
            DataBufferUtils.release(joined);
        }
    }
}
