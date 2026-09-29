package com.example.magrathea.bootstrap.ep10;

import com.example.magrathea.bootstrap.ClusterMultipartExpiryTask;
import com.example.magrathea.bootstrap.ClusterMultipartPartReclaimStore;
import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryProtocolV2;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveBucketRepository;
import com.example.magrathea.reactive.infrastructure.adapter.persistence.InMemoryReactiveS3ObjectRepository;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofSource;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofV2;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicy;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommit;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommitResult;
import com.example.magrathea.storageengine.cluster.application.MultipartStateProposal;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Component-spec glue for the leader-side expiry proposer policy slice of
 * REQ-CLUSTER-057: the task must follow the consensus-committed idle-age policy
 * before it touches the shared cleanup fence.
 */
public final class ClusterMultipartExpiryPolicySteps {
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final Path ROOT = Path.of("target/ep10/expiry-policy-proposer");
    private static final String BUCKET = "bucket-expiry-057-policy";
    private static final String OBJECT_KEY = "exports/2026/policy-ledger.bin";
    private static final String TASK_ID = "cluster-multipart-expiry-policy";
    private static final String SESSION = "expiry-policy-proposer-session";
    private static final String YOUNG = "expirypolicyyoung";
    private static final String OLD = "expirypolicyold";
    private static final int YOUNG_PARTS = 2;
    private static final int OLD_PARTS = 1;
    private static final Duration WAIT = Duration.ofSeconds(12);
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort port;
    private MaintenanceTimeProofSource proofSource;
    private MultipartUploadAccessFence fence;
    private ClusterMultipartPartReclaimStore partStore;
    private ClusterMultipartExpiryTask task;
    private ReactiveObjectService objectService;
    private NodeIdentity leader;
    private long committedTerm;
    private ClusterMultipartExpiryTask.Status beforeStatus;
    private ClusterMultipartExpiryTask.Status afterStatus;
    private Optional<MultipartUploadAccessFence.ForegroundLease> heldForeground =
            Optional.empty();

    @Before("@REQ-CLUSTER-057 and @proposer-safety")
    public void reset() {
        heldForeground = Optional.empty();
        cluster = null;
        port = null;
        proofSource = null;
        fence = null;
        partStore = null;
        task = null;
        objectService = null;
        beforeStatus = null;
        afterStatus = null;
        deleteRoot();
    }

    @After("@REQ-CLUSTER-057 and @proposer-safety")
    public void close() {
        if (task != null) {
            task.close();
        }
        if (cluster != null) {
            cluster.close();
        }
        heldForeground.ifPresent(MultipartUploadAccessFence.ForegroundLease::close);
        heldForeground = Optional.empty();
    }

    @Given("validation mode {string} is selected for the proposer policy slice of requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        require(mode.contains("real three-voter consensus multipart state")
                        && mode.contains("real cluster part-store key derivation")
                        && mode.contains("real object service over in-memory repositories")
                        && mode.contains("real process-local CAS cleanup fence")
                        && mode.contains("leader-side task status inspection"),
                "validation mode must declare the real consensus, key derivation, object "
                        + "service, cleanup fence, and task status inspection");
        require(requirement.equals("REQ-CLUSTER-057"),
                "proposer policy slice belongs to REQ-CLUSTER-057");
    }

    @Given("a fixed A\\/B\\/C Ratis quorum with the leader-side expiry task, a young multipart upload {string} whose latest committed activity is {int} second before the cycle, and an old multipart upload {string} whose latest committed activity is one hour before the cycle")
    public void quorumWithTaskAndUploads(
            String youngUpload, Integer youngAgeSeconds, String oldUpload)
            throws Exception {
        require(YOUNG.equals(youngUpload) && OLD.equals(oldUpload),
                "the proposer policy slice is bound to expirypolicyyoung and expirypolicyold");
        require(youngAgeSeconds != null && youngAgeSeconds == 1,
                "the young upload activity is bound to 1 second before the cycle");
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
        TestCertificateAuthority.Material a = authority.create("A", A);
        TestCertificateAuthority.Material b = authority.create("B", B);
        TestCertificateAuthority.Material c = authority.create("C", C);
        Map<NodeIdentity, TestCertificateAuthority.Material> materials =
                Map.of(A, a, B, b, C, c);
        Map<NodeIdentity, RatisTlsConfig> tls = Map.of(
                A, tls(a, A), B, tls(b, B), C, tls(c, C));
        cluster = new FixedThreeNodeRatisCluster(
                membership(), roots("identity"), roots("ratis"), tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(WAIT);
        NodeIdentity initialLeader = awaitAnyLeader();
        if (!initialLeader.equals(A)) {
            cluster.transferLeadership(initialLeader, A);
            awaitLeader(A);
        }
        leader = A;
        committedTerm = cluster.currentTerm(A);
        port = cluster.controlPlane();
        proofSource = proofSource(materials);
        InMemoryReactiveS3ObjectRepository objectRepo =
                new InMemoryReactiveS3ObjectRepository();
        objectService = new ReactiveObjectService(
                objectRepo, objectRepo, new InMemoryReactiveBucketRepository());
        fence = new MultipartUploadAccessFence();
        partStore = new ClusterMultipartPartReclaimStore(objectService, port);
        seedUpload(YOUNG, YOUNG_PARTS, Instant.now().minusSeconds(1));
        seedUpload(OLD, OLD_PARTS, Instant.now().minusSeconds(3600));
        task = new ClusterMultipartExpiryTask(
                leader, SESSION, TASK_ID, port, proofSource,
                Clock.systemUTC(), fence, partStore);
    }

    @When("the first due expiry cycle runs without any committed idle-age policy")
    public void runFirstCycleWithoutPolicy() {
        runCycle();
    }

    @Then("the task proposes no expiry command and both uploads remain active at revision {int} with all part objects intact")
    public void noExpiryProposal(Integer revision) {
        require(revision != null && revision == 2,
                "the seeded uploads are bound to revision 2");
        assertActiveAtRevision2(YOUNG);
        assertActiveAtRevision2(OLD);
        require(remainingParts(YOUNG) == YOUNG_PARTS
                        && remainingParts(OLD) == OLD_PARTS,
                "without a committed policy the task must not propose any expiry command "
                        + "and every part object must remain intact");
    }

    @When("the operator commits idle-age policy version {int} with exactly {int} seconds through the consensus control plane")
    public void commitIdleAgePolicy(Integer version, Integer idleAgeSeconds) {
        require(version != null && version == 1
                        && idleAgeSeconds != null && idleAgeSeconds == 10,
                "the committed policy is bound to version 1 with exactly 10 seconds");
        MultipartExpiryPolicy policy = new MultipartExpiryPolicy(
                1, 10, MultipartExpiryProtocolV2.policyDigest(1, 10));
        MultipartExpiryPolicyCommit commit = new MultipartExpiryPolicyCommit(
                "idle-policy-commit-057", leader, SESSION, committedTerm, policy);
        MultipartExpiryPolicyCommitResult result =
                port.commitMultipartExpiryPolicy(commit).block(WAIT);
        require(result != null && result.applied()
                        && result.policyVersion() == 1
                        && result.idleAgeSeconds() == 10,
                "consensus control plane must apply idle-age policy version 1 "
                        + "with exactly 10 seconds");
    }

    @Given("a foreground multipart lease holds the shared cleanup fence for {string}")
    public void holdForegroundLease(String uploadId) {
        heldForeground = fence.tryAcquireForeground(UploadId.of(uploadId));
        require(heldForeground.isPresent(), "foreground lease was not acquired");
    }

    @When("the next due expiry cycle runs")
    public void runNextCycle() {
        runCycle();
    }

    @Then("the task reports no blocked upload and no failure for this cycle because the young upload is filtered as not idle before the cleanup fence")
    public void noBlockedNoFailure() {
        require(afterStatus != null && beforeStatus != null
                        && afterStatus.blocked() - beforeStatus.blocked() == 0
                        && afterStatus.failures() - beforeStatus.failures() == 0,
                "the young upload is filtered as not idle before the cleanup fence, "
                        + "so the cycle must not report it as blocked or failed");
    }

    @Then("{string} remains active at revision {int} with all part objects intact")
    public void youngRemainsActive(String uploadId, Integer revision) {
        require(YOUNG.equals(uploadId), "the young upload is bound to expirypolicyyoung");
        require(revision != null && revision == 2,
                "the young upload is bound to revision 2");
        assertActiveAtRevision2(YOUNG);
        require(remainingParts(YOUNG) == YOUNG_PARTS,
                "the young upload must keep every part object");
    }

    @Then("{string} is durably aborted at revision {int} and its part objects are reclaimed")
    public void oldAbortedAndReclaimed(String uploadId, Integer revision) {
        require(OLD.equals(uploadId), "the old upload is bound to expirypolicyold");
        require(revision != null && revision == 3,
                "the aborted upload is bound to revision 3");
        ClusterMultipartUploadState state = port.multipart(OLD).block(WAIT);
        require(state != null && state.aborted() && !state.completed()
                        && state.revision() == 3,
                "consensus must durably abort the old upload at revision 3");
        require(remainingParts(OLD) == 0,
                "the reclaim must remove every part object of the aborted upload");
    }

    private void runCycle() {
        Instant due = Instant.now();
        Instant deadline = due.plusSeconds(30);
        beforeStatus = task.status();
        task.runCycle(committedTerm, due, deadline, 5, () -> false).block(WAIT);
        afterStatus = task.status();
        require(afterStatus != null && !afterStatus.scanActive(),
                "cycle must complete without an active scan");
    }

    private void assertActiveAtRevision2(String uploadId) {
        ClusterMultipartUploadState state = port.multipart(uploadId).block(WAIT);
        require(state != null && state.active() && !state.aborted()
                        && !state.completed() && state.revision() == 2,
                uploadId + " must remain active at revision 2");
    }

    private void seedUpload(String uploadId, int partCount, Instant activity) {
        MultipartUpload keyHolder = MultipartUpload.restore(
                MultipartUpload.Id.of("aggregate-" + uploadId),
                Bucket.Id.of(BUCKET),
                ObjectKey.of(BUCKET, OBJECT_KEY),
                UploadId.of(uploadId),
                activity,
                List.of(), false, false);
        List<ClusterMultipartPart> parts = new java.util.ArrayList<>();
        for (int part = 1; part <= partCount; part++) {
            S3MultipartPartStore.StoredPart stored =
                    savePart(keyHolder, part);
            parts.add(new ClusterMultipartPart(
                    part, stored.etag(), stored.size(), activity));
        }
        ClusterMultipartUploadState initial = new ClusterMultipartUploadState(
                "aggregate-" + uploadId, BUCKET, BUCKET, OBJECT_KEY, uploadId,
                activity, List.of(), false, false, 1);
        ClusterMultipartUploadState initiated = port.saveMultipart(
                new MultipartStateProposal(0,
                        "expiry-policy-init-" + uploadId, initial))
                .block(WAIT);
        require(initiated != null && initiated.revision() == 1 && initiated.active(),
                "multipart upload was not initiated at revision 1");
        ClusterMultipartUploadState withParts = new ClusterMultipartUploadState(
                "aggregate-" + uploadId, BUCKET, BUCKET, OBJECT_KEY, uploadId,
                activity, parts, false, false, 2);
        ClusterMultipartUploadState committed = port.saveMultipart(
                new MultipartStateProposal(1,
                        "expiry-policy-parts-" + uploadId, withParts))
                .block(WAIT);
        require(committed != null && committed.revision() == 2
                        && committed.active() && committed.parts().size() == partCount,
                "multipart upload with parts was not committed at revision 2");
    }

    private S3MultipartPartStore.StoredPart savePart(
            MultipartUpload keyHolder, int partNumber) {
        S3MultipartPartStore.StoredPart stored = partStore.savePart(
                keyHolder, PartNumber.of(partNumber),
                Flux.just(BUFFERS.wrap(("part-" + partNumber + "-payload")
                        .getBytes(StandardCharsets.UTF_8))))
                .block(WAIT);
        require(stored != null && stored.etag() != null && !stored.etag().isBlank()
                        && stored.size() > 0,
                "part object must be stored with an ETag and a positive size");
        return stored;
    }

    private long remainingParts(String uploadId) {
        int partCount = YOUNG.equals(uploadId) ? YOUNG_PARTS : OLD_PARTS;
        long count = 0;
        for (int part = 1; part <= partCount; part++) {
            if (objectService.findByBucketAndKey(partKey(uploadId, part))
                    .block(WAIT) != null) {
                count++;
            }
        }
        return count;
    }

    private static ObjectKey partKey(String uploadId, int partNumber) {
        // Mirrors the adapter's S3InternalObjectKeys.multipartPart derivation.
        return ObjectKey.of(BUCKET,
                ".magrathea-internal/multipart/" + uploadId + "/part-" + partNumber);
    }

    private MaintenanceTimeProofSource proofSource(
            Map<NodeIdentity, TestCertificateAuthority.Material> materials) {
        return new MaintenanceTimeProofSource() {
            @Override
            public Mono<MaintenanceTimeProof> prove(
                    MaintenanceTimeChallenge challenge) {
                return Flux.merge(
                                Mono.fromCallable(() -> sign(B, challenge, materials)),
                                Mono.fromCallable(() -> sign(C, challenge, materials)))
                        .collectList()
                        .flatMap(list -> Mono.just(new MaintenanceTimeProof(challenge, list)));
            }

            @Override
            public Mono<MaintenanceTimeProofV2> proveV2(
                    MaintenanceTimeChallengeV2 challenge) {
                return Flux.merge(
                                Mono.fromCallable(() -> sign(B, challenge, materials)),
                                Mono.fromCallable(() -> sign(C, challenge, materials)))
                        .collectList()
                        .flatMap(list -> Mono.just(new MaintenanceTimeProofV2(challenge, list)));
            }
        };
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            MaintenanceTimeChallenge challenge,
            Map<NodeIdentity, TestCertificateAuthority.Material> materials) {
        TestCertificateAuthority.Material material = materials.get(identity);
        return new X509MaintenanceTimeAttestationSigner(
                identity, material.certificate(), material.key(),
                Clock.fixed(Clock.systemUTC().instant(), ZoneOffset.UTC))
                .attest(challenge);
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            MaintenanceTimeChallengeV2 challenge,
            Map<NodeIdentity, TestCertificateAuthority.Material> materials) {
        TestCertificateAuthority.Material material = materials.get(identity);
        return new X509MaintenanceTimeAttestationSigner(
                identity, material.certificate(), material.key(),
                Clock.fixed(Clock.systemUTC().instant(), ZoneOffset.UTC))
                .attest(challenge);
    }

    private MembershipSnapshot membership() {
        return new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", 20911),
                new ClusterMember("B", B, "127.0.0.1", 20912),
                new ClusterMember("C", C, "127.0.0.1", 20913)),
                "topology-expiry-policy-proposer-1", "policy-expiry-policy-proposer-1");
    }

    private Map<NodeIdentity, Path> roots(String child) {
        return Map.of(
                A, ROOT.resolve("node-a").resolve(child),
                B, ROOT.resolve("node-b").resolve(child),
                C, ROOT.resolve("node-c").resolve(child));
    }

    private static RatisTlsConfig tls(
            TestCertificateAuthority.Material material, NodeIdentity identity) {
        return new RatisTlsConfig(material.certificate(), material.key(),
                material.ca(), identity, Set.of(A, B, C));
    }

    private NodeIdentity awaitAnyLeader() throws Exception {
        for (int index = 0; index < 200; index++) {
            var observed = cluster.leaderIdentity();
            if (observed.isPresent()) {
                return observed.orElseThrow();
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Ratis leader did not become ready");
    }

    private void awaitLeader(NodeIdentity expected) throws Exception {
        for (int index = 0; index < 200; index++) {
            if (cluster.leaderIdentity().filter(expected::equals).isPresent()) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("Ratis leader did not become " + expected);
    }

    private static void deleteRoot() {
        if (!Files.exists(ROOT)) {
            return;
        }
        try (var paths = Files.walk(ROOT)) {
            paths.sorted(Comparator.reverseOrder())
                    .forEach(path -> path.toFile().delete());
        } catch (IOException ignored) {
            // best effort: the fresh PKI and Ratis roots tolerate a stale tree
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
