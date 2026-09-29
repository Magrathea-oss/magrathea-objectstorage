package com.example.magrathea.cluster.control.ratis.ep10;

import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryProtocolV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofV2;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommandResult;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommands;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicy;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommit;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommitResult;
import com.example.magrathea.storageengine.cluster.application.MultipartStateProposal;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.X509MaintenanceTimeProofVerifier;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Component glue for the consensus idle-age expiry policy authority (REQ-CLUSTER-057).
 *
 * <p>ADR 0107 adds a consensus-committed idle-age policy, a policy-bound version-2 expiry
 * command, and authoritative activity recomputation. The scenario drives the real control
 * plane: a version-2 claim before any committed policy must fail closed as POLICY_ABSENT,
 * a historical version-1 entry committed before activation must replay its exact frozen
 * result after activation, a live version-1 command after activation must be rejected
 * without mutation, and every exact result must survive snapshot version 10 restore.
 */
public final class IdleSafetyExpirySteps {
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final Path ROOT = Path.of("target/ep10/idle-safety-expiry");
    private static final Instant OBSERVED = Instant.parse("2026-09-01T00:00:00Z");
    private static final Instant CERTIFICATE_NOT_BEFORE =
            Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant CERTIFICATE_NOT_AFTER =
            Instant.parse("2100-01-01T00:00:00Z");

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 20901),
            new ClusterMember("B", B, "127.0.0.1", 20902),
            new ClusterMember("C", C, "127.0.0.1", 20903)),
            "topology-idle-safety-1", "policy-idle-safety-1");
    private Map<NodeIdentity, TestCertificateAuthority.Material> materials;
    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort port;
    private X509MaintenanceTimeProofVerifier verifier;
    private long committedTerm;
    private final Map<String, ClusterMultipartUploadState> uploads = new LinkedHashMap<>();
    private final Map<String, MultipartExpiryCommandResult> resultsByUpload =
            new LinkedHashMap<>();
    private String lastClaim;
    private MultipartExpiryCommandResult lastClaimResult;
    private MultipartExpiryCommands.Expire acceptedCommand;
    private MultipartExpiryCommandResult acceptedResult;
    private MultipartExpiryCommandResult replayResult;
    private String abortedUpload;
    private MultipartExpiryPolicy committedPolicy;

    @Before("@REQ-CLUSTER-057 and @young-upload-safety")
    public void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
    }

    @After("@REQ-CLUSTER-057 and @young-upload-safety")
    public void close() {
        if (cluster != null) cluster.close();
        cluster = null;
        port = null;
    }

    @Given("a fixed A\\/B\\/C Ratis quorum with no multipart expiry policy committed")
    public void quorumWithoutCommittedPolicy() throws Exception {
        // ADR 0107: the current ClusterControlPlanePort exposes no multipart expiry policy
        // concept, so "no policy committed" holds by absence. The scenario's later
        // assertions turn that absence into RED evidence; the policy commit capability
        // arrives with the implementation.
        TestCertificateAuthority authority =
                new TestCertificateAuthority(ROOT.resolve("pki"));
        TestCertificateAuthority.Material a = authority.create(
                "A", A, CERTIFICATE_NOT_BEFORE, CERTIFICATE_NOT_AFTER);
        TestCertificateAuthority.Material b = authority.create(
                "B", B, CERTIFICATE_NOT_BEFORE, CERTIFICATE_NOT_AFTER);
        TestCertificateAuthority.Material c = authority.create(
                "C", C, CERTIFICATE_NOT_BEFORE, CERTIFICATE_NOT_AFTER);
        materials = Map.of(A, a, B, b, C, c);
        Map<NodeIdentity, RatisTlsConfig> tls = Map.of(
                A, tls(a, A), B, tls(b, B), C, tls(c, C));
        cluster = new FixedThreeNodeRatisCluster(
                membership, roots("identity"), roots("ratis"), tls, tls.get(A));
        cluster.start(List.of(A, B, C)).block(Duration.ofSeconds(12));
        NodeIdentity initialLeader = awaitAnyLeader();
        if (!initialLeader.equals(A)) {
            cluster.transferLeadership(initialLeader, A);
            awaitLeader(A);
        }
        committedTerm = cluster.currentTerm(A);
        port = cluster.controlPlane();
        verifier = new X509MaintenanceTimeProofVerifier(
                a.ca(), membership, Duration.ofSeconds(1));
    }

    @Given("an active multipart upload {string} with two committed parts at revision {int} whose latest committed activity is {int} second before the signed-voter observation")
    public void activeUploadYoung(String uploadId, Integer revision, Integer seconds)
            throws Exception {
        require(revision != null && revision == 2,
                "scenario requires the two-part upload committed at revision 2");
        uploads.put(uploadId, saveTwoPartUpload(
                uploadId, OBSERVED.minusSeconds(seconds)));
    }

    @When("a leader-ready expiry claim for {string} carries the intended policy version and digest with a coherent B-and-C signed proof")
    public void claimWithIntendedPolicy(String uploadId) {
        lastClaimResult = submitClaim(uploadId, "intended-policy");
    }

    @Then("the claim is rejected as POLICY_ABSENT without any lifecycle mutation and the upload remains active at revision {int}")
    public void rejectedAsPolicyAbsent(Integer revision) {
        require(lastClaimResult != null && !lastClaimResult.accepted(),
                "expiry claim for young upload " + lastClaim + " was ACCEPTED (code "
                        + lastClaimResult.code() + "); ADR 0107 demands rejection while the "
                        + "idle-age policy is absent and the recomputed committed activity is "
                        + "younger than any committed idle age");
        require(lastClaimResult.code().name().equals("POLICY_ABSENT"),
                "rejection code was " + lastClaimResult.code()
                        + "; the requirement names POLICY_ABSENT");
        assertActive(lastClaim, revision);
    }

    @When("the operator commits idle-age policy version {int} with exactly {int} seconds through the consensus control plane")
    public void operatorCommitsPolicy(Integer version, Integer seconds) {
        require(version != null && version == 1,
                "scenario commits policy version 1");
        require(seconds != null && seconds == 10,
                "scenario commits an idle age of exactly 10 seconds");
        MultipartExpiryPolicy policy = new MultipartExpiryPolicy(
                version, seconds, MultipartExpiryProtocolV2.policyDigest(version, seconds));
        MultipartExpiryPolicyCommitResult result =
                port.commitMultipartExpiryPolicy(new MultipartExpiryPolicyCommit(
                        "idle-safety-policy-commit", A, "idle-safety-session",
                        committedTerm, policy))
                        .block(Duration.ofSeconds(8));
        require(result != null && result.applied() && result.policyVersion() == 1
                        && result.idleAgeSeconds() == 10,
                "idle-age policy version 1 with 10 seconds was not committed through the "
                        + "consensus control plane (result " + result + ")");
        committedPolicy = policy;
    }

    @When("a leader-ready expiry claim for {string} carries the matching policy version and digest with a coherent B-and-C signed proof")
    public void claimWithMatchingPolicy(String uploadId) {
        lastClaimResult = submitClaim(uploadId, "matching-policy");
    }

    @Then("consensus rejects the claim without any lifecycle mutation because the recomputed committed activity is not strictly older than signed authoritative time minus {int} seconds")
    public void rejectedByStrictCutoff(Integer seconds) {
        require(lastClaimResult != null && !lastClaimResult.accepted(),
                "expiry claim for young upload " + lastClaim + " was ACCEPTED (code "
                        + lastClaimResult.code() + "); ADR 0107 demands rejection because the "
                        + "recomputed committed activity is not strictly older than signed "
                        + "authoritative time minus " + seconds + " seconds");
        assertActive(lastClaim, 2);
    }

    @When("a claim for {string} carries a different policy version or digest")
    public void claimWithDifferentPolicy(String uploadId) {
        lastClaimResult = submitClaim(uploadId, "different-policy");
    }

    @Then("consensus rejects it without any lifecycle mutation and the upload remains active at revision {int}")
    public void rejectedDifferentPolicy(Integer revision) {
        require(lastClaimResult != null && !lastClaimResult.accepted(),
                "expiry claim carrying a different policy version or digest for " + lastClaim
                        + " was ACCEPTED (code " + lastClaimResult.code() + "); ADR 0107 demands "
                        + "rejection without mutation");
        assertActive(lastClaim, revision);
    }

    @When("an upload {string} whose latest committed activity is exactly {int} seconds before the signed-voter observation is claimed with the committed policy")
    public void boundaryUploadClaimed(String uploadId, Integer seconds)
            throws Exception {
        claimUploadAtAge(uploadId, seconds);
    }

    @When("an upload {string} whose latest committed activity is {int} seconds before the signed-voter observation is claimed with the committed policy")
    public void agedUploadClaimed(String uploadId, Integer seconds)
            throws Exception {
        claimUploadAtAge(uploadId, seconds);
    }

    private void claimUploadAtAge(String uploadId, Integer seconds) throws Exception {
        uploads.put(uploadId, saveTwoPartUpload(
                uploadId, OBSERVED.minusSeconds(seconds)));
        lastClaimResult = submitClaim(uploadId, "committed-policy");
    }

    @When("a completed upload {string} whose final object is committed is claimed for expiry")
    public void completedUploadClaimed(String uploadId) throws Exception {
        uploads.put(uploadId, saveCompletedUpload(uploadId,
                OBSERVED.minusSeconds(11)));
        lastClaimResult = submitClaim(uploadId, "completed-claim");
    }

    @Then("consensus rejects {string} without mutation because the cutoff is strict")
    public void boundaryRejected(String uploadId) {
        MultipartExpiryCommandResult result = resultsByUpload.get(uploadId);
        require(result != null && !result.accepted(),
                "upload " + uploadId + " at exactly the idle-age cutoff was expired (code "
                        + (result == null ? "?" : result.code()) + "); ADR 0107 demands the "
                        + "strict cutoff: activity must be strictly older than signed time "
                        + "minus idle age");
        assertActive(uploadId, 2);
    }

    @Then("consensus durably aborts {string} at revision {int}")
    public void durablyAborted(String uploadId, Integer revision) {
        ClusterMultipartUploadState state = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        require(state != null && state.aborted() && !state.completed()
                        && state.revision() == revision,
                "upload " + uploadId + " was not durably aborted at revision " + revision);
        abortedUpload = uploadId;
    }

    @Then("consensus rejects {string} without mutation")
    public void rejectedWithoutMutation(String uploadId) {
        MultipartExpiryCommandResult result = resultsByUpload.get(uploadId);
        require(result != null && !result.accepted(),
                "upload " + uploadId + " was mutated by expiry (code "
                        + (result == null ? "?" : result.code()) + "); ADR 0107 demands "
                        + "rejection without mutation for completed uploads");
        ClusterMultipartUploadState state = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        require(state != null && state.completed() && !state.aborted()
                        && state.revision() == 3,
                "upload " + uploadId + " was not left completed and unchanged at revision 3");
    }

    @When("a historical version-1 expiry entry for {string} with two committed parts at revision {int} whose latest committed activity is {int} seconds before the signed-voter observation is committed with a coherent B-and-C signed proof")
    public void historicalVersion1EntryCommitted(
            String uploadId, Integer revision, Integer seconds) throws Exception {
        require(revision != null && revision == 2,
                "scenario requires the two-part upload committed at revision 2");
        uploads.put(uploadId, saveTwoPartUpload(
                uploadId, OBSERVED.minusSeconds(seconds)));
        MultipartExpiryCommandResult result = submitClaim(uploadId, "historical-v1");
        require(result != null && result.accepted()
                        && result.code() == MultipartExpiryCommandResult.Code.APPLIED,
                "historical version-1 expiry entry for " + uploadId
                        + " was not committed (code "
                        + (result == null ? "?" : result.code()) + "); ADR 0107 freezes "
                        + "version-1 semantics before activation");
    }

    @When("a historical version-1 expiry entry is replayed after the policy exists")
    public void replayHistoricalEntry() {
        require(acceptedCommand != null,
                "no committed expiry entry is available to replay");
        replayResult = port.expireMultipart(acceptedCommand)
                .block(Duration.ofSeconds(8));
    }

    @Then("it returns the exact committed version-1 result without re-evaluating activity against the new policy or clock")
    public void exactHistoricalReplayResult() {
        require(replayResult != null && acceptedResult != null
                        && replayResult.equals(acceptedResult),
                "historical expiry replay did not return the exact committed result; "
                        + "ADR 0107 freezes version-1 replay under its original semantics");
    }

    @When("a live version-1 expiry command for {string} presented after activation is rejected without mutation")
    public void liveVersion1CommandRejected(String uploadId) {
        MultipartExpiryCommandResult result = submitClaim(uploadId, "live-v1");
        require(result != null && !result.accepted(),
                "live version-1 expiry command for " + uploadId + " was accepted (code "
                        + (result == null ? "?" : result.code()) + ") after activation; "
                        + "ADR 0107 requires rejection without mutation");
        assertActive(uploadId, 2);
    }

    @Then("every rejection and transition records a sanitized exact result that survives snapshot version {int} restore on all three nodes")
    public void survivesSnapshotRestore(Integer version) throws Exception {
        require(abortedUpload != null, "no durably aborted upload to verify after restore");
        for (NodeIdentity identity : List.of(A, B, C)) {
            cluster.snapshot(identity);
        }
        cluster.close();
        cluster = null;
        Thread.sleep(300);
        Map<NodeIdentity, RatisTlsConfig> tls = Map.of(
                A, tls(materials.get(A), A),
                B, tls(materials.get(B), B),
                C, tls(materials.get(C), C));
        cluster = new FixedThreeNodeRatisCluster(
                membership, roots("identity"), roots("ratis"), tls, tls.get(A));
        cluster.start(List.of(C, A, B)).block(Duration.ofSeconds(12));
        NodeIdentity leader = awaitAnyLeader();
        if (!leader.equals(A)) {
            cluster.transferLeadership(leader, A);
            awaitLeader(A);
        }
        port = cluster.controlPlane();
        MultipartExpiryCommandResult replay = port.expireMultipart(acceptedCommand)
                .block(Duration.ofSeconds(8));
        require(replay != null && replay.equals(acceptedResult),
                "snapshot restore did not preserve the exact committed expiry result");
        ClusterMultipartUploadState restored = port.multipart(abortedUpload)
                .block(Duration.ofSeconds(8));
        require(restored != null && restored.aborted() && restored.revision() == 3,
                "snapshot restore lost the durably aborted upload state");
        for (NodeIdentity identity : List.of(A, B, C)) {
            int observed = latestSnapshotVersion(roots("ratis").get(identity));
            require(observed == version,
                    "node " + identity + " persisted control snapshot version " + observed
                            + " but the requirement demands version " + version
                            + " carrying the committed idle-age policy");
        }
    }

    private MultipartExpiryCommandResult submitClaim(String uploadId, String suffix) {
        ClusterMultipartUploadState state = uploads.get(uploadId);
        require(state != null, "no committed upload state recorded for " + uploadId);
        if ("live-v1".equals(suffix) || "historical-v1".equals(suffix)) {
            return submitV1Claim(uploadId, suffix, state);
        }
        int policyVersion;
        byte[] policyDigest;
        switch (suffix) {
            case "intended-policy" -> {
                policyVersion = 1;
                policyDigest = MultipartExpiryProtocolV2.policyDigest(1, 10);
            }
            case "different-policy" -> {
                policyVersion = 1;
                policyDigest = MultipartExpiryProtocolV2.policyDigest(1, 11);
            }
            default -> {
                require(committedPolicy != null,
                        "no committed idle-age policy recorded for claim " + suffix);
                policyVersion = committedPolicy.policyVersion();
                policyDigest = committedPolicy.digest();
            }
        }
        return submitV2Claim(uploadId, suffix, state, policyVersion, policyDigest);
    }

    private MultipartExpiryCommandResult submitV1Claim(
            String uploadId, String suffix, ClusterMultipartUploadState state) {
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.EXPIRE,
                "idle-safety-" + suffix + "-" + uploadId,
                "idle-safety-task",
                OBSERVED,
                A,
                "idle-safety-session",
                committedTerm,
                0,
                OBSERVED.plusSeconds(30));
        MaintenanceTimeProof proof = coherentProof(challenge, OBSERVED);
        MultipartExpiryCommands.Expire command = new MultipartExpiryCommands.Expire(
                challenge.commandId(),
                uploadId,
                challenge.taskId(),
                challenge.owner(),
                challenge.processSession(),
                challenge.leaderTerm(),
                challenge.cycleDue(),
                challenge.deadline(),
                challenge.fencingToken(),
                state.revision(),
                latestActivity(state),
                proof);
        MultipartExpiryCommandResult result = port.expireMultipart(command)
                .block(Duration.ofSeconds(8));
        lastClaim = uploadId;
        resultsByUpload.put(uploadId, result);
        if (result != null && result.accepted()
                && (acceptedCommand == null || result.code() == MultipartExpiryCommandResult.Code.APPLIED)) {
            acceptedCommand = command;
            acceptedResult = result;
        }
        return result;
    }

    private MultipartExpiryCommandResult submitV2Claim(
            String uploadId, String suffix, ClusterMultipartUploadState state,
            int policyVersion, byte[] policyDigest) {
        MaintenanceTimeChallengeV2 challenge = new MaintenanceTimeChallengeV2(
                "idle-safety-" + suffix + "-" + uploadId,
                "idle-safety-task",
                uploadId,
                A,
                "idle-safety-session",
                committedTerm,
                0,
                OBSERVED,
                OBSERVED.plusSeconds(30),
                state.revision(),
                policyVersion,
                policyDigest);
        MaintenanceTimeProofV2 proof = new MaintenanceTimeProofV2(challenge, List.of(
                sign(B, challenge, OBSERVED),
                sign(C, challenge, OBSERVED.plusMillis(100))));
        MultipartExpiryCommands.ExpireV2 command = new MultipartExpiryCommands.ExpireV2(
                challenge.commandId(),
                uploadId,
                challenge.taskId(),
                challenge.owner(),
                challenge.processSession(),
                challenge.leaderTerm(),
                challenge.cycleDue(),
                challenge.deadline(),
                challenge.fencingToken(),
                challenge.expectedRevision(),
                policyVersion,
                policyDigest,
                proof);
        MultipartExpiryCommandResult result = port.expireMultipartV2(command)
                .block(Duration.ofSeconds(8));
        lastClaim = uploadId;
        resultsByUpload.put(uploadId, result);
        return result;
    }

    private ClusterMultipartUploadState saveTwoPartUpload(String uploadId,
            Instant activity) throws Exception {
        ClusterMultipartUploadState initiated = port.saveMultipart(
                new MultipartStateProposal(
                        0, "idle-safety-init-" + uploadId,
                        new ClusterMultipartUploadState(
                                "aggregate-" + uploadId,
                                "bucket-idle-safety",
                                "bucket-idle-safety",
                                "exports/2026/" + uploadId + ".bin",
                                uploadId,
                                activity,
                                List.of(),
                                false,
                                false,
                                1)))
                .block(Duration.ofSeconds(8));
        require(initiated != null && initiated.revision() == 1 && initiated.active(),
                "upload " + uploadId + " was not initiated at revision 1");
        ClusterMultipartUploadState withParts = port.saveMultipart(
                new MultipartStateProposal(
                        1, "idle-safety-parts-" + uploadId,
                        new ClusterMultipartUploadState(
                                "aggregate-" + uploadId,
                                "bucket-idle-safety",
                                "bucket-idle-safety",
                                "exports/2026/" + uploadId + ".bin",
                                uploadId,
                                activity,
                                List.of(
                                        new ClusterMultipartPart(1, "etag-1", 5L, activity),
                                        new ClusterMultipartPart(2, "etag-2", 5L, activity)),
                                false,
                                false,
                                2)))
                .block(Duration.ofSeconds(8));
        require(withParts != null && withParts.revision() == 2 && withParts.active()
                        && withParts.parts().size() == 2,
                "upload " + uploadId + " was not committed with two parts at revision 2");
        return withParts;
    }

    private ClusterMultipartUploadState saveCompletedUpload(String uploadId,
            Instant activity) throws Exception {
        ClusterMultipartUploadState withParts = saveTwoPartUpload(uploadId, activity);
        ClusterMultipartUploadState completed = port.saveMultipart(
                new MultipartStateProposal(
                        2, "idle-safety-complete-" + uploadId,
                        new ClusterMultipartUploadState(
                                "aggregate-" + uploadId,
                                "bucket-idle-safety",
                                "bucket-idle-safety",
                                "exports/2026/" + uploadId + ".bin",
                                uploadId,
                                activity,
                                withParts.parts(),
                                true,
                                false,
                                3)))
                .block(Duration.ofSeconds(8));
        require(completed != null && completed.completed() && !completed.aborted()
                        && completed.revision() == 3,
                "upload " + uploadId + " was not committed as completed at revision 3");
        return completed;
    }

    private void assertActive(String uploadId, Integer revision) {
        ClusterMultipartUploadState state = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        require(state != null && state.active() && state.revision() == revision,
                "upload " + uploadId + " must remain active at revision " + revision
                        + " but was " + describe(state));
    }

    private static String describe(ClusterMultipartUploadState state) {
        if (state == null) return "absent";
        return "revision " + state.revision()
                + (state.completed() ? " completed"
                : state.aborted() ? " aborted" : " active");
    }

    private static Instant latestActivity(ClusterMultipartUploadState state) {
        Instant latest = state.initiated();
        for (ClusterMultipartPart part : state.parts()) {
            if (part.lastModified().isAfter(latest)) {
                latest = part.lastModified();
            }
        }
        return latest;
    }

    private static int latestSnapshotVersion(Path ratisRoot) throws IOException {
        if (!Files.exists(ratisRoot)) {
            throw new AssertionError("ratis root missing: " + ratisRoot);
        }
        int latest = -1;
        try (Stream<Path> paths = Files.walk(ratisRoot)) {
            for (Path path : paths.filter(Files::isRegularFile).toList()) {
                String name = path.getFileName().toString();
                // Ratis names snapshots snapshot.<term>_<index> under the
                // state-machine snapshot directory; the first int is the
                // schema version written by the control state machine.
                if (!name.startsWith("snapshot.") || name.endsWith(".md5")
                        || name.contains("inprogress")) {
                    continue;
                }
                try (DataInputStream in =
                             new DataInputStream(Files.newInputStream(path))) {
                    latest = Math.max(latest, in.readInt());
                }
            }
        }
        return latest;
    }

    private MaintenanceTimeProof coherentProof(
            MaintenanceTimeChallenge challenge,
            Instant observedAt) {
        return new MaintenanceTimeProof(challenge, List.of(
                sign(B, challenge, observedAt),
                sign(C, challenge, observedAt.plusMillis(100))));
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            MaintenanceTimeChallenge challenge,
            Instant observedAt) {
        return new X509MaintenanceTimeAttestationSigner(
                identity,
                materials.get(identity).certificate(),
                materials.get(identity).key(),
                Clock.fixed(observedAt, ZoneOffset.UTC))
                .attest(challenge);
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            MaintenanceTimeChallengeV2 challenge,
            Instant observedAt) {
        return new X509MaintenanceTimeAttestationSigner(
                identity,
                materials.get(identity).certificate(),
                materials.get(identity).key(),
                Clock.fixed(observedAt, ZoneOffset.UTC))
                .attest(challenge, observedAt);
    }

    private NodeIdentity awaitAnyLeader() throws Exception {
        for (int index = 0; index < 200; index++) {
            var leader = cluster.leaderIdentity();
            if (leader.isPresent()) return leader.orElseThrow();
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

    private static RatisTlsConfig tls(
            TestCertificateAuthority.Material material,
            NodeIdentity identity) {
        return new RatisTlsConfig(material.certificate(), material.key(),
                material.ca(), identity, Set.of(A, B, C));
    }

    private static Map<NodeIdentity, Path> roots(String child) {
        return Map.of(
                A, ROOT.resolve("node-a").resolve(child),
                B, ROOT.resolve("node-b").resolve(child),
                C, ROOT.resolve("node-c").resolve(child));
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (Stream<Path> paths = Files.walk(path)) {
            for (Path candidate : paths.sorted(java.util.Comparator.reverseOrder())
                    .toList()) {
                Files.deleteIfExists(candidate);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
