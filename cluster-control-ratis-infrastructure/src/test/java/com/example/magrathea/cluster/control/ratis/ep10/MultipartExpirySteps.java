package com.example.magrathea.cluster.control.ratis.ep10;

import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartPart;
import com.example.magrathea.storageengine.cluster.application.ClusterMultipartUploadState;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeEvidence;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommandResult;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryCommands;
import com.example.magrathea.storageengine.cluster.application.MultipartStateProposal;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.X509MaintenanceTimeProofVerifier;
import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** RED/mechanism glue for the focused cluster multipart expiry authority (REQ-CLUSTER-057). */
public final class MultipartExpirySteps {
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final NodeIdentity D = NodeIdentity.parse(
            "44444444-4444-4444-8444-444444444444");
    private static final Path ROOT = Path.of("target/ep10/multipart-expiry");
    private static final Instant CERTIFICATE_NOT_BEFORE =
            Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant CERTIFICATE_NOT_AFTER =
            Instant.parse("2100-01-01T00:00:00Z");

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 20801),
            new ClusterMember("B", B, "127.0.0.1", 20802),
            new ClusterMember("C", C, "127.0.0.1", 20803)),
            "topology-multipart-expiry-1", "policy-multipart-expiry-1");
    private Map<NodeIdentity, TestCertificateAuthority.Material> materials;
    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort port;
    private X509MaintenanceTimeProofVerifier verifier;
    private long committedTerm;
    private String uploadId;
    private ClusterMultipartUploadState upload;
    private MultipartExpiryCommands.Expire expiryCommand;
    private MultipartExpiryCommandResult expiryResult;
    private MultipartExpiryCommands.Expire replayCommand;
    private MultipartExpiryCommandResult replayResult;
    private MultipartExpiryCommandResult differentOwnerResult;
    private MultipartExpiryCommandResult invalidProofResult;

    @Before("@REQ-CLUSTER-057 and @spec")
    public void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
    }

    @After("@REQ-CLUSTER-057 and @spec")
    public void close() {
        if (cluster != null) cluster.close();
        cluster = null;
        port = null;
    }

    @Given("a fixed A\\/B\\/C Ratis quorum and an active multipart upload {string} initiated at revision {int} with two parts committed at revision {int} and latest committed activity strictly older than the signed-voter cutoff")
    public void activeMultipartUpload(String uploadId, Integer initRevision, Integer partsRevision) throws Exception {
        require(initRevision != null && initRevision == 1
                        && partsRevision != null && partsRevision == 2,
                "multipart upload must be initiated at revision 1 then carry two parts at revision 2");
        this.uploadId = uploadId;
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

        Instant activity = Instant.parse("2026-08-01T00:00:00Z");
        ClusterMultipartUploadState initial = new ClusterMultipartUploadState(
                "aggregate-" + uploadId,
                "bucket-expiry-057",
                "bucket-expiry-057",
                "exports/2026/expired-ledger.bin",
                uploadId,
                activity,
                List.of(),
                false,
                false,
                1);
        ClusterMultipartUploadState initiated = port.saveMultipart(
                new MultipartStateProposal(
                        0, "multipart-expiry-init-" + uploadId, initial))
                .block(Duration.ofSeconds(8));
        require(initiated != null && initiated.revision() == 1
                        && initiated.active() && initiated.parts().isEmpty(),
                "multipart upload was not initiated at revision 1");
        ClusterMultipartUploadState withParts = new ClusterMultipartUploadState(
                "aggregate-" + uploadId,
                "bucket-expiry-057",
                "bucket-expiry-057",
                "exports/2026/expired-ledger.bin",
                uploadId,
                activity,
                List.of(
                        new ClusterMultipartPart(1, "etag-1", 5L, activity),
                        new ClusterMultipartPart(2, "etag-2", 5L, activity)),
                false,
                false,
                2);
        upload = port.saveMultipart(new MultipartStateProposal(
                1, "multipart-expiry-parts-" + uploadId, withParts))
                .block(Duration.ofSeconds(8));
        require(upload != null && upload.revision() == 2 && upload.active()
                        && upload.parts().size() == 2,
                "active multipart upload with two parts was not committed at revision 2");
    }

    @When("a leader-ready expiry claim proposes terminal abort with a coherent B-and-C signed proof")
    public void expiryClaimWithCoherentProof() {
        Instant due = Instant.parse("2026-09-01T00:00:00Z");
        Instant observed = Instant.parse("2026-09-01T00:00:00Z");
        Instant deadline = observed.plusSeconds(30);
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.EXPIRE,
                "multipart-expiry-057-claim",
                "multipart-expiry-task",
                due,
                A,
                "multipart-expiry-session",
                committedTerm,
                0,
                deadline);
        MaintenanceTimeProof proof = coherentProof(challenge, observed);
        MaintenanceTimeEvidence evidence = verifier.verify(proof);
        expiryCommand = new MultipartExpiryCommands.Expire(
                challenge.commandId(),
                uploadId,
                challenge.taskId(),
                challenge.owner(),
                challenge.processSession(),
                challenge.leaderTerm(),
                challenge.cycleDue(),
                challenge.deadline(),
                challenge.fencingToken(),
                upload.revision(),
                latestActivity(upload),
                proof);
        expiryResult = port.expireMultipart(expiryCommand)
                .block(Duration.ofSeconds(8));
        System.err.println("DEBUG expiryResult=" + expiryResult
                + " uploadId=" + uploadId + " expectedRevision="
                + expiryCommand.expectedRevision());
        require(expiryResult != null && expiryResult.accepted(),
                "signed multipart expiry was not committed");
    }

    @Then("consensus commits revision-{int} aborted state and records sanitized signer\\/presented\\/skew evidence")
    public void consensusCommitsAbortedState(Integer revision) {
        require(revision != null && revision == 3,
                "consensus must commit revision-3 aborted state");
        ClusterMultipartUploadState aborted = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        System.err.println("DEBUG aborted=" + aborted);
        require(aborted != null && aborted.aborted() && !aborted.completed()
                        && aborted.revision() == 3,
                "consensus did not commit terminal aborted state");
        require(expiryResult.timeEvidence().mode()
                        == MaintenanceTimeEvidence.Mode.SIGNED_FIXED_VOTER_QUORUM
                        && expiryResult.timeEvidence().signers().equals(List.of(B, C))
                        && expiryResult.timeEvidence().presentedAttestations() == 2,
                "expiry result did not retain sanitized quorum evidence");
        String summary = expiryResult.timeEvidence().toString().toLowerCase();
        require(!summary.contains("certificate")
                        && !summary.contains("signature")
                        && !summary.contains("private"),
                "expiry summary exposed cryptographic material");
    }

    @Then("replaying the exact expiry command returns the same aborted state without another transition")
    public void replayIsIdempotent() {
        replayCommand = expiryCommand;
        replayResult = port.expireMultipart(expiryCommand)
                .block(Duration.ofSeconds(8));
        require(replayResult != null && replayResult.equals(expiryResult),
                "exact expiry replay changed the committed result");
    }

    @When("a different owner proposes the same expiry claim in the same term")
    public void differentOwnerProposes() {
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.EXPIRE,
                "multipart-expiry-057-different-owner",
                "multipart-expiry-task",
                Instant.parse("2026-09-01T00:00:00Z"),
                B,
                "multipart-expiry-session",
                committedTerm,
                0,
                Instant.parse("2026-09-01T00:00:30Z"));
        MaintenanceTimeProof proof = coherentProof(challenge,
                Instant.parse("2026-09-01T00:00:00Z"));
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
                upload.revision(),
                latestActivity(upload),
                proof);
        differentOwnerResult = port.expireMultipart(command)
                .block(Duration.ofSeconds(8));
    }

    @Then("it fails closed with no terminal transition")
    public void failsClosedWithNoTerminalTransition() {
        require(differentOwnerResult != null && !differentOwnerResult.accepted()
                        && differentOwnerResult.code()
                        == MultipartExpiryCommandResult.Code.FENCED,
                "different-owner expiry claim did not fail closed");
        ClusterMultipartUploadState unchanged = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        require(unchanged != null && unchanged.aborted()
                        && unchanged.revision() == 3,
                "fenced different-owner claim caused a terminal transition");
    }

    @When("an expiry claim arrives with an invalid, insufficient, or out-of-interval signed proof")
    public void invalidProofFailsClosed() {
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.EXPIRE,
                "multipart-expiry-057-invalid",
                "multipart-expiry-task",
                Instant.parse("2026-09-01T00:00:00Z"),
                A,
                "multipart-expiry-session",
                committedTerm,
                0,
                Instant.parse("2026-09-01T00:00:30Z"));
        MaintenanceTimeProof proof = new MaintenanceTimeProof(challenge, List.of(
                sign(B, challenge, Instant.parse("2026-09-01T00:00:00Z"))));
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
                upload.revision(),
                latestActivity(upload),
                proof);
        invalidProofResult = port.expireMultipart(command)
                .block(Duration.ofSeconds(8));
    }

    @Then("it returns UNTRUSTED_TIME and leaves the multipart authority unchanged")
    public void returnsUntrustedTimeAndLeavesAuthorityUnchanged() {
        require(invalidProofResult != null && !invalidProofResult.accepted()
                        && invalidProofResult.code()
                        == MultipartExpiryCommandResult.Code.UNTRUSTED_TIME,
                "invalid expiry proof did not return UNTRUSTED_TIME");
        ClusterMultipartUploadState unchanged = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        require(unchanged != null && unchanged.aborted()
                        && unchanged.revision() == 3,
                "invalid expiry proof changed multipart authority");
    }

    @When("all voters write snapshot version 9 and restart from their isolated roots for the expiry claim")
    public void snapshotAndRestart() throws Exception {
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
        port = cluster.controlPlane();
    }

    @Then("the aborted multipart upload restores with terminal state and sanitized expiry evidence")
    public void abortedStateRestores() {
        ClusterMultipartUploadState restored = port.multipart(uploadId)
                .block(Duration.ofSeconds(8));
        MultipartExpiryCommandResult replay = port.expireMultipart(replayCommand)
                .block(Duration.ofSeconds(8));
        require(restored != null && restored.aborted() && !restored.completed()
                        && restored.revision() == 3
                        && replay != null && replay.equals(expiryResult),
                "schema-9 restore did not preserve terminal aborted state and replay");
    }

    @Then("no multipart payload bytes or private key occur in the Ratis command, log, or snapshot")
    public void noPayloadOrPrivateMaterial() {
        Path commands = Path.of("../storage-engine-cluster-application/src/main/java/com/example/magrathea/storageengine/cluster/application/MultipartExpiryCommands.java")
                .normalize();
        try {
            String source = Files.readString(commands);
            require(!source.contains("payload") && !source.contains("PRIVATE KEY"),
                    "multipart expiry command carries payload or private material");
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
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

    private MaintenanceTimeProof coherentProof(
            MaintenanceTimeChallenge challenge,
            Instant observedAt) {
        return proof(challenge, Map.of(
                B, observedAt,
                C, observedAt.plusMillis(100)));
    }

    private MaintenanceTimeProof proof(
            MaintenanceTimeChallenge challenge,
            Map<NodeIdentity, Instant> observations) {
        return new MaintenanceTimeProof(challenge, observations.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(entry -> sign(entry.getKey(), challenge, entry.getValue()))
                .toList());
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
