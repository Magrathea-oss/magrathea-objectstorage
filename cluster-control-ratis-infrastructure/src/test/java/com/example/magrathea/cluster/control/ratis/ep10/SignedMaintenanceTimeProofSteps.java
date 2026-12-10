package com.example.magrathea.cluster.control.ratis.ep10;

import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import com.example.magrathea.storageengine.cluster.application.ClusterControlPlanePort;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.MaintenanceCycleCommandResult;
import com.example.magrathea.storageengine.cluster.application.MaintenanceCycleCommands;
import com.example.magrathea.storageengine.cluster.application.MaintenanceCycleLease;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeEvidence;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.RepairJobQuery;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.FixedThreeNodeRatisCluster;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.RatisTlsConfig;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.X509MaintenanceTimeProofVerifier;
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
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** Executable signed-time mechanism glue for the focused REQ-HEALTH-005 slice. */
public final class SignedMaintenanceTimeProofSteps {
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final NodeIdentity D = NodeIdentity.parse(
            "44444444-4444-4444-8444-444444444444");
    private static final Path ROOT = Path.of("target/ep10/signed-maintenance-time");
    private static final Instant CERTIFICATE_NOT_BEFORE =
            Instant.parse("2000-01-01T00:00:00Z");
    private static final Instant CERTIFICATE_NOT_AFTER =
            Instant.parse("2100-01-01T00:00:00Z");

    private final MembershipSnapshot membership = new MembershipSnapshot(List.of(
            new ClusterMember("A", A, "127.0.0.1", 20801),
            new ClusterMember("B", B, "127.0.0.1", 20802),
            new ClusterMember("C", C, "127.0.0.1", 20803)),
            "topology-signed-time-1", "policy-signed-time-1");

    private Map<NodeIdentity, TestCertificateAuthority.Material> materials;
    private FixedThreeNodeRatisCluster cluster;
    private ClusterControlPlanePort port;
    private X509MaintenanceTimeProofVerifier verifier;
    private MaintenanceTimeChallenge acquireChallenge;
    private MaintenanceTimeProof acquireProof;
    private MaintenanceTimeEvidence verifiedEvidence;
    private MaintenanceCycleCommands.Acquire acquireCommand;
    private MaintenanceCycleCommandResult acquireResult;
    private MaintenanceCycleCommands.Acquire unexpiredAcquire;
    private MaintenanceCycleCommandResult unexpiredResult;
    private MaintenanceCycleCommands.Acquire expiredAcquire;
    private MaintenanceCycleCommandResult expiredResult;
    private MaintenanceCycleCommands.RecoverExpired recoveryCommand;
    private MaintenanceCycleCommandResult recoveryResult;
    private MaintenanceCycleCommands.RecoverExpired invalidReplayCommand;
    private MaintenanceCycleCommandResult invalidReplayResult;
    private long committedTerm;

    @Before("@signed-quorum-time and @spec")
    public void reset() throws Exception {
        close();
        deleteRecursively(ROOT);
    }

    @After("@signed-quorum-time and @spec")
    public void close() {
        if (cluster != null) cluster.close();
        cluster = null;
        port = null;
    }

    @Given("fixed voters A, B, and C trust one control-plane CA and each mounted leaf certificate has exactly one URI SAN for its stable voter UUID")
    public void fixedVotersTrustOneControlCa() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(ROOT.resolve("pki"));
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

    @Given("an acquire challenge binds command {string}, task {string}, due identity {string}, owner A, process session {string}, the actual committed Ratis term, and deadline {string}")
    public void acquireChallenge(
            String commandId,
            String taskId,
            String dueText,
            String processSession,
            String deadlineText) {
        acquireChallenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.ACQUIRE,
                commandId,
                taskId,
                Instant.parse(dueText),
                A,
                processSession,
                committedTerm,
                0,
                Instant.parse(deadlineText));
    }

    @When("A attests {string}, B attests {string}, and C attests {string} with their distinct control-plane private keys")
    public void threeVotersAttest(
            String aInstant,
            String bInstant,
            String cInstant) {
        acquireProof = proof(acquireChallenge, Map.of(
                A, Instant.parse(aInstant),
                B, Instant.parse(bInstant),
                C, Instant.parse(cInstant)));
    }

    @Then("every signature binds the exact canonical challenge, signer UUID, and observed instant")
    public void signaturesBindCanonicalFacts() {
        for (MaintenanceTimeAttestation attestation : acquireProof.attestations()) {
            require(verifier.verifySingle(acquireChallenge, attestation),
                    "signed time attestation did not bind canonical facts for "
                            + attestation.signer());
        }
    }

    @Then("the deterministic state machine validates CA trust, certificate validity at each signed observation, URI identity, fixed membership, distinct signers, signatures, command binding, majority size, and at most one-second selected skew without reading a clock")
    public void deterministicStateMachineValidatesProof() {
        verifiedEvidence = verifier.verify(acquireProof);
        acquireCommand = new MaintenanceCycleCommands.Acquire(
                acquireChallenge.commandId(),
                acquireChallenge.taskId(),
                acquireChallenge.cycleDue(),
                acquireChallenge.owner(),
                acquireChallenge.processSession(),
                acquireChallenge.leaderTerm(),
                verifiedEvidence.authoritativeAt(),
                acquireChallenge.deadline(),
                acquireProof);
        acquireResult = port.acquireMaintenanceCycle(acquireCommand)
                .block(Duration.ofSeconds(8));
        require(acquireResult != null && acquireResult.accepted(),
                "signed acquire was not committed");
    }

    @Then("it selects coherent signers B and C, records conservative authoritative time {string}, and excludes A's valid but incoherent sample")
    public void coherentPairIsSelected(String expectedInstant) {
        require(verifiedEvidence.authoritativeAt().equals(Instant.parse(expectedInstant))
                        && verifiedEvidence.signers().equals(List.of(B, C))
                        && verifiedEvidence.presentedAttestations() == 3
                        && verifiedEvidence.selectedSkewMillis() == 100,
                "coherent signed-time majority differs: " + verifiedEvidence);
    }

    @Then("token {long} has persisted signed-quorum evidence without retaining a private key or exposing a certificate or signature through Admin status")
    public void leasePersistsOnlySanitizedEvidence(long token) {
        MaintenanceCycleLease lease = acquireResult.lease();
        require(lease.fencingToken() == token
                        && lease.timeEvidence().equals(verifiedEvidence)
                        && lease.timeEvidence().mode()
                                == MaintenanceTimeEvidence.Mode
                                        .SIGNED_FIXED_VOTER_QUORUM,
                "lease did not retain signed quorum summary");
        String summary = lease.timeEvidence().toString().toLowerCase();
        require(!summary.contains("certificate")
                        && !summary.contains("signature")
                        && !summary.contains("private"),
                "lease summary exposed cryptographic material");
    }

    @When("an ordinary later-due acquire presents a fresh coherent quorum at {string}")
    public void ordinaryAcquireBeforeDeadline(String observedText) {
        Instant observed = Instant.parse(observedText);
        Instant due = acquireChallenge.cycleDue().plusSeconds(1);
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.ACQUIRE,
                "signed-time-unexpired-acquire",
                acquireChallenge.taskId(),
                due,
                A,
                acquireChallenge.processSession(),
                committedTerm,
                0,
                acquireChallenge.deadline().plusSeconds(3));
        MaintenanceTimeProof proof = coherentProof(challenge, observed);
        unexpiredAcquire = new MaintenanceCycleCommands.Acquire(
                challenge.commandId(), challenge.taskId(), challenge.cycleDue(),
                challenge.owner(), challenge.processSession(),
                challenge.leaderTerm(), observed, challenge.deadline(), proof);
        unexpiredResult = port.acquireMaintenanceCycle(unexpiredAcquire)
                .block(Duration.ofSeconds(8));
    }

    @Then("consensus preserves unexpired token 1 and returns {string} without recovery authority")
    public void unexpiredAuthorityIsPreserved(String code) {
        require(unexpiredResult != null && !unexpiredResult.accepted()
                        && unexpiredResult.code().name().equals(code)
                        && unexpiredResult.lease().fencingToken() == 1,
                "unexpired signed authority was not preserved");
    }

    @When("a fresh coherent quorum reaches {string}")
    public void freshQuorumReachesDeadline(String observedText) {
        Instant observed = Instant.parse(observedText);
        Instant due = acquireChallenge.cycleDue().plusSeconds(2);
        MaintenanceTimeChallenge challenge = new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.ACQUIRE,
                "signed-time-expired-acquire",
                acquireChallenge.taskId(),
                due,
                A,
                acquireChallenge.processSession(),
                committedTerm,
                0,
                acquireChallenge.deadline().plusSeconds(4));
        MaintenanceTimeProof proof = coherentProof(challenge, observed);
        expiredAcquire = new MaintenanceCycleCommands.Acquire(
                challenge.commandId(), challenge.taskId(), challenge.cycleDue(),
                challenge.owner(), challenge.processSession(),
                challenge.leaderTerm(), observed, challenge.deadline(), proof);
        expiredResult = port.acquireMaintenanceCycle(expiredAcquire)
                .block(Duration.ofSeconds(8));
    }

    @Then("ordinary acquisition returns {string} without minting a token")
    public void ordinaryAcquisitionRequiresRecovery(String code) {
        require(expiredResult != null && !expiredResult.accepted()
                        && expiredResult.code().name().equals(code)
                        && expiredResult.lease().fencingToken() == 1,
                "expired ordinary acquire minted authority");
    }

    @Then("explicit recovery by a different owner or process session is rejected as {string} even with valid expiry proof")
    public void differentOwnerOrSessionFailsClosed(String code) {
        Instant at = acquireChallenge.deadline().plusMillis(100);
        for (Map.Entry<NodeIdentity, String> mismatch : List.of(
                Map.entry(B, acquireChallenge.processSession()),
                Map.entry(A, "replacement-process-session"))) {
            MaintenanceTimeChallenge challenge = recoveryChallenge(
                    "signed-time-mismatched-recovery-" + mismatch.getKey()
                            + "-" + mismatch.getValue(),
                    mismatch.getKey(), mismatch.getValue(), at);
            MaintenanceCycleCommands.RecoverExpired command = recovery(
                    challenge, coherentProof(challenge, at));
            MaintenanceCycleCommandResult result = port
                    .recoverExpiredMaintenanceCycle(command)
                    .block(Duration.ofSeconds(8));
            require(result != null && !result.accepted()
                            && result.code().name().equals(code)
                            && result.lease().fencingToken() == 1,
                    "mismatched recovery did not fail closed");
        }
    }

    @When("exact owner A and process session {string} recover token 1 for a later due identity with a newly signed coherent majority and finite deadline")
    public void exactOwnerAndSessionRecover(String processSession) {
        Instant at = acquireChallenge.deadline().plusMillis(200);
        MaintenanceTimeChallenge challenge = recoveryChallenge(
                "signed-time-exact-recovery", A, processSession, at);
        recoveryCommand = recovery(challenge, coherentProof(challenge, at));
        recoveryResult = port.recoverExpiredMaintenanceCycle(recoveryCommand)
                .block(Duration.ofSeconds(8));
    }

    @Then("consensus commits token {long} with acquisition outcome {string} and no renewal")
    public void recoveryCommitsMonotonicToken(long token, String outcome) {
        require(recoveryResult != null && recoveryResult.accepted()
                        && recoveryResult.lease().fencingToken() == token
                        && recoveryResult.lease().acquisitionOutcome().name()
                                .equals(outcome)
                        && recoveryResult.lease().timeEvidence().signers()
                                .equals(List.of(B, C)),
                "exact signed recovery did not commit token " + token);
        Path commands = Path.of("../storage-engine-cluster-application/src/main/java/com/example/magrathea/storageengine/cluster/application/MaintenanceCycleCommands.java")
                .normalize();
        try {
            require(!Files.readString(commands).contains("Renew"),
                    "maintenance lease renewal was introduced");
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
    }

    @Then("an unknown signer, duplicate signer, wrong CA, certificate outside its validity interval, wrong URI SAN, altered challenge field, altered instant, invalid signature, absent majority, or majority above the finite skew fails closed without lease, token, replay, or repair authority")
    public void invalidProofsFailClosed() throws Exception {
        Instant at = acquireChallenge.deadline().plusSeconds(1);

        MaintenanceTimeChallenge absent = invalidChallenge("absent-majority", at);
        rejectThroughConsensus(new MaintenanceTimeProof(
                absent, List.of(sign(B, absent, at))), "quorum");

        MaintenanceTimeChallenge duplicate = invalidChallenge("duplicate", at);
        MaintenanceTimeAttestation duplicateB = sign(B, duplicate, at);
        rejectThroughConsensus(new MaintenanceTimeProof(
                duplicate, List.of(duplicateB, duplicateB)), "distinct");

        MaintenanceTimeChallenge unknown = invalidChallenge("unknown", at);
        MaintenanceTimeAttestation knownB = sign(B, unknown, at);
        MaintenanceTimeAttestation unknownSigner = new MaintenanceTimeAttestation(
                D, knownB.observedAt(), knownB.certificateDerBase64(),
                knownB.signatureBase64());
        rejectThroughConsensus(new MaintenanceTimeProof(unknown, List.of(
                unknownSigner, sign(C, unknown, at.plusMillis(100)))),
                "fixed voter");

        MaintenanceTimeChallenge wrongCa = invalidChallenge("wrong-ca", at);
        TestCertificateAuthority.Material untrustedB =
                new TestCertificateAuthority(ROOT.resolve("untrusted-pki"))
                        .create("B", B, CERTIFICATE_NOT_BEFORE,
                                CERTIFICATE_NOT_AFTER);
        rejectThroughConsensus(new MaintenanceTimeProof(wrongCa, List.of(
                sign(B, untrustedB, wrongCa, at),
                sign(C, wrongCa, at.plusMillis(100)))), "certificate");

        Instant outsideValidity = Instant.parse("2200-01-01T00:00:00Z");
        MaintenanceTimeChallenge expiredCertificate = invalidChallenge(
                "certificate-validity", outsideValidity);
        rejectThroughConsensus(new MaintenanceTimeProof(
                expiredCertificate, List.of(
                        sign(B, expiredCertificate, outsideValidity),
                        sign(C, expiredCertificate,
                                outsideValidity.plusMillis(100)))),
                "certificate");

        MaintenanceTimeChallenge wrongUri = invalidChallenge("wrong-uri", at);
        MaintenanceTimeAttestation signedAsA = sign(A, wrongUri, at);
        MaintenanceTimeAttestation claimsBWithAUri =
                new MaintenanceTimeAttestation(
                        B, signedAsA.observedAt(),
                        signedAsA.certificateDerBase64(),
                        signedAsA.signatureBase64());
        rejectThroughConsensus(new MaintenanceTimeProof(wrongUri, List.of(
                claimsBWithAUri,
                sign(C, wrongUri, at.plusMillis(100)))), "identity");

        MaintenanceTimeChallenge original = invalidChallenge(
                "altered-challenge", at);
        MaintenanceTimeChallenge altered = new MaintenanceTimeChallenge(
                original.action(), original.commandId(), original.taskId(),
                original.cycleDue(), original.owner(), "altered-session",
                original.leaderTerm(), original.fencingToken(),
                original.deadline());
        rejectThroughConsensus(new MaintenanceTimeProof(altered, List.of(
                sign(B, original, at),
                sign(C, original, at.plusMillis(100)))), "signature");

        MaintenanceTimeChallenge alteredInstant = invalidChallenge(
                "altered-instant", at);
        MaintenanceTimeAttestation exactB = sign(B, alteredInstant, at);
        MaintenanceTimeAttestation changedInstant =
                new MaintenanceTimeAttestation(
                        B, at.plusMillis(1), exactB.certificateDerBase64(),
                        exactB.signatureBase64());
        rejectThroughConsensus(new MaintenanceTimeProof(
                alteredInstant, List.of(changedInstant,
                        sign(C, alteredInstant, at.plusMillis(100)))),
                "signature");

        MaintenanceTimeChallenge invalidSignature = invalidChallenge(
                "invalid-signature", at);
        MaintenanceTimeAttestation exactSignature = sign(
                B, invalidSignature, at);
        byte[] changedSignature = exactSignature.signature();
        changedSignature[0] ^= 0x01;
        MaintenanceTimeAttestation corrupted = new MaintenanceTimeAttestation(
                B, exactSignature.observedAt(),
                exactSignature.certificateDerBase64(),
                Base64.getEncoder().encodeToString(changedSignature));
        rejectThroughConsensus(new MaintenanceTimeProof(
                invalidSignature, List.of(corrupted,
                        sign(C, invalidSignature, at.plusMillis(100)))),
                "signature");

        MaintenanceTimeChallenge skew = invalidChallenge("skew", at);
        rejectThroughConsensus(proof(skew, Map.of(
                A, at.plusSeconds(30), B, at, C, at.plusSeconds(60))),
                "skew");

        MaintenanceCycleLease current = port.maintenanceCycleLease(
                acquireChallenge.taskId()).block(Duration.ofSeconds(8));
        require(current != null && current.fencingToken() == 2
                        && port.repairJobs(RepairJobQuery.all()).collectList()
                                .block(Duration.ofSeconds(8)).isEmpty(),
                "invalid proof changed lease or repair authority");
    }

    @When("every voter snapshots and restarts from the signed-time control state")
    public void snapshotAndRestart() throws Exception {
        for (NodeIdentity identity : List.of(A, B, C)) cluster.snapshot(identity);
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

    @Then("the signed-quorum lease summary and exact command replays are restored without revalidating against a process wall clock")
    public void signedSummaryAndReplaysRestore() {
        MaintenanceCycleLease restored = port.maintenanceCycleLease(
                acquireChallenge.taskId()).block(Duration.ofSeconds(8));
        MaintenanceCycleCommandResult acquireReplay = port
                .acquireMaintenanceCycle(acquireCommand).block(Duration.ofSeconds(8));
        MaintenanceCycleCommandResult recoveryReplay = port
                .recoverExpiredMaintenanceCycle(recoveryCommand)
                .block(Duration.ofSeconds(8));
        MaintenanceCycleCommandResult rejectedReplay = port
                .recoverExpiredMaintenanceCycle(invalidReplayCommand)
                .block(Duration.ofSeconds(8));
        require(restored != null && restored.fencingToken() == 2
                        && restored.timeEvidence().mode()
                                == MaintenanceTimeEvidence.Mode
                                        .SIGNED_FIXED_VOTER_QUORUM
                        && acquireReplay != null && acquireReplay.equals(acquireResult)
                        && recoveryReplay != null
                        && recoveryReplay.equals(recoveryResult)
                        && rejectedReplay != null
                        && rejectedReplay.equals(invalidReplayResult)
                        && !rejectedReplay.accepted()
                        && rejectedReplay.code()
                                == MaintenanceCycleCommandResult.Code.UNTRUSTED_TIME
                        && port.repairJobs(RepairJobQuery.all()).collectList()
                                .block(Duration.ofSeconds(8)).isEmpty(),
                "signed time authority or exact replay was not restored");
    }

    private MaintenanceTimeChallenge invalidChallenge(
            String label, Instant observedAt) {
        return recoveryChallenge(
                "signed-time-invalid-" + label, A,
                acquireChallenge.processSession(), observedAt);
    }

    private MaintenanceTimeChallenge recoveryChallenge(
            String commandId,
            NodeIdentity owner,
            String session,
            Instant observedAt) {
        return new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.RECOVER_EXPIRED,
                commandId,
                acquireChallenge.taskId(),
                acquireChallenge.cycleDue().plusSeconds(2),
                owner,
                session,
                committedTerm,
                1,
                observedAt.plusSeconds(3));
    }

    private MaintenanceCycleCommands.RecoverExpired recovery(
            MaintenanceTimeChallenge challenge,
            MaintenanceTimeProof proof) {
        return new MaintenanceCycleCommands.RecoverExpired(
                challenge.commandId(), challenge.taskId(), challenge.cycleDue(),
                challenge.owner(), challenge.processSession(),
                challenge.leaderTerm(), challenge.fencingToken(),
                verifier.verify(proof).authoritativeAt(), challenge.deadline(), proof);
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
        return sign(identity, materials.get(identity), challenge, observedAt);
    }

    private MaintenanceTimeAttestation sign(
            NodeIdentity identity,
            TestCertificateAuthority.Material material,
            MaintenanceTimeChallenge challenge,
            Instant observedAt) {
        return new X509MaintenanceTimeAttestationSigner(
                identity,
                material.certificate(),
                material.key(),
                Clock.fixed(observedAt, ZoneOffset.UTC))
                .attest(challenge);
    }

    private void rejectThroughConsensus(
            MaintenanceTimeProof proof, String reason) {
        expectRejected(proof, reason);
        MaintenanceTimeChallenge challenge = proof.challenge();
        Instant occurredAt = proof.attestations().stream()
                .map(MaintenanceTimeAttestation::observedAt)
                .min(Instant::compareTo)
                .orElse(challenge.cycleDue());
        MaintenanceCycleCommands.RecoverExpired command =
                new MaintenanceCycleCommands.RecoverExpired(
                        challenge.commandId(), challenge.taskId(),
                        challenge.cycleDue(), challenge.owner(),
                        challenge.processSession(), challenge.leaderTerm(),
                        challenge.fencingToken(), occurredAt,
                        challenge.deadline(), proof);
        MaintenanceCycleCommandResult result = port
                .recoverExpiredMaintenanceCycle(command)
                .block(Duration.ofSeconds(8));
        MaintenanceCycleCommandResult replay = port
                .recoverExpiredMaintenanceCycle(command)
                .block(Duration.ofSeconds(8));
        require(result != null && !result.accepted()
                        && result.code()
                                == MaintenanceCycleCommandResult.Code.UNTRUSTED_TIME
                        && result.lease() != null
                        && result.lease().fencingToken() == 2
                        && result.equals(replay),
                "invalid proof gained consensus or replay authority: " + reason
                        + ", command=" + challenge.commandId()
                        + ", result=" + result + ", replay=" + replay);
        invalidReplayCommand = command;
        invalidReplayResult = result;
    }

    private void expectRejected(MaintenanceTimeProof proof, String reason) {
        try {
            verifier.verify(proof);
            throw new AssertionError("invalid proof was accepted");
        } catch (IllegalArgumentException expected) {
            require(expected.getMessage().toLowerCase().contains(reason),
                    "invalid proof failed for unexpected reason: "
                            + expected.getMessage());
        }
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
            if (cluster.leaderIdentity().filter(expected::equals).isPresent()) return;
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
            for (Path candidate : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(candidate);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
