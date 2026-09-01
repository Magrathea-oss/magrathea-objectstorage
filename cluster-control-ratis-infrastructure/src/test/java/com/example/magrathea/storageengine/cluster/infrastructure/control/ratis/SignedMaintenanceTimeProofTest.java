package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.X509MaintenanceTimeAttestationSigner;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Narrow cryptographic and deterministic-selection checks supplementing REQ-HEALTH-005 Gherkin. */
class SignedMaintenanceTimeProofTest {
    private static final NodeIdentity A = NodeIdentity.parse(
            "11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity B = NodeIdentity.parse(
            "22222222-2222-4222-8222-222222222222");
    private static final NodeIdentity C = NodeIdentity.parse(
            "33333333-3333-4333-8333-333333333333");
    private static final Instant DUE = Instant.parse("2026-09-01T12:00:00Z");

    @TempDir
    Path temporary;

    @Test
    void coherentMajorityExcludesOneValidFastSigner() throws Exception {
        Fixture fixture = fixture();
        MaintenanceTimeChallenge challenge = challenge("signed-time-acquire-1");
        MaintenanceTimeProof proof = new MaintenanceTimeProof(challenge, List.of(
                fixture.sign(A, challenge, DUE.plus(Duration.ofMinutes(10))),
                fixture.sign(B, challenge, DUE.plusMillis(100)),
                fixture.sign(C, challenge, DUE.plusMillis(200))));

        var evidence = fixture.verifier().verify(proof);

        assertThat(evidence.authoritativeAt()).isEqualTo(DUE.plusMillis(100));
        assertThat(evidence.signers()).containsExactly(B, C);
        assertThat(evidence.presentedAttestations()).isEqualTo(3);
        assertThat(evidence.selectedSkewMillis()).isEqualTo(100);
    }

    @Test
    void absentDistinctMajorityAndAlteredChallengeFailClosed() throws Exception {
        Fixture fixture = fixture();
        MaintenanceTimeChallenge original = challenge("signed-time-acquire-2");
        var signedByB = fixture.sign(B, original, DUE.plusMillis(100));

        assertThatThrownBy(() -> fixture.verifier().verify(
                new MaintenanceTimeProof(original, List.of(signedByB))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("quorum");

        assertThatThrownBy(() -> fixture.verifier().verify(
                new MaintenanceTimeProof(original, List.of(signedByB, signedByB))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("distinct");

        MaintenanceTimeChallenge altered = new MaintenanceTimeChallenge(
                original.action(), original.commandId(), original.taskId(),
                original.cycleDue(), original.owner(), "altered-session",
                original.leaderTerm(), original.fencingToken(), original.deadline());
        assertThatThrownBy(() -> fixture.verifier().verify(
                new MaintenanceTimeProof(altered, List.of(
                        signedByB,
                        fixture.sign(C, original, DUE.plusMillis(200))))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("signature");
    }

    private Fixture fixture() throws Exception {
        TestCertificateAuthority authority = new TestCertificateAuthority(temporary.resolve("pki"));
        TestCertificateAuthority.Material a = authority.create("A", A);
        TestCertificateAuthority.Material b = authority.create("B", B);
        TestCertificateAuthority.Material c = authority.create("C", C);
        MembershipSnapshot membership = new MembershipSnapshot(List.of(
                new ClusterMember("A", A, "127.0.0.1", 19801),
                new ClusterMember("B", B, "127.0.0.1", 19802),
                new ClusterMember("C", C, "127.0.0.1", 19803)),
                "topology-1", "policy-1");
        return new Fixture(membership, a, b, c);
    }

    private static MaintenanceTimeChallenge challenge(String commandId) {
        return new MaintenanceTimeChallenge(
                MaintenanceTimeChallenge.Action.ACQUIRE,
                commandId,
                "cluster-whole-replica-discovery",
                DUE,
                A,
                "a-signed-time-session",
                7,
                0,
                DUE.plusSeconds(5));
    }

    private record Fixture(
            MembershipSnapshot membership,
            TestCertificateAuthority.Material a,
            TestCertificateAuthority.Material b,
            TestCertificateAuthority.Material c) {
        X509MaintenanceTimeProofVerifier verifier() {
            return new X509MaintenanceTimeProofVerifier(
                    a.ca(), membership, Duration.ofSeconds(1));
        }

        com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation sign(
                NodeIdentity signer,
                MaintenanceTimeChallenge challenge,
                Instant observedAt) {
            TestCertificateAuthority.Material material = signer.equals(A)
                    ? a : signer.equals(B) ? b : c;
            return new X509MaintenanceTimeAttestationSigner(
                    signer,
                    material.certificate(),
                    material.key(),
                    Clock.fixed(observedAt, ZoneOffset.UTC))
                    .attest(challenge);
        }
    }
}
