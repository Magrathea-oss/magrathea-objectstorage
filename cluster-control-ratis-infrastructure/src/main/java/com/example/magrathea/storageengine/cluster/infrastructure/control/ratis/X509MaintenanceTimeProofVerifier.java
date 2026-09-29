package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeEvidence;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProof;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeProofV2;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryChallengeV2;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryProtocolV2;
import com.google.protobuf.ByteString;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/** Deterministic X.509 verifier and coherent-majority selector for fixed-voter time proofs. */
public final class X509MaintenanceTimeProofVerifier {
    private static final String NODE_URI_PREFIX = "urn:magrathea:node:";
    private static final int MAXIMUM_TRUST_CERTIFICATE_BYTES = 65_536;

    private final X509Certificate trustAnchor;
    private final Set<NodeIdentity> voters;
    private final int quorum;
    private final Duration maximumSelectedSkew;

    public X509MaintenanceTimeProofVerifier(
            Path trustCertificate,
            MembershipSnapshot membership,
            Duration maximumSelectedSkew) {
        Objects.requireNonNull(membership, "membership");
        this.voters = membership.voterIdentities();
        this.quorum = voters.size() / 2 + 1;
        this.maximumSelectedSkew = Objects.requireNonNull(
                maximumSelectedSkew, "maximumSelectedSkew");
        if (maximumSelectedSkew.isNegative() || maximumSelectedSkew.isZero()
                || maximumSelectedSkew.compareTo(Duration.ofSeconds(5)) > 0) {
            throw new IllegalArgumentException(
                    "maintenance time selected skew must be positive and at most five seconds");
        }
        try {
            Objects.requireNonNull(trustCertificate, "trustCertificate");
            if (!Files.isRegularFile(trustCertificate)
                    || !Files.isReadable(trustCertificate)
                    || Files.size(trustCertificate) == 0
                    || Files.size(trustCertificate)
                            > MAXIMUM_TRUST_CERTIFICATE_BYTES) {
                throw new IllegalArgumentException(
                        "maintenance time trust anchor must be a bounded readable file");
            }
            try (InputStream input = Files.newInputStream(trustCertificate)) {
                this.trustAnchor = (X509Certificate) CertificateFactory
                        .getInstance("X.509").generateCertificate(input);
            }
            if (trustAnchor.getBasicConstraints() < 0) {
                throw new IllegalArgumentException(
                        "maintenance time trust anchor is not a CA certificate");
            }
            boolean[] keyUsage = trustAnchor.getKeyUsage();
            if (keyUsage != null
                    && (keyUsage.length <= 5 || !keyUsage[5])) {
                throw new IllegalArgumentException(
                        "maintenance time trust anchor cannot sign certificates");
            }
            trustAnchor.verify(trustAnchor.getPublicKey());
        } catch (Exception failure) {
            throw new IllegalArgumentException(
                    "cannot load maintenance time trust anchor", failure);
        }
    }

    public MaintenanceTimeEvidence verify(MaintenanceTimeProof proof) {
        Objects.requireNonNull(proof, "proof");
        List<VerifiedAttestation> verified = verifiedAttestations(proof.attestations(),
                attestation -> challengePayload(proof.challenge(), attestation));
        return select(verified, proof.attestations().size());
    }

    /** ADR 0107 version-2 verification over the deterministic protobuf payload. */
    public MaintenanceTimeEvidence verifyV2(MaintenanceTimeProofV2 proof) {
        Objects.requireNonNull(proof, "proof");
        List<VerifiedAttestation> verified = verifiedAttestations(proof.attestations(),
                attestation -> challengeV2Payload(
                        proof.challenge(), attestation));
        return select(verified, proof.attestations().size());
    }

    private List<VerifiedAttestation> verifiedAttestations(
            List<MaintenanceTimeAttestation> attestations,
            java.util.function.Function<MaintenanceTimeAttestation, byte[]> payload)
            throws IllegalArgumentException {
        if (attestations.size() < quorum) {
            throw rejected("signed maintenance time quorum is absent");
        }
        Set<NodeIdentity> distinct = new HashSet<>();
        List<VerifiedAttestation> verified = new ArrayList<>();
        for (MaintenanceTimeAttestation attestation : attestations) {
            if (!distinct.add(attestation.signer())) {
                throw rejected(
                        "signed maintenance time requires distinct voter attestations");
            }
            if (!voters.contains(attestation.signer())) {
                throw rejected("maintenance time signer is not a fixed voter");
            }
            try {
                verified.add(verifyAttestation(attestation, payload.apply(attestation)));
            } catch (Exception failure) {
                throw rejected(
                        "maintenance time certificate, identity, or signature is invalid",
                        failure);
            }
        }
        return verified;
    }

    private MaintenanceTimeEvidence select(
            List<VerifiedAttestation> verified, int totalAttestations) {
        List<Candidate> candidates = new ArrayList<>();
        combinations(verified, quorum, 0, new ArrayList<>(), candidates);
        Candidate selected = candidates.stream()
                .filter(candidate -> candidate.spread()
                        .compareTo(maximumSelectedSkew) <= 0)
                .min(Comparator.comparing(Candidate::spread)
                        .thenComparing(Candidate::authoritativeAt)
                        .thenComparing(Candidate::signerKey))
                .orElseThrow(() -> rejected(
                        "no signed maintenance time quorum is within finite skew"));
        return new MaintenanceTimeEvidence(
                MaintenanceTimeEvidence.Mode.SIGNED_FIXED_VOTER_QUORUM,
                selected.authoritativeAt(),
                selected.attestations().stream()
                        .map(VerifiedAttestation::signer).sorted().toList(),
                totalAttestations,
                selected.spread().toMillis());
    }

    private static byte[] challengePayload(
            MaintenanceTimeChallenge challenge,
            MaintenanceTimeAttestation attestation) {
        return challenge.canonicalPayload(attestation.signer(), attestation.observedAt());
    }

    /** ADR 0107: deterministic protobuf serialization of the bound V2 challenge. */
    private static byte[] challengeV2Payload(
            MaintenanceTimeChallengeV2 challenge,
            MaintenanceTimeAttestation attestation) {
        return MultipartExpiryProtocolV2.challengePayload(
                MultipartExpiryChallengeV2.newBuilder()
                        .setVersion(MultipartExpiryProtocolV2.CHALLENGE_VERSION)
                        .setCommandId(challenge.commandId())
                        .setTaskId(challenge.taskId())
                        .setUploadId(challenge.uploadId())
                        .setOwnerNodeId(challenge.owner().toString())
                        .setProcessSession(challenge.processSession())
                        .setLeaderTerm(challenge.leaderTerm())
                        .setFencingToken(challenge.fencingToken())
                        .setCycleDueEpochSecond(challenge.cycleDue().getEpochSecond())
                        .setCycleDueNano(challenge.cycleDue().getNano())
                        .setDeadlineEpochSecond(challenge.deadline().getEpochSecond())
                        .setDeadlineNano(challenge.deadline().getNano())
                        .setExpectedRevision(challenge.expectedRevision())
                        .setPolicyVersion(challenge.policyVersion())
                        .setPolicyDigest(ByteString.copyFrom(challenge.policyDigest()))
                        .setSignerNodeId(attestation.signer().toString())
                        .setObservedAtEpochSecond(attestation.observedAt().getEpochSecond())
                        .setObservedAtNano(attestation.observedAt().getNano())
                        .build());
    }

    /** Supplementary test probe; production decisions use {@link #verify(MaintenanceTimeProof)}. */
    public boolean verifySingle(
            MaintenanceTimeChallenge challenge,
            MaintenanceTimeAttestation attestation) {
        try {
            verifyAttestation(attestation, challenge.canonicalPayload(
                    attestation.signer(), attestation.observedAt()));
            return voters.contains(attestation.signer());
        } catch (Exception invalid) {
            return false;
        }
    }

    private VerifiedAttestation verifyAttestation(
            MaintenanceTimeAttestation attestation,
            byte[] canonicalPayload) throws Exception {
        X509Certificate certificate = certificate(attestation.certificateDer());
        Date observedAt = Date.from(attestation.observedAt());
        certificate.checkValidity(observedAt);
        if (certificate.getBasicConstraints() >= 0
                || !certificate.getIssuerX500Principal().equals(
                        trustAnchor.getSubjectX500Principal())) {
            throw new IllegalArgumentException(
                    "maintenance time signer certificate is not a trusted leaf");
        }
        boolean[] keyUsage = certificate.getKeyUsage();
        if (keyUsage != null && (keyUsage.length == 0 || !keyUsage[0])) {
            throw new IllegalArgumentException(
                    "maintenance time signer certificate lacks digitalSignature usage");
        }
        certificate.verify(trustAnchor.getPublicKey());
        NodeIdentity certificateIdentity = certificateIdentity(certificate);
        if (!attestation.signer().equals(certificateIdentity)
                || !voters.contains(certificateIdentity)) {
            throw new IllegalArgumentException(
                    "maintenance time signer URI identity is not the fixed voter");
        }
        Signature verifier = Signature.getInstance(signatureAlgorithm(
                certificate.getPublicKey().getAlgorithm()));
        verifier.initVerify(certificate.getPublicKey());
        verifier.update(canonicalPayload);
        if (!verifier.verify(attestation.signature())) {
            throw new IllegalArgumentException(
                    "maintenance time challenge signature differs");
        }
        return new VerifiedAttestation(
                attestation.signer(), attestation.observedAt());
    }

    private static X509Certificate certificate(byte[] encoded) throws Exception {
        ByteArrayInputStream input = new ByteArrayInputStream(encoded);
        X509Certificate certificate = (X509Certificate) CertificateFactory
                .getInstance("X.509").generateCertificate(input);
        if (input.available() != 0) {
            throw new IllegalArgumentException(
                    "trailing maintenance time certificate data");
        }
        return certificate;
    }

    private static NodeIdentity certificateIdentity(
            X509Certificate certificate) throws Exception {
        NodeIdentity found = null;
        var names = certificate.getSubjectAlternativeNames();
        if (names != null) {
            for (List<?> name : names) {
                if (name.size() > 1 && Integer.valueOf(6).equals(name.get(0))
                        && name.get(1) instanceof String uri
                        && uri.startsWith(NODE_URI_PREFIX)) {
                    if (found != null) {
                        throw new IllegalArgumentException(
                                "maintenance time certificate has multiple node URI SANs");
                    }
                    found = NodeIdentity.parse(
                            uri.substring(NODE_URI_PREFIX.length()));
                }
            }
        }
        if (found == null) {
            throw new IllegalArgumentException(
                    "maintenance time certificate lacks node URI SAN");
        }
        return found;
    }

    private static String signatureAlgorithm(String publicKeyAlgorithm) {
        return switch (publicKeyAlgorithm.toUpperCase(Locale.ROOT)) {
            case "RSA" -> "SHA256withRSA";
            case "EC", "ECDSA" -> "SHA256withECDSA";
            case "ED25519", "EDDSA" -> "Ed25519";
            default -> throw new IllegalArgumentException(
                    "unsupported maintenance time signature key algorithm "
                            + publicKeyAlgorithm);
        };
    }

    private static void combinations(
            List<VerifiedAttestation> values,
            int remaining,
            int index,
            List<VerifiedAttestation> selected,
            List<Candidate> output) {
        if (remaining == 0) {
            output.add(Candidate.from(selected));
            return;
        }
        for (int current = index;
                current <= values.size() - remaining; current++) {
            selected.add(values.get(current));
            combinations(values, remaining - 1, current + 1,
                    selected, output);
            selected.removeLast();
        }
    }

    private static IllegalArgumentException rejected(String message) {
        return new IllegalArgumentException(message);
    }

    private static IllegalArgumentException rejected(
            String message, Exception cause) {
        return new IllegalArgumentException(message, cause);
    }

    private record VerifiedAttestation(
            NodeIdentity signer, Instant observedAt) { }

    private record Candidate(
            List<VerifiedAttestation> attestations,
            Instant authoritativeAt,
            Duration spread,
            String signerKey) {
        static Candidate from(List<VerifiedAttestation> selected) {
            List<VerifiedAttestation> values = List.copyOf(selected);
            Instant earliest = values.stream()
                    .map(VerifiedAttestation::observedAt).min(Instant::compareTo)
                    .orElseThrow();
            Instant latest = values.stream()
                    .map(VerifiedAttestation::observedAt).max(Instant::compareTo)
                    .orElseThrow();
            String signers = values.stream()
                    .map(value -> value.signer().toString()).sorted()
                    .reduce((left, right) -> left + "," + right).orElse("");
            return new Candidate(values, earliest,
                    Duration.between(earliest, latest), signers);
        }
    }
}
