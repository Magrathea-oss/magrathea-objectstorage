package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.cluster.protocol.v2.MultipartExpiryChallengeV2;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryProtocolV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeAttestation;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallenge;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeChallengeV2;
import com.example.magrathea.storageengine.cluster.application.MaintenanceTimeSource;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.google.protobuf.ByteString;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/** Signs command-bound time observations with one mounted control-plane node identity. */
public final class X509MaintenanceTimeAttestationSigner {
    private static final String NODE_URI_PREFIX = "urn:magrathea:node:";
    private static final int MAXIMUM_PEM_BYTES = 65_536;

    private final NodeIdentity identity;
    private final X509Certificate certificate;
    private final PrivateKey privateKey;
    private final String signatureAlgorithm;
    private final String certificateDerBase64;
    private final MaintenanceTimeSource timeSource;

    public X509MaintenanceTimeAttestationSigner(
            NodeIdentity identity,
            Path certificatePath,
            Path privateKeyPath,
            Clock clock) {
        this(identity, certificatePath, privateKeyPath,
                Objects.requireNonNull(clock, "clock")::instant);
    }

    public X509MaintenanceTimeAttestationSigner(
            NodeIdentity identity,
            Path certificatePath,
            Path privateKeyPath,
            MaintenanceTimeSource timeSource) {
        this.identity = Objects.requireNonNull(identity, "identity");
        this.timeSource = Objects.requireNonNull(timeSource, "timeSource");
        try {
            this.certificate = readCertificate(certificatePath);
            requireIdentity(certificate, identity);
            certificate.checkValidity();
            this.signatureAlgorithm = signatureAlgorithm(
                    certificate.getPublicKey().getAlgorithm());
            this.privateKey = readPrivateKey(
                    privateKeyPath, certificate.getPublicKey().getAlgorithm());
            this.certificateDerBase64 = Base64.getEncoder().encodeToString(
                    certificate.getEncoded());
            verifyKeyPair();
        } catch (Exception failure) {
            throw new IllegalArgumentException(
                    "cannot load maintenance time signing identity", failure);
        }
    }

    public MaintenanceTimeAttestation attest(
            MaintenanceTimeChallenge challenge) {
        return attest(challenge, timeSource.now());
    }

    public MaintenanceTimeAttestation attest(
            MaintenanceTimeChallenge challenge, Instant observedAt) {
        Objects.requireNonNull(challenge, "challenge");
        Objects.requireNonNull(observedAt, "observedAt");
        try {
            Signature signer = Signature.getInstance(signatureAlgorithm);
            signer.initSign(privateKey);
            signer.update(challenge.canonicalPayload(identity, observedAt));
            return new MaintenanceTimeAttestation(
                    identity,
                    observedAt,
                    certificateDerBase64,
                    Base64.getEncoder().encodeToString(signer.sign()));
        } catch (Exception failure) {
            throw new IllegalStateException(
                    "maintenance time attestation signing failed", failure);
        }
    }

    /**
     * ADR 0107 version-2 attestation over the deterministic protobuf
     * serialization of the bound challenge, including the signer identity and
     * the observation instant.
     */
    public MaintenanceTimeAttestation attest(MaintenanceTimeChallengeV2 challenge) {
        return attest(challenge, timeSource.now());
    }

    public MaintenanceTimeAttestation attest(
            MaintenanceTimeChallengeV2 challenge, Instant observedAt) {
        Objects.requireNonNull(challenge, "challenge");
        Objects.requireNonNull(observedAt, "observedAt");
        try {
            Signature signer = Signature.getInstance(signatureAlgorithm);
            signer.initSign(privateKey);
            signer.update(MultipartExpiryProtocolV2.challengePayload(
                    challengeV2Message(challenge, observedAt)));
            return new MaintenanceTimeAttestation(
                    identity,
                    observedAt,
                    certificateDerBase64,
                    Base64.getEncoder().encodeToString(signer.sign()));
        } catch (Exception failure) {
            throw new IllegalStateException(
                    "maintenance time v2 attestation signing failed", failure);
        }
    }

    private MultipartExpiryChallengeV2 challengeV2Message(
            MaintenanceTimeChallengeV2 challenge, Instant observedAt) {
        return MultipartExpiryChallengeV2.newBuilder()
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
                .setSignerNodeId(identity.toString())
                .setObservedAtEpochSecond(observedAt.getEpochSecond())
                .setObservedAtNano(observedAt.getNano())
                .build();
    }

    private void verifyKeyPair() throws Exception {
        byte[] probe = "magrathea-maintenance-time-key-pair-v1"
                .getBytes(StandardCharsets.UTF_8);
        Signature signer = Signature.getInstance(signatureAlgorithm);
        signer.initSign(privateKey);
        signer.update(probe);
        byte[] signature = signer.sign();
        Signature verifier = Signature.getInstance(signatureAlgorithm);
        verifier.initVerify(certificate.getPublicKey());
        verifier.update(probe);
        if (!verifier.verify(signature)) {
            throw new IllegalArgumentException(
                    "maintenance time private key does not match certificate");
        }
    }

    private static X509Certificate readCertificate(Path path) throws Exception {
        requireBoundedFile(path, "certificate");
        try (InputStream input = Files.newInputStream(path)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509")
                    .generateCertificate(input);
        }
    }

    private static PrivateKey readPrivateKey(
            Path path, String publicKeyAlgorithm) throws Exception {
        requireBoundedFile(path, "private key");
        String pem = Files.readString(path, StandardCharsets.US_ASCII);
        String begin = "-----BEGIN PRIVATE KEY-----";
        String end = "-----END PRIVATE KEY-----";
        int start = pem.indexOf(begin);
        int finish = pem.indexOf(end);
        if (start < 0 || finish <= start) {
            throw new IllegalArgumentException(
                    "maintenance time private key must use unencrypted PKCS#8 PEM");
        }
        String body = pem.substring(start + begin.length(), finish)
                .replaceAll("\\s", "");
        byte[] encoded = Base64.getDecoder().decode(body);
        return KeyFactory.getInstance(keyFactoryAlgorithm(publicKeyAlgorithm))
                .generatePrivate(new PKCS8EncodedKeySpec(encoded));
    }

    private static String keyFactoryAlgorithm(String algorithm) {
        return switch (algorithm.toUpperCase(java.util.Locale.ROOT)) {
            case "RSA" -> "RSA";
            case "EC", "ECDSA" -> "EC";
            case "ED25519", "EDDSA" -> "Ed25519";
            default -> throw new IllegalArgumentException(
                    "unsupported maintenance time signing key algorithm "
                            + algorithm);
        };
    }

    static String signatureAlgorithm(String publicKeyAlgorithm) {
        return switch (publicKeyAlgorithm.toUpperCase(java.util.Locale.ROOT)) {
            case "RSA" -> "SHA256withRSA";
            case "EC", "ECDSA" -> "SHA256withECDSA";
            case "ED25519", "EDDSA" -> "Ed25519";
            default -> throw new IllegalArgumentException(
                    "unsupported maintenance time signature key algorithm "
                            + publicKeyAlgorithm);
        };
    }

    private static void requireIdentity(
            X509Certificate certificate, NodeIdentity expected) throws Exception {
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
        if (!expected.equals(found)) {
            throw new IllegalArgumentException(
                    "maintenance time certificate identity differs from configured voter");
        }
    }

    private static void requireBoundedFile(Path path, String name)
            throws Exception {
        Objects.requireNonNull(path, name + " path");
        if (!Files.isRegularFile(path) || !Files.isReadable(path)
                || Files.size(path) == 0 || Files.size(path) > MAXIMUM_PEM_BYTES) {
            throw new IllegalArgumentException(
                    "maintenance time " + name
                            + " must be a bounded readable regular file");
        }
    }
}
