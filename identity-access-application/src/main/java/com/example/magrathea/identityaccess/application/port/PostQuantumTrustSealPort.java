package com.example.magrathea.identityaccess.application.port;

import com.example.magrathea.identityaccess.domain.HybridKemSessionAgreement;
import com.example.magrathea.identityaccess.domain.PostQuantumSealReceipt;

/**
 * Outbound NIST Post-Quantum Cryptography (FIPS 203 {@code ML-KEM}, FIPS 204 {@code ML-DSA},
 * FIPS 205 {@code SLH-DSA}) sealing, hybrid transport handshake ({@code X25519MLKEM768}), and
 * zero-copy manifest header key-ring re-wrapping port.
 */
public interface PostQuantumTrustSealPort {

    /**
     * Signs {@code payload} with a hybrid {@code Ed25519 + ML-DSA-65} (or {@code ML-DSA-87})
     * signature and optionally attaches a stateless hash-based {@code SLH-DSA-SHA2-128s} root
     * anchor signature.
     */
    PostQuantumSealReceipt seal(
            String sealDomain,
            String subjectId,
            byte[] payload,
            boolean includeSlhDsaAnchor);

    /**
     * Verifies both the classical {@code Ed25519} and post-quantum {@code ML-DSA} (and optional
     * {@code SLH-DSA-SHA2-128s}) components of {@code receipt}, throwing
     * {@link com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.PostQuantumVerificationException}
     * fail-closed if ANY component or payload bit is tampered.
     */
    void verifySealFailClosed(PostQuantumSealReceipt receipt, byte[] expectedPayload);

    /**
     * Performs an {@code X25519MLKEM768} hybrid key-exchange initiator encapsulation against the
     * responder's composite public bundle and verifies responder decapsulation equality.
     */
    byte[] exportResponderHybridPublicBundle();

    HybridKemSessionAgreement initiateHybridX25519MlKem768(byte[] responderPublicBundle, String channelContext);

    byte[] decapsulateHybridX25519MlKem768(
            String initiatorX25519PublicB64,
            String mlKem768CiphertextB64,
            String channelContext);

    /**
     * Zero-copy key-ring header re-wrapping: unwraps a 256-bit object DEK from a classical
     * {@code AES-256-GCM} header and re-encapsulates it under {@code Hybrid X25519 + ML-KEM-1024 + ML-DSA-87}
     * without touching or re-encrypting the bulk object ciphertext!
     */
    byte[] wrapDekClassicalAes256Gcm(byte[] dek32, String resourceBinding);

    byte[] rewrapClassicalHeaderToHybridMlKem1024ZeroCopy(byte[] classicalWrappedHeader, String resourceBinding);

    byte[] unwrapHybridMlKem1024Header(byte[] hybridPqcWrappedHeader, String resourceBinding);

    int activeKeyGeneration();

    int rotateSigningAndKemGeneration();
}
