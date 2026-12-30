package com.example.magrathea.identityaccess.infrastructure.pqc;

import com.example.magrathea.identityaccess.application.port.PostQuantumTrustSealPort;
import com.example.magrathea.identityaccess.domain.HybridKemSessionAgreement;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.PostQuantumVerificationException;
import com.example.magrathea.identityaccess.domain.PostQuantumSealReceipt;
import org.bouncycastle.crypto.AsymmetricCipherKeyPair;
import org.bouncycastle.crypto.SecretWithEncapsulation;
import org.bouncycastle.crypto.agreement.X25519Agreement;
import org.bouncycastle.crypto.digests.SHA384Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.X25519PublicKeyParameters;
import org.bouncycastle.crypto.signers.Ed25519Signer;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAKeyGenerationParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAKeyPairGenerator;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSASigner;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMExtractor;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMGenerator;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMKeyGenerationParameters;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMKeyPairGenerator;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMParameters;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMPublicKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAKeyGenerationParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAKeyPairGenerator;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.slhdsa.SLHDSASigner;

import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Clock;
import java.time.Instant;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Pure-Java NIST Post-Quantum Cryptography engine implementing:
 * <ul>
 *   <li><b>FIPS 203 {@code ML-KEM-768} &amp; {@code ML-KEM-1024}</b> (hybrid {@code X25519MLKEM768}
 *       transport session negotiation and zero-copy {@code X25519 + ML-KEM-1024} manifest DEK
 *       key-ring re-wrapping).</li>
 *   <li><b>FIPS 204 {@code ML-DSA-65} &amp; {@code ML-DSA-87}</b> (hybrid {@code Ed25519 + ML-DSA-65}
 *       tamper-evident seals for Audit Logs, WORM records, cluster attestations, and Apache Iceberg
 *       snapshots, plus {@code ML-DSA-87} authenticity signatures on re-wrapped DEK headers).</li>
 *   <li><b>FIPS 205 {@code SLH-DSA-SHA2-128s}</b> stateless hash-based root anchor signatures immune
 *       even to hypothetical future algebraic lattice cryptanalysis.</li>
 * </ul>
 * Uses direct BouncyCastle lightweight PQC primitives (zero global JCA provider mutation, 100%
 * GraalVM 25 {@code native-musl} compatible).
 */
public final class NistPostQuantumCryptoEngine implements PostQuantumTrustSealPort {

    public static final String HYBRID_SEAL_ALG = "Ed25519+ML-DSA-65";
    public static final String HYBRID_SEAL_WITH_SLH_ALG = "Ed25519+ML-DSA-65+SLH-DSA-SHA2-128s";
    public static final String HYBRID_KEM_768_ALG = "X25519MLKEM768-HKDF-SHA384";

    private static final byte[] CLASSICAL_HEADER_MAGIC = "MAGDEK_CLS1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] HYBRID_PQC_HEADER_MAGIC = "MAGDEK_PQC1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] TRANSPORT_BUNDLE_MAGIC = "MAGHYB768".getBytes(StandardCharsets.US_ASCII);
    private static final int GCM_NONCE_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;

    private final SecureRandom random;
    private final Clock clock;
    private final AtomicInteger activeGeneration = new AtomicInteger(1);
    private final Map<Integer, GenerationKeys> generations = new ConcurrentHashMap<>();

    public NistPostQuantumCryptoEngine() {
        this(new SecureRandom(), Clock.systemUTC());
    }

    public NistPostQuantumCryptoEngine(SecureRandom random, Clock clock) {
        this.random = Objects.requireNonNull(random, "random");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
        this.generations.put(1, generateGeneration(1));
    }

    @Override
    public int activeKeyGeneration() {
        return activeGeneration.get();
    }

    @Override
    public synchronized int rotateSigningAndKemGeneration() {
        int next = activeGeneration.incrementAndGet();
        generations.put(next, generateGeneration(next));
        return next;
    }

    @Override
    public PostQuantumSealReceipt seal(
            String sealDomain,
            String subjectId,
            byte[] payload,
            boolean includeSlhDsaAnchor) {
        if (sealDomain == null || sealDomain.isBlank()) {
            throw new IllegalArgumentException("sealDomain is required");
        }
        if (subjectId == null || subjectId.isBlank()) {
            throw new IllegalArgumentException("subjectId is required");
        }
        Objects.requireNonNull(payload, "payload");
        int gen = activeGeneration.get();
        GenerationKeys keys = requireGeneration(gen);
        String sha384Hex = sha384Hex(payload);
        byte[] canonicalMessage = canonicalSealTranscript(gen, sealDomain, subjectId, sha384Hex);

        byte[] edSig = signEd25519(keys.ed25519Priv, canonicalMessage);
        byte[] mlDsaSig = signMlDsa(keys.mlDsa65Priv, canonicalMessage);
        String slhSigB64 = null;
        if (includeSlhDsaAnchor) {
            SlhDsaPair slh = keys.slhDsaLazy(random);
            byte[] slhSig = signSlhDsa(slh.priv, canonicalMessage);
            slhSigB64 = Base64.getEncoder().encodeToString(slhSig);
        }
        return new PostQuantumSealReceipt(
            sealDomain,
            subjectId,
            sha384Hex,
            includeSlhDsaAnchor ? HYBRID_SEAL_WITH_SLH_ALG : HYBRID_SEAL_ALG,
            Base64.getEncoder().encodeToString(edSig),
            Base64.getEncoder().encodeToString(mlDsaSig),
            slhSigB64,
            gen,
            Instant.now(clock));
    }

    @Override
    public void verifySealFailClosed(PostQuantumSealReceipt receipt, byte[] expectedPayload) {
        Objects.requireNonNull(receipt, "receipt");
        Objects.requireNonNull(expectedPayload, "expectedPayload");
        String actualSha384 = sha384Hex(expectedPayload);
        if (!MessageDigest.isEqual(
                actualSha384.getBytes(StandardCharsets.US_ASCII),
                receipt.payloadSha384Hex().getBytes(StandardCharsets.US_ASCII))) {
            throw new PostQuantumVerificationException(
                "Seal payload SHA-384 digest mismatch for subject " + receipt.subjectId());
        }
        GenerationKeys keys = generations.get(receipt.keyGeneration());
        if (keys == null) {
            throw new PostQuantumVerificationException(
                "Unknown Post-Quantum key generation " + receipt.keyGeneration());
        }
        byte[] canonicalMessage = canonicalSealTranscript(
            receipt.keyGeneration(), receipt.sealDomain(), receipt.subjectId(), receipt.payloadSha384Hex());

        byte[] edSig = decodeB64FailClosed(receipt.classicalEd25519SigB64(), "Ed25519 signature");
        if (!verifyEd25519(keys.ed25519Pub, canonicalMessage, edSig)) {
            throw new PostQuantumVerificationException(
                "Classical Ed25519 component failed verification for " + receipt.subjectId());
        }

        byte[] mlDsaSig = decodeB64FailClosed(receipt.pqcMlDsaSigB64(), "ML-DSA-65 signature");
        if (!verifyMlDsa(keys.mlDsa65Pub, canonicalMessage, mlDsaSig)) {
            throw new PostQuantumVerificationException(
                "Post-Quantum FIPS 204 ML-DSA-65 component failed verification for " + receipt.subjectId());
        }

        if (HYBRID_SEAL_WITH_SLH_ALG.equals(receipt.hybridSignatureAlgorithm()) || receipt.hasSlhDsaAnchor()) {
            if (!receipt.hasSlhDsaAnchor()) {
                throw new PostQuantumVerificationException(
                    "Receipt declares SLH-DSA root anchor algorithm but omits SLH-DSA signature");
            }
            SlhDsaPair slh = keys.slhDsaIfInitialized();
            if (slh == null) {
                throw new PostQuantumVerificationException(
                    "SLH-DSA public key not initialized for generation " + receipt.keyGeneration());
            }
            byte[] slhSig = decodeB64FailClosed(receipt.slhDsaAnchorSigB64(), "SLH-DSA-SHA2-128s signature");
            if (!verifySlhDsa(slh.pub, canonicalMessage, slhSig)) {
                throw new PostQuantumVerificationException(
                    "Post-Quantum FIPS 205 SLH-DSA-SHA2-128s anchor failed verification for "
                        + receipt.subjectId());
            }
        }
    }

    @Override
    public byte[] exportResponderHybridPublicBundle() {
        int gen = activeGeneration.get();
        GenerationKeys keys = requireGeneration(gen);
        byte[] x25519Pub = keys.transportX25519Pub.getEncoded();
        byte[] mlKem768Pub = keys.transportMlKem768Pub.getEncoded();
        return ByteBuffer.allocate(
                TRANSPORT_BUNDLE_MAGIC.length + Integer.BYTES + Integer.BYTES + x25519Pub.length + mlKem768Pub.length)
            .put(TRANSPORT_BUNDLE_MAGIC)
            .putInt(gen)
            .putInt(x25519Pub.length)
            .put(x25519Pub)
            .put(mlKem768Pub)
            .array();
    }

    @Override
    public HybridKemSessionAgreement initiateHybridX25519MlKem768(
            byte[] responderPublicBundle,
            String channelContext) {
        Objects.requireNonNull(responderPublicBundle, "responderPublicBundle");
        ParsedTransportBundle responder = parseTransportBundle(responderPublicBundle);

        X25519PrivateKeyParameters initiatorX25519Priv = new X25519PrivateKeyParameters(random);
        byte[] initiatorX25519PubBytes = initiatorX25519Priv.generatePublicKey().getEncoded();
        byte[] x25519Secret = new byte[X25519PrivateKeyParameters.SECRET_SIZE];
        X25519Agreement agreement = new X25519Agreement();
        agreement.init(initiatorX25519Priv);
        agreement.calculateAgreement(responder.x25519Pub, x25519Secret, 0);

        MLKEMGenerator kemGen = new MLKEMGenerator(random);
        SecretWithEncapsulation kemEnc = kemGen.generateEncapsulated(responder.mlKem768Pub);
        byte[] pqcSecret = kemEnc.getSecret();
        byte[] pqcCiphertext = kemEnc.getEncapsulation();

        byte[] transcript = buildHybridTranscript(
            responder.generation,
            initiatorX25519PubBytes,
            responder.x25519Pub.getEncoded(),
            pqcCiphertext,
            channelContext);
        byte[] sessionKey32 = hkdfSha384(concat(x25519Secret, pqcSecret), transcript, "MAG-X25519MLKEM768");

        String ctWithGen = responder.generation + ":" + Base64.getEncoder().encodeToString(pqcCiphertext);
        return new HybridKemSessionAgreement(
            HYBRID_KEM_768_ALG,
            Base64.getEncoder().encodeToString(initiatorX25519PubBytes),
            ctWithGen,
            sessionKey32,
            sha384Hex(transcript));
    }

    @Override
    public byte[] decapsulateHybridX25519MlKem768(
            String initiatorX25519PublicB64,
            String mlKem768CiphertextB64,
            String channelContext) {
        byte[] initiatorX25519PubBytes = decodeB64FailClosed(initiatorX25519PublicB64, "Initiator X25519 public key");
        if (initiatorX25519PubBytes.length != X25519PublicKeyParameters.KEY_SIZE) {
            throw new PostQuantumVerificationException("Invalid X25519 public key length");
        }
        int colon = mlKem768CiphertextB64 == null ? -1 : mlKem768CiphertextB64.indexOf(':');
        int gen = activeGeneration.get();
        String rawCtB64 = mlKem768CiphertextB64;
        if (colon > 0) {
            try {
                gen = Integer.parseInt(mlKem768CiphertextB64.substring(0, colon));
                rawCtB64 = mlKem768CiphertextB64.substring(colon + 1);
            } catch (NumberFormatException e) {
                throw new PostQuantumVerificationException("Malformed generation prefix in ML-KEM-768 ciphertext");
            }
        }
        GenerationKeys keys = generations.get(gen);
        if (keys == null) {
            throw new PostQuantumVerificationException("Unknown responder key generation " + gen);
        }
        byte[] pqcCiphertext = decodeB64FailClosed(rawCtB64, "ML-KEM-768 ciphertext");
        MLKEMExtractor extractor = new MLKEMExtractor(keys.transportMlKem768Priv);
        if (pqcCiphertext.length != extractor.getEncapsulationLength()) {
            throw new PostQuantumVerificationException("Invalid ML-KEM-768 ciphertext length");
        }

        byte[] x25519Secret = new byte[X25519PrivateKeyParameters.SECRET_SIZE];
        X25519Agreement agreement = new X25519Agreement();
        agreement.init(keys.transportX25519Priv);
        agreement.calculateAgreement(new X25519PublicKeyParameters(initiatorX25519PubBytes, 0), x25519Secret, 0);

        byte[] pqcSecret = extractor.extractSecret(pqcCiphertext);
        byte[] transcript = buildHybridTranscript(
            gen,
            initiatorX25519PubBytes,
            keys.transportX25519Pub.getEncoded(),
            pqcCiphertext,
            channelContext);
        return hkdfSha384(concat(x25519Secret, pqcSecret), transcript, "MAG-X25519MLKEM768");
    }

    @Override
    public byte[] wrapDekClassicalAes256Gcm(byte[] dek32, String resourceBinding) {
        if (dek32 == null || dek32.length != 32) {
            throw new IllegalArgumentException("Object DEK must be 32 bytes (256-bit)");
        }
        int gen = activeGeneration.get();
        GenerationKeys keys = requireGeneration(gen);
        byte[] nonce = new byte[GCM_NONCE_BYTES];
        random.nextBytes(nonce);
        byte[] aad = headerAad(CLASSICAL_HEADER_MAGIC, gen, resourceBinding);
        byte[] cipherAndTag = aesGcmEncrypt(keys.classicalMasterKek32, nonce, aad, dek32);
        return ByteBuffer.allocate(CLASSICAL_HEADER_MAGIC.length + Integer.BYTES + nonce.length + cipherAndTag.length)
            .put(CLASSICAL_HEADER_MAGIC)
            .putInt(gen)
            .put(nonce)
            .put(cipherAndTag)
            .array();
    }

    @Override
    public byte[] rewrapClassicalHeaderToHybridMlKem1024ZeroCopy(
            byte[] classicalWrappedHeader,
            String resourceBinding) {
        byte[] dek32 = unwrapClassicalDek(classicalWrappedHeader, resourceBinding);
        try {
            return wrapDekHybridMlKem1024(dek32, resourceBinding);
        } finally {
            Arrays.fill(dek32, (byte) 0);
        }
    }

    public byte[] wrapDekHybridMlKem1024(byte[] dek32, String resourceBinding) {
        if (dek32 == null || dek32.length != 32) {
            throw new IllegalArgumentException("Object DEK must be 32 bytes (256-bit)");
        }
        int gen = activeGeneration.get();
        GenerationKeys keys = requireGeneration(gen);

        X25519PrivateKeyParameters ephX25519Priv = new X25519PrivateKeyParameters(random);
        byte[] ephX25519Pub = ephX25519Priv.generatePublicKey().getEncoded();
        byte[] x25519Secret = new byte[X25519PrivateKeyParameters.SECRET_SIZE];
        X25519Agreement agreement = new X25519Agreement();
        agreement.init(ephX25519Priv);
        agreement.calculateAgreement(keys.headerX25519Pub, x25519Secret, 0);

        MLKEMGenerator kem1024 = new MLKEMGenerator(random);
        SecretWithEncapsulation kemEnc = kem1024.generateEncapsulated(keys.headerMlKem1024Pub);
        byte[] kemSecret = kemEnc.getSecret();
        byte[] kemCt = kemEnc.getEncapsulation();

        byte[] aad = headerAad(HYBRID_PQC_HEADER_MAGIC, gen, resourceBinding);
        byte[] derivedKek32 = hkdfSha384(
            concat(x25519Secret, kemSecret),
            concat(ephX25519Pub, aad),
            "MAG-HYBRID-MLKEM1024-DEK-WRAP");

        byte[] nonce = new byte[GCM_NONCE_BYTES];
        random.nextBytes(nonce);
        byte[] wrappedDek = aesGcmEncrypt(derivedKek32, nonce, aad, dek32);
        Arrays.fill(derivedKek32, (byte) 0);

        ByteArrayOutputStream unsignedEnvelope = new ByteArrayOutputStream();
        ByteBuffer prefix = ByteBuffer.allocate(
            HYBRID_PQC_HEADER_MAGIC.length + Integer.BYTES + Integer.BYTES + ephX25519Pub.length
                + Integer.BYTES + kemCt.length + nonce.length + Integer.BYTES + wrappedDek.length);
        prefix.put(HYBRID_PQC_HEADER_MAGIC)
            .putInt(gen)
            .putInt(ephX25519Pub.length)
            .put(ephX25519Pub)
            .putInt(kemCt.length)
            .put(kemCt)
            .put(nonce)
            .putInt(wrappedDek.length)
            .put(wrappedDek);
        byte[] unsignedBytes = prefix.array();
        unsignedEnvelope.writeBytes(unsignedBytes);

        byte[] mlDsa87Sig = signMlDsa(keys.mlDsa87Priv, concat(aad, unsignedBytes));
        return ByteBuffer.allocate(unsignedBytes.length + Integer.BYTES + mlDsa87Sig.length)
            .put(unsignedBytes)
            .putInt(mlDsa87Sig.length)
            .put(mlDsa87Sig)
            .array();
    }

    @Override
    public byte[] unwrapHybridMlKem1024Header(byte[] hybridPqcWrappedHeader, String resourceBinding) {
        if (hybridPqcWrappedHeader == null
                || hybridPqcWrappedHeader.length < HYBRID_PQC_HEADER_MAGIC.length + 24
                || !startsWith(hybridPqcWrappedHeader, HYBRID_PQC_HEADER_MAGIC)) {
            throw new PostQuantumVerificationException("Malformed Hybrid ML-KEM-1024 DEK header");
        }
        try {
            ByteBuffer buf = ByteBuffer.wrap(hybridPqcWrappedHeader);
            buf.position(HYBRID_PQC_HEADER_MAGIC.length);
            int gen = buf.getInt();
            GenerationKeys keys = generations.get(gen);
            if (keys == null) {
                throw new PostQuantumVerificationException("Unknown PQC key-ring generation " + gen);
            }
            int xLen = buf.getInt();
            if (xLen != X25519PublicKeyParameters.KEY_SIZE || buf.remaining() < xLen + 4) {
                throw new PostQuantumVerificationException("Invalid X25519 component in hybrid DEK header");
            }
            byte[] ephX25519Pub = new byte[xLen];
            buf.get(ephX25519Pub);

            int kemCtLen = buf.getInt();
            MLKEMExtractor extractor = new MLKEMExtractor(keys.headerMlKem1024Priv);
            if (kemCtLen != extractor.getEncapsulationLength() || buf.remaining() < kemCtLen + GCM_NONCE_BYTES + 4) {
                throw new PostQuantumVerificationException("Invalid ML-KEM-1024 ciphertext length in hybrid DEK header");
            }
            byte[] kemCt = new byte[kemCtLen];
            buf.get(kemCt);

            byte[] nonce = new byte[GCM_NONCE_BYTES];
            buf.get(nonce);

            int wrappedLen = buf.getInt();
            if (wrappedLen <= 16 || buf.remaining() < wrappedLen + 4) {
                throw new PostQuantumVerificationException("Invalid wrapped DEK length in hybrid DEK header");
            }
            byte[] wrappedDek = new byte[wrappedLen];
            buf.get(wrappedDek);

            int unsignedEnd = buf.position();
            int sigLen = buf.getInt();
            if (sigLen <= 0 || buf.remaining() != sigLen) {
                throw new PostQuantumVerificationException("Invalid ML-DSA-87 signature framing in hybrid DEK header");
            }
            byte[] mlDsa87Sig = new byte[sigLen];
            buf.get(mlDsa87Sig);

            byte[] aad = headerAad(HYBRID_PQC_HEADER_MAGIC, gen, resourceBinding);
            byte[] unsignedBytes = Arrays.copyOf(hybridPqcWrappedHeader, unsignedEnd);
            if (!verifyMlDsa(keys.mlDsa87Pub, concat(aad, unsignedBytes), mlDsa87Sig)) {
                throw new PostQuantumVerificationException(
                    "FIPS 204 ML-DSA-87 header authenticity signature failed verification");
            }

            byte[] x25519Secret = new byte[X25519PrivateKeyParameters.SECRET_SIZE];
            X25519Agreement agreement = new X25519Agreement();
            agreement.init(keys.headerX25519Priv);
            agreement.calculateAgreement(new X25519PublicKeyParameters(ephX25519Pub, 0), x25519Secret, 0);

            byte[] kemSecret = extractor.extractSecret(kemCt);
            byte[] derivedKek32 = hkdfSha384(
                concat(x25519Secret, kemSecret),
                concat(ephX25519Pub, aad),
                "MAG-HYBRID-MLKEM1024-DEK-WRAP");
            try {
                return aesGcmDecrypt(derivedKek32, nonce, aad, wrappedDek);
            } finally {
                Arrays.fill(derivedKek32, (byte) 0);
            }
        } catch (PostQuantumVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new PostQuantumVerificationException("Hybrid ML-KEM-1024 DEK unwrap failed: " + e.getMessage());
        }
    }

    /**
     * Deterministic NIST FIPS 203 ML-KEM Known-Answer Test (KAT) vector execution using exact
     * 64-byte {@code (d || z)} keygen seed and 32-byte {@code m} encapsulation randomness,
     * verifying exact shared-secret recovery and implicit rejection on tampered ciphertext.
     */
    public static KatVerificationOutcome runDeterministicMlKemKat(
            MLKEMParameters parameters,
            byte[] dSeed32,
            byte[] zSeed32,
            byte[] mRand32) {
        if (dSeed32.length != 32 || zSeed32.length != 32 || mRand32.length != 32) {
            throw new IllegalArgumentException("FIPS 203 KAT seeds d, z, m must each be 32 bytes");
        }
        byte[] dz64 = concat(dSeed32, zSeed32);
        MLKEMPrivateKeyParameters priv = new MLKEMPrivateKeyParameters(parameters, dz64);
        MLKEMPublicKeyParameters pub = priv.getPublicKeyParameters();

        SecretWithEncapsulation enc = MLKEMGenerator.internalGenerateEncapsulated(pub, mRand32);
        byte[] ct = enc.getEncapsulation();
        byte[] initiatorSecret = enc.getSecret();

        MLKEMExtractor extractor = new MLKEMExtractor(priv);
        byte[] responderSecret = extractor.extractSecret(ct);
        boolean exactMatch = MessageDigest.isEqual(initiatorSecret, responderSecret);

        byte[] tamperedCt = ct.clone();
        tamperedCt[0] ^= (byte) 0x5A;
        byte[] implicitRejectSecret = extractor.extractSecret(tamperedCt);
        boolean implicitRejectionDistinct = !MessageDigest.isEqual(initiatorSecret, implicitRejectSecret);

        return new KatVerificationOutcome(
            parameters.getName(),
            pub.getEncoded().length,
            ct.length,
            HexFormat.of().formatHex(initiatorSecret),
            exactMatch,
            implicitRejectionDistinct);
    }

    public record KatVerificationOutcome(
            String parameterSet,
            int publicKeyBytes,
            int ciphertextBytes,
            String sharedSecretHex,
            boolean encapsulationDecapsulationMatch,
            boolean tamperedCiphertextImplicitlyRejected) {
    }

    public String activeMlDsa65PublicKeySha384Hex() {
        GenerationKeys keys = requireGeneration(activeGeneration.get());
        return sha384Hex(keys.mlDsa65Pub.getEncoded());
    }

    public MLDSAPublicKeyParameters activeMlDsa65PublicKey() {
        return requireGeneration(activeGeneration.get()).mlDsa65Pub;
    }

    public MLDSAPrivateKeyParameters activeMlDsa65PrivateKey() {
        return requireGeneration(activeGeneration.get()).mlDsa65Priv;
    }

    // ─────────────────────────────────────────────────────
    //  Internal Cryptographic Helpers
    // ─────────────────────────────────────────────────────

    private byte[] unwrapClassicalDek(byte[] header, String resourceBinding) {
        int minLen = CLASSICAL_HEADER_MAGIC.length + Integer.BYTES + GCM_NONCE_BYTES + 32 + 16;
        if (header == null || header.length < minLen || !startsWith(header, CLASSICAL_HEADER_MAGIC)) {
            throw new PostQuantumVerificationException("Malformed classical AES-256-GCM DEK header");
        }
        ByteBuffer buf = ByteBuffer.wrap(header);
        buf.position(CLASSICAL_HEADER_MAGIC.length);
        int gen = buf.getInt();
        GenerationKeys keys = generations.get(gen);
        if (keys == null) {
            throw new PostQuantumVerificationException("Unknown classical key-ring generation " + gen);
        }
        byte[] nonce = new byte[GCM_NONCE_BYTES];
        buf.get(nonce);
        byte[] cipherAndTag = new byte[buf.remaining()];
        buf.get(cipherAndTag);
        byte[] aad = headerAad(CLASSICAL_HEADER_MAGIC, gen, resourceBinding);
        return aesGcmDecrypt(keys.classicalMasterKek32, nonce, aad, cipherAndTag);
    }

    private GenerationKeys requireGeneration(int gen) {
        GenerationKeys keys = generations.get(gen);
        if (keys == null) {
            throw new IllegalStateException("Missing PQC generation " + gen);
        }
        return keys;
    }

    private GenerationKeys generateGeneration(int generation) {
        Ed25519PrivateKeyParameters edPriv = new Ed25519PrivateKeyParameters(random);
        Ed25519PublicKeyParameters edPub = edPriv.generatePublicKey();

        MLDSAKeyPairGenerator dsa65Gen = new MLDSAKeyPairGenerator();
        dsa65Gen.init(new MLDSAKeyGenerationParameters(random, MLDSAParameters.ml_dsa_65));
        AsymmetricCipherKeyPair dsa65 = dsa65Gen.generateKeyPair();

        MLDSAKeyPairGenerator dsa87Gen = new MLDSAKeyPairGenerator();
        dsa87Gen.init(new MLDSAKeyGenerationParameters(random, MLDSAParameters.ml_dsa_87));
        AsymmetricCipherKeyPair dsa87 = dsa87Gen.generateKeyPair();

        X25519PrivateKeyParameters txPriv = new X25519PrivateKeyParameters(random);
        MLKEMKeyPairGenerator kem768Gen = new MLKEMKeyPairGenerator();
        kem768Gen.init(new MLKEMKeyGenerationParameters(random, MLKEMParameters.ml_kem_768));
        AsymmetricCipherKeyPair kem768 = kem768Gen.generateKeyPair();

        X25519PrivateKeyParameters hxPriv = new X25519PrivateKeyParameters(random);
        MLKEMKeyPairGenerator kem1024Gen = new MLKEMKeyPairGenerator();
        kem1024Gen.init(new MLKEMKeyGenerationParameters(random, MLKEMParameters.ml_kem_1024));
        AsymmetricCipherKeyPair kem1024 = kem1024Gen.generateKeyPair();

        byte[] classicalKek32 = new byte[32];
        random.nextBytes(classicalKek32);

        return new GenerationKeys(
            generation,
            edPriv,
            edPub,
            (MLDSAPrivateKeyParameters) dsa65.getPrivate(),
            (MLDSAPublicKeyParameters) dsa65.getPublic(),
            (MLDSAPrivateKeyParameters) dsa87.getPrivate(),
            (MLDSAPublicKeyParameters) dsa87.getPublic(),
            txPriv,
            txPriv.generatePublicKey(),
            (MLKEMPrivateKeyParameters) kem768.getPrivate(),
            (MLKEMPublicKeyParameters) kem768.getPublic(),
            hxPriv,
            hxPriv.generatePublicKey(),
            (MLKEMPrivateKeyParameters) kem1024.getPrivate(),
            (MLKEMPublicKeyParameters) kem1024.getPublic(),
            classicalKek32);
    }

    private static ParsedTransportBundle parseTransportBundle(byte[] bundle) {
        if (bundle.length < TRANSPORT_BUNDLE_MAGIC.length + 12 || !startsWith(bundle, TRANSPORT_BUNDLE_MAGIC)) {
            throw new PostQuantumVerificationException("Malformed X25519MLKEM768 responder public bundle");
        }
        ByteBuffer buf = ByteBuffer.wrap(bundle);
        buf.position(TRANSPORT_BUNDLE_MAGIC.length);
        int gen = buf.getInt();
        int xLen = buf.getInt();
        if (xLen != X25519PublicKeyParameters.KEY_SIZE || buf.remaining() <= xLen) {
            throw new PostQuantumVerificationException("Invalid X25519 public key in responder bundle");
        }
        byte[] xBytes = new byte[xLen];
        buf.get(xBytes);
        byte[] kemBytes = new byte[buf.remaining()];
        buf.get(kemBytes);
        return new ParsedTransportBundle(
            gen,
            new X25519PublicKeyParameters(xBytes, 0),
            new MLKEMPublicKeyParameters(MLKEMParameters.ml_kem_768, kemBytes));
    }

    private record ParsedTransportBundle(
            int generation,
            X25519PublicKeyParameters x25519Pub,
            MLKEMPublicKeyParameters mlKem768Pub) {
    }

    private record SlhDsaPair(
            SLHDSAPrivateKeyParameters priv,
            SLHDSAPublicKeyParameters pub) {
    }

    private static final class GenerationKeys {
        final int generation;
        final Ed25519PrivateKeyParameters ed25519Priv;
        final Ed25519PublicKeyParameters ed25519Pub;
        final MLDSAPrivateKeyParameters mlDsa65Priv;
        final MLDSAPublicKeyParameters mlDsa65Pub;
        final MLDSAPrivateKeyParameters mlDsa87Priv;
        final MLDSAPublicKeyParameters mlDsa87Pub;
        final X25519PrivateKeyParameters transportX25519Priv;
        final X25519PublicKeyParameters transportX25519Pub;
        final MLKEMPrivateKeyParameters transportMlKem768Priv;
        final MLKEMPublicKeyParameters transportMlKem768Pub;
        final X25519PrivateKeyParameters headerX25519Priv;
        final X25519PublicKeyParameters headerX25519Pub;
        final MLKEMPrivateKeyParameters headerMlKem1024Priv;
        final MLKEMPublicKeyParameters headerMlKem1024Pub;
        final byte[] classicalMasterKek32;
        private volatile SlhDsaPair slhDsaPair;

        GenerationKeys(
                int generation,
                Ed25519PrivateKeyParameters ed25519Priv,
                Ed25519PublicKeyParameters ed25519Pub,
                MLDSAPrivateKeyParameters mlDsa65Priv,
                MLDSAPublicKeyParameters mlDsa65Pub,
                MLDSAPrivateKeyParameters mlDsa87Priv,
                MLDSAPublicKeyParameters mlDsa87Pub,
                X25519PrivateKeyParameters transportX25519Priv,
                X25519PublicKeyParameters transportX25519Pub,
                MLKEMPrivateKeyParameters transportMlKem768Priv,
                MLKEMPublicKeyParameters transportMlKem768Pub,
                X25519PrivateKeyParameters headerX25519Priv,
                X25519PublicKeyParameters headerX25519Pub,
                MLKEMPrivateKeyParameters headerMlKem1024Priv,
                MLKEMPublicKeyParameters headerMlKem1024Pub,
                byte[] classicalMasterKek32) {
            this.generation = generation;
            this.ed25519Priv = ed25519Priv;
            this.ed25519Pub = ed25519Pub;
            this.mlDsa65Priv = mlDsa65Priv;
            this.mlDsa65Pub = mlDsa65Pub;
            this.mlDsa87Priv = mlDsa87Priv;
            this.mlDsa87Pub = mlDsa87Pub;
            this.transportX25519Priv = transportX25519Priv;
            this.transportX25519Pub = transportX25519Pub;
            this.transportMlKem768Priv = transportMlKem768Priv;
            this.transportMlKem768Pub = transportMlKem768Pub;
            this.headerX25519Priv = headerX25519Priv;
            this.headerX25519Pub = headerX25519Pub;
            this.headerMlKem1024Priv = headerMlKem1024Priv;
            this.headerMlKem1024Pub = headerMlKem1024Pub;
            this.classicalMasterKek32 = classicalMasterKek32;
        }

        SlhDsaPair slhDsaLazy(SecureRandom random) {
            SlhDsaPair existing = slhDsaPair;
            if (existing != null) {
                return existing;
            }
            synchronized (this) {
                if (slhDsaPair == null) {
                    SLHDSAKeyPairGenerator slhGen = new SLHDSAKeyPairGenerator();
                    slhGen.init(new SLHDSAKeyGenerationParameters(random, SLHDSAParameters.sha2_128s));
                    AsymmetricCipherKeyPair kp = slhGen.generateKeyPair();
                    slhDsaPair = new SlhDsaPair(
                        (SLHDSAPrivateKeyParameters) kp.getPrivate(),
                        (SLHDSAPublicKeyParameters) kp.getPublic());
                }
                return slhDsaPair;
            }
        }

        SlhDsaPair slhDsaIfInitialized() {
            return slhDsaPair;
        }
    }

    private static byte[] signEd25519(Ed25519PrivateKeyParameters priv, byte[] msg) {
        Ed25519Signer signer = new Ed25519Signer();
        signer.init(true, priv);
        signer.update(msg, 0, msg.length);
        return signer.generateSignature();
    }

    private static boolean verifyEd25519(Ed25519PublicKeyParameters pub, byte[] msg, byte[] sig) {
        try {
            Ed25519Signer signer = new Ed25519Signer();
            signer.init(false, pub);
            signer.update(msg, 0, msg.length);
            return signer.verifySignature(sig);
        } catch (RuntimeException e) {
            return false;
        }
    }

    public static byte[] signMlDsa(MLDSAPrivateKeyParameters priv, byte[] msg) {
        try {
            MLDSASigner signer = new MLDSASigner();
            signer.init(true, priv);
            signer.update(msg, 0, msg.length);
            return signer.generateSignature();
        } catch (Exception e) {
            throw new IllegalStateException("ML-DSA signing failed", e);
        }
    }

    public static boolean verifyMlDsa(MLDSAPublicKeyParameters pub, byte[] msg, byte[] sig) {
        try {
            MLDSASigner signer = new MLDSASigner();
            signer.init(false, pub);
            signer.update(msg, 0, msg.length);
            return signer.verifySignature(sig);
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static byte[] signSlhDsa(SLHDSAPrivateKeyParameters priv, byte[] msg) {
        SLHDSASigner signer = new SLHDSASigner();
        signer.init(true, priv);
        return signer.generateSignature(msg);
    }

    private static boolean verifySlhDsa(SLHDSAPublicKeyParameters pub, byte[] msg, byte[] sig) {
        try {
            SLHDSASigner signer = new SLHDSASigner();
            signer.init(false, pub);
            return signer.verifySignature(msg, sig);
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static byte[] hkdfSha384(byte[] ikm, byte[] salt, String info) {
        HKDFBytesGenerator hkdf = new HKDFBytesGenerator(new SHA384Digest());
        hkdf.init(new HKDFParameters(ikm, salt, info.getBytes(StandardCharsets.UTF_8)));
        byte[] out = new byte[32];
        hkdf.generateBytes(out, 0, out.length);
        return out;
    }

    private static byte[] aesGcmEncrypt(byte[] key32, byte[] nonce12, byte[] aad, byte[] plain) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key32, "AES"), new GCMParameterSpec(GCM_TAG_BITS, nonce12));
            cipher.updateAAD(aad);
            return cipher.doFinal(plain);
        } catch (Exception e) {
            throw new IllegalStateException("AES-256-GCM encryption failed", e);
        }
    }

    private static byte[] aesGcmDecrypt(byte[] key32, byte[] nonce12, byte[] aad, byte[] cipherAndTag) {
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, new SecretKeySpec(key32, "AES"), new GCMParameterSpec(GCM_TAG_BITS, nonce12));
            cipher.updateAAD(aad);
            return cipher.doFinal(cipherAndTag);
        } catch (Exception e) {
            throw new PostQuantumVerificationException("Authenticated DEK header decryption failed");
        }
    }

    private static byte[] canonicalSealTranscript(
            int generation, String sealDomain, String subjectId, String sha384Hex) {
        String s = "MAGPQCSEAL1\0" + generation + "\0" + sealDomain + "\0" + subjectId + "\0" + sha384Hex;
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] headerAad(byte[] magic, int generation, String resourceBinding) {
        String binding = resourceBinding == null ? "" : resourceBinding;
        byte[] bindBytes = binding.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(magic.length + Integer.BYTES + bindBytes.length)
            .put(magic)
            .putInt(generation)
            .put(bindBytes)
            .array();
    }

    private static byte[] buildHybridTranscript(
            int generation,
            byte[] initiatorX25519Pub,
            byte[] responderX25519Pub,
            byte[] mlKemCt,
            String channelContext) {
        byte[] ctx = (channelContext == null ? "" : channelContext).getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(
                Integer.BYTES + initiatorX25519Pub.length + responderX25519Pub.length + mlKemCt.length + ctx.length)
            .putInt(generation)
            .put(initiatorX25519Pub)
            .put(responderX25519Pub)
            .put(mlKemCt)
            .put(ctx)
            .array();
    }

    private static byte[] decodeB64FailClosed(String b64, String label) {
        if (b64 == null || b64.isBlank()) {
            throw new PostQuantumVerificationException("Missing Base64 " + label);
        }
        try {
            return Base64.getDecoder().decode(b64);
        } catch (IllegalArgumentException e) {
            throw new PostQuantumVerificationException("Malformed Base64 " + label);
        }
    }

    private static byte[] concat(byte[] a, byte[] b) {
        byte[] out = new byte[a.length + b.length];
        System.arraycopy(a, 0, out, 0, a.length);
        System.arraycopy(b, 0, out, a.length, b.length);
        return out;
    }

    private static boolean startsWith(byte[] data, byte[] prefix) {
        if (data.length < prefix.length) return false;
        for (int i = 0; i < prefix.length; i++) {
            if (data[i] != prefix[i]) return false;
        }
        return true;
    }

    public static String sha384Hex(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-384");
            return HexFormat.of().formatHex(md.digest(data));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-384 unavailable", e);
        }
    }
}
