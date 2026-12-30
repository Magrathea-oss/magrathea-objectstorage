package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import org.bouncycastle.crypto.SecretWithEncapsulation;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPublicKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSASigner;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMExtractor;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMGenerator;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMParameters;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mlkem.MLKEMPublicKeyParameters;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pure-Java NIST Post-Quantum Cryptography support for {@code PARANOID_MODE} and quantum-safe
 * storage-policy {@code CRYPT} envelopes:
 * <ul>
 *   <li><b>FIPS 203 {@code ML-KEM-768} / {@code ML-KEM-1024}</b> key encapsulation paired with
 *       {@code HKDF-SHA384} hybrid derivation to produce a fresh 256-bit {@code AES-256-GCM}
 *       Data Encryption Key (DEK) per encrypted stream/window.</li>
 *   <li><b>FIPS 204 {@code ML-DSA-65} / {@code ML-DSA-87}</b> lattice digital signature sealing
 *       the encapsulated KEM ciphertext, key identity/generation, and resource binding prior to
 *       decapsulation.</li>
 * </ul>
 *
 * <p>Deterministic keypairs are derived via domain-separated {@code HKDF-SHA384} from the
 * 32-byte generation seed supplied by {@code KeyProvider} and cached in memory by key identity
 * and digest so no external reflection or JCA global provider mutation is required (GraalVM
 * native-image safe).</p>
 */
final class PostQuantumKemSealSupport {

    static final byte ALG_ID_ML_KEM_768 = 0x01;
    static final byte ALG_ID_ML_KEM_1024 = 0x02;

    private static final int MAX_CACHED_KEYPAIRS = 256;
    private static final ConcurrentHashMap<String, DerivedPqcKeyMaterial> KEY_CACHE =
            new ConcurrentHashMap<>();

    private PostQuantumKemSealSupport() {
    }

    record EncapsulatedObjectKey(
            byte algId,
            byte[] objectDek32,
            byte[] kemCiphertext,
            byte[] mldsaSignature,
            String kemCiphertextSha384Hex) {
    }

    private record DerivedPqcKeyMaterial(
            MLKEMPublicKeyParameters kemPublicKey,
            MLKEMPrivateKeyParameters kemPrivateKey,
            MLDSAPublicKeyParameters dsaPublicKey,
            MLDSAPrivateKeyParameters dsaPrivateKey) {
    }

    static byte algIdFor(EncryptionAlgorithm algorithm) {
        return switch (algorithm) {
            case ML_KEM_768_AES_256_GCM -> ALG_ID_ML_KEM_768;
            case ML_KEM_1024_AES_256_GCM -> ALG_ID_ML_KEM_1024;
            default -> throw new IllegalArgumentException(
                    "Not a post-quantum encryption algorithm: " + algorithm);
        };
    }

    static EncryptionAlgorithm algorithmForId(byte algId) {
        return switch (algId) {
            case ALG_ID_ML_KEM_768 -> EncryptionAlgorithm.ML_KEM_768_AES_256_GCM;
            case ALG_ID_ML_KEM_1024 -> EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM;
            default -> throw new IllegalStateException(
                    "Unknown post-quantum algorithm identifier in MAGPQC01 envelope: " + algId);
        };
    }

    static EncapsulatedObjectKey encapsulateAndSign(
            EncryptionAlgorithm algorithm,
            String keyId,
            int generation,
            byte[] masterSeed32,
            String binding,
            SecureRandom random) {
        Objects.requireNonNull(algorithm, "algorithm");
        Objects.requireNonNull(keyId, "keyId");
        Objects.requireNonNull(masterSeed32, "masterSeed32");
        Objects.requireNonNull(binding, "binding");
        Objects.requireNonNull(random, "random");

        DerivedPqcKeyMaterial keys = deriveOrGetCached(algorithm, keyId, generation, masterSeed32);
        byte[] kemCt = null;
        byte[] kemSs = null;
        try {
            MLKEMGenerator generator = new MLKEMGenerator(random);
            SecretWithEncapsulation encapsulated = generator.generateEncapsulated(keys.kemPublicKey());
            try {
                kemCt = Arrays.copyOf(encapsulated.getEncapsulation(), encapsulated.getEncapsulation().length);
                kemSs = Arrays.copyOf(encapsulated.getSecret(), encapsulated.getSecret().length);
            } finally {
                try {
                    encapsulated.destroy();
                } catch (Exception ignored) {
                    // Best-effort zeroization on BouncyCastle SecretWithEncapsulation
                }
            }

            String kemSha384Hex = sha384Hex(kemCt);
            byte[] sealMessage = buildSealTranscript(algorithm, keyId, generation, binding, kemSha384Hex);
            byte[] signature = signMlDsa(keys.dsaPrivateKey(), sealMessage);
            byte[] objectDek = deriveHybridDek(algorithm, masterSeed32, kemSs, binding, kemSha384Hex);
            return new EncapsulatedObjectKey(
                    algIdFor(algorithm),
                    objectDek,
                    kemCt,
                    signature,
                    kemSha384Hex);
        } finally {
            if (kemSs != null) {
                Arrays.fill(kemSs, (byte) 0);
            }
        }
    }

    static DecapsulatedObjectKey verifyAndDecapsulate(
            EncryptionAlgorithm expectedAlgorithm,
            byte envelopeAlgId,
            String keyId,
            int generation,
            byte[] masterSeed32,
            String binding,
            byte[] kemCiphertext,
            byte[] mldsaSignature) {
        EncryptionAlgorithm frameAlg = algorithmForId(envelopeAlgId);
        if (frameAlg != expectedAlgorithm) {
            throw new IllegalStateException(
                    "DECRYPT PQC algorithm mismatch between committed descriptor ("
                            + expectedAlgorithm + ") and envelope (" + frameAlg + "); fail-closed");
        }
        DerivedPqcKeyMaterial keys = deriveOrGetCached(expectedAlgorithm, keyId, generation, masterSeed32);
        int expectedKemLen = keys.kemPrivateKey().getParameters().getEncapsulationLength();
        if (kemCiphertext == null || kemCiphertext.length != expectedKemLen) {
            throw new IllegalStateException(
                    "DECRYPT ML-KEM ciphertext length mismatch: expected " + expectedKemLen
                            + " bytes for " + expectedAlgorithm + "; fail-closed");
        }
        if (mldsaSignature == null || mldsaSignature.length == 0) {
            throw new IllegalStateException("DECRYPT ML-DSA signature missing; fail-closed");
        }

        String kemSha384Hex = sha384Hex(kemCiphertext);
        byte[] sealMessage = buildSealTranscript(
                expectedAlgorithm, keyId, generation, binding, kemSha384Hex);
        if (!verifyMlDsa(keys.dsaPublicKey(), sealMessage, mldsaSignature)) {
            throw new IllegalStateException(
                    "DECRYPT post-quantum ML-DSA signature verification failed; no plaintext released");
        }

        byte[] kemSs = null;
        try {
            MLKEMExtractor extractor = new MLKEMExtractor(keys.kemPrivateKey());
            kemSs = extractor.extractSecret(kemCiphertext);
            byte[] objectDek = deriveHybridDek(
                    expectedAlgorithm, masterSeed32, kemSs, binding, kemSha384Hex);
            return new DecapsulatedObjectKey(objectDek, kemSha384Hex);
        } finally {
            if (kemSs != null) {
                Arrays.fill(kemSs, (byte) 0);
            }
        }
    }

    record DecapsulatedObjectKey(byte[] objectDek32, String kemCiphertextSha384Hex) {
    }

    private static DerivedPqcKeyMaterial deriveOrGetCached(
            EncryptionAlgorithm algorithm,
            String keyId,
            int generation,
            byte[] masterSeed32) {
        if (masterSeed32.length < 32) {
            throw new IllegalArgumentException(
                    "Post-quantum key derivation requires a 32-byte seed, got " + masterSeed32.length);
        }
        String cacheKey = algorithm.name() + "|" + keyId + "|" + generation + "|" + sha384Hex(masterSeed32);
        DerivedPqcKeyMaterial cached = KEY_CACHE.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        if (KEY_CACHE.size() >= MAX_CACHED_KEYPAIRS) {
            KEY_CACHE.clear();
        }
        return KEY_CACHE.computeIfAbsent(cacheKey, ignored -> {
            byte[] prk = hkdfExtractSha384(
                    ("magrathea-pqc-master-salt-v1|" + algorithm.name()).getBytes(StandardCharsets.UTF_8),
                    masterSeed32);
            // FIPS 203 ML-KEM.KeyGen_internal deterministic 64-byte (d || z) seed
            byte[] kemSeed64 = hkdfExpandSha384(
                    prk,
                    ("ml-kem-keygen-dz|" + keyId + "|gen=" + generation).getBytes(StandardCharsets.UTF_8),
                    64);
            // FIPS 204 ML-DSA.KeyGen_internal deterministic 32-byte xi seed
            byte[] dsaSeed32 = hkdfExpandSha384(
                    prk,
                    ("ml-dsa-keygen-xi|" + keyId + "|gen=" + generation).getBytes(StandardCharsets.UTF_8),
                    32);
            try {
                MLKEMParameters kemParams = algorithm == EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM
                        ? MLKEMParameters.ml_kem_1024
                        : MLKEMParameters.ml_kem_768;
                MLDSAParameters dsaParams = algorithm == EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM
                        ? MLDSAParameters.ml_dsa_87
                        : MLDSAParameters.ml_dsa_65;
                MLKEMPrivateKeyParameters kemPriv = new MLKEMPrivateKeyParameters(kemParams, kemSeed64);
                MLKEMPublicKeyParameters kemPub = kemPriv.getPublicKeyParameters();
                MLDSAPrivateKeyParameters dsaPriv = new MLDSAPrivateKeyParameters(dsaParams, dsaSeed32);
                MLDSAPublicKeyParameters dsaPub = dsaPriv.getPublicKeyParameters();
                return new DerivedPqcKeyMaterial(kemPub, kemPriv, dsaPub, dsaPriv);
            } finally {
                Arrays.fill(prk, (byte) 0);
                Arrays.fill(kemSeed64, (byte) 0);
                Arrays.fill(dsaSeed32, (byte) 0);
            }
        });
    }

    private static byte[] deriveHybridDek(
            EncryptionAlgorithm algorithm,
            byte[] masterSeed32,
            byte[] kemSharedSecret32,
            String binding,
            String kemSha384Hex) {
        byte[] hybridIkm = new byte[kemSharedSecret32.length + masterSeed32.length];
        System.arraycopy(kemSharedSecret32, 0, hybridIkm, 0, kemSharedSecret32.length);
        System.arraycopy(masterSeed32, 0, hybridIkm, kemSharedSecret32.length, masterSeed32.length);
        try {
            byte[] prk = hkdfExtractSha384(
                    ("magrathea-pqc-hybrid-dek-salt-v1|" + algorithm.name()).getBytes(StandardCharsets.UTF_8),
                    hybridIkm);
            try {
                byte[] info = ("magrathea-pqc-dek-v1|" + binding + "|kem=" + kemSha384Hex)
                        .getBytes(StandardCharsets.UTF_8);
                return hkdfExpandSha384(prk, info, 32);
            } finally {
                Arrays.fill(prk, (byte) 0);
            }
        } finally {
            Arrays.fill(hybridIkm, (byte) 0);
        }
    }

    private static byte[] buildSealTranscript(
            EncryptionAlgorithm algorithm,
            String keyId,
            int generation,
            String binding,
            String kemSha384Hex) {
        String transcript = "MAGPQC01-SEAL|alg=" + algorithm.name()
                + "|keyId=" + keyId
                + "|gen=" + generation
                + "|binding=" + binding
                + "|kemSha384=" + kemSha384Hex;
        return transcript.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] signMlDsa(MLDSAPrivateKeyParameters privateKey, byte[] message) {
        try {
            MLDSASigner signer = new MLDSASigner();
            signer.init(true, privateKey);
            signer.update(message, 0, message.length);
            return signer.generateSignature();
        } catch (Exception e) {
            throw new IllegalStateException("Post-quantum ML-DSA signing failed", e);
        }
    }

    private static boolean verifyMlDsa(
            MLDSAPublicKeyParameters publicKey, byte[] message, byte[] signature) {
        try {
            MLDSASigner verifier = new MLDSASigner();
            verifier.init(false, publicKey);
            verifier.update(message, 0, message.length);
            return verifier.verifySignature(signature);
        } catch (Exception e) {
            return false;
        }
    }

    private static byte[] hkdfExtractSha384(byte[] salt, byte[] ikm) {
        return hmacSha384(salt, ikm);
    }

    private static byte[] hkdfExpandSha384(byte[] prk, byte[] info, int outLen) {
        byte[] out = new byte[outLen];
        byte[] previous = new byte[0];
        int offset = 0;
        byte counter = 1;
        while (offset < outLen) {
            byte[] input = new byte[previous.length + info.length + 1];
            System.arraycopy(previous, 0, input, 0, previous.length);
            System.arraycopy(info, 0, input, previous.length, info.length);
            input[input.length - 1] = counter++;
            previous = hmacSha384(prk, input);
            int copy = Math.min(previous.length, outLen - offset);
            System.arraycopy(previous, 0, out, offset, copy);
            offset += copy;
        }
        Arrays.fill(previous, (byte) 0);
        return out;
    }

    private static byte[] hmacSha384(byte[] key, byte[] message) {
        try {
            Mac mac = Mac.getInstance("HmacSHA384");
            mac.init(new SecretKeySpec(key, "HmacSHA384"));
            return mac.doFinal(message);
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA384 unavailable", e);
        }
    }

    static String sha384Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-384").digest(data));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-384 unavailable", e);
        }
    }
}
