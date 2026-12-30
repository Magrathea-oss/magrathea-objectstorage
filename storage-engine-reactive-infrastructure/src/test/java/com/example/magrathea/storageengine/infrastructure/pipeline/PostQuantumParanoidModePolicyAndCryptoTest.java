package com.example.magrathea.storageengine.infrastructure.pipeline;

import com.example.magrathea.storageengine.application.pipeline.EncryptionEncode;
import com.example.magrathea.storageengine.application.pipeline.StorageUnit;
import com.example.magrathea.storageengine.application.pipeline.TransformBoundaryEvidence;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.KeyProvider;
import com.example.magrathea.storageengine.domain.service.EffectivePolicyResolver;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.CompressionConfig;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionConfig;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionMode;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionPolicy;
import com.example.magrathea.storageengine.domain.valueobject.EncryptionRequest;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.KeyReference;
import com.example.magrathea.storageengine.domain.valueobject.ObjectContentDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ObjectMetadataDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo;
import com.example.magrathea.storageengine.domain.valueobject.UploadRequestContext;
import com.example.magrathea.storageengine.infrastructure.filesystem.AesGcmKeyProvider;
import com.example.magrathea.storageengine.infrastructure.yaml.YamlStoragePolicyCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies the strict Post-Quantum invariant on {@code PARANOID_MODE} and the physical
 * NIST FIPS 203 ({@code ML-KEM-768}/{@code ML-KEM-1024}) + FIPS 204 ({@code ML-DSA-65}/{@code ML-DSA-87})
 * {@code MAGPQC01} envelope round-trip and fail-closed tamper rejection.
 */
class PostQuantumParanoidModePolicyAndCryptoTest {

    private static final StorageClassId PARANOID = StorageClassId.of("PARANOID_MODE");
    private static final DefaultDataBufferFactory BUFFERS = new DefaultDataBufferFactory();

    @Test
    void paranoidModeRejectsMissingAndNonPostQuantumAlgorithmsFailClosed(@TempDir Path dir) throws Exception {
        // 1. Missing encryption rejected
        IllegalArgumentException missingErr = assertThrows(IllegalArgumentException.class, () ->
                StoragePolicy.of(
                        PARANOID,
                        Optional.empty(),
                        Optional.of(CompressionConfig.of(CompressionAlgorithm.ZSTD, 3)),
                        Optional.empty(),
                        Optional.of(ErasureCodingConfig.of(4, 2)),
                        ReplicationConfig.of(1)));
        assertTrue(missingErr.getMessage().contains("post-quantum"));

        // 2. Classical AES_GCM, SSE_S3, and SSE_KMS all rejected on PARANOID_MODE
        for (EncryptionAlgorithm nonPqc : List.of(
                EncryptionAlgorithm.AES_GCM,
                EncryptionAlgorithm.SSE_S3,
                EncryptionAlgorithm.SSE_KMS)) {
            IllegalArgumentException err = assertThrows(IllegalArgumentException.class, () ->
                    StoragePolicy.of(
                            PARANOID,
                            Optional.empty(),
                            Optional.of(CompressionConfig.of(CompressionAlgorithm.ZSTD, 3)),
                            Optional.of(EncryptionPolicy.of(nonPqc, Optional.of(KeyReference.of("k1")))),
                            Optional.of(ErasureCodingConfig.of(4, 2)),
                            ReplicationConfig.of(1)));
            assertTrue(err.getMessage().contains("post-quantum"),
                    "Expected post-quantum rejection message for " + nonPqc + " got: " + err.getMessage());
        }

        // 3. YamlStoragePolicyCatalog fails closed on classical AES_GCM PARANOID_MODE YAML
        Files.writeString(dir.resolve("bad-paranoid.yaml"), """
                policyId: bad-paranoid
                version: "1"
                storageClassId: PARANOID_MODE
                encryption:
                  enabled: true
                  mode: AES_GCM
                  keyReference: k1
                erasureCoding:
                  enabled: true
                  dataBlocks: 4
                  parityBlocks: 2
                """);
        assertThrows(IllegalArgumentException.class, () -> new YamlStoragePolicyCatalog(dir));

        // 4. EffectivePolicyResolver rejects non-PQC S3 SSE request override on PARANOID_MODE
        StoragePolicy validPqcParanoid = StoragePolicy.of(
                PARANOID,
                Optional.empty(),
                Optional.of(CompressionConfig.of(CompressionAlgorithm.ZSTD, 3)),
                Optional.of(EncryptionPolicy.of(
                        EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM,
                        Optional.of(KeyReference.of("pqc-key-1")))),
                Optional.of(ErasureCodingConfig.of(4, 2)),
                ReplicationConfig.of(1));
        BucketRef bucket = BucketRef.of(BucketId.of("b"), "b");
        UploadRequestContext sseOverrideCtx = UploadRequestContext.of(
                ObjectKey.of("b", "k"),
                bucket,
                PARANOID,
                ObjectContentDescriptor.of("application/octet-stream", 4096),
                ObjectMetadataDescriptor.empty(),
                EncryptionRequest.of(EncryptionMode.SSE_S3, Optional.empty()),
                Optional.empty());
        assertThrows(IllegalArgumentException.class,
                () -> new EffectivePolicyResolver().resolve(validPqcParanoid, sseOverrideCtx));
    }

    @Test
    void mlKem1024AndMlDsa87MultiFrameEnvelopeRoundTripsAndRejectsKemAndSignatureTampering() {
        byte[] seed = new byte[32];
        for (int i = 0; i < 32; i++) {
            seed[i] = (byte) (0x41 + i * 7);
        }
        KeyProvider kp = new AesGcmKeyProvider(Map.of("pqc-key-1", Map.of(1, seed)));

        // 200 KiB spans 4 bounded 64 KiB frames (Frame 1 embeds ML-KEM-1024 + ML-DSA-87; Frames 2..4 reuse DEK)
        byte[] plaintext = new byte[200 * 1024];
        for (int i = 0; i < plaintext.length; i++) {
            plaintext[i] = (byte) ((i * 29 + 13) & 0xff);
        }

        for (EncryptionAlgorithm pqcAlg : List.of(
                EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM,
                EncryptionAlgorithm.ML_KEM_768_AES_256_GCM)) {
            AesGcmEncryptionStep encoder = new AesGcmEncryptionStep(
                    EncryptionConfig.of(pqcAlg, KeyReference.of("pqc-key-1")), kp);
            TransformBoundaryEvidence evidence1 = new TransformBoundaryEvidence();
            byte[] ciphertext1 = encodeStream(encoder, plaintext, evidence1);
            EncryptionDescriptor desc1 = evidence1.encryptionDescriptor().orElseThrow();

            assertEquals(pqcAlg.name(), desc1.algorithm());
            assertEquals(2, desc1.envelopeVersion());
            assertEquals(4, desc1.frameCount());

            // Verify MAGPQC01 magic at offset 4 (after uint32 frame-1 length prefix)
            String magic = new String(ciphertext1, 4, 8, StandardCharsets.US_ASCII);
            assertEquals("MAGPQC01", magic);

            // Second encryption of identical plaintext must encapsulate a fresh ML-KEM secret
            TransformBoundaryEvidence evidence2 = new TransformBoundaryEvidence();
            byte[] ciphertext2 = encodeStream(encoder, plaintext, evidence2);
            assertFalse(Arrays.equals(ciphertext1, ciphertext2));

            // Round-trip decryption succeeds bit-for-bit
            AesGcmEncryptionDecoder decoder = new AesGcmEncryptionDecoder(kp);
            byte[] recovered = decodeStream(decoder, ciphertext1, desc1);
            assertArrayEquals(plaintext, recovered);

            // Tampering 1 bit inside ML-KEM ciphertext (offset 4 + 8 + 1 + 2 + 10 = 25) fails closed with 0 leaked bytes
            byte[] tamperedKem = Arrays.copyOf(ciphertext1, ciphertext1.length);
            tamperedKem[25] ^= 0x01;
            assertFailsClosedWithZeroPlaintext(decoder, tamperedKem, desc1);

            // Tampering 1 bit inside ML-DSA signature (offset 4 + 8 + 1 + 2 + kemLen + 2 + 20) fails closed with 0 leaked bytes
            int kemLen = pqcAlg == EncryptionAlgorithm.ML_KEM_1024_AES_256_GCM ? 1568 : 1088;
            byte[] tamperedSig = Arrays.copyOf(ciphertext1, ciphertext1.length);
            tamperedSig[4 + 8 + 1 + 2 + kemLen + 2 + 20] ^= 0x01;
            assertFailsClosedWithZeroPlaintext(decoder, tamperedSig, desc1);
        }
    }

    private static byte[] encodeStream(
            AesGcmEncryptionStep step, byte[] plaintext, TransformBoundaryEvidence evidence) {
        BucketRef bucket = BucketRef.of(BucketId.of("pqc-bucket"), "pqc-bucket");
        UploadRequestContext ctx = UploadRequestContext.of(
                ObjectKey.of("pqc-bucket", "secret/quantum.bin"),
                bucket,
                PARANOID,
                ObjectContentDescriptor.of("application/octet-stream", plaintext.length),
                ObjectMetadataDescriptor.empty(),
                EncryptionRequest.none(),
                Optional.empty());
        StorageUnitInfo info = StorageUnitInfo.of(ctx);
        StorageUnit.FileUnit inUnit = new StorageUnit.FileUnit(
                Flux.just(
                        BUFFERS.wrap(Arrays.copyOfRange(plaintext, 0, 90_000)),
                        BUFFERS.wrap(Arrays.copyOfRange(plaintext, 90_000, plaintext.length))),
                info);
        StorageUnit outUnit = Mono.from(step.apply(inUnit, evidence)).block();
        assertNotNull(outUnit);
        return joinDataBuffers(outUnit.data());
    }

    private static byte[] decodeStream(
            AesGcmEncryptionDecoder decoder, byte[] ciphertext, EncryptionDescriptor descriptor) {
        return joinDataBuffers(decoder.decode(Flux.just(BUFFERS.wrap(ciphertext)), descriptor));
    }

    private static void assertFailsClosedWithZeroPlaintext(
            AesGcmEncryptionDecoder decoder, byte[] badCiphertext, EncryptionDescriptor desc) {
        List<byte[]> emitted = new ArrayList<>();
        assertThrows(RuntimeException.class, () ->
                decoder.decode(Flux.just(BUFFERS.wrap(badCiphertext)), desc)
                        .doOnNext(buf -> {
                            byte[] b = new byte[buf.readableByteCount()];
                            buf.read(b);
                            emitted.add(b);
                        })
                        .collectList()
                        .block());
        assertTrue(emitted.isEmpty(), "Tampered PQC envelope must release zero plaintext frames");
    }

    private static byte[] joinDataBuffers(Flux<DataBuffer> flux) {
        List<DataBuffer> list = flux.collectList().block();
        assertNotNull(list);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (DataBuffer b : list) {
            byte[] arr = new byte[b.readableByteCount()];
            b.read(arr);
            out.writeBytes(arr);
        }
        return out.toByteArray();
    }
}
