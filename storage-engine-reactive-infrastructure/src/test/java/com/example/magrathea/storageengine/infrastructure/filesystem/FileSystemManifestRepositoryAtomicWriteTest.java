package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.exception.ManifestIntegrityException;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.application.port.PolicyIdentity;
import com.example.magrathea.storageengine.domain.valueobject.BucketId;
import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.DeviceConfigurationHash;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.PersistencePlan;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecision;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionReason;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionStatus;
import com.example.magrathea.storageengine.domain.valueobject.ReplicationConfig;
import com.example.magrathea.storageengine.domain.valueobject.StepChecksumDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StorageClassId;
import com.example.magrathea.storageengine.domain.valueobject.UploadCompletionTrace;
import com.example.magrathea.storageengine.domain.valueobject.UploadMode;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import com.example.magrathea.storageengine.domain.valueobject.VirtualDevice;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for atomic manifest write and checksum verification in {@link FileSystemManifestRepository}.
 *
 * Covers:
 * <ul>
 *   <li>Save → load → parses correctly → checksum OK (happy path)</li>
 *   <li>No temp file remains after successful save</li>
 *   <li>Corrupting the committed manifest file → load → {@link ManifestIntegrityException}</li>
 *   <li>Removing the checksum trailer → load → {@link ManifestIntegrityException}</li>
 *   <li>Encryption descriptor persists and reads back the CRYPT boundary under the self-checksum</li>
 * </ul>
 */
class FileSystemManifestRepositoryAtomicWriteTest {

    @TempDir
    Path tempDir;

    private FileSystemManifestRepository repository() {
        return new FileSystemManifestRepository(tempDir.resolve("manifests"));
    }

    private FileSystemManifestRepository repository(
            ControlledAsynchronousFileChannel channel) {
        return new FileSystemManifestRepository(
            tempDir.resolve("manifests"),
            FileSystemWriteFaultInjector.disabled(),
            ignored -> channel);
    }

    // ─────────────────────────────────────────────────────
    //  Happy-path: save → load → checksum OK
    // ─────────────────────────────────────────────────────

    @Test
    void saveThenLoadRoundTripsManifestCorrectly() {
        FileSystemManifestRepository repo = repository();
        ObjectManifest manifest = sampleManifest();

        StepVerifier.create(repo.save(manifest)).verifyComplete();

        StepVerifier.create(repo.findBy(manifest.manifestId()))
                .assertNext(restored -> {
                    assertThat(restored.manifestId()).isEqualTo(manifest.manifestId());
                    assertThat(restored.objectId()).isEqualTo(manifest.objectId());
                    assertThat(restored.versionId()).isEqualTo(manifest.versionId());
                    assertThat(restored.storageClassId()).isEqualTo(manifest.storageClassId());
                    assertThat(restored.chunkCount()).isEqualTo(manifest.chunkCount());
                    assertThat(restored.totalOriginalSize()).isEqualTo(manifest.totalOriginalSize());
                })
                .verifyComplete();
    }

    @Test
    void saveWithPolicyIdentityRecordsAndReadsBackDeclaredIdentity() {
        // REQ-TRANSFORM-001: the committed manifest must record the declared policy identity
        // (policyId + version), not only the storage-class id and a derived configuration
        // fingerprint. Save with the declared identity and verify the serialized committed file
        // carries it and that read-back still verifies the manifest checksum (which covers it).
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        PolicyIdentity identity = PolicyIdentity.of("transform-compress-v1", "1");

        StepVerifier.create(writer.save(manifest, Optional.empty(), Optional.of(identity)))
                .verifyComplete();

        Path manifestFile = writer.manifestsRoot().resolve(
                manifest.manifestId().value() + ".properties");
        String content;
        try {
            content = Files.readString(manifestFile);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException("Failed to read committed manifest", e);
        }
        assertThat(content).contains("policyId=transform-compress-v1");
        assertThat(content).contains("policyVersion=1");

        // Read-back: the manifest parses and its self-checksum (covering the identity properties)
        // verifies, so the declared identity round-trips with integrity.
        FileSystemManifestRepository reader = repository();
        StepVerifier.create(reader.findBy(manifest.manifestId()))
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    void saveWithCompressionDescriptorPersistsAndReadsBackCommittedBoundary() {
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        FramedCompressionDescriptor descriptor = new FramedCompressionDescriptor(
                CompressionAlgorithm.GZIP,
                6,
                65536L,
                4194304L,
                4194304L,
                1048576L,
                ContentHash.of(ChecksumAlgorithm.SHA256, "decoded-hash"),
                ContentHash.of(ChecksumAlgorithm.SHA256, "encoded-hash"),
                64);

        StepVerifier.create(writer.save(manifest, Optional.of(descriptor))).verifyComplete();

        FileSystemManifestRepository reader = repository();
        StepVerifier.create(reader.findCompressionDescriptor(manifest.manifestId()))
                .assertNext(restored -> {
                    assertThat(restored).isPresent();
                    FramedCompressionDescriptor actual = restored.orElseThrow();
                    assertThat(actual.algorithm()).isEqualTo(CompressionAlgorithm.GZIP);
                    assertThat(actual.level()).isEqualTo(6);
                    assertThat(actual.frameDecodedLimit()).isEqualTo(65536L);
                    assertThat(actual.maxExpansionBytes()).isEqualTo(4194304L);
                    assertThat(actual.decodedLength()).isEqualTo(4194304L);
                    assertThat(actual.encodedLength()).isEqualTo(1048576L);
                    assertThat(actual.decodedChecksum().value()).isEqualTo("decoded-hash");
                    assertThat(actual.encodedChecksum().value()).isEqualTo("encoded-hash");
                    assertThat(actual.frameCount()).isEqualTo(64);
                })
                .verifyComplete();
    }

    @Test
    void saveWithEncryptionDescriptorPersistsAndReadsBackCommittedBoundary() {
        // REQ-TRANSFORM-001 CRYPT (RQR-S2-006): the committed manifest must persist and
        // read back the non-secret CRYPT encryption descriptor (keyId, generation, algorithm
        // AES_GCM, envelopeVersion, tagSize, framing, lengths, frame count, checksums) under
        // the manifest self-checksum. Reads invert CRYPT from this committed record, never
        // the current catalog, so a lossless read-back is the persistence boundary.
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        EncryptionDescriptor descriptor = new EncryptionDescriptor(
                "crypt-key-001",
                1,
                "AES_GCM",
                1,
                128,
                "MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix",
                "envelopeVersion=1;algorithm=AES_GCM;tagSize=128;object=test-bucket/test-key;"
                    + "storageClass=STANDARD;unit=whole-object;keyId=crypt-key-001",
                65536L,
                4194304L,
                4196864L,
                ContentHash.of(ChecksumAlgorithm.SHA256,
                    "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45"),
                ContentHash.of(ChecksumAlgorithm.SHA256,
                    "dfaab68f3d4438b12e2a29d700450f7e2a15806b825457adc84f6fb974e38b38"),
                64);

        StepVerifier.create(writer.save(manifest, Optional.empty(), Optional.of(descriptor), Optional.empty()))
                .verifyComplete();

        // The committed properties file carries the full non-secret CRYPT descriptor and a
        // self-checksum trailer covering it.
        Path manifestFile = writer.manifestsRoot().resolve(
                manifest.manifestId().value() + ".properties");
        String content;
        try {
            content = Files.readString(manifestFile);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException("Failed to read committed manifest", e);
        }
        assertThat(content).contains("encryption.present=true");
        assertThat(content).contains("encryption.keyId=crypt-key-001");
        assertThat(content).contains("encryption.generation=1");
        assertThat(content).contains("encryption.algorithm=AES_GCM");
        assertThat(content).contains("encryption.envelopeVersion=1");
        assertThat(content).contains("encryption.tagSize=128");
        assertThat(content).contains("encryption.framing=MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix");
        assertThat(content).contains("manifest.checksum=");

        // Read-back under the manifest self-checksum: the parsed manifest and the CRYPT
        // descriptor both verify the committed file, so the descriptor round-trips losslessly.
        FileSystemManifestRepository reader = repository();
        StepVerifier.create(reader.findEncryptionDescriptor(manifest.manifestId()))
                .assertNext(restored -> {
                    assertThat(restored).isPresent();
                    EncryptionDescriptor actual = restored.orElseThrow();
                    assertThat(actual.keyId()).isEqualTo("crypt-key-001");
                    assertThat(actual.generation()).isEqualTo(1);
                    assertThat(actual.algorithm()).isEqualTo("AES_GCM");
                    assertThat(actual.envelopeVersion()).isEqualTo(1);
                    assertThat(actual.tagSize()).isEqualTo(128);
                    assertThat(actual.framing()).isEqualTo(
                        "MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix");
                    assertThat(actual.binding()).contains("keyId=crypt-key-001");
                    assertThat(actual.frameDecodedLimit()).isEqualTo(65536L);
                    assertThat(actual.decodedLength()).isEqualTo(4194304L);
                    assertThat(actual.encodedLength()).isEqualTo(4196864L);
                    assertThat(actual.decodedChecksum().value()).isEqualTo(
                        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45");
                    assertThat(actual.encodedChecksum().value()).isEqualTo(
                        "dfaab68f3d4438b12e2a29d700450f7e2a15806b825457adc84f6fb974e38b38");
                    assertThat(actual.frameCount()).isEqualTo(64);
                })
                .verifyComplete();
        // The manifest self-checksum (covering the encryption properties) still verifies.
        StepVerifier.create(reader.findBy(manifest.manifestId()))
                .expectNextCount(1)
                .verifyComplete();
    }

    @Test
    void saveWithoutEncryptionDescriptorReturnsEmptyOnReadBack() {
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        StepVerifier.create(writer.save(manifest)).verifyComplete();

        FileSystemManifestRepository reader = repository();
        StepVerifier.create(reader.findEncryptionDescriptor(manifest.manifestId()))
                .assertNext(restored -> assertThat(restored).isEmpty())
                .verifyComplete();
    }

    @Test
    void saveWithoutCompressionDescriptorReturnsEmptyOnReadBack() {
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        StepVerifier.create(writer.save(manifest)).verifyComplete();

        FileSystemManifestRepository reader = repository();
        StepVerifier.create(reader.findCompressionDescriptor(manifest.manifestId()))
                .assertNext(restored -> assertThat(restored).isEmpty())
                .verifyComplete();
    }

    @Test
    void committedSnapshotRestoresManifestAndBothInverseDescriptorsFromOneVerifiedParse() {
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        FramedCompressionDescriptor compression = compressionDescriptor();
        EncryptionDescriptor encryption = encryptionDescriptor();
        writer.save(
            manifest,
            Optional.of(compression),
            Optional.of(encryption),
            Optional.empty()).block();
        FileSystemManifestRepository reader = repository();

        var first = reader.findCommittedSnapshot(manifest.manifestId()).block();
        var second = reader.findCommittedSnapshot(manifest.manifestId()).block();

        assertThat(first).isNotNull();
        assertThat(first.manifest().manifestId()).isEqualTo(manifest.manifestId());
        assertThat(first.compressionDescriptor()).contains(compression);
        assertThat(first.encryptionDescriptor()).contains(encryption);
        assertThat(second).isSameAs(first);
        assertThat(reader.cachedSnapshotCount()).isEqualTo(1);
    }

    @Test
    void repeatedVerifiedReadReusesTheBoundedParsedSnapshot() {
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        writer.save(manifest).block();
        FileSystemManifestRepository reader = repository();

        ObjectManifest first = reader.findBy(manifest.manifestId()).block();
        ObjectManifest second = reader.findBy(manifest.manifestId()).block();

        assertThat(first).isNotNull();
        assertThat(second).isSameAs(first);
        assertThat(reader.cachedSnapshotCount()).isEqualTo(1);
        assertThat(reader.cachedSnapshotCount())
            .isLessThanOrEqualTo(FileSystemManifestRepository.VERIFIED_MANIFEST_CACHE_SIZE);
    }

    @Test
    void cachedParseCannotHideADeletedManifestFile() throws IOException {
        FileSystemManifestRepository writer = repository();
        ObjectManifest manifest = sampleManifest();
        writer.save(manifest).block();
        FileSystemManifestRepository reader = repository();
        assertThat(reader.findBy(manifest.manifestId()).block()).isNotNull();
        Path manifestFile = tempDir.resolve("manifests")
            .resolve(manifest.manifestId().value() + ".properties");
        Files.delete(manifestFile);

        StepVerifier.create(reader.findBy(manifest.manifestId()))
            .expectError(java.util.NoSuchElementException.class)
            .verify();
    }

    @Test
    void savedManifestFileContainsChecksumTrailer() throws IOException {
        FileSystemManifestRepository repo = repository();
        ObjectManifest manifest = sampleManifest();

        repo.save(manifest).block();

        Path manifestFile = tempDir.resolve("manifests")
                .resolve(manifest.manifestId().value() + ".properties");
        String content = Files.readString(manifestFile);

        assertThat(content).contains("manifest.checksum=");
    }

    // ─────────────────────────────────────────────────────
    //  No temp files remain after successful save
    // ─────────────────────────────────────────────────────

    @Test
    void noTempFilesRemainAfterSuccessfulSave() throws IOException {
        FileSystemManifestRepository repo = repository();
        ObjectManifest manifest = sampleManifest();

        repo.save(manifest).block();

        List<Path> tempFiles;
        try (var stream = Files.list(tempDir.resolve("manifests"))) {
            tempFiles = stream
                    .filter(f -> f.getFileName().toString().contains(".tmp."))
                    .toList();
        }

        assertThat(tempFiles).isEmpty();
    }

    @Test
    void asynchronousManifestWriterReusesOneBufferAcrossPartialCompletions() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        FileSystemManifestRepository repo = repository(channel);
        byte[] content = "checksum-bearing-manifest".getBytes(StandardCharsets.UTF_8);

        StepVerifier.create(repo.writeTemporaryManifest(
                tempDir.resolve("manifests/partial.tmp"), content))
            .then(channel::awaitWriteStarted)
            .then(() -> channel.completeWrite(5))
            .then(() -> channel.completeWrite(7))
            .then(() -> channel.completeWrite(content.length - 12))
            .expectNext((long) content.length)
            .verifyComplete();

        assertThat(channel.writePositions()).containsExactly(0L, 5L, 12L);
        assertThat(channel.writeBuffers()).allMatch(
            buffer -> buffer == channel.writeBuffers().getFirst());
        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void asynchronousManifestCancellationClosesTheInFlightChannel() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        FileSystemManifestRepository repo = repository(channel);

        StepVerifier.create(repo.writeTemporaryManifest(
                tempDir.resolve("manifests/cancel.tmp"), new byte[32]))
            .then(channel::awaitWriteStarted)
            .thenCancel()
            .verify();

        assertThat(channel.isOpen()).isFalse();
    }

    @Test
    void asynchronousManifestFailureClosesTheChannel() {
        ControlledAsynchronousFileChannel channel = new ControlledAsynchronousFileChannel();
        FileSystemManifestRepository repo = repository(channel);

        StepVerifier.create(repo.writeTemporaryManifest(
                tempDir.resolve("manifests/failure.tmp"), new byte[32]))
            .then(channel::awaitWriteStarted)
            .then(channel::failWrite)
            .expectError(AsynchronousCloseException.class)
            .verify();

        assertThat(channel.isOpen()).isFalse();
    }

    // ─────────────────────────────────────────────────────
    //  Corruption detection
    // ─────────────────────────────────────────────────────

    @Test
    void corruptingManifestBytesThrowsManifestIntegrityException() throws IOException {
        FileSystemManifestRepository repo = repository();
        ObjectManifest manifest = sampleManifest();

        repo.save(manifest).block();

        Path manifestFile = tempDir.resolve("manifests")
                .resolve(manifest.manifestId().value() + ".properties");

        // Read original content and corrupt it by prepending garbage
        String original = Files.readString(manifestFile);
        Files.writeString(manifestFile, "CORRUPTED_PREFIX\n" + original);

        StepVerifier.create(repo.findBy(manifest.manifestId()))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(ManifestIntegrityException.class);
                    assertThat(error.getMessage()).contains(manifest.manifestId().value().toString());
                })
                .verify();
    }

    @Test
    void removingChecksumTrailerThrowsManifestIntegrityException() throws IOException {
        FileSystemManifestRepository repo = repository();
        ObjectManifest manifest = sampleManifest();

        repo.save(manifest).block();

        Path manifestFile = tempDir.resolve("manifests")
                .resolve(manifest.manifestId().value() + ".properties");

        // Strip the manifest.checksum= trailer line
        String original = Files.readString(manifestFile);
        int idx = original.lastIndexOf("\nmanifest.checksum=");
        String stripped = original.substring(0, idx + 1); // keep the \n before it
        Files.writeString(manifestFile, stripped);

        StepVerifier.create(repo.findBy(manifest.manifestId()))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(ManifestIntegrityException.class);
                    assertThat(error.getMessage()).contains("checksum trailer missing");
                })
                .verify();
    }

    @Test
    void partialManifestContentChecksumMismatch() throws IOException {
        FileSystemManifestRepository repo = repository();
        ObjectManifest manifest = sampleManifest();

        repo.save(manifest).block();

        Path manifestFile = tempDir.resolve("manifests")
                .resolve(manifest.manifestId().value() + ".properties");

        // Inject a valid-looking but wrong checksum (flip a hex digit)
        String original = Files.readString(manifestFile);
        int idx = original.lastIndexOf("\nmanifest.checksum=");
        String trailer = original.substring(idx + 1);
        // Corrupt the last character of the hex checksum
        String corruptedTrailer = trailer.substring(0, trailer.length() - 2)
                + "xx\n"; // replace last hex digits with 'xx'
        Files.writeString(manifestFile, original.substring(0, idx + 1) + corruptedTrailer);

        StepVerifier.create(repo.findBy(manifest.manifestId()))
                .expectErrorSatisfies(error -> {
                    assertThat(error).isInstanceOf(ManifestIntegrityException.class);
                    assertThat(error.getMessage()).contains("checksum mismatch");
                })
                .verify();
    }

    // ─────────────────────────────────────────────────────
    //  buildContentWithChecksum helper test
    // ─────────────────────────────────────────────────────

    @Test
    void buildContentWithChecksumAppendsVerifiableTrailer() {
        String serialized = "#comment\nkey=value\n";
        String withChecksum = FileSystemManifestRepository.buildContentWithChecksum(serialized);

        assertThat(withChecksum).contains("manifest.checksum=");

        int idx = withChecksum.lastIndexOf("\nmanifest.checksum=");
        assertThat(idx).isGreaterThan(0);

        String contentForVerification = withChecksum.substring(0, idx + 1);
        String checksumLine = withChecksum.substring(idx + 1);
        String storedHex = checksumLine.substring("manifest.checksum=".length()).trim();
        String computedHex = FileSystemManifestRepository.sha256Hex(contentForVerification);

        assertThat(storedHex).isEqualTo(computedHex);
    }

    // ─────────────────────────────────────────────────────
    //  Fixtures
    // ─────────────────────────────────────────────────────

    private FramedCompressionDescriptor compressionDescriptor() {
        return new FramedCompressionDescriptor(
            CompressionAlgorithm.GZIP,
            6,
            65536L,
            4194304L,
            4194304L,
            1048576L,
            ContentHash.of(ChecksumAlgorithm.SHA256, "decoded-hash"),
            ContentHash.of(ChecksumAlgorithm.SHA256, "encoded-hash"),
            64);
    }

    private EncryptionDescriptor encryptionDescriptor() {
        return new EncryptionDescriptor(
            "crypt-key-001",
            1,
            "AES_GCM",
            1,
            128,
            "MAGCRYP1|nonce(12)|ciphertext-and-tag;uint32-BE-length-prefix",
            "envelopeVersion=1;algorithm=AES_GCM;tagSize=128;object=test-bucket/test-key;"
                + "storageClass=STANDARD;unit=whole-object;keyId=crypt-key-001",
            65536L,
            4194304L,
            4196864L,
            ContentHash.of(ChecksumAlgorithm.SHA256,
                "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45"),
            ContentHash.of(ChecksumAlgorithm.SHA256,
                "dfaab68f3d4438b12e2a29d700450f7e2a15806b825457adc84f6fb974e38b38"),
            64);
    }

    private ObjectManifest sampleManifest() {
        BucketRef bucketRef = BucketRef.of(BucketId.of("test-bucket"), "test-bucket");
        StorageClassId storageClassId = StorageClassId.of("STANDARD");
        EffectiveStoragePolicy policy = EffectiveStoragePolicy.of(
                storageClassId, bucketRef, Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), ReplicationConfig.of(1));
        VirtualDevice device = new VirtualDevice.BucketDevice(bucketRef, policy);
        DeviceConfigurationHash deviceHash = DeviceConfigurationHash.of("device-hash-abc123");

        ContentHash contentHash = ContentHash.of(ChecksumAlgorithm.SHA256, "abc123def456");
        ChunkId chunkId = ChunkId.generate();
        StorageArtifactReferenceDescriptor chunk = new StorageArtifactReferenceDescriptor(
                chunkId,
                Fingerprint.of(FingerprintAlgorithm.SHA256, "fp-abc123"),
                42L,
                42L,
                List.of(StepChecksumDescriptor.of(StepId.STORE, contentHash, contentHash)),
                contentHash,
                List.of(NodeId.of("node-001")));

        UploadCompletionTrace uploadTrace = new UploadCompletionTrace(
                UploadMode.SINGLE_OBJECT,
                Optional.empty(),
                ContentHash.of(ChecksumAlgorithm.SHA256, "consolidated-hash"),
                true,
                42L,
                true,
                Optional.empty());

        return new ObjectManifest(
                ManifestId.generate(),
                ObjectId.of("test-bucket/test-key"),
                VersionId.of("version-1"),
                storageClassId,
                device,
                deviceHash,
                uploadTrace,
                policyDecisions(),
                1,
                42L,
                42L,
                List.of(chunk));
    }

    private List<PolicyDecision> policyDecisions() {
        return List.of(
                PolicyDecision.of(StepId.DEDUP, PolicyDecisionStatus.DISABLED,
                        PolicyDecisionReason.of("DISABLED", "DISABLED")),
                PolicyDecision.of(StepId.COMPRESS, PolicyDecisionStatus.DISABLED,
                        PolicyDecisionReason.of("DISABLED", "DISABLED")),
                PolicyDecision.of(StepId.CRYPT, PolicyDecisionStatus.DISABLED,
                        PolicyDecisionReason.of("DISABLED", "DISABLED")),
                PolicyDecision.of(StepId.ERASURE_CODING, PolicyDecisionStatus.DISABLED,
                        PolicyDecisionReason.of("DISABLED", "DISABLED")),
                PolicyDecision.of(StepId.REPLICATION, PolicyDecisionStatus.ENABLED,
                        PolicyDecisionReason.of("ENABLED", "ENABLED")),
                PolicyDecision.of(StepId.STORE, PolicyDecisionStatus.ENABLED,
                        PolicyDecisionReason.of("ENABLED", "ENABLED")));
    }

    private static final class ControlledAsynchronousFileChannel
            extends AsynchronousFileChannel {

        private final AtomicBoolean open = new AtomicBoolean(true);
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final AtomicReference<IntConsumer> pendingCompletion = new AtomicReference<>();
        private final AtomicReference<Runnable> pendingFailure = new AtomicReference<>();
        private final List<ByteBuffer> writeBuffers = new ArrayList<>();
        private final List<Long> writePositions = new ArrayList<>();

        @Override
        public <A> void write(
                ByteBuffer source,
                long position,
                A attachment,
                CompletionHandler<Integer, ? super A> handler) {
            if (!open.get()) {
                handler.failed(new AsynchronousCloseException(), attachment);
                return;
            }
            writeBuffers.add(source);
            writePositions.add(position);
            pendingCompletion.set(written -> {
                assertThat(written).isBetween(0, source.remaining());
                source.position(source.position() + written);
                handler.completed(written, attachment);
            });
            pendingFailure.set(() -> handler.failed(
                new AsynchronousCloseException(), attachment));
            writeStarted.countDown();
        }

        void awaitWriteStarted() {
            try {
                assertThat(writeStarted.await(5, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new AssertionError(
                    "Interrupted while awaiting controlled manifest write", interrupted);
            }
        }

        void completeWrite(int written) {
            IntConsumer completion = pendingCompletion.getAndSet(null);
            pendingFailure.set(null);
            assertThat(completion).isNotNull();
            completion.accept(written);
        }

        void failWrite() {
            pendingCompletion.set(null);
            Runnable failure = pendingFailure.getAndSet(null);
            assertThat(failure).isNotNull();
            failure.run();
        }

        List<ByteBuffer> writeBuffers() {
            return List.copyOf(writeBuffers);
        }

        List<Long> writePositions() {
            return List.copyOf(writePositions);
        }

        @Override
        public void close() {
            if (open.compareAndSet(true, false)) {
                pendingCompletion.set(null);
                Runnable failure = pendingFailure.getAndSet(null);
                if (failure != null) {
                    failure.run();
                }
            }
        }

        @Override
        public boolean isOpen() {
            return open.get();
        }

        @Override
        public long size() {
            throw new UnsupportedOperationException();
        }

        @Override
        public AsynchronousFileChannel truncate(long size) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void force(boolean metadata) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <A> void lock(
                long position,
                long size,
                boolean shared,
                A attachment,
                CompletionHandler<FileLock, ? super A> handler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<FileLock> lock(long position, long size, boolean shared) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <A> void read(
                ByteBuffer destination,
                long position,
                A attachment,
                CompletionHandler<Integer, ? super A> handler) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<Integer> read(ByteBuffer destination, long position) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Future<Integer> write(ByteBuffer source, long position) {
            throw new UnsupportedOperationException();
        }
    }
}
