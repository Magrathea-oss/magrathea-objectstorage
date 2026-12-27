package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.ContentAddressIndex;
import com.example.magrathea.storageengine.application.port.DedupTransformedWindowRecipe;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.CompressionAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.DeviceConfigurationHash;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.StepChecksumDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Filesystem-backed content-address index.
 * Maps {@code (deviceHash, fingerprint) -> chunkId} for plain dedup windows and
 * {@code (workflowCompatibilityKey, fingerprint) -> DedupTransformedWindowRecipe} for
 * {@code DEDUP + COMPRESS/CRYPT/EC} windows ({@code REQ-TRANSFORM-008}, ADR 0135).
 */
public class FileSystemContentAddressIndex implements ContentAddressIndex {

    private final Path indexRoot;

    public FileSystemContentAddressIndex(Path indexRoot) {
        this.indexRoot = java.util.Objects.requireNonNull(indexRoot, "indexRoot must not be null");
        try {
            Files.createDirectories(indexRoot);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to create index root: " + indexRoot, e);
        }
    }

    @Override
    public Mono<Optional<StorageArtifactReferenceDescriptor>> find(
            DeviceConfigurationHash deviceHash, Fingerprint fingerprint) {
        return BlockingFileSystemOperation.fromCallable(() -> {
            Path entryPath = indexRoot
                    .resolve(deviceHash.value())
                    .resolve(fingerprint.value());
            if (Files.exists(entryPath)) {
                String chunkIdStr = Files.readString(entryPath).trim();
                ChunkId chunkId = ChunkId.of(UUID.fromString(chunkIdStr));
                return Optional.of(new StorageArtifactReferenceDescriptor(
                        StorageArtifactKind.DEDUP_CHUNK, chunkId, fingerprint, 0, 0,
                        List.of(),
                        ContentHash.of(ChecksumAlgorithm.SHA256, fingerprint.value()),
                        List.of()));
            }
            return Optional.empty();
        });
    }

    @Override
    public Mono<Void> record(
            DeviceConfigurationHash deviceHash, Fingerprint fingerprint, ChunkId chunkId) {
        return BlockingFileSystemOperation.fromRunnable(() -> {
            try {
                Path deviceDir = indexRoot.resolve(deviceHash.value());
                Files.createDirectories(deviceDir);
                Path entryPath = deviceDir.resolve(fingerprint.value());
                Files.writeString(entryPath, chunkId.value().toString(),
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to record content address entry", e);
            }
        });
    }

    @Override
    public Mono<Optional<DedupTransformedWindowRecipe>> findTransformedWindow(
            String workflowCompatibilityKey, Fingerprint fingerprint) {
        return BlockingFileSystemOperation.fromCallable(() -> {
            Path recipeFile = recipePath(workflowCompatibilityKey, fingerprint);
            if (!Files.isRegularFile(recipeFile)) {
                return Optional.empty();
            }
            Properties props = new Properties();
            props.load(new StringReader(Files.readString(recipeFile, StandardCharsets.UTF_8)));
            String storedWorkflow = props.getProperty("workflowCompatibilityKey", "");
            if (!workflowCompatibilityKey.equals(storedWorkflow)) {
                return Optional.empty();
            }
            long logicalLength = Long.parseLong(props.getProperty("logicalLength", "0"));
            Optional<FramedCompressionDescriptor> comp = readCompression(props, "");
            Optional<EncryptionDescriptor> enc = readEncryption(props, "");
            int count = Integer.parseInt(props.getProperty("artifactCount", "0"));
            if (count <= 0) {
                return Optional.empty();
            }
            List<StorageArtifactReferenceDescriptor> artifacts = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                String p = "artifact." + i + ".";
                StorageArtifactKind kind = StorageArtifactKind.valueOf(props.getProperty(p + "kind"));
                ChunkId chunkId = ChunkId.of(UUID.fromString(props.getProperty(p + "artifactId")));
                Fingerprint fp = Fingerprint.of(
                    FingerprintAlgorithm.valueOf(props.getProperty(p + "fingerprint.algorithm")),
                    props.getProperty(p + "fingerprint.value"));
                long orig = Long.parseLong(props.getProperty(p + "originalSize"));
                long stored = Long.parseLong(props.getProperty(p + "storedSize"));
                ContentHash finalHash = ContentHash.of(
                    ChecksumAlgorithm.valueOf(props.getProperty(p + "finalChecksum.algorithm")),
                    props.getProperty(p + "finalChecksum.value"));
                String locsRaw = props.getProperty(p + "locations", "");
                List<NodeId> locs = locsRaw.isBlank()
                    ? List.of()
                    : Arrays.stream(locsRaw.split(",")).filter(s -> !s.isBlank()).map(NodeId::of).toList();
                Optional<EcShardLayout> ecLayout = Boolean.parseBoolean(
                        props.getProperty(p + "ecLayout.present", "false"))
                    ? Optional.of(new EcShardLayout(
                        Long.parseLong(props.getProperty(p + "ecLayout.stripeIndex")),
                        Integer.parseInt(props.getProperty(p + "ecLayout.shardIndex")),
                        Integer.parseInt(props.getProperty(p + "ecLayout.dataBlocks")),
                        Integer.parseInt(props.getProperty(p + "ecLayout.parityBlocks")),
                        Boolean.parseBoolean(props.getProperty(p + "ecLayout.parity")),
                        Long.parseLong(props.getProperty(p + "ecLayout.stripeLogicalLength"))))
                    : Optional.empty();
                int stepCount = Integer.parseInt(props.getProperty(p + "stepChecksumCount", "0"));
                List<StepChecksumDescriptor> stepChecksums = new ArrayList<>(stepCount);
                for (int j = 0; j < stepCount; j++) {
                    String sp = p + "stepChecksum." + j + ".";
                    stepChecksums.add(StepChecksumDescriptor.of(
                        StepId.valueOf(props.getProperty(sp + "stepId")),
                        ContentHash.of(
                            ChecksumAlgorithm.valueOf(props.getProperty(sp + "input.algorithm")),
                            props.getProperty(sp + "input.value")),
                        ContentHash.of(
                            ChecksumAlgorithm.valueOf(props.getProperty(sp + "output.algorithm")),
                            props.getProperty(sp + "output.value"))));
                }
                artifacts.add(new StorageArtifactReferenceDescriptor(
                    kind, chunkId, fp, orig, stored, stepChecksums, finalHash, locs, ecLayout));
            }
            return Optional.of(new DedupTransformedWindowRecipe(
                workflowCompatibilityKey, fingerprint, logicalLength, artifacts, comp, enc));
        });
    }

    @Override
    public Mono<Void> recordTransformedWindow(DedupTransformedWindowRecipe recipe) {
        return BlockingFileSystemOperation.fromRunnable(() -> {
            try {
                Path target = recipePath(recipe.workflowCompatibilityKey(), recipe.plaintextFingerprint());
                Files.createDirectories(target.getParent());
                Properties props = new Properties();
                props.setProperty("workflowCompatibilityKey", recipe.workflowCompatibilityKey());
                props.setProperty("fingerprint.algorithm", recipe.plaintextFingerprint().algorithm().name());
                props.setProperty("fingerprint.value", recipe.plaintextFingerprint().value());
                props.setProperty("logicalLength", Long.toString(recipe.logicalLength()));
                writeCompression(props, "", recipe.compressionDescriptor());
                writeEncryption(props, "", recipe.encryptionDescriptor());
                props.setProperty("artifactCount", Integer.toString(recipe.artifacts().size()));
                for (int i = 0; i < recipe.artifacts().size(); i++) {
                    StorageArtifactReferenceDescriptor art = recipe.artifacts().get(i);
                    String p = "artifact." + i + ".";
                    props.setProperty(p + "kind", art.artifactKind().name());
                    props.setProperty(p + "artifactId", art.chunkId().value().toString());
                    props.setProperty(p + "fingerprint.algorithm", art.fingerprint().algorithm().name());
                    props.setProperty(p + "fingerprint.value", art.fingerprint().value());
                    props.setProperty(p + "originalSize", Long.toString(art.originalSize()));
                    props.setProperty(p + "storedSize", Long.toString(art.storedSize()));
                    props.setProperty(p + "finalChecksum.algorithm", art.finalChecksum().algorithm().name());
                    props.setProperty(p + "finalChecksum.value", art.finalChecksum().value());
                    props.setProperty(p + "locations",
                        art.locations().stream().map(NodeId::value).collect(Collectors.joining(",")));
                    props.setProperty(p + "ecLayout.present", Boolean.toString(art.ecShardLayout().isPresent()));
                    art.ecShardLayout().ifPresent(ec -> {
                        props.setProperty(p + "ecLayout.stripeIndex", Long.toString(ec.stripeIndex()));
                        props.setProperty(p + "ecLayout.shardIndex", Integer.toString(ec.shardIndex()));
                        props.setProperty(p + "ecLayout.dataBlocks", Integer.toString(ec.dataBlocks()));
                        props.setProperty(p + "ecLayout.parityBlocks", Integer.toString(ec.parityBlocks()));
                        props.setProperty(p + "ecLayout.parity", Boolean.toString(ec.parity()));
                        props.setProperty(p + "ecLayout.stripeLogicalLength", Long.toString(ec.stripeLogicalLength()));
                    });
                    props.setProperty(p + "stepChecksumCount", Integer.toString(art.stepChecksums().size()));
                    for (int j = 0; j < art.stepChecksums().size(); j++) {
                        StepChecksumDescriptor sc = art.stepChecksums().get(j);
                        String sp = p + "stepChecksum." + j + ".";
                        props.setProperty(sp + "stepId", sc.stepId().name());
                        props.setProperty(sp + "input.algorithm", sc.inputChecksum().algorithm().name());
                        props.setProperty(sp + "input.value", sc.inputChecksum().value());
                        props.setProperty(sp + "output.algorithm", sc.outputChecksum().algorithm().name());
                        props.setProperty(sp + "output.value", sc.outputChecksum().value());
                    }
                }
                Path temp = target.resolveSibling(target.getFileName() + ".tmp." + UUID.randomUUID());
                try {
                    Files.writeString(temp, DeterministicProperties.serialize(props), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                    Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
                } finally {
                    Files.deleteIfExists(temp);
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to record transformed window recipe", e);
            }
        });
    }

    private Path recipePath(String workflowCompatibilityKey, Fingerprint fingerprint) {
        String workflowHash = sha256Hex(workflowCompatibilityKey);
        return indexRoot.resolve("recipes").resolve(workflowHash).resolve(fingerprint.value() + ".properties");
    }

    static void writeCompression(
            Properties props, String prefix, Optional<FramedCompressionDescriptor> comp) {
        comp.ifPresent(d -> {
            props.setProperty(prefix + "compression.present", "true");
            props.setProperty(prefix + "compression.algorithm", d.algorithm().name());
            props.setProperty(prefix + "compression.level", Integer.toString(d.level()));
            props.setProperty(prefix + "compression.frameDecodedLimit", Long.toString(d.frameDecodedLimit()));
            props.setProperty(prefix + "compression.maxExpansionBytes", Long.toString(d.maxExpansionBytes()));
            props.setProperty(prefix + "compression.decodedLength", Long.toString(d.decodedLength()));
            props.setProperty(prefix + "compression.encodedLength", Long.toString(d.encodedLength()));
            props.setProperty(prefix + "compression.decodedChecksum.algorithm", d.decodedChecksum().algorithm().name());
            props.setProperty(prefix + "compression.decodedChecksum.value", d.decodedChecksum().value());
            props.setProperty(prefix + "compression.encodedChecksum.algorithm", d.encodedChecksum().algorithm().name());
            props.setProperty(prefix + "compression.encodedChecksum.value", d.encodedChecksum().value());
            props.setProperty(prefix + "compression.frameCount", Integer.toString(d.frameCount()));
        });
    }

    static Optional<FramedCompressionDescriptor> readCompression(Properties props, String prefix) {
        if (!Boolean.parseBoolean(props.getProperty(prefix + "compression.present", "false"))) {
            return Optional.empty();
        }
        return Optional.of(new FramedCompressionDescriptor(
            CompressionAlgorithm.valueOf(props.getProperty(prefix + "compression.algorithm")),
            Integer.parseInt(props.getProperty(prefix + "compression.level")),
            Long.parseLong(props.getProperty(prefix + "compression.frameDecodedLimit")),
            Long.parseLong(props.getProperty(prefix + "compression.maxExpansionBytes")),
            Long.parseLong(props.getProperty(prefix + "compression.decodedLength")),
            Long.parseLong(props.getProperty(prefix + "compression.encodedLength")),
            ContentHash.of(
                ChecksumAlgorithm.valueOf(props.getProperty(prefix + "compression.decodedChecksum.algorithm")),
                props.getProperty(prefix + "compression.decodedChecksum.value")),
            ContentHash.of(
                ChecksumAlgorithm.valueOf(props.getProperty(prefix + "compression.encodedChecksum.algorithm")),
                props.getProperty(prefix + "compression.encodedChecksum.value")),
            Integer.parseInt(props.getProperty(prefix + "compression.frameCount"))));
    }

    static void writeEncryption(
            Properties props, String prefix, Optional<EncryptionDescriptor> enc) {
        enc.ifPresent(d -> {
            props.setProperty(prefix + "encryption.present", "true");
            props.setProperty(prefix + "encryption.keyId", d.keyId());
            props.setProperty(prefix + "encryption.generation", Integer.toString(d.generation()));
            props.setProperty(prefix + "encryption.algorithm", d.algorithm());
            props.setProperty(prefix + "encryption.envelopeVersion", Integer.toString(d.envelopeVersion()));
            props.setProperty(prefix + "encryption.tagSize", Integer.toString(d.tagSize()));
            props.setProperty(prefix + "encryption.framing", d.framing());
            props.setProperty(prefix + "encryption.binding", d.binding());
            props.setProperty(prefix + "encryption.frameDecodedLimit", Long.toString(d.frameDecodedLimit()));
            props.setProperty(prefix + "encryption.decodedLength", Long.toString(d.decodedLength()));
            props.setProperty(prefix + "encryption.encodedLength", Long.toString(d.encodedLength()));
            props.setProperty(prefix + "encryption.decodedChecksum.algorithm", d.decodedChecksum().algorithm().name());
            props.setProperty(prefix + "encryption.decodedChecksum.value", d.decodedChecksum().value());
            props.setProperty(prefix + "encryption.encodedChecksum.algorithm", d.encodedChecksum().algorithm().name());
            props.setProperty(prefix + "encryption.encodedChecksum.value", d.encodedChecksum().value());
            props.setProperty(prefix + "encryption.frameCount", Integer.toString(d.frameCount()));
        });
    }

    static Optional<EncryptionDescriptor> readEncryption(Properties props, String prefix) {
        if (!Boolean.parseBoolean(props.getProperty(prefix + "encryption.present", "false"))) {
            return Optional.empty();
        }
        return Optional.of(new EncryptionDescriptor(
            props.getProperty(prefix + "encryption.keyId"),
            Integer.parseInt(props.getProperty(prefix + "encryption.generation")),
            props.getProperty(prefix + "encryption.algorithm"),
            Integer.parseInt(props.getProperty(prefix + "encryption.envelopeVersion")),
            Integer.parseInt(props.getProperty(prefix + "encryption.tagSize")),
            props.getProperty(prefix + "encryption.framing"),
            props.getProperty(prefix + "encryption.binding"),
            Long.parseLong(props.getProperty(prefix + "encryption.frameDecodedLimit")),
            Long.parseLong(props.getProperty(prefix + "encryption.decodedLength")),
            Long.parseLong(props.getProperty(prefix + "encryption.encodedLength")),
            ContentHash.of(
                ChecksumAlgorithm.valueOf(props.getProperty(prefix + "encryption.decodedChecksum.algorithm")),
                props.getProperty(prefix + "encryption.decodedChecksum.value")),
            ContentHash.of(
                ChecksumAlgorithm.valueOf(props.getProperty(prefix + "encryption.encodedChecksum.algorithm")),
                props.getProperty(prefix + "encryption.encodedChecksum.value")),
            Integer.parseInt(props.getProperty(prefix + "encryption.frameCount"))));
    }

    private static String sha256Hex(String s) {
        try {
            return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }
}
