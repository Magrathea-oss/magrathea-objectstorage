package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.*;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.MD5FileUtil;

import java.io.*;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;

/** Package-local codec and snapshot evidence for REQ-CLUSTER-038. */
public final class ParameterizedEcRetirementCodecEvidence {
    private ParameterizedEcRetirementCodecEvidence() { }

    public static byte[] commandBytes(EcCleanupCommands.Command command) {
        return ControlPlaneCodec.cleanup(command);
    }

    public static int commandType(EcCleanupCommands.Command command) {
        return Byte.toUnsignedInt(commandBytes(command)[0]);
    }

    public static int commandVersion(EcCleanupCommands.Command command) {
        return java.nio.ByteBuffer.wrap(commandBytes(command), 1, Integer.BYTES).getInt();
    }

    public static boolean roundTrips(EcCleanupCommands.Retire command) {
        Object decoded = ControlPlaneCodec.readCommand(commandBytes(command));
        try {
            Method value = decoded.getClass().getDeclaredMethod("command");
            value.setAccessible(true);
            return value.invoke(decoded).equals(command);
        } catch (ReflectiveOperationException unavailable) {
            return false;
        }
    }

    public static boolean fixedCommandBytesUnchanged(EcCleanupCommands.Retire command) {
        return Arrays.equals(commandBytes(command), historicalFixedCommand(command));
    }

    public static byte[] historicalFixedCommand(EcCleanupCommands.Retire command) {
        return write(out -> {
            out.writeByte(41); out.writeInt(1);
            out.writeUTF(command.commandId());
            out.writeUTF(command.jobId().value());
            writeInstant(out, command.occurredAt());
            writeFixedRetirement(out, command.retirement());
        });
    }

    public static boolean rejectsUnknownRetireVersion(EcCleanupCommands.Retire command) {
        byte[] bytes = commandBytes(command);
        bytes[4] = 3;
        return rejects(bytes);
    }

    public static boolean rejectsUnknownIdentityVersion(EcCleanupCommands.Retire command) {
        byte[] bytes = commandBytes(command);
        try (ByteArrayInputStream raw = new ByteArrayInputStream(bytes);
             DataInputStream in = new DataInputStream(raw)) {
            in.readUnsignedByte(); in.readInt(); in.readUTF(); in.readUTF();
            in.readLong(); in.readInt();
            int offset = bytes.length - raw.available();
            java.nio.ByteBuffer.wrap(bytes, offset, Integer.BYTES).putInt(3);
            return rejects(bytes);
        } catch (IOException failure) {
            return false;
        }
    }

    public static boolean rejectsContradictoryGeometry(
            EcCleanupCommands.Retire command) {
        byte[] bytes = commandBytes(command);
        try (ByteArrayInputStream raw = new ByteArrayInputStream(bytes);
             DataInputStream in = new DataInputStream(raw)) {
            in.readUnsignedByte(); in.readInt(); in.readUTF(); in.readUTF();
            in.readLong(); in.readInt(); in.readInt(); in.readUTF(); in.readUTF();
            in.readUTF(); in.readUTF(); in.readLong(); in.readUTF();
            int offset = bytes.length - raw.available();
            java.nio.ByteBuffer.wrap(bytes, offset, 2 * Integer.BYTES)
                    .putInt(4).putInt(3);
            return rejects(bytes);
        } catch (IOException failure) {
            return false;
        }
    }

    public static boolean rejectsTrailingData(EcCleanupCommands.Retire command) {
        byte[] original = commandBytes(command);
        byte[] bytes = Arrays.copyOf(original, original.length + 1);
        return rejects(bytes);
    }

    public static boolean rejectsVersion2Lifecycle(EcCleanupCommands.Command command) {
        byte[] bytes = commandBytes(command);
        bytes[4] = 2;
        return rejects(bytes);
    }

    public static boolean rejectsVersion2Queries(EcArtifactRetirementId jobId,
                                                  NodeIdentity target) {
        byte[] one = write(out -> {
            out.writeByte(51); out.writeInt(2); out.writeUTF(jobId.value());
        });
        byte[] many = write(out -> {
            out.writeByte(52); out.writeInt(2); out.writeUTF(target.toString());
            out.writeInt(0); writeInstant(out, Instant.EPOCH); out.writeInt(16);
        });
        return rejects(one) && rejects(many);
    }

    public static boolean rejectsUnknownEmbeddedVersion(EcCleanupJob job) {
        byte[] bytes = Base64.getUrlDecoder().decode(ControlPlaneCodec.encode(job));
        java.nio.ByteBuffer.wrap(bytes, 4, Integer.BYTES).putInt(3);
        String encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
        try {
            ControlPlaneCodec.decodeCleanupJob(encoded);
            return false;
        } catch (RuntimeException expected) {
            return true;
        }
    }

    public static int latestSnapshotVersion(Path root) {
        try (Stream<Path> paths = Files.walk(root)) {
            Path latest = paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("snapshot."))
                    .filter(path -> !path.getFileName().toString().endsWith(".md5"))
                    .max(Comparator.comparingLong(
                            ParameterizedEcRetirementCodecEvidence::snapshotIndex))
                    .orElseThrow();
            try (DataInputStream in = new DataInputStream(Files.newInputStream(latest))) {
                return in.readInt();
            }
        } catch (IOException failure) {
            throw new IllegalStateException("cannot inspect control snapshot", failure);
        }
    }

    public static boolean historicalSchemasReadable(
            MembershipSnapshot membership, Path root) {
        try {
            Files.createDirectories(root);
            for (int version = 1; version <= 4; version++) {
                Path snapshot = root.resolve("snapshot-schema-" + version);
                writeEmptySnapshot(snapshot, membership, version);
                loadSnapshot(membership, snapshot, version);
            }
            return true;
        } catch (ReflectiveOperationException | IOException failure) {
            return false;
        }
    }

    public static boolean rejectsMixedDuplicateSnapshot(
            MembershipSnapshot membership,
            ObjectReferenceGeneration replacement,
            EcCleanupJob first,
            EcCleanupJob conflicting,
            Path root) {
        try {
            Files.createDirectories(root);
            Path snapshot = root.resolve("snapshot-schema-5-conflicting-duplicates");
            try (DataOutputStream out = new DataOutputStream(
                    new BufferedOutputStream(Files.newOutputStream(snapshot)))) {
                out.writeInt(5); out.writeUTF(membership.topologyEpoch());
                out.writeUTF(membership.policyEpoch());
                out.writeInt(0); out.writeInt(1);
                out.writeUTF(ControlPlaneCodec.encode(replacement));
                out.writeInt(0); out.writeInt(0); out.writeInt(2);
                out.writeInt(EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
                ControlPlaneCodec.writeParameterizedCleanupJob(out, first);
                out.writeInt(EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION);
                ControlPlaneCodec.writeParameterizedCleanupJob(out, conflicting);
            }
            try {
                loadSnapshot(membership, snapshot, 5);
                return false;
            } catch (java.lang.reflect.InvocationTargetException expected) {
                return expected.getCause() instanceof IOException;
            }
        } catch (ReflectiveOperationException | IOException failure) {
            return false;
        }
    }

    public static boolean rejectsUnknownSnapshotSchema(
            MembershipSnapshot membership, Path root) {
        try {
            Files.createDirectories(root);
            Path snapshot = root.resolve("snapshot-schema-6");
            writeEmptySnapshot(snapshot, membership, 6);
            try {
                loadSnapshot(membership, snapshot, 6);
                return false;
            } catch (java.lang.reflect.InvocationTargetException expected) {
                return expected.getCause() instanceof IOException;
            }
        } catch (ReflectiveOperationException | IOException failure) {
            return false;
        }
    }

    private static void writeEmptySnapshot(
            Path snapshot, MembershipSnapshot membership, int version) throws IOException {
        try (DataOutputStream out = new DataOutputStream(
                new BufferedOutputStream(Files.newOutputStream(snapshot)))) {
            out.writeInt(version); out.writeUTF(membership.topologyEpoch());
            out.writeUTF(membership.policyEpoch());
            out.writeInt(0); out.writeInt(0);
            if (version >= 2) { out.writeInt(0); out.writeInt(0); }
            if (version >= 3) out.writeInt(0);
        }
    }

    private static void loadSnapshot(
            MembershipSnapshot membership, Path snapshot, int index)
            throws ReflectiveOperationException, IOException {
        ClusterControlStateMachine machine = new ClusterControlStateMachine(membership);
        Method load = ClusterControlStateMachine.class.getDeclaredMethod(
                "loadSnapshot", SingleFileSnapshotInfo.class);
        load.setAccessible(true);
        var digest = MD5FileUtil.computeAndSaveMd5ForFile(snapshot.toFile());
        load.invoke(machine, new SingleFileSnapshotInfo(
                new FileInfo(snapshot, digest), TermIndex.valueOf(1, index)));
    }

    private static void writeFixedRetirement(
            DataOutputStream out, EcArtifactRetirement retirement) throws IOException {
        out.writeUTF(retirement.retirementId().value()); out.writeUTF(retirement.bucket());
        out.writeUTF(retirement.objectKey()); out.writeLong(retirement.replacementGeneration());
        out.writeUTF(retirement.replacementOperationId());
        EcShardReference shard = retirement.retiredShard();
        out.writeLong(shard.stripeIndex()); out.writeInt(shard.shardIndex());
        out.writeBoolean(shard.parity()); out.writeLong(shard.stripeLogicalLength());
        out.writeLong(shard.logicalDataLength()); out.writeUTF(shard.artifactId());
        out.writeLong(shard.storedLength()); out.writeUTF(shard.sha256());
        out.writeUTF(shard.location().toString());
        out.writeUTF(retirement.topologyEpoch()); out.writeUTF(retirement.policyEpoch());
    }

    private static void writeInstant(DataOutputStream out, Instant value) throws IOException {
        out.writeLong(value.getEpochSecond()); out.writeInt(value.getNano());
    }

    private static boolean rejects(byte[] command) {
        try {
            ControlPlaneCodec.readCommand(command);
            return false;
        } catch (RuntimeException expected) {
            return true;
        }
    }

    private static long snapshotIndex(Path path) {
        String name = path.getFileName().toString();
        return Long.parseLong(name.substring(name.lastIndexOf('_') + 1));
    }

    private static byte[] write(IoWriter writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) { writer.write(out); }
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        }
    }

    @FunctionalInterface
    private interface IoWriter { void write(DataOutputStream out) throws IOException; }
}
