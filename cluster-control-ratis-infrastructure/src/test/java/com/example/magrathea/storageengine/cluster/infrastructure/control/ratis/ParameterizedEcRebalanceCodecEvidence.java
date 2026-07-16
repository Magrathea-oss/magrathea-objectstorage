package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.*;
import org.apache.ratis.server.protocol.TermIndex;
import org.apache.ratis.server.storage.FileInfo;
import org.apache.ratis.statemachine.impl.SingleFileSnapshotInfo;
import org.apache.ratis.util.MD5FileUtil;

import java.io.*;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/** Package-local codec and snapshot access for REQ-CLUSTER-037 compatibility evidence. */
public final class ParameterizedEcRebalanceCodecEvidence {
    private ParameterizedEcRebalanceCodecEvidence() { }

    public static byte[] commandBytes(EcRebalanceProposal proposal) {
        return ControlPlaneCodec.rebalanceEc(proposal);
    }

    public static int commandType(EcRebalanceProposal proposal) {
        return Byte.toUnsignedInt(commandBytes(proposal)[0]);
    }

    public static int commandVersion(EcRebalanceProposal proposal) {
        byte[] command = commandBytes(proposal);
        return java.nio.ByteBuffer.wrap(command, 1, Integer.BYTES).getInt();
    }

    public static boolean completeReferencesRoundTrip(EcRebalanceProposal proposal) {
        Object decoded = ControlPlaneCodec.readCommand(commandBytes(proposal));
        try {
            Method observed = decoded.getClass().getDeclaredMethod("observedReference");
            Method target = decoded.getClass().getDeclaredMethod("targetShards");
            observed.setAccessible(true);
            target.setAccessible(true);
            return observed.invoke(decoded).equals(proposal.observedReference())
                    && target.invoke(decoded).equals(proposal.targetShards());
        } catch (ReflectiveOperationException unavailable) {
            return false;
        }
    }

    public static boolean rejectsUnknownVersion(EcRebalanceProposal proposal) {
        byte[] command = commandBytes(proposal);
        if (Byte.toUnsignedInt(command[0]) != 6) return false;
        command[4] = 2;
        try {
            ControlPlaneCodec.readCommand(command);
            return false;
        } catch (IllegalArgumentException expected) {
            return true;
        }
    }

    public static boolean preservesHistoricalFixedCommand(EcRebalanceProposal proposal) {
        return Arrays.equals(commandBytes(proposal), historicalFixedCommand(proposal));
    }

    public static boolean preservesHistoricalFixedReference(
            ObjectReferenceGeneration reference) {
        byte[] actual = ControlPlaneCodec.encode(reference).getBytes(StandardCharsets.UTF_8);
        return Arrays.equals(actual, historicalFixedReference(reference));
    }

    public static byte[] historicalFixedCommand(EcRebalanceProposal proposal) {
        return write(out -> {
            out.writeByte(4); out.writeUTF(proposal.bucket());
            out.writeUTF(proposal.objectKey()); out.writeLong(proposal.priorGeneration());
            out.writeUTF(proposal.operationId()); out.writeLong(proposal.objectLength());
            out.writeUTF(proposal.objectSha256()); out.writeUTF(proposal.topologyEpoch());
            out.writeUTF(proposal.policyEpoch()); out.writeInt(proposal.targetShards().size());
            for (EcShardReference shard : proposal.targetShards()) writeFixedShard(out, shard);
            writeMetadata(out, proposal.metadata());
        });
    }

    public static byte[] historicalFixedReference(ObjectReferenceGeneration reference) {
        String encoded = String.join("\t", reference.bucket(), reference.objectKey(),
                Long.toString(reference.generation()), reference.operationId(),
                reference.artifactId(), Long.toString(reference.length()), reference.sha256(),
                reference.topologyEpoch(), reference.policyEpoch(),
                reference.replicas().stream().sorted().map(NodeIdentity::toString)
                        .reduce((left, right) -> left + "," + right).orElse(""),
                encodeMetadata(reference.metadata()), reference.storageLayout().name(),
                encodeFixedShards(reference.ecShards()));
        return encoded.getBytes(StandardCharsets.UTF_8);
    }

    public static int referenceVersion(ObjectReferenceGeneration reference) {
        String[] fields = ControlPlaneCodec.encode(reference).split("\\t", -1);
        byte[] shards = Base64.getUrlDecoder().decode(fields[12]);
        return java.nio.ByteBuffer.wrap(shards).getInt();
    }

    public static ObjectReferenceGeneration referenceRoundTrip(
            ObjectReferenceGeneration reference) {
        return ControlPlaneCodec.decodeReference(ControlPlaneCodec.encode(reference));
    }

    public static boolean historicalSnapshotSchemasReadable(
            MembershipSnapshot membership, Path root) {
        try {
            Files.createDirectories(root);
            for (int version = 1; version <= 3; version++) {
                Path snapshot = root.resolve("snapshot-schema-" + version);
                try (DataOutputStream out = new DataOutputStream(
                        new BufferedOutputStream(Files.newOutputStream(snapshot)))) {
                    out.writeInt(version); out.writeUTF(membership.topologyEpoch());
                    out.writeUTF(membership.policyEpoch());
                    out.writeInt(0); out.writeInt(0);
                    if (version >= 2) { out.writeInt(0); out.writeInt(0); }
                    if (version >= 3) out.writeInt(0);
                }
                ClusterControlStateMachine machine = new ClusterControlStateMachine(membership);
                Method load = ClusterControlStateMachine.class.getDeclaredMethod(
                        "loadSnapshot", SingleFileSnapshotInfo.class);
                load.setAccessible(true);
                var digest = MD5FileUtil.computeAndSaveMd5ForFile(snapshot.toFile());
                load.invoke(machine, new SingleFileSnapshotInfo(
                        new FileInfo(snapshot, digest), TermIndex.valueOf(1, version)));
            }
            return true;
        } catch (ReflectiveOperationException | IOException failure) {
            return false;
        }
    }

    private static String encodeFixedShards(List<EcShardReference> shards) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(write(out -> {
            out.writeInt(shards.size());
            for (EcShardReference shard : shards) writeFixedShard(out, shard);
        }));
    }

    private static String encodeMetadata(ClusterObjectMetadata metadata) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(
                write(out -> writeMetadata(out, metadata)));
    }

    private static void writeFixedShard(DataOutputStream out, EcShardReference shard)
            throws IOException {
        out.writeLong(shard.stripeIndex()); out.writeInt(shard.shardIndex());
        out.writeBoolean(shard.parity()); out.writeLong(shard.stripeLogicalLength());
        out.writeLong(shard.logicalDataLength()); out.writeUTF(shard.artifactId());
        out.writeLong(shard.storedLength()); out.writeUTF(shard.sha256());
        out.writeUTF(shard.location().toString());
    }

    private static void writeMetadata(DataOutputStream out, ClusterObjectMetadata metadata)
            throws IOException {
        out.writeUTF(metadata.storageClass()); out.writeUTF(metadata.etag());
        out.writeLong(metadata.createdAt().toEpochMilli());
        writeMap(out, metadata.userMetadata()); writeMap(out, metadata.objectTags());
    }

    private static void writeMap(DataOutputStream out, Map<String, String> values)
            throws IOException {
        Map<String, String> sorted = new TreeMap<>(values);
        out.writeInt(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            out.writeUTF(entry.getKey()); out.writeUTF(entry.getValue());
        }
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
