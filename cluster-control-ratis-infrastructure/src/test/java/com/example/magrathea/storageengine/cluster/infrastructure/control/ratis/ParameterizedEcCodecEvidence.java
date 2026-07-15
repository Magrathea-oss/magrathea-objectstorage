package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.EcPublicationProposal;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.cluster.application.ObjectReferenceGeneration;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.TreeMap;

/** Package-local codec access for version and compatibility acceptance evidence. */
public final class ParameterizedEcCodecEvidence {
    private ParameterizedEcCodecEvidence() { }

    public static int commandType(EcPublicationProposal proposal) {
        return Byte.toUnsignedInt(ControlPlaneCodec.publishEc(proposal)[0]);
    }

    public static int commandLength(EcPublicationProposal proposal) {
        return ControlPlaneCodec.publishEc(proposal).length;
    }

    public static boolean rejectsUnknownParameterizedCommandVersion(
            EcPublicationProposal proposal) {
        byte[] command = ControlPlaneCodec.publishEc(proposal);
        if (Byte.toUnsignedInt(command[0]) != 5) return false;
        command[4] = 2;
        try {
            ControlPlaneCodec.readCommand(command);
            return false;
        } catch (IllegalArgumentException expected) {
            return true;
        }
    }

    public static boolean preservesHistoricalFixedEc42Command(
            EcPublicationProposal proposal) {
        return Arrays.equals(ControlPlaneCodec.publishEc(proposal), historicalFixed(proposal));
    }

    public static ObjectReferenceGeneration referenceRoundTrip(
            ObjectReferenceGeneration reference) {
        return ControlPlaneCodec.decodeReference(ControlPlaneCodec.encode(reference));
    }

    public static boolean rejectsUnknownParameterizedReferenceVersion(
            ObjectReferenceGeneration reference) {
        String[] fields = ControlPlaneCodec.encode(reference).split("\\t", -1);
        byte[] shards = Base64.getUrlDecoder().decode(fields[12]);
        shards[3] = 2;
        fields[12] = Base64.getUrlEncoder().withoutPadding().encodeToString(shards);
        try {
            ControlPlaneCodec.decodeReference(String.join("\t", fields));
            return false;
        } catch (IllegalArgumentException expected) {
            return true;
        }
    }

    private static byte[] historicalFixed(EcPublicationProposal proposal) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeByte(3); out.writeUTF(proposal.bucket());
                out.writeUTF(proposal.objectKey()); out.writeLong(proposal.priorGeneration());
                out.writeUTF(proposal.operationId()); out.writeLong(proposal.objectLength());
                out.writeUTF(proposal.objectSha256()); out.writeUTF(proposal.topologyEpoch());
                out.writeUTF(proposal.policyEpoch()); out.writeInt(proposal.shards().size());
                for (EcShardReference shard : proposal.shards()) {
                    out.writeLong(shard.stripeIndex()); out.writeInt(shard.shardIndex());
                    out.writeBoolean(shard.parity()); out.writeLong(shard.stripeLogicalLength());
                    out.writeLong(shard.logicalDataLength()); out.writeUTF(shard.artifactId());
                    out.writeLong(shard.storedLength()); out.writeUTF(shard.sha256());
                    out.writeUTF(shard.location().toString());
                }
                out.writeUTF(proposal.metadata().storageClass());
                out.writeUTF(proposal.metadata().etag());
                out.writeLong(proposal.metadata().createdAt().toEpochMilli());
                writeMap(out, proposal.metadata().userMetadata());
                writeMap(out, proposal.metadata().objectTags());
            }
            return bytes.toByteArray();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    private static void writeMap(DataOutputStream out, Map<String, String> values)
            throws IOException {
        Map<String, String> sorted = new TreeMap<>(values);
        out.writeInt(sorted.size());
        for (Map.Entry<String, String> entry : sorted.entrySet()) {
            out.writeUTF(entry.getKey()); out.writeUTF(entry.getValue());
        }
    }
}
