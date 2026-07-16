package com.example.magrathea.storageengine.cluster.application;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/** Canonical identity of one permanently retired EC artifact/location pair. */
public record EcArtifactRetirementId(String value)
        implements Comparable<EcArtifactRetirementId> {
    public static final int FIXED_IDENTITY_VERSION = 1;
    public static final int PARAMETERIZED_IDENTITY_VERSION = 2;

    public EcArtifactRetirementId {
        if (value == null || !value.matches("retired-ec-[0-9a-f]{64}")) {
            throw new IllegalArgumentException("canonical EC retirement ID is required");
        }
    }

    public static EcArtifactRetirementId canonical(
            String bucket, String objectKey, long replacementGeneration,
            EcShardReference retiredShard) {
        if (bucket == null || bucket.isBlank() || objectKey == null || objectKey.isBlank()
                || replacementGeneration < 1 || retiredShard == null) {
            throw new IllegalArgumentException("complete EC retirement identity is required");
        }
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                write(out, "EC_ARTIFACT_RETIREMENT");
                write(out, bucket);
                write(out, objectKey);
                out.writeLong(replacementGeneration);
                out.writeLong(retiredShard.stripeIndex());
                out.writeInt(retiredShard.shardIndex());
                write(out, retiredShard.artifactId());
                write(out, retiredShard.location().toString());
            }
            return new EcArtifactRetirementId("retired-ec-" + HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray())));
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    /**
     * Creates the geometry- and immutable-shard-bound identity required by
     * REQ-CLUSTER-038. Historical
     * {@link #canonical(String, String, long, EcShardReference)} bytes are
     * deliberately not routed through this method.
     */
    public static EcArtifactRetirementId canonicalParameterized(
            String bucket, String objectKey, long replacementGeneration,
            EcShardReference retiredShard) {
        if (bucket == null || bucket.isBlank() || objectKey == null || objectKey.isBlank()
                || replacementGeneration < 1 || retiredShard == null
                || retiredShard.fixedEc42()) {
            throw new IllegalArgumentException(
                    "complete parameterized EC retirement identity is required");
        }
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                write(out, "EC_ARTIFACT_RETIREMENT");
                write(out, Integer.toString(PARAMETERIZED_IDENTITY_VERSION));
                write(out, bucket);
                write(out, objectKey);
                write(out, Long.toString(replacementGeneration));
                write(out, Integer.toString(retiredShard.dataShards()));
                write(out, Integer.toString(retiredShard.parityShards()));
                write(out, Long.toString(retiredShard.stripeIndex()));
                write(out, Integer.toString(retiredShard.shardIndex()));
                write(out, Boolean.toString(retiredShard.parity()));
                write(out, Long.toString(retiredShard.stripeLogicalLength()));
                write(out, Long.toString(retiredShard.logicalDataLength()));
                write(out, retiredShard.artifactId());
                write(out, Long.toString(retiredShard.storedLength()));
                write(out, retiredShard.sha256());
                write(out, retiredShard.location().toString());
            }
            return new EcArtifactRetirementId("retired-ec-" + HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray())));
        } catch (IOException impossible) {
            throw new UncheckedIOException(impossible);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static void write(DataOutputStream out, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(encoded.length);
        out.write(encoded);
    }

    @Override public int compareTo(EcArtifactRetirementId other) {
        return value.compareTo(other.value);
    }
}
