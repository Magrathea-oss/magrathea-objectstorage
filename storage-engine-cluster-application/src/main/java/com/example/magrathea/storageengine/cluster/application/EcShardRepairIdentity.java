package com.example.magrathea.storageengine.cluster.application;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;

/** Closed canonical repair-target identity for one committed geometry-bound EC shard. */
public record EcShardRepairIdentity(
        long stripeIndex,
        int shardIndex,
        int dataShards,
        int parityShards,
        String artifactId) {
    private static final String LEGACY_PREFIX = "EC_SHARD_V1:";
    private static final String GEOMETRY_PREFIX = "EC_SHARD_V2:";

    public EcShardRepairIdentity {
        ClusterEcGeometry geometry = ClusterEcGeometry.of(dataShards, parityShards);
        if (stripeIndex < 0) throw new IllegalArgumentException("stripe index must be non-negative");
        if (shardIndex < 0 || shardIndex >= geometry.totalShards()) {
            throw new IllegalArgumentException("shard index is outside " + geometry.identity());
        }
        if (artifactId == null || artifactId.isBlank()) {
            throw new IllegalArgumentException("artifact ID is required");
        }
    }

    /** Compatibility constructor retaining the historical fixed EC 4+2 identity. */
    public EcShardRepairIdentity(long stripeIndex, int shardIndex, String artifactId) {
        this(stripeIndex, shardIndex, EcShardReference.DATA_SHARDS,
                EcShardReference.PARITY_SHARDS, artifactId);
    }

    public static EcShardRepairIdentity from(EcShardReference shard) {
        Objects.requireNonNull(shard, "shard");
        return new EcShardRepairIdentity(shard.stripeIndex(), shard.shardIndex(),
                shard.dataShards(), shard.parityShards(), shard.artifactId());
    }

    public ClusterEcGeometry geometry() {
        return ClusterEcGeometry.of(dataShards, parityShards);
    }

    /** Preserves V1 for fixed 4+2 and uses V2 when exact geometry must be explicit. */
    public String encodedTarget() {
        String artifact = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(artifactId.getBytes(StandardCharsets.UTF_8));
        if (geometry().fixedEc42()) {
            return LEGACY_PREFIX + stripeIndex + ':' + shardIndex + ':' + artifact;
        }
        return GEOMETRY_PREFIX + dataShards + ':' + parityShards + ':'
                + stripeIndex + ':' + shardIndex + ':' + artifact;
    }

    public static Optional<EcShardRepairIdentity> parse(String value) {
        if (value == null) return Optional.empty();
        if (value.startsWith(LEGACY_PREFIX)) {
            return Optional.of(parseLegacy(value.substring(LEGACY_PREFIX.length())));
        }
        if (value.startsWith(GEOMETRY_PREFIX)) {
            return Optional.of(parseGeometry(value.substring(GEOMETRY_PREFIX.length())));
        }
        return Optional.empty();
    }

    private static EcShardRepairIdentity parseLegacy(String value) {
        String[] fields = value.split(":", -1);
        if (fields.length != 3) throw invalid(null);
        try {
            return new EcShardRepairIdentity(Long.parseLong(fields[0]),
                    Integer.parseInt(fields[1]), decodeArtifact(fields[2]));
        } catch (RuntimeException failure) {
            throw invalid(failure);
        }
    }

    private static EcShardRepairIdentity parseGeometry(String value) {
        String[] fields = value.split(":", -1);
        if (fields.length != 5) throw invalid(null);
        try {
            return new EcShardRepairIdentity(Long.parseLong(fields[2]),
                    Integer.parseInt(fields[3]), Integer.parseInt(fields[0]),
                    Integer.parseInt(fields[1]), decodeArtifact(fields[4]));
        } catch (RuntimeException failure) {
            throw invalid(failure);
        }
    }

    private static String decodeArtifact(String encoded) {
        return new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
    }

    private static IllegalArgumentException invalid(Throwable cause) {
        return cause == null
                ? new IllegalArgumentException("invalid EC shard repair identity")
                : new IllegalArgumentException("invalid EC shard repair identity", cause);
    }
}
