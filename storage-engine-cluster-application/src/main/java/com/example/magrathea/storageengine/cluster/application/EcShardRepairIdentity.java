package com.example.magrathea.storageengine.cluster.application;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;

/** Closed canonical repair-target identity for one committed fixed EC 4+2 shard. */
public record EcShardRepairIdentity(long stripeIndex, int shardIndex, String artifactId) {
    private static final String PREFIX = "EC_SHARD_V1:";

    public EcShardRepairIdentity {
        if (stripeIndex < 0) throw new IllegalArgumentException("stripe index must be non-negative");
        if (shardIndex < 0 || shardIndex >= EcShardReference.TOTAL_SHARDS) {
            throw new IllegalArgumentException("fixed EC 4+2 shard index must be between 0 and 5");
        }
        if (artifactId == null || artifactId.isBlank()) {
            throw new IllegalArgumentException("artifact ID is required");
        }
    }

    public static EcShardRepairIdentity from(EcShardReference shard) {
        Objects.requireNonNull(shard, "shard");
        return new EcShardRepairIdentity(
                shard.stripeIndex(), shard.shardIndex(), shard.artifactId());
    }

    /** Encodes kind, stripe, shard, and immutable artifact identity into existing repair state. */
    public String encodedTarget() {
        String artifact = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(artifactId.getBytes(StandardCharsets.UTF_8));
        return PREFIX + stripeIndex + ':' + shardIndex + ':' + artifact;
    }

    public static Optional<EcShardRepairIdentity> parse(String value) {
        if (value == null || !value.startsWith(PREFIX)) return Optional.empty();
        String[] fields = value.substring(PREFIX.length()).split(":", -1);
        if (fields.length != 3) throw new IllegalArgumentException("invalid EC shard repair identity");
        try {
            long stripe = Long.parseLong(fields[0]);
            int shard = Integer.parseInt(fields[1]);
            String artifact = new String(Base64.getUrlDecoder().decode(fields[2]),
                    StandardCharsets.UTF_8);
            return Optional.of(new EcShardRepairIdentity(stripe, shard, artifact));
        } catch (RuntimeException failure) {
            throw new IllegalArgumentException("invalid EC shard repair identity", failure);
        }
    }
}
