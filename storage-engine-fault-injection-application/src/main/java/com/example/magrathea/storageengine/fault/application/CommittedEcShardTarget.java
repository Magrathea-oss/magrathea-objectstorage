package com.example.magrathea.storageengine.fault.application;

import java.util.Locale;

/** Exact transport-neutral identity of one authoritative schema-3 EC shard. */
public record CommittedEcShardTarget(
        String referenceIdentity,
        long referenceGeneration,
        long stripeIndex,
        int shardIndex,
        String artifactId,
        String nodeId,
        long storedLength,
        String sha256) implements Comparable<CommittedEcShardTarget> {

    public CommittedEcShardTarget {
        referenceIdentity = opaque(referenceIdentity, "reference identity", 96);
        if (referenceGeneration < 1) {
            throw invalid("reference generation must be positive");
        }
        if (stripeIndex < 0) throw invalid("stripe index must be non-negative");
        if (shardIndex < 0 || shardIndex > 5) {
            throw invalid("fixed EC 4+2 shard index must be between 0 and 5");
        }
        artifactId = opaque(artifactId, "artifact identity", 160);
        nodeId = opaque(nodeId, "node identity", 96);
        if (storedLength != 1024L * 1024) {
            throw invalid("fixed EC 4+2 shard length must be 1 MiB");
        }
        if (sha256 == null || !sha256.matches("[0-9a-f]{64}")) {
            throw invalid("lowercase committed shard SHA-256 is required");
        }
        sha256 = sha256.toLowerCase(Locale.ROOT);
    }

    public String canonicalIdentity() {
        return String.join("|", referenceIdentity, Long.toString(referenceGeneration),
                Long.toString(stripeIndex), Integer.toString(shardIndex), artifactId,
                nodeId, Long.toString(storedLength), sha256);
    }

    @Override
    public int compareTo(CommittedEcShardTarget other) {
        return canonicalIdentity().compareTo(other.canonicalIdentity());
    }

    static String opaque(String value, String field, int maximumLength) {
        if (value == null || value.length() > maximumLength
                || !value.matches("[A-Za-z0-9._:-]{1," + maximumLength + "}")) {
            throw invalid(field + " must be a bounded opaque identifier");
        }
        return value;
    }

    private static FaultInjectionException invalid(String message) {
        return new FaultInjectionException(FaultInjectionException.Code.INVALID_PLAN, message);
    }
}
