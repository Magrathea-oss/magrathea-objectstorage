package com.example.magrathea.storageengine.fault.application;

/** Semantic boundary enabled by schema 2's early committed-shard subset. */
public enum FaultSemanticPoint {
    AFTER_EC_MANIFEST_COMMIT_BEFORE_SHARD_HEALTH_PROBE
}
