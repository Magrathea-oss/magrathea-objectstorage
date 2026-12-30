package com.example.magrathea.storageengine.cluster.application;

import java.net.InetSocketAddress;
import java.util.Objects;

/** Transport-neutral fixed voter declaration with distinct control and replica-data endpoints. */
public record ClusterMember(
        String name,
        NodeIdentity identity,
        String host,
        int controlPort,
        String dataHost,
        int dataPort,
        String failureDomain,
        int capacityWeight) {

    public static final int DEFAULT_CAPACITY_WEIGHT = 100;

    public ClusterMember {
        if (name == null || name.isBlank()) throw new IllegalArgumentException("name is required");
        Objects.requireNonNull(identity, "identity");
        if (host == null || host.isBlank()) throw new IllegalArgumentException("host is required");
        if (controlPort < 1 || controlPort > 65535) throw new IllegalArgumentException("invalid control port");
        if (dataHost == null || dataHost.isBlank()) throw new IllegalArgumentException("data host is required");
        if (dataPort < 1 || dataPort > 65535) throw new IllegalArgumentException("invalid data port");
        if (failureDomain == null || failureDomain.isBlank()) {
            throw new IllegalArgumentException("failure domain is required");
        }
        if (capacityWeight <= 0) {
            throw new IllegalArgumentException("capacity weight must be positive");
        }
    }

    public ClusterMember(
            String name,
            NodeIdentity identity,
            String host,
            int controlPort,
            String dataHost,
            int dataPort,
            String failureDomain) {
        this(name, identity, host, controlPort, dataHost, dataPort, failureDomain, DEFAULT_CAPACITY_WEIGHT);
    }

    /** Preserves the fixed A/B/C bootstrap constructor and its 19801/19901 port convention. */
    public ClusterMember(String name, NodeIdentity identity, String host, int controlPort) {
        this(name, identity, host, controlPort, host, controlPort + 100, name, DEFAULT_CAPACITY_WEIGHT);
    }

    public ClusterMember withCapacityWeight(int newWeight) {
        return new ClusterMember(
            name, identity, host, controlPort, dataHost, dataPort, failureDomain, newWeight);
    }

    public InetSocketAddress controlAddress() {
        return new InetSocketAddress(host, controlPort);
    }

    public InetSocketAddress dataAddress() {
        return new InetSocketAddress(dataHost, dataPort);
    }
}
