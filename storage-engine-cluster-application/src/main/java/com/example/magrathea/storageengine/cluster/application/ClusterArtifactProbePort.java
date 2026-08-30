package com.example.magrathea.storageengine.cluster.application;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

/**
 * Bounded internal probe of one committed immutable artifact on its named node.
 * Implementations are infrastructure adapters; this is not a public object API.
 */
@FunctionalInterface
public interface ClusterArtifactProbePort {
    CompletionStage<LocalArtifactPort.ArtifactProbe> probe(
            ClusterMember target,
            String artifactId,
            long expectedLength,
            String expectedSha256,
            Duration deadline);
}
