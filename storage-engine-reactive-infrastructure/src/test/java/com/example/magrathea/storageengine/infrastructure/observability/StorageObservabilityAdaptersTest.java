package com.example.magrathea.storageengine.infrastructure.observability;

import com.example.magrathea.storageengine.application.observability.StorageSpan;
import com.example.magrathea.storageengine.application.pipeline.CompositeStorageEventPublisher;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventMeasurements;
import com.example.magrathea.storageengine.application.pipeline.StorageEventPublisher;
import com.example.magrathea.storageengine.application.pipeline.StorageOperation;
import com.example.magrathea.storageengine.infrastructure.observability.config.StorageEngineObservabilityConfig;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class StorageObservabilityAdaptersTest {

    @Test
    void successfulPipelineEventRecordsMetricsAndSafeTraceFields() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        InMemoryStorageSpanRecorder spanRecorder = new InMemoryStorageSpanRecorder();
        StorageEventPublisher publisher = new CompositeStorageEventPublisher(List.of(
                new MicrometerStorageEventListener(meterRegistry),
                new StorageTracingEventListener(spanRecorder)));

        publisher.publish(new StorageEvent.StageSucceeded(
                StorageOperation.WRITE,
                "corr-success",
                "chunk-persistence",
                Optional.of("customer-private-bucket"),
                Optional.of("private/path/customer-secret-object.bin"),
                Optional.of("manifest-123"),
                Instant.now(),
                Duration.ofMillis(42),
                StorageEventMeasurements.writeChunkStage(8192, 2, 1, 1))).block();

        assertThat(meterRegistry.counter(MicrometerStorageEventListener.BYTES,
                "operation", "put-object", "stage", "chunk-persistence", "backend", "filesystem",
                "outcome", "success", "direction", "write").count())
                .isEqualTo(8192.0);
        assertThat(meterRegistry.counter(MicrometerStorageEventListener.CHUNKS,
                "operation", "put-object", "stage", "chunk-persistence", "backend", "filesystem",
                "outcome", "success").count())
                .isEqualTo(2.0);
        assertThat(meterRegistry.counter(MicrometerStorageEventListener.DEDUP_HITS,
                "operation", "put-object", "stage", "chunk-persistence", "backend", "filesystem",
                "outcome", "success").count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.counter(MicrometerStorageEventListener.DEDUP_MISSES,
                "operation", "put-object", "stage", "chunk-persistence", "backend", "filesystem",
                "outcome", "success").count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.timer(MicrometerStorageEventListener.STAGE_DURATION,
                "operation", "put-object", "stage", "chunk-persistence", "backend", "filesystem",
                "outcome", "success").count())
                .isEqualTo(1);

        StorageSpan span = spanRecorder.spans().getFirst();
        assertThat(span.attributes())
                .containsEntry("correlation.id", "corr-success")
                .containsEntry("request.id", "corr-success")
                .containsEntry("operation", "put-object")
                .containsEntry("backend", "filesystem")
                .containsEntry("stage", "chunk-persistence")
                .containsKey("bucket.hash")
                .containsKey("object.key.hash")
                .containsEntry("manifest.id", "manifest-123")
                .containsEntry("duration.ms", "42");
        assertThat(span.attributes().values()).doesNotContain("customer-private-bucket");
        assertThat(span.attributes().values()).doesNotContain("private/path/customer-secret-object.bin");
    }

    @Test
    void repeatedEventsReuseLowCardinalityMeters() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        MicrometerStorageEventListener listener =
            new MicrometerStorageEventListener(meterRegistry);
        StorageEvent event = new StorageEvent.StageSucceeded(
            StorageOperation.WRITE,
            "corr-repeated",
            "chunk-persistence",
            Optional.of("private-bucket"),
            Optional.of("private-key"),
            Optional.of("manifest-repeated"),
            Instant.now(),
            Duration.ofMillis(2),
            StorageEventMeasurements.writeChunkStage(8192, 2, 1, 1));

        for (int count = 0; count < 100; count++) {
            listener.onEvent(event).block();
        }

        assertThat(listener.cachedTimerCount()).isEqualTo(1);
        assertThat(listener.cachedCounterCount()).isEqualTo(4);
        assertThat(meterRegistry.getMeters()).hasSize(5);
        assertThat(meterRegistry.timer(MicrometerStorageEventListener.STAGE_DURATION,
            "operation", "put-object", "stage", "chunk-persistence", "backend", "filesystem",
            "outcome", "success").count()).isEqualTo(100);
    }

    @Test
    void newMetricIdentitiesReuseFixedOverflowMetersAfterHardAdmissionBounds() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        MicrometerStorageEventListener listener =
                new MicrometerStorageEventListener(meterRegistry);

        for (int index = 0;
                index < MicrometerStorageEventListener.MAXIMUM_TIMER_IDENTITIES + 1;
                index++) {
            listener.onEvent(metricIdentityEvent("bounded-stage-" + index, index)).block();
        }

        var observation = listener.registryObservation();
        assertThat(observation.retainedTimerIdentities())
                .isEqualTo(MicrometerStorageEventListener.MAXIMUM_TIMER_IDENTITIES);
        assertThat(observation.retainedCounterIdentities())
                .isEqualTo(MicrometerStorageEventListener.MAXIMUM_COUNTER_IDENTITIES);
        assertThat(observation.overflowMeterCount()).isEqualTo(2);
        assertThat(observation.blockedIdentityOffers()).isEqualTo(2);
        assertThat(observation.retainedManagedMeters()).isEqualTo(514);
        assertThat(meterRegistry.getMeters()).hasSize(514);

        for (int index = 0; index < 100; index++) {
            listener.onEvent(metricIdentityEvent("overflow-stage-" + index, 1_000 + index)).block();
        }

        assertThat(listener.registryObservation().retainedManagedMeters()).isEqualTo(514);
        assertThat(listener.registryObservation().blockedIdentityOffers()).isEqualTo(202);
        assertThat(meterRegistry.getMeters()).hasSize(514);
    }

    @Test
    void concurrentMetricIdentityOffersCannotOvershootEitherHardBound() throws Exception {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        MicrometerStorageEventListener listener =
                new MicrometerStorageEventListener(meterRegistry);
        ExecutorService callers = Executors.newFixedThreadPool(16);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        try {
            for (int index = 0; index < 512; index++) {
                int sequence = index;
                futures.add(CompletableFuture.runAsync(() ->
                        listener.onEvent(metricIdentityEvent(
                                "concurrent-bounded-stage-" + sequence,
                                sequence)).block(), callers));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .get(10, TimeUnit.SECONDS);
        } finally {
            callers.shutdownNow();
            assertThat(callers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }

        var observation = listener.registryObservation();
        assertThat(observation.retainedTimerIdentities()).isEqualTo(256);
        assertThat(observation.retainedCounterIdentities()).isEqualTo(256);
        assertThat(observation.retainedManagedMeters()).isEqualTo(514);
        assertThat(observation.blockedIdentityOffers()).isEqualTo(512);
        assertThat(meterRegistry.getMeters()).hasSize(514);
    }

    @Test
    void absentSpanRecorderInstallsNoOpBeforeTraceFieldConstruction() {
        StorageEngineObservabilityConfig config = new StorageEngineObservabilityConfig();
        StaticListableBeanFactory empty = new StaticListableBeanFactory();
        var noRecorder = config.storageTracingEventListener(
            empty.getBeanProvider(com.example.magrathea.storageengine.application.observability.StorageSpanRecorder.class));
        assertThat(noRecorder).isNotInstanceOf(StorageTracingEventListener.class);

        InMemoryStorageSpanRecorder recorder = new InMemoryStorageSpanRecorder();
        StaticListableBeanFactory configured = new StaticListableBeanFactory();
        configured.addBean("storageSpanRecorder", recorder);
        var active = config.storageTracingEventListener(
            configured.getBeanProvider(com.example.magrathea.storageengine.application.observability.StorageSpanRecorder.class));
        assertThat(active).isInstanceOf(StorageTracingEventListener.class);
    }

    private static StorageEvent metricIdentityEvent(String stage, int sequence) {
        return new StorageEvent.StageSucceeded(
                StorageOperation.WRITE,
                "metric-correlation-" + sequence,
                stage,
                Optional.of("private-bucket"),
                Optional.of("private-key"),
                Optional.of("private-manifest"),
                Instant.now(),
                Duration.ofMillis(1),
                StorageEventMeasurements.manifestStage(1));
    }

    @Test
    void failedPipelineEventRecordsFailureMetricsWithoutLeakingSensitiveOutcome() {
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        InMemoryStorageSpanRecorder spanRecorder = new InMemoryStorageSpanRecorder();
        StorageEventPublisher publisher = new CompositeStorageEventPublisher(List.of(
                new MicrometerStorageEventListener(meterRegistry),
                new StorageTracingEventListener(spanRecorder)));

        publisher.publish(new StorageEvent.StageFailed(
                StorageOperation.WRITE,
                "corr-failure",
                "manifest-persistence",
                Optional.of("secret-bucket"),
                Optional.of("object-with-sensitive-metadata"),
                Optional.empty(),
                Instant.now(),
                Duration.ofMillis(5),
                "user-metadata=top-secret body=RAW-PAYLOAD",
                StorageEventMeasurements.failure())).block();

        assertThat(meterRegistry.counter(MicrometerStorageEventListener.FAILURES,
                "operation", "put-object", "stage", "manifest-persistence", "backend", "filesystem",
                "outcome", "failure", "failure.classification", "storage-io-failure").count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.timer(MicrometerStorageEventListener.STAGE_DURATION,
                "operation", "put-object", "stage", "manifest-persistence", "backend", "filesystem",
                "outcome", "failure", "failure.classification", "storage-io-failure").count())
                .isEqualTo(1);

        String tracePayload = spanRecorder.spans().toString();
        String meterPayload = meterRegistry.getMeters().stream()
                .map(meter -> meter.getId().toString())
                .toList()
                .toString();
        assertThat(tracePayload).doesNotContain("top-secret", "RAW-PAYLOAD", "secret-bucket",
                "object-with-sensitive-metadata");
        assertThat(meterPayload).doesNotContain("top-secret", "RAW-PAYLOAD", "secret-bucket",
                "object-with-sensitive-metadata");
    }
}
