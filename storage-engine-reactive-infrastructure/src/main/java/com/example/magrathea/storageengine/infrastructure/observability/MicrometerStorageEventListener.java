package com.example.magrathea.storageengine.infrastructure.observability;

import com.example.magrathea.storageengine.application.observability.StorageObservabilityFields;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventListener;
import com.example.magrathea.storageengine.application.pipeline.StorageEventMeasurements;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

public final class MicrometerStorageEventListener implements StorageEventListener {

    public static final String STAGE_DURATION = "magrathea.storage.pipeline.stage.duration";
    public static final String FAILURES = "magrathea.storage.pipeline.failures";
    public static final String BYTES = "magrathea.storage.pipeline.bytes";
    public static final String CHUNKS = "magrathea.storage.pipeline.chunks";
    public static final String MANIFESTS = "magrathea.storage.pipeline.manifests";
    public static final String DEDUP_HITS = "magrathea.storage.pipeline.dedup.hits";
    public static final String DEDUP_MISSES = "magrathea.storage.pipeline.dedup.misses";
    public static final String RECOVERY_FINDINGS = "magrathea.storage.recovery.findings";
    public static final String RECOVERY_QUARANTINES = "magrathea.storage.recovery.quarantines";

    private static final int MAX_CACHED_METERS = 256;

    private final MeterRegistry registry;
    private final ConcurrentMap<TimerKey, Timer> timers = new ConcurrentHashMap<>();
    private final ConcurrentMap<CounterKey, Counter> counters = new ConcurrentHashMap<>();

    public MicrometerStorageEventListener(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
    }

    @Override
    public Mono<Void> onEvent(StorageEvent event) {
        return Mono.fromRunnable(() -> record(event));
    }

    private void record(StorageEvent event) {
        recordDuration(event);
        StorageEventMeasurements measurements = event.measurements();
        if (measurements.failures() > 0) {
            increment(FAILURES, measurements.failures(), event,
                "failure.classification", classification(event));
        }
        increment(BYTES, measurements.bytesWritten(), event, "direction", "write");
        increment(BYTES, measurements.bytesRead(), event, "direction", "read");
        increment(CHUNKS, measurements.chunks(), event, null, null);
        increment(MANIFESTS, measurements.manifests(), event, null, null);
        increment(DEDUP_HITS, measurements.dedupHits(), event, null, null);
        increment(DEDUP_MISSES, measurements.dedupMisses(), event, null, null);
        increment(RECOVERY_FINDINGS, measurements.recoveryFindings(), event, null, null);
        increment(RECOVERY_QUARANTINES, measurements.recoveryQuarantines(), event, null, null);
    }

    private void recordDuration(StorageEvent event) {
        event.duration().ifPresent(duration -> {
            String operation = operation(event);
            String outcome = outcome(event);
            String failure = isFailure(event) ? classification(event) : null;
            TimerKey key = new TimerKey(operation, event.stageName(), outcome, failure);
            cachedTimer(key).record(duration.toNanos(), TimeUnit.NANOSECONDS);
        });
    }

    private Timer cachedTimer(TimerKey key) {
        Timer existing = timers.get(key);
        if (existing != null) {
            return existing;
        }
        synchronized (timers) {
            existing = timers.get(key);
            if (existing != null) {
                return existing;
            }
            Timer.Builder builder = Timer.builder(STAGE_DURATION)
                .tag("operation", key.operation())
                .tag("stage", key.stage())
                .tag("backend", "filesystem")
                .tag("outcome", key.outcome());
            if (key.failureClassification() != null) {
                builder.tag("failure.classification", key.failureClassification());
            }
            Timer created = builder.register(registry);
            if (timers.size() >= MAX_CACHED_METERS) {
                return created;
            }
            Timer raced = timers.putIfAbsent(key, created);
            return raced == null ? created : raced;
        }
    }

    private void increment(
            String name,
            long amount,
            StorageEvent event,
            String extraTag,
            String extraValue) {
        if (amount <= 0) {
            return;
        }
        CounterKey key = new CounterKey(name, operation(event), event.stageName(),
            outcome(event), extraTag, extraValue);
        cachedCounter(key).increment(amount);
    }

    private Counter cachedCounter(CounterKey key) {
        Counter existing = counters.get(key);
        if (existing != null) {
            return existing;
        }
        synchronized (counters) {
            existing = counters.get(key);
            if (existing != null) {
                return existing;
            }
            Counter.Builder builder = Counter.builder(key.name())
                .tag("operation", key.operation())
                .tag("stage", key.stage())
                .tag("backend", "filesystem")
                .tag("outcome", key.outcome());
            if (key.extraTag() != null) {
                builder.tag(key.extraTag(), key.extraValue());
            }
            Counter created = builder.register(registry);
            if (counters.size() >= MAX_CACHED_METERS) {
                return created;
            }
            Counter raced = counters.putIfAbsent(key, created);
            return raced == null ? created : raced;
        }
    }

    int cachedTimerCount() {
        return timers.size();
    }

    int cachedCounterCount() {
        return counters.size();
    }

    private static String operation(StorageEvent event) {
        return StorageObservabilityFields.operationName(event);
    }

    private static String outcome(StorageEvent event) {
        return StorageObservabilityFields.safeStatus(event);
    }

    private static String classification(StorageEvent event) {
        return StorageObservabilityFields.failureClassification(event);
    }

    private static boolean isFailure(StorageEvent event) {
        return "failure".equals(outcome(event));
    }

    private record TimerKey(
        String operation,
        String stage,
        String outcome,
        String failureClassification) {
    }

    private record CounterKey(
        String name,
        String operation,
        String stage,
        String outcome,
        String extraTag,
        String extraValue) {
    }
}
