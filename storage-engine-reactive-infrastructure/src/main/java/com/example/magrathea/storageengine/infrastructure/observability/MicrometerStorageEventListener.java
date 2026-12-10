package com.example.magrathea.storageengine.infrastructure.observability;

import com.example.magrathea.storageengine.application.observability.StorageObservabilityFields;
import com.example.magrathea.storageengine.application.observability.StorageObservabilityRegistrySource;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventListener;
import com.example.magrathea.storageengine.application.pipeline.StorageEventType;
import com.example.magrathea.storageengine.application.pipeline.StorageEventMeasurements;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class MicrometerStorageEventListener
        implements StorageEventListener, StorageObservabilityRegistrySource {

    public static final String STAGE_DURATION = "magrathea.storage.pipeline.stage.duration";
    public static final String FAILURES = "magrathea.storage.pipeline.failures";
    public static final String BYTES = "magrathea.storage.pipeline.bytes";
    public static final String CHUNKS = "magrathea.storage.pipeline.chunks";
    public static final String MANIFESTS = "magrathea.storage.pipeline.manifests";
    public static final String DEDUP_HITS = "magrathea.storage.pipeline.dedup.hits";
    public static final String DEDUP_MISSES = "magrathea.storage.pipeline.dedup.misses";
    public static final String RECOVERY_SCANS = "magrathea.storage.recovery.scans";
    public static final String RECOVERY_FINDINGS = "magrathea.storage.recovery.findings";
    public static final String RECOVERY_QUARANTINES = "magrathea.storage.recovery.quarantines";
    public static final String RECOVERY_CORRUPTIONS = "magrathea.storage.recovery.corruptions";
    public static final String REQUEST_DURATION = "magrathea.storage.pipeline.request.duration";
    public static final String IDENTITY_OVERFLOW =
            "magrathea.storage.observability.identity.overflow";
    public static final String IDENTITY_OVERFLOW_DURATION =
            "magrathea.storage.observability.identity.overflow.duration";
    public static final int MAXIMUM_TIMER_IDENTITIES = 256;
    public static final int MAXIMUM_COUNTER_IDENTITIES = 256;

    private static final String SOURCE_ID = "storage-pipeline-metrics";
    private static final String OVERFLOW_VALUE = "identity-overflow";

    private final MeterRegistry registry;
    private final ConcurrentMap<TimerKey, Timer> timers = new ConcurrentHashMap<>();
    private final ConcurrentMap<CounterKey, Counter> counters = new ConcurrentHashMap<>();
    private final AtomicInteger timerIdentityCount = new AtomicInteger();
    private final AtomicInteger counterIdentityCount = new AtomicInteger();
    private final AtomicLong blockedIdentityOffers = new AtomicLong();
    private final AtomicLong observationGeneration = new AtomicLong();
    private final AtomicReference<Timer> overflowTimer = new AtomicReference<>();
    private final AtomicReference<Counter> overflowCounter = new AtomicReference<>();
    private final AtomicReference<RegistryObservation> registryObservation =
            new AtomicReference<>();

    public MicrometerStorageEventListener(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry must not be null");
        publishObservation(false);
    }

    @Override
    public Mono<Void> onEvent(StorageEvent event) {
        return Mono.fromRunnable(() -> record(event));
    }

    private void record(StorageEvent event) {
        recordDuration(event);
        recordRequestDuration(event);
        if (event.type() == StorageEventType.RECOVERY_SCAN_COMPLETED) {
            incrementRecovery(RECOVERY_SCANS, 1, event, "all", "scan");
        }
        if (event instanceof StorageEvent.RecoveryFindingDetected finding) {
            incrementRecovery(RECOVERY_FINDINGS, 1, event, finding.artifactType(), finding.action());
            if ("checksum-mismatch".equals(finding.artifactType())) {
                incrementRecovery(RECOVERY_CORRUPTIONS, 1, event,
                        finding.artifactType(), finding.action());
            }
        }
        if (event instanceof StorageEvent.RecoveryArtifactQuarantined quarantine) {
            incrementRecovery(RECOVERY_QUARANTINES, 1, event,
                    quarantine.artifactType(), quarantine.action());
        }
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

    }

    private void recordDuration(StorageEvent event) {
        event.duration().ifPresent(duration -> {
            String operation = operation(event);
            String outcome = outcome(event);
            String failure = isFailure(event) ? classification(event) : null;
            TimerKey key = new TimerKey(STAGE_DURATION, operation, event.stageName(), outcome, failure);
            cachedTimer(key).record(duration.toNanos(), TimeUnit.NANOSECONDS);
        });
    }

    private void recordRequestDuration(StorageEvent event) {
        long durationNanos = event.measurements().requestDurationNanos();
        if (durationNanos <= 0) {
            return;
        }
        String failure = isFailure(event) ? classification(event) : null;
        TimerKey key = new TimerKey(REQUEST_DURATION, operation(event), "request", outcome(event), failure);
        cachedTimer(key).record(durationNanos, TimeUnit.NANOSECONDS);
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
            if (timerIdentityCount.get() >= MAXIMUM_TIMER_IDENTITIES) {
                Timer overflow = overflowTimer();
                incrementSaturated(blockedIdentityOffers);
                publishObservation(true);
                return overflow;
            }
            Timer.Builder builder = Timer.builder(key.name())
                .tag("operation", key.operation())
                .tag("stage", key.stage())
                .tag("backend", "filesystem")
                .tag("outcome", key.outcome());
            if (key.failureClassification() != null) {
                builder.tag("failure.classification", key.failureClassification());
            }
            Timer created = builder.register(registry);
            timers.put(key, created);
            timerIdentityCount.incrementAndGet();
            publishObservation(true);
            return created;
        }
    }

    private void incrementRecovery(
            String name,
            long amount,
            StorageEvent event,
            String artifactType,
            String action) {
        if (amount <= 0) {
            return;
        }
        CounterKey key = new CounterKey(name, operation(event), event.stageName(),
                outcome(event), null, null, artifactType, action);
        cachedCounter(key).increment(amount);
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
            outcome(event), extraTag, extraValue, null, null);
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
            if (counterIdentityCount.get() >= MAXIMUM_COUNTER_IDENTITIES) {
                Counter overflow = overflowCounter();
                incrementSaturated(blockedIdentityOffers);
                publishObservation(true);
                return overflow;
            }
            Counter.Builder builder = Counter.builder(key.name())
                .tag("operation", key.operation())
                .tag("stage", key.stage())
                .tag("backend", "filesystem")
                .tag("outcome", key.outcome());
            if (key.extraTag() != null) {
                builder.tag(key.extraTag(), key.extraValue());
            }
            if (key.artifactType() != null) {
                builder.tag("artifact.type", key.artifactType());
                builder.tag("action", key.action());
            }
            Counter created = builder.register(registry);
            counters.put(key, created);
            counterIdentityCount.incrementAndGet();
            publishObservation(true);
            return created;
        }
    }

    private Timer overflowTimer() {
        Timer existing = overflowTimer.get();
        if (existing != null) {
            return existing;
        }
        Timer created = Timer.builder(IDENTITY_OVERFLOW_DURATION)
                .tag("operation", "overflow")
                .tag("stage", OVERFLOW_VALUE)
                .tag("backend", "filesystem")
                .tag("outcome", "overflow")
                .register(registry);
        overflowTimer.compareAndSet(null, created);
        return overflowTimer.get();
    }

    private Counter overflowCounter() {
        Counter existing = overflowCounter.get();
        if (existing != null) {
            return existing;
        }
        Counter created = Counter.builder(IDENTITY_OVERFLOW)
                .tag("source", SOURCE_ID)
                .tag("category", "counter")
                .register(registry);
        overflowCounter.compareAndSet(null, created);
        return overflowCounter.get();
    }

    private void publishObservation(boolean changed) {
        long generation = changed
                ? incrementSaturated(observationGeneration)
                : observationGeneration.get();
        RegistryObservation candidate = new RegistryObservation(
                SOURCE_ID,
                timerIdentityCount.get(),
                MAXIMUM_TIMER_IDENTITIES,
                counterIdentityCount.get(),
                MAXIMUM_COUNTER_IDENTITIES,
                overflowTimer.get() != null,
                overflowCounter.get() != null,
                blockedIdentityOffers.get(),
                generation);
        registryObservation.accumulateAndGet(candidate, (before, after) ->
                before == null || after.generation() >= before.generation()
                        ? after : before);
    }

    private static long incrementSaturated(AtomicLong counter) {
        return counter.updateAndGet(value ->
                value == Long.MAX_VALUE ? Long.MAX_VALUE : value + 1);
    }

    @Override
    public RegistryObservation registryObservation() {
        return registryObservation.get();
    }

    int cachedTimerCount() {
        return timerIdentityCount.get();
    }

    int cachedCounterCount() {
        return counterIdentityCount.get();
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
        String name,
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
        String extraValue,
        String artifactType,
        String action) {
    }
}
