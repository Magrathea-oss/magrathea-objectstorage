package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.application.observability.StorageObservabilityRegistrySource;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Maps one constant-time storage metrics registry snapshot into sanitized health status.
 *
 * <p>The task never receives a meter registry. It cannot enumerate, evict, clear, close,
 * export, or otherwise retain metrics. Invocation belongs exclusively to the system-health
 * calendar.</p>
 */
public final class MetricsRegistryHealthSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-storage-metrics-registry-health";

    private final StorageObservabilityRegistrySource source;
    private final AtomicLong invocations = new AtomicLong();
    private final AtomicReference<StorageObservabilityRegistrySource.RegistryObservation>
            lastObservation = new AtomicReference<>();

    public MetricsRegistryHealthSystemTask(
            StorageObservabilityRegistrySource source) {
        this.source = Objects.requireNonNull(source, "metrics registry source must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 68;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(false, false);
    }

    @Override
    public Mono<Result> run(Context context) {
        Objects.requireNonNull(context, "system health context must not be null");
        return Mono.fromSupplier(() -> {
            invocations.incrementAndGet();
            StorageObservabilityRegistrySource.RegistryObservation observation =
                    source.registryObservation();
            lastObservation.set(observation);
            long blocked = observation.blockedIdentityOffers();
            return new Result(
                    id(),
                    blocked == 0 ? "COMPLETED" : "COMPLETED_WITH_FINDINGS",
                    1,
                    0,
                    0,
                    0,
                    blocked,
                    0,
                    0,
                    false,
                    "NONE",
                    "NONE");
        });
    }

    /** Internal component evidence; operator status receives aggregate task counters only. */
    public Optional<StorageObservabilityRegistrySource.RegistryObservation>
            lastObservation() {
        return Optional.ofNullable(lastObservation.get());
    }

    /** Internal calendar-ownership evidence. */
    public long invocations() {
        return invocations.get();
    }
}
