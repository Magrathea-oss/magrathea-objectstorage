package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.application.observability.StorageTraceRetentionSource;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Maps one constant-time request-parent retention snapshot into sanitized health status.
 *
 * <p>The task receives only count evidence. It has no tracing API, span, SDK provider,
 * processor, sampler, or exporter authority. Invocation belongs exclusively to the
 * system-health calendar.</p>
 */
public final class TraceRetentionHealthSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-storage-trace-retention-health";

    private final StorageTraceRetentionSource source;
    private final AtomicLong invocations = new AtomicLong();
    private final AtomicReference<StorageTraceRetentionSource.RetentionObservation>
            lastObservation = new AtomicReference<>();

    public TraceRetentionHealthSystemTask(StorageTraceRetentionSource source) {
        this.source = Objects.requireNonNull(
                source, "trace retention source must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 69;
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
            StorageTraceRetentionSource.RetentionObservation observation =
                    source.retentionObservation();
            lastObservation.set(observation);
            long blocked = observation.blockedRequestParentAdmissions();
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
    public Optional<StorageTraceRetentionSource.RetentionObservation> lastObservation() {
        return Optional.ofNullable(lastObservation.get());
    }

    /** Internal calendar-ownership evidence. */
    public long invocations() {
        return invocations.get();
    }
}
