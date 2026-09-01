package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.application.observability.StorageSpanRecorderRetentionSource;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Maps one count-only span-recorder snapshot into sanitized health status.
 *
 * <p>The task receives neither the recorder nor any recorded span. It cannot enumerate,
 * evict, overwrite, clear, export, or delete retained records. Invocation belongs
 * exclusively to the system-health calendar.</p>
 */
public final class SpanRecorderHealthSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-storage-span-recorder-health";

    private final StorageSpanRecorderRetentionSource source;
    private final AtomicLong invocations = new AtomicLong();
    private final AtomicReference<StorageSpanRecorderRetentionSource.RetentionObservation>
            lastObservation = new AtomicReference<>();

    public SpanRecorderHealthSystemTask(
            StorageSpanRecorderRetentionSource source) {
        this.source = Objects.requireNonNull(
                source, "span recorder retention source must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 66;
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
            StorageSpanRecorderRetentionSource.RetentionObservation observation =
                    source.retentionObservation();
            lastObservation.set(observation);
            long blocked = observation.blockedSpanRecordOffers();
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

    /** Internal component evidence; operator status receives aggregate counters only. */
    public Optional<StorageSpanRecorderRetentionSource.RetentionObservation>
            lastObservation() {
        return Optional.ofNullable(lastObservation.get());
    }

    /** Internal calendar-ownership evidence. */
    public long invocations() {
        return invocations.get();
    }
}
