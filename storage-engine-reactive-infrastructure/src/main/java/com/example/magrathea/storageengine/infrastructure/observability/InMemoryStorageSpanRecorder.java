package com.example.magrathea.storageengine.infrastructure.observability;

import com.example.magrathea.storageengine.application.observability.StorageSpan;
import com.example.magrathea.storageengine.application.observability.StorageSpanRecorder;
import com.example.magrathea.storageengine.application.observability.StorageSpanRecorderRetentionSource;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Optional process-local recorder retaining a finite diagnostic prefix of safe spans.
 *
 * <p>The first {@value #MAXIMUM_RETAINED_SPANS} records are retained. Later offers
 * are counted and discarded without evicting or overwriting an admitted record.</p>
 */
public final class InMemoryStorageSpanRecorder implements StorageSpanRecorder {

    public static final int MAXIMUM_RETAINED_SPANS = 256;

    private static final String SOURCE_ID = "storage-in-memory-span-recorder";

    private final AtomicReference<RecorderState> state =
            new AtomicReference<>(new RecorderState(List.of(), 0, 0));
    private final StorageSpanRecorderRetentionSource retentionSource = () -> {
        RecorderState snapshot = state.get();
        return new StorageSpanRecorderRetentionSource.RetentionObservation(
                SOURCE_ID,
                snapshot.spans().size(),
                MAXIMUM_RETAINED_SPANS,
                snapshot.blockedOffers(),
                snapshot.generation());
    };

    @Override
    public Mono<Void> record(StorageSpan span) {
        Objects.requireNonNull(span, "span must not be null");
        return Mono.fromRunnable(() -> admit(span));
    }

    public List<StorageSpan> spans() {
        return state.get().spans();
    }

    /** Returns a separate payload-blind projection for calendar health observation. */
    public StorageSpanRecorderRetentionSource retentionSource() {
        return retentionSource;
    }

    private void admit(StorageSpan span) {
        while (true) {
            RecorderState current = state.get();
            RecorderState updated;
            if (current.spans().size() >= MAXIMUM_RETAINED_SPANS) {
                updated = new RecorderState(
                        current.spans(),
                        saturatingIncrement(current.blockedOffers()),
                        saturatingIncrement(current.generation()));
            } else {
                ArrayList<StorageSpan> admitted = new ArrayList<>(current.spans());
                admitted.add(span);
                updated = new RecorderState(
                        List.copyOf(admitted),
                        current.blockedOffers(),
                        saturatingIncrement(current.generation()));
            }
            if (state.compareAndSet(current, updated)) {
                return;
            }
        }
    }

    private static long saturatingIncrement(long value) {
        return value == Long.MAX_VALUE ? Long.MAX_VALUE : value + 1;
    }

    private record RecorderState(
            List<StorageSpan> spans,
            long blockedOffers,
            long generation) {

        private RecorderState {
            spans = List.copyOf(Objects.requireNonNull(spans, "spans must not be null"));
        }
    }
}
