package com.example.magrathea.storageengine.infrastructure.observability;

import com.example.magrathea.storageengine.application.observability.StorageObservabilityFields;
import com.example.magrathea.storageengine.application.observability.StorageTraceRetentionSource;
import com.example.magrathea.storageengine.application.pipeline.StorageEvent;
import com.example.magrathea.storageengine.application.pipeline.StorageEventListener;
import com.example.magrathea.storageengine.application.pipeline.StorageEventType;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * OpenTelemetry bridge for storage-engine pipeline and recovery events.
 *
 * <p>The listener retains at most {@value #MAXIMUM_ACTIVE_REQUEST_PARENTS}
 * request-level parent spans between stage-start and terminal events. Stage starts offered
 * after that hard bound retain no correlation identity; their later stage spans are emitted
 * without a retained request parent. Terminal events end and release admitted parents.
 * Finished-span processing and export remain owned by the configured OpenTelemetry SDK.</p>
 *
 * <p>Only fields from {@link StorageObservabilityFields#safeFields(StorageEvent)} are copied
 * to span attributes, so payload bytes, user metadata values, authorization material, and
 * arbitrary exception text are not exported.</p>
 */
public final class OpenTelemetryStorageEventListener
        implements StorageEventListener, StorageTraceRetentionSource {

    public static final int MAXIMUM_ACTIVE_REQUEST_PARENTS = 256;

    private static final String SOURCE_ID = "storage-opentelemetry-request-parents";

    private final Tracer tracer;
    private final Map<String, RequestSpan> requestSpans = new ConcurrentHashMap<>();
    private final AtomicReference<RetentionObservation> retention =
            new AtomicReference<>(new RetentionObservation(
                    SOURCE_ID,
                    0,
                    MAXIMUM_ACTIVE_REQUEST_PARENTS,
                    0,
                    0,
                    0));

    public OpenTelemetryStorageEventListener(Tracer tracer) {
        this.tracer = Objects.requireNonNull(tracer, "tracer must not be null");
    }

    @Override
    public Mono<Void> onEvent(StorageEvent event) {
        Objects.requireNonNull(event, "storage event must not be null");
        return Mono.fromRunnable(() -> record(event));
    }

    @Override
    public RetentionObservation retentionObservation() {
        return retention.get();
    }

    private void record(StorageEvent event) {
        if (event.type() == StorageEventType.STAGE_STARTED) {
            admitRequestSpan(event);
            return;
        }

        RequestSpan requestSpan = requestSpans.get(event.correlationId());
        try {
            Span stageSpan = stageSpan(event, requestSpan);
            try {
                StorageObservabilityFields.safeFields(event)
                        .forEach((key, value) -> stageSpan.setAttribute(
                                AttributeKey.stringKey(key), value));
                event.duration().ifPresent(duration ->
                        stageSpan.setAttribute(
                                AttributeKey.longKey("stage.duration.ms"),
                                duration.toMillis()));
                if (event.type() == StorageEventType.STAGE_FAILED) {
                    stageSpan.setStatus(
                            StatusCode.ERROR,
                            StorageObservabilityFields.failureClassification(event));
                }
            } finally {
                stageSpan.end(
                        event.occurredAt().toEpochMilli(),
                        TimeUnit.MILLISECONDS);
            }
        } finally {
            if (isTerminal(event)) {
                finishAdmittedRequestSpan(event);
            }
        }
    }

    private RequestSpan admitRequestSpan(StorageEvent event) {
        return requestSpans.computeIfAbsent(event.correlationId(), ignored -> {
            if (!reserveRequestParent()) {
                return null;
            }
            Span span = null;
            try {
                span = tracer.spanBuilder(requestSpanName(event))
                        .setStartTimestamp(
                                event.occurredAt().toEpochMilli(),
                                TimeUnit.MILLISECONDS)
                        .startSpan();
                Span admitted = span;
                StorageObservabilityFields.safeFields(event)
                        .forEach((key, value) ->
                                admitted.setAttribute(
                                        AttributeKey.stringKey(key), value));
                span.setAttribute(
                        AttributeKey.stringKey("span.kind"),
                        "storage-request");
                return new RequestSpan(span);
            } catch (RuntimeException | Error failure) {
                try {
                    if (span != null) {
                        span.end();
                    }
                } finally {
                    releaseFailedReservation();
                }
                throw failure;
            }
        });
    }

    private Span stageSpan(StorageEvent event, RequestSpan requestSpan) {
        var builder = tracer.spanBuilder(stageSpanName(event))
                .setStartTimestamp(stageStart(event), TimeUnit.NANOSECONDS);
        if (requestSpan == null) {
            builder.setNoParent();
        } else {
            builder.setParent(Context.root().with(requestSpan.span()));
        }
        return builder.startSpan();
    }

    private void finishAdmittedRequestSpan(StorageEvent event) {
        RequestSpan admitted = requestSpans.remove(event.correlationId());
        if (admitted == null) {
            return;
        }
        try {
            StorageObservabilityFields.safeFields(event)
                    .forEach((key, value) -> admitted.span()
                            .setAttribute(AttributeKey.stringKey(key), value));
            if (event.type() == StorageEventType.STAGE_FAILED) {
                admitted.span().setStatus(
                        StatusCode.ERROR,
                        StorageObservabilityFields.failureClassification(event));
            }
        } finally {
            try {
                admitted.span().end(
                        event.occurredAt().toEpochMilli(),
                        TimeUnit.MILLISECONDS);
            } finally {
                completeRequestParent();
            }
        }
    }

    private boolean reserveRequestParent() {
        while (true) {
            RetentionObservation current = retention.get();
            if (current.activeRequestParents()
                    >= current.maximumActiveRequestParents()) {
                RetentionObservation blocked = new RetentionObservation(
                        SOURCE_ID,
                        current.activeRequestParents(),
                        current.maximumActiveRequestParents(),
                        saturatingIncrement(
                                current.blockedRequestParentAdmissions()),
                        current.completedRequestParents(),
                        saturatingIncrement(current.generation()));
                if (retention.compareAndSet(current, blocked)) {
                    return false;
                }
                continue;
            }
            RetentionObservation admitted = new RetentionObservation(
                    SOURCE_ID,
                    current.activeRequestParents() + 1,
                    current.maximumActiveRequestParents(),
                    current.blockedRequestParentAdmissions(),
                    current.completedRequestParents(),
                    saturatingIncrement(current.generation()));
            if (retention.compareAndSet(current, admitted)) {
                return true;
            }
        }
    }

    private void releaseFailedReservation() {
        updateReleasedParent(false);
    }

    private void completeRequestParent() {
        updateReleasedParent(true);
    }

    private void updateReleasedParent(boolean completed) {
        while (true) {
            RetentionObservation current = retention.get();
            if (current.activeRequestParents() == 0) {
                throw new IllegalStateException(
                        "trace request-parent reservation underflow");
            }
            RetentionObservation released = new RetentionObservation(
                    SOURCE_ID,
                    current.activeRequestParents() - 1,
                    current.maximumActiveRequestParents(),
                    current.blockedRequestParentAdmissions(),
                    completed
                            ? saturatingIncrement(current.completedRequestParents())
                            : current.completedRequestParents(),
                    saturatingIncrement(current.generation()));
            if (retention.compareAndSet(current, released)) {
                return;
            }
        }
    }

    private static long stageStart(StorageEvent event) {
        Instant started = event.occurredAt()
                .minus(event.duration().orElse(Duration.ZERO));
        return TimeUnit.MILLISECONDS.toNanos(started.toEpochMilli());
    }

    private static String requestSpanName(StorageEvent event) {
        return switch (event.operation()) {
            case WRITE -> "PutObject";
            case READ -> "GetObject";
            case RECOVERY -> "StorageRecovery";
        };
    }

    private static String stageSpanName(StorageEvent event) {
        return "magrathea.storage."
                + StorageObservabilityFields.operationName(event)
                + "."
                + event.stageName();
    }

    private static boolean isTerminal(StorageEvent event) {
        if (event.type() == StorageEventType.STAGE_FAILED
                || event.type() == StorageEventType.STAGE_CANCELLED) {
            return true;
        }
        return switch (event.operation()) {
            case WRITE -> event.type() == StorageEventType.STAGE_SUCCEEDED
                    && "object-index-persistence".equals(event.stageName());
            case READ -> event.type() == StorageEventType.STAGE_SUCCEEDED
                    && "response-streaming".equals(event.stageName());
            case RECOVERY -> event.type() == StorageEventType.RECOVERY_SCAN_COMPLETED
                    || event.type()
                    == StorageEventType.RECOVERY_ARTIFACT_QUARANTINED;
        };
    }

    private static long saturatingIncrement(long value) {
        return value == Long.MAX_VALUE ? Long.MAX_VALUE : value + 1;
    }

    private record RequestSpan(Span span) {
    }
}
