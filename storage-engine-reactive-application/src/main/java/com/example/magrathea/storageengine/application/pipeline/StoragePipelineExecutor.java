package com.example.magrathea.storageengine.application.pipeline;

import com.example.magrathea.storageengine.domain.valueobject.StepOutcome;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

public final class StoragePipelineExecutor {

    private final StorageEventPublisher eventPublisher;

    public StoragePipelineExecutor(StorageEventPublisher eventPublisher) {
        this.eventPublisher = eventPublisher;
    }

    public Mono<StorageContext> execute(StorageContext initialContext, List<StorageStage> stages) {
        return Mono.usingWhen(
                Mono.fromSupplier(() -> new ExecutionState(
                        initialContext, stages.isEmpty() ? "pipeline" : stages.getFirst().name(), Instant.now())),
                state -> executeNext(initialContext, stages, 0,
                        state.lastContext(), state.activeStageName(), state.requestStartedAt()),
                ignored -> Mono.empty(),
                (ignored, error) -> Mono.empty(),
                state -> publish(cancelled(state.lastContext().get(), state.activeStageName().get(),
                                state.requestStartedAt()))
                        .then(cleanup(state.lastContext().get())));
    }

    private Mono<StorageContext> executeNext(
            StorageContext context,
            List<StorageStage> stages,
            int index,
            AtomicReference<StorageContext> lastContext,
            AtomicReference<String> activeStageName,
            Instant requestStartedAt) {
        if (index >= stages.size()) {
            return Mono.just(context);
        }
        StorageStage stage = stages.get(index);
        activeStageName.set(stage.name());
        Instant startedAt = Instant.now();
        return publish(started(context, stage.name(), startedAt))
                .then(stage.execute(context)
                        .onErrorResume(error -> publish(failed(
                                        context, stage.name(), startedAt, requestStartedAt, error))
                                .then(cleanup(lastContext.get()))
                                .then(Mono.error(error))))
                .flatMap(updated -> {
                    lastContext.set(updated);
                    return publish(succeeded(updated, stage.name(), startedAt, requestStartedAt))
                            .then(executeNext(updated, stages, index + 1,
                                    lastContext, activeStageName, requestStartedAt));
                });
    }

    private Mono<Void> cleanup(StorageContext context) {
        List<StorageCleanupHandle> handles = new ArrayList<>(context.cleanupHandles());
        Collections.reverse(handles);
        return Flux.fromIterable(handles)
                .concatMap(handle -> {
                    Instant startedAt = Instant.now();
                    return handle.cleanup()
                            .then(publish(new StorageEvent.CleanupCompleted(
                                    context.operation(),
                                    context.correlationId(),
                                    "cleanup",
                                    context.bucketName(),
                                    context.objectKey(),
                                    manifestIdValue(context),
                                    Instant.now(),
                                    Duration.between(startedAt, Instant.now()),
                                    handle.name())));
                })
                .then();
    }

    private Mono<Void> publish(StorageEvent event) {
        return eventPublisher.publish(event);
    }

    private static StorageEvent.StageStarted started(StorageContext context, String stageName, Instant startedAt) {
        return new StorageEvent.StageStarted(
                context.operation(),
                context.correlationId(),
                stageName,
                context.bucketName(),
                context.objectKey(),
                manifestIdValue(context),
                startedAt);
    }

    private static StorageEvent.StageSucceeded succeeded(
            StorageContext context,
            String stageName,
            Instant stageStartedAt,
            Instant requestStartedAt) {
        Instant completedAt = Instant.now();
        StorageEventMeasurements measurements = measurements(context, stageName);
        if (isTerminalSuccess(context.operation(), stageName)) {
            measurements = measurements.withRequestDuration(Duration.between(requestStartedAt, completedAt));
        }
        return new StorageEvent.StageSucceeded(
                context.operation(),
                context.correlationId(),
                stageName,
                context.bucketName(),
                context.objectKey(),
                manifestIdValue(context),
                completedAt,
                Duration.between(stageStartedAt, completedAt),
                measurements);
    }

    private static StorageEvent.StageFailed failed(
            StorageContext context,
            String stageName,
            Instant stageStartedAt,
            Instant requestStartedAt,
            Throwable error) {
        Instant failedAt = Instant.now();
        return new StorageEvent.StageFailed(
                context.operation(),
                context.correlationId(),
                stageName,
                context.bucketName(),
                context.objectKey(),
                manifestIdValue(context),
                failedAt,
                Duration.between(stageStartedAt, failedAt),
                error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage(),
                StorageEventMeasurements.failure().withRequestDuration(
                        Duration.between(requestStartedAt, failedAt)));
    }

    private static StorageEvent.StageCancelled cancelled(
            StorageContext context, String stageName, Instant requestStartedAt) {
        Instant cancelledAt = Instant.now();
        return new StorageEvent.StageCancelled(
                context.operation(),
                context.correlationId(),
                stageName,
                context.bucketName(),
                context.objectKey(),
                manifestIdValue(context),
                cancelledAt,
                StorageEventMeasurements.empty().withRequestDuration(
                        Duration.between(requestStartedAt, cancelledAt)));
    }

    private static boolean isTerminalSuccess(StorageOperation operation, String stageName) {
        return operation == StorageOperation.WRITE && "object-index-persistence".equals(stageName)
                || operation == StorageOperation.READ && "response-streaming".equals(stageName);
    }

    private static Optional<String> manifestIdValue(StorageContext context) {
        return context.manifestId().map(ManifestId -> ManifestId.value().toString());
    }

    private static StorageEventMeasurements measurements(StorageContext context, String stageName) {
        if (context.operation() == StorageOperation.WRITE && "chunk-persistence".equals(stageName)) {
            long bytes = context.chunkTraces().stream()
                    .mapToLong(trace -> trace.originalSize())
                    .sum();
            long chunks = context.chunkTraces().size();
            long dedupHits = context.chunkTraces().stream()
                    .filter(StoragePipelineExecutor::hasDedupHit)
                    .count();
            long dedupMisses = context.chunkTraces().stream()
                    .filter(StoragePipelineExecutor::hasDedupMiss)
                    .count();
            return StorageEventMeasurements.writeChunkStage(bytes, chunks, dedupHits, dedupMisses);
        }
        if (context.operation() == StorageOperation.WRITE && "manifest-persistence".equals(stageName)
                && context.manifest().isPresent()) {
            return StorageEventMeasurements.manifestStage(1);
        }
        if (context.operation() == StorageOperation.READ && "response-streaming".equals(stageName)) {
            long bytes = context.chunkDescriptors().stream()
                    .mapToLong(descriptor -> descriptor.originalSize())
                    .sum();
            return StorageEventMeasurements.readChunkStage(bytes, context.chunkDescriptors().size());
        }
        return StorageEventMeasurements.empty();
    }

    private record ExecutionState(
            AtomicReference<StorageContext> lastContext,
            AtomicReference<String> activeStageName,
            Instant requestStartedAt) {

        private ExecutionState(
                StorageContext initialContext, String initialStageName, Instant requestStartedAt) {
            this(new AtomicReference<>(initialContext),
                    new AtomicReference<>(initialStageName), requestStartedAt);
        }
    }

    private static boolean hasDedupHit(com.example.magrathea.storageengine.domain.valueobject.ChunkPersistenceTrace trace) {
        return trace.steps().stream()
                .flatMap(step -> step.operationOutcome().stream())
                .filter(StepOutcome.DedupOutcome.class::isInstance)
                .map(StepOutcome.DedupOutcome.class::cast)
                .anyMatch(StepOutcome.DedupOutcome::matched);
    }

    private static boolean hasDedupMiss(com.example.magrathea.storageengine.domain.valueobject.ChunkPersistenceTrace trace) {
        return trace.steps().stream()
                .flatMap(step -> step.operationOutcome().stream())
                .filter(StepOutcome.DedupOutcome.class::isInstance)
                .map(StepOutcome.DedupOutcome.class::cast)
                .anyMatch(outcome -> !outcome.matched());
    }
}
