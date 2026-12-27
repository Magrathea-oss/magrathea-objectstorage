package com.example.magrathea.storageengine.application.pipeline;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Executes an ordered sequence of DataProcessingStep instances over StorageUnit instances.
 *
 * The pipeline starts with a single FileUnit wrapping the raw upload stream.
 * Transform steps (compress, encrypt) map 1:1, keeping the same number of units.
 * Structural steps (dedup, EC) flatMap 1:N, increasing the unit count.
 *
 * Processing is sequential per unit (concatMap) to preserve backpressure and order.
 * Each unit's Flux<DataBuffer> is consumed exactly once.
 *
 * Lifecycle per unit per step: before() → apply() → after(), with onError() on failure.
 *
 * Mid-pipeline failure and subscriber cancellation roll back every newly written uncommitted
 * trace via {@link StorePort#deleteUncommitted(StorageTrace)} so partial shards/chunks never leak
 * on disk (ADR 0135).
 */
public class DataProcessingPipeline {

    private final List<DataProcessingStep> steps;
    private final StorePort storePort;
    private final Supplier<TransformBoundaryEvidence> evidenceFactory;

    public DataProcessingPipeline(List<DataProcessingStep> steps, StorePort storePort) {
        this(steps, storePort, TransformBoundaryEvidence::new);
    }

    public DataProcessingPipeline(
            List<DataProcessingStep> steps,
            StorePort storePort,
            Supplier<TransformBoundaryEvidence> evidenceFactory) {
        this.steps = List.copyOf(steps);
        this.storePort = storePort;
        this.evidenceFactory = java.util.Objects.requireNonNull(
                evidenceFactory, "evidenceFactory must not be null");
    }

    public Flux<StorageTrace> execute(StorageUnit.FileUnit initial) {
        return execute(initial, evidenceFactory.get());
    }

    public Flux<StorageTrace> execute(
            StorageUnit.FileUnit initial, TransformBoundaryEvidence evidence) {
        java.util.Objects.requireNonNull(evidence, "evidence must not be null");
        return Flux.defer(() -> {
            List<StorageTrace> writtenTraces = new CopyOnWriteArrayList<>();
            AtomicBoolean completed = new AtomicBoolean(false);
            AtomicBoolean cleaned = new AtomicBoolean(false);

            Flux<StorageUnit> current = Flux.just(initial);
            for (DataProcessingStep step : steps) {
                current = current.concatMap(unit ->
                    step.before(unit)
                        .flatMapMany(prepared ->
                            Flux.from(step.after(prepared, step.apply(prepared, evidence))))
                        .onErrorResume(e ->
                            step.onError(unit, e).then(Mono.error(e)))
                );
            }

            return current
                .concatMap(unit -> storePort.write(unit, evidence)
                    .doOnNext(writtenTraces::add), 1)
                .doOnComplete(() -> completed.set(true))
                .onErrorResume(error -> rollbackIfNeeded(writtenTraces, cleaned)
                    .then(Mono.error(error)))
                .doOnCancel(() -> {
                    if (!completed.get()) {
                        rollbackIfNeeded(writtenTraces, cleaned).subscribe();
                    }
                });
        });
    }

    private Mono<Void> rollbackIfNeeded(List<StorageTrace> writtenTraces, AtomicBoolean cleaned) {
        if (!cleaned.compareAndSet(false, true) || writtenTraces.isEmpty()) {
            return Mono.empty();
        }
        return Flux.fromIterable(writtenTraces)
            .filter(trace -> !trace.deduplicatedReuse() && trace.storageRef().isPresent())
            .concatMap(trace -> storePort.deleteUncommitted(trace)
                .onErrorResume(ignored -> Mono.empty()), 1)
            .then();
    }

    /**
     * Zero-copy multipart part linking fast-path: delegates to {@link StorePort#linkPrepersistedPart}
     * exclusively when this pipeline contains zero transform steps (no dedup, compress, crypt, or EC).
     */
    public Mono<java.util.Optional<StorageTrace>> linkPrepersistedPart(
            com.example.magrathea.storageengine.domain.valueobject.StorageUnitInfo info,
            StorePort.PrepersistedPart part) {
        if (!steps.isEmpty()) {
            return Mono.just(java.util.Optional.empty());
        }
        return storePort.linkPrepersistedPart(info, part);
    }
}
