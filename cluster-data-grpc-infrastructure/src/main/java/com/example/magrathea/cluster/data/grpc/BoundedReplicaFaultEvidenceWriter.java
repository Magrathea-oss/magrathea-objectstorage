package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.storageengine.fault.application.DeterministicLocalFaultInjectionPortV1;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.LocalFaultEvidenceV1;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** Lifecycle-owned one-worker/queue-4 persistence adapter for mandatory redacted evidence. */
public final class BoundedReplicaFaultEvidenceWriter
        implements DeterministicLocalFaultInjectionPortV1.RequiredEvidenceSink, AutoCloseable {
    public static final int QUEUE_CAPACITY = 4;
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private final ThreadPoolExecutor executor;
    private final Consumer<LocalFaultEvidenceV1> persistence;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger accepted = new AtomicInteger();
    private final AtomicInteger completed = new AtomicInteger();
    private final AtomicReference<Throwable> persistenceFailure = new AtomicReference<>();

    public BoundedReplicaFaultEvidenceWriter(Consumer<LocalFaultEvidenceV1> persistence) {
        this.persistence = Objects.requireNonNull(persistence, "persistence");
        this.executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                Thread.ofPlatform().daemon(true).name("replica-fault-evidence-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Override
    public void append(LocalFaultEvidenceV1 evidence) {
        Objects.requireNonNull(evidence, "evidence");
        throwIfUnavailable();
        if (closed.get()) throw unavailable(new IllegalStateException("evidence writer is closed"));
        accepted.incrementAndGet();
        try {
            executor.execute(() -> {
                try {
                    persistence.accept(evidence);
                    completed.incrementAndGet();
                } catch (Throwable failure) {
                    persistenceFailure.compareAndSet(null, failure);
                }
            });
        } catch (RejectedExecutionException rejected) {
            accepted.decrementAndGet();
            throwIfUnavailable();
            if (closed.get()) {
                throw unavailable(new IllegalStateException("evidence writer is closed", rejected));
            }
            throw saturated();
        }
        throwIfUnavailable();
    }

    public int queueSize() { return executor.getQueue().size(); }
    public int activeWorkers() { return executor.getActiveCount(); }
    public int acceptedCount() { return accepted.get(); }
    public int completedCount() { return completed.get(); }

    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("positive evidence wait timeout is required");
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            throwIfUnavailable();
            if (executor.getActiveCount() == 0 && executor.getQueue().isEmpty()) {
                throwIfUnavailable();
                return true;
            }
            Thread.sleep(1);
        }
        throwIfUnavailable();
        return executor.getActiveCount() == 0 && executor.getQueue().isEmpty();
    }

    private static FaultInjectionException saturated() {
        return new FaultInjectionException(FaultInjectionException.Code.EXECUTION_SATURATED,
                "EXECUTION_SATURATED: REQUIRED_EVIDENCE_UNAVAILABLE");
    }

    private void throwIfUnavailable() {
        Throwable failure = persistenceFailure.get();
        if (failure != null) throw unavailable(failure);
    }

    private static FaultInjectionException unavailable(Throwable cause) {
        return new FaultInjectionException(
                FaultInjectionException.Code.REQUIRED_EVIDENCE_UNAVAILABLE,
                "REQUIRED_EVIDENCE_UNAVAILABLE", cause);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            throwIfUnavailable();
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(CLOSE_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) {
                persistenceFailure.compareAndSet(null,
                        new TimeoutException("accepted evidence did not drain before close timeout"));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            persistenceFailure.compareAndSet(null, interrupted);
        }
        throwIfUnavailable();
    }
}
