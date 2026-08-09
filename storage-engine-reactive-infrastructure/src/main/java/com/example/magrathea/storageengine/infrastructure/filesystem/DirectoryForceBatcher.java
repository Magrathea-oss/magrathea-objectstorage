package com.example.magrathea.storageengine.infrastructure.filesystem;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Coalesces overlapping force requests for one directory into ordered durability generations.
 * Callers arriving while a force is running are never completed by that in-flight force.
 */
final class DirectoryForceBatcher {

    static final int MAX_WAITERS_PER_DIRECTORY = 1024;

    private final ConcurrentHashMap<Path, Gate> gates = new ConcurrentHashMap<>();

    void force(Path directory, ForceOperation operation) throws IOException {
        Path absolute = directory.toAbsolutePath().normalize();
        Gate gate = gates.computeIfAbsent(absolute, ignored -> new Gate());
        try {
            gate.force(absolute, operation);
        } finally {
            if (gate.idle()) {
                gates.remove(absolute, gate);
            }
        }
    }

    int trackedDirectories() {
        return gates.size();
    }

    int waiterCount(Path directory) {
        Gate gate = gates.get(directory.toAbsolutePath().normalize());
        return gate == null ? 0 : gate.waiterCount();
    }

    @FunctionalInterface
    interface ForceOperation {
        void force(Path directory) throws IOException;
    }

    private static final class Gate {
        private final Map<Long, Batch> batches = new HashMap<>();
        private long completedGeneration;
        private long activeGeneration;
        private int waiterCount;
        private boolean forcing;

        void force(Path directory, ForceOperation operation) throws IOException {
            Registration registration = register();
            boolean interrupted = false;
            try {
                while (true) {
                    boolean leader = false;
                    Throwable failure = null;
                    synchronized (this) {
                        Batch batch = registration.batch();
                        if (batch.completed) {
                            failure = batch.failure;
                            consume(registration);
                            if (failure == null) {
                                return;
                            }
                            throw asIOException(directory, registration.generation(), failure);
                        }
                        if (!forcing && registration.generation() == completedGeneration + 1) {
                            forcing = true;
                            activeGeneration = registration.generation();
                            leader = true;
                        } else {
                            try {
                                wait();
                            } catch (InterruptedException ignored) {
                                // A visible namespace mutation still needs a durability outcome.
                                interrupted = true;
                            }
                        }
                    }
                    if (leader) {
                        try {
                            operation.force(directory);
                        } catch (Exception forceFailure) {
                            failure = forceFailure;
                        }
                        complete(registration.generation(), failure);
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        private synchronized Registration register() throws IOException {
            if (waiterCount >= MAX_WAITERS_PER_DIRECTORY) {
                throw new IOException(
                    "Directory force coordinator is saturated at "
                        + MAX_WAITERS_PER_DIRECTORY + " waiters");
            }
            long generation = forcing ? activeGeneration + 1 : completedGeneration + 1;
            Batch batch = batches.computeIfAbsent(generation, ignored -> new Batch());
            batch.remaining++;
            waiterCount++;
            return new Registration(generation, batch);
        }

        private synchronized void complete(long generation, Throwable failure) {
            if (!forcing || activeGeneration != generation) {
                throw new IllegalStateException(
                    "Directory force generation completed out of order: " + generation);
            }
            Batch batch = batches.get(generation);
            if (batch == null) {
                throw new IllegalStateException(
                    "Directory force generation has no registered callers: " + generation);
            }
            batch.failure = failure;
            batch.completed = true;
            completedGeneration = generation;
            activeGeneration = 0;
            forcing = false;
            notifyAll();
        }

        private void consume(Registration registration) {
            Batch batch = registration.batch();
            batch.remaining--;
            waiterCount--;
            if (batch.remaining == 0) {
                batches.remove(registration.generation());
            }
        }

        synchronized boolean idle() {
            return !forcing && waiterCount == 0 && batches.isEmpty();
        }

        synchronized int waiterCount() {
            return waiterCount;
        }

        private static IOException asIOException(
                Path directory, long generation, Throwable failure) {
            return new IOException(
                "Directory force generation " + generation + " failed", failure);
        }
    }

    private record Registration(long generation, Batch batch) {
    }

    private static final class Batch {
        private int remaining;
        private boolean completed;
        private Throwable failure;
    }
}
