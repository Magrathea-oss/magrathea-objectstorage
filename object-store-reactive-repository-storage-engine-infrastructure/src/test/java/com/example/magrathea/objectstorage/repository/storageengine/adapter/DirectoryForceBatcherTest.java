package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DirectoryForceBatcherTest {

    @TempDir
    Path directory;

    @Test
    void arrivalsDuringAForceShareExactlyOneLaterGeneration() throws Exception {
        DirectoryForceBatcher batcher = new DirectoryForceBatcher();
        AtomicInteger forces = new AtomicInteger();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(16);
        try {
            Future<?> first = executor.submit(() -> invoke(batcher, path -> {
                if (forces.incrementAndGet() == 1) {
                    firstStarted.countDown();
                    await(releaseFirst);
                }
            }));
            assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

            List<Future<?>> followers = new ArrayList<>();
            for (int index = 0; index < 15; index++) {
                followers.add(executor.submit(() -> invoke(
                    batcher, ignored -> forces.incrementAndGet())));
            }
            awaitWaiters(batcher, 16);
            releaseFirst.countDown();

            first.get(5, TimeUnit.SECONDS);
            for (Future<?> follower : followers) {
                follower.get(5, TimeUnit.SECONDS);
            }
            assertEquals(2, forces.get(),
                "the leader generation and every during-force arrival need two forces");
            awaitNoTrackedDirectories(batcher);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void oneGenerationFailureFansOutToEveryRegisteredCaller() throws Exception {
        DirectoryForceBatcher batcher = new DirectoryForceBatcher();
        AtomicInteger forces = new AtomicInteger();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(9);
        try {
            Future<?> first = executor.submit(() -> invoke(batcher, path -> {
                if (forces.incrementAndGet() == 1) {
                    firstStarted.countDown();
                    await(releaseFirst);
                }
            }));
            assertTrue(firstStarted.await(5, TimeUnit.SECONDS));

            List<Future<?>> failedGeneration = new ArrayList<>();
            for (int index = 0; index < 8; index++) {
                failedGeneration.add(executor.submit(() -> invoke(batcher, ignored -> {
                    forces.incrementAndGet();
                    throw new IOException("injected directory force failure");
                })));
            }
            awaitWaiters(batcher, 9);
            releaseFirst.countDown();
            first.get(5, TimeUnit.SECONDS);

            for (Future<?> future : failedGeneration) {
                ExecutionException failure = org.junit.jupiter.api.Assertions.assertThrows(
                    ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
                assertInstanceOf(java.io.UncheckedIOException.class, failure.getCause());
                assertInstanceOf(IOException.class, failure.getCause().getCause());
                assertInstanceOf(IOException.class, failure.getCause().getCause().getCause());
                assertEquals("injected directory force failure",
                    failure.getCause().getCause().getCause().getMessage());
            }
            assertEquals(2, forces.get());
            awaitNoTrackedDirectories(batcher);
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private void invoke(
            DirectoryForceBatcher batcher,
            DirectoryForceBatcher.ForceOperation operation) {
        try {
            batcher.force(directory, operation);
        } catch (IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }

    private static void await(CountDownLatch latch) throws IOException {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IOException("test force latch timed out");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("test force interrupted", interrupted);
        }
    }

    private void awaitWaiters(DirectoryForceBatcher batcher, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (batcher.waiterCount(directory) != expected && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(expected, batcher.waiterCount(directory));
    }

    private static void awaitNoTrackedDirectories(DirectoryForceBatcher batcher)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (batcher.trackedDirectories() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(0, batcher.trackedDirectories());
    }
}
