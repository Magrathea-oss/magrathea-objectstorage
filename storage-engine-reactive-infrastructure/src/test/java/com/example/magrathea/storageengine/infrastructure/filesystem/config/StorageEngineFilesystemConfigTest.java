package com.example.magrathea.storageengine.infrastructure.filesystem.config;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StorageEngineFilesystemConfigTest {

    @Test
    void asynchronousFileExecutorHasFiniteThreadsQueueAndVisibleRejection() throws Exception {
        var configured = new StorageEngineFilesystemConfig()
            .storageEngineAsyncFileExecutor(1, 1);
        var executor = (BoundedFilesystemAsyncIoExecutor) configured;
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            executor.execute(() -> {
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(started.await(Duration.ofSeconds(1).toMillis(), TimeUnit.MILLISECONDS))
                .isTrue();
            executor.execute(() -> { });

            assertThatThrownBy(() -> executor.execute(() -> { }))
                .isInstanceOf(RejectedExecutionException.class);
            assertThat(executor.getCorePoolSize()).isOne();
            assertThat(executor.getMaximumPoolSize()).isOne();
            assertThat(executor.getQueue().remainingCapacity()).isZero();
            assertThat(executor.activeTasks()).isOne();
            assertThat(executor.queuedTasks()).isOne();
            assertThat(executor.getThreadFactory().newThread(() -> { }).getName())
                .startsWith("storage-async-file-");
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(1, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    void fileReadExecutorHasFiniteThreadsQueueAndVisibleRejection() throws Exception {
        var configured = new StorageEngineFilesystemConfig()
            .storageEngineFileReadExecutor(1, 1);
        var executor = (ThreadPoolExecutor) configured;
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            executor.execute(() -> {
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(started.await(Duration.ofSeconds(1).toMillis(), TimeUnit.MILLISECONDS))
                .isTrue();
            executor.execute(() -> { });

            assertThatThrownBy(() -> executor.execute(() -> { }))
                .isInstanceOf(RejectedExecutionException.class);
            assertThat(executor.getCorePoolSize()).isOne();
            assertThat(executor.getMaximumPoolSize()).isOne();
            assertThat(executor.getQueue().remainingCapacity()).isZero();
            assertThat(executor.getThreadFactory().newThread(() -> { }).getName())
                .startsWith("storage-file-reader-");
        } finally {
            release.countDown();
            executor.shutdownNow();
            assertThat(executor.awaitTermination(1, TimeUnit.SECONDS)).isTrue();
        }
    }
}
