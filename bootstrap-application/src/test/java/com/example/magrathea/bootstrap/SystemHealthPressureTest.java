package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.filesystem.config.BoundedFilesystemAsyncIoExecutor;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class SystemHealthPressureTest {

    @Test
    void reportsIndependentRequestActiveAioAndQueuedAioThresholds() throws Exception {
        SystemHealthProperties properties = new SystemHealthProperties();
        properties.setActiveS3RequestPressureThreshold(2);
        properties.setFilesystemAioActivePressureThreshold(1);
        properties.setFilesystemAioQueuePressureThreshold(1);
        AtomicInteger requests = new AtomicInteger();
        ThreadPoolExecutor aio = new BoundedFilesystemAsyncIoExecutor(
                1,
                new ArrayBlockingQueue<>(1),
                Thread::new,
                new ThreadPoolExecutor.AbortPolicy());
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try {
            SystemHealthPressure pressure = new SystemHealthPressure(
                    properties, requests::get, aio);
            assertThat(pressure.snapshot().busy()).isFalse();

            requests.set(2);
            assertThat(pressure.snapshot().reasons())
                    .containsExactly("ACTIVE_S3_REQUEST_LIMIT");
            requests.set(0);

            aio.submit(() -> {
                entered.countDown();
                try {
                    release.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(pressure.snapshot().reasons())
                    .containsExactly("FILESYSTEM_AIO_ACTIVE_LIMIT");

            aio.submit(() -> { });
            assertThat(pressure.snapshot().reasons())
                    .containsExactly(
                            "FILESYSTEM_AIO_ACTIVE_LIMIT",
                            "FILESYSTEM_AIO_QUEUE_LIMIT");
        } finally {
            release.countDown();
            aio.shutdownNow();
            assertThat(aio.awaitTermination(2, TimeUnit.SECONDS)).isTrue();
        }
    }
}
