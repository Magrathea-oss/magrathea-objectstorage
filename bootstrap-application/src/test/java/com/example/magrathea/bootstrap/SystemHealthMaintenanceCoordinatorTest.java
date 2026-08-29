package com.example.magrathea.bootstrap;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class SystemHealthMaintenanceCoordinatorTest {

    @Test
    void disabledCalendarConstructsNoLifecycleAndRunsNoTask() {
        SystemHealthProperties properties = properties();
        properties.setEnabled(false);
        CountDownLatch invoked = new CountDownLatch(1);
        SystemHealthMaintenanceCoordinator coordinator =
                new SystemHealthMaintenanceCoordinator(
                        properties, List.of(task(invoked, new AtomicReference<>())),
                        "single-node");

        coordinator.start();

        assertThat(coordinator.isRunning()).isFalse();
        assertThat(invoked.getCount()).isEqualTo(1);
        assertThat(coordinator.status())
                .containsEntry("enabled", false)
                .containsEntry("nextDue", "never")
                .containsEntry("active", false);
        coordinator.close();
    }

    @Test
    void activeForegroundPressureSkipsTheDueCycleWithoutInvokingTasks() throws Exception {
        SystemHealthProperties properties = properties();
        CountDownLatch invoked = new CountDownLatch(1);
        SystemHealthMaintenanceCoordinator coordinator =
                new SystemHealthMaintenanceCoordinator(
                        properties,
                        List.of(task(invoked, new AtomicReference<>())),
                        "single-node",
                        () -> true);
        try {
            coordinator.start();
            assertThat(invoked.await(1500, TimeUnit.MILLISECONDS)).isFalse();
            assertThat(((Number) coordinator.status()
                    .get("foregroundPressureSkips")).longValue()).isGreaterThanOrEqualTo(1);
            assertThat(coordinator.status()).containsEntry("pausedForForeground", true);
        } finally {
            coordinator.close();
        }
    }

    @Test
    void oneCalendarOwnsOneWorkerAndPublishesSanitizedTaskStatus() throws Exception {
        SystemHealthProperties properties = properties();
        CountDownLatch invoked = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();
        SystemHealthMaintenanceCoordinator coordinator =
                new SystemHealthMaintenanceCoordinator(
                        properties, List.of(task(invoked, threadName)), "node-A");
        try {
            coordinator.start();
            assertThat(invoked.await(3, TimeUnit.SECONDS)).isTrue();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (((Number) coordinator.status().get("cyclesCompleted")).longValue() == 0
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            Map<String, Object> status = coordinator.status();
            assertThat(coordinator.isRunning()).isTrue();
            assertThat(threadName.get()).startsWith("system-health-worker-");
            assertThat(((Number) status.get("cyclesStarted")).longValue()).isGreaterThanOrEqualTo(1);
            assertThat(((Number) status.get("cyclesCompleted")).longValue()).isGreaterThanOrEqualTo(1);
            assertThat(status.get("tasks").toString()).contains("test-health-task");
            assertThat(status.toString()).doesNotContain("bucket", "object", "credential", "root");
        } finally {
            coordinator.close();
        }
        assertThat(coordinator.isRunning()).isFalse();
        assertThat(coordinator.status()).containsEntry("active", false);
    }

    private static SystemHealthTask task(
            CountDownLatch invoked, AtomicReference<String> threadName) {
        return new SystemHealthTask() {
            @Override public String id() { return "test-health-task"; }

            @Override
            public Mono<Result> run(Context context) {
                return Mono.fromSupplier(() -> {
                    threadName.set(Thread.currentThread().getName());
                    invoked.countDown();
                    return new Result(id(), "COMPLETED", 1, 0, 0,
                            0, 0, 0, false, "NONE");
                });
            }
        };
    }

    private static SystemHealthProperties properties() {
        SystemHealthProperties properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        return properties;
    }
}
