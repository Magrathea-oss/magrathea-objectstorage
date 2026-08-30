package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubTask;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemIntegrityScrubber;
import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageCluster;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
                .containsEntry("active", false)
                .containsEntry("readiness", "not-ready")
                .containsEntry("readinessReason", "CALENDAR_DISABLED");
        coordinator.close();
    }

    @Test
    void duplicateTaskIdentifiersAreRejectedBeforeLifecycleResourcesExist() {
        SystemHealthTask first = task(
                new CountDownLatch(1), new AtomicReference<>());
        SystemHealthTask duplicate = task(
                new CountDownLatch(1), new AtomicReference<>());

        assertThatThrownBy(() -> new SystemHealthMaintenanceCoordinator(
                properties(), List.of(first, duplicate), "single-node"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("duplicate system-health task id: test-health-task");
    }

    @Test
    void providerSnapshotFailureIsSanitizedAndDoesNotInvokeTheTask() {
        AtomicLong invocations = new AtomicLong();
        SystemHealthTask task = new SystemHealthTask() {
            @Override public String id() { return "unavailable-status-task"; }
            @Override public ProviderSnapshot providerSnapshot() {
                throw new IllegalStateException("secret-root=/srv/customer-a");
            }
            @Override public Mono<Result> run(Context context) {
                invocations.incrementAndGet();
                return Mono.empty();
            }
        };
        SystemHealthMaintenanceCoordinator coordinator =
                new SystemHealthMaintenanceCoordinator(
                        properties(), List.of(task), "single-node");

        Map<String, Object> status = coordinator.status();

        assertThat(status.get("tasks").toString())
                .contains("providerAvailability=unavailable")
                .contains("providerStatusFailureCategory=IllegalStateException")
                .doesNotContain("secret-root", "/srv/customer-a");
        assertThat(invocations).hasValue(0);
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
    void calendarInvokesTheTimerFreeBoundedIntegrityScrubAdapter(@TempDir Path root)
            throws Exception {
        SystemHealthProperties properties = properties();
        FileSystemIntegrityScrubTask scrubTask = new FileSystemIntegrityScrubTask(
                new FileSystemStorageCluster(root, 1),
                new FileSystemIntegrityScrubber(),
                "REPORT_ONLY");
        SystemHealthTask adapter = new SystemHealthMaintenanceConfig()
                .localIntegrityScrubTask(scrubTask);
        SystemHealthMaintenanceCoordinator coordinator =
                new SystemHealthMaintenanceCoordinator(
                        properties, List.of(adapter), "single-node");
        try {
            assertThat(scrubTask.invocationCount()).isZero();
            coordinator.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (scrubTask.invocationCount() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            while (((Number) coordinator.status().get("cyclesCompleted")).longValue() == 0
                    && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(scrubTask.invocationCount()).isGreaterThanOrEqualTo(1);
            assertThat(scrubTask.lastSummary()).hasValueSatisfying(summary -> {
                assertThat(summary.outcome()).isEqualTo("COMPLETED");
                assertThat(summary.inspectedRecords()).isZero();
                assertThat(summary.cursorPresent()).isFalse();
            });
            assertThat(coordinator.status().get("tasks").toString())
                    .contains("local-integrity-scrub");
        } finally {
            coordinator.close();
        }
    }

    @Test
    void failedDueBecomesOverdueAndAnIndependentSuccessfulDueRecovers()
            throws Exception {
        SystemHealthProperties properties = properties();
        properties.setOverdueTolerance(Duration.ZERO);
        properties.setReadinessRequired(true);
        AtomicBoolean fail = new AtomicBoolean(true);
        AtomicLong invocations = new AtomicLong();
        SystemHealthTask controlled = new SystemHealthTask() {
            @Override public String id() { return "controlled-health-task"; }

            @Override
            public Mono<Result> run(Context context) {
                return Mono.fromSupplier(() -> {
                    invocations.incrementAndGet();
                    return fail.get()
                            ? new Result(id(), "FAILED", 1, 0, 0,
                                    0, 0, 1, true, "CONTROLLED_FAILURE")
                            : new Result(id(), "COMPLETED", 1, 0, 0,
                                    0, 0, 0, false, "NONE");
                });
            }
        };
        SystemHealthMaintenanceCoordinator coordinator =
                new SystemHealthMaintenanceCoordinator(
                        properties, List.of(controlled), "single-node");
        try {
            coordinator.start();
            awaitCounter(coordinator, "cyclesFailed", 1, Duration.ofSeconds(3));
            assertThat(coordinator.readiness().ready()).isFalse();
            assertThat(coordinator.readiness().reason())
                    .isEqualTo("DUE_CYCLE_NOT_SUCCESSFUL");
            assertThat(coordinator.status())
                    .containsEntry("overdue", true)
                    .containsEntry("readinessRequired", true);

            long afterFailure = invocations.get();
            coordinator.status();
            coordinator.readiness();
            assertThat(invocations.get()).isEqualTo(afterFailure);

            fail.set(false);
            awaitCounter(coordinator, "cyclesCompleted", 1, Duration.ofSeconds(3));
            assertThat(coordinator.readiness().ready()).isTrue();
            assertThat(coordinator.readiness().reason()).isEqualTo("CALENDAR_FRESH");
            assertThat(coordinator.status())
                    .containsEntry("overdue", false)
                    .containsEntry("overdueSince", "never");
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

    private static void awaitCounter(
            SystemHealthMaintenanceCoordinator coordinator,
            String counter,
            long expected,
            Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (((Number) coordinator.status().get(counter)).longValue() < expected
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(((Number) coordinator.status().get(counter)).longValue())
                .isGreaterThanOrEqualTo(expected);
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
