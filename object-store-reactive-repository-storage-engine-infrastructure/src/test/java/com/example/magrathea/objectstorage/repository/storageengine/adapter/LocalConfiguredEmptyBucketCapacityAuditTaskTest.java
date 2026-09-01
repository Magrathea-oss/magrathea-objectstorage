package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository;
import com.example.magrathea.storageengine.application.port.ConfiguredBucketCapacityAuditSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalConfiguredEmptyBucketCapacityAuditTaskTest {

    @TempDir
    Path storageRoot;

    @Test
    void terminalDualIdentityChangeSuppressesAnObservedEmptyBucketDrift() {
        var configuredInitial =
            new ConfiguredBucketCapacityAuditSource.ConfiguredCapacityIdentity(
                "configured-process", 4);
        var configuredChanged =
            new ConfiguredBucketCapacityAuditSource.ConfiguredCapacityIdentity(
                "configured-process", 5);
        var referenceInitial =
            new BucketCapacityAuditRepository.SnapshotIdentity(
                "reference-process", 7);
        var referenceChanged =
            new BucketCapacityAuditRepository.SnapshotIdentity(
                "reference-process", 8);
        var capacities = new ControlledCapacitySource(
            configuredInitial, configuredChanged);
        var references = new ControlledReferenceSource(
            referenceInitial, referenceChanged);
        var task = new LocalConfiguredEmptyBucketCapacityAuditTask(
            references, capacities, storageRoot);

        var page = task.runPage(
            new LocalConfiguredEmptyBucketCapacityAuditTask
                .ConfiguredCapacityAuditBudget(
                    1, Instant.now().plus(Duration.ofSeconds(5)), () -> false))
            .block();

        assertEquals(1, page.scanned());
        assertEquals(1, page.referenceEntriesRead());
        assertTrue(page.incomplete());
        assertEquals("SOURCE_CHANGED", page.stopReason());
        assertEquals(0, page.driftedBuckets());
        assertTrue(page.findings().isEmpty());
        assertFalse(task.cursorPresent());
    }

    private static final class ControlledCapacitySource
            implements ConfiguredBucketCapacityAuditSource {
        private final ConfiguredCapacityIdentity pageIdentity;
        private final ConfiguredCapacityIdentity terminalIdentity;

        private ControlledCapacitySource(
                ConfiguredCapacityIdentity pageIdentity,
                ConfiguredCapacityIdentity terminalIdentity) {
            this.pageIdentity = pageIdentity;
            this.terminalIdentity = terminalIdentity;
        }

        @Override
        public ConfiguredCapacityPage configuredCapacityAuditPageAfter(
                Optional<String> afterExclusive, long maximumRecords) {
            return new ConfiguredCapacityPage(
                pageIdentity,
                List.of(new ConfiguredCapacityObservation(
                    "configured-empty", 25, 0, 1_000, 0, 0)),
                true);
        }

        @Override
        public ConfiguredCapacityState currentConfiguredCapacityAuditState() {
            return new ConfiguredCapacityState(terminalIdentity, true);
        }
    }

    private static final class ControlledReferenceSource
            implements BucketCapacityAuditRepository {
        private final SnapshotIdentity initial;
        private final SnapshotIdentity terminal;
        private final AtomicInteger snapshots = new AtomicInteger();

        private ControlledReferenceSource(
                SnapshotIdentity initial, SnapshotIdentity terminal) {
            this.initial = initial;
            this.terminal = terminal;
        }

        @Override
        public Mono<ReferencePage> findCapacityAuditPageAfter(
                Optional<ReferenceCoordinate> afterExclusive, long limit) {
            return Mono.just(new ReferencePage(initial, List.of(), true));
        }

        @Override
        public SnapshotState currentCapacityAuditSnapshot() {
            return new SnapshotState(
                snapshots.getAndIncrement() == 0 ? initial : terminal, true);
        }

        @Override
        public BucketReferencePresence capacityAuditBucketPresence(String bucket) {
            return new BucketReferencePresence(initial, false, true);
        }

        @Override
        public Optional<CapacityObservation> capacityObservation(String bucket) {
            return Optional.empty();
        }
    }
}
