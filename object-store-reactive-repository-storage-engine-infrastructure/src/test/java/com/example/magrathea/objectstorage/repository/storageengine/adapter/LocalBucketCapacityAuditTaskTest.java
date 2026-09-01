package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.reactive.repository.application.BucketCapacityAuditRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LocalBucketCapacityAuditTaskTest {

    @TempDir
    Path storageRoot;

    @Test
    void changedIdentityAfterObservationSuppressesAStaleDriftFinding() {
        var initial = new BucketCapacityAuditRepository.SnapshotIdentity("epoch-a", 1);
        var changed = new BucketCapacityAuditRepository.SnapshotIdentity("epoch-a", 2);
        var repository = new ControlledRepository(initial);
        repository.terminalIdentity.set(changed);
        LocalBucketCapacityAuditTask task =
            new LocalBucketCapacityAuditTask(repository, storageRoot);

        var page = task.runPage(new LocalBucketCapacityAuditTask.CapacityAuditBudget(
            1, Instant.now().plus(Duration.ofSeconds(5)), () -> false)).block();

        assertEquals(1, page.scanned());
        assertTrue(page.incomplete());
        assertEquals("REFERENCE_CHANGED", page.stopReason());
        assertEquals(0, page.driftedBuckets());
        assertTrue(page.findings().isEmpty());
        assertFalse(task.cursorPresent());
    }

    @Test
    void activeReservationDefersComparisonAndRetainsOnlyAnOpaqueRetryCursor() {
        var identity = new BucketCapacityAuditRepository.SnapshotIdentity("epoch-a", 1);
        var repository = new ControlledRepository(identity);
        repository.observation.set(new BucketCapacityAuditRepository.CapacityObservation(
            "bucket", 90, 10, 1_000, 0, 0));
        LocalBucketCapacityAuditTask task =
            new LocalBucketCapacityAuditTask(repository, storageRoot);

        var page = task.runPage(new LocalBucketCapacityAuditTask.CapacityAuditBudget(
            1, Instant.now().plus(Duration.ofSeconds(5)), () -> false)).block();

        assertEquals(1, page.scanned());
        assertTrue(page.incomplete());
        assertEquals("FOREGROUND_PRESSURE", page.stopReason());
        assertEquals(0, page.driftedBuckets());
        assertEquals(1, page.blocked());
        assertTrue(task.cursorPresent());
        assertTrue(task.currentCursor().orElseThrow().pendingComparison());
    }

    private static final class ControlledRepository
            implements BucketCapacityAuditRepository {
        private final SnapshotIdentity pageIdentity;
        private final AtomicReference<SnapshotIdentity> terminalIdentity;
        private final AtomicReference<CapacityObservation> observation =
            new AtomicReference<>(new CapacityObservation(
                "bucket", 90, 0, 1_000, 0, 0));

        private ControlledRepository(SnapshotIdentity pageIdentity) {
            this.pageIdentity = pageIdentity;
            this.terminalIdentity = new AtomicReference<>(pageIdentity);
        }

        @Override
        public Mono<ReferencePage> findCapacityAuditPageAfter(
                Optional<ReferenceCoordinate> afterExclusive, long limit) {
            if (afterExclusive.isPresent()) {
                return Mono.just(new ReferencePage(pageIdentity, List.of(), true));
            }
            return Mono.just(new ReferencePage(
                pageIdentity,
                List.of(new CommittedLength(
                    new ReferenceCoordinate("bucket", "key"), 100)),
                true));
        }

        @Override
        public SnapshotState currentCapacityAuditSnapshot() {
            return new SnapshotState(terminalIdentity.get(), true);
        }

        @Override
        public BucketReferencePresence capacityAuditBucketPresence(String bucket) {
            return new BucketReferencePresence(
                terminalIdentity.get(), true, true);
        }

        @Override
        public Optional<CapacityObservation> capacityObservation(String bucket) {
            return Optional.of(observation.get());
        }
    }
}
