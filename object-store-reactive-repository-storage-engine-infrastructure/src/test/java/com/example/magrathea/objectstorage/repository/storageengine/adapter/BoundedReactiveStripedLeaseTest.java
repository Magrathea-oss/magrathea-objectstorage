package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BoundedReactiveStripedLeaseTest {

    @Test
    void sixteenHundredQueuedTurnsDrainIterativelyWithoutRecursiveSubscription() throws Exception {
        String coordinate = "bucket/same-key";
        BoundedReactiveStripedLease lease = new BoundedReactiveStripedLease(1, 2_048);
        Sinks.Empty<Void> releaseFirst = Sinks.empty();
        AtomicInteger entered = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        CountDownLatch terminals = new CountDownLatch(1_600);

        for (int operation = 0; operation < 1_600; operation++) {
            lease.withLease(coordinate, () -> {
                int admission = entered.incrementAndGet();
                Mono<Void> turn = admission == 1 ? releaseFirst.asMono() : Mono.empty();
                return turn.then(Mono.fromRunnable(completed::incrementAndGet));
            }).subscribe(
                    ignored -> { },
                    failure -> {
                        failures.add(failure);
                        terminals.countDown();
                    },
                    terminals::countDown);
        }

        assertEquals(1, entered.get());
        assertEquals(1_600, lease.registrations(coordinate));
        releaseFirst.tryEmitEmpty();

        assertTrue(terminals.await(10, TimeUnit.SECONDS));
        assertTrue(failures.isEmpty(), () -> "unexpected lease failures: " + failures);
        assertEquals(1_600, entered.get());
        assertEquals(1_600, completed.get());
        assertEquals(0, lease.registrations(coordinate));
    }

    @Test
    void cancelledWaiterCannotLetItsSuccessorOvertakeTheActiveTurn() {
        String coordinate = "bucket/cancelled-key";
        BoundedReactiveStripedLease lease = new BoundedReactiveStripedLease(1, 8);
        Sinks.Empty<Void> releaseFirst = Sinks.empty();
        List<String> entered = new CopyOnWriteArrayList<>();

        Mono<Void> first = lease.withLease(coordinate, () -> {
            entered.add("first");
            return releaseFirst.asMono();
        });
        Mono<Void> cancelled = lease.withLease(coordinate, () -> {
            entered.add("cancelled");
            return Mono.empty();
        });
        Mono<Void> successor = lease.withLease(coordinate, () -> {
            entered.add("successor");
            return Mono.empty();
        });

        var firstSubscription = first.subscribe();
        var cancelledSubscription = cancelled.subscribe();
        var successorSubscription = successor.subscribe();
        cancelledSubscription.dispose();

        assertEquals(List.of("first"), entered);
        assertEquals(3, lease.registrations(coordinate));
        releaseFirst.tryEmitEmpty();

        assertEquals(List.of("first", "successor"), entered);
        assertEquals(0, lease.registrations(coordinate));
        firstSubscription.dispose();
        successorSubscription.dispose();
    }

    @Test
    void finiteStripeAdmissionStillRejectsExcessRegistrations() {
        String coordinate = "bucket/saturated-key";
        BoundedReactiveStripedLease lease = new BoundedReactiveStripedLease(1, 2);
        Sinks.Empty<Void> releaseFirst = Sinks.empty();

        var first = lease.withLease(coordinate, releaseFirst::asMono).subscribe();
        var second = lease.withLease(coordinate, Mono::never).subscribe();

        assertEquals(2, lease.registrations(coordinate));
        RejectedExecutionException rejection = assertThrows(
                RejectedExecutionException.class,
                () -> lease.withLease(coordinate, Mono::empty).block());
        assertTrue(rejection.getMessage().contains("stripe is saturated"));

        second.dispose();
        assertEquals(2, lease.registrations(coordinate));
        assertThrows(RejectedExecutionException.class,
                () -> lease.withLease(coordinate, Mono::empty).block());
        releaseFirst.tryEmitEmpty();
        first.dispose();
        assertEquals(0, lease.registrations(coordinate));
    }
}
