package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * Cancellation-aware non-blocking serialization for latest-reference read-compose-write cycles.
 * A finite number of subscribed operations may wait on each stripe; no worker is parked while a
 * predecessor's asynchronous file write is in flight. Each registration owns one linked turn
 * signal rather than recursively embedding predecessor publishers. Cancelled waiters retain their
 * finite admission slot until iterative FIFO unlink, preventing cancellation churn from creating
 * an unbounded tombstone history behind one active writer.
 */
final class BoundedReactiveStripedLease {

    static final int DEFAULT_STRIPES = 64;
    static final int DEFAULT_MAX_REGISTRATIONS_PER_STRIPE = 1024;

    private final Lane[] lanes;

    BoundedReactiveStripedLease() {
        this(DEFAULT_STRIPES, DEFAULT_MAX_REGISTRATIONS_PER_STRIPE);
    }

    BoundedReactiveStripedLease(int stripes, int maxRegistrationsPerStripe) {
        if (Integer.bitCount(stripes) != 1) {
            throw new IllegalArgumentException("reactive lease stripe count must be a power of two");
        }
        if (maxRegistrationsPerStripe <= 0) {
            throw new IllegalArgumentException("reactive lease capacity must be positive");
        }
        lanes = new Lane[stripes];
        for (int index = 0; index < stripes; index++) {
            lanes[index] = new Lane(maxRegistrationsPerStripe);
        }
    }

    <T> Mono<T> withLease(String coordinate, Supplier<Mono<T>> operation) {
        Objects.requireNonNull(coordinate, "coordinate must not be null");
        Objects.requireNonNull(operation, "operation must not be null");
        return Mono.defer(() -> {
            Registration registration = lane(coordinate).register();
            return registration.turn()
                .then(Mono.defer(operation))
                .doFinally(ignored -> registration.release());
        });
    }

    int registrations(String coordinate) {
        return lane(coordinate).registrations();
    }

    private Lane lane(String coordinate) {
        int spread = coordinate.hashCode() ^ (coordinate.hashCode() >>> 16);
        return lanes[spread & (lanes.length - 1)];
    }

    private static final class Lane {
        private final int maximumRegistrations;
        private final AtomicInteger drainWip = new AtomicInteger();
        private Gate head;
        private Gate tail;
        private int registrations;

        private Lane(int maximumRegistrations) {
            this.maximumRegistrations = maximumRegistrations;
        }

        private Registration register() {
            Gate current = new Gate();
            boolean first;
            synchronized (this) {
                if (registrations >= maximumRegistrations) {
                    throw new RejectedExecutionException(
                        "latest-reference reactive lease stripe is saturated");
                }
                first = tail == null;
                if (first) {
                    head = current;
                    current.turnGranted = true;
                } else {
                    tail.next = current;
                }
                tail = current;
                registrations++;
            }
            if (first) {
                current.grantTurn();
            }
            return new Registration(this, current);
        }

        private void release(Gate current) {
            synchronized (this) {
                current.released = true;
            }
            drainReleasedHead();
        }

        /**
         * Iterative work-in-progress draining prevents a synchronous sink callback from recursively
         * subscribing through the complete predecessor history. A release triggered while a turn
         * signal is being emitted merely increments {@code drainWip}; the current drainer consumes
         * it in the same bounded-stack loop.
         */
        private void drainReleasedHead() {
            if (drainWip.getAndIncrement() != 0) {
                return;
            }
            int missed = 1;
            do {
                while (true) {
                    Gate nextToGrant;
                    synchronized (this) {
                        if (head == null || !head.turnGranted || !head.released) {
                            break;
                        }
                        Gate completed = head;
                        head = completed.next;
                        registrations--;
                        completed.next = null;
                        if (head == null) {
                            tail = null;
                            nextToGrant = null;
                        } else {
                            head.turnGranted = true;
                            nextToGrant = head;
                        }
                    }
                    if (nextToGrant != null) {
                        nextToGrant.grantTurn();
                    }
                }
                missed = drainWip.addAndGet(-missed);
            } while (missed != 0);
        }

        private synchronized int registrations() {
            return registrations;
        }
    }

    private static final class Gate {
        private final Sinks.Empty<Void> turn = Sinks.empty();
        private Gate next;
        private boolean turnGranted;
        private boolean released;

        private Mono<Void> awaitTurn() {
            return turn.asMono();
        }

        private void grantTurn() {
            turn.tryEmitEmpty();
        }
    }

    private static final class Registration {
        private final Lane lane;
        private final Gate current;
        private final AtomicBoolean released = new AtomicBoolean();

        private Registration(Lane lane, Gate current) {
            this.lane = lane;
            this.current = current;
        }

        private Mono<Void> turn() {
            return current.awaitTurn();
        }

        private void release() {
            if (released.compareAndSet(false, true)) {
                lane.release(current);
            }
        }
    }
}
