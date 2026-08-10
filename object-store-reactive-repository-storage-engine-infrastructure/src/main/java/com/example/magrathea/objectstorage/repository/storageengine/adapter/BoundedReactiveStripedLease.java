package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.Objects;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Cancellation-aware non-blocking serialization for latest-reference read-compose-write cycles.
 * A finite number of subscribed operations may wait on each stripe; no worker is parked while a
 * predecessor's asynchronous file write is in flight.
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
            return registration.predecessor()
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
        private Gate tail;
        private int registrations;

        private Lane(int maximumRegistrations) {
            this.maximumRegistrations = maximumRegistrations;
        }

        private synchronized Registration register() {
            if (registrations >= maximumRegistrations) {
                throw new RejectedExecutionException(
                    "latest-reference reactive lease stripe is saturated");
            }
            Gate predecessor = tail;
            Gate current = new Gate(predecessor);
            tail = current;
            registrations++;
            return new Registration(this, predecessor, current);
        }

        private synchronized void unregister() {
            registrations--;
        }

        private synchronized void clearTailIfIdle() {
            if (registrations == 0) {
                tail = null;
            }
        }

        private synchronized int registrations() {
            return registrations;
        }
    }

    private static final class Gate {
        private final Sinks.Empty<Void> released = Sinks.empty();
        private final Mono<Void> completion;

        private Gate(Gate predecessor) {
            completion = (predecessor == null
                ? Mono.<Void>empty()
                : predecessor.completion).then(released.asMono());
        }
    }

    private static final class Registration {
        private final Lane lane;
        private final Gate predecessor;
        private final Gate current;
        private final AtomicBoolean released = new AtomicBoolean();

        private Registration(Lane lane, Gate predecessor, Gate current) {
            this.lane = lane;
            this.predecessor = predecessor;
            this.current = current;
        }

        private Mono<Void> predecessor() {
            return predecessor == null ? Mono.empty() : predecessor.completion;
        }

        private void release() {
            if (!released.compareAndSet(false, true)) {
                return;
            }
            lane.unregister();
            current.released.tryEmitEmpty();
            lane.clearTailIfIdle();
        }
    }
}
