package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.BucketCapacityPort;
import com.example.magrathea.storageengine.application.port.BucketQuotaExceededException;
import com.example.magrathea.storageengine.application.port.ConfiguredBucketCapacityAuditSource;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Filesystem-backed bucket quota and rejection ledger with reference-derived used bytes.
 *
 * <p>Durable latest-object references are the commit authority for logical usage. The ledger
 * persists quota and rejection telemetry; its used-byte field is only a compatible snapshot and
 * is cleared and reconstructed from references on every process start.</p>
 */
public final class FileSystemBucketCapacityStore
        implements BucketCapacityPort, ConfiguredBucketCapacityAuditSource {
    static final int LEGACY_SCHEMA_VERSION = 0;
    static final int CURRENT_SCHEMA_VERSION = 1;
    static final String SCHEMA_VERSION_PROPERTY = "capacity.schemaVersion";

    private final Path ledger;
    private final Object monitor = new Object();
    private final Map<String, MutableCapacity> capacities = new HashMap<>();
    private final Map<String, Reservation> reservations = new HashMap<>();
    private final Map<String, AtomicReference<BucketCapacity>> maintenanceObservations =
            new ConcurrentHashMap<>();
    private final Set<String> durablyConfiguredBuckets = ConcurrentHashMap.newKeySet();
    private final ConcurrentSkipListMap<String, AtomicReference<BucketCapacity>>
            configuredCapacityObservations = new ConcurrentSkipListMap<>();
    private final String configuredCapacityProcessEpoch = UUID.randomUUID().toString();
    private final AtomicInteger activeConfiguredCapacityMutations = new AtomicInteger();
    private final AtomicLong configuredCapacityGeneration = new AtomicLong();

    public FileSystemBucketCapacityStore(Path storageRoot) {
        this.ledger = storageRoot.resolve("metadata").resolve("bucket-capacity.properties");
        boolean staleReservations = load();
        clearDerivedUsageBeforeReconciliation();
        reconcileExistingReferences(storageRoot.resolve("metadata").resolve("s3-object-references"));
        if (staleReservations) {
            // Rewrite only a legacy transient-reservation snapshot. The write also records the
            // freshly reconstructed usage, but future object commits do not publish this cache.
            persist();
            durablyConfiguredBuckets.addAll(capacities.keySet());
        }
        publishAllMaintenanceSnapshots();
        // Reservations are process-local. Committed usage survives through authoritative latest
        // references, including a crash after reference publication but before commit() returns.
    }

    @Override
    public Mono<Reservation> reserve(
            String bucket, String objectKey, long requestedBytes, long replacedBytes) {
        return inMemory(() -> {
            if (requestedBytes < 0 || replacedBytes < 0) {
                throw new IllegalArgumentException("Capacity reservation byte counts must be non-negative");
            }
            synchronized (monitor) {
                MutableCapacity state = capacities.computeIfAbsent(bucket, ignored -> new MutableCapacity());
                long credit = Math.min(replacedBytes, state.usedBytes);
                long netReservation = Math.max(0, requestedBytes - credit);
                if (state.quotaBytes >= 0
                        && state.usedBytes + state.reservedBytes + netReservation > state.quotaBytes) {
                    state.rejectedReservations++;
                    state.lastRejectedBytes = requestedBytes;
                    throw new BucketQuotaExceededException(snapshot(bucket, state), requestedBytes);
                }
                state.reservedBytes += netReservation;
                Reservation reservation = new Reservation(
                        UUID.randomUUID().toString(), bucket, objectKey, requestedBytes, credit);
                reservations.put(reservation.id(), reservation);
                publishMaintenanceSnapshot(bucket, state);
                // In-flight reservations are process-local and intentionally vanish on restart.
                return reservation;
            }
        }).onErrorResume(BucketQuotaExceededException.class,
            this::persistRejectionAndPropagate);
    }

    @Override
    public Mono<Reservation> resize(Reservation reservation, long requestedBytes) {
        return inMemory(() -> {
            if (requestedBytes < 0) {
                throw new IllegalArgumentException("requestedBytes must be non-negative");
            }
            synchronized (monitor) {
                Reservation active = reservations.get(reservation.id());
                if (active == null) {
                    throw new IllegalStateException("Unknown or completed capacity reservation: " + reservation.id());
                }
                MutableCapacity state = capacities.get(active.bucket());
                long oldNet = Math.max(0, active.requestedBytes() - active.replacedBytes());
                long newNet = Math.max(0, requestedBytes - active.replacedBytes());
                long projectedReserved = state.reservedBytes - oldNet + newNet;
                if (state.quotaBytes >= 0 && state.usedBytes + projectedReserved > state.quotaBytes) {
                    state.rejectedReservations++;
                    state.lastRejectedBytes = requestedBytes;
                    throw new BucketQuotaExceededException(snapshot(active.bucket(), state), requestedBytes);
                }
                Reservation resized = new Reservation(active.id(), active.bucket(), active.objectKey(),
                        requestedBytes, active.replacedBytes());
                reservations.put(resized.id(), resized);
                state.reservedBytes = projectedReserved;
                publishMaintenanceSnapshot(active.bucket(), state);
                // Resize changes only process-local admission state.
                return resized;
            }
        }).onErrorResume(BucketQuotaExceededException.class,
            this::persistRejectionAndPropagate);
    }

    @Override
    public Mono<BucketCapacity> configureQuota(String bucket, long quotaBytes) {
        return blocking(() -> {
            activeConfiguredCapacityMutations.incrementAndGet();
            try {
                if (quotaBytes < 0) {
                    throw new IllegalArgumentException("quotaBytes must be non-negative");
                }
                synchronized (monitor) {
                    MutableCapacity state = capacities.computeIfAbsent(bucket, ignored -> new MutableCapacity());
                    if (state.usedBytes + state.reservedBytes > quotaBytes) {
                        throw new IllegalArgumentException("quotaBytes is below current used plus reserved bytes");
                    }
                    state.quotaBytes = quotaBytes;
                    persist();
                    markCurrentEntriesDurable();
                    publishMaintenanceSnapshot(bucket, state);
                    return snapshot(bucket, state);
                }
            } finally {
                configuredCapacityGeneration.incrementAndGet();
                activeConfiguredCapacityMutations.decrementAndGet();
            }
        });
    }

    @Override
    public Mono<BucketCapacity> capacity(String bucket) {
        return inMemory(() -> {
            synchronized (monitor) {
                MutableCapacity state = capacities.computeIfAbsent(
                        bucket, ignored -> new MutableCapacity());
                publishMaintenanceSnapshot(bucket, state);
                return snapshot(bucket, state);
            }
        });
    }

    @Override
    public Optional<BucketCapacity> maintenanceSnapshot(String bucket) {
        AtomicReference<BucketCapacity> observation =
                maintenanceObservations.get(bucket);
        return observation == null
                ? Optional.empty() : Optional.ofNullable(observation.get());
    }

    @Override
    public ConfiguredCapacityPage configuredCapacityAuditPageAfter(
            Optional<String> afterExclusive, long maximumRecords) {
        if (maximumRecords <= 0) {
            throw new IllegalArgumentException(
                    "configured capacity audit maximumRecords must be positive");
        }
        String epochBefore = configuredCapacityProcessEpoch;
        long generationBefore = configuredCapacityGeneration.get();
        int activeBefore = activeConfiguredCapacityMutations.get();
        var source = afterExclusive
                .map(bucket -> configuredCapacityObservations.tailMap(bucket, false))
                .orElse(configuredCapacityObservations);
        var records = new java.util.ArrayList<ConfiguredCapacityObservation>(
                (int) Math.min(maximumRecords, 256L));
        var iterator = source.entrySet().iterator();
        while (iterator.hasNext() && records.size() < maximumRecords) {
            var entry = iterator.next();
            BucketCapacity snapshot = entry.getValue().get();
            if (snapshot != null) {
                records.add(toConfiguredObservation(snapshot));
            }
        }
        int activeAfter = activeConfiguredCapacityMutations.get();
        long generationAfter = configuredCapacityGeneration.get();
        boolean stable = activeBefore == 0
                && activeAfter == 0
                && generationBefore == generationAfter;
        return new ConfiguredCapacityPage(
                new ConfiguredCapacityIdentity(epochBefore, generationBefore),
                List.copyOf(records), stable);
    }

    @Override
    public ConfiguredCapacityState currentConfiguredCapacityAuditState() {
        String epochBefore = configuredCapacityProcessEpoch;
        long generationBefore = configuredCapacityGeneration.get();
        int activeBefore = activeConfiguredCapacityMutations.get();
        int activeAfter = activeConfiguredCapacityMutations.get();
        long generationAfter = configuredCapacityGeneration.get();
        return new ConfiguredCapacityState(
                new ConfiguredCapacityIdentity(epochBefore, generationBefore),
                activeBefore == 0
                        && activeAfter == 0
                        && generationBefore == generationAfter);
    }

    @Override
    public Mono<BucketCapacity> commit(Reservation reservation, long committedBytes) {
        return inMemory(() -> {
            synchronized (monitor) {
                Reservation active = reservations.get(reservation.id());
                if (active == null) {
                    throw new IllegalStateException("Unknown or completed capacity reservation: " + reservation.id());
                }
                MutableCapacity state = capacities.get(active.bucket());
                long ownReservation = Math.max(0, active.requestedBytes() - active.replacedBytes());
                long projectedUsed = Math.max(0, state.usedBytes - active.replacedBytes()) + committedBytes;
                long otherReservations = state.reservedBytes - ownReservation;
                if (state.quotaBytes >= 0 && projectedUsed + otherReservations > state.quotaBytes) {
                    state.rejectedReservations++;
                    state.lastRejectedBytes = committedBytes;
                    throw new BucketQuotaExceededException(snapshot(active.bucket(), state), committedBytes);
                }
                reservations.remove(reservation.id());
                state.reservedBytes -= ownReservation;
                state.usedBytes = projectedUsed;
                publishMaintenanceSnapshot(active.bucket(), state);
                // Latest object references are already durable before this call. Used bytes are
                // derived process state and are reconstructed from those references on restart.
                return snapshot(active.bucket(), state);
            }
        }).onErrorResume(BucketQuotaExceededException.class,
            this::persistRejectionAndPropagate);
    }

    @Override
    public Mono<Void> release(Reservation reservation) {
        return inMemory(() -> {
            synchronized (monitor) {
                Reservation active = reservations.remove(reservation.id());
                if (active != null) {
                    MutableCapacity state = capacities.get(active.bucket());
                    state.reservedBytes -= Math.max(0, active.requestedBytes() - active.replacedBytes());
                    publishMaintenanceSnapshot(active.bucket(), state);
                    // Release changes only process-local admission state.
                }
                return null;
            }
        }).then();
    }

    private <T> Mono<T> inMemory(java.util.concurrent.Callable<T> callable) {
        return Mono.fromCallable(callable);
    }

    private <T> Mono<T> persistRejectionAndPropagate(
            BucketQuotaExceededException rejection) {
        return blocking(() -> {
            activeConfiguredCapacityMutations.incrementAndGet();
            try {
                synchronized (monitor) {
                    persist();
                    markCurrentEntriesDurable();
                    MutableCapacity state = capacities.get(
                            rejection.capacity().bucket());
                    if (state != null) {
                        publishMaintenanceSnapshot(
                                rejection.capacity().bucket(), state);
                    }
                }
                return Boolean.TRUE;
            } finally {
                configuredCapacityGeneration.incrementAndGet();
                activeConfiguredCapacityMutations.decrementAndGet();
            }
        }).then(Mono.error(rejection));
    }

    private <T> Mono<T> blocking(java.util.concurrent.Callable<T> callable) {
        return Mono.fromCallable(callable).subscribeOn(Schedulers.boundedElastic());
    }

    private BucketCapacity snapshot(String bucket, MutableCapacity state) {
        return new BucketCapacity(bucket, state.usedBytes, state.reservedBytes,
                state.quotaBytes, state.rejectedReservations, state.lastRejectedBytes);
    }

    private void publishAllMaintenanceSnapshots() {
        synchronized (monitor) {
            capacities.forEach(this::publishMaintenanceSnapshot);
        }
    }

    private void publishMaintenanceSnapshot(
            String bucket, MutableCapacity state) {
        BucketCapacity snapshot = snapshot(bucket, state);
        maintenanceObservations.computeIfAbsent(
                bucket, ignored -> new AtomicReference<>()).set(snapshot);
        if (durablyConfiguredBuckets.contains(bucket)) {
            publishConfiguredCapacitySnapshot(bucket, snapshot);
        }
    }

    private void publishConfiguredCapacitySnapshot(
            String bucket, BucketCapacity snapshot) {
        activeConfiguredCapacityMutations.incrementAndGet();
        try {
            configuredCapacityObservations.computeIfAbsent(
                    bucket, ignored -> new AtomicReference<>()).set(snapshot);
        } finally {
            configuredCapacityGeneration.incrementAndGet();
            activeConfiguredCapacityMutations.decrementAndGet();
        }
    }

    private void markCurrentEntriesDurable() {
        capacities.forEach((bucket, state) -> {
            if (durablyConfiguredBuckets.add(bucket)) {
                publishConfiguredCapacitySnapshot(bucket, snapshot(bucket, state));
            }
        });
    }

    private static ConfiguredCapacityObservation toConfiguredObservation(
            BucketCapacity snapshot) {
        return new ConfiguredCapacityObservation(
                snapshot.bucket(), snapshot.usedBytes(), snapshot.reservedBytes(),
                snapshot.quotaBytes(), snapshot.rejectedReservations(),
                snapshot.lastRejectedBytes());
    }

    /** Returns whether a legacy non-zero reservation snapshot must be rewritten. */
    private boolean load() {
        synchronized (monitor) {
            if (!Files.isRegularFile(ledger)) {
                return false;
            }
            Properties properties = new Properties();
            try (var input = Files.newInputStream(ledger)) {
                properties.load(input);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to load bucket capacity ledger: " + ledger, e);
            }
            readSchemaVersion(properties);
            properties.stringPropertyNames().stream()
                    .filter(name -> !SCHEMA_VERSION_PROPERTY.equals(name))
                    .filter(name -> name.lastIndexOf('.') > 0)
                    .map(name -> name.substring(0, name.lastIndexOf('.')))
                    .distinct()
                    .forEach(bucket -> {
                        capacities.put(bucket, new MutableCapacity(
                                number(properties, bucket + ".usedBytes", 0),
                                0,
                                number(properties, bucket + ".quotaBytes", -1),
                                number(properties, bucket + ".rejectedReservations", 0),
                                number(properties, bucket + ".lastRejectedBytes", 0)));
                        durablyConfiguredBuckets.add(bucket);
                    });
            return properties.stringPropertyNames().stream()
                    .filter(name -> name.endsWith(".reservedBytes"))
                    .anyMatch(name -> number(properties, name, 0) != 0);
        }
    }

    private void clearDerivedUsageBeforeReconciliation() {
        synchronized (monitor) {
            capacities.values().forEach(state -> {
                state.usedBytes = 0;
                state.reservedBytes = 0;
            });
            reservations.clear();
        }
    }

    private void reconcileExistingReferences(Path referencesRoot) {
        if (!Files.isDirectory(referencesRoot)) {
            return;
        }
        synchronized (monitor) {
            try (var references = Files.walk(referencesRoot)) {
                references.filter(Files::isRegularFile)
                        .filter(path -> path.getFileName().toString().endsWith(".properties"))
                        .forEach(path -> {
                            Properties properties = new Properties();
                            try (var input = Files.newInputStream(path)) {
                                properties.load(input);
                            } catch (IOException error) {
                                throw new UncheckedIOException(
                                        "Failed to reconcile object reference capacity: " + path, error);
                            }
                            String bucket = properties.getProperty("bucket");
                            long size = Long.parseLong(properties.getProperty("size", "0"));
                            if (bucket != null && !bucket.isBlank() && size >= 0) {
                                capacities.computeIfAbsent(bucket, ignored -> new MutableCapacity()).usedBytes += size;
                            }
                        });
            } catch (IOException error) {
                throw new UncheckedIOException("Failed to reconcile existing bucket capacity", error);
            }
        }
    }

    private void persist() {
        try {
            FileSystemDurability.createDirectoriesDurably(ledger.getParent());
            Properties properties = new Properties();
            properties.setProperty(SCHEMA_VERSION_PROPERTY, Integer.toString(CURRENT_SCHEMA_VERSION));
            capacities.forEach((bucket, state) -> {
                properties.setProperty(bucket + ".usedBytes", Long.toString(state.usedBytes));
                // Reservations have no restart authority and are never persisted by new writers.
                properties.setProperty(bucket + ".reservedBytes", "0");
                properties.setProperty(bucket + ".quotaBytes", Long.toString(state.quotaBytes));
                properties.setProperty(bucket + ".rejectedReservations", Long.toString(state.rejectedReservations));
                properties.setProperty(bucket + ".lastRejectedBytes", Long.toString(state.lastRejectedBytes));
            });
            Path temporary = ledger.resolveSibling(ledger.getFileName() + ".tmp." + UUID.randomUUID());
            try {
                try (var output = Files.newOutputStream(temporary, StandardOpenOption.CREATE_NEW)) {
                    properties.store(output, "Magrathea durable bucket logical-byte capacity ledger");
                }
                FileSystemDurability.forceFile(temporary);
                FileSystemDurability.atomicReplaceAndForceParent(temporary, ledger);
            } finally {
                try {
                    Files.deleteIfExists(temporary);
                } catch (IOException ignored) {
                    // Recovery ignores unpublished temp names; preserve the primary outcome.
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to persist bucket capacity ledger: " + ledger, e);
        }
    }

    private int readSchemaVersion(Properties properties) {
        String rawVersion = properties.getProperty(SCHEMA_VERSION_PROPERTY);
        if (rawVersion == null) {
            return LEGACY_SCHEMA_VERSION;
        }
        int version;
        try {
            version = Integer.parseInt(rawVersion.trim());
        } catch (NumberFormatException error) {
            throw new IllegalArgumentException(
                    "Invalid bucket capacity ledger schema version '" + rawVersion + "': " + ledger, error);
        }
        if (version != LEGACY_SCHEMA_VERSION && version != CURRENT_SCHEMA_VERSION) {
            throw new IllegalArgumentException(
                    "Unsupported bucket capacity ledger schema version " + version + ": " + ledger
                            + "; supported versions are " + LEGACY_SCHEMA_VERSION
                            + " and " + CURRENT_SCHEMA_VERSION);
        }
        return version;
    }

    private static long number(Properties properties, String name, long fallback) {
        return Long.parseLong(properties.getProperty(name, Long.toString(fallback)));
    }

    private static final class MutableCapacity {
        long usedBytes;
        long reservedBytes;
        long quotaBytes = -1;
        long rejectedReservations;
        long lastRejectedBytes;

        MutableCapacity() { }
        MutableCapacity(long usedBytes, long reservedBytes, long quotaBytes,
                long rejectedReservations, long lastRejectedBytes) {
            this.usedBytes = usedBytes;
            this.reservedBytes = reservedBytes;
            this.quotaBytes = quotaBytes;
            this.rejectedReservations = rejectedReservations;
            this.lastRejectedBytes = lastRejectedBytes;
        }
    }
}
