package com.example.magrathea.storageengine.infrastructure.filesystem;

import com.example.magrathea.storageengine.application.port.StorageDeviceCatalog;
import com.example.magrathea.storageengine.domain.valueobject.DeviceHealth;
import com.example.magrathea.storageengine.domain.valueobject.StorageDevice;
import com.example.magrathea.storageengine.domain.valueobject.StorageDeviceId;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

/**
 * Timer-free bounded inspection of configured storage devices and their current filesystem facts.
 *
 * <p>The YAML-backed {@link StorageDeviceCatalog} remains authoritative for configured identity and
 * declared health. This provider does not create a device path or mutate catalog state. It reports
 * only aggregate findings and keeps an opaque durable last-device cursor so a later calendar page
 * can resume in stable identifier order after restart. Losing that cursor merely repeats a finite
 * read-only page.</p>
 *
 * <p>The provider owns no scheduler, thread, subscription, timer, listener, or retry. Filesystem
 * inspection and cursor publication execute on the subscribing system-health worker.</p>
 */
public final class FileSystemStorageDeviceHealthTask {

    private static final String CURSOR_VERSION = "1";
    private static final String CURSOR_FILE_NAME = "storage-device-health.cursor";

    private final StorageDeviceCatalog catalog;
    private final Path cursorPath;
    private final AtomicBoolean persistedCursor;
    private final AtomicReference<DeviceHealthPage> lastPage = new AtomicReference<>();

    public FileSystemStorageDeviceHealthTask(
            StorageDeviceCatalog catalog,
            Path storageRoot) {
        this.catalog = Objects.requireNonNull(catalog, "catalog must not be null");
        Path requiredRoot = Objects.requireNonNull(
                storageRoot, "storageRoot must not be null");
        this.cursorPath = requiredRoot.resolve("metadata")
                .resolve("system-health").resolve(CURSOR_FILE_NAME);
        this.persistedCursor = new AtomicBoolean(Files.isRegularFile(cursorPath));
    }

    /**
     * Discovers one finite page. Catalog enumeration is reactive but the YAML implementation emits
     * its immutable startup snapshot synchronously on the lifecycle-owned maintenance worker.
     */
    public Mono<DeviceHealthPage> runPage(DeviceHealthBudget budget) {
        Objects.requireNonNull(budget, "budget must not be null");
        return Mono.defer(() -> {
            Optional<String> before = currentCursor();
            return catalog.findPageAfter(
                            before.map(StorageDeviceId::of),
                            (long) budget.maximumRecords() + 1L)
                    .collectList()
                    .map(devices -> inspectPage(before, devices, budget));
        });
    }

    /** Constant-time state for Admin/task status; it performs no filesystem access. */
    public boolean cursorPresent() {
        return persistedCursor.get();
    }

    /** Internal restart evidence. Operator status exposes only {@link #cursorPresent()}. */
    public Optional<String> currentCursor() {
        if (!Files.isRegularFile(cursorPath)) {
            persistedCursor.set(false);
            return Optional.empty();
        }
        try {
            Properties properties = new Properties();
            properties.load(new StringReader(Files.readString(cursorPath)));
            if (!CURSOR_VERSION.equals(properties.getProperty("version"))) {
                throw new IllegalStateException(
                        "Unsupported storage-device health cursor version");
            }
            String encoded = required(properties, "afterDeviceIdBase64");
            String decoded = new String(
                    Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
            if (decoded.isBlank()) {
                throw new IllegalStateException(
                        "Storage-device health cursor identity is blank");
            }
            persistedCursor.set(true);
            return Optional.of(decoded);
        } catch (IllegalArgumentException malformed) {
            throw new IllegalStateException(
                    "Malformed storage-device health cursor", malformed);
        } catch (IOException error) {
            throw new UncheckedIOException(
                    "Failed to read storage-device health cursor", error);
        }
    }

    public Optional<DeviceHealthPage> lastPage() {
        return Optional.ofNullable(lastPage.get());
    }

    private synchronized DeviceHealthPage inspectPage(
            Optional<String> before,
            List<StorageDevice> candidates,
            DeviceHealthBudget budget) {
        Instant startedAt = Instant.now();
        List<String> inspected = new ArrayList<>();
        Map<String, Long> categories = new LinkedHashMap<>();
        long blocked = 0;
        long failed = 0;
        String stopReason = "NONE";

        for (StorageDevice device : candidates) {
            if (budget.foregroundPressure().getAsBoolean()) {
                stopReason = "FOREGROUND_PRESSURE";
                break;
            }
            if (!Instant.now().isBefore(budget.cycleDeadline())) {
                stopReason = "CYCLE_DEADLINE";
                break;
            }
            if (inspected.size() >= budget.maximumRecords()) {
                stopReason = "RECORD_LIMIT";
                break;
            }

            DeviceInspection observation = inspect(device);
            inspected.add(device.id().value());
            if (observation.blocked()) {
                blocked++;
            }
            if (observation.failed()) {
                failed++;
            }
            observation.categories().forEach((category, count) ->
                    categories.merge(category, count, Long::sum));
        }

        boolean incomplete = !"NONE".equals(stopReason);
        Optional<String> after = inspected.isEmpty()
                ? before : Optional.of(inspected.getLast());
        DeviceHealthPage page = new DeviceHealthPage(
                startedAt,
                Instant.now(),
                List.copyOf(inspected),
                candidates.size(),
                inspected.size(),
                blocked,
                failed,
                incomplete,
                stopReason,
                Map.copyOf(categories),
                incomplete ? after : Optional.empty());
        publishCursor(before, page);
        lastPage.set(page);
        return page;
    }

    private static DeviceInspection inspect(StorageDevice device) {
        Map<String, Long> categories = new LinkedHashMap<>();
        if (device.health() == DeviceHealth.DEGRADED) {
            categories.put("CONFIGURED_DEGRADED", 1L);
        } else if (device.health() == DeviceHealth.UNAVAILABLE) {
            categories.put("CONFIGURED_UNAVAILABLE", 1L);
        }

        try {
            Path path = Path.of(device.storagePath());
            if (!Files.isDirectory(path)) {
                categories.put("PATH_MISSING_OR_NOT_DIRECTORY", 1L);
            } else if (!Files.isReadable(path)) {
                categories.put("PATH_NOT_READABLE", 1L);
            } else {
                try {
                    FileStore fileStore = Files.getFileStore(path);
                    if (fileStore.isReadOnly()) {
                        categories.put("FILESYSTEM_READ_ONLY", 1L);
                    }
                    // Force the provider to observe current filesystem capacity facts without
                    // treating the YAML capacity declaration as mutable runtime authority.
                    fileStore.getUsableSpace();
                } catch (IOException factFailure) {
                    categories.put("FILESYSTEM_FACT_UNAVAILABLE", 1L);
                    return new DeviceInspection(true, true, Map.copyOf(categories));
                }
            }
        } catch (InvalidPathException invalidPath) {
            categories.put("PATH_INVALID", 1L);
        }
        return new DeviceInspection(!categories.isEmpty(), false, Map.copyOf(categories));
    }

    private void publishCursor(
            Optional<String> before,
            DeviceHealthPage page) {
        if (!page.incomplete()) {
            deleteCursor();
            return;
        }
        Optional<String> after = page.nextCursor();
        if (after.isEmpty() || after.equals(before)) {
            return;
        }
        writeCursor(after.orElseThrow());
    }

    private void writeCursor(String afterDeviceId) {
        Path parent = cursorPath.getParent();
        Path temporary = parent.resolve(CURSOR_FILE_NAME + ".tmp." + UUID.randomUUID());
        String encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(
                afterDeviceId.getBytes(StandardCharsets.UTF_8));
        String body = "version=" + CURSOR_VERSION + "\n"
                + "afterDeviceIdBase64=" + encoded + "\n";
        try {
            FileSystemDurability.createDirectoriesDurably(parent);
            FileSystemDurability.writeAndForceNew(
                    temporary, body.getBytes(StandardCharsets.UTF_8));
            FileSystemDurability.atomicReplaceAndForceParent(temporary, cursorPath);
            persistedCursor.set(true);
        } catch (IOException error) {
            try {
                Files.deleteIfExists(temporary);
            } catch (IOException ignored) {
                // A later storage-root sweep may remove an unpublished temporary cursor.
            }
            throw new UncheckedIOException(
                    "Failed to publish storage-device health cursor", error);
        }
    }

    private void deleteCursor() {
        if (!Files.exists(cursorPath)) {
            persistedCursor.set(false);
            return;
        }
        try {
            FileSystemDurability.deleteAndForceParent(cursorPath);
            persistedCursor.set(false);
        } catch (IOException error) {
            throw new UncheckedIOException(
                    "Failed to remove completed storage-device health cursor", error);
        }
    }

    private static String required(Properties properties, String name) {
        String value = properties.getProperty(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Storage-device health cursor field is missing: " + name);
        }
        return value;
    }

    public record DeviceHealthBudget(
            int maximumRecords,
            Instant cycleDeadline,
            BooleanSupplier foregroundPressure) {
        public DeviceHealthBudget {
            if (maximumRecords <= 0) {
                throw new IllegalArgumentException(
                        "device-health maximum records must be positive");
            }
            Objects.requireNonNull(cycleDeadline,
                    "cycleDeadline must not be null");
            Objects.requireNonNull(foregroundPressure,
                    "foregroundPressure must not be null");
        }
    }

    /** Internal page evidence. Device identities are never mapped to operator status. */
    public record DeviceHealthPage(
            Instant startedAt,
            Instant completedAt,
            List<String> inspectedDeviceIds,
            long catalogEntriesRead,
            long scanned,
            long blocked,
            long failed,
            boolean incomplete,
            String stopReason,
            Map<String, Long> findingCategories,
            Optional<String> nextCursor) {
        public DeviceHealthPage {
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(completedAt, "completedAt must not be null");
            inspectedDeviceIds = List.copyOf(inspectedDeviceIds);
            stopReason = Objects.requireNonNull(stopReason,
                    "stopReason must not be null");
            findingCategories = Map.copyOf(findingCategories);
            nextCursor = Objects.requireNonNull(nextCursor,
                    "nextCursor must not be null");
            if (catalogEntriesRead < 0 || scanned < 0 || blocked < 0 || failed < 0
                    || scanned > catalogEntriesRead
                    || blocked > scanned || failed > scanned) {
                throw new IllegalArgumentException(
                        "device-health page counters are inconsistent");
            }
            if (scanned != inspectedDeviceIds.size()) {
                throw new IllegalArgumentException(
                        "device-health scanned count and identities differ");
            }
            if (incomplete == "NONE".equals(stopReason)) {
                throw new IllegalArgumentException(
                        "device-health incomplete state and stop reason must agree");
            }
            if (!incomplete && nextCursor.isPresent()) {
                throw new IllegalArgumentException(
                        "completed device-health page cannot retain a cursor");
            }
        }
    }

    private record DeviceInspection(
            boolean blocked,
            boolean failed,
            Map<String, Long> categories) {
    }
}
