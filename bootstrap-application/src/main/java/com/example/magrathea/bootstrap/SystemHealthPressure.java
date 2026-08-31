package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.application.port.FilesystemAsyncIoPressure;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;

/**
 * Constant-time pressure observation polled only by the system-health calendar.
 * Foreground requests update their existing capacity gauge but never signal maintenance.
 */
public final class SystemHealthPressure implements BooleanSupplier {

    public static final String ACTIVE_S3_REQUEST_LIMIT = "ACTIVE_S3_REQUEST_LIMIT";
    public static final String FILESYSTEM_AIO_ACTIVE_LIMIT = "FILESYSTEM_AIO_ACTIVE_LIMIT";
    public static final String FILESYSTEM_AIO_QUEUE_LIMIT = "FILESYSTEM_AIO_QUEUE_LIMIT";

    private final SystemHealthProperties properties;
    private final IntSupplier activeS3Requests;
    private final FilesystemAsyncIoPressure filesystemAio;

    public SystemHealthPressure(
            SystemHealthProperties properties,
            IntSupplier activeS3Requests,
            ExecutorService filesystemAio) {
        this.properties = Objects.requireNonNull(properties, "properties");
        this.activeS3Requests = Objects.requireNonNull(
                activeS3Requests, "activeS3Requests");
        Objects.requireNonNull(filesystemAio, "filesystemAio");
        this.filesystemAio = filesystemAio instanceof FilesystemAsyncIoPressure observed
                ? observed : null;
    }

    /** Atomic/counter-only observation; this performs no filesystem or request I/O. */
    public Snapshot snapshot() {
        int activeRequests = Math.max(0, activeS3Requests.getAsInt());
        int activeAioTasks = filesystemAio == null
                ? -1 : Math.max(0, filesystemAio.activeTasks());
        int queuedAioTasks = filesystemAio == null
                ? -1 : Math.max(0, filesystemAio.queuedTasks());
        List<String> reasons = new ArrayList<>(3);
        if (activeRequests >= properties.getActiveS3RequestPressureThreshold()) {
            reasons.add(ACTIVE_S3_REQUEST_LIMIT);
        }
        if (activeAioTasks >= properties.getFilesystemAioActivePressureThreshold()) {
            reasons.add(FILESYSTEM_AIO_ACTIVE_LIMIT);
        }
        if (queuedAioTasks >= properties.getFilesystemAioQueuePressureThreshold()) {
            reasons.add(FILESYSTEM_AIO_QUEUE_LIMIT);
        }
        return new Snapshot(
                activeRequests,
                properties.getActiveS3RequestPressureThreshold(),
                activeAioTasks,
                properties.getFilesystemAioActivePressureThreshold(),
                queuedAioTasks,
                properties.getFilesystemAioQueuePressureThreshold(),
                List.copyOf(reasons));
    }

    @Override
    public boolean getAsBoolean() {
        return snapshot().busy();
    }

    public record Snapshot(
            int activeS3Requests,
            int activeS3RequestThreshold,
            int activeFilesystemAioTasks,
            int activeFilesystemAioTaskThreshold,
            int queuedFilesystemAioTasks,
            int queuedFilesystemAioTaskThreshold,
            List<String> reasons) {
        public Snapshot {
            reasons = List.copyOf(reasons);
        }

        public boolean busy() {
            return !reasons.isEmpty();
        }
    }
}
