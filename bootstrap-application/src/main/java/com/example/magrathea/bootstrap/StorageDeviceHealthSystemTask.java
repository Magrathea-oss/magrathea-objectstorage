package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemStorageDeviceHealthTask;
import reactor.core.publisher.Mono;

import java.util.Objects;

/** Maps bounded filesystem device observations into sanitized system-health task status. */
public final class StorageDeviceHealthSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-storage-device-health";

    private final FileSystemStorageDeviceHealthTask provider;

    public StorageDeviceHealthSystemTask(
            FileSystemStorageDeviceHealthTask provider) {
        this.provider = Objects.requireNonNull(
                provider, "provider must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 65;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(true, provider.cursorPresent());
    }

    @Override
    public Mono<Result> run(Context context) {
        var budget = new FileSystemStorageDeviceHealthTask.DeviceHealthBudget(
                context.maximumRecords(),
                context.cycleDeadline(),
                context.foregroundPressure());
        return provider.runPage(budget).map(page -> new Result(
                id(),
                outcome(page),
                page.scanned(),
                0,
                0,
                0,
                page.blocked(),
                page.failed(),
                0,
                page.incomplete(),
                page.failed() == 0
                        ? "NONE" : "StorageDeviceHealthInspectionFailure",
                page.incomplete() ? page.stopReason() : "NONE"));
    }

    private static String outcome(
            FileSystemStorageDeviceHealthTask.DeviceHealthPage page) {
        if (page.failed() > 0) {
            return page.incomplete()
                    ? "INCOMPLETE_WITH_FAILURES" : "COMPLETED_WITH_FAILURES";
        }
        if (page.blocked() > 0) {
            return page.incomplete()
                    ? "INCOMPLETE_WITH_FINDINGS" : "COMPLETED_WITH_FINDINGS";
        }
        return page.incomplete() ? "INCOMPLETE" : "COMPLETED";
    }
}
