package com.example.magrathea.bootstrap;

import com.example.magrathea.s3api.maintenance.LocalMultipartUploadCleanupTask;
import reactor.core.publisher.Mono;

import java.util.Objects;

/** Maps bounded local multipart expiry evidence into sanitized system-health task status. */
public final class MultipartUploadCleanupSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-expired-multipart-cleanup";

    private final LocalMultipartUploadCleanupTask provider;

    public MultipartUploadCleanupSystemTask(
            LocalMultipartUploadCleanupTask provider) {
        this.provider = Objects.requireNonNull(
                provider, "provider must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 55;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(true, provider.cursorPresent());
    }

    @Override
    public Mono<Result> run(Context context) {
        var budget = new LocalMultipartUploadCleanupTask.MultipartCleanupBudget(
                context.maximumRecords(),
                context.maximumDeletions(),
                context.cycleDeadline(),
                context.foregroundPressure());
        return provider.runPage(budget).map(page -> new Result(
                id(),
                outcome(page),
                page.scanned(),
                0,
                page.deleted(),
                page.skipped(),
                page.blocked(),
                page.failed(),
                0,
                page.incomplete(),
                page.failed() == 0
                        ? "NONE" : "MultipartCleanupFailure",
                page.incomplete() ? page.stopReason() : "NONE"));
    }

    private static String outcome(
            LocalMultipartUploadCleanupTask.MultipartCleanupPage page) {
        if (page.failed() > 0) {
            return page.incomplete()
                    ? "INCOMPLETE_WITH_FAILURES" : "COMPLETED_WITH_FAILURES";
        }
        if ("FOREGROUND_PRESSURE".equals(page.stopReason())) {
            return "PAUSED_FOR_FOREGROUND";
        }
        return page.incomplete() ? "INCOMPLETE" : "COMPLETED";
    }
}
