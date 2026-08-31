package com.example.magrathea.bootstrap;

import com.example.magrathea.s3api.maintenance.LocalMultipartOrphanCleanupTask;
import reactor.core.publisher.Mono;

import java.util.Objects;

/** Maps bounded state-free multipart cleanup evidence into sanitized task status. */
public final class MultipartOrphanCleanupSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-orphan-multipart-cleanup";

    private final LocalMultipartOrphanCleanupTask provider;

    public MultipartOrphanCleanupSystemTask(
            LocalMultipartOrphanCleanupTask provider) {
        this.provider = Objects.requireNonNull(
                provider, "provider must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 57;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(true, provider.cursorPresent());
    }

    @Override
    public Mono<Result> run(Context context) {
        var budget = new LocalMultipartOrphanCleanupTask.OrphanCleanupBudget(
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
                        ? "NONE" : "MultipartOrphanCleanupFailure",
                page.incomplete() ? page.stopReason() : "NONE"));
    }

    private static String outcome(
            LocalMultipartOrphanCleanupTask.OrphanCleanupPage page) {
        if (page.failed() > 0) {
            return page.incomplete()
                    ? "INCOMPLETE_WITH_FAILURES" : "COMPLETED_WITH_FAILURES";
        }
        if ("FOREGROUND_PRESSURE".equals(page.stopReason())) {
            return "PAUSED_FOR_FOREGROUND";
        }
        if (!page.incomplete() && page.blocked() > 0) {
            return "COMPLETED_WITH_BLOCKS";
        }
        return page.incomplete() ? "INCOMPLETE" : "COMPLETED";
    }
}
