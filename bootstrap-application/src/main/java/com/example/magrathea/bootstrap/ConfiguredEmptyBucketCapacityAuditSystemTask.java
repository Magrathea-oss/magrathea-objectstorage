package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.LocalConfiguredEmptyBucketCapacityAuditTask;
import reactor.core.publisher.Mono;

import java.util.Objects;

/** Maps bounded configured-empty capacity findings into sanitized calendar task status. */
public final class ConfiguredEmptyBucketCapacityAuditSystemTask
        implements SystemHealthTask {

    public static final String TASK_ID =
            "local-configured-empty-capacity-audit";

    private final LocalConfiguredEmptyBucketCapacityAuditTask provider;

    public ConfiguredEmptyBucketCapacityAuditSystemTask(
            LocalConfiguredEmptyBucketCapacityAuditTask provider) {
        this.provider = Objects.requireNonNull(
                provider, "provider must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 61;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(true, provider.cursorPresent());
    }

    @Override
    public Mono<Result> run(Context context) {
        var budget = new LocalConfiguredEmptyBucketCapacityAuditTask
                .ConfiguredCapacityAuditBudget(
                        context.maximumRecords(),
                        context.cycleDeadline(),
                        context.foregroundPressure());
        return provider.runPage(budget).map(page -> new Result(
                id(), outcome(page), page.scanned(), 0, 0,
                page.matchedBuckets() + page.referencedBuckets(),
                page.blocked(), page.failed(), 0,
                page.incomplete(),
                page.failed() == 0 ? "NONE" : "ConfiguredCapacityAuditFailure",
                page.incomplete() ? page.stopReason() : "NONE"));
    }

    private static String outcome(
            LocalConfiguredEmptyBucketCapacityAuditTask
                    .ConfiguredCapacityAuditPage page) {
        if (page.failed() > 0) {
            return page.incomplete()
                    ? "INCOMPLETE_WITH_FAILURES" : "COMPLETED_WITH_FAILURES";
        }
        if (page.driftedBuckets() > 0) {
            return page.incomplete()
                    ? "INCOMPLETE_WITH_FINDINGS" : "COMPLETED_WITH_FINDINGS";
        }
        if ("FOREGROUND_PRESSURE".equals(page.stopReason())) {
            return "PAUSED_FOR_FOREGROUND";
        }
        return page.incomplete() ? "INCOMPLETE" : "COMPLETED";
    }
}
