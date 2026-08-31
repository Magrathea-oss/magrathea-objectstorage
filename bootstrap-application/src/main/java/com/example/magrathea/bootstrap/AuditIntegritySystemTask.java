package com.example.magrathea.bootstrap;

import com.example.magrathea.s3api.security.FileS3SecurityAuditIntegrityTask;
import reactor.core.publisher.Mono;

import java.util.Objects;

/** Maps bounded security-audit prefix verification into aggregate system-health status. */
public final class AuditIntegritySystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-security-audit-integrity";

    private final FileS3SecurityAuditIntegrityTask provider;

    public AuditIntegritySystemTask(FileS3SecurityAuditIntegrityTask provider) {
        this.provider = Objects.requireNonNull(
                provider, "audit integrity provider must not be null");
    }

    @Override
    public String id() {
        return TASK_ID;
    }

    @Override
    public int order() {
        return 67;
    }

    @Override
    public ProviderSnapshot providerSnapshot() {
        return ProviderSnapshot.available(true, provider.cursorPresent());
    }

    @Override
    public Mono<Result> run(Context context) {
        var budget = new FileS3SecurityAuditIntegrityTask.AuditIntegrityBudget(
                context.maximumRecords(),
                context.maximumInspectedBytes(),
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
                page.inspectedBytes(),
                page.incomplete(),
                page.failureCategory(),
                page.incomplete() ? page.stopReason() : "NONE"));
    }

    private static String outcome(
            FileS3SecurityAuditIntegrityTask.AuditIntegrityPage page) {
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
