package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemCertificateHealthTask;
import reactor.core.publisher.Mono;

import java.util.Objects;

/** Maps bounded public-certificate observations into sanitized system-health task status. */
public final class CertificateHealthSystemTask implements SystemHealthTask {

    public static final String TASK_ID = "local-cluster-certificate-health";

    private final FileSystemCertificateHealthTask provider;

    public CertificateHealthSystemTask(
            FileSystemCertificateHealthTask provider) {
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
        var budget = new FileSystemCertificateHealthTask.CertificateHealthBudget(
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
                page.failed() == 0
                        ? "NONE" : "CertificateHealthInspectionFailure",
                page.incomplete() ? page.stopReason() : "NONE"));
    }

    private static String outcome(
            FileSystemCertificateHealthTask.CertificateHealthPage page) {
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
