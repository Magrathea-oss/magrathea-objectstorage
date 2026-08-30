package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminReadinessContributor;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

/** Adds atomic, sanitized system-health calendar freshness to Admin readiness. */
@Component
public final class SystemHealthAdminReadinessContributor
        implements AdminReadinessContributor {

    static final String COMPONENT_NAME = "system-health-calendar";

    private final SystemHealthMaintenanceCoordinator maintenance;

    public SystemHealthAdminReadinessContributor(
            SystemHealthMaintenanceCoordinator maintenance) {
        this.maintenance = maintenance;
    }

    @Override
    public String componentName() {
        return COMPONENT_NAME;
    }

    @Override
    public Mono<Assessment> readiness() {
        return Mono.fromSupplier(() -> {
            Map<String, Object> status = maintenance.status();
            Map<String, Object> evidence = new LinkedHashMap<>();
            evidence.put("calendar", status.get("calendar"));
            evidence.put("timeZone", status.get("timeZone"));
            evidence.put("nextDue", status.get("nextDue"));
            evidence.put("lastDue", status.get("lastDue"));
            evidence.put("lastSuccessfulDue", status.get("lastSuccessfulDue"));
            evidence.put("overdue", status.get("overdue"));
            evidence.put("overdueSince", status.get("overdueSince"));
            evidence.put("overdueReason", status.get("overdueReason"));
            evidence.put("readinessRequired", status.get("readinessRequired"));
            evidence.put("overdueTolerance", status.get("overdueTolerance"));
            String reason = (String) status.get("readinessReason");
            return "ready".equals(status.get("readiness"))
                    ? Assessment.ready(reason, evidence)
                    : Assessment.notReady(reason, evidence);
        });
    }
}
