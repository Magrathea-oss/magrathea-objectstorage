package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminBackendStatusProvider;
import com.example.magrathea.admin.infrastructure.ConfiguredAdminBackendStatusProvider;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.LinkedHashMap;
import java.util.Map;

/** Adds sanitized calendar/task evidence to the single-node Admin backend report. */
@Component
@Primary
@Profile("storage-engine & !cluster")
public final class SystemHealthAdminBackendStatusProvider
        implements AdminBackendStatusProvider {

    private final ConfiguredAdminBackendStatusProvider configured;
    private final SystemHealthMaintenanceCoordinator maintenance;

    public SystemHealthAdminBackendStatusProvider(
            ConfiguredAdminBackendStatusProvider configured,
            SystemHealthMaintenanceCoordinator maintenance) {
        this.configured = configured;
        this.maintenance = maintenance;
    }

    @Override
    public Mono<Map<String, Object>> backendStatus() {
        return configured.backendStatus().map(base -> {
            Map<String, Object> response = new LinkedHashMap<>(base);
            response.put("maintenance", maintenance.status());
            return Map.copyOf(response);
        });
    }
}
