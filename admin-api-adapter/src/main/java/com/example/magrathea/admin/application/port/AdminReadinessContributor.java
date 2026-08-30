package com.example.magrathea.admin.application.port;

import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.Objects;

/** Optional bounded runtime contributor to the composed Admin readiness probe. */
public interface AdminReadinessContributor {

    String componentName();

    Mono<Assessment> readiness();

    record Assessment(String status, String reason, Map<String, Object> evidence) {
        public Assessment {
            status = requireText(status, "status");
            if (!status.equals("ready") && !status.equals("not-ready")) {
                throw new IllegalArgumentException(
                        "readiness status must be ready or not-ready");
            }
            reason = requireText(reason, "reason");
            evidence = Map.copyOf(Objects.requireNonNull(evidence, "evidence"));
        }

        public static Assessment ready(
                String reason, Map<String, Object> evidence) {
            return new Assessment("ready", reason, evidence);
        }

        public static Assessment notReady(
                String reason, Map<String, Object> evidence) {
            return new Assessment("not-ready", reason, evidence);
        }

        private static String requireText(String value, String name) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
            return value;
        }
    }
}
