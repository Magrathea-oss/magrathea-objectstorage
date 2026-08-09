package com.example.magrathea.s3api.security;

import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;

public interface S3SecurityAuditSink extends AutoCloseable {

    void record(AuditEvent event);

    default Mono<Void> recordAsync(AuditEvent event) {
        return Mono.fromRunnable(() -> record(event));
    }

    List<AuditEvent> events();

    void clear();

    @Override
    default void close() {
        // In-memory and externally managed implementations own no closeable resource.
    }

    record AuditEvent(
        Instant timestamp,
        String requestId,
        String principal,
        String action,
        String bucket,
        String key,
        String decision,
        String reason,
        int responseStatus,
        String encryptionMode
    ) {
        public AuditEvent(Instant timestamp, String principal, String action, String bucket, String key,
                          String decision, String reason, int responseStatus) {
            this(timestamp, java.util.UUID.randomUUID().toString(), principal, action, bucket, key,
                decision, reason, responseStatus, null);
        }
    }
}
