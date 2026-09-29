package com.example.magrathea.admin.application.port;

import java.util.Map;
import reactor.core.publisher.Mono;

/**
 * Admin-only surface for the consensus-committed multipart expiry policy
 * (ADR 0107 section 7).
 *
 * <p>The committed policy is the only authority for young-upload idle-age
 * eligibility on the version-2 expiry path. Administrators read back the
 * committed policy with its stable digest and observe sanitized maintenance
 * activity. Implementations must never expose object keys, part payloads,
 * storage locations, or any S3 object behavior through this surface; the S3
 * API remains the only external object API.</p>
 */
public interface AdminMultipartExpiryPolicyProvider {

    /**
     * Committed policy (or absence) plus sanitized maintenance counters.
     * The response map must contain only policy identity fields and
     * aggregate counters; no object or part identifiers.
     */
    Mono<Map<String, Object>> status();

    /**
     * Commits a versioned idle-age policy through the cluster control log.
     * The result map reports whether the commit was accepted by consensus
     * and the committed policy identity when accepted.
     */
    Mono<Map<String, Object>> commit(int policyVersion, long idleAgeSeconds);
}
