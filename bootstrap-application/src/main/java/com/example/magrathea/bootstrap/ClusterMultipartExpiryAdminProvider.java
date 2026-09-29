package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminMultipartExpiryPolicyProvider;
import com.example.magrathea.cluster.protocol.v2.MultipartExpiryProtocolV2;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicy;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommit;
import com.example.magrathea.storageengine.cluster.application.MultipartExpiryPolicyCommitResult;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Admin-only consensus multipart expiry policy surface for fixed cluster
 * deployments (ADR 0107 section 7).
 *
 * <p>The committed policy is consensus-authoritative: committing it writes a
 * versioned command through the cluster control log and activates the
 * version-2 young-upload-safe expiry path on every node. The status surface
 * reports only the committed policy identity (version, idle age, stable
 * digest) and sanitized aggregate maintenance counters; it never exposes
 * object keys, part payloads, or storage locations, and it never becomes an
 * alternate object API.</p>
 */
@Component
@Profile("cluster")
public class ClusterMultipartExpiryAdminProvider implements AdminMultipartExpiryPolicyProvider {

    private static final String TASK_ID = "cluster-multipart-expiry";

    private final ClusterNodeRuntime runtime;
    private final ClusterMultipartExpiryTask task;

    public ClusterMultipartExpiryAdminProvider(
            ClusterNodeRuntime runtime,
            ClusterMultipartExpiryTask task) {
        this.runtime = runtime;
        this.task = task;
    }

    @Override
    public Mono<Map<String, Object>> status() {
        return runtime.controlPlane().committedMultipartExpiryPolicy()
            .map(committed -> statusBody(committed.orElse(null),
                task.status(), runtime.localVoterLeaderReady()));
    }

    @Override
    public Mono<Map<String, Object>> commit(int policyVersion, long idleAgeSeconds) {
        MultipartExpiryPolicy policy = new MultipartExpiryPolicy(
                policyVersion, idleAgeSeconds,
                MultipartExpiryProtocolV2.policyDigest(policyVersion, idleAgeSeconds));
        MultipartExpiryPolicyCommit commit = new MultipartExpiryPolicyCommit(
                "admin-expiry-policy-" + UUID.randomUUID(),
                runtime.localIdentity(), runtime.processSession(),
                runtime.localVoterTerm(), policy);
        return runtime.controlPlane().commitMultipartExpiryPolicy(commit)
            .map(this::commitBody);
    }

    private Map<String, Object> statusBody(
            MultipartExpiryPolicy policy,
            ClusterMultipartExpiryTask.Status status,
            boolean leaderReady) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("policy", policy == null
            ? Map.of("present", false)
            : Map.of(
                "present", true,
                "policyVersion", policy.policyVersion(),
                "idleAgeSeconds", policy.idleAgeSeconds(),
                "digest", HexFormat.of().formatHex(policy.digest())));
        body.put("task", Map.ofEntries(
            Map.entry("id", TASK_ID),
            Map.entry("calendarEnabled", !status.closed()),
            Map.entry("scanActive", status.scanActive()),
            Map.entry("scans", status.scans()),
            Map.entry("overlapSkips", status.overlapSkips()),
            Map.entry("aborted", status.aborted()),
            Map.entry("reclaimed", status.reclaimed()),
            Map.entry("skipped", status.skipped()),
            Map.entry("blocked", status.blocked()),
            Map.entry("failures", status.failures()),
            Map.entry("closed", status.closed())));
        body.put("leaderReady", leaderReady);
        return body;
    }

    private Map<String, Object> commitBody(MultipartExpiryPolicyCommitResult result) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("accepted", result.applied());
        if (result.applied()) {
            body.put("policy", Map.of(
                "present", true,
                "policyVersion", result.policyVersion(),
                "idleAgeSeconds", result.idleAgeSeconds(),
                "digest", HexFormat.of().formatHex(
                    MultipartExpiryProtocolV2.policyDigest(
                        result.policyVersion(), result.idleAgeSeconds()))));
        }
        body.put("reason", result.reason());
        return body;
    }
}
