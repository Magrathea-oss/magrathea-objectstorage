package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminBackendStatusProvider;
import com.example.magrathea.admin.infrastructure.ConfiguredAdminBackendStatusProvider;
import com.example.magrathea.storageengine.cluster.application.ClusterMember;
import com.example.magrathea.storageengine.cluster.application.MembershipSnapshot;
import com.example.magrathea.storageengine.cluster.application.RepairJobQuery;
import com.example.magrathea.storageengine.cluster.application.RepairState;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Adds live quorum, member, and repair observations to the normal Admin backend report. */
@Component
@Primary
@Profile("storage-engine & cluster")
public final class ClusterAdminBackendStatusProvider implements AdminBackendStatusProvider {

    private static final Duration STATUS_DEADLINE = Duration.ofSeconds(2);
    private final ConfiguredAdminBackendStatusProvider configured;
    private final ClusterNodeRuntime runtime;
    private final SystemHealthMaintenanceCoordinator maintenance;

    public ClusterAdminBackendStatusProvider(
            ConfiguredAdminBackendStatusProvider configured,
            ClusterNodeRuntime runtime,
            SystemHealthMaintenanceCoordinator maintenance) {
        this.configured = configured;
        this.runtime = runtime;
        this.maintenance = maintenance;
    }

    @Override
    public Mono<Map<String, Object>> backendStatus() {
        return Mono.zip(configured.backendStatus(), clusterStatus())
                .map(values -> {
                    Map<String, Object> response = new LinkedHashMap<>(values.getT1());
                    response.put("cluster", values.getT2());
                    response.put("maintenance", maintenance.status());
                    return Map.copyOf(response);
                });
    }

    private Mono<Map<String, Object>> clusterStatus() {
        return runtime.controlPlane().membership()
                .timeout(STATUS_DEADLINE)
                .flatMap(membership -> observedStatus(membership, true, null))
                .onErrorResume(failure -> observedStatus(runtime.configuredMembership(), false,
                        "authoritative quorum query unavailable"));
    }

    private Mono<Map<String, Object>> observedStatus(
            MembershipSnapshot membership, boolean quorumAvailable, String quorumError) {
        Mono<Map<String, Boolean>> memberHealth = Flux.fromIterable(membership.voters())
                .flatMap(member -> Mono.fromCompletionStage(
                                runtime.memberHealth(member.identity(), STATUS_DEADLINE))
                        .onErrorReturn(false)
                        .map(serving -> Map.entry(member.name(), serving)))
                .collectMap(Map.Entry::getKey, Map.Entry::getValue,
                        LinkedHashMap::new);
        Mono<Long> repairBacklog = quorumAvailable
                ? runtime.controlPlane().repairJobs(RepairJobQuery.all())
                    .filter(job -> job.state() != RepairState.SUCCEEDED
                            && job.state() != RepairState.OBSOLETE)
                    .count()
                    .timeout(STATUS_DEADLINE)
                    .onErrorReturn(-1L)
                : Mono.just(-1L);

        return Mono.zip(memberHealth, repairBacklog).map(values -> {
            Map<String, Boolean> nodes = values.getT1();
            long servingMembers = nodes.values().stream().filter(Boolean::booleanValue).count();
            long backlog = values.getT2();
            boolean ready = quorumAvailable && servingMembers >= 2;
            var convergence = runtime.antiEntropyStatus();
            boolean discoveryLeaderReady = runtime.localVoterLeaderReady();
            boolean placementScanComplete = !discoveryLeaderReady
                    || convergence.completedCycles() > 0;
            boolean convergenceFailures = discoveryLeaderReady
                    && convergence.completedCycles() == 0
                    && (convergence.queryFailures() > 0
                    || convergence.probeFailures() > 0
                    || convergence.ensureFailures() > 0
                    || convergence.repairFailures() > 0);
            boolean degraded = !quorumAvailable || servingMembers < membership.voters().size()
                    || backlog != 0 || !placementScanComplete || convergenceFailures;

            Map<String, Object> quorum = new LinkedHashMap<>();
            quorum.put("available", quorumAvailable);
            quorum.put("requiredVoters", 2);
            quorum.put("configuredVoters", membership.voters().size());
            if (quorumError != null) quorum.put("error", quorumError);

            Map<String, Object> repairs = new LinkedHashMap<>();
            repairs.put("backlog", backlog < 0 ? "unavailable" : backlog);
            var metrics = runtime.repairMetrics().snapshot();
            repairs.put("ensured", metrics.ensures());
            repairs.put("published", metrics.publications());
            repairs.put("integrityFailures", metrics.integrityFailures());
            var dispatch = runtime.repairDispatchStatus();
            repairs.put("scanFailures", dispatch.scanFailures());
            repairs.put("active", dispatch.active());

            Map<String, Object> discoveryAuthority = new LinkedHashMap<>();
            discoveryAuthority.put("kind", "ratis-leader-ready-term");
            discoveryAuthority.put("leaderReady", discoveryLeaderReady);
            discoveryAuthority.put("term", runtime.localVoterTerm());
            discoveryAuthority.put("localNodeId", runtime.localIdentity().toString());

            Map<String, Object> convergenceStatus = new LinkedHashMap<>();
            convergenceStatus.put("placementScanRequired", discoveryLeaderReady);
            convergenceStatus.put("placementScanComplete", placementScanComplete);
            convergenceStatus.put("completedCycles", convergence.completedCycles());
            convergenceStatus.put("referencesInspected", convergence.records());
            convergenceStatus.put("targetsInspected", convergence.records());
            convergenceStatus.put("exactTargetsObserved", convergence.exactTargets());
            convergenceStatus.put("missingTargetsObserved", convergence.missingTargets());
            convergenceStatus.put("corruptTargetsObserved", convergence.corruptTargets());
            convergenceStatus.put("repairObligationsEnsured", convergence.ensures());
            convergenceStatus.put("queryFailures", convergence.queryFailures());
            convergenceStatus.put("probeFailures", convergence.probeFailures());
            convergenceStatus.put("ensureFailures", convergence.ensureFailures());
            convergenceStatus.put("repairFailures", convergence.repairFailures());
            convergenceStatus.put("active", convergence.activePage()
                    || convergence.activeTarget());

            Map<String, Object> status = new LinkedHashMap<>();
            status.put("mode", "fixed-ha3");
            status.put("membershipAuthority", "ratis");
            status.put("localNodeId", runtime.localIdentity().toString());
            status.put("topologyEpoch", membership.topologyEpoch());
            status.put("policyEpoch", membership.policyEpoch());
            status.put("members", memberDetails(membership, nodes));
            status.put("quorum", quorum);
            status.put("repairs", repairs);
            status.put("discoveryAuthority", Map.copyOf(discoveryAuthority));
            status.put("convergence", convergenceStatus);
            status.put("readyForSupportedReads", ready);
            status.put("readyForSupportedWrites", ready);
            status.put("degraded", degraded);
            status.put("observedAt", Instant.now().toString());
            return Map.copyOf(status);
        });
    }

    private static Map<String, Object> memberDetails(
            MembershipSnapshot membership, Map<String, Boolean> health) {
        Map<String, Object> members = new LinkedHashMap<>();
        for (ClusterMember member : membership.voters()) {
            members.put(member.name(), Map.of(
                    "nodeId", member.identity().toString(),
                    "failureDomain", member.failureDomain(),
                    "controlAddress", address(member.controlAddress()),
                    "dataAddress", address(member.dataAddress()),
                    "serving", health.getOrDefault(member.name(), false)));
        }
        return Map.copyOf(members);
    }

    private static String address(java.net.InetSocketAddress value) {
        return value.getHostString() + ":" + value.getPort();
    }
}
