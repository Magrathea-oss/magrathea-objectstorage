package com.example.magrathea.storageengine.fault.application;

import java.util.Map;
import java.util.Set;

/** Dual non-production activation and cross-participant plan-hash guard. */
public final class FaultInjectionActivation {
    public static final String PROFILE = "fault-injection-test";
    public static final String ENABLE_PROPERTY = "magrathea.storage.fault-injection.enabled";

    private FaultInjectionActivation() {
    }

    public static StorageFaultInjectionPort compose(
            Set<String> activeProfiles,
            boolean enabled,
            FaultPlan requestedPlan,
            Map<String, String> participantPlanHashes) {
        Set<String> profiles = activeProfiles == null ? Set.of() : Set.copyOf(activeProfiles);
        boolean dedicatedProfile = profiles.contains(PROFILE);
        boolean production = profiles.stream().anyMatch(profile ->
                profile.equalsIgnoreCase("production") || profile.equalsIgnoreCase("prod"));

        if (requestedPlan == null && !enabled && !dedicatedProfile) {
            return StorageFaultInjectionPort.disabled();
        }
        if (!dedicatedProfile || !enabled || requestedPlan == null || production) {
            throw rejected("active fault injection requires both non-production guards and one plan");
        }
        if (participantPlanHashes == null || participantPlanHashes.size() != 3
                || participantPlanHashes.values().stream()
                .anyMatch(hash -> !requestedPlan.canonicalHash().equals(hash))) {
            throw rejected("every participant must bind the identical canonical plan hash");
        }
        return new DeterministicStorageFaultInjectionPort(requestedPlan);
    }

    /**
     * Schema-1 local activation. Participant count is experiment-defined; every declared
     * participant must bind the same canonical hash, without schema-2's three-voter rule.
     */
    public static StorageFaultInjectionPort composeLocal(
            Set<String> activeProfiles,
            boolean enabled,
            LocalFaultPlanV1 requestedPlan,
            Map<String, String> participantPlanHashes) {
        Set<String> profiles = activeProfiles == null ? Set.of() : Set.copyOf(activeProfiles);
        boolean dedicatedProfile = profiles.contains(PROFILE);
        boolean production = profiles.stream().anyMatch(profile ->
                profile.equalsIgnoreCase("production") || profile.equalsIgnoreCase("prod"));

        if (requestedPlan == null && !enabled && !dedicatedProfile) {
            return StorageFaultInjectionPort.disabled();
        }
        if (!dedicatedProfile || !enabled || requestedPlan == null || production) {
            throw rejected("active local fault injection requires both non-production guards and one plan");
        }
        if (participantPlanHashes == null || participantPlanHashes.isEmpty()
                || participantPlanHashes.values().stream()
                .anyMatch(hash -> !requestedPlan.canonicalHash().equals(hash))) {
            throw rejected("all declared local participants must bind the canonical plan hash");
        }
        return new DeterministicLocalFaultInjectionPortV1(requestedPlan);
    }

    /** Schema-1 fixed-three-node replica activation with an exact pre-payload hash fence. */
    public static StorageFaultInjectionPort composeReplica(
            Set<String> activeProfiles,
            boolean enabled,
            LocalFaultPlanV1 requestedPlan,
            Map<String, String> participantPlanHashes) {
        Set<String> profiles = activeProfiles == null ? Set.of() : Set.copyOf(activeProfiles);
        boolean dedicatedProfile = profiles.contains(PROFILE);
        boolean production = profiles.stream().anyMatch(profile ->
                profile.equalsIgnoreCase("production") || profile.equalsIgnoreCase("prod"));
        if (!dedicatedProfile || !enabled || requestedPlan == null || production) {
            throw rejected("active replica fault injection requires both non-production guards and one plan");
        }
        if (participantPlanHashes == null || participantPlanHashes.size() != 3
                || participantPlanHashes.values().stream()
                .anyMatch(hash -> !requestedPlan.canonicalHash().equals(hash))) {
            throw new FaultInjectionException(
                    FaultInjectionException.Code.REJECTED_PLAN_HASH_MISMATCH,
                    "REJECTED_PLAN_HASH_MISMATCH");
        }
        return new DeterministicLocalFaultInjectionPortV1(requestedPlan);
    }

    private static FaultInjectionException rejected(String message) {
        return new FaultInjectionException(FaultInjectionException.Code.ACTIVATION_REJECTED,
                message);
    }
}
