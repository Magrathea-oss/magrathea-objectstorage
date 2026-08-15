package com.example.magrathea.storageengine.application.port;

/**
 * Application-layer value object carrying a storage policy's declared catalog identity.
 *
 * <p>The declared identity (the {@code policyId} YAML field and its {@code version}) is distinct
 * from the {@code StorageClassId} and from any derived configuration fingerprint. The committed
 * manifest must record this declared identity/version (REQ-TRANSFORM-001), so reads and audit
 * evidence can attribute the applied policy rather than only its storage-class id or fingerprint.
 *
 * <p>This is carried from the policy catalog to the manifest serialization through the
 * application/infrastructure layers; it does not alter the pure domain policy model.</p>
 */
public record PolicyIdentity(String policyId, String version) {

    public PolicyIdentity {
        java.util.Objects.requireNonNull(policyId, "policyId must not be null");
        if (policyId.isBlank()) {
            throw new IllegalArgumentException("policyId must not be blank");
        }
        java.util.Objects.requireNonNull(version, "version must not be null");
        if (version.isBlank()) {
            throw new IllegalArgumentException("version must not be blank");
        }
    }

    public static PolicyIdentity of(String policyId, String version) {
        return new PolicyIdentity(policyId, version);
    }
}
