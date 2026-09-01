package com.example.magrathea.storageengine.cluster.application;

import java.time.Instant;
import java.util.Base64;
import java.util.Objects;

/** One fixed voter's signed observation for an exact maintenance-time challenge. */
public record MaintenanceTimeAttestation(
        NodeIdentity signer,
        Instant observedAt,
        String certificateDerBase64,
        String signatureBase64) {
    public static final int MAX_CERTIFICATE_BYTES = 8_192;
    public static final int MAX_SIGNATURE_BYTES = 1_024;

    public MaintenanceTimeAttestation {
        Objects.requireNonNull(signer, "signer");
        Objects.requireNonNull(observedAt, "observedAt");
        certificateDerBase64 = requireBase64(
                certificateDerBase64, MAX_CERTIFICATE_BYTES,
                "signer certificate");
        signatureBase64 = requireBase64(
                signatureBase64, MAX_SIGNATURE_BYTES, "signature");
    }

    public byte[] certificateDer() {
        return Base64.getDecoder().decode(certificateDerBase64);
    }

    public byte[] signature() {
        return Base64.getDecoder().decode(signatureBase64);
    }

    private static String requireBase64(
            String value, int maximumBytes, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        try {
            byte[] decoded = Base64.getDecoder().decode(value);
            if (decoded.length == 0 || decoded.length > maximumBytes) {
                throw new IllegalArgumentException(
                        name + " exceeds its finite encoded bound");
            }
        } catch (IllegalArgumentException malformed) {
            throw new IllegalArgumentException(
                    name + " must be bounded canonical Base64", malformed);
        }
        return value;
    }
}
