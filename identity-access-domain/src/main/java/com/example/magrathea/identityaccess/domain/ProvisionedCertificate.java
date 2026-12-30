package com.example.magrathea.identityaccess.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * X.509 certificate bundle provisioned by {@code LocalCaCertificateProvisioningAdapter}
 * (standalone homelab {@code developer} profile) or {@code MagratheaPkiHttpAdapter}, carrying
 * composite Post-Quantum {@code ML-DSA} subject-key binding metadata.
 */
public record ProvisionedCertificate(
        String subjectDn,
        String issuerDn,
        String serialNumberHex,
        String pemCertificate,
        String pemPrivateKey,
        String pemCaTrustAnchor,
        String pqcBindingAlgorithm,
        String pqcPublicKeySha384Hex,
        String pqcSubjectSignatureB64,
        Instant notBefore,
        Instant notAfter,
        String providerMode) {

    public ProvisionedCertificate {
        Objects.requireNonNull(subjectDn, "subjectDn");
        Objects.requireNonNull(issuerDn, "issuerDn");
        Objects.requireNonNull(serialNumberHex, "serialNumberHex");
        Objects.requireNonNull(pemCertificate, "pemCertificate");
        Objects.requireNonNull(pemPrivateKey, "pemPrivateKey");
        Objects.requireNonNull(pemCaTrustAnchor, "pemCaTrustAnchor");
        Objects.requireNonNull(notBefore, "notBefore");
        Objects.requireNonNull(notAfter, "notAfter");
        providerMode = (providerMode == null || providerMode.isBlank()) ? "local-ca" : providerMode;
    }
}
