package com.example.magrathea.identityaccess.application.port;

import com.example.magrathea.identityaccess.domain.ProvisionedCertificate;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

/**
 * PKI certificate-provisioning port supporting standalone homelab operation via
 * {@code LocalCaCertificateProvisioningAdapter} ({@code developer} profile, zero external
 * services) and enterprise integration with <b>Magrathea PKI</b>.
 */
public interface CertificateProvisioningPort {

    Mono<ProvisionedCertificate> provisionCertificate(
            String commonName,
            List<String> subjectAltNames,
            Duration validity);

    Mono<String> caTrustBundlePem();
}
