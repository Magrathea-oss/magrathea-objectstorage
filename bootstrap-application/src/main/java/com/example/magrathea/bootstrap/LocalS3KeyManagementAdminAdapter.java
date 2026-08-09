package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.application.port.AdminS3KeyManagementProvider;
import com.example.magrathea.s3api.security.LocalS3KeyManagementService;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

/** Bootstrap composition adapter from the local S3 key ring to the Admin Control Plane. */
public final class LocalS3KeyManagementAdminAdapter implements AdminS3KeyManagementProvider {

    private final LocalS3KeyManagementService keyManagementService;

    public LocalS3KeyManagementAdminAdapter(LocalS3KeyManagementService keyManagementService) {
        this.keyManagementService = keyManagementService;
    }

    @Override
    public Mono<KeyStatus> status() {
        return Mono.fromSupplier(() -> toAdminStatus(keyManagementService.status()));
    }

    @Override
    public Mono<KeyStatus> rotate() {
        return Mono.fromCallable(() -> toAdminStatus(keyManagementService.rotate()))
            .subscribeOn(Schedulers.boundedElastic());
    }

    private static KeyStatus toAdminStatus(LocalS3KeyManagementService.KeyStatus status) {
        String envelopeVersion = status.rotationGeneration() == 0 ? "MAGSSE1" : "MAGSSE2";
        return new KeyStatus(status.provider(), status.algorithm(), envelopeVersion,
            status.currentKeyId(), status.decryptKeyCount(), status.rotationGeneration(),
            status.rotationSupported());
    }
}
