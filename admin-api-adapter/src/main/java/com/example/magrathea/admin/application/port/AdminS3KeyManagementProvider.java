package com.example.magrathea.admin.application.port;

import reactor.core.publisher.Mono;

/** Optional Admin Control Plane port for local S3 encryption-key status and rotation. */
public interface AdminS3KeyManagementProvider {

    Mono<KeyStatus> status();

    Mono<KeyStatus> rotate();

    record KeyStatus(String provider, String algorithm, String envelopeVersion,
                     String currentKeyId, int decryptKeyCount,
                     long rotationGeneration, boolean rotationSupported) {
    }
}
