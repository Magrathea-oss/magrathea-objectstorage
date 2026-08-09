package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;

public interface S3ObjectQueryRepository {
    Mono<S3Object> findByBucketAndKey(Bucket.Id bucketId, ObjectKey key);
    Mono<S3Object> findByBucketAndKey(ObjectKey key);
    Flux<S3Object> findByBucket(String bucketName);
    Flux<DataBuffer> getContent(ObjectKey key);

    /**
     * Verifies persisted content integrity without retaining object bytes.
     * Repositories with a native integrity probe should override this default.
     */
    default Mono<Void> validateContentIntegrity(ObjectKey key) {
        return getContent(key).doOnNext(DataBufferUtils::release).then();
    }

    /** Whether this repository must complete a separate integrity pass before response streaming. */
    default boolean requiresPreResponseIntegrityValidation() {
        return true;
    }

    /**
     * Prepares the content stream after any repository-specific pre-response integrity work.
     * Storage adapters with immutable read plans should override this boundary so validation
     * and response streaming reuse one plan rather than repeating durable metadata lookup.
     */
    default Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(ObjectKey key) {
        if (!requiresPreResponseIntegrityValidation()) {
            return Mono.fromSupplier(() -> getContent(key));
        }
        return validateContentIntegrity(key)
            .then(Mono.fromSupplier(() -> getContent(key)));
    }

    // ── Phase F object config queries ──

    /** Find legal hold for an object by bucket name and key. */
    Mono<LegalHold> findLegalHold(String bucketName, ObjectKey key);

    /** Find object lock configuration for an object by bucket name and key. */
    Mono<ObjectLockConfiguration> findObjectLockConfiguration(String bucketName, ObjectKey key);

    /** Find retention period for an object by bucket name and key. */
    Mono<ObjectLockConfiguration.RetentionPeriod> findRetention(String bucketName, ObjectKey key);

    /** Find encryption configuration for an object by bucket name and key. */
    Mono<EncryptionConfiguration> findEncryption(String bucketName, ObjectKey key);

    /** Find restore configuration for an object by bucket name and key. */
    Mono<RestoreConfiguration> findRestore(String bucketName, ObjectKey key);

    /** Find torrent content for an object by bucket name and key. */
    Flux<DataBuffer> findTorrent(String bucketName, ObjectKey key);
}
