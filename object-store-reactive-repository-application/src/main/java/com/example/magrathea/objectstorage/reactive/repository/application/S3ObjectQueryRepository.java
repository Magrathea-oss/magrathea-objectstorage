package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.LegalHold;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.RestoreConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.S3ObjectKeyOrder;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;

import java.util.Comparator;

public interface S3ObjectQueryRepository {
    Mono<S3Object> findByBucketAndKey(Bucket.Id bucketId, ObjectKey key);
    Mono<S3Object> findByBucketAndKey(ObjectKey key);
    Flux<S3Object> findByBucket(String bucketName);

    /**
     * Finds an ordered, bounded set of listing candidates. Repositories with an ordered
     * reference index should override this fallback to seek directly to the requested range;
     * the default sorts a complete bucket stream and therefore is not a traversal bound.
     */
    default Flux<S3Object> findByBucketPage(S3ObjectListingPageQuery query) {
        java.util.Objects.requireNonNull(query, "query must not be null");
        return findByBucket(query.bucket())
                .filter(object -> object.key().key().startsWith(query.prefix()))
                .filter(object -> S3ObjectKeyOrder.compare(
                        object.key().key(), query.afterExclusive()) > 0)
                .filter(object -> query.excludedKeyPrefixes().stream()
                        .noneMatch(object.key().key()::startsWith))
                .sort(Comparator.comparing(
                        object -> object.key().key(), S3ObjectKeyOrder.UTF8))
                .take(query.candidateLimit());
    }

    /**
     * Tests bucket occupancy without requiring the caller to consume object metadata.
     * Adapters with an authoritative presence index should override this default.
     */
    default Mono<Boolean> hasObjectsInBucket(String bucketName) {
        return findByBucket(bucketName).hasElements();
    }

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

    /**
     * Prepares a stripe-targeted integrity-verified content stream for an inclusive HTTP byte range
     * {@code [startInclusive, endInclusive]}, returning already-sliced bytes when the underlying
     * storage adapter supports window/stripe projection, or {@link RangeStreamResult#fullStream(Flux)}
     * when the caller should slice the full object stream.
     */
    record RangeStreamResult(Flux<DataBuffer> stream, boolean preSliced) {
        public static RangeStreamResult preSliced(Flux<DataBuffer> sliced) {
            return new RangeStreamResult(sliced, true);
        }

        public static RangeStreamResult fullStream(Flux<DataBuffer> full) {
            return new RangeStreamResult(full, false);
        }
    }

    default Mono<RangeStreamResult> prepareIntegrityVerifiedRangeContent(
            ObjectKey key, long startInclusive, long endInclusive) {
        return prepareIntegrityVerifiedContent(key).map(RangeStreamResult::fullStream);
    }

    /**
     * Executes a secondary metadata search over {@code query.bucket()}. Storage adapters backed by
     * {@code SecondaryObjectMetadataIndex} override this fallback with sub-20ms indexed seeks.
     */
    default Mono<S3ObjectMetadataSearchResult> searchMetadata(S3ObjectMetadataSearchQuery query) {
        java.util.Objects.requireNonNull(query, "query must not be null");
        long startedNanos = System.nanoTime();
        java.util.concurrent.atomic.AtomicInteger examined = new java.util.concurrent.atomic.AtomicInteger();
        return findByBucket(query.bucket())
            .filter(obj -> {
                examined.incrementAndGet();
                if (obj.key().key().startsWith(".magrathea-internal/")) {
                    return false;
                }
                if (query.keyPrefix().isPresent() && !obj.key().key().startsWith(query.keyPrefix().get())) {
                    return false;
                }
                if (query.storageClass().isPresent()
                        && !query.storageClass().get().equalsIgnoreCase(
                            obj.storageClass() == null ? "STANDARD" : obj.storageClass())) {
                    return false;
                }
                if (query.minSizeBytes().isPresent() && obj.size() < query.minSizeBytes().getAsLong()) {
                    return false;
                }
                if (query.maxSizeBytes().isPresent() && obj.size() > query.maxSizeBytes().getAsLong()) {
                    return false;
                }
                if (query.modifiedAfterEpochMillis().isPresent()
                        && obj.createdAt().toInstant().toEpochMilli() < query.modifiedAfterEpochMillis().getAsLong()) {
                    return false;
                }
                if (query.modifiedBeforeEpochMillis().isPresent()
                        && obj.createdAt().toInstant().toEpochMilli() > query.modifiedBeforeEpochMillis().getAsLong()) {
                    return false;
                }
                if (query.contentTypePrefix().isPresent()) {
                    String ct = obj.userMetadata().getOrDefault(
                        "content-type",
                        obj.userMetadata().getOrDefault("Content-Type", "application/octet-stream"));
                    if (!ct.toLowerCase(java.util.Locale.ROOT).startsWith(query.contentTypePrefix().get())) {
                        return false;
                    }
                }
                if (query.tagKey().isPresent()) {
                    String actualVal = obj.objectTags().get(query.tagKey().get());
                    if (actualVal == null) {
                        return false;
                    }
                    if (query.tagValue().isPresent() && !query.tagValue().get().equals(actualVal)) {
                        return false;
                    }
                }
                return true;
            })
            .take(query.limit() + 1L)
            .collectList()
            .map(matches -> {
                boolean truncated = matches.size() > query.limit();
                java.util.List<S3Object> page = truncated ? matches.subList(0, query.limit()) : matches;
                long micros = (System.nanoTime() - startedNanos) / 1_000L;
                return new S3ObjectMetadataSearchResult(
                    page, examined.get(), micros, truncated, "SCAN_FALLBACK");
            });
    }
}
