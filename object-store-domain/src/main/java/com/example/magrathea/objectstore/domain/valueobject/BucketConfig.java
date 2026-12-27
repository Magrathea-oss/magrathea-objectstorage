package com.example.magrathea.objectstore.domain.valueobject;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * BucketConfig — wrapper record holding all specialized config types as nullable fields,
 * plus a bucketPolicy (String) field and multi-ID maps for Analytics, Inventory,
 * Metrics, and Intelligent-Tiering configurations.
 *
 * Each config type has a getter returning {@link Optional} and a with* method returning a new
 * {@link BucketConfig} with that field set.
 *
 * Pure domain — NO framework dependencies.
 */
public record BucketConfig(
    BucketLoggingConfiguration loggingConfiguration,
    BucketWebsiteConfiguration websiteConfiguration,
    BucketNotificationConfiguration notificationConfiguration,
    BucketAccelerateConfiguration accelerateConfiguration,
    BucketAnalyticsConfiguration analyticsConfiguration,
    BucketInventoryConfiguration inventoryConfiguration,
    BucketMetricsConfiguration metricsConfiguration,
    BucketIntelligentTieringConfiguration intelligentTieringConfiguration,
    BucketEncryptionConfiguration encryptionConfiguration,
    BucketLifecycleConfiguration lifecycleConfiguration,
    BucketReplicationConfiguration replicationConfiguration,
    BucketRequestPaymentConfiguration requestPaymentConfiguration,
    BucketOwnershipControls ownershipControls,
    PublicAccessBlockConfiguration publicAccessBlockConfiguration,
    CorsConfiguration corsConfiguration,
    String bucketPolicy,
    AbacConfiguration abacConfiguration,
    BucketMetadataConfiguration metadataConfiguration,
    BucketMetadataTableConfiguration metadataTableConfiguration,
    BucketObjectLockConfiguration objectLockConfiguration,
    BucketInventoryTableConfiguration inventoryTableConfiguration,
    BucketJournalTableConfiguration journalTableConfiguration,
    BucketTaggingConfiguration bucketTaggingConfiguration,
    Map<String, BucketAnalyticsConfiguration> analyticsConfigurations,
    Map<String, BucketInventoryConfiguration> inventoryConfigurations,
    Map<String, BucketMetricsConfiguration> metricsConfigurations,
    Map<String, BucketIntelligentTieringConfiguration> intelligentTieringConfigurations
) {
    /** Source-compatible constructor predating multi-ID configuration maps. */
    public BucketConfig(
        BucketLoggingConfiguration loggingConfiguration,
        BucketWebsiteConfiguration websiteConfiguration,
        BucketNotificationConfiguration notificationConfiguration,
        BucketAccelerateConfiguration accelerateConfiguration,
        BucketAnalyticsConfiguration analyticsConfiguration,
        BucketInventoryConfiguration inventoryConfiguration,
        BucketMetricsConfiguration metricsConfiguration,
        BucketIntelligentTieringConfiguration intelligentTieringConfiguration,
        BucketEncryptionConfiguration encryptionConfiguration,
        BucketLifecycleConfiguration lifecycleConfiguration,
        BucketReplicationConfiguration replicationConfiguration,
        BucketRequestPaymentConfiguration requestPaymentConfiguration,
        BucketOwnershipControls ownershipControls,
        PublicAccessBlockConfiguration publicAccessBlockConfiguration,
        CorsConfiguration corsConfiguration,
        String bucketPolicy,
        AbacConfiguration abacConfiguration,
        BucketMetadataConfiguration metadataConfiguration,
        BucketMetadataTableConfiguration metadataTableConfiguration,
        BucketObjectLockConfiguration objectLockConfiguration,
        BucketInventoryTableConfiguration inventoryTableConfiguration,
        BucketJournalTableConfiguration journalTableConfiguration,
        BucketTaggingConfiguration bucketTaggingConfiguration
    ) {
        this(loggingConfiguration, websiteConfiguration, notificationConfiguration, accelerateConfiguration,
            analyticsConfiguration, inventoryConfiguration, metricsConfiguration,
            intelligentTieringConfiguration, encryptionConfiguration, lifecycleConfiguration,
            replicationConfiguration, requestPaymentConfiguration, ownershipControls,
            publicAccessBlockConfiguration, corsConfiguration, bucketPolicy, abacConfiguration,
            metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            null, null, null, null);
    }

    /** Source-compatible constructor for stored/config callers predating bucket tagging. */
    public BucketConfig(
        BucketLoggingConfiguration loggingConfiguration,
        BucketWebsiteConfiguration websiteConfiguration,
        BucketNotificationConfiguration notificationConfiguration,
        BucketAccelerateConfiguration accelerateConfiguration,
        BucketAnalyticsConfiguration analyticsConfiguration,
        BucketInventoryConfiguration inventoryConfiguration,
        BucketMetricsConfiguration metricsConfiguration,
        BucketIntelligentTieringConfiguration intelligentTieringConfiguration,
        BucketEncryptionConfiguration encryptionConfiguration,
        BucketLifecycleConfiguration lifecycleConfiguration,
        BucketReplicationConfiguration replicationConfiguration,
        BucketRequestPaymentConfiguration requestPaymentConfiguration,
        BucketOwnershipControls ownershipControls,
        PublicAccessBlockConfiguration publicAccessBlockConfiguration,
        CorsConfiguration corsConfiguration,
        String bucketPolicy,
        AbacConfiguration abacConfiguration,
        BucketMetadataConfiguration metadataConfiguration,
        BucketMetadataTableConfiguration metadataTableConfiguration,
        BucketObjectLockConfiguration objectLockConfiguration,
        BucketInventoryTableConfiguration inventoryTableConfiguration,
        BucketJournalTableConfiguration journalTableConfiguration
    ) {
        this(loggingConfiguration, websiteConfiguration, notificationConfiguration, accelerateConfiguration,
            analyticsConfiguration, inventoryConfiguration, metricsConfiguration,
            intelligentTieringConfiguration, encryptionConfiguration, lifecycleConfiguration,
            replicationConfiguration, requestPaymentConfiguration, ownershipControls,
            publicAccessBlockConfiguration, corsConfiguration, bucketPolicy, abacConfiguration,
            metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, null);
    }

    /**
     * EMPTY constant — all fields null.
     */
    public static final BucketConfig EMPTY = new BucketConfig(null, null, null, null, null, null,
        null, null, null, null, null, null, null, null, null, null, null, null, null,
        null, null, null);

    // ── Getter methods returning Optional ──

    public Optional<BucketLoggingConfiguration> getLoggingConfiguration() {
        return Optional.ofNullable(loggingConfiguration);
    }

    public Optional<BucketWebsiteConfiguration> getWebsiteConfiguration() {
        return Optional.ofNullable(websiteConfiguration);
    }

    public Optional<BucketNotificationConfiguration> getNotificationConfiguration() {
        return Optional.ofNullable(notificationConfiguration);
    }

    public Optional<BucketAccelerateConfiguration> getAccelerateConfiguration() {
        return Optional.ofNullable(accelerateConfiguration);
    }

    public Optional<BucketAnalyticsConfiguration> getAnalyticsConfiguration() {
        if (analyticsConfiguration != null) {
            return Optional.of(analyticsConfiguration);
        }
        return getAllAnalyticsConfigurations().values().stream().findFirst();
    }

    public Optional<BucketAnalyticsConfiguration> getAnalyticsConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return getAnalyticsConfiguration();
        }
        return Optional.ofNullable(getAllAnalyticsConfigurations().get(id));
    }

    public Map<String, BucketAnalyticsConfiguration> getAllAnalyticsConfigurations() {
        Map<String, BucketAnalyticsConfiguration> merged = new LinkedHashMap<>();
        if (analyticsConfigurations != null) {
            merged.putAll(analyticsConfigurations);
        }
        if (analyticsConfiguration != null
                && analyticsConfiguration.analyticsId() != null
                && !analyticsConfiguration.analyticsId().isBlank()) {
            merged.putIfAbsent(analyticsConfiguration.analyticsId(), analyticsConfiguration);
        }
        return Collections.unmodifiableMap(merged);
    }

    public Optional<BucketInventoryConfiguration> getInventoryConfiguration() {
        if (inventoryConfiguration != null) {
            return Optional.of(inventoryConfiguration);
        }
        return getAllInventoryConfigurations().values().stream().findFirst();
    }

    public Optional<BucketInventoryConfiguration> getInventoryConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return getInventoryConfiguration();
        }
        return Optional.ofNullable(getAllInventoryConfigurations().get(id));
    }

    public Map<String, BucketInventoryConfiguration> getAllInventoryConfigurations() {
        Map<String, BucketInventoryConfiguration> merged = new LinkedHashMap<>();
        if (inventoryConfigurations != null) {
            merged.putAll(inventoryConfigurations);
        }
        if (inventoryConfiguration != null
                && inventoryConfiguration.inventoryId() != null
                && !inventoryConfiguration.inventoryId().isBlank()) {
            merged.putIfAbsent(inventoryConfiguration.inventoryId(), inventoryConfiguration);
        }
        return Collections.unmodifiableMap(merged);
    }

    public Optional<BucketMetricsConfiguration> getMetricsConfiguration() {
        if (metricsConfiguration != null) {
            return Optional.of(metricsConfiguration);
        }
        return getAllMetricsConfigurations().values().stream().findFirst();
    }

    public Optional<BucketMetricsConfiguration> getMetricsConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return getMetricsConfiguration();
        }
        return Optional.ofNullable(getAllMetricsConfigurations().get(id));
    }

    public Map<String, BucketMetricsConfiguration> getAllMetricsConfigurations() {
        Map<String, BucketMetricsConfiguration> merged = new LinkedHashMap<>();
        if (metricsConfigurations != null) {
            merged.putAll(metricsConfigurations);
        }
        if (metricsConfiguration != null
                && metricsConfiguration.metricsId() != null
                && !metricsConfiguration.metricsId().isBlank()) {
            merged.putIfAbsent(metricsConfiguration.metricsId(), metricsConfiguration);
        }
        return Collections.unmodifiableMap(merged);
    }

    public Optional<BucketIntelligentTieringConfiguration> getIntelligentTieringConfiguration() {
        if (intelligentTieringConfiguration != null) {
            return Optional.of(intelligentTieringConfiguration);
        }
        return getAllIntelligentTieringConfigurations().values().stream().findFirst();
    }

    public Optional<BucketIntelligentTieringConfiguration> getIntelligentTieringConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return getIntelligentTieringConfiguration();
        }
        return Optional.ofNullable(getAllIntelligentTieringConfigurations().get(id));
    }

    public Map<String, BucketIntelligentTieringConfiguration> getAllIntelligentTieringConfigurations() {
        Map<String, BucketIntelligentTieringConfiguration> merged = new LinkedHashMap<>();
        if (intelligentTieringConfigurations != null) {
            merged.putAll(intelligentTieringConfigurations);
        }
        if (intelligentTieringConfiguration != null
                && intelligentTieringConfiguration.tieringId() != null
                && !intelligentTieringConfiguration.tieringId().isBlank()) {
            merged.putIfAbsent(intelligentTieringConfiguration.tieringId(), intelligentTieringConfiguration);
        }
        return Collections.unmodifiableMap(merged);
    }

    public Optional<BucketEncryptionConfiguration> getEncryptionConfiguration() {
        return Optional.ofNullable(encryptionConfiguration);
    }

    public Optional<BucketLifecycleConfiguration> getLifecycleConfiguration() {
        return Optional.ofNullable(lifecycleConfiguration);
    }

    public Optional<BucketReplicationConfiguration> getReplicationConfiguration() {
        return Optional.ofNullable(replicationConfiguration);
    }

    public Optional<BucketRequestPaymentConfiguration> getRequestPaymentConfiguration() {
        return Optional.ofNullable(requestPaymentConfiguration);
    }

    public Optional<BucketOwnershipControls> getOwnershipControls() {
        return Optional.ofNullable(ownershipControls);
    }

    public Optional<PublicAccessBlockConfiguration> getPublicAccessBlockConfiguration() {
        return Optional.ofNullable(publicAccessBlockConfiguration);
    }

    public Optional<CorsConfiguration> getCorsConfiguration() {
        return Optional.ofNullable(corsConfiguration);
    }

    public Optional<String> getBucketPolicy() {
        return Optional.ofNullable(bucketPolicy);
    }

    public Optional<AbacConfiguration> getAbacConfiguration() {
        return Optional.ofNullable(abacConfiguration);
    }

    public Optional<BucketMetadataConfiguration> getMetadataConfiguration() {
        return Optional.ofNullable(metadataConfiguration);
    }

    public Optional<BucketMetadataTableConfiguration> getMetadataTableConfiguration() {
        return Optional.ofNullable(metadataTableConfiguration);
    }

    public Optional<BucketObjectLockConfiguration> getObjectLockConfiguration() {
        return Optional.ofNullable(objectLockConfiguration);
    }

    public Optional<BucketInventoryTableConfiguration> getInventoryTableConfiguration() {
        return Optional.ofNullable(inventoryTableConfiguration);
    }

    public Optional<BucketJournalTableConfiguration> getJournalTableConfiguration() {
        return Optional.ofNullable(journalTableConfiguration);
    }

    public Optional<BucketTaggingConfiguration> getBucketTaggingConfiguration() {
        return Optional.ofNullable(bucketTaggingConfiguration);
    }

    // ── with* methods ──

    public BucketConfig withLoggingConfiguration(BucketLoggingConfiguration logging) {
        return new BucketConfig(logging, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withWebsiteConfiguration(BucketWebsiteConfiguration website) {
        return new BucketConfig(loggingConfiguration, website, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withNotificationConfiguration(BucketNotificationConfiguration notification) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notification,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withAccelerateConfiguration(BucketAccelerateConfiguration accelerate) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerate, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withAnalyticsConfiguration(BucketAnalyticsConfiguration analytics) {
        Map<String, BucketAnalyticsConfiguration> nextMap = new LinkedHashMap<>(getAllAnalyticsConfigurations());
        if (analytics != null && analytics.analyticsId() != null && !analytics.analyticsId().isBlank()) {
            nextMap.put(analytics.analyticsId(), analytics);
        } else if (analytics == null) {
            nextMap.clear();
        }
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analytics, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap),
            inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withoutAnalyticsConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return withAnalyticsConfiguration(null);
        }
        Map<String, BucketAnalyticsConfiguration> nextMap = new LinkedHashMap<>(getAllAnalyticsConfigurations());
        nextMap.remove(id);
        BucketAnalyticsConfiguration nextPrimary = nextMap.values().stream().findFirst().orElse(null);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, nextPrimary, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap),
            inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withInventoryConfiguration(BucketInventoryConfiguration inventory) {
        Map<String, BucketInventoryConfiguration> nextMap = new LinkedHashMap<>(getAllInventoryConfigurations());
        if (inventory != null && inventory.inventoryId() != null && !inventory.inventoryId().isBlank()) {
            nextMap.put(inventory.inventoryId(), inventory);
        } else if (inventory == null) {
            nextMap.clear();
        }
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventory,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap),
            metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withoutInventoryConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return withInventoryConfiguration(null);
        }
        Map<String, BucketInventoryConfiguration> nextMap = new LinkedHashMap<>(getAllInventoryConfigurations());
        nextMap.remove(id);
        BucketInventoryConfiguration nextPrimary = nextMap.values().stream().findFirst().orElse(null);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, nextPrimary,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap),
            metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withMetricsConfiguration(BucketMetricsConfiguration metrics) {
        Map<String, BucketMetricsConfiguration> nextMap = new LinkedHashMap<>(getAllMetricsConfigurations());
        if (metrics != null && metrics.metricsId() != null && !metrics.metricsId().isBlank()) {
            nextMap.put(metrics.metricsId(), metrics);
        } else if (metrics == null) {
            nextMap.clear();
        }
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metrics, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap),
            intelligentTieringConfigurations);
    }

    public BucketConfig withoutMetricsConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return withMetricsConfiguration(null);
        }
        Map<String, BucketMetricsConfiguration> nextMap = new LinkedHashMap<>(getAllMetricsConfigurations());
        nextMap.remove(id);
        BucketMetricsConfiguration nextPrimary = nextMap.values().stream().findFirst().orElse(null);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            nextPrimary, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap),
            intelligentTieringConfigurations);
    }

    public BucketConfig withIntelligentTieringConfiguration(BucketIntelligentTieringConfiguration tiering) {
        Map<String, BucketIntelligentTieringConfiguration> nextMap = new LinkedHashMap<>(getAllIntelligentTieringConfigurations());
        if (tiering != null && tiering.tieringId() != null && !tiering.tieringId().isBlank()) {
            nextMap.put(tiering.tieringId(), tiering);
        } else if (tiering == null) {
            nextMap.clear();
        }
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, tiering, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap));
    }

    public BucketConfig withoutIntelligentTieringConfiguration(String id) {
        if (id == null || id.isBlank()) {
            return withIntelligentTieringConfiguration(null);
        }
        Map<String, BucketIntelligentTieringConfiguration> nextMap = new LinkedHashMap<>(getAllIntelligentTieringConfigurations());
        nextMap.remove(id);
        BucketIntelligentTieringConfiguration nextPrimary = nextMap.values().stream().findFirst().orElse(null);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, nextPrimary, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations,
            nextMap.isEmpty() ? null : Collections.unmodifiableMap(nextMap));
    }

    public BucketConfig withEncryptionConfiguration(BucketEncryptionConfiguration encryption) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryption,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withLifecycleConfiguration(BucketLifecycleConfiguration lifecycle) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycle, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withReplicationConfiguration(BucketReplicationConfiguration replication) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replication, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withRequestPaymentConfiguration(BucketRequestPaymentConfiguration payment) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, payment,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withOwnershipControls(BucketOwnershipControls ownership) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownership, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withPublicAccessBlock(PublicAccessBlockConfiguration publicAccessBlock) {
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlock, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withCorsConfiguration(CorsConfiguration cors) {
        Objects.requireNonNull(cors);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, cors, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withBucketPolicy(String policy) {
        Objects.requireNonNull(policy);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, policy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withAbacConfiguration(AbacConfiguration abac) {
        Objects.requireNonNull(abac);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abac, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withMetadataConfiguration(BucketMetadataConfiguration metadata) {
        Objects.requireNonNull(metadata);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadata, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withMetadataTableConfiguration(BucketMetadataTableConfiguration metadataTable) {
        Objects.requireNonNull(metadataTable);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTable, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withObjectLockConfiguration(BucketObjectLockConfiguration objectLock) {
        Objects.requireNonNull(objectLock);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLock,
            inventoryTableConfiguration, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withInventoryTableConfiguration(BucketInventoryTableConfiguration inventoryTable) {
        Objects.requireNonNull(inventoryTable);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTable, journalTableConfiguration, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withJournalTableConfiguration(BucketJournalTableConfiguration journalTable) {
        Objects.requireNonNull(journalTable);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTable, bucketTaggingConfiguration,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    public BucketConfig withBucketTaggingConfiguration(BucketTaggingConfiguration tagging) {
        Objects.requireNonNull(tagging);
        return new BucketConfig(loggingConfiguration, websiteConfiguration, notificationConfiguration,
            accelerateConfiguration, analyticsConfiguration, inventoryConfiguration,
            metricsConfiguration, intelligentTieringConfiguration, encryptionConfiguration,
            lifecycleConfiguration, replicationConfiguration, requestPaymentConfiguration,
            ownershipControls, publicAccessBlockConfiguration, corsConfiguration, bucketPolicy,
            abacConfiguration, metadataConfiguration, metadataTableConfiguration, objectLockConfiguration,
            inventoryTableConfiguration, journalTableConfiguration, tagging,
            analyticsConfigurations, inventoryConfigurations, metricsConfigurations, intelligentTieringConfigurations);
    }

    /**
     * Returns EMPTY (all nulls) — useful for clearing all config.
     */
    public BucketConfig clear() {
        return EMPTY;
    }
}
