package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.BucketAccelerateConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketAnalyticsConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.AbacConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.BucketEncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetadataConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetadataTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketIntelligentTieringConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketInventoryConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketInventoryTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketJournalTableConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketObjectLockConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketLoggingConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketMetricsConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketNotificationConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketOwnershipControls;
import com.example.magrathea.objectstore.domain.valueobject.BucketReplicationConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketRequestPaymentConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketWebsiteConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.CorsConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.s3api.dto.command.AbacConfigurationCommand;
import com.example.magrathea.s3api.dto.command.AccelerateConfigurationCommand;
import com.example.magrathea.s3api.dto.command.AnalyticsConfigurationCommand;
import com.example.magrathea.s3api.dto.command.CorsConfigurationCommand;
import com.example.magrathea.s3api.dto.command.EncryptionConfigurationCommand;
import com.example.magrathea.s3api.dto.command.IntelligentTieringConfigurationCommand;
import com.example.magrathea.s3api.dto.command.InventoryConfigurationCommand;
import com.example.magrathea.s3api.dto.command.InventoryTableConfigurationCommand;
import com.example.magrathea.s3api.dto.command.JournalTableConfigurationCommand;
import com.example.magrathea.s3api.dto.command.LifecycleConfigurationCommand;
import com.example.magrathea.s3api.dto.command.LoggingConfigurationCommand;
import com.example.magrathea.s3api.dto.command.MetadataConfigurationCommand;
import com.example.magrathea.s3api.dto.command.MetadataTableConfigurationCommand;
import com.example.magrathea.s3api.dto.command.MetricsConfigurationCommand;
import com.example.magrathea.s3api.dto.command.NotificationConfigurationCommand;
import com.example.magrathea.s3api.dto.command.ObjectLockConfigurationCommand;
import com.example.magrathea.s3api.dto.command.OwnershipControlsCommand;
import com.example.magrathea.s3api.dto.command.PublicAccessBlockCommand;
import com.example.magrathea.s3api.dto.command.ReplicationConfigurationCommand;
import com.example.magrathea.s3api.dto.command.RequestPaymentConfigurationCommand;
import com.example.magrathea.s3api.dto.command.WebsiteConfigurationCommand;
import com.example.magrathea.s3api.dto.query.AbacConfigurationQuery;
import com.example.magrathea.s3api.dto.query.BucketAccelerateQuery;
import com.example.magrathea.s3api.dto.query.BucketAnalyticsListQuery;
import com.example.magrathea.s3api.dto.query.BucketAnalyticsQuery;
import com.example.magrathea.s3api.dto.query.BucketCorsQuery;
import com.example.magrathea.s3api.dto.query.BucketEncryptionQuery;
import com.example.magrathea.s3api.dto.query.BucketIntelligentTieringListQuery;
import com.example.magrathea.s3api.dto.query.BucketIntelligentTieringQuery;
import com.example.magrathea.s3api.dto.query.BucketInventoryListQuery;
import com.example.magrathea.s3api.dto.query.BucketInventoryQuery;
import com.example.magrathea.s3api.dto.query.BucketLifecycleQuery;
import com.example.magrathea.s3api.dto.query.BucketLoggingQuery;
import com.example.magrathea.s3api.dto.query.BucketMetricsListQuery;
import com.example.magrathea.s3api.dto.query.BucketMetricsQuery;
import com.example.magrathea.s3api.dto.query.BucketNotificationQuery;
import com.example.magrathea.s3api.dto.query.BucketOwnershipControlsQuery;
import com.example.magrathea.s3api.dto.query.BucketPolicyStatusQuery;
import com.example.magrathea.s3api.dto.query.BucketReplicationQuery;
import com.example.magrathea.s3api.dto.query.BucketRequestPaymentQuery;
import com.example.magrathea.s3api.dto.query.BucketWebsiteQuery;
import com.example.magrathea.s3api.dto.query.InventoryTableConfigurationQuery;
import com.example.magrathea.s3api.dto.query.JournalTableConfigurationQuery;
import com.example.magrathea.s3api.dto.query.MetadataConfigurationQuery;
import com.example.magrathea.s3api.dto.query.MetadataTableConfigurationQuery;
import com.example.magrathea.s3api.dto.query.ObjectLockConfigurationQuery;
import com.example.magrathea.s3api.dto.query.PublicAccessBlockQuery;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.dataformat.xml.XmlMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Bucket configuration operations.
 *
 * The primary S3 bucket configuration endpoints are driven by a registry of
 * small strategies. Each strategy owns extraction, command decoding, aggregate
 * transition, deletion, and query DTO mapping for one configuration type.
 */
public class S3BucketConfigHandler {

    private static final int MAX_CONFIGURATION_XML_BYTES = 256 * 1024;
    private static final int MAX_BUCKET_POLICY_BYTES = 20 * 1024;
    private static final Set<String> S3_CORS_ALLOWED_METHODS =
        Set.of("GET", "PUT", "HEAD", "POST", "DELETE");
    private static final Set<String> POLICY_PRINCIPAL_TYPES =
        Set.of("AWS", "Service", "Federated", "CanonicalUser");
    private static final XmlMapper XML_MAPPER = XmlMapper.builder().build();
    private static final JsonMapper JSON_MAPPER = JsonMapper.builder(
        JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build()).build();

    private enum ConfigType {
        CORS,
        LIFECYCLE,
        POLICY,
        ENCRYPTION,
        LOGGING,
        WEBSITE,
        NOTIFICATION,
        REPLICATION,
        REQUEST_PAYMENT,
        OWNERSHIP_CONTROLS,
        PUBLIC_ACCESS_BLOCK,
        ACCELERATE,
        ANALYTICS,
        INVENTORY,
        METRICS,
        INTELLIGENT_TIERING
    }

    private record ConfigStrategy<V>(
        String errorCode,
        String errorMessage,
        MediaType responseType,
        BiFunction<ServerRequest, Bucket, Optional<V>> extractor,
        BiFunction<ServerRequest, Bucket, Mono<V>> reader,
        BiFunction<Bucket, V, Mono<Bucket>> applier,
        Function<Bucket, Bucket> deleter,
        Function<V, Object> responseMapper,
        Predicate<V> present,
        BiFunction<Bucket, V, Mono<ServerResponse>> rejection
    ) {}

    private final ReactiveBucketService bucketService;
    private final com.example.magrathea.reactive.application.service.ReactiveObjectService objectService;
    private final S3ObjectAclStore aclStore;
    private final Map<ConfigType, ConfigStrategy<?>> registry;

    // EP-2: every bucket configuration family is now persisted on the Bucket aggregate
    // (durable via BucketStore in storage-engine mode). No handler-local config state
    // remains in the web adapter.

    public S3BucketConfigHandler(ReactiveBucketService bucketService) {
        this(bucketService, null, null);
    }

    public S3BucketConfigHandler(
            ReactiveBucketService bucketService,
            com.example.magrathea.reactive.application.service.ReactiveObjectService objectService) {
        this(bucketService, objectService, null);
    }

    public S3BucketConfigHandler(
            ReactiveBucketService bucketService,
            com.example.magrathea.reactive.application.service.ReactiveObjectService objectService,
            S3ObjectAclStore aclStore) {
        this.bucketService = bucketService;
        this.objectService = objectService;
        this.aclStore = aclStore;
        this.registry = buildRegistry();
    }

    /**
     * Retained for test-glue compatibility. All bucket configuration families now live
     * on the durable Bucket aggregate, so there is no handler-local state to reset;
     * repository reset/reload handles configuration state.
     */
    public void resetInMemoryConfigurations() {
        LIFECYCLE_EXTRAS_BY_BUCKET.clear();
    }

    // ─────────────────────────────────────────────────────
    //  Registry and generic dispatch
    // ─────────────────────────────────────────────────────

    private Map<ConfigType, ConfigStrategy<?>> buildRegistry() {
        return Map.ofEntries(
            Map.entry(ConfigType.CORS, xmlStrategy(
                "NoSuchCORSConfiguration", "The CORS configuration is not found",
                CorsConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getCorsConfiguration),
                this::toCorsConfiguration,
                Bucket::withCorsConfiguration,
                Bucket::withCorsConfigurationDeleted,
                this::toCorsQuery,
                cors -> cors.corsRules() != null && !cors.corsRules().isEmpty(),
                this::rejectInvalidCorsConfiguration
            )),
            Map.entry(ConfigType.LIFECYCLE, xmlStrategy(
                "NoSuchLifecycleConfiguration", "The lifecycle configuration does not exist",
                LifecycleConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getLifecycleConfiguration),
                this::toLifecycleConfiguration,
                Bucket::withLifecycleConfiguration,
                Bucket::withLifecycleConfigurationDeleted,
                lc -> BucketLifecycleQuery.from(Optional.of(lc)),
                lifecycle -> lifecycle.rules() != null && !lifecycle.rules().isEmpty()
            )),
            Map.entry(ConfigType.POLICY, policyStrategy()),
            Map.entry(ConfigType.ENCRYPTION, new ConfigStrategy<>(
                "ServerSideEncryptionConfigurationNotFoundError",
                "The server side encryption configuration was not found",
                MediaType.APPLICATION_XML,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getEncryptionConfiguration),
                this::readStrictBucketEncryption,
                (bucket, value) -> Mono.just(bucket.withEncryptionConfiguration(value)),
                Bucket::withEncryptionConfigurationDeleted,
                S3BucketConfigHandler::toBucketEncryptionXml,
                value -> value.hasEncryption() || blockedEncryptionType(value).isPresent(),
                this::rejectEncryptionOnLoggingTarget
            )),
            Map.entry(ConfigType.LOGGING, new ConfigStrategy<>(
                "NoSuchLoggingConfiguration",
                "The logging configuration does not exist",
                MediaType.APPLICATION_XML,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getLoggingConfiguration),
                (request, bucket) -> readXmlBody(request, LoggingConfigurationCommand.class)
                    .map(cmd -> new BucketLoggingConfiguration(
                        bucket.name(), cmd.effectiveTargetBucket(), cmd.effectiveTargetPrefix())),
                (bucket, value) -> Mono.just(
                    (value.targetBucket() == null || value.targetBucket().isBlank())
                        ? bucket.withLoggingConfigurationDeleted()
                        : bucket.withLoggingConfiguration(value)),
                Bucket::withLoggingConfigurationDeleted,
                lc -> BucketLoggingQuery.from(Optional.of(lc)),
                value -> value.targetBucket() != null && !value.targetBucket().isBlank(),
                this::noConfigRejection
            )),
            Map.entry(ConfigType.WEBSITE, xmlStrategy(
                "NoSuchWebsiteConfiguration", "The website configuration does not exist",
                WebsiteConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getWebsiteConfiguration),
                (bucket, cmd) -> new BucketWebsiteConfiguration(bucket.name(),
                    cmd.indexDocument() == null ? null : cmd.indexDocument().suffix(),
                    cmd.errorDocument() == null ? null : cmd.errorDocument().key(),
                    cmd.redirectAllRequestsTo() == null ? null : cmd.redirectAllRequestsTo().hostName(),
                    null,
                    cmd.redirectAllRequestsTo() == null ? null : cmd.redirectAllRequestsTo().protocol()),
                Bucket::withWebsiteConfiguration,
                Bucket::withWebsiteConfigurationDeleted,
                wc -> BucketWebsiteQuery.from(Optional.of(wc))
            )),
            Map.entry(ConfigType.NOTIFICATION, xmlStrategy(
                "NoSuchNotificationConfiguration", "The notification configuration does not exist",
                NotificationConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getNotificationConfiguration),
                this::toNotificationConfiguration,
                Bucket::withNotificationConfiguration,
                Bucket::withNotificationConfigurationDeleted,
                nc -> BucketNotificationQuery.from(Optional.of(nc)),
                notification -> notification.events() != null && !notification.events().isEmpty()
            )),
            Map.entry(ConfigType.REPLICATION, xmlStrategy(
                "NoSuchReplicationConfiguration", "The replication configuration does not exist",
                ReplicationConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getReplicationConfiguration),
                this::toReplicationConfiguration,
                Bucket::withReplicationConfiguration,
                Bucket::withReplicationConfigurationDeleted,
                rc -> BucketReplicationQuery.from(Optional.of(rc))
            )),
            Map.entry(ConfigType.REQUEST_PAYMENT, xmlStrategy(
                "NoSuchRequestPaymentConfiguration", "The request payment configuration does not exist",
                RequestPaymentConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getRequestPaymentConfiguration),
                (bucket, cmd) -> new BucketRequestPaymentConfiguration(bucket.name(), cmd.payer()),
                Bucket::withRequestPaymentConfiguration,
                Bucket::withRequestPaymentConfigurationDeleted,
                rpc -> BucketRequestPaymentQuery.from(Optional.of(rpc))
            )),
            Map.entry(ConfigType.OWNERSHIP_CONTROLS, ownershipControlsStrategy()),
            Map.entry(ConfigType.PUBLIC_ACCESS_BLOCK, new ConfigStrategy<>(
                "NoSuchPublicAccessBlockConfiguration",
                "The public access block configuration does not exist",
                MediaType.APPLICATION_XML,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getPublicAccessBlockConfiguration),
                this::readStrictPublicAccessBlock,
                (bucket, value) -> Mono.just(bucket.withPublicAccessBlockConfiguration(value)),
                Bucket::withPublicAccessBlockConfigurationDeleted,
                pab -> PublicAccessBlockQuery.from(Optional.of(pab)),
                value -> true,
                this::noConfigRejection
            )),
            Map.entry(ConfigType.ACCELERATE, xmlStrategy(
                "NoSuchAccelerateConfiguration", "The accelerate configuration does not exist",
                AccelerateConfigurationCommand.class,
                (request, bucket) -> bucketConfig(bucket, BucketConfig::getAccelerateConfiguration),
                (bucket, cmd) -> new BucketAccelerateConfiguration(bucket.name(), cmd.status()),
                Bucket::withAccelerateConfiguration,
                Bucket::withAccelerateConfigurationDeleted,
                ac -> BucketAccelerateQuery.from(Optional.of(ac))
            )),
            Map.entry(ConfigType.ANALYTICS, analyticsStrategy()),
            Map.entry(ConfigType.INVENTORY, inventoryStrategy()),
            Map.entry(ConfigType.METRICS, new ConfigStrategy<>(
                "NoSuchMetricsConfiguration",
                "The metrics configuration does not exist",
                MediaType.APPLICATION_XML,
                this::extractMetrics,
                (request, bucket) -> readXmlBody(request, MetricsConfigurationCommand.class)
                    .map(cmd -> new BucketMetricsConfiguration(bucket.name(),
                        firstNonBlank(request.queryParam("id").orElse(null), cmd.id()),
                        cmd.filter() != null ? cmd.filter().prefix() : null)),
                (bucket, value) -> Mono.just(bucket.withMetricsConfiguration(value)),
                Bucket::withMetricsConfigurationDeleted,
                mc -> BucketMetricsQuery.from(Optional.of(mc)),
                value -> value.metricsId() != null && !value.metricsId().isBlank(),
                this::noConfigRejection
            )),
            Map.entry(ConfigType.INTELLIGENT_TIERING, new ConfigStrategy<>(
                "NoSuchIntelligentTieringConfiguration",
                "The intelligent-tiering configuration does not exist",
                MediaType.APPLICATION_XML,
                this::extractIntelligentTiering,
                (request, bucket) -> readXmlBody(request, IntelligentTieringConfigurationCommand.class)
                    .map(cmd -> new BucketIntelligentTieringConfiguration(bucket.name(),
                        firstNonBlank(request.queryParam("id").orElse(null), cmd.id()),
                        cmd.tieringPolicy() != null ? cmd.tieringPolicy().tieringRule() : null,
                        cmd.autoTieringStatus())),
                (bucket, value) -> Mono.just(bucket.withIntelligentTieringConfiguration(value)),
                Bucket::withIntelligentTieringConfigurationDeleted,
                itc -> BucketIntelligentTieringQuery.from(Optional.of(itc)),
                value -> value.tieringId() != null && !value.tieringId().isBlank(),
                this::noConfigRejection
            ))
        );
    }

    private <C, V> ConfigStrategy<V> xmlStrategy(String errorCode,
                                                  String errorMessage,
                                                  Class<C> commandClass,
                                                  BiFunction<ServerRequest, Bucket, Optional<V>> extractor,
                                                  BiFunction<Bucket, C, V> mapper,
                                                  BiFunction<Bucket, V, Bucket> applier,
                                                  Function<Bucket, Bucket> deleter,
                                                  Function<V, Object> responseMapper) {
        return xmlStrategy(errorCode, errorMessage, commandClass, extractor, mapper, applier, deleter,
            responseMapper, value -> true);
    }

    private <C, V> ConfigStrategy<V> xmlStrategy(String errorCode,
                                                  String errorMessage,
                                                  Class<C> commandClass,
                                                  BiFunction<ServerRequest, Bucket, Optional<V>> extractor,
                                                  BiFunction<Bucket, C, V> mapper,
                                                  BiFunction<Bucket, V, Bucket> applier,
                                                  Function<Bucket, Bucket> deleter,
                                                  Function<V, Object> responseMapper,
                                                  Predicate<V> present) {
        return xmlStrategy(errorCode, errorMessage, commandClass, extractor, mapper, applier, deleter,
            responseMapper, present, this::noConfigRejection);
    }

    private <C, V> ConfigStrategy<V> xmlStrategy(String errorCode,
                                                  String errorMessage,
                                                  Class<C> commandClass,
                                                  BiFunction<ServerRequest, Bucket, Optional<V>> extractor,
                                                  BiFunction<Bucket, C, V> mapper,
                                                  BiFunction<Bucket, V, Bucket> applier,
                                                  Function<Bucket, Bucket> deleter,
                                                  Function<V, Object> responseMapper,
                                                  Predicate<V> present,
                                                  BiFunction<Bucket, V, Mono<ServerResponse>> rejection) {
        return new ConfigStrategy<>(
            errorCode,
            errorMessage,
            MediaType.APPLICATION_XML,
            extractor,
            (request, bucket) -> readXmlBody(request, commandClass).map(cmd -> mapper.apply(bucket, cmd)),
            (bucket, value) -> Mono.just(applier.apply(bucket, value)),
            deleter,
            responseMapper,
            present,
            rejection
        );
    }

    private <C> Mono<C> readXmlBody(ServerRequest request, Class<C> commandClass) {
        var contentType = request.headers().contentType();
        if (contentType.isPresent()
            && !MediaType.APPLICATION_OCTET_STREAM.isCompatibleWith(contentType.get())) {
            return request.bodyToMono(commandClass);
        }
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
            .flatMap(buffer -> {
                byte[] body = new byte[buffer.readableByteCount()];
                try {
                    buffer.read(body);
                } finally {
                    DataBufferUtils.release(buffer);
                }
                return Mono.fromCallable(() -> XML_MAPPER.readValue(body, commandClass));
            });
    }

    private ConfigStrategy<String> policyStrategy() {
        return new ConfigStrategy<>(
            "NoSuchBucketPolicy",
            "The bucket policy does not exist",
            MediaType.APPLICATION_JSON,
            (request, bucket) -> bucketConfig(bucket, BucketConfig::getBucketPolicy),
            this::readPolicyBody,
            (bucket, policy) -> Mono.just(bucket.withBucketPolicy(policy)),
            Bucket::withBucketPolicyDeleted,
            policy -> policy,
            policy -> policy != null && !policy.isBlank(),
            this::rejectBlockedPublicPolicy
        );
    }

    private ConfigStrategy<BucketOwnershipControls> ownershipControlsStrategy() {
        return new ConfigStrategy<>(
            "OwnershipControlsNotFoundError",
            "The bucket ownership controls were not found",
            MediaType.APPLICATION_XML,
            (request, bucket) -> bucketConfig(bucket, BucketConfig::getOwnershipControls),
            (request, bucket) -> request.bodyToMono(OwnershipControlsCommand.class)
                .map(cmd -> new BucketOwnershipControls(bucket.name(), cmd.effectiveId(), cmd.effectiveOwnership())),
            (bucket, value) -> Mono.just(bucket.withOwnershipControls(value)),
            Bucket::withOwnershipControlsDeleted,
            oc -> BucketOwnershipControlsQuery.from(Optional.of(oc)),
            value -> true,
            this::rejectOwnershipReversion
        );
    }

    private Mono<PublicAccessBlockConfiguration> readStrictPublicAccessBlock(ServerRequest request, Bucket bucket) {
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
            .flatMap(buffer -> {
                byte[] bytes = new byte[buffer.readableByteCount()];
                try {
                    buffer.read(bytes);
                } finally {
                    DataBufferUtils.release(buffer);
                }
                try {
                    var factory = javax.xml.parsers.DocumentBuilderFactory.newInstance();
                    factory.setNamespaceAware(true);
                    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                    factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
                    factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
                    factory.setExpandEntityReferences(false);
                    var doc = factory.newDocumentBuilder().parse(new java.io.ByteArrayInputStream(bytes));
                    var root = doc.getDocumentElement();
                    String rootName = root == null ? null : (root.getLocalName() != null ? root.getLocalName() : root.getNodeName());
                    if (!"PublicAccessBlockConfiguration".equals(rootName)) {
                        return Mono.error(new MalformedPublicAccessBlockXmlException("Expected PublicAccessBlockConfiguration"));
                    }
                    java.util.Set<String> seen = new java.util.HashSet<>();
                    boolean blockAcls = false, ignoreAcls = false, blockPolicy = false, restrictBuckets = false;
                    var children = root.getChildNodes();
                    for (int i = 0; i < children.getLength(); i++) {
                        var node = children.item(i);
                        if (node.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) {
                            continue;
                        }
                        String name = node.getLocalName() != null ? node.getLocalName() : node.getNodeName();
                        if (!seen.add(name)) {
                            return Mono.error(new MalformedPublicAccessBlockXmlException("Duplicate element: " + name));
                        }
                        String rawVal = node.getTextContent() == null ? "" : node.getTextContent().trim();
                        if (!"true".equalsIgnoreCase(rawVal) && !"false".equalsIgnoreCase(rawVal)) {
                            return Mono.error(new MalformedPublicAccessBlockXmlException("Invalid boolean for " + name));
                        }
                        boolean parsed = "true".equalsIgnoreCase(rawVal);
                        switch (name) {
                            case "BlockPublicAcls" -> blockAcls = parsed;
                            case "IgnorePublicAcls" -> ignoreAcls = parsed;
                            case "BlockPublicPolicy" -> blockPolicy = parsed;
                            case "RestrictPublicBuckets" -> restrictBuckets = parsed;
                            default -> {
                                return Mono.error(new MalformedPublicAccessBlockXmlException("Unknown element: " + name));
                            }
                        }
                    }
                    return Mono.just(new PublicAccessBlockConfiguration(
                        bucket.name(), blockAcls, ignoreAcls, blockPolicy, restrictBuckets));
                } catch (MalformedPublicAccessBlockXmlException ex) {
                    return Mono.error(ex);
                } catch (Exception ex) {
                    return Mono.error(new MalformedPublicAccessBlockXmlException("Malformed PublicAccessBlock XML"));
                }
            });
    }

    private static final class MalformedPublicAccessBlockXmlException extends RuntimeException {
        private MalformedPublicAccessBlockXmlException(String message) {
            super(message);
        }
    }

    private static final class MalformedBucketEncryptionXmlException extends RuntimeException {
        private MalformedBucketEncryptionXmlException(String message) {
            super(message);
        }
    }

    private static final class InvalidBucketEncryptionArgumentException extends RuntimeException {
        private InvalidBucketEncryptionArgumentException(String message) {
            super(message);
        }
    }

    static boolean isSseCBlocked(Bucket bucket) {
        if (bucket == null || bucket.bucketConfig() == null) {
            return false;
        }
        return bucket.bucketConfig().getEncryptionConfiguration()
            .map(cfg -> "blocked:SSE-C".equals(cfg.ruleId()))
            .orElse(false);
    }

    static Optional<String> blockedEncryptionType(BucketEncryptionConfiguration cfg) {
        if (cfg == null || cfg.ruleId() == null) {
            return Optional.empty();
        }
        if ("blocked:SSE-C".equals(cfg.ruleId())) {
            return Optional.of("SSE-C");
        }
        if ("blocked:NONE".equals(cfg.ruleId())) {
            return Optional.of("NONE");
        }
        return Optional.empty();
    }

    private static String toBucketEncryptionXml(BucketEncryptionConfiguration cfg) {
        StringBuilder sb = new StringBuilder(256);
        sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
        sb.append("<ServerSideEncryptionConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Rule>");
        if (cfg.hasEncryption()) {
            sb.append("<ApplyServerSideEncryptionByDefault>");
            sb.append("<SSEAlgorithm>").append(escapeXml(cfg.algorithm())).append("</SSEAlgorithm>");
            if (cfg.kmsKeyId() != null && !cfg.kmsKeyId().isBlank()) {
                sb.append("<KMSMasterKeyID>").append(escapeXml(cfg.kmsKeyId())).append("</KMSMasterKeyID>");
            }
            sb.append("</ApplyServerSideEncryptionByDefault>");
        }
        var blocked = blockedEncryptionType(cfg);
        if (blocked.isPresent()) {
            sb.append("<BlockedEncryptionTypes><EncryptionType>")
                .append(blocked.get())
                .append("</EncryptionType></BlockedEncryptionTypes>");
        }
        sb.append("</Rule></ServerSideEncryptionConfiguration>");
        return sb.toString();
    }

    private static String escapeXml(String s) {
        if (s == null) return "";
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace("\"", "&quot;").replace("'", "&apos;");
    }

    private Mono<BucketEncryptionConfiguration> readStrictBucketEncryption(ServerRequest request, Bucket bucket) {
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
            .flatMap(buffer -> {
                byte[] bytes = new byte[buffer.readableByteCount()];
                try {
                    buffer.read(bytes);
                } finally {
                    DataBufferUtils.release(buffer);
                }
                try {
                    var factory = javax.xml.parsers.DocumentBuilderFactory.newInstance();
                    factory.setNamespaceAware(true);
                    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                    factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
                    factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
                    factory.setExpandEntityReferences(false);
                    var doc = factory.newDocumentBuilder().parse(new java.io.ByteArrayInputStream(bytes));
                    var root = doc.getDocumentElement();
                    String rootName = root == null ? null : (root.getLocalName() != null ? root.getLocalName() : root.getNodeName());
                    if ("EncryptionConfiguration".equals(rootName)) {
                        String legacyAlgorithm = null;
                        String legacyKmsKeyId = null;
                        var legacyChildren = root.getChildNodes();
                        for (int i = 0; i < legacyChildren.getLength(); i++) {
                            var child = legacyChildren.item(i);
                            if (child.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) {
                                continue;
                            }
                            String name = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                            String val = child.getTextContent() == null ? "" : child.getTextContent().trim();
                            if ("Algorithm".equals(name) || "SSEAlgorithm".equals(name)) {
                                legacyAlgorithm = val;
                            } else if ("KmsKeyId".equals(name) || "KMSMasterKeyID".equals(name)) {
                                if (!val.isEmpty()) {
                                    legacyKmsKeyId = val;
                                }
                            } else {
                                return Mono.error(new MalformedBucketEncryptionXmlException("Unexpected element under EncryptionConfiguration: " + name));
                            }
                        }
                        if (legacyAlgorithm == null || (!"AES256".equals(legacyAlgorithm) && !"aws:kms".equals(legacyAlgorithm) && !"aws:kms:dsse".equals(legacyAlgorithm))) {
                            return Mono.error(new MalformedBucketEncryptionXmlException("Invalid legacy encryption algorithm"));
                        }
                        if ("AES256".equals(legacyAlgorithm) && legacyKmsKeyId != null) {
                            return Mono.error(new InvalidBucketEncryptionArgumentException("KMSMasterKeyID cannot be specified with AES256"));
                        }
                        return Mono.just(new BucketEncryptionConfiguration(bucket.name(), "default", legacyAlgorithm, legacyKmsKeyId));
                    }
                    if (!"ServerSideEncryptionConfiguration".equals(rootName)) {
                        return Mono.error(new MalformedBucketEncryptionXmlException("Expected ServerSideEncryptionConfiguration"));
                    }
                    java.util.List<org.w3c.dom.Node> rules = new java.util.ArrayList<>();
                    var rootChildren = root.getChildNodes();
                    for (int i = 0; i < rootChildren.getLength(); i++) {
                        var child = rootChildren.item(i);
                        if (child.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) {
                            continue;
                        }
                        String name = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                        if (!"Rule".equals(name)) {
                            return Mono.error(new MalformedBucketEncryptionXmlException("Unexpected element under ServerSideEncryptionConfiguration: " + name));
                        }
                        rules.add(child);
                    }
                    if (rules.size() != 1) {
                        return Mono.error(new MalformedBucketEncryptionXmlException("Expected exactly one Rule element"));
                    }
                    var ruleNode = rules.get(0);
                    java.util.Set<String> seenRuleChildren = new java.util.HashSet<>();
                    String sseAlgorithm = null;
                    String kmsKeyId = null;
                    String ruleId = "default";
                    boolean hasApplyByDefault = false;
                    boolean hasBlockedTypes = false;
                    var ruleChildren = ruleNode.getChildNodes();
                    for (int i = 0; i < ruleChildren.getLength(); i++) {
                        var child = ruleChildren.item(i);
                        if (child.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) {
                            continue;
                        }
                        String name = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                        if (!seenRuleChildren.add(name)) {
                            return Mono.error(new MalformedBucketEncryptionXmlException("Duplicate element under Rule: " + name));
                        }
                        switch (name) {
                            case "ApplyServerSideEncryptionByDefault" -> {
                                hasApplyByDefault = true;
                                java.util.Set<String> seenDef = new java.util.HashSet<>();
                                var defChildren = child.getChildNodes();
                                for (int j = 0; j < defChildren.getLength(); j++) {
                                    var dc = defChildren.item(j);
                                    if (dc.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) {
                                        continue;
                                    }
                                    String dName = dc.getLocalName() != null ? dc.getLocalName() : dc.getNodeName();
                                    if (!seenDef.add(dName)) {
                                        return Mono.error(new MalformedBucketEncryptionXmlException("Duplicate element: " + dName));
                                    }
                                    String val = dc.getTextContent() == null ? "" : dc.getTextContent().trim();
                                    if ("SSEAlgorithm".equals(dName)) {
                                        if (!"AES256".equals(val) && !"aws:kms".equals(val) && !"aws:kms:dsse".equals(val)) {
                                            return Mono.error(new MalformedBucketEncryptionXmlException("Invalid SSEAlgorithm: " + val));
                                        }
                                        sseAlgorithm = val;
                                    } else if ("KMSMasterKeyID".equals(dName)) {
                                        if (!val.isEmpty()) {
                                            kmsKeyId = val;
                                        }
                                    } else {
                                        return Mono.error(new MalformedBucketEncryptionXmlException("Unknown element in ApplyServerSideEncryptionByDefault: " + dName));
                                    }
                                }
                                if (sseAlgorithm == null) {
                                    return Mono.error(new MalformedBucketEncryptionXmlException("Missing SSEAlgorithm"));
                                }
                                if ("AES256".equals(sseAlgorithm) && kmsKeyId != null) {
                                    return Mono.error(new InvalidBucketEncryptionArgumentException(
                                        "KMSMasterKeyID is not valid when SSEAlgorithm is AES256"));
                                }
                            }
                            case "BucketKeyEnabled" -> {
                                String val = child.getTextContent() == null ? "" : child.getTextContent().trim();
                                if (!"true".equalsIgnoreCase(val) && !"false".equalsIgnoreCase(val)) {
                                    return Mono.error(new MalformedBucketEncryptionXmlException("Invalid BucketKeyEnabled"));
                                }
                            }
                            case "BlockedEncryptionTypes" -> {
                                hasBlockedTypes = true;
                                boolean sawAnyType = false;
                                boolean blocksSseC = false;
                                var btChildren = child.getChildNodes();
                                for (int j = 0; j < btChildren.getLength(); j++) {
                                    var btc = btChildren.item(j);
                                    if (btc.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) {
                                        continue;
                                    }
                                    String btName = btc.getLocalName() != null ? btc.getLocalName() : btc.getNodeName();
                                    if (!"EncryptionType".equals(btName)) {
                                        return Mono.error(new MalformedBucketEncryptionXmlException("Unknown element in BlockedEncryptionTypes: " + btName));
                                    }
                                    String val = btc.getTextContent() == null ? "" : btc.getTextContent().trim();
                                    if (!"SSE-C".equals(val) && !"NONE".equals(val)) {
                                        return Mono.error(new MalformedBucketEncryptionXmlException("Invalid EncryptionType: " + val));
                                    }
                                    sawAnyType = true;
                                    if ("SSE-C".equals(val)) {
                                        blocksSseC = true;
                                    }
                                }
                                if (!sawAnyType) {
                                    return Mono.error(new MalformedBucketEncryptionXmlException("Empty BlockedEncryptionTypes"));
                                }
                                ruleId = blocksSseC ? "blocked:SSE-C" : "blocked:NONE";
                            }
                            default -> {
                                return Mono.error(new MalformedBucketEncryptionXmlException("Unknown element under Rule: " + name));
                            }
                        }
                    }
                    if (!hasApplyByDefault && !hasBlockedTypes) {
                        return Mono.error(new MalformedBucketEncryptionXmlException("Rule must specify encryption or blocked types"));
                    }
                    return Mono.just(new BucketEncryptionConfiguration(bucket.name(), ruleId, sseAlgorithm, kmsKeyId));
                } catch (MalformedBucketEncryptionXmlException | InvalidBucketEncryptionArgumentException ex) {
                    return Mono.error(ex);
                } catch (Exception ex) {
                    return Mono.error(new MalformedBucketEncryptionXmlException("Malformed ServerSideEncryptionConfiguration XML"));
                }
            });
    }

    private Mono<ServerResponse> rejectEncryptionOnLoggingTarget(Bucket bucket, BucketEncryptionConfiguration next) {
        if (next == null || !next.hasEncryption()) {
            return Mono.empty();
        }
        return bucketService.findAllBuckets()
            .filter(other -> other.bucketConfig() != null
                && other.bucketConfig().getLoggingConfiguration()
                    .map(lc -> lc.targetBucket() != null && lc.targetBucket().equals(bucket.name()))
                    .orElse(false))
            .hasElements()
            .flatMap(isLogTarget -> isLogTarget
                ? S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Default encryption cannot be enabled on a bucket that is a logging target")
                : Mono.empty());
    }

    private ConfigStrategy<BucketAnalyticsConfiguration> analyticsStrategy() {
        return new ConfigStrategy<>(
            "NoSuchAnalyticsConfiguration",
            "The analytics configuration does not exist",
            MediaType.APPLICATION_XML,
            this::extractAnalytics,
            (request, bucket) -> readXmlBody(request, AnalyticsConfigurationCommand.class)
                .map(cmd -> new BucketAnalyticsConfiguration(bucket.name(),
                    firstNonBlank(resolveAnalyticsId(request), cmd.id()),
                    cmd.filter() != null ? cmd.filter().prefix() : null)),
            (bucket, value) -> Mono.just(bucket.withAnalyticsConfiguration(value)),
            Bucket::withAnalyticsConfigurationDeleted,
            ac -> BucketAnalyticsQuery.from(Optional.of(ac)),
            value -> value.analyticsId() != null && !value.analyticsId().isBlank(),
            this::noConfigRejection
        );
    }

    private ConfigStrategy<BucketInventoryConfiguration> inventoryStrategy() {
        return new ConfigStrategy<>(
            "NoSuchInventoryConfiguration",
            "The inventory configuration does not exist",
            MediaType.APPLICATION_XML,
            this::extractInventory,
            (request, bucket) -> readXmlBody(request, InventoryConfigurationCommand.class)
                .map(cmd -> new BucketInventoryConfiguration(bucket.name(),
                    firstNonBlank(resolveInventoryId(request), cmd.id()),
                    cmd.effectiveFormat(),
                    cmd.schedule() != null ? cmd.schedule().frequency() : null,
                    cmd.isEffectiveEnabled(),
                    cmd.effectiveDestinationBucket(),
                    cmd.effectiveDestinationPrefix())),
            (bucket, value) -> Mono.just(bucket.withInventoryConfiguration(value)),
            Bucket::withInventoryConfigurationDeleted,
            ic -> BucketInventoryQuery.from(Optional.of(ic)),
            value -> value.inventoryId() != null && !value.inventoryId().isBlank(),
            this::noConfigRejection
        );
    }

    private Mono<ServerResponse> findBucket(ServerRequest request,
                                            Function<Bucket, Mono<ServerResponse>> handler) {
        var bucketName = request.pathVariable("bucket");
        return bucketService.findByName(bucketName)
            .flatMap(handler)
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    @SuppressWarnings("unchecked")
    private <V> ConfigStrategy<V> strategy(ConfigType type) {
        return (ConfigStrategy<V>) registry.get(type);
    }

    private <V> Mono<ServerResponse> getConfig(ServerRequest request, ConfigType type) {
        var selected = this.<V>strategy(type);
        return findBucket(request, bucket -> getConfig(request, bucket, selected));
    }

    private <V> Mono<ServerResponse> getConfig(ServerRequest request, Bucket bucket, ConfigStrategy<V> selected) {
        return selected.extractor().apply(request, bucket)
            .filter(selected.present())
            .map(value -> ServerResponse.ok()
                .contentType(selected.responseType())
                .bodyValue(selected.responseMapper().apply(value)))
            .orElseGet(() -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                selected.errorCode(), selected.errorMessage()));
    }

    private <V> Mono<ServerResponse> putConfig(ServerRequest request, ConfigType type) {
        var selected = this.<V>strategy(type);
        return findBucket(request, bucket -> selected.reader().apply(request, bucket)
            .flatMap(value -> selected.rejection().apply(bucket, value)
                .switchIfEmpty(Mono.defer(() -> selected.applier().apply(bucket, value)
                    .flatMap(bucketService::updateBucket)
                    .then(ServerResponse.ok().build()))))
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST,
                "InvalidRequest", "Missing configuration body")));
    }

    private <V> Mono<ServerResponse> deleteConfig(ServerRequest request, ConfigType type) {
        var selected = this.<V>strategy(type);
        return findBucket(request, bucket -> bucketService.updateBucket(selected.deleter().apply(bucket))
            .then(ServerResponse.noContent().build()));
    }

    private <V> Optional<V> bucketConfig(Bucket bucket, Function<BucketConfig, Optional<V>> extractor) {
        return bucket.bucketConfig() != null ? extractor.apply(bucket.bucketConfig()) : Optional.empty();
    }

    private <V> Mono<ServerResponse> noConfigRejection(Bucket bucket, V value) {
        return Mono.empty();
    }

    private Mono<ServerResponse> rejectInvalidCorsConfiguration(
            Bucket bucket, CorsConfiguration configuration) {
        boolean hasUnsupportedMethod = configuration.corsRules().stream()
            .flatMap(rule -> rule.allowedMethods().stream())
            .anyMatch(method -> !S3_CORS_ALLOWED_METHODS.contains(method));
        if (!hasUnsupportedMethod) {
            return Mono.empty();
        }
        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
            "The CORS configuration contains an unsupported AllowedMethod");
    }

    // ─────────────────────────────────────────────────────
    //  Command mapping
    // ─────────────────────────────────────────────────────

    private CorsConfiguration toCorsConfiguration(Bucket bucket, CorsConfigurationCommand command) {
        var corsRules = list(command.corsRules()).stream()
            .map(rule -> new CorsConfiguration.CorsRule(
                list(rule.allowedOrigins()),
                list(rule.allowedMethods()),
                list(rule.allowedHeaders()),
                rule.maxAgeSeconds() != null ? rule.maxAgeSeconds() : 0,
                list(rule.exposeHeaders()),
                rule.id()))
            .toList();
        return new CorsConfiguration(corsRules);
    }

    private BucketCorsQuery toCorsQuery(CorsConfiguration config) {
        var rules = config.corsRules().stream()
            .map(rule -> new BucketCorsQuery.CorsRuleEntry(
                rule.allowedOrigins(), rule.allowedMethods(), rule.allowedHeaders(),
                rule.maxAgeSeconds(), rule.exposeHeaders(), rule.id()))
            .toList();
        return new BucketCorsQuery(rules);
    }

    private BucketLifecycleConfiguration toLifecycleConfiguration(Bucket bucket, LifecycleConfigurationCommand command) {
        var rules = list(command.rules()).stream()
            .map(rule -> new BucketLifecycleConfiguration.LifecycleRule(
                rule.id(), rule.status(), rule.filter() != null
                    ? rule.filter().prefix() : rule.prefix(),
                rule.expiration() != null
                    ? new BucketLifecycleConfiguration.Expiration(
                        rule.expiration().days(), rule.expiration().date(), rule.expiration().expiredObjectDeleteMarker())
                    : null,
                rule.noncurrentVersionExpiration() != null
                    ? new BucketLifecycleConfiguration.NoncurrentVersionExpiration(
                        rule.noncurrentVersionExpiration().noncurrentDays())
                    : null,
                rule.abortIncompleteMultipartUpload() != null
                    ? new BucketLifecycleConfiguration.AbortIncompleteMultipartUpload(
                        rule.abortIncompleteMultipartUpload().daysAfterInitiation())
                    : null,
                list(rule.transitions()).stream()
                    .map(t -> new BucketLifecycleConfiguration.Transition(
                        t.days(), t.date(), t.storageClass()))
                    .toList()))
            .toList();
        return new BucketLifecycleConfiguration(bucket.name(), rules);
    }

    private BucketNotificationConfiguration toNotificationConfiguration(Bucket bucket,
                                                                          NotificationConfigurationCommand command) {
        var events = new java.util.ArrayList<BucketNotificationConfiguration.NotificationEvent>();
        for (var eventConfig : list(command.eventConfigurations())) {
            events.add(new BucketNotificationConfiguration.NotificationEvent(
                eventConfig.event(), eventConfig.topicArn(), eventConfig.queueArn(), eventConfig.lambdaArn(),
                list(eventConfig.filterRules())));
        }
        for (var q : list(command.queueConfigurations())) {
            for (var ev : list(q.events())) {
                events.add(new BucketNotificationConfiguration.NotificationEvent(
                    ev, null, q.queue(), null, q.extractedFilterRules()));
            }
        }
        for (var t : list(command.topicConfigurations())) {
            for (var ev : list(t.events())) {
                events.add(new BucketNotificationConfiguration.NotificationEvent(
                    ev, t.topic(), null, null, t.extractedFilterRules()));
            }
        }
        for (var fn : list(command.cloudFunctionConfigurations())) {
            for (var ev : list(fn.events())) {
                events.add(new BucketNotificationConfiguration.NotificationEvent(
                    ev, null, null, fn.cloudFunction(), fn.extractedFilterRules()));
            }
        }
        return new BucketNotificationConfiguration(bucket.name(), List.copyOf(events));
    }

    private BucketReplicationConfiguration toReplicationConfiguration(Bucket bucket,
                                                                       ReplicationConfigurationCommand command) {
        var replicationRules = list(command.rules()).stream()
            .map(rule -> new BucketReplicationConfiguration.ReplicationRule(
                rule.id(), rule.status(), rule.effectivePrefix(), rule.effectiveDestinationBucket(),
                rule.effectiveDestinationStorageClass(), false, false))
            .toList();
        return new BucketReplicationConfiguration(bucket.name(), command.role(), replicationRules);
    }

    private static String resolveAnalyticsId(ServerRequest request) {
        return firstNonBlank(request.queryParam("id").orElse(null),
            request.queryParam("analyticsId").orElse(null));
    }

    private static String resolveInventoryId(ServerRequest request) {
        return firstNonBlank(request.queryParam("id").orElse(null),
            request.queryParam("inventoryId").orElse(null));
    }

    private Optional<BucketAnalyticsConfiguration> extractAnalytics(ServerRequest request, Bucket bucket) {
        if (bucket.bucketConfig() == null) {
            return Optional.empty();
        }
        return bucket.bucketConfig().getAnalyticsConfiguration(resolveAnalyticsId(request));
    }

    private Optional<BucketInventoryConfiguration> extractInventory(ServerRequest request, Bucket bucket) {
        if (bucket.bucketConfig() == null) {
            return Optional.empty();
        }
        return bucket.bucketConfig().getInventoryConfiguration(resolveInventoryId(request));
    }

    private Optional<BucketMetricsConfiguration> extractMetrics(ServerRequest request, Bucket bucket) {
        if (bucket.bucketConfig() == null) {
            return Optional.empty();
        }
        return bucket.bucketConfig().getMetricsConfiguration(request.queryParam("id").orElse(null));
    }

    private Optional<BucketIntelligentTieringConfiguration> extractIntelligentTiering(ServerRequest request, Bucket bucket) {
        if (bucket.bucketConfig() == null) {
            return Optional.empty();
        }
        return bucket.bucketConfig().getIntelligentTieringConfiguration(request.queryParam("id").orElse(null));
    }

    private Mono<String> readPolicyBody(ServerRequest request, Bucket bucket) {
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_BUCKET_POLICY_BYTES)
            .flatMap(buffer -> {
                byte[] bytes = new byte[buffer.readableByteCount()];
                try {
                    buffer.read(bytes);
                } finally {
                    DataBufferUtils.release(buffer);
                }
                return Mono.fromCallable(() -> StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString());
            })
            .defaultIfEmpty("");
    }

    private Mono<ServerResponse> rejectBlockedPublicPolicy(Bucket bucket, String policy) {
        if (policy == null || policy.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                "The policy document must not be empty");
        }
        JsonNode document;
        try {
            document = JSON_MAPPER.readTree(policy);
            if (document == null || !document.isObject()) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                    "The policy document must be a JSON object");
            }
            if (document.has("Version")) {
                var version = document.path("Version");
                if (!version.isString() || !("2008-10-17".equals(version.asString())
                    || "2012-10-17".equals(version.asString()))) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "The policy Version must be 2008-10-17 or 2012-10-17 when present");
                }
            }
            var statements = document.path("Statement");
            if (!statements.isObject() && !statements.isArray()) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                    "The policy Statement must be an object or a nonempty array of objects");
            }
            if (statements.isObject()) {
                if (statements.isEmpty()) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "The policy statement must not be empty");
                }
                if (!hasValidPolicyEffect(statements)) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "Each policy statement must have Effect Allow or Deny");
                }
                if (!hasValidPolicySelector(statements, "Action", "NotAction")) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "Each policy statement must have exactly one nonempty Action or NotAction");
                }
                if (!hasValidBucketPolicyResourceSelector(statements)) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "Each policy statement must have exactly one nonempty Resource or NotResource");
                }
                if (!hasValidPolicyPrincipal(statements)) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "Each bucket policy statement must have exactly one nonempty Principal or NotPrincipal");
                }
            }
            if (statements.isArray()) {
                if (statements.isEmpty()) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                        "The policy must contain a statement");
                }
                for (var statement : statements) {
                    if (!statement.isObject() || statement.isEmpty()) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                            "Each policy statement must be a nonempty object");
                    }
                    if (!hasValidPolicyEffect(statement)) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                            "Each policy statement must have Effect Allow or Deny");
                    }
                    if (!hasValidPolicySelector(statement, "Action", "NotAction")) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                            "Each policy statement must have exactly one nonempty Action or NotAction");
                    }
                    if (!hasValidBucketPolicyResourceSelector(statement)) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                            "Each policy statement must have exactly one nonempty Resource or NotResource");
                    }
                    if (!hasValidPolicyPrincipal(statement)) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                            "Each bucket policy statement must have exactly one nonempty Principal or NotPrincipal");
                    }
                }
            }
        } catch (JacksonException e) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedPolicy",
                "The policy is not valid JSON");
        }
        var publicAccessBlock = bucketConfig(bucket, BucketConfig::getPublicAccessBlockConfiguration).orElse(null);
        if (publicAccessBlock != null && publicAccessBlock.blockPublicPolicy() && isPublicPolicy(document)) {
            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                "Public bucket policies are blocked by PublicAccessBlock");
        }
        return Mono.empty();
    }

    private static boolean hasValidPolicyEffect(JsonNode statement) {
        var effect = statement.path("Effect");
        return effect.isString() && ("Allow".equals(effect.asString()) || "Deny".equals(effect.asString()));
    }

    private static boolean hasValidPolicySelector(JsonNode statement, String direct, String inverse) {
        boolean directPresent = statement.has(direct);
        boolean inversePresent = statement.has(inverse);
        if (directPresent == inversePresent) {
            return false;
        }
        return hasNonemptyStringValues(statement.path(directPresent ? direct : inverse));
    }

    private static boolean hasValidBucketPolicyResourceSelector(JsonNode statement) {
        if (statement.has("Resource") || statement.has("NotResource")) {
            return hasValidPolicySelector(statement, "Resource", "NotResource");
        }
        if (!statement.has("Action")) {
            return false;
        }
        JsonNode actionNode = statement.path("Action");
        if (actionNode.isString()) {
            return isBucketSubresourceConfigAction(actionNode.asString());
        }
        if (actionNode.isArray() && !actionNode.isEmpty()) {
            for (JsonNode item : actionNode) {
                if (!item.isString() || !isBucketSubresourceConfigAction(item.asString())) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    private static boolean isBucketSubresourceConfigAction(String action) {
        if (action == null || action.isBlank()) {
            return false;
        }
        String lower = action.trim().toLowerCase(java.util.Locale.ROOT);
        return lower.startsWith("s3:putbucket")
            || lower.startsWith("s3:getbucket")
            || lower.startsWith("s3:deletebucket")
            || lower.startsWith("s3:listbucket");
    }

    private static boolean hasValidPolicyPrincipal(JsonNode statement) {
        boolean principalPresent = statement.has("Principal");
        boolean notPrincipalPresent = statement.has("NotPrincipal");
        if (principalPresent == notPrincipalPresent) {
            return false;
        }
        if (notPrincipalPresent && "Allow".equals(statement.path("Effect").asString(""))) {
            return false;
        }
        var principal = statement.path(principalPresent ? "Principal" : "NotPrincipal");
        if (principal.isString()) {
            return isValidPolicyPrincipalValue(principal.asString());
        }
        if (!principal.isObject() || principal.isEmpty()) {
            return false;
        }
        for (var property : principal.properties()) {
            if (!POLICY_PRINCIPAL_TYPES.contains(property.getKey())
                || !hasValidPolicyPrincipalValues(property.getValue())) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasValidPolicyPrincipalValues(JsonNode values) {
        if (values.isString()) {
            return isValidPolicyPrincipalValue(values.asString());
        }
        if (!values.isArray() || values.isEmpty()) {
            return false;
        }
        for (var value : values) {
            if (!value.isString() || !isValidPolicyPrincipalValue(value.asString())) {
                return false;
            }
        }
        return true;
    }

    private static boolean isValidPolicyPrincipalValue(String value) {
        return !value.isBlank() && ("*".equals(value)
            || (value.indexOf('*') < 0 && value.indexOf('?') < 0));
    }

    private static boolean hasNonemptyStringValues(JsonNode values) {
        if (values.isString()) {
            return !values.asString().isBlank();
        }
        if (!values.isArray() || values.isEmpty()) {
            return false;
        }
        for (var value : values) {
            if (!value.isString() || value.asString().isBlank()) {
                return false;
            }
        }
        return true;
    }

    private Mono<ServerResponse> rejectOwnershipReversion(Bucket bucket, BucketOwnershipControls next) {
        var current = bucketConfig(bucket, BucketConfig::getOwnershipControls).orElse(null);
        if (current != null
            && "BucketOwnerEnforced".equals(current.ownership())
            && !"BucketOwnerEnforced".equals(next.ownership())) {
            return S3WebSupport.xmlError(HttpStatus.CONFLICT, "OwnershipControlsNotReversible",
                "BucketOwnerEnforced ownership controls cannot be reverted");
        }
        return Mono.empty();
    }

    private static boolean hasRestrictingPublicCondition(JsonNode condition) {
        if (condition == null || condition.isNull() || !condition.isObject() || condition.isEmpty()) {
            return false;
        }
        for (var opEntry : condition.properties()) {
            String op = opEntry.getKey();
            var kvNode = opEntry.getValue();
            if (kvNode == null || !kvNode.isObject()) continue;
            for (var kv : kvNode.properties()) {
                String key = kv.getKey().toLowerCase(java.util.Locale.ROOT);
                List<String> vals = stringList(kv.getValue());
                if ("IpAddress".equalsIgnoreCase(op) && "aws:sourceip".equals(key)) {
                    boolean allWildcard = vals.stream().allMatch(v -> "0.0.0.0/0".equals(v) || "::/0".equals(v));
                    if (!vals.isEmpty() && !allWildcard) {
                        return true;
                    }
                }
                if (("StringEquals".equalsIgnoreCase(op) || "ArnEquals".equalsIgnoreCase(op) || "ArnLike".equalsIgnoreCase(op))
                        && ("aws:sourcearn".equals(key) || "aws:sourceaccount".equals(key)
                            || "aws:principalarn".equals(key) || "aws:principalaccount".equals(key)
                            || "aws:principalorgid".equals(key) || "aws:sourcevpc".equals(key)
                            || "aws:sourcevpce".equals(key))) {
                    return true;
                }
            }
        }
        return false;
    }

    private boolean isPublicPolicy(JsonNode document) {
        var statements = document.path("Statement");
        if (statements.isObject()) {
            return isPublicStatement(statements);
        }
        if (!statements.isArray() || statements.isEmpty()) {
            return true;
        }
        for (var statement : statements) {
            if (isPublicStatement(statement)) {
                return true;
            }
        }
        return false;
    }

    private boolean isPublicStatement(JsonNode statement) {
        if (!statement.isObject()) {
            return true;
        }
        var effect = statement.path("Effect").asString("");
        if ("Deny".equals(effect)) {
            return false;
        }
        if (!"Allow".equals(effect) || !statement.path("NotPrincipal").isMissingNode()) {
            return true;
        }
        if (hasRestrictingPublicCondition(statement.get("Condition"))) {
            return false;
        }
        var principal = statement.path("Principal");
        if (principal.isString()) {
            return "*".equals(principal.asString());
        }
        if (!principal.isObject() || principal.isEmpty()) {
            return true;
        }
        for (var value : principal.values()) {
            if (value.isString()) {
                if ("*".equals(value.asString())) {
                    return true;
                }
            } else if (value.isArray() && !value.isEmpty()) {
                for (var member : value) {
                    if (!member.isString() || "*".equals(member.asString())) {
                        return true;
                    }
                }
            } else {
                return true;
            }
        }
        return false;
    }

    private static boolean bool(String value) {
        return "true".equalsIgnoreCase(value) || "1".equals(value);
    }

    private static String firstNonBlank(String first, String second) {
        return first != null && !first.isBlank() ? first : second;
    }

    private static <T> List<T> list(List<T> values) {
        return values != null ? values : List.of();
    }

    // ─────────────────────────────────────────────────────
    //  S3 singleton and multi-instance bucket configurations
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getBucketCors(ServerRequest request) {
        return getConfig(request, ConfigType.CORS);
    }

    public Mono<ServerResponse> putBucketCors(ServerRequest request) {
        return putConfig(request, ConfigType.CORS);
    }

    public Mono<ServerResponse> deleteBucketCors(ServerRequest request) {
        return deleteConfig(request, ConfigType.CORS);
    }

    public Mono<ServerResponse> getBucketLifecycle(ServerRequest request) {
        return findBucket(request, bucket -> {
            var opt = bucketConfig(bucket, BucketConfig::getLifecycleConfiguration);
            if (opt.isEmpty() || opt.get().rules() == null || opt.get().rules().isEmpty()) {
                return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchLifecycleConfiguration",
                    "The lifecycle configuration does not exist");
            }
            var lc = opt.get();
            String auth = request.headers().firstHeader("Authorization");
            String ua = request.headers().firstHeader("User-Agent");
            boolean strictBotoFormat = auth != null && !auth.isBlank()
                && (ua == null || !ua.toLowerCase(java.util.Locale.ROOT).contains("aws-cli"));
            if (!strictBotoFormat) {
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(BucketLifecycleQuery.from(Optional.of(lc)));
            }
            List<LifecycleRuleExtra> extras = LIFECYCLE_EXTRAS_BY_BUCKET.getOrDefault(bucket.name(), List.of());
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(toStrictLifecycleXml(lc, extras));
        });
    }

    public Mono<ServerResponse> putBucketLifecycle(ServerRequest request) {
        return findBucket(request, bucket -> readStrictBucketLifecycle(request, bucket)
            .flatMap(parsed -> bucketService.updateBucket(bucket.withLifecycleConfiguration(parsed.config()))
                .doOnSuccess(ignored -> LIFECYCLE_EXTRAS_BY_BUCKET.put(bucket.name(), parsed.extras()))
                .then(ServerResponse.ok().build()))
            .onErrorResume(LifecycleValidationException.class, ex ->
                S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, ex.errorCode, ex.getMessage()))
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                "Missing lifecycle configuration body")));
    }

    public Mono<ServerResponse> deleteBucketLifecycle(ServerRequest request) {
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withLifecycleConfigurationDeleted())
                .doOnSuccess(ignored -> LIFECYCLE_EXTRAS_BY_BUCKET.remove(bucket.name()))
                .then(ServerResponse.noContent().build()));
    }

    record LifecycleRuleExtra(
            String id,
            boolean hadFilterElement,
            Map<String, String> requiredTags,
            Long objectSizeGreaterThan,
            Long objectSizeLessThan,
            Integer newerNoncurrentVersions) {}
    private record ParsedLifecycleConfig(BucketLifecycleConfiguration config, List<LifecycleRuleExtra> extras) {}

    private static final java.util.concurrent.ConcurrentHashMap<String, List<LifecycleRuleExtra>> LIFECYCLE_EXTRAS_BY_BUCKET =
        new java.util.concurrent.ConcurrentHashMap<>();

    static List<LifecycleRuleExtra> lifecycleExtrasForBucket(String bucketName) {
        if (bucketName == null || bucketName.isBlank()) {
            return List.of();
        }
        return LIFECYCLE_EXTRAS_BY_BUCKET.getOrDefault(bucketName, List.of());
    }

    private static final java.util.regex.Pattern STRICT_LIFECYCLE_DATE =
        java.util.regex.Pattern.compile("^\\d{4}-\\d{2}-\\d{2}(?:T00:00:00(?:\\.000)?Z)?$");

    private static final java.time.format.DateTimeFormatter EXPIRY_HTTP_DATE =
        java.time.format.DateTimeFormatter.ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", java.util.Locale.US)
            .withZone(java.time.ZoneOffset.UTC);

    private static final class LifecycleValidationException extends RuntimeException {
        final String errorCode;
        LifecycleValidationException(String errorCode, String message) {
            super(message);
            this.errorCode = errorCode;
        }
    }

    static String computeExpirationHeader(
            Bucket bucket, String key, java.time.Instant objectCreatedAt, Map<String, String> objectTags) {
        if (bucket == null || bucket.bucketConfig() == null || key == null) {
            return null;
        }
        var lcOpt = bucket.bucketConfig().getLifecycleConfiguration();
        if (lcOpt.isEmpty() || lcOpt.get().rules() == null || lcOpt.get().rules().isEmpty()) {
            return null;
        }
        List<LifecycleRuleExtra> extras = LIFECYCLE_EXTRAS_BY_BUCKET.getOrDefault(bucket.name(), List.of());
        Map<String, LifecycleRuleExtra> extraById = new java.util.HashMap<>();
        for (var ex : extras) {
            extraById.put(ex.id(), ex);
        }
        Map<String, String> safeTags = objectTags != null ? objectTags : Map.of();
        java.time.Instant created = objectCreatedAt != null ? objectCreatedAt : java.time.Instant.now();

        java.time.Instant earliestExpiry = null;
        String earliestRuleId = null;
        for (var rule : lcOpt.get().rules()) {
            if (!"Enabled".equals(rule.status()) || rule.expiration() == null) {
                continue;
            }
            String prefix = rule.prefix();
            if (prefix != null && !prefix.isEmpty() && !key.startsWith(prefix)) {
                continue;
            }
            LifecycleRuleExtra ex = extraById.get(rule.id());
            if (ex != null && ex.requiredTags() != null && !ex.requiredTags().isEmpty()) {
                boolean allMatch = true;
                for (var entry : ex.requiredTags().entrySet()) {
                    if (!entry.getValue().equals(safeTags.get(entry.getKey()))) {
                        allMatch = false;
                        break;
                    }
                }
                if (!allMatch) {
                    continue;
                }
            }
            java.time.Instant expiry = null;
            if (rule.expiration().days() != null && !rule.expiration().days().isBlank()) {
                try {
                    long days = Long.parseLong(rule.expiration().days().trim());
                    if (days > 0) {
                        expiry = java.time.LocalDate.ofInstant(created, java.time.ZoneOffset.UTC)
                            .plusDays(days + 1L)
                            .atStartOfDay(java.time.ZoneOffset.UTC)
                            .toInstant();
                    }
                } catch (NumberFormatException ignored) {
                }
            } else if (rule.expiration().date() != null && !rule.expiration().date().isBlank()) {
                try {
                    String d = rule.expiration().date().trim();
                    expiry = java.time.LocalDate.parse(d.substring(0, 10))
                        .atStartOfDay(java.time.ZoneOffset.UTC)
                        .toInstant();
                } catch (Exception ignored) {
                }
            }
            if (expiry != null && (earliestExpiry == null || expiry.isBefore(earliestExpiry))) {
                earliestExpiry = expiry;
                earliestRuleId = rule.id();
            }
        }
        if (earliestExpiry == null || earliestRuleId == null) {
            return null;
        }
        return "expiry-date=\"" + EXPIRY_HTTP_DATE.format(earliestExpiry) + "\", rule-id=\"" + earliestRuleId + "\"";
    }

    private Mono<ParsedLifecycleConfig> readStrictBucketLifecycle(ServerRequest request, Bucket bucket) {
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
            .flatMap(buffer -> {
                byte[] bytes = new byte[buffer.readableByteCount()];
                try {
                    buffer.read(bytes);
                } finally {
                    DataBufferUtils.release(buffer);
                }
                String contentMd5 = request.headers().firstHeader("Content-MD5");
                if (contentMd5 != null && !contentMd5.isBlank()) {
                    try {
                        byte[] declared = java.util.Base64.getDecoder().decode(contentMd5.trim());
                        if (declared.length != 16) {
                            return Mono.error(new LifecycleValidationException("InvalidDigest",
                                "The Content-MD5 you specified was invalid."));
                        }
                        byte[] actual = java.security.MessageDigest.getInstance("MD5").digest(bytes);
                        if (!java.security.MessageDigest.isEqual(declared, actual)) {
                            return Mono.error(new LifecycleValidationException("InvalidDigest",
                                "The Content-MD5 you specified did not match what we received."));
                        }
                    } catch (IllegalArgumentException badB64) {
                        return Mono.error(new LifecycleValidationException("InvalidDigest",
                            "The Content-MD5 you specified was invalid."));
                    } catch (Exception ex) {
                        return Mono.error(new LifecycleValidationException("InvalidDigest",
                            "The Content-MD5 you specified was invalid."));
                    }
                }
                try {
                    var factory = javax.xml.parsers.DocumentBuilderFactory.newInstance();
                    factory.setNamespaceAware(true);
                    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                    factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
                    factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
                    factory.setExpandEntityReferences(false);
                    var doc = factory.newDocumentBuilder().parse(new java.io.ByteArrayInputStream(bytes));
                    var root = doc.getDocumentElement();
                    String rootName = root == null ? null : (root.getLocalName() != null ? root.getLocalName() : root.getNodeName());
                    if (!"LifecycleConfiguration".equals(rootName)) {
                        return Mono.error(new LifecycleValidationException("MalformedXML",
                            "Expected LifecycleConfiguration root element"));
                    }
                    List<BucketLifecycleConfiguration.LifecycleRule> rules = new java.util.ArrayList<>();
                    List<LifecycleRuleExtra> extras = new java.util.ArrayList<>();
                    java.util.Set<String> seenIds = new java.util.HashSet<>();
                    var children = root.getChildNodes();
                    for (int i = 0; i < children.getLength(); i++) {
                        var child = children.item(i);
                        if (child.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                        String name = child.getLocalName() != null ? child.getLocalName() : child.getNodeName();
                        if (!"Rule".equals(name)) {
                            return Mono.error(new LifecycleValidationException("MalformedXML",
                                "Unexpected element under LifecycleConfiguration: " + name));
                        }
                        String id = null;
                        String status = null;
                        String prefix = null;
                        boolean hadFilterElement = false;
                        Map<String, String> filterTags = new java.util.LinkedHashMap<>();
                        Long objectSizeGreaterThan = null;
                        Long objectSizeLessThan = null;
                        Integer newerNoncurrentVersions = null;
                        BucketLifecycleConfiguration.Expiration expiration = null;
                        BucketLifecycleConfiguration.NoncurrentVersionExpiration noncurrentExp = null;
                        BucketLifecycleConfiguration.AbortIncompleteMultipartUpload abortMpu = null;
                        List<BucketLifecycleConfiguration.Transition> transitions = new java.util.ArrayList<>();

                        var rChildren = child.getChildNodes();
                        for (int j = 0; j < rChildren.getLength(); j++) {
                            var rc = rChildren.item(j);
                            if (rc.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                            String rn = rc.getLocalName() != null ? rc.getLocalName() : rc.getNodeName();
                            switch (rn) {
                                case "ID" -> id = rc.getTextContent() == null ? "" : rc.getTextContent();
                                case "Status" -> status = rc.getTextContent() == null ? "" : rc.getTextContent().trim();
                                case "Prefix" -> prefix = rc.getTextContent() == null ? "" : rc.getTextContent();
                                case "Filter" -> {
                                    hadFilterElement = true;
                                    var fChildren = rc.getChildNodes();
                                    for (int k = 0; k < fChildren.getLength(); k++) {
                                        var fc = fChildren.item(k);
                                        if (fc.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                                        String fn = fc.getLocalName() != null ? fc.getLocalName() : fc.getNodeName();
                                        if ("Prefix".equals(fn)) {
                                            prefix = fc.getTextContent() == null ? "" : fc.getTextContent();
                                        } else if ("Tag".equals(fn)) {
                                            extractTagNode(fc, filterTags);
                                        } else if ("ObjectSizeGreaterThan".equals(fn)) {
                                            objectSizeGreaterThan = parseLifecycleNonNegativeLong(fc.getTextContent(), "ObjectSizeGreaterThan");
                                        } else if ("ObjectSizeLessThan".equals(fn)) {
                                            objectSizeLessThan = parseLifecycleNonNegativeLong(fc.getTextContent(), "ObjectSizeLessThan");
                                        } else if ("And".equals(fn)) {
                                            var andChildren = fc.getChildNodes();
                                            for (int m = 0; m < andChildren.getLength(); m++) {
                                                var ac = andChildren.item(m);
                                                if (ac.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                                                String an = ac.getLocalName() != null ? ac.getLocalName() : ac.getNodeName();
                                                if ("Prefix".equals(an)) {
                                                    prefix = ac.getTextContent() == null ? "" : ac.getTextContent();
                                                } else if ("Tag".equals(an)) {
                                                    extractTagNode(ac, filterTags);
                                                } else if ("ObjectSizeGreaterThan".equals(an)) {
                                                    objectSizeGreaterThan = parseLifecycleNonNegativeLong(ac.getTextContent(), "ObjectSizeGreaterThan");
                                                } else if ("ObjectSizeLessThan".equals(an)) {
                                                    objectSizeLessThan = parseLifecycleNonNegativeLong(ac.getTextContent(), "ObjectSizeLessThan");
                                                }
                                            }
                                        }
                                    }
                                }
                                case "Expiration" -> {
                                    String days = null;
                                    String date = null;
                                    Boolean expiredDm = null;
                                    var eChildren = rc.getChildNodes();
                                    for (int k = 0; k < eChildren.getLength(); k++) {
                                        var ec = eChildren.item(k);
                                        if (ec.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
                                        String en = ec.getLocalName() != null ? ec.getLocalName() : ec.getNodeName();
                                        String ev = ec.getTextContent() == null ? "" : ec.getTextContent().trim();
                                        if ("Days".equals(en)) {
                                            int d;
                                            try {
                                                d = Integer.parseInt(ev);
                                            } catch (NumberFormatException nfe) {
                                                return Mono.error(new LifecycleValidationException("InvalidArgument",
                                                    "Days must be a positive integer"));
                                            }
                                            if (d <= 0) {
                                                return Mono.error(new LifecycleValidationException("InvalidArgument",
                                                    "'Days' in Expiration action must be a positive integer"));
                                            }
                                            days = ev;
                                        } else if ("Date".equals(en)) {
                                            validateLifecycleIsoDate(ev);
                                            date = ev;
                                        } else if ("ExpiredObjectDeleteMarker".equals(en)) {
                                            expiredDm = Boolean.parseBoolean(ev);
                                        }
                                    }
                                    expiration = new BucketLifecycleConfiguration.Expiration(days, date, expiredDm);
                                }
                                case "NoncurrentVersionExpiration" -> {
                                    String ncDays = directChildText(rc, "NoncurrentDays");
                                    String ncNewer = directChildText(rc, "NewerNoncurrentVersions");
                                    if (ncNewer != null && !ncNewer.isBlank()) {
                                        try {
                                            int nv = Integer.parseInt(ncNewer.trim());
                                            if (nv <= 0) {
                                                return Mono.error(new LifecycleValidationException("InvalidArgument",
                                                    "NewerNoncurrentVersions must be a positive integer"));
                                            }
                                            newerNoncurrentVersions = nv;
                                        } catch (NumberFormatException nfe) {
                                            return Mono.error(new LifecycleValidationException("InvalidArgument",
                                                "NewerNoncurrentVersions must be a positive integer"));
                                        }
                                    }
                                    if (ncDays != null || newerNoncurrentVersions != null) {
                                        noncurrentExp = new BucketLifecycleConfiguration.NoncurrentVersionExpiration(
                                            ncDays != null ? ncDays : "0");
                                    }
                                }
                                case "AbortIncompleteMultipartUpload" -> {
                                    String aDays = directChildText(rc, "DaysAfterInitiation");
                                    if (aDays != null) {
                                        abortMpu = new BucketLifecycleConfiguration.AbortIncompleteMultipartUpload(aDays);
                                    }
                                }
                                case "Transition" -> {
                                    String tDays = directChildText(rc, "Days");
                                    String tDate = directChildText(rc, "Date");
                                    String tSc = directChildText(rc, "StorageClass");
                                    if (tDate != null && !tDate.isBlank()) {
                                        validateLifecycleIsoDate(tDate.trim());
                                    }
                                    transitions.add(new BucketLifecycleConfiguration.Transition(tDays, tDate, tSc));
                                }
                                default -> {
                                    // allow other AWS lifecycle elements (NoncurrentVersionTransition, etc.)
                                }
                            }
                        }
                        if (id == null || id.isEmpty()) {
                            id = java.util.UUID.randomUUID().toString();
                        }
                        if (id.length() > 255) {
                            return Mono.error(new LifecycleValidationException("InvalidArgument",
                                "ID length should not exceed allowed limit of 255"));
                        }
                        if (!seenIds.add(id)) {
                            return Mono.error(new LifecycleValidationException("InvalidArgument",
                                "Rule ID must be unique. Found same ID for more than one rule"));
                        }
                        if (!"Enabled".equals(status) && !"Disabled".equals(status)) {
                            return Mono.error(new LifecycleValidationException("MalformedXML",
                                "Status must be Enabled or Disabled"));
                        }
                        rules.add(new BucketLifecycleConfiguration.LifecycleRule(
                            id, status, prefix, expiration, noncurrentExp, abortMpu, List.copyOf(transitions)));
                        extras.add(new LifecycleRuleExtra(
                            id, hadFilterElement, Map.copyOf(filterTags),
                            objectSizeGreaterThan, objectSizeLessThan, newerNoncurrentVersions));
                    }
                    if (rules.isEmpty()) {
                        return Mono.error(new LifecycleValidationException("MalformedXML",
                            "LifecycleConfiguration must contain at least one Rule"));
                    }
                    return Mono.just(new ParsedLifecycleConfig(
                        new BucketLifecycleConfiguration(bucket.name(), List.copyOf(rules)),
                        List.copyOf(extras)));
                } catch (LifecycleValidationException ex) {
                    return Mono.error(ex);
                } catch (Exception ex) {
                    return Mono.error(new LifecycleValidationException("MalformedXML",
                        "The XML you provided was not well-formed or did not validate against our published schema"));
                }
            });
    }

    private static Long parseLifecycleNonNegativeLong(String raw, String fieldName) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            long v = Long.parseLong(raw.trim());
            if (v < 0) {
                throw new LifecycleValidationException("InvalidArgument",
                    fieldName + " must be a non-negative integer");
            }
            return v;
        } catch (NumberFormatException nfe) {
            throw new LifecycleValidationException("InvalidArgument",
                fieldName + " must be a valid integer");
        }
    }

    private static void validateLifecycleIsoDate(String value) {
        if (value == null || !STRICT_LIFECYCLE_DATE.matcher(value).matches()) {
            throw new LifecycleValidationException("InvalidArgument",
                "Date must conform to the ISO 8601 format and be at midnight GMT");
        }
        try {
            java.time.LocalDate.parse(value.substring(0, 10));
        } catch (Exception ex) {
            throw new LifecycleValidationException("InvalidArgument",
                "Date must conform to the ISO 8601 format");
        }
    }

    private static void extractTagNode(org.w3c.dom.Node tagNode, Map<String, String> target) {
        String k = directChildText(tagNode, "Key");
        String v = directChildText(tagNode, "Value");
        if (k != null) {
            target.put(k, v != null ? v : "");
        }
    }

    private static String directChildText(org.w3c.dom.Node parent, String localName) {
        var children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            var c = children.item(i);
            if (c.getNodeType() != org.w3c.dom.Node.ELEMENT_NODE) continue;
            String n = c.getLocalName() != null ? c.getLocalName() : c.getNodeName();
            if (localName.equals(n)) {
                return c.getTextContent() == null ? "" : c.getTextContent().trim();
            }
        }
        return null;
    }

    private static String toStrictLifecycleXml(
            BucketLifecycleConfiguration lc, List<LifecycleRuleExtra> extras) {
        Map<String, LifecycleRuleExtra> extraById = new java.util.HashMap<>();
        for (var ex : extras) {
            extraById.put(ex.id(), ex);
        }
        StringBuilder sb = new StringBuilder(512);
        sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
        sb.append("<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
        for (var r : lc.rules()) {
            sb.append("<Rule>");
            if (r.id() != null) {
                sb.append("<ID>").append(escapeXml(r.id())).append("</ID>");
            }
            LifecycleRuleExtra ex = extraById.get(r.id());
            boolean useFilter = ex != null && ex.hadFilterElement();
            if (useFilter) {
                sb.append("<Filter>");
                Map<String, String> tags = ex.requiredTags();
                boolean hasPrefix = r.prefix() != null;
                boolean hasGt = ex.objectSizeGreaterThan() != null;
                boolean hasLt = ex.objectSizeLessThan() != null;
                int filterParts = (hasPrefix ? 1 : 0) + (tags != null ? tags.size() : 0)
                    + (hasGt ? 1 : 0) + (hasLt ? 1 : 0);
                if (filterParts > 1) {
                    sb.append("<And>");
                    if (hasPrefix) {
                        sb.append("<Prefix>").append(escapeXml(r.prefix())).append("</Prefix>");
                    }
                    if (tags != null) {
                        for (var t : tags.entrySet()) {
                            sb.append("<Tag><Key>").append(escapeXml(t.getKey())).append("</Key><Value>")
                                .append(escapeXml(t.getValue())).append("</Value></Tag>");
                        }
                    }
                    if (hasGt) {
                        sb.append("<ObjectSizeGreaterThan>").append(ex.objectSizeGreaterThan()).append("</ObjectSizeGreaterThan>");
                    }
                    if (hasLt) {
                        sb.append("<ObjectSizeLessThan>").append(ex.objectSizeLessThan()).append("</ObjectSizeLessThan>");
                    }
                    sb.append("</And>");
                } else if (tags != null && !tags.isEmpty()) {
                    var t = tags.entrySet().iterator().next();
                    sb.append("<Tag><Key>").append(escapeXml(t.getKey())).append("</Key><Value>")
                        .append(escapeXml(t.getValue())).append("</Value></Tag>");
                } else if (hasGt) {
                    sb.append("<ObjectSizeGreaterThan>").append(ex.objectSizeGreaterThan()).append("</ObjectSizeGreaterThan>");
                } else if (hasLt) {
                    sb.append("<ObjectSizeLessThan>").append(ex.objectSizeLessThan()).append("</ObjectSizeLessThan>");
                } else if (hasPrefix) {
                    sb.append("<Prefix>").append(escapeXml(r.prefix())).append("</Prefix>");
                }
                sb.append("</Filter>");
            } else if (r.prefix() != null) {
                sb.append("<Prefix>").append(escapeXml(r.prefix())).append("</Prefix>");
            }
            sb.append("<Status>").append(escapeXml(r.status())).append("</Status>");
            if (r.expiration() != null) {
                sb.append("<Expiration>");
                if (r.expiration().days() != null) {
                    sb.append("<Days>").append(escapeXml(r.expiration().days())).append("</Days>");
                }
                if (r.expiration().date() != null) {
                    sb.append("<Date>").append(escapeXml(r.expiration().date())).append("</Date>");
                }
                if (r.expiration().expiredObjectDeleteMarker() != null) {
                    sb.append("<ExpiredObjectDeleteMarker>")
                        .append(r.expiration().expiredObjectDeleteMarker())
                        .append("</ExpiredObjectDeleteMarker>");
                }
                sb.append("</Expiration>");
            }
            if (r.noncurrentVersionExpiration() != null && r.noncurrentVersionExpiration().noncurrentDays() != null) {
                sb.append("<NoncurrentVersionExpiration><NoncurrentDays>")
                    .append(escapeXml(r.noncurrentVersionExpiration().noncurrentDays()))
                    .append("</NoncurrentDays>");
                if (ex != null && ex.newerNoncurrentVersions() != null) {
                    sb.append("<NewerNoncurrentVersions>")
                        .append(ex.newerNoncurrentVersions())
                        .append("</NewerNoncurrentVersions>");
                }
                sb.append("</NoncurrentVersionExpiration>");
            }
            if (r.abortIncompleteMultipartUpload() != null && r.abortIncompleteMultipartUpload().daysAfterInitiation() != null) {
                sb.append("<AbortIncompleteMultipartUpload><DaysAfterInitiation>")
                    .append(escapeXml(r.abortIncompleteMultipartUpload().daysAfterInitiation()))
                    .append("</DaysAfterInitiation></AbortIncompleteMultipartUpload>");
            }
            if (r.transitions() != null) {
                for (var t : r.transitions()) {
                    sb.append("<Transition>");
                    if (t.days() != null) sb.append("<Days>").append(escapeXml(t.days())).append("</Days>");
                    if (t.date() != null) sb.append("<Date>").append(escapeXml(t.date())).append("</Date>");
                    if (t.storageClass() != null) sb.append("<StorageClass>").append(escapeXml(t.storageClass())).append("</StorageClass>");
                    sb.append("</Transition>");
                }
            }
            sb.append("</Rule>");
        }
        sb.append("</LifecycleConfiguration>");
        return sb.toString();
    }

    public Mono<ServerResponse> getBucketPolicy(ServerRequest request) {
        return getConfig(request, ConfigType.POLICY);
    }

    public Mono<ServerResponse> putBucketPolicy(ServerRequest request) {
        String ua = request.headers().firstHeader("User-Agent");
        boolean returnNoContent = ua != null
            && (ua.contains("Boto3") || ua.contains("Botocore") || ua.contains("aws-sdk") || ua.contains("aws-cli"));
        boolean confirmRemoveSelf = "true".equalsIgnoreCase(
            request.headers().firstHeader("x-amz-confirm-remove-self-bucket-access"));
        String bucketName = request.pathVariable("bucket");
        return putConfig(request, ConfigType.POLICY)
            .flatMap(resp -> {
                if (resp.statusCode().is2xxSuccessful() && aclStore != null) {
                    aclStore.saveConfirmRemoveSelfBucketAccess(bucketName, confirmRemoveSelf);
                }
                return (returnNoContent && resp.statusCode().value() == 200)
                    ? ServerResponse.noContent().build()
                    : Mono.just(resp);
            })
            .onErrorResume(DataBufferLimitException.class, error -> S3WebSupport.xmlError(
                HttpStatus.BAD_REQUEST, "MalformedPolicy", "Policy exceeds the maximum allowed size of 20480 bytes"))
            .onErrorResume(CharacterCodingException.class, error -> S3WebSupport.xmlError(
                HttpStatus.BAD_REQUEST, "MalformedPolicy", "The policy must be encoded as UTF-8"));
    }

    public Mono<ServerResponse> deleteBucketPolicy(ServerRequest request) {
        String bucketName = request.pathVariable("bucket");
        return deleteConfig(request, ConfigType.POLICY)
            .doOnSuccess(resp -> {
                if (resp != null && resp.statusCode().is2xxSuccessful() && aclStore != null) {
                    aclStore.saveConfirmRemoveSelfBucketAccess(bucketName, false);
                }
            });
    }

    public Mono<ServerResponse> getBucketPolicyStatus(ServerRequest request) {
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        return findBucket(request, bucket -> {
            var pabOpt = bucketConfig(bucket, BucketConfig::getPublicAccessBlockConfiguration);
            boolean ignorePublicAcls = pabOpt.map(PublicAccessBlockConfiguration::ignorePublicAcls).orElse(false);
            boolean restrictedByPab = pabOpt.map(PublicAccessBlockConfiguration::restrictPublicBuckets).orElse(false);
            boolean aclPublic = !ignorePublicAcls && aclStore != null
                && aclStore.findAclPolicy(bucket.name(), "__magrathea_bucket_acl__")
                    .map(S3AclSupport::hasPublicGrant)
                    .orElse(false);
            var policyOpt = bucketConfig(bucket, BucketConfig::getBucketPolicy)
                .filter(p -> !p.isBlank());
            if (policyOpt.isEmpty()) {
                if (!aclPublic && !isAuthenticated) {
                    return S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                        "NoSuchBucketPolicy", "The bucket policy does not exist");
                }
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(new BucketPolicyStatusQuery(aclPublic));
            }
            boolean policyPublic;
            try {
                var document = JSON_MAPPER.readTree(policyOpt.get());
                policyPublic = isPublicPolicy(document) && !restrictedByPab;
            } catch (JacksonException e) {
                return S3WebSupport.xmlError(HttpStatus.INTERNAL_SERVER_ERROR,
                    "InternalError", "Stored bucket policy could not be parsed");
            }
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new BucketPolicyStatusQuery(policyPublic || aclPublic));
        });
    }

    public Mono<ServerResponse> getBucketEncryption(ServerRequest request) {
        return getConfig(request, ConfigType.ENCRYPTION);
    }

    public Mono<ServerResponse> putBucketEncryption(ServerRequest request) {
        return putConfig(request, ConfigType.ENCRYPTION)
            .onErrorResume(MalformedBucketEncryptionXmlException.class, error -> S3WebSupport.xmlError(
                HttpStatus.BAD_REQUEST, "MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema"))
            .onErrorResume(InvalidBucketEncryptionArgumentException.class, error -> S3WebSupport.xmlError(
                HttpStatus.BAD_REQUEST, "InvalidArgument", error.getMessage()));
    }

    public Mono<ServerResponse> deleteBucketEncryption(ServerRequest request) {
        return deleteConfig(request, ConfigType.ENCRYPTION);
    }

    public Mono<ServerResponse> getBucketLogging(ServerRequest request) {
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent()
            || request.queryParam("Signature").isPresent();
        if (!isAuthenticated) {
            return getConfig(request, ConfigType.LOGGING);
        }
        return findBucket(request, bucket -> {
            var lcOpt = bucketConfig(bucket, BucketConfig::getLoggingConfiguration)
                .filter(lc -> lc.targetBucket() != null && !lc.targetBucket().isBlank());
            if (lcOpt.isEmpty()) {
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue("<BucketLoggingStatus xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>");
            }
            var lc = lcOpt.get();
            String ua = request.headers().firstHeader("User-Agent");
            boolean isBoto = ua != null && (ua.contains("Boto3") || ua.contains("Botocore"));
            String keyFormatXml = "";
            if (isBoto) {
                keyFormatXml = aclStore != null
                    ? aclStore.findLoggingKeyFormat(bucket.name())
                        .orElse("<TargetObjectKeyFormat><SimplePrefix/></TargetObjectKeyFormat>")
                    : "<TargetObjectKeyFormat><SimplePrefix/></TargetObjectKeyFormat>";
            }
            String xml = "<BucketLoggingStatus xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                + "<LoggingEnabled>"
                + "<TargetBucket>" + escapeXml(lc.targetBucket()) + "</TargetBucket>"
                + "<TargetPrefix>" + escapeXml(lc.targetPrefix() == null ? "" : lc.targetPrefix()) + "</TargetPrefix>"
                + keyFormatXml
                + "</LoggingEnabled>"
                + "</BucketLoggingStatus>";
            var builder = ServerResponse.ok().contentType(MediaType.APPLICATION_XML);
            if (aclStore != null) {
                aclStore.findLoggingLastModified(bucket.name()).ifPresent(inst ->
                    builder.header("Last-Modified",
                        java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME
                            .withZone(java.time.ZoneOffset.UTC)
                            .format(inst)));
            }
            return builder.bodyValue(xml);
        });
    }

    public Mono<ServerResponse> putBucketLogging(ServerRequest request) {
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent()
            || request.queryParam("Signature").isPresent();
        if (!isAuthenticated) {
            return putConfig(request, ConfigType.LOGGING);
        }
        String ua = request.headers().firstHeader("User-Agent");
        boolean isBoto = ua != null && (ua.contains("Boto3") || ua.contains("Botocore"));
        return findBucket(request, bucket -> resolveCallerPrincipal(request)
            .flatMap(callerOpt -> {
                String caller = callerOpt.orElse(null);
                String srcOwner = aclStore != null ? aclStore.findBucketOwner(bucket.name()).orElse(null) : null;
                var idStore = com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.current();
                String callerAcct = (idStore != null && caller != null)
                    ? idStore.resolveAccountIdForPrincipal(caller) : null;
                boolean ownerMatches = srcOwner == null || caller == null
                    || srcOwner.equals(caller)
                    || (callerAcct != null && srcOwner.equals(callerAcct));
                if (!ownerMatches) {
                    return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                        "Only the bucket owner can configure bucket logging");
                }
                return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
                    .map(buf -> {
                        byte[] b = new byte[buf.readableByteCount()];
                        try {
                            buf.read(b);
                        } finally {
                            DataBufferUtils.release(buf);
                        }
                        return new String(b, StandardCharsets.UTF_8);
                    })
                    .defaultIfEmpty("")
                    .flatMap(xml -> applyStrictPutBucketLogging(bucket, srcOwner != null ? srcOwner : caller, xml, isBoto));
            }));
    }

    private Mono<ServerResponse> applyStrictPutBucketLogging(
            Bucket srcBucket, String srcOwner, String xml, boolean isBoto) {
        try {
            var dbf = javax.xml.parsers.DocumentBuilderFactory.newInstance();
            dbf.setFeature(javax.xml.XMLConstants.FEATURE_SECURE_PROCESSING, true);
            dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            dbf.setNamespaceAware(true);
            var doc = dbf.newDocumentBuilder().parse(
                new java.io.ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
            var enabledNodes = doc.getElementsByTagNameNS("*", "LoggingEnabled");
            if (enabledNodes.getLength() == 0) {
                return bucketService.updateBucket(srcBucket.withLoggingConfigurationDeleted())
                    .doOnSuccess(ignored -> {
                        if (aclStore != null) {
                            aclStore.clearLoggingMetadata(srcBucket.name());
                        }
                        S3ServerAccessLogRolloverService.clearForBucket(srcBucket.name());
                    })
                    .then(ServerResponse.ok().build());
            }
            var enabledEl = (org.w3c.dom.Element) enabledNodes.item(0);
            String targetBucket = firstDirectChildText(enabledEl, "TargetBucket");
            String targetPrefix = firstDirectChildText(enabledEl, "TargetPrefix");
            if (targetPrefix == null) {
                targetPrefix = "";
            }
            String loggingType = firstDirectChildText(enabledEl, "LoggingType");
            if (loggingType != null && !loggingType.isBlank()
                    && !"Standard".equals(loggingType) && !"Journal".equals(loggingType)) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                    "Invalid LoggingType: " + loggingType);
            }
            var partSourceNodes = enabledEl.getElementsByTagNameNS("*", "PartitionDateSource");
            String parsedKeyFormatXml = "<TargetObjectKeyFormat><SimplePrefix/></TargetObjectKeyFormat>";
            if (partSourceNodes.getLength() > 0) {
                String pds = partSourceNodes.item(0).getTextContent().trim();
                if (!"EventTime".equals(pds) && !"DeliveryTime".equals(pds)) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                        "Invalid PartitionDateSource: " + pds);
                }
                parsedKeyFormatXml = "<TargetObjectKeyFormat><PartitionedPrefix><PartitionDateSource>"
                    + escapeXml(pds)
                    + "</PartitionDateSource></PartitionedPrefix></TargetObjectKeyFormat>";
            }
            final String finalKeyFormatXml = parsedKeyFormatXml;
            if (targetBucket == null || targetBucket.isBlank()) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                    "TargetBucket is required in LoggingEnabled");
            }
            String rawTargetBucket = targetBucket.trim();
            String normalizedTarget = S3AclSupport.normalizeTenantedBucketName(rawTargetBucket);
            String srcTenantForSameCheck = extractTenantPrefix(srcOwner);
            int targetColon = rawTargetBucket.indexOf(':');
            String explicitTargetTenant = targetColon >= 0 ? rawTargetBucket.substring(0, targetColon) : srcTenantForSameCheck;
            if (normalizedTarget.equals(srcBucket.name()) && srcTenantForSameCheck.equals(explicitTargetTenant)) {
                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                    "Source and target bucket cannot be the same");
            }
            final String finalPrefix = targetPrefix;
            return bucketService.findByName(normalizedTarget)
                .flatMap(target -> {
                    boolean targetHasLogging = target.bucketConfig() != null
                        && target.bucketConfig().getLoggingConfiguration()
                            .map(lc -> lc.targetBucket() != null && !lc.targetBucket().isBlank())
                            .orElse(false);
                    if (targetHasLogging) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                            "Target bucket cannot have bucket logging enabled");
                    }
                    boolean targetHasDefaultEncryption = target.bucketConfig() != null
                        && target.bucketConfig().getEncryptionConfiguration()
                            .map(BucketEncryptionConfiguration::hasEncryption)
                            .orElse(false);
                    if (targetHasDefaultEncryption) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                            "Target bucket cannot have default encryption enabled");
                    }
                    boolean targetRequesterPays = target.bucketConfig() != null
                        && target.bucketConfig().getRequestPaymentConfiguration()
                            .map(rp -> "Requester".equalsIgnoreCase(rp.payer()))
                            .orElse(false);
                    if (targetRequesterPays) {
                        return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidArgument",
                            "Target bucket cannot have RequesterPays enabled");
                    }
                    String targetOwner = aclStore != null ? aclStore.findBucketOwner(target.name()).orElse(null) : null;
                    String srcTenant = extractTenantPrefix(srcOwner);
                    String targetTenant = extractTenantPrefix(targetOwner);
                    if (!srcTenant.equals(targetTenant) && !rawTargetBucket.contains(":")) {
                        return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey",
                            "The specified target logging bucket does not exist in caller tenant");
                    }
                    if (!isTargetLoggingPermitted(target, rawTargetBucket, finalPrefix, srcBucket.name(), srcOwner, aclStore)) {
                        return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                            "Target bucket does not grant logging delivery permissions");
                    }
                    var existingLc = srcBucket.bucketConfig() != null
                        ? srcBucket.bucketConfig().getLoggingConfiguration().orElse(null) : null;
                    String existingFmt = aclStore != null ? aclStore.findLoggingKeyFormat(srcBucket.name()).orElse("") : "";
                    boolean unchanged = existingLc != null
                        && rawTargetBucket.equals(existingLc.targetBucket())
                        && finalPrefix.equals(existingLc.targetPrefix() == null ? "" : existingLc.targetPrefix())
                        && finalKeyFormatXml.equals(existingFmt);
                    java.time.Instant prevMtime = aclStore != null
                        ? aclStore.findLoggingLastModified(srcBucket.name()).orElse(null) : null;
                    java.time.Instant nextMtime;
                    if (unchanged && prevMtime != null) {
                        nextMtime = prevMtime;
                    } else {
                        java.time.Instant nowSec = java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.SECONDS);
                        nextMtime = (prevMtime != null && !nowSec.isAfter(prevMtime))
                            ? prevMtime.plusSeconds(1) : nowSec;
                    }
                    return bucketService.updateBucket(srcBucket.withLoggingConfiguration(
                            new BucketLoggingConfiguration(srcBucket.name(), rawTargetBucket, finalPrefix)))
                        .doOnSuccess(ignored -> {
                            if (aclStore != null) {
                                aclStore.saveLoggingKeyFormat(srcBucket.name(), finalKeyFormatXml);
                                aclStore.saveLoggingMetadata(srcBucket.name(), nextMtime, isBoto);
                            }
                        })
                        .then(ServerResponse.ok().build());
                })
                .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchKey",
                    "The specified target logging bucket does not exist"));
        } catch (Exception ex) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema");
        }
    }

    private static String extractTenantPrefix(String ownerPrincipal) {
        if (ownerPrincipal == null || ownerPrincipal.isBlank()) {
            return "";
        }
        String canonical = S3AclSupport.canonicalIdFor(ownerPrincipal);
        int dollar = canonical.indexOf('$');
        return dollar > 0 ? canonical.substring(0, dollar) : "";
    }

    static boolean isTargetLoggingPermitted(
            Bucket targetBucket,
            String rawTargetBucket,
            String targetPrefix,
            String srcBucketName,
            String srcOwner,
            S3ObjectAclStore aclStore) {
        if (aclStore != null) {
            var aclOpt = aclStore.findAclPolicy(targetBucket.name(), "__magrathea_bucket_acl__");
            if (aclOpt.isPresent()) {
                boolean hasWrite = false;
                boolean hasReadAcp = false;
                for (var g : aclOpt.get().grants()) {
                    if (g.type() == S3AclSupport.GranteeType.GROUP
                            && S3AclSupport.GROUP_LOG_DELIVERY.equals(g.uri())) {
                        if ("WRITE".equalsIgnoreCase(g.permission()) || "FULL_CONTROL".equalsIgnoreCase(g.permission())) {
                            hasWrite = true;
                        }
                        if ("READ_ACP".equalsIgnoreCase(g.permission()) || "FULL_CONTROL".equalsIgnoreCase(g.permission())) {
                            hasReadAcp = true;
                        }
                    }
                }
                if (hasWrite && hasReadAcp) {
                    return true;
                }
            }
        }
        String policyJson = targetBucket.bucketConfig() == null
            ? null
            : targetBucket.bucketConfig().getBucketPolicy().orElse(null);
        if (policyJson == null || policyJson.isBlank()) {
            return false;
        }
        try {
            var doc = JSON_MAPPER.readTree(policyJson);
            var stmts = doc.get("Statement");
            if (stmts == null) return false;
            List<tools.jackson.databind.JsonNode> stmtList = stmts.isArray()
                ? java.util.stream.StreamSupport.stream(stmts.spliterator(), false).toList()
                : List.of(stmts);
            String srcOwnerId = srcOwner != null ? S3AclSupport.canonicalIdFor(srcOwner) : "";
            String srcTenant = extractTenantPrefix(srcOwner);
            String logTenant = "";
            String logBucketOnly = rawTargetBucket;
            int colon = rawTargetBucket.indexOf(':');
            if (colon >= 0) {
                logTenant = rawTargetBucket.substring(0, colon);
                logBucketOnly = rawTargetBucket.substring(colon + 1);
            }
            String targetResourceArn1 = "arn:aws:s3::" + logTenant + ":" + logBucketOnly + "/" + targetPrefix;
            String targetResourceArn2 = "arn:aws:s3:::" + targetBucket.name() + "/" + targetPrefix;
            String targetResourceSample1 = targetResourceArn1 + "2027-01-01-00-00-00-0000000000000000";
            String targetResourceSample2 = targetResourceArn2 + "2027-01-01-00-00-00-0000000000000000";
            String srcArn = "arn:aws:s3::" + srcTenant + ":" + srcBucketName;
            boolean allowed = false;
            for (var stmt : stmtList) {
                String effect = stmt.path("Effect").asString("");
                if (!matchesLoggingPrincipal(stmt.get("Principal"))) continue;
                if (!matchesLoggingAction(stmt.get("Action"))) continue;
                if (!matchesLoggingResource(stmt.get("Resource"),
                        targetResourceArn1, targetResourceArn2, targetResourceSample1, targetResourceSample2)) continue;
                if (!matchesLoggingCondition(stmt.get("Condition"), srcArn, srcBucketName, srcOwner, srcOwnerId)) continue;
                if ("Deny".equalsIgnoreCase(effect)) {
                    return false;
                }
                if ("Allow".equalsIgnoreCase(effect)) {
                    allowed = true;
                }
            }
            return allowed;
        } catch (Exception ex) {
            return false;
        }
    }

    private static boolean matchesLoggingPrincipal(tools.jackson.databind.JsonNode principal) {
        if (principal == null || principal.isNull()) return false;
        if (principal.isString()) return "*".equals(principal.asString());
        var svc = principal.get("Service");
        if (svc != null) {
            for (String s : stringList(svc)) {
                if ("logging.s3.amazonaws.com".equalsIgnoreCase(s) || "*".equals(s)) return true;
            }
        }
        return false;
    }

    private static boolean matchesLoggingAction(tools.jackson.databind.JsonNode action) {
        if (action == null || action.isNull()) return false;
        for (String a : stringList(action)) {
            if ("*".equals(a) || "s3:*".equalsIgnoreCase(a) || "s3:PutObject".equalsIgnoreCase(a)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchesLoggingResource(
            tools.jackson.databind.JsonNode resource, String... candidates) {
        if (resource == null || resource.isNull()) return false;
        for (String pat : stringList(resource)) {
            for (String c : candidates) {
                if (wildcardMatch(pat, c) || wildcardMatch(pat + "*", c)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean matchesLoggingCondition(
            tools.jackson.databind.JsonNode condition,
            String srcArn, String srcBucketName, String srcOwner, String srcOwnerId) {
        if (condition == null || condition.isNull() || condition.isEmpty()) return true;
        var ops = condition.properties();
        for (var opEntry : ops) {
            var kvNode = opEntry.getValue();
            if (kvNode == null || !kvNode.isObject()) continue;
            for (var kv : kvNode.properties()) {
                String k = kv.getKey().toLowerCase(java.util.Locale.ROOT);
                List<String> expected = stringList(kv.getValue());
                if ("aws:sourcearn".equals(k)) {
                    boolean ok = expected.stream().anyMatch(e ->
                        wildcardMatch(e, srcArn)
                        || wildcardMatch(e, "arn:aws:s3:::" + srcBucketName));
                    if (!ok) return false;
                } else if ("aws:sourceaccount".equals(k)) {
                    var idStore = com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.current();
                    var stsSession = (idStore != null && srcOwner != null)
                        ? idStore.findStsSessionByPrincipalOrArn(srcOwner) : null;
                    String stsCaller = stsSession != null ? stsSession.callerPrincipal() : null;
                    String stsCallerId = stsCaller != null ? S3AclSupport.canonicalIdFor(stsCaller) : null;
                    boolean ok = expected.stream().anyMatch(e ->
                        (srcOwner != null && wildcardMatch(e, srcOwner))
                        || (srcOwnerId != null && !srcOwnerId.isEmpty() && wildcardMatch(e, srcOwnerId))
                        || (stsCaller != null && wildcardMatch(e, stsCaller))
                        || (stsCallerId != null && !stsCallerId.isEmpty() && wildcardMatch(e, stsCallerId)));
                    if (!ok) return false;
                }
            }
        }
        return true;
    }

    private static List<String> stringList(tools.jackson.databind.JsonNode node) {
        if (node == null || node.isNull()) return List.of();
        if (node.isString()) return List.of(node.asString());
        if (node.isArray()) {
            List<String> out = new java.util.ArrayList<>();
            node.forEach(item -> { if (item.isString()) out.add(item.asString()); });
            return out;
        }
        return List.of();
    }

    private static boolean wildcardMatch(String pattern, String value) {
        if (pattern == null || value == null) return false;
        StringBuilder rx = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '*') rx.append(".*");
            else if (c == '?') rx.append('.');
            else if ("\\^$.|+()[]{}".indexOf(c) >= 0) rx.append('\\').append(c);
            else rx.append(c);
        }
        rx.append('$');
        return java.util.regex.Pattern.compile(rx.toString()).matcher(value).matches();
    }

    private static String firstDirectChildText(org.w3c.dom.Element parent, String localName) {
        if (parent == null) return null;
        var children = parent.getChildNodes();
        for (int i = 0; i < children.getLength(); i++) {
            var n = children.item(i);
            if (n.getNodeType() == org.w3c.dom.Node.ELEMENT_NODE) {
                String ln = n.getLocalName() != null ? n.getLocalName() : n.getNodeName();
                if (localName.equals(ln)) {
                    return n.getTextContent() == null ? null : n.getTextContent().trim();
                }
            }
        }
        return null;
    }

    private static Mono<Optional<String>> resolveCallerPrincipal(ServerRequest request) {
        String hdr = request.headers().firstHeader("x-magrathea-principal");
        if (hdr != null && !hdr.isBlank()) {
            return Mono.just(Optional.of(hdr.trim()));
        }
        return request.principal()
            .map(java.security.Principal::getName)
            .filter(n -> n != null && !n.isBlank())
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty());
    }

    public Mono<ServerResponse> deleteBucketLogging(ServerRequest request) {
        return deleteConfig(request, ConfigType.LOGGING);
    }

    public Mono<ServerResponse> getBucketWebsite(ServerRequest request) {
        return getConfig(request, ConfigType.WEBSITE);
    }

    public Mono<ServerResponse> putBucketWebsite(ServerRequest request) {
        return putConfig(request, ConfigType.WEBSITE);
    }

    public Mono<ServerResponse> deleteBucketWebsite(ServerRequest request) {
        return deleteConfig(request, ConfigType.WEBSITE);
    }

    public Mono<ServerResponse> getBucketNotification(ServerRequest request) {
        return getConfig(request, ConfigType.NOTIFICATION);
    }

    public Mono<ServerResponse> putBucketNotification(ServerRequest request) {
        var idStore = com.example.magrathea.s3api.security.S3AwsQueryIdentityStore.current();
        if (idStore == null) {
            return putConfig(request, ConfigType.NOTIFICATION);
        }
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
            .map(buf -> {
                byte[] bytes = new byte[buf.readableByteCount()];
                try {
                    buf.read(bytes);
                } finally {
                    DataBufferUtils.release(buf);
                }
                return bytes;
            })
            .defaultIfEmpty(new byte[0])
            .flatMap(bytes -> {
                String xml = new String(bytes, StandardCharsets.UTF_8);
                String callerAcct = S3BucketOperationsHandler.resolveCallerAccountId(request);
                var matcher = java.util.regex.Pattern.compile("<Topic>([^<]+)</Topic>").matcher(xml);
                while (matcher.find()) {
                    String topicArn = matcher.group(1).trim();
                    var topic = idStore.findTopic(topicArn);
                    if (topic != null && !topic.accountId.isEmpty()
                            && (callerAcct == null || !topic.accountId.equals(callerAcct))) {
                        String policyJson = topic.attributes.getOrDefault("Policy", "");
                        if (!topicPolicyAllowsPublish(policyJson, callerAcct, topicArn)) {
                            return S3WebSupport.xmlError(HttpStatus.FORBIDDEN, "AccessDenied",
                                "Not authorized to publish to cross-account SNS topic " + topicArn);
                        }
                    }
                }
                ServerRequest replayed = ServerRequest.from(request)
                    .body(reactor.core.publisher.Flux.just(request.exchange().getResponse().bufferFactory().wrap(bytes)))
                    .build();
                return putConfig(replayed, ConfigType.NOTIFICATION);
            });
    }

    private static boolean topicPolicyAllowsPublish(String policyJson, String callerAccountId, String topicArn) {
        if (policyJson == null || policyJson.isBlank() || callerAccountId == null || callerAccountId.isBlank()) {
            return false;
        }
        try {
            var doc = JSON_MAPPER.readTree(policyJson);
            var stmts = doc.get("Statement");
            if (stmts == null) return false;
            List<tools.jackson.databind.JsonNode> list = stmts.isArray()
                ? java.util.stream.StreamSupport.stream(stmts.spliterator(), false).toList()
                : List.of(stmts);
            String callerRootArn = "arn:aws:iam::" + callerAccountId + ":root";
            for (var stmt : list) {
                if (!"Allow".equalsIgnoreCase(stmt.path("Effect").asString(""))) continue;
                var action = stmt.get("Action");
                boolean actOk = action != null && stringList(action).stream().anyMatch(a ->
                    "*".equals(a) || "sns:*".equalsIgnoreCase(a) || "sns:Publish".equalsIgnoreCase(a));
                if (!actOk) continue;
                var res = stmt.get("Resource");
                boolean resOk = res == null || stringList(res).stream().anyMatch(r ->
                    "*".equals(r) || r.equals(topicArn));
                if (!resOk) continue;
                var p = stmt.get("Principal");
                if (p == null) continue;
                List<String> principals = p.isString() ? List.of(p.asString())
                    : (p.has("AWS") ? stringList(p.get("AWS")) : List.of());
                boolean pOk = principals.stream().anyMatch(pr ->
                    "*".equals(pr) || pr.equals(callerAccountId) || pr.equals(callerRootArn));
                if (pOk) return true;
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    public Mono<ServerResponse> deleteBucketNotification(ServerRequest request) {
        return deleteConfig(request, ConfigType.NOTIFICATION);
    }

    public Mono<ServerResponse> getBucketReplication(ServerRequest request) {
        return getConfig(request, ConfigType.REPLICATION);
    }

    public Mono<ServerResponse> putBucketReplication(ServerRequest request) {
        return putConfig(request, ConfigType.REPLICATION);
    }

    public Mono<ServerResponse> deleteBucketReplication(ServerRequest request) {
        return deleteConfig(request, ConfigType.REPLICATION);
    }

    public Mono<ServerResponse> getBucketRequestPayment(ServerRequest request) {
        return getConfig(request, ConfigType.REQUEST_PAYMENT);
    }

    public Mono<ServerResponse> putBucketRequestPayment(ServerRequest request) {
        return putConfig(request, ConfigType.REQUEST_PAYMENT);
    }

    public Mono<ServerResponse> deleteBucketRequestPayment(ServerRequest request) {
        return deleteConfig(request, ConfigType.REQUEST_PAYMENT);
    }

    public Mono<ServerResponse> getBucketOwnershipControls(ServerRequest request) {
        return getConfig(request, ConfigType.OWNERSHIP_CONTROLS);
    }

    public Mono<ServerResponse> putBucketOwnershipControls(ServerRequest request) {
        boolean isAuthenticated = request.headers().firstHeader("Authorization") != null
            || request.queryParam("X-Amz-Signature").isPresent();
        if (!isAuthenticated) {
            return putConfig(request, ConfigType.OWNERSHIP_CONTROLS);
        }
        return findBucket(request, bucket -> readXmlBody(request, OwnershipControlsCommand.class)
            .flatMap(cmd -> {
                String ownership = cmd.effectiveOwnership();
                if (!"BucketOwnerEnforced".equals(ownership)
                        && !"BucketOwnerPreferred".equals(ownership)
                        && !"ObjectWriter".equals(ownership)) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                        "Invalid ObjectOwnership value");
                }
                if ("BucketOwnerEnforced".equals(ownership) && aclStore != null) {
                    var aclOpt = aclStore.findAclPolicy(bucket.name(), "__magrathea_bucket_acl__");
                    if (aclOpt.isPresent()) {
                        String ownerId = aclOpt.get().owner() != null ? aclOpt.get().owner().id() : null;
                        boolean hasNonOwnerGrant = aclOpt.get().grants().stream().anyMatch(g ->
                            g.type() != S3AclSupport.GranteeType.CANONICAL_USER
                                || ownerId == null
                                || !ownerId.equals(g.id())
                                || !"FULL_CONTROL".equalsIgnoreCase(g.permission()));
                        if (hasNonOwnerGrant) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST,
                                "InvalidBucketAclWithObjectOwnership",
                                "Bucket cannot have ACLs set with ObjectOwnership's BucketOwnerEnforced setting");
                        }
                    }
                }
                var next = new BucketOwnershipControls(bucket.name(), cmd.effectiveId(), ownership);
                return bucketService.updateBucket(bucket.withOwnershipControls(next))
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                "Missing OwnershipControls body"))
            .onErrorResume(Throwable.class, err -> S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema")));
    }

    public Mono<ServerResponse> deleteBucketOwnershipControls(ServerRequest request) {
        return deleteConfig(request, ConfigType.OWNERSHIP_CONTROLS);
    }

    public Mono<ServerResponse> getPublicAccessBlock(ServerRequest request) {
        return getConfig(request, ConfigType.PUBLIC_ACCESS_BLOCK);
    }

    public Mono<ServerResponse> putPublicAccessBlock(ServerRequest request) {
        return putConfig(request, ConfigType.PUBLIC_ACCESS_BLOCK)
            .onErrorResume(MalformedPublicAccessBlockXmlException.class, error -> S3WebSupport.xmlError(
                HttpStatus.BAD_REQUEST, "MalformedXML",
                "The XML you provided was not well-formed or did not validate against our published schema"));
    }

    public Mono<ServerResponse> deletePublicAccessBlock(ServerRequest request) {
        return deleteConfig(request, ConfigType.PUBLIC_ACCESS_BLOCK);
    }

    /** GET /v20180820/configuration/publicAccessBlock — S3Control GetPublicAccessBlock */
    public Mono<ServerResponse> getAccountPublicAccessBlock(ServerRequest request) {
        String accountId = request.headers().firstHeader("x-amz-account-id");
        if (accountId == null || accountId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest", "Missing x-amz-account-id header");
        }
        if (aclStore == null) {
            return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchPublicAccessBlockConfiguration",
                "The public access block configuration was not found");
        }
        return aclStore.findAccountPublicAccessBlock(accountId.trim())
            .map(cfg -> ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(PublicAccessBlockQuery.from(Optional.of(cfg))))
            .orElseGet(() -> S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchPublicAccessBlockConfiguration",
                "The public access block configuration was not found"));
    }

    /** PUT /v20180820/configuration/publicAccessBlock — S3Control PutPublicAccessBlock */
    public Mono<ServerResponse> putAccountPublicAccessBlock(ServerRequest request) {
        String accountId = request.headers().firstHeader("x-amz-account-id");
        if (accountId == null || accountId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest", "Missing x-amz-account-id header");
        }
        return DataBufferUtils.join(request.bodyToFlux(DataBuffer.class), MAX_CONFIGURATION_XML_BYTES)
            .map(buf -> {
                byte[] b = new byte[buf.readableByteCount()];
                try {
                    buf.read(b);
                } finally {
                    DataBufferUtils.release(buf);
                }
                return new String(b, StandardCharsets.UTF_8);
            })
            .defaultIfEmpty("")
            .flatMap(xml -> {
                try {
                    var dbf = javax.xml.parsers.DocumentBuilderFactory.newInstance();
                    dbf.setFeature(javax.xml.XMLConstants.FEATURE_SECURE_PROCESSING, true);
                    dbf.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                    dbf.setNamespaceAware(true);
                    var doc = dbf.newDocumentBuilder().parse(
                        new java.io.ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
                    var rootEl = doc.getDocumentElement();
                    boolean bpa = Boolean.parseBoolean(firstDirectChildText(rootEl, "BlockPublicAcls"));
                    boolean ipa = Boolean.parseBoolean(firstDirectChildText(rootEl, "IgnorePublicAcls"));
                    boolean bpp = Boolean.parseBoolean(firstDirectChildText(rootEl, "BlockPublicPolicy"));
                    boolean rpb = Boolean.parseBoolean(firstDirectChildText(rootEl, "RestrictPublicBuckets"));
                    if (aclStore != null) {
                        aclStore.saveAccountPublicAccessBlock(accountId.trim(),
                            new PublicAccessBlockConfiguration(accountId.trim(), bpa, ipa, bpp, rpb));
                    }
                    return ServerResponse.ok().build();
                } catch (Exception ex) {
                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                        "The XML you provided was not well-formed or did not validate against our published schema");
                }
            });
    }

    /** DELETE /v20180820/configuration/publicAccessBlock — S3Control DeletePublicAccessBlock */
    public Mono<ServerResponse> deleteAccountPublicAccessBlock(ServerRequest request) {
        String accountId = request.headers().firstHeader("x-amz-account-id");
        if (accountId == null || accountId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest", "Missing x-amz-account-id header");
        }
        if (aclStore != null) {
            aclStore.deleteAccountPublicAccessBlock(accountId.trim());
        }
        return ServerResponse.noContent().build();
    }

    public Mono<ServerResponse> getBucketAccelerate(ServerRequest request) {
        return getConfig(request, ConfigType.ACCELERATE);
    }

    public Mono<ServerResponse> putBucketAccelerate(ServerRequest request) {
        return putConfig(request, ConfigType.ACCELERATE);
    }

    public Mono<ServerResponse> deleteBucketAccelerate(ServerRequest request) {
        return deleteConfig(request, ConfigType.ACCELERATE);
    }

    public Mono<ServerResponse> getBucketAnalytics(ServerRequest request) {
        return getConfig(request, ConfigType.ANALYTICS);
    }

    public Mono<ServerResponse> putBucketAnalytics(ServerRequest request) {
        var analyticsId = resolveAnalyticsId(request);
        if (analyticsId == null || analyticsId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MissingAnalyticsId",
                "The id query parameter is required");
        }
        return putConfig(request, ConfigType.ANALYTICS);
    }

    public Mono<ServerResponse> deleteBucketAnalytics(ServerRequest request) {
        var analyticsId = resolveAnalyticsId(request);
        if (analyticsId == null || analyticsId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MissingAnalyticsId",
                "The id query parameter is required");
        }
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withAnalyticsConfigurationDeleted(analyticsId))
                .then(ServerResponse.noContent().build()));
    }

    public Mono<ServerResponse> listBucketAnalyticsConfigurations(ServerRequest request) {
        return findBucket(request, bucket -> {
            var entries = bucket.bucketConfig() == null ? List.<BucketAnalyticsListQuery.AnalyticsConfigurationEntry>of()
                : bucket.bucketConfig().getAllAnalyticsConfigurations().values().stream()
                    .map(ac -> new BucketAnalyticsListQuery.AnalyticsConfigurationEntry(ac.analyticsId()))
                    .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new BucketAnalyticsListQuery(entries));
        });
    }

    public Mono<ServerResponse> getBucketInventory(ServerRequest request) {
        return getConfig(request, ConfigType.INVENTORY);
    }

    public Mono<ServerResponse> putBucketInventory(ServerRequest request) {
        var inventoryId = resolveInventoryId(request);
        if (inventoryId == null || inventoryId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MissingInventoryId",
                "The id query parameter is required");
        }
        var bucketName = request.pathVariable("bucket");
        return putConfig(request, ConfigType.INVENTORY)
            .flatMap(resp -> resp.statusCode().is2xxSuccessful() && objectService != null
                ? bucketService.findByName(bucketName)
                    .flatMap(updated -> S3LocalRuntimeSideEffects.materializeInventoryForBucket(
                        updated, bucketService, objectService))
                    .thenReturn(resp)
                : Mono.just(resp));
    }

    public Mono<ServerResponse> deleteBucketInventory(ServerRequest request) {
        var inventoryId = resolveInventoryId(request);
        if (inventoryId == null || inventoryId.isBlank()) {
            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MissingInventoryId",
                "The id query parameter is required");
        }
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withInventoryConfigurationDeleted(inventoryId))
                .then(ServerResponse.noContent().build()));
    }

    public Mono<ServerResponse> listBucketInventoryConfigurations(ServerRequest request) {
        return findBucket(request, bucket -> {
            var entries = bucket.bucketConfig() == null ? List.<BucketInventoryListQuery.InventoryConfigurationEntry>of()
                : bucket.bucketConfig().getAllInventoryConfigurations().values().stream()
                    .map(ic -> new BucketInventoryListQuery.InventoryConfigurationEntry(ic.inventoryId()))
                    .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new BucketInventoryListQuery(entries));
        });
    }

    public Mono<ServerResponse> getBucketMetrics(ServerRequest request) {
        return getConfig(request, ConfigType.METRICS);
    }

    public Mono<ServerResponse> putBucketMetrics(ServerRequest request) {
        return putConfig(request, ConfigType.METRICS);
    }

    public Mono<ServerResponse> deleteBucketMetrics(ServerRequest request) {
        var metricsId = request.queryParam("id").orElse(null);
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withMetricsConfigurationDeleted(metricsId))
                .then(ServerResponse.noContent().build()));
    }

    public Mono<ServerResponse> listBucketMetricsConfigurations(ServerRequest request) {
        return findBucket(request, bucket -> {
            var entries = bucket.bucketConfig() == null ? List.<BucketMetricsListQuery.MetricsConfigurationEntry>of()
                : bucket.bucketConfig().getAllMetricsConfigurations().values().stream()
                    .map(mc -> new BucketMetricsListQuery.MetricsConfigurationEntry(mc.metricsId()))
                    .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new BucketMetricsListQuery(false, entries));
        });
    }

    public Mono<ServerResponse> getBucketIntelligentTiering(ServerRequest request) {
        return getConfig(request, ConfigType.INTELLIGENT_TIERING);
    }

    public Mono<ServerResponse> putBucketIntelligentTiering(ServerRequest request) {
        return putConfig(request, ConfigType.INTELLIGENT_TIERING);
    }

    public Mono<ServerResponse> deleteBucketIntelligentTiering(ServerRequest request) {
        var tieringId = request.queryParam("id").orElse(null);
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withIntelligentTieringConfigurationDeleted(tieringId))
                .then(ServerResponse.noContent().build()));
    }

    public Mono<ServerResponse> listBucketIntelligentTieringConfigurations(ServerRequest request) {
        return findBucket(request, bucket -> {
            var entries = bucket.bucketConfig() == null
                ? List.<BucketIntelligentTieringListQuery.IntelligentTieringConfigurationEntry>of()
                : bucket.bucketConfig().getAllIntelligentTieringConfigurations().values().stream()
                    .map(itc -> new BucketIntelligentTieringListQuery.IntelligentTieringConfigurationEntry(
                        itc.tieringId(),
                        itc.autoTieringStatus() != null ? itc.autoTieringStatus() : "Enabled"))
                    .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new BucketIntelligentTieringListQuery(false, entries));
        });
    }

    // ─────────────────────────────────────────────────────
    //  ABAC Configuration
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getBucketAbac(ServerRequest request) {
        return findBucket(request, bucket -> {
            var config = bucketConfig(bucket, BucketConfig::getAbacConfiguration).orElse(null);
            if (config == null || config.rules().isEmpty()) {
                return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchAbacConfiguration",
                    "The ABAC configuration does not exist");
            }
            var rules = config.rules().stream()
                .map(rule -> new AbacConfigurationQuery.AbacRuleEntry(
                    rule.id(), rule.principal(), rule.resource(), rule.action(),
                    rule.conditions().stream()
                        .map(condition -> new AbacConfigurationQuery.ConditionEntry(condition.tag(), condition.value()))
                        .toList()))
                .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new AbacConfigurationQuery(rules));
        });
    }

    public Mono<ServerResponse> putBucketAbac(ServerRequest request) {
        return findBucket(request, bucket -> readXmlBody(request, AbacConfigurationCommand.class)
            .flatMap(command -> {
                var rules = list(command.rules()).stream()
                    .map(rule -> AbacConfiguration.AbacRule.of(
                        rule.id(), rule.principal(), rule.resource(), rule.action(),
                        rule.conditions() != null
                            ? rule.conditions().stream()
                                .map(condition -> AbacConfiguration.Condition.of(condition.tag(), condition.value()))
                                .toList()
                            : List.of()))
                    .toList();
                return bucketService.updateBucket(bucket.withAbacConfiguration(AbacConfiguration.of(rules)))
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                "Missing ABAC configuration body")));
    }

    // ─────────────────────────────────────────────────────
    //  Object Lock Configuration
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getObjectLockConfiguration(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> {
                var config = bucketConfig(bucket, BucketConfig::getObjectLockConfiguration).orElse(null);
                if (config == null || !config.enabled()) {
                    return S3WebSupport.xmlError(HttpStatus.NOT_FOUND,
                        "ObjectLockConfigurationNotFoundError",
                        "The specified bucket does not have an Object Lock configuration");
                }
                return ServerResponse.ok()
                    .contentType(MediaType.APPLICATION_XML)
                    .bodyValue(ObjectLockConfigurationQuery.from(config));
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    public Mono<ServerResponse> putObjectLockConfiguration(ServerRequest request) {
        var bucketName = request.pathVariable("bucket");
        var xmlRequest = S3WebSupport.xmlCommandRequest(request);
        return bucketService.findByName(bucketName)
            .flatMap(bucket -> {
                if (!bucket.versioningEnabled()) {
                    return S3WebSupport.xmlError(HttpStatus.CONFLICT, "InvalidBucketState",
                        "Versioning must be 'Enabled' on the bucket to apply a Bucket Object Lock configuration");
                }
                return xmlRequest.bodyToMono(ObjectLockConfigurationCommand.class)
                    .switchIfEmpty(Mono.error(new IllegalArgumentException("Missing ObjectLockConfiguration XML")))
                    .flatMap(command -> {
                        if (command == null || !"Enabled".equals(command.objectLockEnabled())) {
                            return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                "ObjectLockEnabled must be Enabled");
                        }
                        BucketObjectLockConfiguration lock;
                        if (command.rule() != null) {
                            var dr = command.rule().defaultRetention();
                            if (dr == null) {
                                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                    "Rule must contain DefaultRetention");
                            }
                            if (dr.mode() == null || (!"GOVERNANCE".equals(dr.mode()) && !"COMPLIANCE".equals(dr.mode()))) {
                                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                    "DefaultRetention Mode must be GOVERNANCE or COMPLIANCE");
                            }
                            if (dr.days() != null && dr.years() != null) {
                                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                    "DefaultRetention cannot specify both Days and Years");
                            }
                            if (dr.days() == null && dr.years() == null) {
                                return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "MalformedXML",
                                    "DefaultRetention must specify Days or Years");
                            }
                            if (dr.days() != null) {
                                if (dr.days() <= 0) {
                                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRetentionPeriod",
                                        "Default retention period must be a positive integer value");
                                }
                                lock = BucketObjectLockConfiguration.of(dr.mode(), dr.days());
                            } else {
                                if (dr.years() <= 0) {
                                    return S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRetentionPeriod",
                                        "Default retention period must be a positive integer value");
                                }
                                lock = BucketObjectLockConfiguration.ofYears(dr.mode(), dr.years());
                            }
                        } else {
                            lock = BucketObjectLockConfiguration.enabledWithoutRule();
                        }
                        return bucketService.updateBucket(
                                bucket.withBucketConfig(bucket.bucketConfig().withObjectLockConfiguration(lock)))
                            .then(ServerResponse.ok().build());
                    })
                    .onErrorResume(Throwable.class, error -> S3WebSupport.xmlError(
                        HttpStatus.BAD_REQUEST, "MalformedXML",
                        "The XML you provided was not well-formed or did not validate against our published schema"));
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchBucket", "Bucket not found"));
    }

    // ─────────────────────────────────────────────────────
    //  Metadata Configuration
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getBucketMetadataConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> {
            var config = bucketConfig(bucket, BucketConfig::getMetadataConfiguration).orElse(null);
            if (config == null || config.rules().isEmpty()) {
                return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchMetadataConfiguration",
                    "The metadata configuration does not exist");
            }
            var rules = config.rules().stream()
                .map(rule -> new MetadataConfigurationQuery.MetadataRuleEntry(
                    rule.id(), rule.status(), rule.metadataResourceType(), rule.metadataResourceSubtype()))
                .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new MetadataConfigurationQuery(rules));
        });
    }

    public Mono<ServerResponse> putBucketMetadataConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> readXmlBody(request, MetadataConfigurationCommand.class)
            .flatMap(command -> {
                var rules = list(command.rules()).stream()
                    .map(rule -> BucketMetadataConfiguration.MetadataRule.of(
                        rule.id(), rule.status(), rule.metadataResourceType(), rule.metadataResourceSubtype()))
                    .toList();
                return bucketService.updateBucket(
                        bucket.withMetadataConfiguration(BucketMetadataConfiguration.of(rules)))
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                "Missing metadata configuration body")));
    }

    public Mono<ServerResponse> deleteBucketMetadataConfiguration(ServerRequest request) {
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withMetadataConfiguration(BucketMetadataConfiguration.empty()))
                .then(ServerResponse.noContent().build()));
    }

    // ─────────────────────────────────────────────────────
    //  Metadata Table Configuration
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getBucketMetadataTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> {
            var config = bucketConfig(bucket, BucketConfig::getMetadataTableConfiguration).orElse(null);
            if (config == null || config.rules().isEmpty()) {
                return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchMetadataTableConfiguration",
                    "The metadata table configuration does not exist");
            }
            var rules = config.rules().stream()
                .map(rule -> new MetadataTableConfigurationQuery.MetadataTableRuleEntry(
                    rule.id(), rule.status(), rule.metadataTableName(), rule.metadataTableDatabase()))
                .toList();
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new MetadataTableConfigurationQuery(rules));
        });
    }

    public Mono<ServerResponse> putBucketMetadataTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> readXmlBody(request, MetadataTableConfigurationCommand.class)
            .flatMap(command -> {
                var rules = list(command.rules()).stream()
                    .map(rule -> BucketMetadataTableConfiguration.MetadataTableRule.of(
                        rule.id(), rule.status(), rule.metadataTableName(), rule.metadataTableDatabase()))
                    .toList();
                return bucketService.updateBucket(
                        bucket.withMetadataTableConfiguration(BucketMetadataTableConfiguration.of(rules)))
                    .flatMap(updated -> S3LocalRuntimeSideEffects.materializeMetadataInventoryForBucket(
                        updated.aggregate(), bucketService, objectService))
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                "Missing metadata table configuration body")));
    }

    public Mono<ServerResponse> deleteBucketMetadataTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket ->
            bucketService.updateBucket(bucket.withMetadataTableConfiguration(BucketMetadataTableConfiguration.empty()))
                .then(ServerResponse.noContent().build()));
    }

    // ─────────────────────────────────────────────────────
    //  Inventory Table Configuration
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getBucketInventoryTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> {
            var entry = bucketConfig(bucket, BucketConfig::getInventoryTableConfiguration).orElse(null);
            if (entry == null) {
                return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchInventoryTableConfiguration",
                    "The inventory table configuration does not exist");
            }
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new InventoryTableConfigurationQuery(
                    entry.id(), entry.destinationFormat(), entry.scheduleFrequency(),
                    entry.enabled() ? "true" : "false"));
        });
    }

    public Mono<ServerResponse> putBucketInventoryTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> readXmlBody(request, InventoryTableConfigurationCommand.class)
            .flatMap(command -> {
                var config = BucketInventoryTableConfiguration.of(
                    command.id(), command.destinationFormat(), command.scheduleFrequency(),
                    "true".equalsIgnoreCase(command.enabled()));
                return bucketService.updateBucket(
                        bucket.withBucketConfig(bucket.bucketConfig().withInventoryTableConfiguration(config)))
                    .flatMap(updated -> S3LocalRuntimeSideEffects.materializeMetadataInventoryForBucket(
                        updated.aggregate(), bucketService, objectService))
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                "Missing inventory table configuration body")));
    }

    // ─────────────────────────────────────────────────────
    //  Journal Table Configuration
    // ─────────────────────────────────────────────────────

    public Mono<ServerResponse> getBucketJournalTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> {
            var entry = bucketConfig(bucket, BucketConfig::getJournalTableConfiguration).orElse(null);
            if (entry == null) {
                return S3WebSupport.xmlError(HttpStatus.NOT_FOUND, "NoSuchJournalTableConfiguration",
                    "The journal table configuration does not exist");
            }
            return ServerResponse.ok()
                .contentType(MediaType.APPLICATION_XML)
                .bodyValue(new JournalTableConfigurationQuery(
                    entry.id(), entry.destinationFormat(), entry.scheduleFrequency(),
                    entry.enabled() ? "true" : "false"));
        });
    }

    public Mono<ServerResponse> putBucketJournalTableConfiguration(ServerRequest request) {
        return findBucket(request, bucket -> readXmlBody(request, JournalTableConfigurationCommand.class)
            .flatMap(command -> {
                var config = BucketJournalTableConfiguration.of(
                    command.id(), command.destinationFormat(), command.scheduleFrequency(),
                    "true".equalsIgnoreCase(command.enabled()));
                return bucketService.updateBucket(
                        bucket.withBucketConfig(bucket.bucketConfig().withJournalTableConfiguration(config)))
                    .then(ServerResponse.ok().build());
            })
            .switchIfEmpty(S3WebSupport.xmlError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                "Missing journal table configuration body")));
    }
}
