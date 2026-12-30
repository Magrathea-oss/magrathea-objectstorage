package com.example.magrathea.s3api.security;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.AbacConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.reactive.application.service.ReactiveObjectService;
import org.springframework.http.HttpStatus;
import org.springframework.http.codec.HttpMessageReader;
import org.springframework.security.authorization.AuthorizationDecision;
import org.springframework.security.authorization.AuthorizationResult;
import org.springframework.security.authorization.ReactiveAuthorizationManager;
import org.springframework.security.core.Authentication;
import org.springframework.security.web.server.authorization.AuthorizationContext;
import org.springframework.web.reactive.function.server.HandlerStrategies;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Authorizes the exact handler selected by the sole S3 RouterFunction. */
public final class S3ReactiveAuthorizationManager
        implements ReactiveAuthorizationManager<AuthorizationContext> {

    public static final String CACHED_BUCKET_NAME_ATTRIBUTE =
        S3ReactiveAuthorizationManager.class.getName() + ".cachedBucketName";
    public static final String CACHED_BUCKET_OPTIONAL_ATTRIBUTE =
        S3ReactiveAuthorizationManager.class.getName() + ".cachedBucketOptional";

    @SuppressWarnings("unchecked")
    public static Mono<Optional<Bucket>> resolveMemoizedBucket(
            ServerWebExchange exchange,
            ReactiveBucketService bucketService,
            String bucketName) {
        if (bucketService == null || bucketName == null || bucketName.isBlank()) {
            return Mono.just(Optional.empty());
        }
        if (exchange != null && bucketName.equals(exchange.getAttribute(CACHED_BUCKET_NAME_ATTRIBUTE))) {
            Object cached = exchange.getAttribute(CACHED_BUCKET_OPTIONAL_ATTRIBUTE);
            if (cached instanceof Optional<?> opt) {
                return Mono.just((Optional<Bucket>) opt);
            }
        }
        return bucketService.findByName(bucketName)
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty())
            .doOnNext(opt -> {
                if (exchange != null) {
                    exchange.getAttributes().put(CACHED_BUCKET_NAME_ATTRIBUTE, bucketName);
                    exchange.getAttributes().put(CACHED_BUCKET_OPTIONAL_ATTRIBUTE, opt);
                }
            });
    }

    private final S3SecurityAuthorizer authorizer;
    private final S3SecurityAuditSink auditSink;
    private final RouterFunction<ServerResponse> s3Routes;
    private final ReactiveBucketService bucketService;
    private final ReactiveObjectService objectService;
    private final List<HttpMessageReader<?>> messageReaders;

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes,
                                          ReactiveBucketService bucketService) {
        this(authorizer, auditSink, s3Routes, bucketService, null);
    }

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes,
                                          ReactiveBucketService bucketService,
                                          ReactiveObjectService objectService) {
        this.authorizer = authorizer;
        this.auditSink = auditSink;
        this.s3Routes = s3Routes;
        this.bucketService = bucketService;
        this.objectService = objectService;
        this.messageReaders = HandlerStrategies.withDefaults().messageReaders();
    }

    @Override
    public Mono<AuthorizationResult> authorize(Mono<Authentication> authentication,
                                                AuthorizationContext context) {
        return authentication
            .filter(Authentication::isAuthenticated)
            .filter(S3AuthenticationToken.class::isInstance)
            .cast(S3AuthenticationToken.class)
            .flatMap(authToken -> selectedResource(context)
                .flatMap(resource -> authorize(authToken, context, resource)))
            .cast(AuthorizationResult.class)
            .defaultIfEmpty(new AuthorizationDecision(false));
    }

    private Mono<S3RouteAuthorization.Resource> selectedResource(AuthorizationContext context) {
        ServerRequest request = ServerRequest.create(context.getExchange(), messageReaders);
        return s3Routes.route(request)
            .map(handler -> S3RouteAuthorization.metadata(handler)
                .map(metadata -> metadata.resolve(request))
                .orElseGet(() -> new S3RouteAuthorization.Resource(
                    S3RouteAuthorization.UNCLASSIFIED_ACTION, "", "")))
            .defaultIfEmpty(new S3RouteAuthorization.Resource(
                S3RouteAuthorization.NO_MATCHING_ROUTE_ACTION, "", ""));
    }

    private Mono<AuthorizationDecision> authorize(S3AuthenticationToken authToken,
                                                   AuthorizationContext context,
                                                   S3RouteAuthorization.Resource resource) {
        String principal = authToken.getName();
        String expectedOwner = context.getExchange().getRequest().getHeaders()
            .getFirst("x-amz-expected-bucket-owner");
        S3SecurityProperties props = authorizer.properties();
        S3SecurityProperties.BucketRule bucketRule = props.bucketRule(resource.bucket());
        String ownerAccount = bucketRule != null ? bucketRule.getOwner() : null;

        return loadBucketSecurityMetadata(context.getExchange(), resource.bucket())
            .flatMap(meta -> loadEffectiveResourceTags(resource, meta, context)
                .flatMap(effectiveTags -> {
                    S3IamPolicyEngine.PolicyEvalContext baseContext =
                        S3IamPolicyEngine.PolicyEvalContext.fromExchange(
                            authToken,
                            resource,
                            context.getExchange(),
                            ownerAccount,
                            meta.restrictPublicBuckets(),
                            props.isTrustForwardedFor(),
                            Instant.now());
                    S3IamPolicyEngine.PolicyEvalContext evalContext =
                        withResourceTags(baseContext, effectiveTags);

                    S3SecurityAuthorizer.AuthorizationResult iamResult =
                        authorizer.authorize(evalContext, expectedOwner);

                    // Immediate terminal rejections: expected-owner failure or IAM explicit deny
                    if (!iamResult.allowed() && !"no-allowing-policy".equals(iamResult.reason())) {
                        return audit(principal, iamResult);
                    }

                    // Evaluate S3 Bucket Policy (Explicit Deny > IAM Allow || Bucket Policy Allow || ABAC Allow > Implicit Deny)
                    if (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank()) {
                        S3IamPolicyEngine.PolicyDecision bucketDecision =
                            S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), evalContext);
                        if (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                            return audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                resource.action(), resource.bucket(), resource.key(), "bucket-policy-deny"));
                        }
                        if (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                            return audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                resource.action(), resource.bucket(), resource.key()));
                        }
                    }

                    if (!iamResult.allowed()
                            && meta.abacConfiguration() != null
                            && meta.abacConfiguration().grantsAccess(
                                principal,
                                authToken.principalArn(),
                                resource.action(),
                                resource.bucket(),
                                resource.key(),
                                effectiveTags)) {
                        return audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                            resource.action(), resource.bucket(), resource.key()));
                    }

                    return audit(principal, iamResult);
                }));
    }

    private Mono<Map<String, String>> loadEffectiveResourceTags(
            S3RouteAuthorization.Resource resource,
            BucketSecurityMetadata meta,
            AuthorizationContext context) {
        String taggingHeader = context.getExchange().getRequest().getHeaders().getFirst("x-amz-tagging");
        boolean hasTaggingHeader = taggingHeader != null && !taggingHeader.isBlank();
        boolean requiresExistingObjectTags = requiresExistingObjectTags(meta);
        if (!requiresExistingObjectTags && !hasTaggingHeader && meta.bucketTags().isEmpty()) {
            return Mono.just(Map.of());
        }
        Map<String, String> tags = new LinkedHashMap<>(meta.bucketTags());
        if (hasTaggingHeader) {
            for (String pair : taggingHeader.split("&")) {
                int eq = pair.indexOf('=');
                if (eq > 0) {
                    String k = URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8);
                    String v = URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                    tags.put(k, v);
                    tags.put("s3:RequestObjectTag/" + k, v);
                    tags.put("aws:RequestTag/" + k, v);
                }
            }
        }
        if (!requiresExistingObjectTags
                || objectService == null
                || resource.bucket() == null || resource.bucket().isBlank()
                || resource.key() == null || resource.key().isBlank()) {
            return Mono.just(tags.isEmpty() ? Map.of() : Map.copyOf(tags));
        }
        return objectService.findByBucketAndKey(ObjectKey.of(resource.bucket(), resource.key()))
            .map(obj -> {
                if (obj.objectTags() != null && !obj.objectTags().isEmpty()) {
                    obj.objectTags().forEach((k, v) -> {
                        tags.put(k, v);
                        tags.put("s3:ExistingObjectTag/" + k, v);
                        tags.put("aws:ResourceTag/" + k, v);
                    });
                }
                return Map.copyOf(tags);
            })
            .defaultIfEmpty(Map.copyOf(tags))
            .onErrorReturn(Map.copyOf(tags));
    }

    private boolean requiresExistingObjectTags(BucketSecurityMetadata meta) {
        if (meta.abacConfiguration() != null) {
            return true;
        }
        String bucketPolicy = meta.bucketPolicy();
        if (bucketPolicy != null && (bucketPolicy.contains("Tag") || bucketPolicy.contains("tag"))) {
            return true;
        }
        return authorizer.hasAnyTagConditionPolicies();
    }

    private static S3IamPolicyEngine.PolicyEvalContext withResourceTags(
            S3IamPolicyEngine.PolicyEvalContext base,
            Map<String, String> effectiveTags) {
        if (effectiveTags == null || effectiveTags.isEmpty()) {
            return base;
        }
        Map<String, List<String>> merged = new LinkedHashMap<>(base.conditionValues());
        effectiveTags.forEach((k, v) -> {
            if (k != null && v != null) {
                if (k.contains("/")) {
                    merged.putIfAbsent(k, List.of(v));
                } else {
                    merged.putIfAbsent("aws:resourcetag/" + k, List.of(v));
                    merged.putIfAbsent("s3:existingobjecttag/" + k, List.of(v));
                }
            }
        });
        return new S3IamPolicyEngine.PolicyEvalContext(
            base.principal(),
            base.accessKey(),
            base.principalArn(),
            base.accountId(),
            base.authenticated(),
            base.action(),
            base.bucket(),
            base.key(),
            base.bucketOwnerAccountId(),
            base.restrictPublicBuckets(),
            merged);
    }

    private Mono<BucketSecurityMetadata> loadBucketSecurityMetadata(
            ServerWebExchange exchange, String bucketName) {
        if (bucketService == null || bucketName == null || bucketName.isBlank()) {
            return Mono.just(BucketSecurityMetadata.EMPTY);
        }
        return resolveMemoizedBucket(exchange, bucketService, bucketName)
            .map(bucketOpt -> {
                if (bucketOpt.isEmpty()) {
                    return BucketSecurityMetadata.EMPTY;
                }
                Bucket bucket = bucketOpt.get();
                BucketConfig cfg = bucket.bucketConfig();
                if (cfg == null) {
                    return BucketSecurityMetadata.EMPTY;
                }
                String policy = cfg.getBucketPolicy().orElse(null);
                boolean restrictPublic = cfg.getPublicAccessBlockConfiguration()
                    .map(PublicAccessBlockConfiguration::restrictPublicBuckets)
                    .orElse(false);
                AbacConfiguration abac = cfg.getAbacConfiguration().orElse(null);
                Map<String, String> bucketTags = new LinkedHashMap<>();
                cfg.getBucketTaggingConfiguration().ifPresent(bt -> {
                    if (bt.tags() != null) {
                        bt.tags().forEach((k, v) -> {
                            bucketTags.put(k, v);
                            bucketTags.put("aws:ResourceTag/" + k, v);
                        });
                    }
                });
                if (policy == null && !restrictPublic && abac == null && bucketTags.isEmpty()) {
                    return BucketSecurityMetadata.EMPTY;
                }
                return new BucketSecurityMetadata(policy, restrictPublic, abac,
                    bucketTags.isEmpty() ? Map.of() : Map.copyOf(bucketTags));
            });
    }

    private record BucketSecurityMetadata(
            String bucketPolicy,
            boolean restrictPublicBuckets,
            AbacConfiguration abacConfiguration,
            Map<String, String> bucketTags) {
        static final BucketSecurityMetadata EMPTY = new BucketSecurityMetadata(null, false, null, Map.of());
    }

    private Mono<AuthorizationDecision> audit(String principal,
                                               S3SecurityAuthorizer.AuthorizationResult authorization) {
        if (authorization.allowed()) {
            return auditSink.recordAsync(new S3SecurityAuditSink.AuditEvent(
                    Instant.now(),
                    principal,
                    authorization.action(),
                    authorization.bucket(),
                    authorization.key(),
                    "allow",
                    "allowing-policy",
                    HttpStatus.OK.value()
                ))
                .thenReturn(new AuthorizationDecision(true));
        }
        return auditSink.recordAsync(new S3SecurityAuditSink.AuditEvent(
                Instant.now(),
                principal,
                authorization.action(),
                authorization.bucket(),
                authorization.key(),
                "deny",
                authorization.reason(),
                HttpStatus.FORBIDDEN.value()
            ))
            .thenReturn(new AuthorizationDecision(false));
    }
}
