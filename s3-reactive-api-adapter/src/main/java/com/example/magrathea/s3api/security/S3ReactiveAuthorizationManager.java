package com.example.magrathea.s3api.security;

import com.example.magrathea.objectstore.domain.valueobject.BucketConfig;
import com.example.magrathea.objectstore.domain.valueobject.PublicAccessBlockConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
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
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;

/** Authorizes the exact handler selected by the sole S3 RouterFunction. */
public final class S3ReactiveAuthorizationManager
        implements ReactiveAuthorizationManager<AuthorizationContext> {

    private final S3SecurityAuthorizer authorizer;
    private final S3SecurityAuditSink auditSink;
    private final RouterFunction<ServerResponse> s3Routes;
    private final ReactiveBucketService bucketService;
    private final List<HttpMessageReader<?>> messageReaders;

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes,
                                          ReactiveBucketService bucketService) {
        this.authorizer = authorizer;
        this.auditSink = auditSink;
        this.s3Routes = s3Routes;
        this.bucketService = bucketService;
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

        return loadBucketSecurityMetadata(resource.bucket())
            .flatMap(meta -> {
                S3IamPolicyEngine.PolicyEvalContext evalContext =
                    S3IamPolicyEngine.PolicyEvalContext.fromExchange(
                        authToken,
                        resource,
                        context.getExchange(),
                        ownerAccount,
                        meta.restrictPublicBuckets(),
                        props.isTrustForwardedFor(),
                        Instant.now());

                S3SecurityAuthorizer.AuthorizationResult iamResult =
                    authorizer.authorize(evalContext, expectedOwner);

                // Immediate terminal rejections: expected-owner failure or IAM explicit deny
                if (!iamResult.allowed() && !"no-allowing-policy".equals(iamResult.reason())) {
                    return audit(principal, iamResult);
                }

                // Evaluate S3 Bucket Policy (Explicit Deny > IAM Allow || Bucket Policy Allow > Implicit Deny)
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

                return audit(principal, iamResult);
            });
    }

    private Mono<BucketSecurityMetadata> loadBucketSecurityMetadata(String bucketName) {
        if (bucketService == null || bucketName == null || bucketName.isBlank()) {
            return Mono.just(BucketSecurityMetadata.EMPTY);
        }
        return bucketService.findByName(bucketName)
            .map(bucket -> {
                BucketConfig cfg = bucket.bucketConfig();
                if (cfg == null) {
                    return BucketSecurityMetadata.EMPTY;
                }
                String policy = cfg.getBucketPolicy().orElse(null);
                boolean restrictPublic = cfg.getPublicAccessBlockConfiguration()
                    .map(PublicAccessBlockConfiguration::restrictPublicBuckets)
                    .orElse(false);
                return new BucketSecurityMetadata(policy, restrictPublic);
            })
            .defaultIfEmpty(BucketSecurityMetadata.EMPTY);
    }

    private record BucketSecurityMetadata(String bucketPolicy, boolean restrictPublicBuckets) {
        static final BucketSecurityMetadata EMPTY = new BucketSecurityMetadata(null, false);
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
