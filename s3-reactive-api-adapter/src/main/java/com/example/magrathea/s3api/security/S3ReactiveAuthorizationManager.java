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
import java.util.ArrayList;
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
    private final com.example.magrathea.s3api.adapter.web.S3ObjectAclStore aclStore;
    private final List<HttpMessageReader<?>> messageReaders;

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes,
                                          ReactiveBucketService bucketService) {
        this(authorizer, auditSink, s3Routes, bucketService, null, null);
    }

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes,
                                          ReactiveBucketService bucketService,
                                          ReactiveObjectService objectService) {
        this(authorizer, auditSink, s3Routes, bucketService, objectService, null);
    }

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes,
                                          ReactiveBucketService bucketService,
                                          ReactiveObjectService objectService,
                                          com.example.magrathea.s3api.adapter.web.S3ObjectAclStore aclStore) {
        this.authorizer = authorizer;
        this.auditSink = auditSink;
        this.s3Routes = s3Routes;
        this.bucketService = bucketService;
        this.objectService = objectService;
        this.aclStore = aclStore;
        this.messageReaders = HandlerStrategies.withDefaults().messageReaders();
    }

    @Override
    public Mono<AuthorizationResult> authorize(Mono<Authentication> authentication,
                                                AuthorizationContext context) {
        var req = context.getExchange().getRequest();
        if (org.springframework.http.HttpMethod.POST.equals(req.getMethod())) {
            String p = req.getPath().pathWithinApplication().value();
            if ("/".equals(p)) {
                return Mono.just(new AuthorizationDecision(true));
            }
            String ct = req.getHeaders().getFirst("Content-Type");
            if (ct != null && ct.toLowerCase(java.util.Locale.ROOT).startsWith("multipart/form-data")) {
                String trimmed = p.startsWith("/") ? p.substring(1) : p;
                if (trimmed.endsWith("/")) {
                    trimmed = trimmed.substring(0, trimmed.length() - 1);
                }
                if (!trimmed.isEmpty() && trimmed.indexOf('/') < 0) {
                    return Mono.just(new AuthorizationDecision(true));
                }
            }
        }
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
                                                   S3RouteAuthorization.Resource rawResource) {
        String normalizedBucket = com.example.magrathea.s3api.adapter.web.S3AclSupport
            .normalizeTenantedBucketName(rawResource.bucket());
        String effectiveAction = rawResource.action();
        var qp = context.getExchange().getRequest().getQueryParams();
        if ("s3:DeleteObject".equals(effectiveAction)
                && qp.getFirst("versionId") != null && !qp.getFirst("versionId").isBlank()) {
            effectiveAction = "s3:DeleteObjectVersion";
        }
        S3RouteAuthorization.Resource resource =
            ((normalizedBucket != null && !normalizedBucket.equals(rawResource.bucket()))
                || !effectiveAction.equals(rawResource.action()))
            ? new S3RouteAuthorization.Resource(effectiveAction, normalizedBucket, rawResource.key())
            : rawResource;
        String principal = authToken.getName();
        boolean signed = authToken.isSignedPrincipal();
        if (signed) {
            if (principal != null && !principal.isBlank()) {
                context.getExchange().getAttributes().put("magrathea.s3.authPrincipal", principal);
            }
            if (authToken.principalArn() != null && !authToken.principalArn().isBlank()) {
                context.getExchange().getAttributes().put("magrathea.s3.authPrincipalArn", authToken.principalArn());
            }
        }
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
                        enrichWithStsAndTags(baseContext, authToken, effectiveTags);

                    // 1. Anonymous request path: never uses IAM AllowRules; allowed only by Bucket Policy or Public ACLs.
                    if (!signed) {
                        if ("s3:ListAllMyBuckets".equals(resource.action())) {
                            return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                resource.action(), resource.bucket(), resource.key()));
                        }
                        if (!meta.bucketExists()
                                && bucketRule == null
                                && resource.bucket() != null && !resource.bucket().isBlank()
                                && !"s3:CreateBucket".equals(resource.action())) {
                            return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                resource.action(), resource.bucket(), resource.key()));
                        }
                        if (expectedOwner != null && !expectedOwner.isBlank()) {
                            String recOwner = (aclStore != null && resource.bucket() != null && !resource.bucket().isBlank())
                                ? aclStore.findBucketOwner(resource.bucket()).orElse(null)
                                : null;
                            String recOwnerCanonical = recOwner != null
                                ? com.example.magrathea.s3api.adapter.web.S3AclSupport.canonicalIdFor(recOwner)
                                : null;
                            boolean ownerMatches = expectedOwner.equals(ownerAccount)
                                || expectedOwner.equals(recOwner)
                                || expectedOwner.equals(recOwnerCanonical);
                            if (!ownerMatches) {
                                return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "expected-owner-mismatch"));
                            }
                        }
                        if (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank()) {
                            S3IamPolicyEngine.PolicyDecision bpDecision =
                                S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), evalContext);
                            if (bpDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                                return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "bucket-policy-deny"));
                            }
                            if (bpDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                                return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                    resource.action(), resource.bucket(), resource.key()));
                            }
                        }
                        if (aclGrantsActionMarkingExchange(context.getExchange(), resource, null, false, meta.ignorePublicAcls())) {
                            return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                resource.action(), resource.bucket(), resource.key()));
                        }
                        if ("s3:GetObject".equals(resource.action())
                                && meta.bucketExists()
                                && objectService != null
                                && resource.key() != null && !resource.key().isBlank()
                                && hasAnonymousListBucketPermission(evalContext, meta)) {
                            return objectService.findByBucketAndKey(ObjectKey.of(resource.bucket(), resource.key()))
                                .flatMap(existing -> audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "anonymous-denied")))
                                .switchIfEmpty(Mono.defer(() -> audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                    resource.action(), resource.bucket(), resource.key()))));
                        }
                        String denyReason = (bucketRule != null
                            && bucketRule.isBlockPublicAcls()
                            && bucketRule.getPublicReadKeys().contains(resource.key()))
                            ? "public-access-block"
                            : "anonymous-denied";
                        return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                            resource.action(), resource.bucket(), resource.key(), denyReason));
                    }

                    // 2. Signed principal path
                    S3AwsQueryIdentityStore idStore = authorizer.identityStore();
                    S3AwsQueryIdentityStore.StsSessionMeta stsSession =
                        idStore != null ? idStore.findStsSession(authToken.accessKey()) : null;
                    boolean isAssumedRole = stsSession != null && stsSession.assumedRole();
                    boolean isDynamicUser = !isAssumedRole && idStore != null
                        && idStore.isDynamicIamUser(principal, authToken.principalArn(), authToken.accountId());

                    String recordedOwner = (aclStore != null && resource.bucket() != null && !resource.bucket().isBlank())
                        ? aclStore.findBucketOwner(resource.bucket()).orElse(null)
                        : null;
                    String recordedOwnerAccount = (recordedOwner != null && idStore != null)
                        ? idStore.resolveAccountIdForPrincipal(recordedOwner)
                        : null;

                    if (isAssumedRole || isDynamicUser) {
                        S3IamPolicyEngine.PolicyDecision bucketDecision = S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
                        if (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank()) {
                            bucketDecision = S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), evalContext);
                            if (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                                return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "bucket-policy-deny"));
                            }
                        }
                        S3IamPolicyEngine.PolicyDecision identityDecision =
                            authorizer.evaluateDynamicIdentityPolicies(evalContext);
                        if (identityDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                            return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                resource.action(), resource.bucket(), resource.key(), "explicit-deny"));
                        }

                        boolean allowed;
                        if (isAssumedRole) {
                            String sessPolicy = stsSession.sessionPolicyJson();
                            S3IamPolicyEngine.PolicyDecision sessionDecision = S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
                            if (sessPolicy != null && !sessPolicy.isBlank()) {
                                sessionDecision = S3IamPolicyEngine.evaluateIamPolicy(sessPolicy, evalContext);
                                if (sessionDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                                    return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                        resource.action(), resource.bucket(), resource.key(), "session-policy-deny"));
                                }
                            }
                            if (!meta.bucketExists()
                                    && !"s3:CreateBucket".equals(resource.action())
                                    && resource.bucket() != null && !resource.bucket().isBlank()) {
                                return audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                    resource.action(), resource.bucket(), resource.key()));
                            }
                            boolean directSessionArnAllow = bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                && S3IamPolicyEngine.bucketPolicyDirectlyNamesSessionArn(meta.bucketPolicy(), evalContext);
                            if (directSessionArnAllow) {
                                allowed = true;
                            } else {
                                boolean sessionOk = sessionDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
                                boolean crossAccount = recordedOwnerAccount != null && !recordedOwnerAccount.isBlank()
                                    && !recordedOwnerAccount.equals(stsSession.roleAccountId())
                                    && !"s3:CreateBucket".equals(resource.action());
                                if (crossAccount) {
                                    allowed = identityDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                        && sessionOk
                                        && (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                            || aclGrantsActionMarkingExchange(context.getExchange(), resource, principal, true, meta.ignorePublicAcls()));
                                } else {
                                    allowed = sessionOk
                                        && (identityDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                            || bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW);
                                }
                            }
                        } else {
                            // Dynamic IAM user
                            if ("s3:CreateBucket".equals(resource.action())
                                    || "s3:ListAllMyBuckets".equals(resource.action())) {
                                allowed = identityDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW;
                            } else {
                                boolean sameAcct = authToken.accountId() != null && !authToken.accountId().isBlank()
                                    && authToken.accountId().equals(recordedOwnerAccount);
                                if (sameAcct) {
                                    boolean directUserAllow = bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                        && S3IamPolicyEngine.bucketPolicyDirectlyNamesPrincipal(meta.bucketPolicy(), evalContext);
                                    allowed = identityDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                        || directUserAllow;
                                } else {
                                    allowed = identityDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                        && (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                            || aclGrantsActionMarkingExchange(context.getExchange(), resource, principal, true, meta.ignorePublicAcls()));
                                }
                            }
                        }

                        if (!allowed) {
                            if ("s3:GetObject".equals(resource.action())
                                    && meta.bucketExists()
                                    && objectService != null
                                    && resource.key() != null && !resource.key().isBlank()
                                    && hasListBucketPermission(evalContext, meta, principal, isAssumedRole, isDynamicUser)) {
                                return objectService.findByBucketAndKey(ObjectKey.of(resource.bucket(), resource.key()))
                                    .flatMap(existing -> audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                        resource.action(), resource.bucket(), resource.key(), "iam-access-denied")))
                                    .switchIfEmpty(Mono.defer(() -> audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                        resource.action(), resource.bucket(), resource.key()))));
                            }
                            return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                resource.action(), resource.bucket(), resource.key(), "iam-access-denied"));
                        }
                        if (isAssumedRole
                                && "s3:GetObject".equals(resource.action())
                                && meta.bucketExists()
                                && objectService != null
                                && resource.key() != null && !resource.key().isBlank()
                                && !hasListBucketPermission(evalContext, meta, principal, true, false)) {
                            return objectService.findByBucketAndKey(ObjectKey.of(resource.bucket(), resource.key()))
                                .flatMap(existing -> audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                    resource.action(), resource.bucket(), resource.key())))
                                .switchIfEmpty(Mono.defer(() -> audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "iam-access-denied"))));
                        }
                        String copySourceHeader = context.getExchange().getRequest().getHeaders()
                            .getFirst("x-amz-copy-source");
                        if (copySourceHeader != null && !copySourceHeader.isBlank()
                                && "s3:PutObject".equals(resource.action())) {
                            return verifyCopySourceReadAccess(authToken, context, copySourceHeader, props)
                                .flatMap(srcAllowed -> srcAllowed
                                    ? audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                        resource.action(), resource.bucket(), resource.key()))
                                    : audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                        "s3:GetObject", resource.bucket(), resource.key(), "copy-source-access-denied")));
                        }
                        return audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                            resource.action(), resource.bucket(), resource.key()));
                    }

                    S3SecurityAuthorizer.AuthorizationResult iamResult =
                        authorizer.authorize(evalContext, expectedOwner);

                    // Immediate terminal rejections: expected-owner failure or IAM explicit deny
                    if (!iamResult.allowed() && !"no-allowing-policy".equals(iamResult.reason())) {
                        return audit(principal, iamResult);
                    }

                    // Evaluate S3 Bucket Policy (Explicit Deny always wins, except root self-lockout on bucket policy ops)
                    S3IamPolicyEngine.PolicyDecision bucketDecision = S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
                    if (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank()) {
                        bucketDecision = S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), evalContext);
                        if (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                            boolean rootSelfPolicyExempt = idStore != null
                                && idStore.isRootUser(authToken.principalArn())
                                && authToken.accountId() != null && !authToken.accountId().isBlank()
                                && authToken.accountId().equals(recordedOwnerAccount)
                                && ("s3:GetBucketPolicy".equals(resource.action())
                                    || "s3:PutBucketPolicy".equals(resource.action())
                                    || "s3:DeleteBucketPolicy".equals(resource.action()))
                                && (aclStore == null || !aclStore.isConfirmRemoveSelfBucketAccess(resource.bucket()));
                            if (!rootSelfPolicyExempt) {
                                return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "bucket-policy-deny"));
                            }
                            bucketDecision = S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
                        }
                    }

                    boolean isBucketOwner = "s3:CreateBucket".equals(resource.action())
                        || recordedOwner == null
                        || recordedOwner.equals(principal)
                        || (authToken.accountId() != null && !authToken.accountId().isBlank()
                            && authToken.accountId().equals(recordedOwnerAccount));
                    if (isBucketOwner
                            && !meta.bucketOwnerEnforced()
                            && ("s3:GetObjectAcl".equals(resource.action()) || "s3:PutObjectAcl".equals(resource.action()))
                            && resource.key() != null && !resource.key().isBlank()
                            && aclStore != null) {
                        var objAclOpt = aclStore.findAclPolicy(resource.bucket(), resource.key());
                        if (objAclOpt.isPresent() && objAclOpt.get().owner() != null) {
                            String callerCanon = com.example.magrathea.s3api.adapter.web.S3AclSupport.canonicalIdFor(principal);
                            if (!callerCanon.equals(objAclOpt.get().owner().id())) {
                                isBucketOwner = false;
                            }
                        }
                    }

                    // Secondary check for s3:BypassGovernanceRetention when requested
                    String bypassHeader = context.getExchange().getRequest().getHeaders()
                        .getFirst("x-amz-bypass-governance-retention");
                    if ("true".equalsIgnoreCase(bypassHeader)
                            && ("s3:PutObjectRetention".equals(resource.action())
                                || "s3:DeleteObject".equals(resource.action())
                                || "s3:DeleteObjectVersion".equals(resource.action()))) {
                        S3IamPolicyEngine.PolicyEvalContext bypassCtx = withAction(evalContext, "s3:BypassGovernanceRetention");
                        S3IamPolicyEngine.PolicyDecision bypassBp = (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank())
                            ? S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), bypassCtx)
                            : S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
                        if (bypassBp == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                            return audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                "s3:BypassGovernanceRetention", resource.bucket(), resource.key(), "bucket-policy-deny"));
                        }
                        if (!isBucketOwner
                                && bypassBp != S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                && !authorizer.hasExplicitNonWildcardAllow(bypassCtx)) {
                            return audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                "s3:BypassGovernanceRetention", resource.bucket(), resource.key(), "bypass-governance-denied"));
                        }
                    }

                    boolean destinationAllowed;
                    if (bucketDecision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                        destinationAllowed = true;
                    } else if (isBucketOwner) {
                        destinationAllowed = iamResult.allowed()
                            || (meta.abacConfiguration() != null
                                && meta.abacConfiguration().grantsAccess(
                                    principal,
                                    authToken.principalArn(),
                                    resource.action(),
                                    resource.bucket(),
                                    resource.key(),
                                    effectiveTags));
                    } else {
                        destinationAllowed = authorizer.hasExplicitNonWildcardAllow(evalContext)
                            || (meta.abacConfiguration() != null
                                && meta.abacConfiguration().grantsAccess(
                                    principal,
                                    authToken.principalArn(),
                                    resource.action(),
                                    resource.bucket(),
                                    resource.key(),
                                    effectiveTags))
                            || aclGrantsActionMarkingExchange(context.getExchange(), resource, principal, true, meta.ignorePublicAcls());
                    }

                    if (!destinationAllowed) {
                        // S3 semantics: if caller has s3:ListBucket on the bucket and the target object does not exist,
                        // allow the request to reach the handler so it returns 404 NoSuchKey instead of 403 AccessDenied.
                        if ("s3:GetObject".equals(resource.action())
                                && meta.bucketExists()
                                && objectService != null
                                && resource.key() != null && !resource.key().isBlank()
                                && hasListBucketPermission(evalContext, meta, principal, false, false)) {
                            return objectService.findByBucketAndKey(ObjectKey.of(resource.bucket(), resource.key()))
                                .flatMap(existing -> audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    resource.action(), resource.bucket(), resource.key(), "bucket-owner-mismatch")))
                                .switchIfEmpty(Mono.defer(() -> audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                    resource.action(), resource.bucket(), resource.key()))));
                        }
                        return audit(context.getExchange(), principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                            resource.action(), resource.bucket(), resource.key(),
                            !iamResult.allowed() ? iamResult.reason() : "bucket-owner-mismatch"));
                    }

                    // Secondary check for CopyObject / UploadPartCopy source bucket read permission
                    String copySourceHeader = context.getExchange().getRequest().getHeaders()
                        .getFirst("x-amz-copy-source");
                    if (copySourceHeader != null && !copySourceHeader.isBlank()
                            && "s3:PutObject".equals(resource.action())) {
                        return verifyCopySourceReadAccess(authToken, context, copySourceHeader, props)
                            .flatMap(srcAllowed -> srcAllowed
                                ? audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                                    resource.action(), resource.bucket(), resource.key()))
                                : audit(principal, S3SecurityAuthorizer.AuthorizationResult.denied(
                                    "s3:GetObject", resource.bucket(), resource.key(), "copy-source-access-denied")));
                    }

                    return audit(principal, S3SecurityAuthorizer.AuthorizationResult.allowed(
                        resource.action(), resource.bucket(), resource.key()));
                }));
    }

    private boolean hasAnonymousListBucketPermission(
            S3IamPolicyEngine.PolicyEvalContext baseCtx,
            BucketSecurityMetadata meta) {
        Map<String, List<String>> listConds = new LinkedHashMap<>(baseCtx.conditionValues());
        if (baseCtx.key() != null && !baseCtx.key().isEmpty()) {
            listConds.put("s3:prefix", List.of(baseCtx.key()));
        }
        S3IamPolicyEngine.PolicyEvalContext listCtx = new S3IamPolicyEngine.PolicyEvalContext(
            baseCtx.principal(),
            baseCtx.accessKey(),
            baseCtx.principalArn(),
            baseCtx.accountId(),
            false,
            "s3:ListBucket",
            baseCtx.bucket(),
            "",
            baseCtx.bucketOwnerAccountId(),
            baseCtx.restrictPublicBuckets(),
            listConds);
        if (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank()) {
            S3IamPolicyEngine.PolicyDecision d = S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), listCtx);
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                return false;
            }
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                return true;
            }
        }
        return aclGrantsAction(
            new S3RouteAuthorization.Resource("s3:ListBucket", baseCtx.bucket(), ""),
            null, false, meta.ignorePublicAcls());
    }

    private boolean hasListBucketPermission(
            S3IamPolicyEngine.PolicyEvalContext baseCtx,
            BucketSecurityMetadata meta,
            String principal,
            boolean isAssumedRole,
            boolean isDynamicUser) {
        Map<String, List<String>> listConds = new LinkedHashMap<>(baseCtx.conditionValues());
        if (baseCtx.key() != null && !baseCtx.key().isEmpty()) {
            listConds.put("s3:prefix", List.of(baseCtx.key()));
        }
        S3IamPolicyEngine.PolicyEvalContext listCtx = new S3IamPolicyEngine.PolicyEvalContext(
            baseCtx.principal(),
            baseCtx.accessKey(),
            baseCtx.principalArn(),
            baseCtx.accountId(),
            baseCtx.authenticated(),
            "s3:ListBucket",
            baseCtx.bucket(),
            "",
            baseCtx.bucketOwnerAccountId(),
            baseCtx.restrictPublicBuckets(),
            listConds);
        if (isAssumedRole || isDynamicUser) {
            if (authorizer.evaluateDynamicIdentityPolicies(listCtx) == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                return true;
            }
        }
        if (meta.bucketPolicy() != null && !meta.bucketPolicy().isBlank()) {
            S3IamPolicyEngine.PolicyDecision d = S3IamPolicyEngine.evaluateBucketPolicy(meta.bucketPolicy(), listCtx);
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                return false;
            }
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                return true;
            }
        }
        return aclGrantsAction(
            new S3RouteAuthorization.Resource("s3:ListBucket", baseCtx.bucket(), ""),
            principal, true, meta.ignorePublicAcls());
    }

    private Mono<Boolean> verifyCopySourceReadAccess(
            S3AuthenticationToken authToken,
            AuthorizationContext context,
            String copySourceHeader,
            S3SecurityProperties props) {
        String raw = copySourceHeader.trim();
        if (raw.startsWith("/")) {
            raw = raw.substring(1);
        }
        int qIdx = raw.indexOf('?');
        if (qIdx >= 0) {
            raw = raw.substring(0, qIdx);
        }
        int slash = raw.indexOf('/');
        if (slash <= 0 || slash == raw.length() - 1) {
            return Mono.just(true); // Let handler return 400 InvalidArgument
        }
        String srcBucket = com.example.magrathea.s3api.adapter.web.S3AclSupport
            .normalizeTenantedBucketName(URLDecoder.decode(raw.substring(0, slash), StandardCharsets.UTF_8));
        String srcKey = URLDecoder.decode(raw.substring(slash + 1), StandardCharsets.UTF_8);
        String principal = authToken.getName();
        String srcOwner = aclStore != null ? aclStore.findBucketOwner(srcBucket).orElse(null) : null;
        if (srcOwner == null || srcOwner.equals(principal)) {
            return Mono.just(true);
        }
        return loadBucketSecurityMetadata(null, srcBucket)
            .map(srcMeta -> {
                S3RouteAuthorization.Resource srcRes =
                    new S3RouteAuthorization.Resource("s3:GetObject", srcBucket, srcKey);
                S3IamPolicyEngine.PolicyEvalContext baseSrcCtx =
                    S3IamPolicyEngine.PolicyEvalContext.fromExchange(
                        authToken, srcRes, context.getExchange(), null,
                        srcMeta.restrictPublicBuckets(), props.isTrustForwardedFor(), Instant.now());
                S3IamPolicyEngine.PolicyEvalContext srcCtx =
                    enrichWithStsAndTags(baseSrcCtx, authToken, srcMeta.bucketTags());
                if (srcMeta.bucketPolicy() != null && !srcMeta.bucketPolicy().isBlank()) {
                    S3IamPolicyEngine.PolicyDecision d =
                        S3IamPolicyEngine.evaluateBucketPolicy(srcMeta.bucketPolicy(), srcCtx);
                    if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                        return false;
                    }
                    if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                        return true;
                    }
                }
                if (authorizer.hasExplicitNonWildcardAllow(srcCtx)) {
                    return true;
                }
                return aclGrantsAction(srcRes, principal, true, srcMeta.ignorePublicAcls());
            });
    }

    private boolean aclGrantsActionMarkingExchange(
            ServerWebExchange exchange,
            S3RouteAuthorization.Resource resource,
            String principal,
            boolean authenticated,
            boolean ignorePublicAcls) {
        boolean granted = aclGrantsAction(resource, principal, authenticated, ignorePublicAcls);
        if (granted && exchange != null) {
            exchange.getAttributes().put(
                com.example.magrathea.s3api.adapter.web.S3ServerAccessLogRolloverService.ACL_REQUIRED_ATTR,
                Boolean.TRUE);
        }
        return granted;
    }

    private boolean aclGrantsAction(
            S3RouteAuthorization.Resource resource,
            String principal,
            boolean authenticated,
            boolean ignorePublicAcls) {
        if (aclStore == null || resource.bucket() == null || resource.bucket().isBlank()) {
            return false;
        }
        String action = resource.action();
        String requiredPerm = switch (action) {
            case "s3:GetObject", "s3:GetObjectVersion", "s3:GetObjectTagging",
                 "s3:ListBucket", "s3:ListBucketVersions", "s3:ListBucketMultipartUploads" -> "READ";
            case "s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion",
                 "s3:AbortMultipartUpload" -> "WRITE";
            case "s3:GetBucketAcl", "s3:GetObjectAcl" -> "READ_ACP";
            case "s3:PutBucketAcl", "s3:PutObjectAcl" -> "WRITE_ACP";
            default -> null;
        };
        if (requiredPerm == null) {
            return false;
        }
        boolean isObjectAclOp = ("s3:GetObject".equals(action)
            || "s3:GetObjectVersion".equals(action)
            || "s3:GetObjectTagging".equals(action)
            || "s3:GetObjectAcl".equals(action)
            || "s3:PutObjectAcl".equals(action))
            && resource.key() != null && !resource.key().isBlank();
        if (isObjectAclOp) {
            var objAclOpt = aclStore.findAclPolicy(resource.bucket(), resource.key());
            if (objAclOpt.isPresent()) {
                return com.example.magrathea.s3api.adapter.web.S3AclSupport.grantsPermission(
                    objAclOpt.get(), principal, authenticated, ignorePublicAcls, requiredPerm, "FULL_CONTROL");
            }
            return false;
        }
        var bucketAclOpt = aclStore.findAclPolicy(resource.bucket(), "__magrathea_bucket_acl__");
        return bucketAclOpt.isPresent()
            && com.example.magrathea.s3api.adapter.web.S3AclSupport.grantsPermission(
                bucketAclOpt.get(), principal, authenticated, ignorePublicAcls, requiredPerm, "FULL_CONTROL");
    }

    private static S3IamPolicyEngine.PolicyEvalContext withAction(
            S3IamPolicyEngine.PolicyEvalContext base, String action) {
        return withActionAndKey(base, action, base.key());
    }

    private static S3IamPolicyEngine.PolicyEvalContext withActionAndKey(
            S3IamPolicyEngine.PolicyEvalContext base, String action, String key) {
        return new S3IamPolicyEngine.PolicyEvalContext(
            base.principal(),
            base.accessKey(),
            base.principalArn(),
            base.accountId(),
            base.authenticated(),
            action,
            base.bucket(),
            key,
            base.bucketOwnerAccountId(),
            base.restrictPublicBuckets(),
            base.conditionValues());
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

    private S3IamPolicyEngine.PolicyEvalContext enrichWithStsAndTags(
            S3IamPolicyEngine.PolicyEvalContext base,
            S3AuthenticationToken authToken,
            Map<String, String> effectiveTags) {
        Map<String, List<String>> merged = new LinkedHashMap<>(base.conditionValues());
        S3AwsQueryIdentityStore idStore = authorizer.identityStore();
        S3AwsQueryIdentityStore.StsSessionMeta stsSession =
            (idStore != null && authToken != null) ? idStore.findStsSession(authToken.accessKey()) : null;
        boolean isSts = stsSession != null
            || (authToken != null && authToken.accessKey() != null && authToken.accessKey().startsWith("ASIA"));
        merged.put("sts:authentication", List.of(Boolean.toString(isSts)));
        if (stsSession != null) {
            if (stsSession.roleArn() != null && !stsSession.roleArn().isBlank()) {
                merged.put("magrathea:assumedrolearn", List.of(stsSession.roleArn()));
            }
            if (stsSession.principalTags() != null && !stsSession.principalTags().isEmpty()) {
                List<String> tagKeys = new ArrayList<>();
                stsSession.principalTags().forEach((k, vals) -> {
                    if (k != null && !k.isBlank() && vals != null && !vals.isEmpty()) {
                        tagKeys.add(k);
                        merged.put("aws:principaltag/" + k.toLowerCase(java.util.Locale.ROOT), List.copyOf(vals));
                    }
                });
                if (!tagKeys.isEmpty()) {
                    merged.put("aws:tagkeys", List.copyOf(tagKeys));
                }
            }
        }
        if (effectiveTags != null && !effectiveTags.isEmpty()) {
            effectiveTags.forEach((k, v) -> {
                if (k != null && v != null) {
                    String lowerKey = k.toLowerCase(java.util.Locale.ROOT);
                    if (lowerKey.contains("/")) {
                        merged.putIfAbsent(lowerKey, List.of(v));
                    } else {
                        merged.putIfAbsent("aws:resourcetag/" + lowerKey, List.of(v));
                        merged.putIfAbsent("s3:resourcetag/" + lowerKey, List.of(v));
                        merged.putIfAbsent("s3:existingobjecttag/" + lowerKey, List.of(v));
                    }
                }
            });
        }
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
                    return new BucketSecurityMetadata(null, false, false, true, false, null, Map.of());
                }
                String policy = cfg.getBucketPolicy().orElse(null);
                var pabOpt = cfg.getPublicAccessBlockConfiguration();
                boolean restrictPublic = pabOpt
                    .map(PublicAccessBlockConfiguration::restrictPublicBuckets)
                    .orElse(false);
                boolean ignorePublicAcls = pabOpt
                    .map(PublicAccessBlockConfiguration::ignorePublicAcls)
                    .orElse(false);
                boolean ownerEnforced = cfg.getOwnershipControls()
                    .map(oc -> "BucketOwnerEnforced".equalsIgnoreCase(oc.ownership()))
                    .orElse(false);
                AbacConfiguration abac = cfg.getAbacConfiguration().orElse(null);
                Map<String, String> bucketTags = new LinkedHashMap<>();
                cfg.getBucketTaggingConfiguration().ifPresent(bt -> {
                    if (bt.tags() != null) {
                        bt.tags().forEach((k, v) -> {
                            bucketTags.put(k, v);
                            bucketTags.put("aws:ResourceTag/" + k, v);
                            bucketTags.put("s3:ResourceTag/" + k, v);
                        });
                    }
                });
                return new BucketSecurityMetadata(policy, restrictPublic, ignorePublicAcls, true, ownerEnforced, abac,
                    bucketTags.isEmpty() ? Map.of() : Map.copyOf(bucketTags));
            });
    }

    private record BucketSecurityMetadata(
            String bucketPolicy,
            boolean restrictPublicBuckets,
            boolean ignorePublicAcls,
            boolean bucketExists,
            boolean bucketOwnerEnforced,
            AbacConfiguration abacConfiguration,
            Map<String, String> bucketTags) {
        static final BucketSecurityMetadata EMPTY =
            new BucketSecurityMetadata(null, false, false, false, false, null, Map.of());
    }

    private Mono<AuthorizationDecision> audit(String principal,
                                               S3SecurityAuthorizer.AuthorizationResult authorization) {
        return audit(null, principal, authorization);
    }

    private Mono<AuthorizationDecision> audit(ServerWebExchange exchange,
                                               String principal,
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
        Mono<Void> accessLogDenied = Mono.empty();
        if (exchange != null && bucketService != null && objectService != null
                && authorization.bucket() != null && !authorization.bucket().isBlank()) {
            String op = accessLogOperationForDenied(exchange, authorization);
            String objKey = (authorization.key() != null && !authorization.key().isBlank())
                ? authorization.key() : null;
            accessLogDenied = resolveMemoizedBucket(exchange, bucketService, authorization.bucket())
                .flatMap(opt -> opt.map(b -> com.example.magrathea.s3api.adapter.web.S3ServerAccessLogRolloverService.record(
                        b, op, exchange, objKey, 403, "AccessDenied",
                        0L, -1L, null, bucketService, objectService, aclStore))
                    .orElseGet(Mono::empty))
                .onErrorResume(ignored -> Mono.empty());
        }
        return accessLogDenied.then(auditSink.recordAsync(new S3SecurityAuditSink.AuditEvent(
                Instant.now(),
                principal,
                authorization.action(),
                authorization.bucket(),
                authorization.key(),
                "deny",
                authorization.reason(),
                HttpStatus.FORBIDDEN.value()
            )))
            .thenReturn(new AuthorizationDecision(false));
    }

    private static String accessLogOperationForDenied(
            ServerWebExchange exchange,
            S3SecurityAuthorizer.AuthorizationResult auth) {
        String method = exchange.getRequest().getMethod() != null
            ? exchange.getRequest().getMethod().name() : "GET";
        boolean hasKey = auth.key() != null && !auth.key().isBlank();
        var qp = exchange.getRequest().getQueryParams();
        if (hasKey) {
            if ("PUT".equals(method)) {
                return qp.containsKey("partNumber") ? "REST.PUT.PART" : "REST.PUT.OBJECT";
            }
            if ("GET".equals(method)) {
                return "REST.GET.OBJECT";
            }
            if ("HEAD".equals(method)) {
                return "REST.HEAD.OBJECT";
            }
            if ("DELETE".equals(method)) {
                return "REST.DELETE.OBJECT";
            }
            if ("POST".equals(method)) {
                return "REST.POST.UPLOAD";
            }
        }
        if ("POST".equals(method) && qp.containsKey("delete")) {
            return "REST.POST.DELETE_MULTI_OBJECT";
        }
        return "REST." + method + ".BUCKET";
    }
}
