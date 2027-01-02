package com.example.magrathea.s3api.security;

import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import reactor.core.publisher.Mono;
import works.magrathea.contracts.ServiceAuthority;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.AuthorizationDecision;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.ports.AuthorizationDecisionPort;
import works.magrathea.security.ports.SecurityAuditEvent;
import works.magrathea.security.ports.SecurityAuditPort;
import works.magrathea.security.ports.TokenRevocationPort;

/**
 * Shared application-layer authorization entry point for Magrathea Object Storage (G04, D05, D17).
 *
 * <p>Converges all Object Store ingress channels — S3 SigV4 HTTP, future WebDAV (G10), future
 * Samba VFS gRPC gateway (G11), federated/workload callers, and direct application calls — onto
 * the single product-owned {@link S3SecurityAuthorizer} so alternate ingresses can never bypass
 * bucket/key allow/deny policies or produce persistent side effects on denial.</p>
 */
public final class ObjectStoreApplicationAuthorizer
        implements AuthorizationDecisionPort<ObjectStoreApplicationAuthorizer.Target, String> {

    public static final String S3_PRINCIPAL_ATTRIBUTE = "s3.principal";

    private final S3SecurityAuthorizer s3Authorizer;
    private final TokenRevocationPort revocationPort;
    private final SecurityAuditPort auditPort;
    private final boolean developerProfileEnabled;
    private final Clock clock;
    private final ReactiveBucketService bucketService;

    public ObjectStoreApplicationAuthorizer(
            S3SecurityAuthorizer s3Authorizer,
            TokenRevocationPort revocationPort,
            SecurityAuditPort auditPort,
            boolean developerProfileEnabled,
            Clock clock) {
        this(s3Authorizer, revocationPort, auditPort, developerProfileEnabled, clock, null);
    }

    public ObjectStoreApplicationAuthorizer(
            S3SecurityAuthorizer s3Authorizer,
            TokenRevocationPort revocationPort,
            SecurityAuditPort auditPort,
            boolean developerProfileEnabled,
            Clock clock,
            ReactiveBucketService bucketService) {
        this.s3Authorizer = Objects.requireNonNull(s3Authorizer, "s3Authorizer must not be null");
        this.revocationPort = Objects.requireNonNull(revocationPort, "revocationPort must not be null");
        this.auditPort = Objects.requireNonNull(auditPort, "auditPort must not be null");
        this.developerProfileEnabled = developerProfileEnabled;
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.bucketService = bucketService;
    }

    public ObjectStoreApplicationAuthorizer(
            S3SecurityAuthorizer s3Authorizer,
            boolean developerProfileEnabled) {
        this(
                s3Authorizer,
                TokenRevocationPort.noneRevoked(),
                SecurityAuditPort.noOp(),
                developerProfileEnabled,
                Clock.systemUTC());
    }

    @Override
    public Mono<AuthorizationDecision> evaluate(
            AuthenticatedIdentity identity,
            Target target,
            String action) {
        Instant now = clock.instant();
        if (identity == null) {
            return recordAndReturn(null, AuthorizationDecision.deny(
                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                    "AUTHENTICATION_REQUIRED",
                    now));
        }
        Objects.requireNonNull(target, "target must not be null");
        if (action == null || action.isBlank()) {
            return recordAndReturn(identity, AuthorizationDecision.deny(
                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                    "INVALID_ACTION",
                    now));
        }
        if (identity.provenance() == IdentityProvenance.DEVELOPER_PROFILE) {
            if (!developerProfileEnabled) {
                return recordAndReturn(identity, AuthorizationDecision.deny(
                        ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                        "DEVELOPER_PROFILE_DISABLED",
                        now));
            }
            return recordAndReturn(identity, AuthorizationDecision.allow(
                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                    "DEVELOPER_PROFILE_ALLOWED:" + target.ingressChannel(),
                    now));
        }
        String revocationIssuer = identity.federatedSubject()
                .map(fs -> fs.issuer())
                .orElse(ServiceAuthority.OBJECT_STORAGE.canonicalServiceName());
        String tokenOrPrincipalId = identity.attributes()
                .getOrDefault("token.id", identity.principalId().value());

        return revocationPort.isRevoked(revocationIssuer, tokenOrPrincipalId)
                .flatMap(revoked -> {
                    if (Boolean.TRUE.equals(revoked)) {
                        return recordAndReturn(identity, AuthorizationDecision.deny(
                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                "IDENTITY_REVOKED",
                                now));
                    }
                    if (identity.provenance() == IdentityProvenance.DELEGATED_GATEWAY
                            && identity.delegationContext().isEmpty()) {
                        return recordAndReturn(identity, AuthorizationDecision.deny(
                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                "DELEGATION_CONTEXT_MISSING",
                                now));
                    }
                    String s3Principal = resolveS3Principal(identity);
                    S3SecurityAuthorizer.AuthorizationResult result = s3Authorizer.authorize(
                            s3Principal,
                            new S3RouteAuthorization.Resource(action, target.bucket(), target.key()),
                            target.expectedOwner());
                    if (bucketService != null && !target.bucket().isBlank()) {
                        return bucketService.findByName(target.bucket())
                                .map(bucket -> {
                                    String policyJson = bucket.bucketConfig() == null
                                            ? null
                                            : bucket.bucketConfig().getBucketPolicy().orElse(null);
                                    if (policyJson == null || policyJson.isBlank()) {
                                        return Optional.<S3IamPolicyEngine.PolicyDecision>empty();
                                    }
                                    var evalCtx = S3IamPolicyEngine.PolicyEvalContext.minimal(
                                            s3Principal, action, target.bucket(), target.key());
                                    return Optional.of(S3IamPolicyEngine.evaluateBucketPolicy(policyJson, evalCtx));
                                })
                                .defaultIfEmpty(Optional.empty())
                                .flatMap(bpOpt -> {
                                    if (bpOpt.isPresent()
                                            && bpOpt.get() == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                                        return recordAndReturn(identity, AuthorizationDecision.deny(
                                                ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                                "BUCKET_POLICY_EXPLICIT_DENY",
                                                now));
                                    }
                                    boolean allowed = result.allowed()
                                            || (bpOpt.isPresent()
                                                && bpOpt.get() == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
                                                && "no-allowing-policy".equals(result.reason()));
                                    AuthorizationDecision decision = allowed
                                            ? AuthorizationDecision.allow(
                                                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                                    "S3_POLICY_ALLOWED:" + target.ingressChannel(),
                                                    now)
                                            : AuthorizationDecision.deny(
                                                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                                    "S3_POLICY_DENIED:" + result.reason(),
                                                    now);
                                    return recordAndReturn(identity, decision);
                                });
                    }
                    AuthorizationDecision decision = result.allowed()
                            ? AuthorizationDecision.allow(
                                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                    "S3_POLICY_ALLOWED:" + target.ingressChannel(),
                                    now)
                            : AuthorizationDecision.deny(
                                    ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                                    "S3_POLICY_DENIED:" + result.reason(),
                                    now);
                    return recordAndReturn(identity, decision);
                });
    }

    /**
     * Guards a state-mutating operation so denied callers never execute persistent writes.
     */
    public <T> Mono<T> guardOperation(
            AuthenticatedIdentity identity,
            Target target,
            String action,
            Supplier<Mono<T>> guardedAction) {
        Objects.requireNonNull(guardedAction, "guardedAction must not be null");
        return evaluate(identity, target, action)
                .flatMap(decision -> {
                    if (!decision.isAllowed()) {
                        return Mono.error(new ObjectStoreAuthorizationDeniedException(decision));
                    }
                    return guardedAction.get();
                });
    }

    private Mono<AuthorizationDecision> recordAndReturn(
            AuthenticatedIdentity identity,
            AuthorizationDecision decision) {
        return auditPort.record(new SecurityAuditEvent(
                        SecurityAuditEvent.EventKind.AUTHORIZATION_EVALUATED,
                        ServiceAuthority.OBJECT_STORAGE.canonicalServiceName(),
                        Optional.ofNullable(identity).map(AuthenticatedIdentity::principalId),
                        Optional.ofNullable(identity).map(AuthenticatedIdentity::provenance),
                        Optional.of(decision.outcome()),
                        decision.reasonCode(),
                        decision.evaluatedAt()))
                .thenReturn(decision);
    }

    private static String resolveS3Principal(AuthenticatedIdentity identity) {
        String explicit = identity.attributes().get(S3_PRINCIPAL_ATTRIBUTE);
        if (explicit != null && !explicit.isBlank()) {
            return explicit;
        }
        return identity.principalId().value();
    }

    public record Target(String bucket, String key, String expectedOwner, String ingressChannel) {
        public Target {
            bucket = bucket == null ? "" : bucket;
            key = key == null ? "" : key;
            ingressChannel = (ingressChannel == null || ingressChannel.isBlank()) ? "s3-http" : ingressChannel;
        }
    }

    public static final class ObjectStoreAuthorizationDeniedException extends RuntimeException {
        private final AuthorizationDecision decision;

        public ObjectStoreAuthorizationDeniedException(AuthorizationDecision decision) {
            super("Object Store operation denied: " + decision.reasonCode());
            this.decision = Objects.requireNonNull(decision, "decision must not be null");
        }

        public AuthorizationDecision decision() {
            return decision;
        }
    }
}
