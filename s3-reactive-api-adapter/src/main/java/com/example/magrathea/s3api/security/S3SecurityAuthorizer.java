package com.example.magrathea.s3api.security;

import org.springframework.http.HttpMethod;
import org.springframework.http.server.reactive.ServerHttpRequest;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

public final class S3SecurityAuthorizer {

    private final S3SecurityProperties properties;
    private final DurableS3SecurityPolicyStore policyStore;
    private volatile S3AwsQueryIdentityStore identityStore;

    public S3SecurityAuthorizer(S3SecurityProperties properties) {
        this(properties, properties.getPolicyFile() == null || properties.getPolicyFile().isBlank()
            ? null
            : new DurableS3SecurityPolicyStore(Path.of(properties.getPolicyFile())));
    }

    public S3SecurityAuthorizer(S3SecurityProperties properties, DurableS3SecurityPolicyStore policyStore) {
        this.properties = properties;
        this.policyStore = policyStore;
    }

    public void setIdentityStore(S3AwsQueryIdentityStore identityStore) {
        this.identityStore = identityStore;
    }

    public S3AwsQueryIdentityStore identityStore() {
        return identityStore;
    }

    public S3IamPolicyEngine.PolicyDecision evaluateDynamicIdentityPolicies(S3IamPolicyEngine.PolicyEvalContext ctx) {
        S3AwsQueryIdentityStore store = this.identityStore;
        if (store == null) {
            return S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
        }
        boolean allowed = false;
        for (String policy : store.identityPoliciesForCaller(
                ctx.accessKey(), ctx.principal(), ctx.principalArn(), ctx.accountId())) {
            S3IamPolicyEngine.PolicyDecision d = S3IamPolicyEngine.evaluateIamPolicy(policy, ctx);
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                return S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY;
            }
            if (d == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                allowed = true;
            }
        }
        return allowed
            ? S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW
            : S3IamPolicyEngine.PolicyDecision.IMPLICIT_DENY;
    }

    public S3SecurityProperties properties() {
        return properties;
    }

    public DurableS3SecurityPolicyStore policyStore() {
        return policyStore;
    }

    public boolean hasExplicitNonWildcardAllow(S3IamPolicyEngine.PolicyEvalContext ctx) {
        for (String jsonPolicy : applicablePrincipalPolicies(ctx)) {
            if (S3IamPolicyEngine.evaluateIamPolicy(jsonPolicy, ctx) == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                return true;
            }
        }
        String principal = ctx.principal();
        String action = ctx.action();
        String bucket = ctx.bucket();
        String key = ctx.key();
        if (properties.getAllowRules().stream()
                .filter(rule -> !"*".equals(rule.getBucket()))
                .anyMatch(rule -> rule.matches(principal, action, bucket, key))) {
            return true;
        }
        return policyRules().stream()
            .filter(DurableS3SecurityPolicyStore.PolicyRule::allow)
            .filter(rule -> !"*".equals(rule.bucket()))
            .anyMatch(rule -> rule.matches(principal, action, bucket, key));
    }

    public boolean hasAnyTagConditionPolicies() {
        S3AwsQueryIdentityStore store = this.identityStore;
        if (store != null && store.hasAnyTagConditionPolicies()) {
            return true;
        }
        Map<String, String> policies = properties.getPrincipalPolicies();
        if (policies == null || policies.isEmpty()) {
            return false;
        }
        for (String policy : policies.values()) {
            if (policy != null && (policy.contains("Tag") || policy.contains("tag"))) {
                return true;
            }
        }
        return false;
    }

    public AuthorizationResult authorize(String principal, ServerHttpRequest request) {
        RequestResource resource = RequestResource.from(request);
        return authorize(principal,
            new S3RouteAuthorization.Resource(resource.action(), resource.bucket(), resource.key()),
            request.getHeaders().getFirst("x-amz-expected-bucket-owner"));
    }

    public AuthorizationResult authorize(String principal,
                                         S3RouteAuthorization.Resource resource,
                                         String expectedOwner) {
        return authorize(
            S3IamPolicyEngine.PolicyEvalContext.minimal(
                principal, resource.action(), resource.bucket(), resource.key()),
            expectedOwner);
    }

    public AuthorizationResult authorize(S3IamPolicyEngine.PolicyEvalContext evalContext,
                                         String expectedOwner) {
        String action = evalContext.action();
        String bucket = evalContext.bucket();
        String key = evalContext.key();
        S3SecurityProperties.BucketRule bucketRule = properties.bucketRule(bucket);
        if (expectedOwner != null && !expectedOwner.isBlank()) {
            if (bucketRule == null || bucketRule.getOwner() == null || bucketRule.getOwner().isBlank()) {
                return AuthorizationResult.denied(action, bucket, key, "expected-owner-unavailable");
            }
            if (!expectedOwner.equals(bucketRule.getOwner())) {
                return AuthorizationResult.denied(action, bucket, key, "expected-owner-mismatch");
            }
        }
        return authorizeContext(evalContext);
    }

    public AuthorizationResult authorize(String principal, String action, String bucket, String key) {
        return authorizeContext(
            S3IamPolicyEngine.PolicyEvalContext.minimal(principal, action, bucket, key));
    }

    private AuthorizationResult authorizeContext(S3IamPolicyEngine.PolicyEvalContext ctx) {
        String principal = ctx.principal();
        String action = ctx.action();
        String bucket = ctx.bucket();
        String key = ctx.key();
        List<DurableS3SecurityPolicyStore.PolicyRule> persistedRules = policyRules();

        boolean denied = properties.getDenyRules().stream()
            .anyMatch(rule -> rule.matches(principal, action, bucket, key));
        if (!denied) {
            denied = persistedRules.stream()
                .filter(DurableS3SecurityPolicyStore.PolicyRule::deny)
                .anyMatch(rule -> rule.matches(principal, action, bucket, key));
        }

        boolean jsonIamAllowed = false;
        for (String jsonPolicy : applicablePrincipalPolicies(ctx)) {
            S3IamPolicyEngine.PolicyDecision decision =
                S3IamPolicyEngine.evaluateIamPolicy(jsonPolicy, ctx);
            if (decision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_DENY) {
                denied = true;
                break;
            }
            if (decision == S3IamPolicyEngine.PolicyDecision.EXPLICIT_ALLOW) {
                jsonIamAllowed = true;
            }
        }

        if (denied) {
            return AuthorizationResult.denied(action, bucket, key, "explicit-deny");
        }

        boolean allowed = jsonIamAllowed || properties.getAllowRules().stream()
            .anyMatch(rule -> rule.matches(principal, action, bucket, key));
        if (!allowed) {
            allowed = persistedRules.stream()
                .filter(DurableS3SecurityPolicyStore.PolicyRule::allow)
                .anyMatch(rule -> rule.matches(principal, action, bucket, key));
        }
        if (allowed) {
            return AuthorizationResult.allowed(action, bucket, key);
        }
        return AuthorizationResult.denied(action, bucket, key, "no-allowing-policy");
    }

    private List<String> applicablePrincipalPolicies(S3IamPolicyEngine.PolicyEvalContext ctx) {
        List<String> matched = new ArrayList<>(4);
        S3AwsQueryIdentityStore store = this.identityStore;
        if (store != null) {
            matched.addAll(store.identityPoliciesForCaller(
                ctx.accessKey(), ctx.principal(), ctx.principalArn(), ctx.accountId()));
        }
        Map<String, String> policies = properties.getPrincipalPolicies();
        if (policies != null && !policies.isEmpty()) {
            String wildcard = policies.get("*");
            if (wildcard != null && !wildcard.isBlank()) {
                matched.add(wildcard);
            }
            String byPrincipal = policies.get(ctx.principal());
            if (byPrincipal != null && !byPrincipal.isBlank()) {
                matched.add(byPrincipal);
            }
            if (ctx.principalArn() != null && !ctx.principalArn().equals(ctx.principal())) {
                String byArn = policies.get(ctx.principalArn());
                if (byArn != null && !byArn.isBlank()) {
                    matched.add(byArn);
                }
            }
        }
        return matched;
    }

    private List<DurableS3SecurityPolicyStore.PolicyRule> policyRules() {
        return policyStore == null ? List.of() : policyStore.rules();
    }

    private record RequestResource(String action, String bucket, String key) {
        static RequestResource from(ServerHttpRequest request) {
            String[] path = Arrays.stream(request.getURI().getRawPath().split("/"))
                .filter(segment -> !segment.isBlank())
                .toArray(String[]::new);
            String bucket = path.length > 0 ? path[0] : "";
            String key = path.length > 1 ? String.join("/", Arrays.copyOfRange(path, 1, path.length)) : "";
            String action = actionFor(request.getMethod(), request.getURI(), path.length);
            return new RequestResource(action, bucket, key);
        }

        private static String actionFor(HttpMethod method, URI uri, int pathSegmentCount) {
            if (HttpMethod.PUT.equals(method) && pathSegmentCount == 1) {
                return "s3:CreateBucket";
            }
            if (HttpMethod.PUT.equals(method)) {
                return "s3:PutObject";
            }
            if (HttpMethod.GET.equals(method) && pathSegmentCount > 1) {
                return "s3:GetObject";
            }
            if (HttpMethod.HEAD.equals(method) && pathSegmentCount > 1) {
                return "s3:GetObject";
            }
            if (HttpMethod.DELETE.equals(method) && pathSegmentCount > 1) {
                return "s3:DeleteObject";
            }
            if (HttpMethod.GET.equals(method) && pathSegmentCount == 1) {
                return "s3:ListBucket";
            }
            return method.name() + " " + uri.getRawPath();
        }
    }

    public record AuthorizationResult(
        boolean allowed,
        String action,
        String bucket,
        String key,
        String reason
    ) {
        static AuthorizationResult allowed(String action, String bucket, String key) {
            return new AuthorizationResult(true, action, bucket, key, null);
        }

        static AuthorizationResult denied(String action, String bucket, String key, String reason) {
            return new AuthorizationResult(false, action, bucket, key, reason);
        }
    }
}
