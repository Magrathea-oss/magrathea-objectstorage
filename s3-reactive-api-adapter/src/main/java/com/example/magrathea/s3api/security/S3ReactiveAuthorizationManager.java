package com.example.magrathea.s3api.security;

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
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Locale;

/** Authorizes the exact handler selected by the sole S3 RouterFunction. */
public final class S3ReactiveAuthorizationManager
        implements ReactiveAuthorizationManager<AuthorizationContext> {

    private final S3SecurityAuthorizer authorizer;
    private final S3SecurityAuditSink auditSink;
    private final RouterFunction<ServerResponse> s3Routes;
    private final ReactiveBucketService bucketService;
    private final List<HttpMessageReader<?>> messageReaders;
    private static final JsonMapper POLICY_MAPPER = JsonMapper.builder(
        JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build()).build();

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
            .map(Authentication::getName)
            .flatMap(principal -> selectedResource(context)
                .flatMap(resource -> authorize(principal, context, resource)))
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

    private Mono<Boolean> bucketPolicyDenies(S3RouteAuthorization.Resource resource, boolean otherwiseAllowed) {
        if (!otherwiseAllowed || resource.bucket().isBlank()) {
            return Mono.just(false);
        }
        return bucketService.findByName(resource.bucket())
            .flatMap(bucket -> bucket.bucketConfig() == null
                ? Mono.empty()
                : Mono.justOrEmpty(bucket.bucketConfig().getBucketPolicy()))
            .map(policy -> policyDenies(policy, resource))
            .defaultIfEmpty(false);
    }

    /**
     * Explicit denies are evaluated conservatively: principal and condition constraints are treated
     * as potentially matching until their identity and condition evaluators are available. Stored
     * policy allows do not grant access. Malformed deny data fails closed.
     */
    private static boolean policyDenies(String policy, S3RouteAuthorization.Resource resource) {
        try {
            JsonNode document = POLICY_MAPPER.readTree(policy);
            if (document == null || !document.isObject()) {
                return true;
            }
            JsonNode statements = document.path("Statement");
            if (statements.isObject()) {
                return statementDenies(statements, resource);
            }
            if (!statements.isArray() || statements.isEmpty()) {
                return true;
            }
            for (var statement : statements) {
                if (statementDenies(statement, resource)) {
                    return true;
                }
            }
            return false;
        } catch (JacksonException error) {
            return true;
        }
    }

    private static boolean statementDenies(JsonNode statement, S3RouteAuthorization.Resource resource) {
        if (!statement.isObject()) {
            return true;
        }
        var effect = statement.path("Effect");
        if (!effect.isString()) {
            return true;
        }
        if ("Allow".equals(effect.asString())) {
            return false;
        }
        if (!"Deny".equals(effect.asString())) {
            return true;
        }
        String arn = "arn:aws:s3:::" + resource.bucket()
            + (resource.key().isEmpty() ? "" : "/" + resource.key());
        Boolean actionMatches = selectorMatches(statement, "Action", "NotAction", resource.action(), true);
        Boolean resourceMatches = selectorMatches(statement, "Resource", "NotResource", arn, false);
        return actionMatches == null || resourceMatches == null || (actionMatches && resourceMatches);
    }

    private static Boolean selectorMatches(JsonNode statement, String direct, String inverse,
                                           String value, boolean caseInsensitive) {
        boolean hasDirect = statement.has(direct);
        boolean hasInverse = statement.has(inverse);
        if (hasDirect == hasInverse) {
            return null;
        }
        JsonNode selector = statement.path(hasDirect ? direct : inverse);
        boolean matches = false;
        if (selector.isString() && !selector.asString().isBlank()) {
            matches = wildcardMatches(selector.asString(), value, caseInsensitive);
        } else if (selector.isArray() && !selector.isEmpty()) {
            for (var element : selector) {
                if (!element.isString() || element.asString().isBlank()) {
                    return null;
                }
                matches |= wildcardMatches(element.asString(), value, caseInsensitive);
            }
        } else {
            return null;
        }
        return hasInverse ? !matches : matches;
    }

    private static boolean wildcardMatches(String pattern, String value, boolean caseInsensitive) {
        if (caseInsensitive) {
            pattern = pattern.toLowerCase(Locale.ROOT);
            value = value.toLowerCase(Locale.ROOT);
        }
        int p = 0;
        int v = 0;
        int star = -1;
        int retry = 0;
        while (v < value.length()) {
            if (p < pattern.length() && (pattern.charAt(p) == '?' || pattern.charAt(p) == value.charAt(v))) {
                p++;
                v++;
            } else if (p < pattern.length() && pattern.charAt(p) == '*') {
                star = p++;
                retry = v;
            } else if (star >= 0) {
                p = star + 1;
                v = ++retry;
            } else {
                return false;
            }
        }
        while (p < pattern.length() && pattern.charAt(p) == '*') {
            p++;
        }
        return p == pattern.length();
    }

    private Mono<AuthorizationDecision> authorize(String principal, AuthorizationContext context,
                                                   S3RouteAuthorization.Resource resource) {
        S3SecurityAuthorizer.AuthorizationResult authorization = authorizer.authorize(principal,
            resource, context.getExchange().getRequest().getHeaders()
                .getFirst("x-amz-expected-bucket-owner"));
        return bucketPolicyDenies(resource, authorization.allowed())
            .flatMap(denied -> audit(principal, denied
                ? S3SecurityAuthorizer.AuthorizationResult.denied(resource.action(), resource.bucket(),
                    resource.key(), "bucket-policy-deny")
                : authorization));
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
