package com.example.magrathea.s3api.security;

import org.springframework.http.HttpStatus;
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
import org.springframework.web.server.ServerWebExchangeDecorator;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/** Authorizes the exact handler selected by the sole S3 RouterFunction. */
public final class S3ReactiveAuthorizationManager
        implements ReactiveAuthorizationManager<AuthorizationContext> {

    private final S3SecurityAuthorizer authorizer;
    private final S3SecurityAuditSink auditSink;
    private final RouterFunction<ServerResponse> s3Routes;

    public S3ReactiveAuthorizationManager(S3SecurityAuthorizer authorizer,
                                          S3SecurityAuditSink auditSink,
                                          RouterFunction<ServerResponse> s3Routes) {
        this.authorizer = authorizer;
        this.auditSink = auditSink;
        this.s3Routes = s3Routes;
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
        ServerRequest request = ServerRequest.create(
            new IsolatedRoutingExchange(context.getExchange()),
            HandlerStrategies.withDefaults().messageReaders());
        return s3Routes.route(request)
            .map(handler -> S3RouteAuthorization.metadata(handler)
                .map(metadata -> metadata.resolve(request))
                .orElseGet(() -> new S3RouteAuthorization.Resource(
                    S3RouteAuthorization.UNCLASSIFIED_ACTION, "", "")))
            .defaultIfEmpty(new S3RouteAuthorization.Resource(
                S3RouteAuthorization.NO_MATCHING_ROUTE_ACTION, "", ""));
    }

    private static final class IsolatedRoutingExchange extends ServerWebExchangeDecorator {
        private final Map<String, Object> attributes = new HashMap<>();

        private IsolatedRoutingExchange(ServerWebExchange delegate) {
            super(delegate);
        }

        @Override
        public Map<String, Object> getAttributes() {
            return attributes;
        }
    }

    private Mono<AuthorizationDecision> authorize(String principal, AuthorizationContext context,
                                                   S3RouteAuthorization.Resource resource) {
        S3SecurityAuthorizer.AuthorizationResult authorization = authorizer.authorize(principal,
            resource, context.getExchange().getRequest().getHeaders()
                .getFirst("x-amz-expected-bucket-owner"));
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
