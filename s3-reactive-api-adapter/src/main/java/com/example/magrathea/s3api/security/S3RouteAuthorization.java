package com.example.magrathea.s3api.security;

import org.springframework.util.Assert;
import org.springframework.web.reactive.function.server.HandlerFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.Optional;

/** IAM metadata carried by the handler selected by the authoritative S3 router. */
public final class S3RouteAuthorization {

    public static final String UNCLASSIFIED_ACTION = "s3:UnclassifiedRoute";
    public static final String NO_MATCHING_ROUTE_ACTION = "s3:NoMatchingRoute";

    private S3RouteAuthorization() {
    }

    public static HandlerFunction<ServerResponse> iam(String action, ResourceScope scope,
                                                       HandlerFunction<ServerResponse> delegate) {
        return new AuthorizedHandler(new Metadata(action, scope), delegate);
    }

    public static Optional<Metadata> metadata(HandlerFunction<?> handler) {
        return handler instanceof AuthorizedHandler authorized
            ? Optional.of(authorized.metadata())
            : Optional.empty();
    }

    public enum ResourceScope {
        SERVICE,
        BUCKET,
        OBJECT
    }

    public record Metadata(String action, ResourceScope scope) {
        public Metadata {
            Assert.hasText(action, "IAM action is required");
            Assert.isTrue(action.startsWith("s3:"), "IAM action must use the s3 namespace");
            Assert.notNull(scope, "IAM resource scope is required");
        }

        public Resource resolve(ServerRequest request) {
            return switch (scope) {
                case SERVICE -> new Resource(action, "", "");
                case BUCKET -> new Resource(action, request.pathVariable("bucket"), "");
                case OBJECT -> new Resource(action, request.pathVariable("bucket"),
                    normalizeKey(request.pathVariable("key")));
            };
        }

        private static String normalizeKey(String key) {
            return key.startsWith("/") ? key.substring(1) : key;
        }
    }

    public record Resource(String action, String bucket, String key) {
        public Resource {
            action = action == null ? UNCLASSIFIED_ACTION : action;
            bucket = bucket == null ? "" : bucket;
            key = key == null ? "" : key;
        }
    }

    private record AuthorizedHandler(Metadata metadata,
                                     HandlerFunction<ServerResponse> delegate)
            implements HandlerFunction<ServerResponse> {
        private AuthorizedHandler {
            Assert.notNull(metadata, "IAM metadata is required");
            Assert.notNull(delegate, "S3 handler is required");
        }

        @Override
        public Mono<ServerResponse> handle(ServerRequest request) {
            return delegate.handle(request);
        }
    }
}
