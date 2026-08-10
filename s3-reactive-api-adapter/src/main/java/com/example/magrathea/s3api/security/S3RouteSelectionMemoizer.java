package com.example.magrathea.s3api.security;

import org.springframework.web.reactive.function.server.HandlerFunction;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.Objects;

/** Request-scoped memoization around the sole authoritative S3 RouterFunction. */
public final class S3RouteSelectionMemoizer implements RouterFunction<ServerResponse> {

    private static final String SELECTED_HANDLER_ATTRIBUTE =
        S3RouteSelectionMemoizer.class.getName() + ".selectedHandler";

    private final RouterFunction<ServerResponse> delegate;

    public S3RouteSelectionMemoizer(RouterFunction<ServerResponse> delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
    }

    @Override
    public Mono<HandlerFunction<ServerResponse>> route(ServerRequest request) {
        Map<String, Object> attributes = request.exchange().getAttributes();
        Object existing = attributes.get(SELECTED_HANDLER_ATTRIBUTE);
        if (existing != null) {
            return selectedHandler(existing);
        }
        Mono<HandlerFunction<ServerResponse>> selection = Mono.defer(() -> delegate.route(request))
            .cache();
        Object raced = attributes.putIfAbsent(SELECTED_HANDLER_ATTRIBUTE, selection);
        return raced == null ? selection : selectedHandler(raced);
    }

    @SuppressWarnings("unchecked")
    private static Mono<HandlerFunction<ServerResponse>> selectedHandler(Object value) {
        if (!(value instanceof Mono<?> selected)) {
            throw new IllegalStateException("S3 route selection attribute has an invalid type");
        }
        return (Mono<HandlerFunction<ServerResponse>>) selected;
    }
}
