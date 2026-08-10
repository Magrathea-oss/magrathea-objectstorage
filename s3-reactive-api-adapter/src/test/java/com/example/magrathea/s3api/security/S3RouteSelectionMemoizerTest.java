package com.example.magrathea.s3api.security;

import org.junit.jupiter.api.Test;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;
import org.springframework.mock.web.server.MockServerWebExchange;
import org.springframework.web.reactive.function.server.HandlerFunction;
import org.springframework.web.reactive.function.server.HandlerStrategies;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class S3RouteSelectionMemoizerTest {

    @Test
    void reusesOneSelectedHandlerForTwoRequestsOverTheSameExchange() {
        AtomicInteger evaluations = new AtomicInteger();
        HandlerFunction<ServerResponse> handler = request -> ServerResponse.ok().build();
        S3RouteSelectionMemoizer memoizer = new S3RouteSelectionMemoizer(request -> {
            evaluations.incrementAndGet();
            request.exchange().getAttributes().put("selected-path", request.path());
            return Mono.just(handler);
        });
        MockServerWebExchange exchange = exchange("/bucket/key");

        HandlerFunction<ServerResponse> authorizationSelection = memoizer
            .route(serverRequest(exchange)).block();
        HandlerFunction<ServerResponse> dispatchSelection = memoizer
            .route(serverRequest(exchange)).block();

        assertSame(handler, authorizationSelection);
        assertSame(authorizationSelection, dispatchSelection);
        assertEquals(1, evaluations.get());
        assertEquals("/bucket/key", exchange.getAttribute("selected-path"));
    }

    @Test
    void cachesAnEmptySelectionWithoutTurningItIntoAHandler() {
        AtomicInteger evaluations = new AtomicInteger();
        S3RouteSelectionMemoizer memoizer = new S3RouteSelectionMemoizer(request -> {
            evaluations.incrementAndGet();
            return Mono.empty();
        });
        MockServerWebExchange exchange = exchange("/no-route");

        assertNull(memoizer.route(serverRequest(exchange)).block());
        assertNull(memoizer.route(serverRequest(exchange)).block());
        assertEquals(1, evaluations.get());
    }

    @Test
    void neverSharesSelectionAcrossExchanges() {
        AtomicInteger evaluations = new AtomicInteger();
        HandlerFunction<ServerResponse> handler = request -> ServerResponse.ok().build();
        S3RouteSelectionMemoizer memoizer = new S3RouteSelectionMemoizer(request -> {
            evaluations.incrementAndGet();
            return Mono.just(handler);
        });

        assertSame(handler, memoizer.route(serverRequest(exchange("/first"))).block());
        assertSame(handler, memoizer.route(serverRequest(exchange("/second"))).block());
        assertEquals(2, evaluations.get());
    }

    private static MockServerWebExchange exchange(String path) {
        return MockServerWebExchange.from(MockServerHttpRequest.get(path).build());
    }

    private static ServerRequest serverRequest(MockServerWebExchange exchange) {
        return ServerRequest.create(
            exchange, HandlerStrategies.withDefaults().messageReaders());
    }
}
