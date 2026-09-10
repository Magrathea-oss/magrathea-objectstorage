package com.example.magrathea.bootstrap;

import com.example.magrathea.admin.config.AdminSecurityConfig;
import com.example.magrathea.admin.web.AdminRouter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.server.WebServer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.MediaType;
import org.springframework.http.server.reactive.HttpHandler;
import org.springframework.http.server.reactive.ReactorHttpHandlerAdapter;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.security.web.server.WebFilterChainProxy;
import org.springframework.web.reactive.function.BodyInserters;
import org.springframework.web.reactive.function.server.HandlerStrategies;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.adapter.WebHttpHandlerBuilder;
import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.springframework.web.reactive.function.server.RequestPredicates.GET;
import static org.springframework.web.reactive.function.server.RouterFunctions.route;

/**
 * Starts a second reactive HTTP server on configurable port (default 8081) serving admin API routes
 * (from {@link AdminRouter}) and the Vue.js frontend static files.
 * This allows the admin API + frontend to run alongside the main S3 API on port 8080
 * within the same bootstrap-application JAR.
 * 
 * Lifecycle is managed via {@link SmartLifecycle} so Spring starts the server after
 * the application context is fully initialized without reflective init-method lookup.
 * 
 * Port is configurable via the {@code admin.server.port} property (default: 8081).
 */
@Configuration
@ConditionalOnProperty(name = "admin.api.enabled", havingValue = "true", matchIfMissing = true)
public class AdminServerConfig {

    private final AdminRouter adminRouter;
    private final SecurityWebFilterChain adminSecurityWebFilterChain;

    public AdminServerConfig(
            AdminRouter adminRouter,
            @Qualifier("adminSecurityWebFilterChain")
            SecurityWebFilterChain adminSecurityWebFilterChain) {
        this.adminRouter = adminRouter;
        this.adminSecurityWebFilterChain = adminSecurityWebFilterChain;
    }

    @Bean
    public AdminNettyWebServer adminWebServer(
            @Value("${admin.server.port:8081}") int adminPort) {

        // Combine admin routes from AdminRouter with static resource routes
        RouterFunction<ServerResponse> router = adminRouter.adminRoutes()
            .and(route(GET("/"), req ->
                ServerResponse.ok()
                    .contentType(MediaType.TEXT_HTML)
                    .body(BodyInserters.fromResource(new ClassPathResource("static/index.html")))))
            .and(RouterFunctions.resources("/assets/**", new ClassPathResource("static/assets/")))
            .and(route(GET("/favicon.svg"), req ->
                ServerResponse.ok()
                    .contentType(MediaType.valueOf("image/svg+xml"))
                    .body(BodyInserters.fromResource(new ClassPathResource("static/favicon.svg")))))
            .and(route(GET("/icons.svg"), req ->
                ServerResponse.ok()
                    .contentType(MediaType.valueOf("image/svg+xml"))
                    .body(BodyInserters.fromResource(new ClassPathResource("static/icons.svg")))))
            .and(route(
                GET("/docs/**").and(req -> {
                    String path = req.path();
                    return !path.matches(".*\\.(json|png|svg|html|css|js)$");
                }),
                req -> ServerResponse.ok()
                    .contentType(MediaType.TEXT_HTML)
                    .body(BodyInserters.fromResource(new ClassPathResource("static/index.html")))))
            .and(RouterFunctions.resources("/docs/**", new ClassPathResource("static/docs/")))
            .and(route(GET("/{path:^(?!admin|assets).*$}"), req ->
                ServerResponse.ok()
                    .contentType(MediaType.TEXT_HTML)
                    .body(BodyInserters.fromResource(new ClassPathResource("static/index.html")))));

        HandlerStrategies strategies = HandlerStrategies.withDefaults();
        WebFilterChainProxy springSecurity = new WebFilterChainProxy(adminSecurityWebFilterChain);
        HttpHandler httpHandler = WebHttpHandlerBuilder
            .webHandler(RouterFunctions.toWebHandler(router, strategies))
            .filters(filters -> {
                filters.add((exchange, chain) -> {
                    exchange.getAttributes().put(AdminSecurityConfig.BOUNDARY_ATTRIBUTE, Boolean.TRUE);
                    return chain.filter(exchange);
                });
                filters.add(springSecurity);
                filters.addAll(strategies.webFilters());
            })
            .exceptionHandlers(handlers -> handlers.addAll(strategies.exceptionHandlers()))
            .localeContextResolver(strategies.localeContextResolver())
            .build();
        ReactorHttpHandlerAdapter adapter = new ReactorHttpHandlerAdapter(httpHandler);
        return new AdminNettyWebServer(adminPort, adapter);
    }

    /**
     * Netty web server that starts on the configured port only when
     * Spring calls start() after full context initialization.
     * The HttpHandler is provided at construction time from the combined router.
     */
    public static class AdminNettyWebServer implements WebServer, SmartLifecycle {
        private final int port;
        private final ReactorHttpHandlerAdapter adapter;
        private DisposableServer disposableServer;
        private volatile boolean running = false;

        AdminNettyWebServer(int port, ReactorHttpHandlerAdapter adapter) {
            this.port = port;
            this.adapter = adapter;
        }

        @Override
        public void start() {
            if (running) return;
            running = true;

            try {
                disposableServer = HttpServer.create()
                    .port(port)
                    .handle(adapter)
                    .bindNow();
            } catch (RuntimeException failure) {
                running = false;
                throw failure;
            }
        }

        @Override
        public void stop() {
            if (disposableServer != null) {
                disposableServer.dispose();
            }
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public boolean isAutoStartup() {
            return true;
        }

        @Override
        public int getPort() {
            return disposableServer == null ? port : disposableServer.port();
        }
    }

    record HealthStatus(String status, String message) {}
}
