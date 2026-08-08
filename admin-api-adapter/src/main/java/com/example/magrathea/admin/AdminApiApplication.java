package com.example.magrathea.admin;

import com.example.magrathea.admin.config.AdminSecurityConfig;
import com.example.magrathea.admin.web.AdminRouter;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.WebFilter;

@SpringBootApplication
public class AdminApiApplication {

    public static void main(String[] args) {
        new SpringApplicationBuilder(AdminApiApplication.class)
            .properties(
                "server.port=${admin.server.port:8081}",
                "admin.api.standalone=true")
            .run(args);
    }

    @Bean
    @ConditionalOnProperty(name = "admin.api.standalone", havingValue = "true")
    RouterFunction<ServerResponse> standaloneAdminRoutes(AdminRouter router) {
        return router.adminRoutes();
    }

    @Bean
    @Order(Ordered.HIGHEST_PRECEDENCE)
    @ConditionalOnProperty(name = "admin.api.standalone", havingValue = "true")
    WebFilter standaloneAdminBoundaryMarker() {
        return (exchange, chain) -> {
            exchange.getAttributes().put(AdminSecurityConfig.BOUNDARY_ATTRIBUTE, Boolean.TRUE);
            return chain.filter(exchange);
        };
    }
}
