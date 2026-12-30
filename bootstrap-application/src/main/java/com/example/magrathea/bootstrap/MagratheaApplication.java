package com.example.magrathea.bootstrap;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.ImportRuntimeHints;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

/**
 * Spring Boot 4 entry point for Magrathea ObjectStore.
 * <p>
 * S3 API module (s3-reactive-api-adapter) is auto-configured via
 * META-INF/spring/AutoConfiguration.imports when it is on the classpath.
 * Disable via {@code s3.api.enabled=false} in application.properties.
 * <p>
 * Component scan covers:
 * <ul>
 *   <li>{@code com.example.magrathea.objectstore} — object-store domain and port interfaces</li>
 *   <li>{@code com.example.magrathea.objectstorage} — storage-engine ACL/repository adapters</li>
 *   <li>{@code com.example.magrathea.reactive} — reactive application services and in-memory infrastructure</li>
 *   <li>{@code com.example.magrathea.storageengine} — storage-engine domain, application, and infrastructure</li>
 *   <li>{@code com.example.magrathea.admin} — admin API router and handlers</li>
 * </ul>
 * Profile {@code storage-engine} is the default and only supported single-node backend.
 * Legacy in-memory adapters require the explicit {@code legacy-in-memory-test} profile.
 */
@SpringBootApplication(excludeName = {
    "org.springframework.boot.security.autoconfigure.ReactiveUserDetailsServiceAutoConfiguration",
    "org.springframework.boot.security.autoconfigure.UserDetailsServiceAutoConfiguration"
})
@ComponentScan(basePackages = {
    "com.example.magrathea.bootstrap",
    "com.example.magrathea.objectstore",
    "com.example.magrathea.objectstorage",       // storage-engine ACL adapter
    "com.example.magrathea.reactive",
    "com.example.magrathea.storageengine",        // storage-engine domain/application/infrastructure
    "com.example.magrathea.admin"
})
@ImportRuntimeHints(MagratheaNativeRuntimeHints.class)
public class MagratheaApplication {

    private static final String S3_WEB_APPLICATION_TYPE = "s3ApiWebApplicationType";

    public static void main(String[] args) {
        createApplication(MagratheaApplication.class).run(args);
    }

    /**
     * Creates the production bootstrap application. The final Spring Environment is inspected
     * before the ApplicationContext type is selected so {@code s3.api.enabled=false} prevents
     * creation of the primary reactive web server instead of merely removing its routes.
     * The independently managed Admin listener can still run from the resulting non-web context.
     */
    public static SpringApplication createApplication(Class<?>... primarySources) {
        SpringApplication application = new SpringApplication(primarySources);
        application.addListeners((ApplicationListener<ApplicationEnvironmentPreparedEvent>) event -> {
            boolean s3Enabled = event.getEnvironment()
                .getProperty("s3.api.enabled", Boolean.class, true);
            boolean adminEnabled = event.getEnvironment()
                .getProperty("admin.api.enabled", Boolean.class, true);
            String webApplicationType = s3Enabled ? "reactive" : "none";
            Map<String, Object> bootstrapProperties = !s3Enabled && adminEnabled
                ? Map.of(
                    "spring.main.web-application-type", webApplicationType,
                    "spring.main.keep-alive", true)
                : Map.of("spring.main.web-application-type", webApplicationType);
            event.getEnvironment().getPropertySources().addFirst(new MapPropertySource(
                S3_WEB_APPLICATION_TYPE, bootstrapProperties));
            event.getSpringApplication().setWebApplicationType(
                s3Enabled ? WebApplicationType.REACTIVE : WebApplicationType.NONE);
            // Keep the fully prepared environment when switching context type. Converting a
            // reactive environment after ConfigData processing can discard loaded property
            // sources, including the default storage-engine profile and command-line toggles.
            event.getSpringApplication().setEnvironment(event.getEnvironment());
        });
        return application;
    }
}
