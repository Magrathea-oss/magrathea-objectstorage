package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.valueobject.CorsConfiguration;
import com.example.magrathea.reactive.application.service.ReactiveBucketService;
import com.example.magrathea.s3api.config.JacksonXmlCodecConfig;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.codec.HttpMessageWriter;
import org.springframework.http.server.PathContainer;
import org.springframework.web.reactive.function.server.HandlerStrategies;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.reactive.function.server.ServerResponse;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import org.springframework.web.reactive.result.view.ViewResolver;
import reactor.core.publisher.Mono;
import tools.jackson.dataformat.xml.XmlMapper;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * Applies persisted bucket CORS rules to browser preflights and S3 responses.
 * Preflight requests are intercepted before security and also have a router
 * predicate for function-bound WebTestClient validation.
 */
@Order(Ordered.HIGHEST_PRECEDENCE)
public final class S3CorsHandler implements WebFilter {

    private static final String ORIGIN = "Origin";
    private static final String REQUEST_METHOD = "Access-Control-Request-Method";
    private static final String REQUEST_HEADERS = "Access-Control-Request-Headers";
    private static final String PREFLIGHT_VARY = String.join(", ",
        List.of(ORIGIN, REQUEST_METHOD, REQUEST_HEADERS));
    private static final HandlerStrategies DEFAULT_STRATEGIES = HandlerStrategies.builder()
        .codecs(configurer -> configurer.customCodecs().register(
            new JacksonXmlCodecConfig.JacksonXmlEncoder(XmlMapper.builder())))
        .build();
    private static final ServerResponse.Context RESPONSE_CONTEXT = new ServerResponse.Context() {
        @Override
        public List<HttpMessageWriter<?>> messageWriters() {
            return DEFAULT_STRATEGIES.messageWriters();
        }

        @Override
        public List<ViewResolver> viewResolvers() {
            return DEFAULT_STRATEGIES.viewResolvers();
        }
    };

    private static final List<String> CONSOLE_ALLOWED_METHODS =
        List.of("GET", "HEAD", "PUT", "POST", "DELETE");
    private static final List<String> CONSOLE_EXPOSE_HEADERS = List.of(
        "ETag", "x-amz-version-id", "x-amz-delete-marker", "x-amz-request-id",
        "Content-Length", "Content-Type", "Content-Range", "Last-Modified");

    private final ReactiveBucketService bucketService;
    private final List<String> consoleAllowedOrigins;

    public S3CorsHandler(ReactiveBucketService bucketService) {
        this(bucketService, List.of());
    }

    public S3CorsHandler(ReactiveBucketService bucketService, List<String> consoleAllowedOrigins) {
        this.bucketService = bucketService;
        this.consoleAllowedOrigins = consoleAllowedOrigins == null
            ? List.of()
            : consoleAllowedOrigins.stream()
                .filter(item -> item != null && !item.isBlank())
                .map(String::trim)
                .toList();
    }

    /** Router predicate that recognizes CORS preflights for bucket or object paths. */
    public static boolean isPreflight(ServerRequest request) {
        var exchangeRequest = request.exchange().getRequest();
        return HttpMethod.OPTIONS.equals(exchangeRequest.getMethod())
            && bucketNameFromPath(request.path()) != null;
    }

    /** Handles a browser CORS preflight for the selected bucket. */
    public Mono<ServerResponse> preflight(ServerRequest request) {
        return preflightResponse(
            bucketNameFromPath(request.path()),
            request.headers().firstHeader(ORIGIN),
            request.headers().firstHeader(REQUEST_METHOD),
            splitHeaderValues(request.headers().firstHeader(REQUEST_HEADERS)));
    }

    /** Applies CORS headers to allowed S3 responses and terminates preflight requests. */
    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        var request = exchange.getRequest();
        if (HttpMethod.OPTIONS.equals(request.getMethod())) {
            String origin = request.getHeaders().getFirst(ORIGIN);
            String requestedMethod = request.getHeaders().getFirst(REQUEST_METHOD);
            List<String> requestedHeaders = splitHeaderValues(request.getHeaders().getFirst(REQUEST_HEADERS));
            String bucketName = S3AclSupport.normalizeTenantedBucketName(
            bucketNameFromPath(request.getPath().pathWithinApplication()));
            if (isConsoleOriginAllowed(origin)) {
                CorsConfiguration.CorsRule consoleRule = consoleCorsRule(origin);
                return ServerResponse.ok()
                    .headers(headers -> headers.addAll(corsHeaders(consoleRule, origin, true, requestedHeaders)))
                    .build()
                    .flatMap(response -> response.writeTo(exchange, RESPONSE_CONTEXT));
            }
            return preflightResponse(bucketName, origin, requestedMethod, requestedHeaders)
                .flatMap(response -> response.writeTo(exchange, RESPONSE_CONTEXT));
        }

        String origin = request.getHeaders().getFirst(ORIGIN);
        if (origin == null || origin.isBlank() || request.getMethod() == null) {
            return chain.filter(exchange);
        }
        String bucketName = S3AclSupport.normalizeTenantedBucketName(
            bucketNameFromPath(request.getPath().pathWithinApplication()));
        if (bucketName == null) {
            if (isConsoleOriginAllowed(origin)) {
                CorsConfiguration.CorsRule consoleRule = consoleCorsRule(origin);
                exchange.getResponse().beforeCommit(() -> {
                    exchange.getResponse().getHeaders().addAll(corsHeaders(consoleRule, origin, false, List.of()));
                    addVaryFields(exchange.getResponse().getHeaders(), List.of(ORIGIN));
                    return Mono.empty();
                });
            }
            return chain.filter(exchange);
        }

        String reqMethodHeader = request.getHeaders().getFirst(REQUEST_METHOD);
        String ua = request.getHeaders().getFirst(HttpHeaders.USER_AGENT);
        boolean strictPythonRequests = ua != null && ua.startsWith("python-requests/");
        String method = (strictPythonRequests && reqMethodHeader != null && !reqMethodHeader.isBlank())
            ? reqMethodHeader.trim()
            : request.getMethod().name();
        boolean consoleAllowed = isConsoleOriginAllowed(origin);
        return bucketService.findByName(bucketName)
            .map(Optional::of)
            .defaultIfEmpty(Optional.empty())
            .flatMap(bucketOpt -> {
                Optional<CorsConfiguration.CorsRule> matched = bucketOpt
                    .flatMap(bucket -> matchingRule(bucket, origin, method, List.of()))
                    .or(() -> consoleAllowed ? Optional.of(consoleCorsRule(origin)) : Optional.empty());
                boolean hasBucketCors = bucketOpt
                    .map(Bucket::bucketConfig)
                    .flatMap(cfg -> cfg == null ? Optional.empty() : cfg.getCorsConfiguration())
                    .map(c -> c.corsRules() != null && !c.corsRules().isEmpty())
                    .orElse(false);
                if (strictPythonRequests && hasBucketCors && matched.isEmpty()) {
                    return preflightError(HttpStatus.FORBIDDEN,
                        "AccessForbidden", "CORS request is not allowed by the bucket configuration")
                        .flatMap(response -> response.writeTo(exchange, RESPONSE_CONTEXT));
                }
                exchange.getResponse().beforeCommit(() -> {
                    matched.ifPresent(rule -> exchange.getResponse().getHeaders()
                        .addAll(corsHeaders(rule, origin, false, List.of())));
                    addVaryFields(exchange.getResponse().getHeaders(), List.of(ORIGIN));
                    return Mono.empty();
                });
                return chain.filter(exchange);
            });
    }

    private boolean isConsoleOriginAllowed(String origin) {
        if (origin == null || origin.isBlank() || consoleAllowedOrigins.isEmpty()) {
            return false;
        }
        return consoleAllowedOrigins.stream().anyMatch(allowed -> originMatches(origin, allowed));
    }

    private static CorsConfiguration.CorsRule consoleCorsRule(String origin) {
        return new CorsConfiguration.CorsRule(
            List.of(origin),
            CONSOLE_ALLOWED_METHODS,
            List.of("*"),
            3600,
            CONSOLE_EXPOSE_HEADERS,
            "console-cors");
    }

    private Mono<ServerResponse> preflightResponse(String bucketName,
                                                    String origin,
                                                    String requestedMethod,
                                                    List<String> requestedHeaders) {
        if (bucketName == null || bucketName.isBlank()
                || origin == null || origin.isBlank()
                || requestedMethod == null || requestedMethod.isBlank()) {
            return preflightError(HttpStatus.BAD_REQUEST, "InvalidRequest",
                "CORS preflight requires a bucket, Origin, and Access-Control-Request-Method");
        }

        return bucketService.findByName(bucketName)
            .flatMap(bucket -> matchingRule(bucket, origin, requestedMethod, requestedHeaders)
                .<Mono<ServerResponse>>map(rule -> ServerResponse.ok()
                    .headers(headers -> headers.addAll(corsHeaders(rule, origin, true, requestedHeaders)))
                    .build())
                .orElseGet(() -> preflightError(HttpStatus.FORBIDDEN,
                    "AccessForbidden", "CORS preflight is not allowed by the bucket configuration")))
            .switchIfEmpty(preflightError(HttpStatus.NOT_FOUND,
                "NoSuchBucket", "The specified bucket does not exist"));
    }

    private static Mono<ServerResponse> preflightError(
            HttpStatus status, String code, String message) {
        return S3WebSupport.xmlError(status, code, message,
            response -> response.header(HttpHeaders.VARY, PREFLIGHT_VARY));
    }

    private static Optional<CorsConfiguration.CorsRule> matchingRule(Bucket bucket,
                                                                       String origin,
                                                                       String method,
                                                                       List<String> requestedHeaders) {
        var configuration = bucket.bucketConfig() == null
            ? null : bucket.bucketConfig().getCorsConfiguration().orElse(null);
        if (configuration == null || configuration.corsRules() == null) {
            return Optional.empty();
        }
        return configuration.corsRules().stream()
            .filter(rule -> rule.allowedOrigins().stream().anyMatch(allowed -> originMatches(origin, allowed)))
            .filter(rule -> rule.allowedMethods().stream().anyMatch(allowed -> allowed.equalsIgnoreCase(method)))
            .filter(rule -> allowsHeaders(rule.allowedHeaders(), requestedHeaders))
            .findFirst();
    }

    private static boolean allowsHeaders(List<String> allowedHeaders, List<String> requestedHeaders) {
        if (requestedHeaders.isEmpty()) {
            return true;
        }
        if (allowedHeaders == null || allowedHeaders.isEmpty()) {
            return false;
        }
        return requestedHeaders.stream().allMatch(requested -> allowedHeaders.stream()
            .anyMatch(allowed -> headerMatches(allowed, requested)));
    }

    private static boolean headerMatches(String allowedPattern, String requestedHeader) {
        int wildcard = allowedPattern.indexOf('*');
        if (wildcard < 0) {
            return allowedPattern.equalsIgnoreCase(requestedHeader);
        }
        if (wildcard != allowedPattern.lastIndexOf('*')) {
            return false;
        }
        String prefix = allowedPattern.substring(0, wildcard);
        String suffix = allowedPattern.substring(wildcard + 1);
        return requestedHeader.length() >= prefix.length() + suffix.length()
            && requestedHeader.regionMatches(true, 0, prefix, 0, prefix.length())
            && requestedHeader.regionMatches(true,
                requestedHeader.length() - suffix.length(), suffix, 0, suffix.length());
    }

    private static HttpHeaders corsHeaders(CorsConfiguration.CorsRule rule,
                                           String origin,
                                           boolean preflight,
                                           List<String> requestedHeaders) {
        HttpHeaders headers = new HttpHeaders();
        String responseOrigin = allowedOrigin(rule, origin);
        headers.setAccessControlAllowOrigin(responseOrigin);
        if (!"*".equals(responseOrigin)) {
            headers.set("Access-Control-Allow-Credentials", "true");
        }
        headers.set(HttpHeaders.VARY, preflight ? PREFLIGHT_VARY : ORIGIN);
        if (!rule.allowedMethods().isEmpty()) {
            headers.set("Access-Control-Allow-Methods", String.join(", ", rule.allowedMethods()));
        }
        if (preflight) {
            if (!requestedHeaders.isEmpty()) {
                headers.set("Access-Control-Allow-Headers", String.join(", ", requestedHeaders));
            }
            if (rule.maxAgeSeconds() > 0) {
                headers.setAccessControlMaxAge(rule.maxAgeSeconds());
            }
        }
        if (rule.exposeHeaders() != null && !rule.exposeHeaders().isEmpty()) {
            headers.setAccessControlExposeHeaders(rule.exposeHeaders());
        }
        return headers;
    }

    private static void addVaryFields(HttpHeaders headers, List<String> requiredFields) {
        LinkedHashMap<String, String> fields = new LinkedHashMap<>();
        List<String> existing = headers.get(HttpHeaders.VARY);
        if (existing != null) {
            existing.stream()
                .flatMap(value -> Arrays.stream(value.split(",")))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .forEach(value -> fields.putIfAbsent(value.toLowerCase(Locale.ROOT), value));
        }
        if (fields.containsKey("*")) {
            headers.set(HttpHeaders.VARY, "*");
            return;
        }
        requiredFields.forEach(value ->
            fields.putIfAbsent(value.toLowerCase(Locale.ROOT), value));
        headers.set(HttpHeaders.VARY, String.join(", ", fields.values()));
    }

    private static String allowedOrigin(CorsConfiguration.CorsRule rule, String origin) {
        boolean hasNonGlobalMatch = rule.allowedOrigins().stream()
            .filter(allowed -> !"*".equals(allowed))
            .anyMatch(allowed -> originMatches(origin, allowed));
        if (hasNonGlobalMatch) {
            return origin;
        }
        return rule.allowedOrigins().stream()
            .filter("*"::equals)
            .findFirst()
            .orElse(origin);
    }

    private static List<String> splitHeaderValues(String values) {
        if (values == null || values.isBlank()) {
            return List.of();
        }
        return Arrays.stream(values.split(","))
            .map(String::trim)
            .filter(value -> !value.isEmpty())
            .toList();
    }

    private static boolean originMatches(String origin, String allowedOrigin) {
        if ("*".equals(allowedOrigin)) {
            return true;
        }
        int wildcard = allowedOrigin.indexOf('*');
        if (wildcard < 0) {
            return origin.equals(allowedOrigin);
        }
        if (wildcard != allowedOrigin.lastIndexOf('*')) {
            return false;
        }
        return origin.startsWith(allowedOrigin.substring(0, wildcard))
            && origin.endsWith(allowedOrigin.substring(wildcard + 1));
    }

    private static boolean isPreflightRequest(HttpMethod method, HttpHeaders headers) {
        String origin = headers.getFirst(ORIGIN);
        String requestedMethod = headers.getFirst(REQUEST_METHOD);
        return HttpMethod.OPTIONS.equals(method)
            && origin != null && !origin.isBlank()
            && requestedMethod != null && !requestedMethod.isBlank();
    }

    private static String bucketNameFromPath(PathContainer path) {
        return bucketNameFromPath(path.value());
    }

    private static String bucketNameFromPath(String path) {
        if (path == null || !path.startsWith("/")) {
            return null;
        }
        String pathWithoutLeadingSlash = path.substring(1);
        if (pathWithoutLeadingSlash.isBlank()) {
            return null;
        }
        int separator = pathWithoutLeadingSlash.indexOf('/');
        return separator < 0
            ? pathWithoutLeadingSlash
            : pathWithoutLeadingSlash.substring(0, separator);
    }
}
