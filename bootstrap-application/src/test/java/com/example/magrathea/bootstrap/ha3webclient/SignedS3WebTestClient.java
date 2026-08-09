package com.example.magrathea.bootstrap.ha3webclient;

import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** A no-pool WebTestClient that signs every external request with AWS SigV4. */
final class SignedS3WebTestClient {
    private static final DateTimeFormatter AMZ_DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter DATE =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private static final byte[] EMPTY = new byte[0];

    private final String endpoint;
    private final String host;
    private final String accessKey;
    private final String secretKey;
    private final String region;
    private final SslContext sslContext;
    private final Clock clock;

    SignedS3WebTestClient(String endpoint, Path caCertificate, String accessKey,
            String secretKey, String region) throws Exception {
        this(endpoint, caCertificate, accessKey, secretKey, region, Clock.systemUTC());
    }

    SignedS3WebTestClient(String endpoint, Path caCertificate, String accessKey,
            String secretKey, String region, Clock clock) throws Exception {
        this.endpoint = requireText(endpoint, "endpoint");
        URI endpointUri = URI.create(endpoint);
        this.host = endpointUri.getPort() < 0
                ? endpointUri.getHost() : endpointUri.getHost() + ":" + endpointUri.getPort();
        this.accessKey = requireText(accessKey, "access key");
        this.secretKey = requireText(secretKey, "secret key");
        this.region = requireText(region, "region");
        this.sslContext = SslContextBuilder.forClient()
                .trustManager(Objects.requireNonNull(caCertificate, "CA certificate").toFile())
                .build();
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    Response request(HttpMethod method, String bucket, String key,
            Map<String, String> query, byte[] payload, MediaType contentType) {
        return request(method, bucket, key, query, payload, contentType, Map.of());
    }

    Response request(HttpMethod method, String bucket, String key,
            Map<String, String> query, byte[] payload, MediaType contentType,
            Map<String, String> requestHeaders) {
        Objects.requireNonNull(method, "method");
        Objects.requireNonNull(requestHeaders, "request headers");
        byte[] requestBody = payload == null ? EMPTY : payload;
        String canonicalPath = canonicalPath(bucket, key);
        String canonicalQuery = canonicalQuery(query);
        String relativeUri = canonicalPath + (canonicalQuery.isEmpty() ? "" : "?" + canonicalQuery);
        Instant now = clock.instant();
        String amzDate = AMZ_DATE.format(now);
        String date = DATE.format(now);
        String payloadHash = sha256Hex(requestBody);
        String signedHeaders = "host;x-amz-content-sha256;x-amz-date";
        String canonicalHeaders = "host:" + host + "\n"
                + "x-amz-content-sha256:" + payloadHash + "\n"
                + "x-amz-date:" + amzDate + "\n";
        String canonicalRequest = method.name() + "\n" + canonicalPath + "\n"
                + canonicalQuery + "\n" + canonicalHeaders + "\n"
                + signedHeaders + "\n" + payloadHash;
        String scope = date + "/" + region + "/s3/aws4_request";
        String stringToSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n"
                + sha256Hex(canonicalRequest.getBytes(StandardCharsets.UTF_8));
        byte[] signingKey = hmac(hmac(hmac(hmac(
                ("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), date), region),
                "s3"), "aws4_request");
        String authorization = "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + scope
                + ", SignedHeaders=" + signedHeaders + ", Signature="
                + HexFormat.of().formatHex(hmac(signingKey, stringToSign));

        ConnectionProvider provider = ConnectionProvider.newConnection();
        HttpClient httpClient = HttpClient.create(provider)
                .secure(ssl -> ssl.sslContext(sslContext));
        try {
            WebTestClient client = WebTestClient.bindToServer(
                            new ReactorClientHttpConnector(httpClient))
                    .responseTimeout(Duration.ofMinutes(5))
                    .codecs(codecs -> codecs.defaultCodecs().maxInMemorySize(32 * 1024 * 1024))
                    .build();
            WebTestClient.RequestBodySpec request = client.method(method)
                    .uri(URI.create(endpoint + relativeUri))
                    .header(HttpHeaders.HOST, host)
                    .header("x-amz-date", amzDate)
                    .header("x-amz-content-sha256", payloadHash)
                    .header(HttpHeaders.AUTHORIZATION, authorization);
            if (contentType != null) request.contentType(contentType);
            requestHeaders.forEach((name, value) -> {
                if (name.equalsIgnoreCase(HttpHeaders.HOST)
                        || name.equalsIgnoreCase(HttpHeaders.AUTHORIZATION)
                        || name.toLowerCase(java.util.Locale.ROOT).startsWith("x-amz-")) {
                    throw new IllegalArgumentException("caller cannot replace signed header " + name);
                }
                request.header(name, value);
            });
            EntityExchangeResult<byte[]> result = request.bodyValue(requestBody)
                    .exchange().expectBody().returnResult();
            return new Response(result.getStatus().value(), result.getResponseHeaders(),
                    result.getResponseBody() == null ? EMPTY : result.getResponseBody());
        } finally {
            provider.disposeLater().block(Duration.ofSeconds(5));
        }
    }

    private static String canonicalPath(String bucket, String key) {
        StringBuilder path = new StringBuilder("/");
        if (bucket != null && !bucket.isBlank()) path.append(encode(bucket, false));
        if (key != null && !key.isEmpty()) path.append('/').append(encode(key, true));
        return path.toString();
    }

    private static String canonicalQuery(Map<String, String> query) {
        if (query == null || query.isEmpty()) return "";
        TreeMap<String, String> sorted = new TreeMap<>();
        query.forEach((key, value) -> sorted.put(encode(key, false),
                encode(value == null ? "" : value, false)));
        return sorted.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue())
                .reduce((left, right) -> left + "&" + right).orElse("");
    }

    private static String encode(String value, boolean preserveSlash) {
        StringBuilder encoded = new StringBuilder();
        for (byte current : value.getBytes(StandardCharsets.UTF_8)) {
            int octet = current & 0xff;
            char character = (char) octet;
            if ((character >= 'A' && character <= 'Z')
                    || (character >= 'a' && character <= 'z')
                    || (character >= '0' && character <= '9')
                    || character == '-' || character == '_' || character == '.'
                    || character == '~' || (preserveSlash && character == '/')) {
                encoded.append(character);
            } else {
                encoded.append('%');
                encoded.append("0123456789ABCDEF".charAt(octet >>> 4));
                encoded.append("0123456789ABCDEF".charAt(octet & 0x0f));
            }
        }
        return encoded.toString();
    }

    private static byte[] hmac(byte[] key, String value) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(value.getBytes(StandardCharsets.UTF_8));
        } catch (Exception failure) {
            throw new IllegalStateException("cannot calculate SigV4 HMAC", failure);
        }
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception failure) {
            throw new IllegalStateException("cannot calculate SHA-256", failure);
        }
    }

    private static String requireText(String value, String label) {
        if (value == null || value.isBlank()) throw new IllegalArgumentException(label + " is required");
        return value;
    }

    record Response(int status, HttpHeaders headers, byte[] body) {
        Response {
            Objects.requireNonNull(headers, "headers");
            body = body == null ? EMPTY : body.clone();
        }

        @Override public byte[] body() { return body.clone(); }
        String bodyText() { return new String(body, StandardCharsets.UTF_8); }
        String header(String name) { return headers.getFirst(name); }
        boolean successful() { return status >= 200 && status < 300; }
    }
}
