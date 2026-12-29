package com.example.magrathea.s3api.security;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.mock.http.server.reactive.MockServerHttpRequest;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class S3PresignedUrlVerifierTest {

    private static final Instant FIXED_NOW = Instant.parse("2026-12-29T12:00:00Z");

    @Test
    void verifiesValidGetAndPutPresignedUrlsAndRejectsExpiredOrOversizedUploads() {
        S3SecurityProperties props = new S3SecurityProperties();
        props.setEnabled(true);
        props.setRegion("us-east-1");
        S3SecurityProperties.Credential cred = new S3SecurityProperties.Credential();
        cred.setAccessKey("AKIAIOSFODNN7EXAMPLE");
        cred.setSecretKey("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        cred.setPrincipal("alice");
        props.setCredentials(List.of(cred));

        S3SigV4Verifier verifier = new S3SigV4Verifier(
            props,
            new S3CredentialStore(props),
            Clock.fixed(FIXED_NOW, ZoneOffset.UTC));

        String validGetUrl = buildPresignedUrl(
            "GET",
            "localhost:8080",
            "/workspace/docs/report.pdf",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "us-east-1",
            "20261229T115500Z",
            900,
            Map.of());
        MockServerHttpRequest getReq = MockServerHttpRequest.method(HttpMethod.GET, URI.create(validGetUrl))
            .header(HttpHeaders.HOST, "localhost:8080")
            .build();
        S3SigV4Verifier.VerificationResult getResult = verifier.verify(getReq);
        assertThat(getResult.allowed()).isTrue();
        assertThat(getResult.principal()).isEqualTo("alice");

        // Expired presigned URL (issued 20m ago with 300s expiry)
        String expiredUrl = buildPresignedUrl(
            "GET",
            "localhost:8080",
            "/workspace/docs/report.pdf",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "us-east-1",
            "20261229T114000Z",
            300,
            Map.of());
        MockServerHttpRequest expiredReq = MockServerHttpRequest.method(HttpMethod.GET, URI.create(expiredUrl))
            .header(HttpHeaders.HOST, "localhost:8080")
            .build();
        S3SigV4Verifier.VerificationResult expiredResult = verifier.verify(expiredReq);
        assertThat(expiredResult.allowed()).isFalse();
        assertThat(expiredResult.errorCode()).isEqualTo("AccessDenied");

        // Presigned PUT with X-Magrathea-Max-Content-Length upload cap
        String cappedPutUrl = buildPresignedUrl(
            "PUT",
            "localhost:8080",
            "/workspace/uploads/photo.jpg",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            "us-east-1",
            "20261229T120000Z",
            600,
            Map.of("X-Magrathea-Max-Content-Length", "1024"));
        MockServerHttpRequest oversizedPut = MockServerHttpRequest.method(HttpMethod.PUT, URI.create(cappedPutUrl))
            .header(HttpHeaders.HOST, "localhost:8080")
            .header(HttpHeaders.CONTENT_LENGTH, "4096")
            .build();
        S3SigV4Verifier.VerificationResult oversizedResult = verifier.verify(oversizedPut);
        assertThat(oversizedResult.allowed()).isFalse();
        assertThat(oversizedResult.errorCode()).isEqualTo("EntityTooLarge");

        MockServerHttpRequest allowedPut = MockServerHttpRequest.method(HttpMethod.PUT, URI.create(cappedPutUrl))
            .header(HttpHeaders.HOST, "localhost:8080")
            .header(HttpHeaders.CONTENT_LENGTH, "512")
            .build();
        assertThat(verifier.verify(allowedPut).allowed()).isTrue();
    }

    @Test
    void stripsPresignedQueryParametersWithoutTouchingSubresourceRoutes() {
        assertThat(S3ServerSideEncryptionWebFilter.stripPresignedQueryParameters(null)).isEmpty();
        assertThat(S3ServerSideEncryptionWebFilter.stripPresignedQueryParameters(
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=abc&X-Amz-Date=20261229T120000Z"
                + "&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Magrathea-Max-Content-Length=1048576"
                + "&X-Amz-Signature=deadbeef"))
            .isEmpty();
        assertThat(S3ServerSideEncryptionWebFilter.stripPresignedQueryParameters(
            "versionId=v-123&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef"))
            .containsExactly("versionId=v-123");
        assertThat(S3ServerSideEncryptionWebFilter.stripPresignedQueryParameters(
            "tagging&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=deadbeef"))
            .containsExactly("tagging");
    }

    private static String buildPresignedUrl(
            String method,
            String host,
            String path,
            String accessKey,
            String secretKey,
            String region,
            String amzDate,
            int expiresSeconds,
            Map<String, String> extraParams) {
        String date = amzDate.substring(0, 8);
        String scope = date + "/" + region + "/s3/aws4_request";
        Map<String, String> params = new TreeMap<>();
        params.put("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
        params.put("X-Amz-Credential", accessKey + "/" + scope);
        params.put("X-Amz-Date", amzDate);
        params.put("X-Amz-Expires", String.valueOf(expiresSeconds));
        params.put("X-Amz-SignedHeaders", "host");
        params.putAll(extraParams);

        String canonicalQuery = params.entrySet().stream()
            .map(e -> encode(e.getKey()) + "=" + encode(e.getValue()))
            .sorted()
            .collect(Collectors.joining("&"));
        String canonicalRequest = String.join("\n",
            method,
            path,
            canonicalQuery,
            "host:" + host + "\n",
            "host",
            "UNSIGNED-PAYLOAD");
        String stringToSign = String.join("\n",
            "AWS4-HMAC-SHA256",
            amzDate,
            scope,
            sha256Hex(canonicalRequest));
        byte[] kDate = hmac(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmac(kDate, region);
        byte[] kService = hmac(kRegion, "s3");
        byte[] kSigning = hmac(kService, "aws4_request");
        String sig = HexFormat.of().formatHex(hmac(kSigning, stringToSign));
        return "http://" + host + path + "?" + canonicalQuery + "&X-Amz-Signature=" + sig;
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
            .replace("+", "%20")
            .replace("%7E", "~");
    }

    private static String sha256Hex(String value) {
        try {
            return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
