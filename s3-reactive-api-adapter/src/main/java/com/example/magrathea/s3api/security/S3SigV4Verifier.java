package com.example.magrathea.s3api.security;

import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.util.MultiValueMap;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public final class S3SigV4Verifier {

    private static final String ALGORITHM = "AWS4-HMAC-SHA256";
    private static final DateTimeFormatter AMZ_DATE = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter SHORT_DATE = DateTimeFormatter.BASIC_ISO_DATE.withZone(ZoneOffset.UTC);

    private final S3SecurityProperties properties;
    private final S3CredentialStore credentialStore;
    private final Clock clock;

    public S3SigV4Verifier(S3SecurityProperties properties, S3CredentialStore credentialStore) {
        this(properties, credentialStore, Clock.systemUTC());
    }

    S3SigV4Verifier(S3SecurityProperties properties, S3CredentialStore credentialStore, Clock clock) {
        this.properties = properties;
        this.credentialStore = credentialStore;
        this.clock = clock;
    }

    public VerificationResult verify(ServerHttpRequest request) {
        String authorization = request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authorization == null || authorization.isBlank()) {
            if (request.getQueryParams().containsKey("X-Amz-Algorithm")) {
                return verifyPresignedQuery(request);
            }
            return VerificationResult.denied("AccessDenied", "Anonymous requests are not allowed in secured S3 mode");
        }
        if (!authorization.startsWith(ALGORITHM + " ")) {
            return VerificationResult.denied("InvalidArgument", "Unsupported authorization algorithm");
        }

        Map<String, String> auth = parseAuthorization(authorization.substring((ALGORITHM + " ").length()));
        String credential = auth.get("Credential");
        String signedHeaders = auth.get("SignedHeaders");
        String signature = auth.get("Signature");
        if (credential == null || signedHeaders == null || signature == null) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Missing SigV4 authorization field");
        }

        CredentialScope scope = CredentialScope.parse(credential);
        if (scope == null) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Invalid credential scope");
        }
        if (!properties.getRegion().equals(scope.region())) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Credential scope region does not match server region");
        }
        if (!"s3".equals(scope.service()) || !"aws4_request".equals(scope.terminal())) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Credential scope must target s3/aws4_request");
        }

        Optional<S3CredentialStore.Credential> credentialEntry = credentialStore.findByAccessKey(scope.accessKey());
        if (credentialEntry.isEmpty()) {
            return VerificationResult.denied("InvalidAccessKeyId", "The AWS access key Id you provided does not exist in our records");
        }

        String amzDate = request.getHeaders().getFirst("X-Amz-Date");
        if (amzDate == null || amzDate.isBlank()) {
            return VerificationResult.denied("AccessDenied", "Missing X-Amz-Date header");
        }
        Instant requestTime;
        try {
            requestTime = AMZ_DATE.parse(amzDate, Instant::from);
        } catch (DateTimeParseException ex) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Invalid X-Amz-Date header");
        }
        long skew = Math.abs(Duration.between(Instant.now(clock), requestTime).toSeconds());
        if (skew > properties.getAllowedClockSkewSeconds()) {
            return VerificationResult.denied("RequestTimeTooSkewed", "The difference between the request time and the current time is too large");
        }

        String payloadHash = request.getHeaders().getFirst("X-Amz-Content-SHA256");
        if (payloadHash == null || payloadHash.isBlank()) {
            payloadHash = "UNSIGNED-PAYLOAD";
        }
        // The header value participates in the SigV4 canonical request here. Exact request-body
        // replay validation is performed by S3SecurityWebFilter after the signature has been accepted.

        List<String> signedHeaderNames = Arrays.stream(signedHeaders.split(";"))
            .map(s -> s.toLowerCase(Locale.ROOT).trim())
            .filter(s -> !s.isBlank())
            .toList();
        if (signedHeaderNames.isEmpty()) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "SignedHeaders is empty");
        }
        for (String headerName : signedHeaderNames) {
            if (request.getHeaders().getFirst(headerName) == null && !"host".equals(headerName)) {
                return VerificationResult.denied("SignatureDoesNotMatch", "Signed header is missing: " + headerName);
            }
        }

        String scopeString = scope.date() + "/" + scope.region() + "/" + scope.service() + "/" + scope.terminal();
        String canonicalRequest = canonicalRequest(request, signedHeaderNames, signedHeaders, payloadHash);
        String stringToSign = String.join("\n",
            ALGORITHM,
            amzDate,
            scopeString,
            sha256Hex(canonicalRequest));
        byte[] signingKey = signingKey(credentialEntry.get().secretKey(), scope.date(), scope.region(), scope.service());
        String expectedSignature = hmacHex(signingKey, stringToSign);
        if (!constantTimeEquals(expectedSignature, signature)) {
            return VerificationResult.denied("SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided");
        }

        return VerificationResult.allowed(
            credentialEntry.get(),
            new ChunkSigningContext(signingKey, amzDate, scopeString, expectedSignature));
    }

    private VerificationResult verifyPresignedQuery(ServerHttpRequest request) {
        Map<String, List<String>> query = decodeRawQueryParams(request);
        String algorithm = firstParam(query, "X-Amz-Algorithm");
        if (!ALGORITHM.equals(algorithm)) {
            return VerificationResult.denied("AuthorizationQueryParametersError",
                "X-Amz-Algorithm must be AWS4-HMAC-SHA256");
        }
        String credential = firstParam(query, "X-Amz-Credential");
        String amzDate = firstParam(query, "X-Amz-Date");
        String expiresRaw = firstParam(query, "X-Amz-Expires");
        String signedHeaders = firstParam(query, "X-Amz-SignedHeaders");
        String signature = firstParam(query, "X-Amz-Signature");
        if (isBlank(credential) || isBlank(amzDate) || isBlank(expiresRaw)
                || isBlank(signedHeaders) || isBlank(signature)) {
            return VerificationResult.denied("AuthorizationQueryParametersError",
                "Missing required SigV4 presigned query parameter");
        }

        long expiresSeconds;
        try {
            expiresSeconds = Long.parseLong(expiresRaw.trim());
        } catch (NumberFormatException ex) {
            return VerificationResult.denied("AuthorizationQueryParametersError",
                "X-Amz-Expires must be an integer number of seconds");
        }
        if (expiresSeconds < 1 || expiresSeconds > 604_800L) {
            return VerificationResult.denied("AuthorizationQueryParametersError",
                "X-Amz-Expires must be between 1 and 604800 seconds");
        }

        String maxLenRaw = firstParam(query, "X-Magrathea-Max-Content-Length");
        if (maxLenRaw != null && !maxLenRaw.isBlank()) {
            try {
                long maxBytes = Long.parseLong(maxLenRaw.trim());
                long contentLen = request.getHeaders().getContentLength();
                if (maxBytes >= 0 && contentLen > maxBytes) {
                    return VerificationResult.denied("EntityTooLarge",
                        "Upload exceeds presigned maximum content length");
                }
            } catch (NumberFormatException ex) {
                return VerificationResult.denied("AuthorizationQueryParametersError",
                    "Invalid X-Magrathea-Max-Content-Length parameter");
            }
        }

        CredentialScope scope = CredentialScope.parse(credential);
        if (scope == null) {
            return VerificationResult.denied("AuthorizationQueryParametersError", "Invalid credential scope");
        }
        if (!properties.getRegion().equals(scope.region())) {
            return VerificationResult.denied("AuthorizationQueryParametersError",
                "Credential scope region does not match server region");
        }
        if (!"s3".equals(scope.service()) || !"aws4_request".equals(scope.terminal())) {
            return VerificationResult.denied("AuthorizationQueryParametersError",
                "Credential scope must target s3/aws4_request");
        }

        Optional<S3CredentialStore.Credential> credentialEntry = credentialStore.findByAccessKey(scope.accessKey());
        if (credentialEntry.isEmpty()) {
            return VerificationResult.denied("InvalidAccessKeyId",
                "The AWS access key Id you provided does not exist in our records");
        }

        Instant requestTime;
        try {
            requestTime = AMZ_DATE.parse(amzDate, Instant::from);
        } catch (DateTimeParseException ex) {
            return VerificationResult.denied("AuthorizationQueryParametersError", "Invalid X-Amz-Date parameter");
        }
        Instant now = Instant.now(clock);
        if (requestTime.isAfter(now.plusSeconds(properties.getAllowedClockSkewSeconds()))) {
            return VerificationResult.denied("AccessDenied", "Request is not yet valid");
        }
        if (!now.isBefore(requestTime.plusSeconds(expiresSeconds))) {
            return VerificationResult.denied("AccessDenied", "Request has expired");
        }

        String normalizedSignedHeaders = Arrays.stream(signedHeaders.split(";"))
            .map(s -> s.toLowerCase(Locale.ROOT).trim())
            .filter(s -> !s.isBlank())
            .sorted()
            .collect(Collectors.joining(";"));
        List<String> signedHeaderNames = normalizedSignedHeaders.isEmpty()
            ? List.of()
            : Arrays.asList(normalizedSignedHeaders.split(";"));
        if (signedHeaderNames.isEmpty()) {
            return VerificationResult.denied("AuthorizationQueryParametersError", "X-Amz-SignedHeaders is empty");
        }
        for (String headerName : signedHeaderNames) {
            if (request.getHeaders().getFirst(headerName) == null && !"host".equals(headerName)) {
                return VerificationResult.denied("SignatureDoesNotMatch", "Signed header is missing: " + headerName);
            }
        }

        String payloadHash = request.getHeaders().getFirst("X-Amz-Content-SHA256");
        if (payloadHash == null || payloadHash.isBlank() || !signedHeaderNames.contains("x-amz-content-sha256")) {
            payloadHash = "UNSIGNED-PAYLOAD";
        }

        String scopeString = scope.date() + "/" + scope.region() + "/" + scope.service() + "/" + scope.terminal();
        String canonicalRequest = String.join("\n",
            request.getMethod().name(),
            canonicalUri(request.getURI()),
            canonicalQueryStringExcludingSignature(query),
            canonicalHeaders(request, signedHeaderNames),
            signedHeaders.toLowerCase(Locale.ROOT),
            payloadHash);
        String stringToSign = String.join("\n",
            ALGORITHM,
            amzDate,
            scopeString,
            sha256Hex(canonicalRequest));
        byte[] signingKey = signingKey(credentialEntry.get().secretKey(), scope.date(), scope.region(), scope.service());
        String expectedSignature = hmacHex(signingKey, stringToSign);
        if (!constantTimeEquals(expectedSignature, signature)) {
            return VerificationResult.denied("SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided");
        }

        return VerificationResult.allowed(credentialEntry.get());
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static String firstParam(Map<String, List<String>> params, String key) {
        List<String> values = params.get(key);
        return (values == null || values.isEmpty()) ? null : values.getFirst();
    }

    private static Map<String, List<String>> decodeRawQueryParams(ServerHttpRequest request) {
        Map<String, List<String>> decoded = new java.util.LinkedHashMap<>();
        String rawQuery = request.getURI().getRawQuery();
        if (rawQuery != null && !rawQuery.isEmpty()) {
            for (String pair : rawQuery.split("&")) {
                if (pair.isEmpty()) continue;
                int eq = pair.indexOf('=');
                String rawKey = eq >= 0 ? pair.substring(0, eq) : pair;
                String rawVal = eq >= 0 ? pair.substring(eq + 1) : "";
                String key = java.net.URLDecoder.decode(rawKey, StandardCharsets.UTF_8);
                String val = java.net.URLDecoder.decode(rawVal, StandardCharsets.UTF_8);
                decoded.computeIfAbsent(key, k -> new ArrayList<>()).add(val);
            }
            return decoded;
        }
        request.getQueryParams().forEach((k, vals) -> {
            List<String> list = decoded.computeIfAbsent(
                java.net.URLDecoder.decode(k, StandardCharsets.UTF_8), key -> new ArrayList<>());
            if (vals != null) {
                vals.forEach(v -> list.add(v == null ? "" : java.net.URLDecoder.decode(v, StandardCharsets.UTF_8)));
            }
        });
        return decoded;
    }

    private static String canonicalQueryStringExcludingSignature(Map<String, List<String>> params) {
        List<String> pairs = new ArrayList<>();
        params.forEach((key, values) -> {
            if ("X-Amz-Signature".equals(key)) {
                return;
            }
            if (values == null || values.isEmpty()) {
                pairs.add(encode(key) + "=");
            } else {
                values.forEach(value -> pairs.add(encode(key) + "=" + encode(value == null ? "" : value)));
            }
        });
        return pairs.stream().sorted().collect(Collectors.joining("&"));
    }

    private static Map<String, String> parseAuthorization(String value) {
        Map<String, String> fields = new HashMap<>();
        for (String part : value.split(",")) {
            int idx = part.indexOf('=');
            if (idx > 0) {
                fields.put(part.substring(0, idx).trim(), part.substring(idx + 1).trim());
            }
        }
        return fields;
    }

    private static String canonicalRequest(ServerHttpRequest request, List<String> signedHeaderNames,
                                           String signedHeaders, String payloadHash) {
        return String.join("\n",
            request.getMethod().name(),
            canonicalUri(request.getURI()),
            canonicalQueryString(request.getQueryParams()),
            canonicalHeaders(request, signedHeaderNames),
            signedHeaders,
            payloadHash);
    }

    private static String canonicalUri(URI uri) {
        String rawPath = uri.getRawPath();
        return rawPath == null || rawPath.isBlank() ? "/" : rawPath;
    }

    private static String canonicalQueryString(MultiValueMap<String, String> params) {
        List<String> pairs = new ArrayList<>();
        params.forEach((key, values) -> {
            if (values == null || values.isEmpty()) {
                pairs.add(encode(key) + "=");
            } else {
                values.forEach(value -> pairs.add(encode(key) + "=" + encode(value == null ? "" : value)));
            }
        });
        return pairs.stream().sorted().collect(Collectors.joining("&"));
    }

    private static String canonicalHeaders(ServerHttpRequest request, List<String> signedHeaderNames) {
        HttpHeaders headers = request.getHeaders();
        return signedHeaderNames.stream()
            .sorted(Comparator.naturalOrder())
            .map(name -> name + ":" + normalizeHeaderValue(headerValue(headers, request, name)) + "\n")
            .collect(Collectors.joining());
    }

    private static String headerValue(HttpHeaders headers, ServerHttpRequest request, String lowerName) {
        if ("host".equals(lowerName)) {
            String host = headers.getFirst(HttpHeaders.HOST);
            if (host != null && !host.isBlank()) {
                return host;
            }
            return request.getURI().getAuthority();
        }
        for (Map.Entry<String, List<String>> entry : headers.headerSet()) {
            if (entry.getKey().equalsIgnoreCase(lowerName)) {
                return String.join(",", entry.getValue());
            }
        }
        return "";
    }

    private static String normalizeHeaderValue(String value) {
        return value == null ? "" : value.trim().replaceAll("\\s+", " ");
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
            .replace("+", "%20")
            .replace("%7E", "~");
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static byte[] signingKey(String secretKey, String date, String region, String service) {
        byte[] kDate = hmac(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmac(kDate, region);
        byte[] kService = hmac(kRegion, service);
        return hmac(kService, "aws4_request");
    }

    private static String hmacHex(byte[] key, String data) {
        return HexFormat.of().formatHex(hmac(key, data));
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static boolean constantTimeEquals(String left, String right) {
        if (left == null || right == null) {
            return false;
        }
        return MessageDigest.isEqual(left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8));
    }

    private record CredentialScope(String accessKey, String date, String region, String service, String terminal) {
        static CredentialScope parse(String credential) {
            String[] parts = credential.split("/");
            if (parts.length != 5) {
                return null;
            }
            try {
                LocalDate.parse(parts[1], DateTimeFormatter.BASIC_ISO_DATE);
            } catch (DateTimeParseException e) {
                return null;
            }
            return new CredentialScope(parts[0], parts[1], parts[2], parts[3], parts[4]);
        }
    }

    public record ChunkSigningContext(
            byte[] signingKey,
            String amzDate,
            String credentialScope,
            String seedSignature) {
    }

    public record VerificationResult(
            boolean allowed,
            String principal,
            String accessKey,
            String principalArn,
            String accountId,
            String errorCode,
            String message,
            ChunkSigningContext chunkSigningContext) {
        public VerificationResult(
                boolean allowed,
                String principal,
                String accessKey,
                String principalArn,
                String accountId,
                String errorCode,
                String message) {
            this(allowed, principal, accessKey, principalArn, accountId, errorCode, message, null);
        }

        public VerificationResult(boolean allowed, String principal, String errorCode, String message) {
            this(allowed, principal, null, null, null, errorCode, message, null);
        }

        static VerificationResult allowed(String principal) {
            return new VerificationResult(true, principal, null, null, null, null, null, null);
        }

        static VerificationResult allowed(S3CredentialStore.Credential credential) {
            return allowed(credential, null);
        }

        static VerificationResult allowed(
                S3CredentialStore.Credential credential,
                ChunkSigningContext chunkSigningContext) {
            return new VerificationResult(
                true,
                credential.principal(),
                credential.accessKey(),
                credential.principalArn(),
                credential.accountId(),
                null,
                null,
                chunkSigningContext);
        }

        static VerificationResult denied(String errorCode, String message) {
            return new VerificationResult(false, null, null, null, null, errorCode, message, null);
        }
    }
}
