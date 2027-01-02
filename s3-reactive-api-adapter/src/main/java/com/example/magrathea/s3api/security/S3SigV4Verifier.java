package com.example.magrathea.s3api.security;

import org.springframework.http.HttpHeaders;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.util.MultiValueMap;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.DateTimeException;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public final class S3SigV4Verifier {

    private static final String ALGORITHM = "AWS4-HMAC-SHA256";
    private static final DateTimeFormatter AMZ_DATE = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").withZone(ZoneOffset.UTC);
    private static final int MAX_SIGNING_KEY_CACHE_ENTRIES = 4096;

    private static final ConcurrentHashMap<SigningKeyCacheKey, CachedSigningKey> SIGNING_KEY_CACHE =
        new ConcurrentHashMap<>(64);

    private static final ThreadLocal<MessageDigest> THREAD_LOCAL_SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    });

    private static final ThreadLocal<Mac> THREAD_LOCAL_HMAC_SHA256 = ThreadLocal.withInitial(() -> {
        try {
            return Mac.getInstance("HmacSHA256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    });

    private record SigningKeyCacheKey(
            String accessKey,
            String secretKey,
            String date,
            String region,
            String service) {
    }

    private record CachedSigningKey(byte[] rawKey, SecretKeySpec macKeySpec) {
    }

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
        return verifyInternal(request, null);
    }

    public VerificationResult verifyQueryRequest(ServerHttpRequest request, byte[] rawBody) {
        String bodyHash = sha256HexBytes(rawBody == null ? new byte[0] : rawBody);
        return verifyInternal(request, bodyHash);
    }

    private static String sha256HexBytes(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private VerificationResult verifyInternal(ServerHttpRequest request, String computedBodyHash) {
        String authorization = request.getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authorization == null || authorization.isBlank()) {
            Map<String, List<String>> query = decodeRawQueryParams(request);
            if (firstParam(query, "X-Amz-Algorithm") != null) {
                return verifyPresignedQuery(request);
            }
            if (firstParam(query, "AWSAccessKeyId") != null || firstParam(query, "Signature") != null) {
                return verifySigV2PresignedQuery(request, query);
            }
            return VerificationResult.denied("AccessDenied", "Anonymous requests are not allowed in secured S3 mode");
        }
        if (authorization.startsWith("AWS ")) {
            return verifySigV2(request, authorization.substring(4).trim());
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
        if (!isAllowedRegion(scope.region())) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Credential scope region does not match server region");
        }
        if ((!"s3".equals(scope.service())
                && !"s3control".equals(scope.service())
                && !"iam".equals(scope.service())
                && !"sts".equals(scope.service())
                && !"sns".equals(scope.service()))
                || !"aws4_request".equals(scope.terminal())) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "Credential scope must target s3/aws4_request");
        }

        Optional<S3CredentialStore.Credential> credentialEntry = credentialStore.findByAccessKey(scope.accessKey());
        if (credentialEntry.isEmpty()) {
            return VerificationResult.denied("InvalidAccessKeyId", "The AWS access key Id you provided does not exist in our records");
        }
        VerificationResult stsTokenFailure = verifyTemporaryStsToken(
            credentialEntry.get(),
            request.getHeaders().getFirst("X-Amz-Security-Token"));
        if (stsTokenFailure != null) {
            return stsTokenFailure;
        }

        String amzDate = request.getHeaders().getFirst("X-Amz-Date");
        Instant requestTime;
        String stringToSignDate;
        if (amzDate != null && !amzDate.isBlank()) {
            try {
                requestTime = AMZ_DATE.parse(amzDate, Instant::from);
            } catch (DateTimeParseException ex) {
                return VerificationResult.denied("AuthorizationHeaderMalformed", "Invalid X-Amz-Date header");
            }
            stringToSignDate = amzDate;
        } else {
            String httpDate = request.getHeaders().getFirst(HttpHeaders.DATE);
            if (httpDate == null || httpDate.isBlank()) {
                return VerificationResult.denied("AccessDenied", "Missing X-Amz-Date header");
            }
            requestTime = parseHttpDateHeader(httpDate);
            if (requestTime == null) {
                return VerificationResult.denied("AuthorizationHeaderMalformed", "Invalid Date header");
            }
            stringToSignDate = AMZ_DATE.format(requestTime);
        }
        long skew = Math.abs(Duration.between(Instant.now(clock), requestTime).toSeconds());
        if (skew > properties.getAllowedClockSkewSeconds()) {
            return VerificationResult.denied("RequestTimeTooSkewed", "The difference between the request time and the current time is too large");
        }

        String payloadHash = request.getHeaders().getFirst("X-Amz-Content-SHA256");
        if (payloadHash == null || payloadHash.isBlank()) {
            payloadHash = computedBodyHash != null ? computedBodyHash : "UNSIGNED-PAYLOAD";
        }
        // The header value participates in the SigV4 canonical request here. Exact request-body
        // replay validation is performed by S3SecurityWebFilter after the signature has been accepted.

        List<String> signedHeaderNames = parseSignedHeaderNames(signedHeaders);
        if (signedHeaderNames.isEmpty()) {
            return VerificationResult.denied("AuthorizationHeaderMalformed", "SignedHeaders is empty");
        }
        HttpHeaders requestHeaders = request.getHeaders();
        for (String headerName : signedHeaderNames) {
            if (requestHeaders.getFirst(headerName) == null && !"host".equals(headerName)) {
                return VerificationResult.denied("SignatureDoesNotMatch", "Signed header is missing: " + headerName);
            }
        }
        String unsignedAmzHeader = findUnsignedAmzHeader(requestHeaders, signedHeaderNames, false);
        if (unsignedAmzHeader != null) {
            return VerificationResult.denied("AccessDenied",
                "There were headers present in the request which were not signed: " + unsignedAmzHeader);
        }

        String scopeString = scope.date() + "/" + scope.region() + "/" + scope.service() + "/" + scope.terminal();
        String canonicalRequest = canonicalRequest(request, signedHeaderNames, signedHeaders, payloadHash);
        String stringToSign = ALGORITHM + "\n" + stringToSignDate + "\n" + scopeString + "\n" + sha256Hex(canonicalRequest);
        CachedSigningKey cachedKey = cachedSigningKey(
            credentialEntry.get().accessKey(),
            credentialEntry.get().secretKey(),
            scope.date(),
            scope.region(),
            scope.service());
        String expectedSignature = hmacHex(cachedKey.macKeySpec(), stringToSign);
        if (!constantTimeEquals(expectedSignature, signature)) {
            String utf8CanonicalRequest = canonicalRequestWithDecodedUtf8Headers(
                request, signedHeaderNames, signedHeaders, payloadHash);
            if (utf8CanonicalRequest != null) {
                String altStringToSign = ALGORITHM + "\n" + stringToSignDate + "\n" + scopeString
                    + "\n" + sha256Hex(utf8CanonicalRequest);
                String altExpectedSignature = hmacHex(cachedKey.macKeySpec(), altStringToSign);
                if (constantTimeEquals(altExpectedSignature, signature)) {
                    expectedSignature = altExpectedSignature;
                } else {
                    return VerificationResult.denied("SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided");
                }
            } else {
                return VerificationResult.denied("SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided");
            }
        }

        return VerificationResult.allowed(
            credentialEntry.get(),
            new ChunkSigningContext(cachedKey.rawKey(), stringToSignDate, scopeString, expectedSignature));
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
            return VerificationResult.denied("AccessDenied",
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
        if (!isAllowedRegion(scope.region())) {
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
        String presignedStsToken = firstParam(query, "X-Amz-Security-Token");
        if (presignedStsToken == null || presignedStsToken.isBlank()) {
            presignedStsToken = request.getHeaders().getFirst("X-Amz-Security-Token");
        }
        VerificationResult stsTokenFailure = verifyTemporaryStsToken(
            credentialEntry.get(), presignedStsToken);
        if (stsTokenFailure != null) {
            return stsTokenFailure;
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
        String unsignedAmzHeader = findUnsignedAmzHeader(request.getHeaders(), signedHeaderNames, true);
        if (unsignedAmzHeader != null) {
            return VerificationResult.denied("AccessDenied",
                "There were headers present in the request which were not signed: " + unsignedAmzHeader);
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
        String stringToSign = ALGORITHM + "\n" + amzDate + "\n" + scopeString + "\n" + sha256Hex(canonicalRequest);
        CachedSigningKey cachedKey = cachedSigningKey(
            credentialEntry.get().accessKey(),
            credentialEntry.get().secretKey(),
            scope.date(),
            scope.region(),
            scope.service());
        String expectedSignature = hmacHex(cachedKey.macKeySpec(), stringToSign);
        if (!constantTimeEquals(expectedSignature, signature)) {
            return VerificationResult.denied("SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided");
        }

        return VerificationResult.allowed(credentialEntry.get());
    }

    private boolean isAllowedRegion(String scopeRegion) {
        if (properties.getRegion().equals(scopeRegion)) {
            return true;
        }
        return "us-east-1".equals(properties.getRegion())
            && ("default".equals(scopeRegion) || scopeRegion.isEmpty());
    }

    private static String findUnsignedAmzHeader(
            HttpHeaders headers, List<String> signedHeaderNames, boolean presigned) {
        for (String name : headers.headerNames()) {
            String lower = name.toLowerCase(Locale.ROOT);
            if (!lower.startsWith("x-amz-")) {
                continue;
            }
            if (!presigned && ("x-amz-content-sha256".equals(lower)
                    || "x-amz-expected-bucket-owner".equals(lower))) {
                continue;
            }
            if (!signedHeaderNames.contains(lower)) {
                return lower;
            }
        }
        return null;
    }

    private static final java.util.Set<String> SIGV2_SUBRESOURCES = java.util.Set.of(
        "acl", "cors", "delete", "legal-hold", "lifecycle", "location", "logging",
        "notification", "object-lock", "partNumber", "policy", "requestPayment",
        "response-cache-control", "response-content-disposition", "response-content-encoding",
        "response-content-language", "response-content-type", "response-expires",
        "restore", "retention", "tagging", "torrent", "uploadId", "uploads",
        "versionId", "versioning", "versions", "website");

    private VerificationResult verifySigV2PresignedQuery(ServerHttpRequest request, Map<String, List<String>> query) {
        String accessKey = firstParam(query, "AWSAccessKeyId");
        String providedSignature = firstParam(query, "Signature");
        String expiresRaw = firstParam(query, "Expires");
        if (isBlank(accessKey) || isBlank(providedSignature) || isBlank(expiresRaw)) {
            return VerificationResult.denied("AccessDenied",
                "Query-string authentication requires the Signature, Expires and AWSAccessKeyId parameters");
        }
        long expiresEpoch;
        try {
            expiresEpoch = Long.parseLong(expiresRaw.trim());
        } catch (NumberFormatException ex) {
            return VerificationResult.denied("AccessDenied", "Invalid Expires query parameter");
        }
        if (Instant.now(clock).getEpochSecond() > expiresEpoch) {
            return VerificationResult.denied("AccessDenied", "Request has expired");
        }
        Optional<S3CredentialStore.Credential> credentialEntry = credentialStore.findByAccessKey(accessKey.trim());
        if (credentialEntry.isEmpty()) {
            return VerificationResult.denied("InvalidAccessKeyId",
                "The AWS access key Id you provided does not exist in our records");
        }
        String stsToken = firstParam(query, "x-amz-security-token");
        if (isBlank(stsToken)) {
            stsToken = request.getHeaders().getFirst("x-amz-security-token");
        }
        VerificationResult stsFailure = verifyTemporaryStsToken(credentialEntry.get(), stsToken);
        if (stsFailure != null) {
            return stsFailure;
        }
        HttpHeaders headers = request.getHeaders();
        String method = request.getMethod().name();
        String contentMd5 = headers.getFirst("Content-MD5");
        if (contentMd5 == null) contentMd5 = "";
        String contentType = headers.getFirst(HttpHeaders.CONTENT_TYPE);
        if (contentType == null) contentType = "";
        java.util.TreeMap<String, List<String>> amzHeaders = new java.util.TreeMap<>();
        headers.forEach((name, values) -> {
            String lower = name.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-")) {
                amzHeaders.computeIfAbsent(lower, k -> new ArrayList<>()).addAll(values);
            }
        });
        query.forEach((name, values) -> {
            String lower = name.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-") && !amzHeaders.containsKey(lower)) {
                amzHeaders.computeIfAbsent(lower, k -> new ArrayList<>()).addAll(values);
            }
        });
        StringBuilder amzSb = new StringBuilder();
        amzHeaders.forEach((name, values) -> {
            amzSb.append(name).append(':');
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) amzSb.append(',');
                appendNormalizedHeaderValue(amzSb, values.get(i));
            }
            amzSb.append('\n');
        });
        boolean matched = false;
        for (String canonicalResource : candidateSigV2Resources(request.getURI())) {
            String stringToSign = method + "\n" + contentMd5 + "\n" + contentType + "\n"
                + expiresRaw.trim() + "\n" + amzSb + canonicalResource;
            String expectedSignature = hmacSha1Base64(credentialEntry.get().secretKey(), stringToSign);
            if (constantTimeEquals(expectedSignature, providedSignature.trim())) {
                matched = true;
                break;
            }
        }
        if (!matched) {
            return VerificationResult.denied("SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided");
        }
        return VerificationResult.allowed(credentialEntry.get());
    }

    private VerificationResult verifySigV2(ServerHttpRequest request, String authPayload) {
        int colon = authPayload.indexOf(':');
        if (colon <= 0 || colon >= authPayload.length() - 1 || authPayload.indexOf(':', colon + 1) >= 0) {
            return VerificationResult.denied("InvalidArgument", "Invalid AWS2 authorization header");
        }
        String accessKey = authPayload.substring(0, colon).trim();
        String providedSignature = authPayload.substring(colon + 1).trim();
        if (accessKey.isEmpty() || providedSignature.isEmpty()) {
            return VerificationResult.denied("InvalidArgument", "Invalid AWS2 authorization header");
        }

        HttpHeaders headers = request.getHeaders();
        boolean hasAmzDateHeader = false;
        String amzDateValue = null;
        for (String name : headers.headerNames()) {
            if ("x-amz-date".equalsIgnoreCase(name)) {
                hasAmzDateHeader = true;
                amzDateValue = headers.getFirst(name);
                break;
            }
        }
        String rawDate = hasAmzDateHeader ? amzDateValue : headers.getFirst(HttpHeaders.DATE);
        if (rawDate == null || rawDate.isBlank()) {
            return VerificationResult.denied("AccessDenied", "Missing or empty Date/x-amz-date header");
        }
        Instant requestTime = parseHttpDateHeader(rawDate);
        if (requestTime == null || requestTime.isBefore(Instant.EPOCH)) {
            return VerificationResult.denied("AccessDenied", "Invalid Date/x-amz-date header");
        }
        long skew = Math.abs(Duration.between(Instant.now(clock), requestTime).toSeconds());
        if (skew > properties.getAllowedClockSkewSeconds()) {
            return VerificationResult.denied("RequestTimeTooSkewed",
                "The difference between the request time and the current time is too large");
        }

        Optional<S3CredentialStore.Credential> credentialEntry = credentialStore.findByAccessKey(accessKey);
        if (credentialEntry.isEmpty()) {
            return VerificationResult.denied("InvalidAccessKeyId",
                "The AWS access key Id you provided does not exist in our records");
        }

        String method = request.getMethod().name();
        String contentMd5 = headers.getFirst("Content-MD5");
        if (contentMd5 == null) {
            contentMd5 = "";
        }
        String contentType = headers.getFirst(HttpHeaders.CONTENT_TYPE);
        if (contentType == null) {
            contentType = "";
        }
        List<String> dateCandidates = new ArrayList<>(2);
        if (hasAmzDateHeader) {
            dateCandidates.add("");
            String stdDate = headers.getFirst(HttpHeaders.DATE);
            if (stdDate != null && !stdDate.isBlank()) {
                dateCandidates.add(stdDate.trim());
            }
        } else {
            dateCandidates.add(rawDate);
        }
        String canonicalAmzHeaders = buildSigV2AmzHeaders(headers);
        boolean matched = false;
        outer:
        for (String dateForStringToSign : dateCandidates) {
            for (String canonicalResource : candidateSigV2Resources(request.getURI())) {
                String stringToSign = method + "\n" + contentMd5 + "\n" + contentType + "\n"
                    + dateForStringToSign + "\n" + canonicalAmzHeaders + canonicalResource;
                String expectedSignature = hmacSha1Base64(credentialEntry.get().secretKey(), stringToSign);
                if (constantTimeEquals(expectedSignature, providedSignature)) {
                    matched = true;
                    break outer;
                }
            }
        }
        if (!matched) {
            return VerificationResult.denied("SignatureDoesNotMatch",
                "The request signature we calculated does not match the signature you provided");
        }
        return VerificationResult.allowed(credentialEntry.get());
    }

    private static String buildSigV2AmzHeaders(HttpHeaders headers) {
        java.util.TreeMap<String, List<String>> amzHeaders = new java.util.TreeMap<>();
        headers.forEach((name, values) -> {
            String lower = name.toLowerCase(Locale.ROOT);
            if (lower.startsWith("x-amz-")) {
                amzHeaders.computeIfAbsent(lower, k -> new ArrayList<>()).addAll(values);
            }
        });
        StringBuilder sb = new StringBuilder();
        amzHeaders.forEach((name, values) -> {
            sb.append(name).append(':');
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) sb.append(',');
                appendNormalizedHeaderValue(sb, values.get(i));
            }
            sb.append('\n');
        });
        return sb.toString();
    }

    private static List<String> candidateSigV2Resources(URI uri) {
        String base = buildSigV2Resource(uri);
        int q = base.indexOf('?');
        String pathPart = q >= 0 ? base.substring(0, q) : base;
        String querySuffix = q >= 0 ? base.substring(q) : "";
        if (pathPart.startsWith("/") && pathPart.length() > 1) {
            if (!pathPart.substring(1).contains("/")) {
                return List.of(base, pathPart + "/" + querySuffix);
            }
            if (pathPart.endsWith("/") && !pathPart.substring(1, pathPart.length() - 1).contains("/")) {
                return List.of(base, pathPart.substring(0, pathPart.length() - 1) + querySuffix);
            }
        }
        return List.of(base);
    }

    private static String buildSigV2Resource(URI uri) {
        String rawPath = uri.getRawPath();
        if (rawPath == null || rawPath.isEmpty()) {
            rawPath = "/";
        }
        String rawQuery = uri.getRawQuery();
        if (rawQuery == null || rawQuery.isEmpty()) {
            return rawPath;
        }
        java.util.TreeMap<String, String> matched = new java.util.TreeMap<>();
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) continue;
            int eq = pair.indexOf('=');
            String k = eq >= 0 ? pair.substring(0, eq) : pair;
            String decodedKey = java.net.URLDecoder.decode(k, StandardCharsets.UTF_8);
            if (SIGV2_SUBRESOURCES.contains(decodedKey)) {
                if (eq >= 0) {
                    String decodedVal = java.net.URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8);
                    matched.put(decodedKey, decodedKey + "=" + decodedVal);
                } else {
                    matched.put(decodedKey, decodedKey);
                }
            }
        }
        if (matched.isEmpty()) {
            return rawPath;
        }
        return rawPath + "?" + String.join("&", matched.values());
    }

    private static Instant parseHttpDateHeader(String raw) {
        String trimmed = raw.trim();
        try {
            return DateTimeFormatter.RFC_1123_DATE_TIME.withLocale(Locale.US).parse(trimmed, Instant::from);
        } catch (DateTimeParseException ignored) {
        }
        try {
            return AMZ_DATE.parse(trimmed, Instant::from);
        } catch (DateTimeParseException ignored) {
        }
        for (String pattern : new String[] {
            "EEE, dd MMM yyyy HH:mm:ss zzz",
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            "EEE MMM ppd HH:mm:ss yyyy"
        }) {
            try {
                DateTimeFormatter fmt = DateTimeFormatter.ofPattern(pattern, Locale.US).withZone(ZoneOffset.UTC);
                return fmt.parse(trimmed, Instant::from);
            } catch (DateTimeParseException ignored) {
            }
        }
        String withoutWeekday = trimmed.replaceFirst("^[A-Za-z]{3,9},\\s*", "");
        for (String pattern : new String[] {
            "dd MMM uuuu HH:mm:ss zzz",
            "d MMM uuuu HH:mm:ss zzz",
            "dd-MMM-uu HH:mm:ss zzz"
        }) {
            try {
                DateTimeFormatter fmt = DateTimeFormatter.ofPattern(pattern, Locale.US).withZone(ZoneOffset.UTC);
                return fmt.parse(withoutWeekday, Instant::from);
            } catch (DateTimeParseException ignored) {
            }
        }
        return null;
    }

    private static String hmacSha1Base64(String secretKey, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA1");
            mac.init(new SecretKeySpec(secretKey.getBytes(StandardCharsets.UTF_8), "HmacSHA1"));
            return java.util.Base64.getEncoder().encodeToString(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException("HmacSHA1 unavailable", e);
        }
    }

    private VerificationResult verifyTemporaryStsToken(
            S3CredentialStore.Credential credential,
            String providedSessionToken) {
        if (!credential.isTemporarySts()) {
            return null;
        }
        if (credential.expiresAt() != null && !Instant.now(clock).isBefore(credential.expiresAt())) {
            return VerificationResult.denied("ExpiredToken", "The provided token has expired");
        }
        if (providedSessionToken == null || providedSessionToken.isBlank()
                || !constantTimeEquals(credential.sessionToken(), providedSessionToken.trim())) {
            return VerificationResult.denied("InvalidToken",
                "The provided token is malformed or otherwise invalid");
        }
        return null;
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
        List<String[]> pairs = new ArrayList<>();
        params.forEach((key, values) -> {
            if ("X-Amz-Signature".equals(key)) {
                return;
            }
            String encKey = encode(key);
            if (values == null || values.isEmpty()) {
                pairs.add(new String[]{encKey, ""});
            } else {
                values.forEach(value -> pairs.add(new String[]{encKey, encode(value == null ? "" : value)}));
            }
        });
        pairs.sort((a, b) -> {
            int cmp = a[0].compareTo(b[0]);
            return cmp != 0 ? cmp : a[1].compareTo(b[1]);
        });
        return pairs.stream().map(p -> p[0] + "=" + p[1]).collect(Collectors.joining("&"));
    }

    private static List<String> parseSignedHeaderNames(String signedHeaders) {
        int len = signedHeaders.length();
        List<String> names = new ArrayList<>(6);
        int start = 0;
        for (int i = 0; i <= len; i++) {
            if (i == len || signedHeaders.charAt(i) == ';') {
                String token = signedHeaders.substring(start, i).trim();
                if (!token.isEmpty()) {
                    names.add(token.toLowerCase(Locale.ROOT));
                }
                start = i + 1;
            }
        }
        return names;
    }

    private static Map<String, String> parseAuthorization(String value) {
        Map<String, String> fields = new HashMap<>(4);
        int len = value.length();
        int start = 0;
        for (int i = 0; i <= len; i++) {
            if (i == len || value.charAt(i) == ',') {
                int eq = value.indexOf('=', start);
                if (eq > start && eq < i) {
                    fields.put(value.substring(start, eq).trim(), value.substring(eq + 1, i).trim());
                }
                start = i + 1;
            }
        }
        return fields;
    }

    private static String canonicalRequest(ServerHttpRequest request, List<String> signedHeaderNames,
                                           String signedHeaders, String payloadHash) {
        String method = request.getMethod().name();
        String uri = canonicalUri(request.getURI());
        String query = canonicalQueryString(request.getQueryParams());
        String headers = canonicalHeaders(request, signedHeaderNames, false);
        StringBuilder sb = new StringBuilder(
            method.length() + uri.length() + query.length() + headers.length()
                + signedHeaders.length() + payloadHash.length() + 5);
        sb.append(method).append('\n')
          .append(uri).append('\n')
          .append(query).append('\n')
          .append(headers).append('\n')
          .append(signedHeaders).append('\n')
          .append(payloadHash);
        return sb.toString();
    }

    private static String canonicalRequestWithDecodedUtf8Headers(
            ServerHttpRequest request, List<String> signedHeaderNames,
            String signedHeaders, String payloadHash) {
        HttpHeaders headers = request.getHeaders();
        boolean changed = false;
        for (String name : signedHeaderNames) {
            String raw = headerValue(headers, request, name);
            if (!raw.equals(decodeRawUtf8Latin1IfValid(raw))) {
                changed = true;
                break;
            }
        }
        if (!changed) {
            return null;
        }
        String method = request.getMethod().name();
        String uri = canonicalUri(request.getURI());
        String query = canonicalQueryString(request.getQueryParams());
        String decodedHeaders = canonicalHeaders(request, signedHeaderNames, true);
        return method + "\n" + uri + "\n" + query + "\n" + decodedHeaders + "\n" + signedHeaders + "\n" + payloadHash;
    }

    private static String decodeRawUtf8Latin1IfValid(String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        boolean hasHighLatin1 = false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c > 0xFF) {
                return value;
            }
            if (c >= 0x80) {
                hasHighLatin1 = true;
            }
        }
        if (!hasHighLatin1) {
            return value;
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(java.nio.charset.CodingErrorAction.REPORT)
                .onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT)
                .decode(java.nio.ByteBuffer.wrap(value.getBytes(StandardCharsets.ISO_8859_1)))
                .toString();
        } catch (java.nio.charset.CharacterCodingException ex) {
            return value;
        }
    }

    private static String canonicalUri(URI uri) {
        String rawPath = uri.getRawPath();
        return rawPath == null || rawPath.isBlank() ? "/" : rawPath;
    }

    private static String canonicalQueryString(MultiValueMap<String, String> params) {
        if (params == null || params.isEmpty()) {
            return "";
        }
        List<String[]> pairs = new ArrayList<>(params.size());
        params.forEach((key, values) -> {
            String encKey = encode(key);
            if (values == null || values.isEmpty()) {
                pairs.add(new String[]{encKey, ""});
            } else {
                values.forEach(value -> pairs.add(new String[]{encKey, encode(value == null ? "" : value)}));
            }
        });
        if (pairs.size() == 1) {
            return pairs.getFirst()[0] + "=" + pairs.getFirst()[1];
        }
        pairs.sort((a, b) -> {
            int cmp = a[0].compareTo(b[0]);
            return cmp != 0 ? cmp : a[1].compareTo(b[1]);
        });
        StringBuilder sb = new StringBuilder(pairs.size() * 16);
        for (int i = 0; i < pairs.size(); i++) {
            if (i > 0) sb.append('&');
            sb.append(pairs.get(i)[0]).append('=').append(pairs.get(i)[1]);
        }
        return sb.toString();
    }

    private static String canonicalHeaders(ServerHttpRequest request, List<String> signedHeaderNames) {
        return canonicalHeaders(request, signedHeaderNames, false);
    }

    private static String canonicalHeaders(ServerHttpRequest request, List<String> signedHeaderNames, boolean decodeRawUtf8) {
        HttpHeaders headers = request.getHeaders();
        List<String> ordered = isAlreadySorted(signedHeaderNames)
            ? signedHeaderNames
            : signedHeaderNames.stream().sorted(Comparator.naturalOrder()).toList();
        StringBuilder sb = new StringBuilder(ordered.size() * 48);
        for (int i = 0; i < ordered.size(); i++) {
            String name = ordered.get(i);
            sb.append(name).append(':');
            String rawVal = headerValue(headers, request, name);
            appendNormalizedHeaderValue(sb, decodeRawUtf8 ? decodeRawUtf8Latin1IfValid(rawVal) : rawVal);
            sb.append('\n');
        }
        return sb.toString();
    }

    private static boolean isAlreadySorted(List<String> names) {
        for (int i = 1; i < names.size(); i++) {
            if (names.get(i - 1).compareTo(names.get(i)) > 0) {
                return false;
            }
        }
        return true;
    }

    private static String headerValue(HttpHeaders headers, ServerHttpRequest request, String lowerName) {
        if ("host".equals(lowerName)) {
            String host = headers.getFirst(HttpHeaders.HOST);
            if (host != null && !host.isBlank()) {
                return host;
            }
            return request.getURI().getAuthority();
        }
        List<String> values = headers.get(lowerName);
        if (values == null || values.isEmpty()) {
            return "";
        }
        return values.size() == 1 ? values.getFirst() : String.join(",", values);
    }

    private static void appendNormalizedHeaderValue(StringBuilder out, String value) {
        if (value == null || value.isEmpty()) {
            return;
        }
        int start = 0;
        int end = value.length();
        while (start < end && Character.isWhitespace(value.charAt(start))) {
            start++;
        }
        while (end > start && Character.isWhitespace(value.charAt(end - 1))) {
            end--;
        }
        boolean prevWs = false;
        for (int i = start; i < end; i++) {
            char c = value.charAt(i);
            if (Character.isWhitespace(c)) {
                if (!prevWs) {
                    out.append(' ');
                    prevWs = true;
                }
            } else {
                out.append(c);
                prevWs = false;
            }
        }
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8)
            .replace("+", "%20")
            .replace("%7E", "~");
    }

    private static String sha256Hex(String value) {
        MessageDigest digest = THREAD_LOCAL_SHA256.get();
        digest.reset();
        return HexFormat.of().formatHex(digest.digest(value.getBytes(StandardCharsets.UTF_8)));
    }

    private static CachedSigningKey cachedSigningKey(
            String accessKey, String secretKey, String date, String region, String service) {
        SigningKeyCacheKey cacheKey = new SigningKeyCacheKey(
            accessKey == null ? "" : accessKey, secretKey, date, region, service);
        CachedSigningKey hit = SIGNING_KEY_CACHE.get(cacheKey);
        if (hit != null) {
            return hit;
        }
        if (SIGNING_KEY_CACHE.size() >= MAX_SIGNING_KEY_CACHE_ENTRIES) {
            SIGNING_KEY_CACHE.clear();
        }
        byte[] raw = signingKey(secretKey, date, region, service);
        CachedSigningKey created = new CachedSigningKey(raw, new SecretKeySpec(raw, "HmacSHA256"));
        SIGNING_KEY_CACHE.put(cacheKey, created);
        return created;
    }

    private static byte[] signingKey(String secretKey, String date, String region, String service) {
        byte[] kDate = hmac(("AWS4" + secretKey).getBytes(StandardCharsets.UTF_8), date);
        byte[] kRegion = hmac(kDate, region);
        byte[] kService = hmac(kRegion, service);
        return hmac(kService, "aws4_request");
    }

    private static String hmacHex(SecretKeySpec keySpec, String data) {
        try {
            Mac mac = THREAD_LOCAL_HMAC_SHA256.get();
            mac.init(keySpec);
            return HexFormat.of().formatHex(mac.doFinal(data.getBytes(StandardCharsets.UTF_8)));
        } catch (InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 invalid key", e);
        }
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = THREAD_LOCAL_HMAC_SHA256.get();
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (InvalidKeyException e) {
            throw new IllegalStateException("HmacSHA256 invalid key", e);
        }
    }

    private static boolean constantTimeEquals(String left, String right) {
        if (left == null || right == null || left.length() != right.length()) {
            return false;
        }
        return MessageDigest.isEqual(left.getBytes(StandardCharsets.US_ASCII), right.getBytes(StandardCharsets.US_ASCII));
    }

    private record CredentialScope(String accessKey, String date, String region, String service, String terminal) {
        static CredentialScope parse(String credential) {
            int s1 = credential.indexOf('/');
            if (s1 <= 0) return null;
            int s2 = credential.indexOf('/', s1 + 1);
            if (s2 <= s1 + 1) return null;
            int s3 = credential.indexOf('/', s2 + 1);
            if (s3 < s2 + 1) return null;
            int s4 = credential.indexOf('/', s3 + 1);
            if (s4 <= s3 + 1 || credential.indexOf('/', s4 + 1) >= 0 || s4 + 1 >= credential.length()) {
                return null;
            }
            String datePart = credential.substring(s1 + 1, s2);
            if (!isValidBasicIsoDate(datePart)) {
                return null;
            }
            return new CredentialScope(
                credential.substring(0, s1),
                datePart,
                credential.substring(s2 + 1, s3),
                credential.substring(s3 + 1, s4),
                credential.substring(s4 + 1));
        }

        private static boolean isValidBasicIsoDate(String date) {
            int len = date.length();
            if (len == 8 || (len == 9 && date.charAt(8) == 'Z')) {
                for (int i = 0; i < 8; i++) {
                    char c = date.charAt(i);
                    if (c < '0' || c > '9') {
                        return false;
                    }
                }
                int year = (date.charAt(0) - '0') * 1000
                    + (date.charAt(1) - '0') * 100
                    + (date.charAt(2) - '0') * 10
                    + (date.charAt(3) - '0');
                int month = (date.charAt(4) - '0') * 10 + (date.charAt(5) - '0');
                int day = (date.charAt(6) - '0') * 10 + (date.charAt(7) - '0');
                try {
                    LocalDate.of(year, month, day);
                    return true;
                } catch (DateTimeException ex) {
                    return false;
                }
            }
            if (len > 8) {
                try {
                    LocalDate.parse(date, DateTimeFormatter.BASIC_ISO_DATE);
                    return true;
                } catch (DateTimeParseException ex) {
                    return false;
                }
            }
            return false;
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
