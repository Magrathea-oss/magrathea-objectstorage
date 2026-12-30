package com.example.magrathea.identityaccess.infrastructure.pki;

import com.example.magrathea.identityaccess.application.port.CertificateProvisioningPort;
import com.example.magrathea.identityaccess.domain.ProvisionedCertificate;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Enterprise PKI adapter integrating with <b>Magrathea PKI</b> over HTTP/JSON, with automatic
 * standalone fallback to {@link LocalCaCertificateProvisioningAdapter} when running in LAN homelab
 * {@code developer} profile without an external PKI endpoint.
 */
public final class MagratheaPkiHttpAdapter implements CertificateProvisioningPort {

    private static final Pattern JSON_STR = Pattern.compile("\"([^\"]+)\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"");

    private final String magratheaPkiBaseUrl;
    private final String bearerToken;
    private final LocalCaCertificateProvisioningAdapter localFallback;
    private final HttpClient httpClient;

    public MagratheaPkiHttpAdapter(
            String magratheaPkiBaseUrl,
            String bearerToken,
            LocalCaCertificateProvisioningAdapter localFallback) {
        this.magratheaPkiBaseUrl = magratheaPkiBaseUrl == null ? "" : magratheaPkiBaseUrl.trim();
        this.bearerToken = bearerToken;
        this.localFallback = Objects.requireNonNull(localFallback, "localFallback");
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    }

    @Override
    public Mono<ProvisionedCertificate> provisionCertificate(
            String commonName,
            List<String> subjectAltNames,
            Duration validity) {
        if (magratheaPkiBaseUrl.isEmpty()) {
            return localFallback.provisionCertificate(commonName, subjectAltNames, validity);
        }
        StringBuilder sansJson = new StringBuilder("[");
        if (subjectAltNames != null) {
            for (int i = 0; i < subjectAltNames.size(); i++) {
                if (i > 0) sansJson.append(',');
                sansJson.append('"').append(escape(subjectAltNames.get(i))).append('"');
            }
        }
        sansJson.append(']');
        long ttlSec = validity == null ? Duration.ofDays(90).toSeconds() : validity.toSeconds();
        String body = "{\"commonName\":\"" + escape(commonName)
            + "\",\"subjectAltNames\":" + sansJson
            + ",\"ttlSeconds\":" + ttlSec + "}";

        HttpRequest.Builder req = HttpRequest.newBuilder(
                URI.create(stripTrailingSlash(magratheaPkiBaseUrl) + "/api/v1/certificates/issue"))
            .timeout(Duration.ofSeconds(5))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8));
        if (bearerToken != null && !bearerToken.isBlank()) {
            req.header("Authorization", "Bearer " + bearerToken.trim());
        }
        return Mono.fromCompletionStage(() ->
                httpClient.sendAsync(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)))
            .map(resp -> {
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    throw new IllegalStateException("Magrathea PKI returned HTTP " + resp.statusCode());
                }
                return parseProvisionedResponse(resp.body(), commonName, ttlSec);
            });
    }

    @Override
    public Mono<String> caTrustBundlePem() {
        if (magratheaPkiBaseUrl.isEmpty()) {
            return localFallback.caTrustBundlePem();
        }
        HttpRequest req = HttpRequest.newBuilder(
                URI.create(stripTrailingSlash(magratheaPkiBaseUrl) + "/api/v1/ca/bundle"))
            .timeout(Duration.ofSeconds(5))
            .GET()
            .build();
        return Mono.fromCompletionStage(() ->
                httpClient.sendAsync(req, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)))
            .map(HttpResponse::body);
    }

    private static ProvisionedCertificate parseProvisionedResponse(String json, String cn, long ttlSec) {
        String subjectDn = extractField(json, "subjectDn", "CN=" + cn);
        String issuerDn = extractField(json, "issuerDn", "CN=Magrathea PKI Enterprise CA");
        String serial = extractField(json, "serialNumberHex", "01");
        String certPem = unescape(extractField(json, "pemCertificate", ""));
        String keyPem = unescape(extractField(json, "pemPrivateKey", ""));
        String caPem = unescape(extractField(json, "pemCaTrustAnchor", ""));
        String pqcAlg = extractField(json, "pqcBindingAlgorithm", "Ed25519+ML-DSA-65");
        String pqcPubHash = extractField(json, "pqcPublicKeySha384Hex", "");
        String pqcSig = extractField(json, "pqcSubjectSignatureB64", "");
        Instant now = Instant.now();
        return new ProvisionedCertificate(
            subjectDn,
            issuerDn,
            serial,
            certPem,
            keyPem,
            caPem,
            pqcAlg,
            pqcPubHash,
            pqcSig,
            now,
            now.plusSeconds(ttlSec),
            "magrathea-pki");
    }

    private static String extractField(String json, String field, String fallback) {
        Matcher m = JSON_STR.matcher(json);
        while (m.find()) {
            if (field.equals(m.group(1))) {
                return m.group(2);
            }
        }
        return fallback;
    }

    private static String stripTrailingSlash(String s) {
        return s.endsWith("/") ? s.substring(0, s.length() - 1) : s;
    }

    private static String escape(String s) {
        return s == null ? "" : s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    private static String unescape(String s) {
        return s.replace("\\n", "\n").replace("\\\"", "\"").replace("\\\\", "\\");
    }
}
