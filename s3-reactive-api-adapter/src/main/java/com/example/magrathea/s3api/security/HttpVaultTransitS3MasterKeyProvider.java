package com.example.magrathea.s3api.security;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;

/**
 * HashiCorp Vault / OpenBao Transit Engine implementation of {@link S3MasterKeyProvider} (ADR 0134).
 *
 * <p>Wraps and unwraps the 256-bit local S3 keyring DEKs through
 * {@code POST /v1/{mount}/encrypt/{keyName}} and {@code POST /v1/{mount}/decrypt/{keyName}}
 * using {@code X-Vault-Token}. Envelope wrap/unwrap executes only on startup keyring load and
 * explicit key rotation, keeping zero external HTTP hops on the per-object S3 {@code PUT}/{@code GET}
 * data plane.</p>
 */
public final class HttpVaultTransitS3MasterKeyProvider implements S3MasterKeyProvider {

    public static final String ENVELOPE_PREFIX = "vault-transit:";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final URI baseUri;
    private final String mount;
    private final String keyName;
    private final String token;
    private final HttpClient httpClient;

    public HttpVaultTransitS3MasterKeyProvider(
            String baseUri,
            String mount,
            String keyName,
            String token) {
        this(
            baseUri,
            mount,
            keyName,
            token,
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build());
    }

    public HttpVaultTransitS3MasterKeyProvider(
            String baseUri,
            String mount,
            String keyName,
            String token,
            HttpClient httpClient) {
        if (baseUri == null || baseUri.isBlank()) {
            throw new IllegalArgumentException("Vault Transit baseUri is required");
        }
        if (token == null || token.isBlank()) {
            throw new IllegalArgumentException("Vault Transit token is required");
        }
        String normalizedBase = baseUri.endsWith("/")
            ? baseUri.substring(0, baseUri.length() - 1)
            : baseUri;
        this.baseUri = URI.create(normalizedBase);
        this.mount = (mount == null || mount.isBlank()) ? "transit" : trimSlashes(mount);
        this.keyName = (keyName == null || keyName.isBlank()) ? "magrathea-s3-master" : keyName.trim();
        this.token = token.trim();
        this.httpClient = httpClient;
    }

    @Override
    public String providerId() {
        return "vault-transit";
    }

    @Override
    public String wrapKeyMaterial(byte[] rawKeyBytes) {
        if (rawKeyBytes == null || rawKeyBytes.length != 32) {
            throw new S3EncryptionException("Vault Transit DEK material must contain 256 bits");
        }
        String plaintextB64 = Base64.getEncoder().encodeToString(rawKeyBytes);
        URI endpoint = endpointUri("encrypt");
        try {
            String body = JSON.writeValueAsString(Map.of("plaintext", plaintextB64));
            HttpRequest request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Vault-Token", token)
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
            HttpResponse<String> response = httpClient.send(
                request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 != 2) {
                throw new S3EncryptionException(
                    "Vault Transit encrypt rejected with HTTP status " + response.statusCode());
            }
            JsonNode tree = JSON.readTree(response.body());
            String ciphertext = tree.path("data").path("ciphertext").asString("");
            if (ciphertext.isBlank()) {
                throw new S3EncryptionException("Vault Transit encrypt response omitted data.ciphertext");
            }
            return ENVELOPE_PREFIX + ciphertext;
        } catch (S3EncryptionException e) {
            throw e;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new S3EncryptionException("Vault Transit encrypt request interrupted", interrupted);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to wrap S3 master key via Vault Transit", failure);
        }
    }

    @Override
    public byte[] unwrapKeyMaterial(String storedRepresentation) {
        if (storedRepresentation == null || storedRepresentation.isBlank()) {
            throw new S3EncryptionException("Stored Vault Transit key representation is empty");
        }
        String trimmed = storedRepresentation.trim();
        String vaultCiphertext;
        if (trimmed.startsWith(ENVELOPE_PREFIX)) {
            vaultCiphertext = trimmed.substring(ENVELOPE_PREFIX.length());
        } else if (trimmed.startsWith("vault:")) {
            vaultCiphertext = trimmed;
        } else {
            throw new S3EncryptionException(
                "Vault Transit provider requires a vault-wrapped key envelope in key ring");
        }
        URI endpoint = endpointUri("decrypt");
        try {
            String body = JSON.writeValueAsString(Map.of("ciphertext", vaultCiphertext));
            HttpRequest request = HttpRequest.newBuilder(endpoint)
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("X-Vault-Token", token)
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
            HttpResponse<String> response = httpClient.send(
                request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() / 100 != 2) {
                throw new S3EncryptionException(
                    "Vault Transit decrypt rejected with HTTP status " + response.statusCode());
            }
            JsonNode tree = JSON.readTree(response.body());
            String plaintextB64 = tree.path("data").path("plaintext").asString("");
            if (plaintextB64.isBlank()) {
                throw new S3EncryptionException("Vault Transit decrypt response omitted data.plaintext");
            }
            byte[] decoded = Base64.getDecoder().decode(plaintextB64);
            if (decoded.length != 32) {
                throw new S3EncryptionException("Vault Transit unwrapped DEK must contain 256 bits");
            }
            return decoded;
        } catch (S3EncryptionException e) {
            throw e;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new S3EncryptionException("Vault Transit decrypt request interrupted", interrupted);
        } catch (Exception failure) {
            throw new S3EncryptionException("Failed to unwrap S3 master key via Vault Transit", failure);
        }
    }

    private URI endpointUri(String action) {
        String encodedKey = URLEncoder.encode(keyName, StandardCharsets.UTF_8);
        return URI.create(baseUri.toString() + "/v1/" + mount + "/" + action + "/" + encodedKey);
    }

    private static String trimSlashes(String raw) {
        String s = raw.trim();
        while (s.startsWith("/")) {
            s = s.substring(1);
        }
        while (s.endsWith("/")) {
            s = s.substring(0, s.length() - 1);
        }
        return s;
    }
}
