package com.example.magrathea.identityaccess.infrastructure.oidc;

import com.example.magrathea.identityaccess.application.port.OidcTokenVerifierPort;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.InvalidWebIdentityTokenException;
import com.example.magrathea.identityaccess.domain.WebIdentityTokenClaims;
import com.example.magrathea.identityaccess.infrastructure.pqc.NistPostQuantumCryptoEngine;
import org.bouncycastle.crypto.AsymmetricCipherKeyPair;
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters;
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters;
import org.bouncycastle.crypto.signers.Ed25519Signer;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAKeyGenerationParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAKeyPairGenerator;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPrivateKeyParameters;
import org.bouncycastle.pqc.crypto.mldsa.MLDSAPublicKeyParameters;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Self-contained OpenID Connect (OIDC) JWT verifier supporting classical {@code EdDSA}
 * ({@code Ed25519}), {@code RS256} ({@code SHA256withRSA}), and Post-Quantum NIST FIPS 204
 * {@code ML-DSA-65} JWTs without requiring a remote IdP network round-trip in air-gapped homelab
 * ({@code developer}) or offline {@code INV-5} Maven gates.
 */
public final class BuiltInOidcTokenVerifierAdapter implements OidcTokenVerifierPort {

    public static final String DEFAULT_LOCAL_ISSUER = "https://idp.magrathea.local";
    private static final Pattern STRING_CLAIM = Pattern.compile("\"([^\"]+)\"\\s*:\\s*\"([^\"]*)\"");
    private static final Pattern NUMERIC_CLAIM = Pattern.compile("\"([^\"]+)\"\\s*:\\s*(-?\\d+)");
    private static final Pattern GROUPS_ARRAY = Pattern.compile("\"(?:groups|roles)\"\\s*:\\s*\\[([^\\]]*)]");
    private static final Pattern QUOTED_ELEMENT = Pattern.compile("\"([^\"]+)\"");

    private final Clock clock;
    private final Map<String, Ed25519PublicKeyParameters> trustedEd25519Keys = new ConcurrentHashMap<>();
    private final Map<String, MLDSAPublicKeyParameters> trustedMlDsa65Keys = new ConcurrentHashMap<>();
    private final Map<String, PublicKey> trustedRsaKeys = new ConcurrentHashMap<>();
    private final Map<String, Boolean> trustedIssuers = new ConcurrentHashMap<>();

    private final Ed25519PrivateKeyParameters localEd25519Priv;
    private final Ed25519PublicKeyParameters localEd25519Pub;
    private final MLDSAPrivateKeyParameters localMlDsa65Priv;
    private final MLDSAPublicKeyParameters localMlDsa65Pub;

    public BuiltInOidcTokenVerifierAdapter() {
        this(Clock.systemUTC());
    }

    public BuiltInOidcTokenVerifierAdapter(Clock clock) {
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
        SecureRandom random = new SecureRandom();
        this.localEd25519Priv = new Ed25519PrivateKeyParameters(random);
        this.localEd25519Pub = localEd25519Priv.generatePublicKey();

        MLDSAKeyPairGenerator dsaGen = new MLDSAKeyPairGenerator();
        dsaGen.init(new MLDSAKeyGenerationParameters(random, MLDSAParameters.ml_dsa_65));
        AsymmetricCipherKeyPair kp = dsaGen.generateKeyPair();
        this.localMlDsa65Priv = (MLDSAPrivateKeyParameters) kp.getPrivate();
        this.localMlDsa65Pub = (MLDSAPublicKeyParameters) kp.getPublic();

        registerTrustedEd25519Issuer(DEFAULT_LOCAL_ISSUER, "local-ed25519-1", localEd25519Pub);
        registerTrustedMlDsa65Issuer(DEFAULT_LOCAL_ISSUER, "local-mldsa65-1", localMlDsa65Pub);
    }

    public void registerTrustedEd25519Issuer(String issuer, String kid, Ed25519PublicKeyParameters publicKey) {
        trustedIssuers.put(issuer, Boolean.TRUE);
        trustedEd25519Keys.put(issuer + "|" + kid, publicKey);
    }

    public void registerTrustedMlDsa65Issuer(String issuer, String kid, MLDSAPublicKeyParameters publicKey) {
        trustedIssuers.put(issuer, Boolean.TRUE);
        trustedMlDsa65Keys.put(issuer + "|" + kid, publicKey);
    }

    public void registerTrustedRsaIssuer(String issuer, String kid, PublicKey rsaPublicKey) {
        trustedIssuers.put(issuer, Boolean.TRUE);
        trustedRsaKeys.put(issuer + "|" + kid, rsaPublicKey);
    }

    /**
     * Issues a cryptographically signed OIDC JWT ({@code EdDSA} or {@code ML-DSA-65}) using the
     * built-in local OIDC issuer keypair (useful for standalone LAN homelab CLI exchange and
     * self-contained offline {@code INV-5} acceptance tests).
     */
    public String issueSignedToken(
            String subject,
            String audience,
            List<String> groups,
            Duration ttl,
            boolean postQuantumMlDsa) {
        Instant now = Instant.now(clock);
        Instant exp = now.plus(ttl == null ? Duration.ofMinutes(30) : ttl);
        String alg = postQuantumMlDsa ? "ML-DSA-65" : "EdDSA";
        String kid = postQuantumMlDsa ? "local-mldsa65-1" : "local-ed25519-1";
        String headerJson = "{\"alg\":\"" + alg + "\",\"typ\":\"JWT\",\"kid\":\"" + kid + "\"}";
        StringBuilder payload = new StringBuilder(256);
        payload.append("{\"iss\":\"").append(DEFAULT_LOCAL_ISSUER).append('"')
            .append(",\"sub\":\"").append(escape(subject)).append('"')
            .append(",\"aud\":\"").append(escape(audience == null ? "magrathea-s3" : audience)).append('"')
            .append(",\"iat\":").append(now.getEpochSecond())
            .append(",\"exp\":").append(exp.getEpochSecond());
        if (groups != null && !groups.isEmpty()) {
            payload.append(",\"groups\":[");
            for (int i = 0; i < groups.size(); i++) {
                if (i > 0) payload.append(',');
                payload.append('"').append(escape(groups.get(i))).append('"');
            }
            payload.append(']');
        }
        payload.append('}');

        String signingInput = b64Url(headerJson.getBytes(StandardCharsets.UTF_8))
            + "." + b64Url(payload.toString().getBytes(StandardCharsets.UTF_8));
        byte[] sigBytes;
        if (postQuantumMlDsa) {
            sigBytes = NistPostQuantumCryptoEngine.signMlDsa(
                localMlDsa65Priv, signingInput.getBytes(StandardCharsets.US_ASCII));
        } else {
            Ed25519Signer signer = new Ed25519Signer();
            signer.init(true, localEd25519Priv);
            byte[] inputBytes = signingInput.getBytes(StandardCharsets.US_ASCII);
            signer.update(inputBytes, 0, inputBytes.length);
            sigBytes = signer.generateSignature();
        }
        return signingInput + "." + b64Url(sigBytes);
    }

    public String exportJwksJson() {
        String edX = b64Url(localEd25519Pub.getEncoded());
        String mlPub = b64Url(localMlDsa65Pub.getEncoded());
        return "{\"keys\":["
            + "{\"kty\":\"OKP\",\"crv\":\"Ed25519\",\"kid\":\"local-ed25519-1\",\"alg\":\"EdDSA\",\"use\":\"sig\",\"x\":\"" + edX + "\"},"
            + "{\"kty\":\"AKP\",\"kid\":\"local-mldsa65-1\",\"alg\":\"ML-DSA-65\",\"use\":\"sig\",\"pub\":\"" + mlPub + "\"}"
            + "]}";
    }

    @Override
    public Mono<WebIdentityTokenClaims> verifyWebIdentityToken(String rawJwt, String expectedAudience) {
        return Mono.fromCallable(() -> verifySync(rawJwt, expectedAudience));
    }

    private WebIdentityTokenClaims verifySync(String rawJwt, String expectedAudience) {
        if (rawJwt == null || rawJwt.isBlank()) {
            throw new InvalidWebIdentityTokenException("WebIdentityToken is empty");
        }
        String[] parts = rawJwt.trim().split("\\.");
        if (parts.length != 3) {
            throw new InvalidWebIdentityTokenException("WebIdentityToken must be a 3-part compact JWT");
        }
        String headerJson = decodeUtf8Url(parts[0], "JWT header");
        String payloadJson = decodeUtf8Url(parts[1], "JWT payload");
        byte[] signature = decodeUrl(parts[2], "JWT signature");

        Map<String, String> header = extractStringClaims(headerJson);
        String alg = header.get("alg");
        String kid = header.getOrDefault("kid", "");
        if (alg == null || "none".equalsIgnoreCase(alg)) {
            throw new InvalidWebIdentityTokenException("Unsigned or missing JWT alg is rejected fail-closed");
        }

        Map<String, String> stringClaims = extractStringClaims(payloadJson);
        Map<String, Long> numClaims = extractNumericClaims(payloadJson);
        String iss = stringClaims.get("iss");
        String sub = stringClaims.get("sub");
        String aud = stringClaims.get("aud");
        if (iss == null || !trustedIssuers.containsKey(iss)) {
            throw new InvalidWebIdentityTokenException("Untrusted OIDC issuer: " + iss);
        }
        if (sub == null || sub.isBlank()) {
            throw new InvalidWebIdentityTokenException("Missing OIDC sub claim");
        }
        if (expectedAudience != null && !expectedAudience.isBlank() && !expectedAudience.equals(aud)) {
            throw new InvalidWebIdentityTokenException("OIDC audience mismatch: " + aud);
        }

        byte[] signingInput = (parts[0] + "." + parts[1]).getBytes(StandardCharsets.US_ASCII);
        String keyLookup = iss + "|" + kid;
        boolean verified;
        if ("EdDSA".equals(alg)) {
            Ed25519PublicKeyParameters pub = trustedEd25519Keys.get(keyLookup);
            if (pub == null) {
                throw new InvalidWebIdentityTokenException("Unknown EdDSA kid: " + kid);
            }
            Ed25519Signer signer = new Ed25519Signer();
            signer.init(false, pub);
            signer.update(signingInput, 0, signingInput.length);
            verified = signer.verifySignature(signature);
        } else if ("ML-DSA-65".equals(alg)) {
            MLDSAPublicKeyParameters pub = trustedMlDsa65Keys.get(keyLookup);
            if (pub == null) {
                throw new InvalidWebIdentityTokenException("Unknown ML-DSA-65 kid: " + kid);
            }
            verified = NistPostQuantumCryptoEngine.verifyMlDsa(pub, signingInput, signature);
        } else if ("RS256".equals(alg)) {
            PublicKey pub = trustedRsaKeys.get(keyLookup);
            if (pub == null) {
                throw new InvalidWebIdentityTokenException("Unknown RS256 kid: " + kid);
            }
            try {
                Signature rsa = Signature.getInstance("SHA256withRSA");
                rsa.initVerify(pub);
                rsa.update(signingInput);
                verified = rsa.verify(signature);
            } catch (Exception e) {
                verified = false;
            }
        } else {
            throw new InvalidWebIdentityTokenException("Unsupported OIDC JWT alg: " + alg);
        }

        if (!verified) {
            throw new InvalidWebIdentityTokenException("OIDC JWT cryptographic signature verification failed");
        }

        Long expEpoch = numClaims.get("exp");
        if (expEpoch == null) {
            throw new InvalidWebIdentityTokenException("Missing OIDC exp claim");
        }
        Instant now = Instant.now(clock);
        Instant exp = Instant.ofEpochSecond(expEpoch);
        Instant iat = Instant.ofEpochSecond(numClaims.getOrDefault("iat", now.getEpochSecond()));
        if (!exp.isAfter(now)) {
            throw new InvalidWebIdentityTokenException("OIDC WebIdentityToken has expired");
        }

        List<String> groups = extractGroups(payloadJson);
        Map<String, String> attrs = new LinkedHashMap<>(stringClaims);
        attrs.put("jwt.alg", alg);
        return new WebIdentityTokenClaims(iss, sub, aud, iat, exp, groups, attrs);
    }

    private static Map<String, String> extractStringClaims(String json) {
        Map<String, String> map = new LinkedHashMap<>();
        Matcher m = STRING_CLAIM.matcher(json);
        while (m.find()) {
            map.put(m.group(1), m.group(2));
        }
        return map;
    }

    private static Map<String, Long> extractNumericClaims(String json) {
        Map<String, Long> map = new LinkedHashMap<>();
        Matcher m = NUMERIC_CLAIM.matcher(json);
        while (m.find()) {
            try {
                map.put(m.group(1), Long.parseLong(m.group(2)));
            } catch (NumberFormatException ignored) {
            }
        }
        return map;
    }

    private static List<String> extractGroups(String json) {
        Matcher m = GROUPS_ARRAY.matcher(json);
        if (!m.find()) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        Matcher elem = QUOTED_ELEMENT.matcher(m.group(1));
        while (elem.find()) {
            out.add(elem.group(1));
        }
        return List.copyOf(out);
    }

    private static String b64Url(byte[] bytes) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static byte[] decodeUrl(String part, String label) {
        try {
            return Base64.getUrlDecoder().decode(part);
        } catch (IllegalArgumentException e) {
            throw new InvalidWebIdentityTokenException("Malformed Base64URL in " + label);
        }
    }

    private static String decodeUtf8Url(String part, String label) {
        return new String(decodeUrl(part, label), StandardCharsets.UTF_8);
    }

    private static String escape(String value) {
        return value == null ? "" : value.replace("\\", "\\\\").replace("\"", "\\\"");
    }
}
