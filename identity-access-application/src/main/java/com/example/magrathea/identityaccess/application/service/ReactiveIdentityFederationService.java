package com.example.magrathea.identityaccess.application.service;

import com.example.magrathea.identityaccess.application.port.EnterpriseDirectoryAndKerberosPort;
import com.example.magrathea.identityaccess.application.port.OidcTokenVerifierPort;
import com.example.magrathea.identityaccess.domain.IdentityFederationExceptions.ExpiredStsSessionException;
import com.example.magrathea.identityaccess.domain.StsTemporaryCredentials;
import reactor.core.publisher.Mono;

import java.security.SecureRandom;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Reactive application service orchestrating AWS STS {@code AssumeRoleWithWebIdentity} (OIDC),
 * LDAP / Active Directory session issuance, and Kerberos / SPNEGO ({@code GSSAPI}) federated
 * temporary credentials ({@code ASIA...}).
 */
public class ReactiveIdentityFederationService {

    private static final String ALPHANUM = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    private static final SecureRandom RANDOM = new SecureRandom();

    public interface TemporaryCredentialRegistrar {
        void onIssued(StsTemporaryCredentials credentials);
    }

    private final OidcTokenVerifierPort oidcVerifier;
    private final EnterpriseDirectoryAndKerberosPort directoryAndKerberos;
    private final Clock clock;
    private final Map<String, StsTemporaryCredentials> sessionsByAccessKey = new ConcurrentHashMap<>();
    private volatile TemporaryCredentialRegistrar registrar;

    public ReactiveIdentityFederationService(
            OidcTokenVerifierPort oidcVerifier,
            EnterpriseDirectoryAndKerberosPort directoryAndKerberos,
            Clock clock) {
        this.oidcVerifier = Objects.requireNonNull(oidcVerifier, "oidcVerifier");
        this.directoryAndKerberos = Objects.requireNonNull(directoryAndKerberos, "directoryAndKerberos");
        this.clock = Objects.requireNonNullElseGet(clock, Clock::systemUTC);
    }

    public void setTemporaryCredentialRegistrar(TemporaryCredentialRegistrar registrar) {
        this.registrar = registrar;
    }

    public Mono<StsTemporaryCredentials> assumeRoleWithWebIdentity(
            String roleArn,
            String roleSessionName,
            String webIdentityToken,
            Integer durationSeconds) {
        int ttl = clampDurationSeconds(durationSeconds);
        return oidcVerifier.verifyWebIdentityToken(webIdentityToken, null)
            .map(claims -> {
                Map<String, String> tags = new LinkedHashMap<>(claims.attributes());
                if (!claims.groups().isEmpty()) {
                    tags.put("groups", String.join(",", claims.groups()));
                }
                return issueSession(
                    roleArn == null || roleArn.isBlank() ? "arn:aws:iam::000000000000:role/FederatedOidcRole" : roleArn.trim(),
                    roleSessionName == null || roleSessionName.isBlank() ? claims.subject() : roleSessionName.trim(),
                    claims.subject(),
                    claims.issuer(),
                    tags,
                    Duration.ofSeconds(ttl));
            });
    }

    public Mono<StsTemporaryCredentials> assumeRoleWithLdap(
            String usernameOrDn,
            String password,
            String roleArn,
            Integer durationSeconds) {
        int ttl = clampDurationSeconds(durationSeconds);
        return directoryAndKerberos.authenticateLdapBind(usernameOrDn, password)
            .map(entry -> {
                Map<String, String> tags = new LinkedHashMap<>();
                tags.put("ldap.dn", entry.distinguishedName());
                if (!entry.groups().isEmpty()) {
                    tags.put("groups", String.join(",", entry.groups()));
                }
                return issueSession(
                    roleArn == null || roleArn.isBlank() ? "arn:aws:iam::000000000000:role/FederatedLdapRole" : roleArn.trim(),
                    entry.uid(),
                    entry.uid(),
                    "ldap-directory",
                    tags,
                    Duration.ofSeconds(ttl));
            });
    }

    public Mono<StsTemporaryCredentials> assumeRoleWithKerberosSpnego(
            String base64SpnegoToken,
            String expectedServicePrincipal,
            String roleArn,
            Integer durationSeconds) {
        int ttl = clampDurationSeconds(durationSeconds);
        return directoryAndKerberos.verifySpnegoOrKerberosTicket(base64SpnegoToken, expectedServicePrincipal)
            .map(ticket -> issueSession(
                roleArn == null || roleArn.isBlank() ? "arn:aws:iam::000000000000:role/FederatedKerberosRole" : roleArn.trim(),
                ticket.clientPrincipal(),
                ticket.clientPrincipal(),
                "kerberos:" + ticket.realm(),
                Map.of("krb5.realm", ticket.realm(), "krb5.service", ticket.servicePrincipal()),
                Duration.ofSeconds(ttl)));
    }

    public Optional<StsTemporaryCredentials> validateSessionToken(
            String accessKeyId, String providedSessionToken) {
        StsTemporaryCredentials creds = sessionsByAccessKey.get(accessKeyId);
        if (creds == null) {
            return Optional.empty();
        }
        Instant now = Instant.now(clock);
        if (!creds.isValidAt(now)) {
            sessionsByAccessKey.remove(accessKeyId);
            throw new ExpiredStsSessionException("STS temporary credentials expired for " + accessKeyId);
        }
        if (providedSessionToken == null || !creds.sessionToken().equals(providedSessionToken)) {
            return Optional.empty();
        }
        return Optional.of(creds);
    }

    private StsTemporaryCredentials issueSession(
            String roleArn,
            String sessionName,
            String subject,
            String provider,
            Map<String, String> tags,
            Duration ttl) {
        Instant now = Instant.now(clock);
        if (sessionsByAccessKey.size() > 4096) {
            sessionsByAccessKey.entrySet().removeIf(e -> !e.getValue().isValidAt(now));
        }
        String ak = "ASIA" + randomUpperAlphanum(16);
        byte[] skBytes = new byte[30];
        byte[] tokBytes = new byte[48];
        RANDOM.nextBytes(skBytes);
        RANDOM.nextBytes(tokBytes);
        String sk = Base64.getUrlEncoder().withoutPadding().encodeToString(skBytes);
        String st = "MGTSTS1." + Base64.getUrlEncoder().withoutPadding().encodeToString(tokBytes);
        StsTemporaryCredentials issued = new StsTemporaryCredentials(
            ak,
            sk,
            st,
            roleArn,
            "AROA000000000000:" + sessionName,
            subject,
            provider,
            tags,
            now,
            now.plus(ttl));
        sessionsByAccessKey.put(ak, issued);
        TemporaryCredentialRegistrar reg = this.registrar;
        if (reg != null) {
            reg.onIssued(issued);
        }
        return issued;
    }

    private static int clampDurationSeconds(Integer requested) {
        if (requested == null) return 3600;
        return Math.max(60, Math.min(requested, 43_200));
    }

    private static String randomUpperAlphanum(int len) {
        StringBuilder sb = new StringBuilder(len);
        for (int i = 0; i < len; i++) {
            sb.append(ALPHANUM.charAt(RANDOM.nextInt(ALPHANUM.length())));
        }
        return sb.toString();
    }
}
