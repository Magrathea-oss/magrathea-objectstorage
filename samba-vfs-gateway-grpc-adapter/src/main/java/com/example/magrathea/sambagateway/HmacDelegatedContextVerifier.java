package com.example.magrathea.sambagateway;

import com.example.magrathea.sambagateway.protocol.v1.GatewayDelegationEnvelope;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import reactor.core.publisher.Mono;
import works.magrathea.security.identity.AuthenticatedIdentity;
import works.magrathea.security.identity.CallerType;
import works.magrathea.security.identity.DelegationContext;
import works.magrathea.security.identity.IdentityProvenance;
import works.magrathea.security.identity.PrincipalId;
import works.magrathea.security.ports.DelegatedCallerClaim;
import works.magrathea.security.ports.DelegatedContextVerifierPort;

/**
 * Dual-factor Samba VFS gateway & delegated-caller verifier (G11, ADR 0124).
 *
 * <p>Enforces two independent cryptographic checks:</p>
 * <ol>
 *   <li>Gateway identity verification against {@code samba.gateway.trusted-gateways}
 *       (rejecting unknown or wrong-credential gateways with {@code UNAUTHENTICATED}).</li>
 *   <li>Independent delegated-subject verification binding {@code gateway_principal_id},
 *       {@code delegated_subject_id}, validity window, and nonce with a per-subject secret
 *       distinct from the gateway's own credential so a valid gateway cannot arbitrarily
 *       impersonate users.</li>
 * </ol>
 */
public final class HmacDelegatedContextVerifier implements DelegatedContextVerifierPort {

    private final SambaGatewayProperties properties;
    private final Clock clock;

    public HmacDelegatedContextVerifier(SambaGatewayProperties properties, Clock clock) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    /**
     * Authenticates the gateway actor independently from the delegated user.
     */
    public AuthenticatedIdentity verifyGatewayActor(GatewayDelegationEnvelope envelope) {
        if (envelope == null
                || envelope.getGatewayPrincipalId().isBlank()
                || envelope.getGatewayCredential().isBlank()) {
            throw new GatewayAuthenticationException("Missing gateway principal or credential");
        }
        String gatewayId = envelope.getGatewayPrincipalId();
        String expectedCredential = properties.getTrustedGateways().get(gatewayId);
        if (expectedCredential == null || expectedCredential.isBlank()) {
            throw new GatewayAuthenticationException("Untrusted Samba gateway principal: " + gatewayId);
        }
        boolean matched = MessageDigest.isEqual(
                expectedCredential.getBytes(StandardCharsets.UTF_8),
                envelope.getGatewayCredential().getBytes(StandardCharsets.UTF_8));
        if (!matched) {
            throw new GatewayAuthenticationException("Invalid Samba gateway credential for: " + gatewayId);
        }
        Instant now = clock.instant();
        return new AuthenticatedIdentity(
                new PrincipalId(gatewayId),
                CallerType.SERVICE_GATEWAY,
                IdentityProvenance.MTLS_WORKLOAD,
                Optional.empty(),
                Optional.empty(),
                Optional.of(gatewayId),
                now,
                Map.of("gateway.type", "samba-vfs-grpc"));
    }

    /**
     * Verifies both the gateway actor and the delegated user proof, returning a
     * {@link IdentityProvenance#DELEGATED_GATEWAY} identity suitable for
     * {@code ObjectStoreApplicationAuthorizer}.
     */
    public Mono<AuthenticatedIdentity> verifyEnvelope(GatewayDelegationEnvelope envelope) {
        return Mono.defer(() -> {
            final AuthenticatedIdentity gatewayActor;
            try {
                gatewayActor = verifyGatewayActor(envelope);
            } catch (GatewayAuthenticationException ex) {
                return Mono.error(ex);
            }

            String subjectId = envelope.getDelegatedSubjectId();
            if (subjectId == null || subjectId.isBlank()) {
                return Mono.error(new DelegationVerificationException("Missing delegated_subject_id"));
            }
            if (subjectId.equals(gatewayActor.principalId().value())) {
                return Mono.error(new DelegationVerificationException(
                        "Delegated subject must be distinct from gateway actor"));
            }
            Instant now = clock.instant();
            long nowSec = now.getEpochSecond();
            long issued = envelope.getIssuedAtEpochSec();
            long expires = envelope.getExpiresAtEpochSec();
            long skew = properties.getMaxDelegationSkewSeconds();
            if (issued <= 0 || expires <= issued || nowSec > expires + skew || issued > nowSec + skew) {
                return Mono.error(new DelegationVerificationException("Delegation envelope timestamp outside valid window"));
            }
            if (envelope.getNonce().isBlank()) {
                return Mono.error(new DelegationVerificationException("Missing delegation nonce"));
            }

            String subjectSecret = properties.getSubjectDelegationSecrets().get(subjectId);
            if (subjectSecret == null || subjectSecret.isBlank()) {
                return Mono.error(new DelegationVerificationException(
                        "No verified delegation trust configured for subject: " + subjectId));
            }

            String expectedProof = computeDelegationProofHex(
                    subjectSecret,
                    gatewayActor.principalId().value(),
                    subjectId,
                    issued,
                    expires,
                    envelope.getNonce());
            boolean proofValid = MessageDigest.isEqual(
                    expectedProof.getBytes(StandardCharsets.UTF_8),
                    envelope.getDelegationProofHmacHex().toLowerCase().getBytes(StandardCharsets.UTF_8));
            if (!proofValid) {
                return Mono.error(new DelegationVerificationException(
                        "Invalid cryptographic delegation proof for subject: " + subjectId));
            }

            Set<String> scopes = new LinkedHashSet<>(envelope.getRequestedScopesList());
            if (scopes.isEmpty()) {
                scopes.add("storage:object");
            }
            DelegatedCallerClaim claim = new DelegatedCallerClaim(
                    Optional.of(new PrincipalId(subjectId)),
                    Optional.empty(),
                    scopes);
            return verifyDelegatedCaller(gatewayActor, claim);
        });
    }

    @Override
    public Mono<AuthenticatedIdentity> verifyDelegatedCaller(
            AuthenticatedIdentity gatewayActor,
            DelegatedCallerClaim claim) {
        Objects.requireNonNull(gatewayActor, "gatewayActor must not be null");
        Objects.requireNonNull(claim, "claim must not be null");
        if (gatewayActor.callerType() != CallerType.SERVICE_GATEWAY) {
            return Mono.error(new DelegationVerificationException("Actor is not a gateway principal"));
        }
        PrincipalId subjectPrincipal = claim.claimedPrincipalId()
                .orElseThrow(() -> new DelegationVerificationException("Delegated caller PrincipalId required"));
        Instant now = clock.instant();
        DelegationContext context = new DelegationContext(
                gatewayActor.principalId(),
                gatewayActor.callerType(),
                gatewayActor.provenance(),
                now,
                claim.requestedScopes(),
                1);
        return Mono.just(new AuthenticatedIdentity(
                subjectPrincipal,
                CallerType.HUMAN,
                IdentityProvenance.DELEGATED_GATEWAY,
                Optional.empty(),
                Optional.of(context),
                Optional.of(subjectPrincipal.value()),
                now,
                Map.of(
                        "auth.mechanism", "samba-vfs-delegated-grpc",
                        "s3.principal", subjectPrincipal.value(),
                        "gateway.principal", gatewayActor.principalId().value())));
    }

    public static String computeDelegationProofHex(
            String subjectSecret,
            String gatewayPrincipalId,
            String delegatedSubjectId,
            long issuedAtEpochSec,
            long expiresAtEpochSec,
            String nonce) {
        String canonical = gatewayPrincipalId + "|" + delegatedSubjectId + "|"
                + issuedAtEpochSec + "|" + expiresAtEpochSec + "|" + nonce;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(subjectSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return HexFormat.of().formatHex(mac.doFinal(canonical.getBytes(StandardCharsets.UTF_8)));
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("HmacSHA256 unavailable", ex);
        }
    }

    public static final class GatewayAuthenticationException extends RuntimeException {
        public GatewayAuthenticationException(String message) {
            super(message);
        }
    }

    public static final class DelegationVerificationException extends RuntimeException {
        public DelegationVerificationException(String message) {
            super(message);
        }
    }
}
