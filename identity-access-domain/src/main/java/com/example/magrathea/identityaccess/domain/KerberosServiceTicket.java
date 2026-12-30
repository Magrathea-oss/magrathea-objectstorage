package com.example.magrathea.identityaccess.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Verified Kerberos v5 / SPNEGO ({@code GSSAPI}) service ticket authenticated against the built-in
 * offline KDC or an enterprise Active Directory / MIT Kerberos realm.
 */
public record KerberosServiceTicket(
        String clientPrincipal,
        String servicePrincipal,
        String realm,
        Instant authTime,
        Instant endTime,
        String sessionKeySha384Hex) {

    public KerberosServiceTicket {
        if (clientPrincipal == null || clientPrincipal.isBlank()) {
            throw new IllegalArgumentException("clientPrincipal is required");
        }
        if (servicePrincipal == null || servicePrincipal.isBlank()) {
            throw new IllegalArgumentException("servicePrincipal is required");
        }
        if (realm == null || realm.isBlank()) {
            throw new IllegalArgumentException("realm is required");
        }
        Objects.requireNonNull(authTime, "authTime");
        Objects.requireNonNull(endTime, "endTime");
    }

    public boolean isValidAt(Instant now) {
        return !now.isBefore(authTime.minusSeconds(60)) && now.isBefore(endTime);
    }
}
