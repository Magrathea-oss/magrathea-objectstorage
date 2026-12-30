package com.example.magrathea.identityaccess.domain;

/**
 * Pure domain exceptions for {@code identity-access} federation and Post-Quantum trust verification.
 */
public final class IdentityFederationExceptions {

    private IdentityFederationExceptions() {}

    public static class IdentityAccessException extends RuntimeException {
        public IdentityAccessException(String message) {
            super(message);
        }
    }

    public static final class InvalidWebIdentityTokenException extends IdentityAccessException {
        public InvalidWebIdentityTokenException(String message) {
            super(message);
        }
    }

    public static final class ExpiredStsSessionException extends IdentityAccessException {
        public ExpiredStsSessionException(String message) {
            super(message);
        }
    }

    public static final class KerberosAuthenticationException extends IdentityAccessException {
        public KerberosAuthenticationException(String message) {
            super(message);
        }
    }

    public static final class LdapAuthenticationException extends IdentityAccessException {
        public LdapAuthenticationException(String message) {
            super(message);
        }
    }

    public static final class PostQuantumVerificationException extends IdentityAccessException {
        public PostQuantumVerificationException(String message) {
            super(message);
        }
    }
}
