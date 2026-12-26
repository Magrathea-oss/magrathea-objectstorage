package com.example.magrathea.webdav;

/**
 * Synchronous Kerberos/SPNEGO token verification SPI executed strictly inside
 * {@link BoundedSpnegoAuthenticator}'s dedicated off-event-loop worker pool.
 */
@FunctionalInterface
public interface SpnegoTokenVerifier {

    /**
     * Verifies a decoded SPNEGO/GSS-API Negotiate token.
     *
     * @param spnegoToken decoded bytes from {@code Authorization: Negotiate <base64>}
     * @return verification outcome containing the authenticated principal name and optional
     *         mutually-authenticated response token
     */
    SpnegoVerificationResult verify(byte[] spnegoToken);

    record SpnegoVerificationResult(
            boolean authenticated,
            String principalName,
            byte[] responseToken,
            String failureReason) {

        public static SpnegoVerificationResult accepted(String principalName, byte[] responseToken) {
            return new SpnegoVerificationResult(
                    true,
                    principalName,
                    responseToken == null ? new byte[0] : responseToken.clone(),
                    null);
        }

        public static SpnegoVerificationResult rejected(String failureReason) {
            return new SpnegoVerificationResult(false, null, new byte[0], failureReason);
        }
    }
}
