package com.example.magrathea.webdav;

import org.ietf.jgss.GSSContext;
import org.ietf.jgss.GSSCredential;
import org.ietf.jgss.GSSException;
import org.ietf.jgss.GSSManager;

/**
 * Default JDK JGSS-based SPNEGO/Kerberos token verifier (RFC 4559 / RFC 4178).
 *
 * <p>Uses {@link GSSManager#getInstance()} directly without any Servlet filter or Servlet API
 * dependency, and is always invoked on {@link BoundedSpnegoAuthenticator}'s dedicated bounded
 * executor rather than a Reactor Netty event-loop thread.</p>
 */
public final class GssApiSpnegoTokenVerifier implements SpnegoTokenVerifier {

    private final GSSManager gssManager;

    public GssApiSpnegoTokenVerifier() {
        this(GSSManager.getInstance());
    }

    public GssApiSpnegoTokenVerifier(GSSManager gssManager) {
        this.gssManager = gssManager;
    }

    @Override
    public SpnegoVerificationResult verify(byte[] spnegoToken) {
        if (spnegoToken == null || spnegoToken.length == 0) {
            return SpnegoVerificationResult.rejected("EMPTY_SPNEGO_TOKEN");
        }
        GSSContext context = null;
        try {
            context = gssManager.createContext((GSSCredential) null);
            byte[] responseToken = context.acceptSecContext(spnegoToken, 0, spnegoToken.length);
            if (!context.isEstablished() || context.getSrcName() == null) {
                return SpnegoVerificationResult.rejected("SPNEGO_CONTEXT_NOT_ESTABLISHED");
            }
            String rawPrincipal = context.getSrcName().toString();
            int realmIdx = rawPrincipal.indexOf('@');
            String normalizedPrincipal = realmIdx > 0 ? rawPrincipal.substring(0, realmIdx) : rawPrincipal;
            return SpnegoVerificationResult.accepted(normalizedPrincipal, responseToken);
        } catch (GSSException | RuntimeException ex) {
            return SpnegoVerificationResult.rejected("SPNEGO_GSS_FAILURE:" + ex.getClass().getSimpleName());
        } finally {
            if (context != null) {
                try {
                    context.dispose();
                } catch (GSSException ignored) {
                    // Best-effort cleanup of native GSS context handles.
                }
            }
        }
    }
}
