package com.example.magrathea.identityaccess.application.port;

import com.example.magrathea.identityaccess.domain.KerberosServiceTicket;
import com.example.magrathea.identityaccess.domain.LdapAuthenticatedEntry;
import reactor.core.publisher.Mono;

/**
 * Enterprise &amp; government directory/ticket federation port supporting LDAP/Active Directory
 * binds and Kerberos v5 / SPNEGO ({@code GSSAPI}) service tickets (backed by an offline built-in
 * KDC/LDAP directory per {@code INV-5} or external AD/FreeIPA endpoints).
 */
public interface EnterpriseDirectoryAndKerberosPort {

    Mono<LdapAuthenticatedEntry> authenticateLdapBind(String usernameOrDn, String password);

    Mono<KerberosServiceTicket> verifySpnegoOrKerberosTicket(String base64SpnegoToken, String expectedServicePrincipal);
}
