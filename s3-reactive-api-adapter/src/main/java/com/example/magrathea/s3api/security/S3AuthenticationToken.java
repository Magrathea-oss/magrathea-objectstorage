package com.example.magrathea.s3api.security;

import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.core.GrantedAuthority;

import java.util.Collection;
import java.util.List;

public final class S3AuthenticationToken extends AbstractAuthenticationToken {

    private final String principal;
    private final String accessKey;
    private final String principalArn;
    private final String accountId;
    private final boolean signedPrincipal;

    private S3AuthenticationToken(
            String principal,
            String accessKey,
            String principalArn,
            String accountId,
            boolean signedPrincipal,
            Collection<? extends GrantedAuthority> authorities) {
        super(authorities);
        this.principal = principal;
        this.accessKey = accessKey;
        this.principalArn = principalArn != null && !principalArn.isBlank()
            ? principalArn
            : (principal != null && principal.startsWith("arn:") ? principal : null);
        this.accountId = accountId != null && !accountId.isBlank()
            ? accountId
            : extractAccountIdFromArn(this.principalArn);
        this.signedPrincipal = signedPrincipal;
        setAuthenticated(true);
    }

    public static S3AuthenticationToken authenticated(String principal) {
        return new S3AuthenticationToken(principal, null, null, null, true, List.of());
    }

    public static S3AuthenticationToken authenticated(
            String principal, String accessKey, String principalArn, String accountId) {
        return new S3AuthenticationToken(principal, accessKey, principalArn, accountId, true, List.of());
    }

    public static S3AuthenticationToken anonymous() {
        return new S3AuthenticationToken("anonymous", null, null, null, false, List.of());
    }

    public boolean isSignedPrincipal() {
        return signedPrincipal;
    }

    public String accessKey() {
        return accessKey;
    }

    public String principalArn() {
        return principalArn;
    }

    public String accountId() {
        return accountId;
    }

    private static String extractAccountIdFromArn(String arn) {
        if (arn == null || !arn.startsWith("arn:")) {
            return null;
        }
        String[] parts = arn.split(":", 6);
        return parts.length >= 5 && !parts[4].isBlank() ? parts[4] : null;
    }

    @Override
    public Object getCredentials() {
        return "";
    }

    @Override
    public Object getPrincipal() {
        return principal;
    }

    @Override
    public String getName() {
        return principal;
    }
}
