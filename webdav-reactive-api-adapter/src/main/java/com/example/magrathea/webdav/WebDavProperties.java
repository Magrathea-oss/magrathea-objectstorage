package com.example.magrathea.webdav;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the reactive WebDAV ingress adapter (G10, ADR 0123).
 *
 * <p>Disabled by default; when enabled, enforces protected transport for HTTP Basic
 * authentication and executes any Kerberos/SPNEGO token verification on a strictly
 * bounded off-event-loop thread pool.</p>
 */
@ConfigurationProperties(prefix = "webdav.api")
public class WebDavProperties {

    private boolean enabled = false;
    private String basePath = "/webdav";
    private boolean basicEnabled = true;
    private boolean trustForwardedProto = false;
    private boolean allowInsecureLoopback = false;
    private boolean developerProfileEnabled = false;
    private String developerPrincipal = "developer-local";
    private boolean spnegoEnabled = false;
    private int spnegoMaxConcurrency = 4;
    private int spnegoMaxQueueCapacity = 32;
    private long spnegoTimeoutMillis = 2000L;
    private int maxLocks = 1024;
    private long defaultLockTtlSeconds = 300L;
    private long maxLockTtlSeconds = 3600L;
    private int maxCollectionMutationObjects = 10_000;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getBasePath() {
        return basePath;
    }

    public void setBasePath(String basePath) {
        if (basePath == null || basePath.isBlank()) {
            this.basePath = "/webdav";
            return;
        }
        String normalized = basePath.startsWith("/") ? basePath : "/" + basePath;
        while (normalized.length() > 1 && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        this.basePath = normalized;
    }

    public boolean isBasicEnabled() {
        return basicEnabled;
    }

    public void setBasicEnabled(boolean basicEnabled) {
        this.basicEnabled = basicEnabled;
    }

    public boolean isTrustForwardedProto() {
        return trustForwardedProto;
    }

    public void setTrustForwardedProto(boolean trustForwardedProto) {
        this.trustForwardedProto = trustForwardedProto;
    }

    public boolean isAllowInsecureLoopback() {
        return allowInsecureLoopback;
    }

    public void setAllowInsecureLoopback(boolean allowInsecureLoopback) {
        this.allowInsecureLoopback = allowInsecureLoopback;
    }

    public boolean isDeveloperProfileEnabled() {
        return developerProfileEnabled;
    }

    public void setDeveloperProfileEnabled(boolean developerProfileEnabled) {
        this.developerProfileEnabled = developerProfileEnabled;
    }

    public String getDeveloperPrincipal() {
        return developerPrincipal;
    }

    public void setDeveloperPrincipal(String developerPrincipal) {
        this.developerPrincipal = (developerPrincipal == null || developerPrincipal.isBlank())
                ? "developer-local"
                : developerPrincipal;
    }

    public boolean isSpnegoEnabled() {
        return spnegoEnabled;
    }

    public void setSpnegoEnabled(boolean spnegoEnabled) {
        this.spnegoEnabled = spnegoEnabled;
    }

    public int getSpnegoMaxConcurrency() {
        return spnegoMaxConcurrency;
    }

    public void setSpnegoMaxConcurrency(int spnegoMaxConcurrency) {
        this.spnegoMaxConcurrency = Math.max(1, spnegoMaxConcurrency);
    }

    public int getSpnegoMaxQueueCapacity() {
        return spnegoMaxQueueCapacity;
    }

    public void setSpnegoMaxQueueCapacity(int spnegoMaxQueueCapacity) {
        this.spnegoMaxQueueCapacity = Math.max(0, spnegoMaxQueueCapacity);
    }

    public long getSpnegoTimeoutMillis() {
        return spnegoTimeoutMillis;
    }

    public void setSpnegoTimeoutMillis(long spnegoTimeoutMillis) {
        this.spnegoTimeoutMillis = Math.max(50L, spnegoTimeoutMillis);
    }

    public int getMaxLocks() {
        return maxLocks;
    }

    public void setMaxLocks(int maxLocks) {
        this.maxLocks = Math.max(1, maxLocks);
    }

    public long getDefaultLockTtlSeconds() {
        return defaultLockTtlSeconds;
    }

    public void setDefaultLockTtlSeconds(long defaultLockTtlSeconds) {
        this.defaultLockTtlSeconds = Math.max(1L, defaultLockTtlSeconds);
    }

    public long getMaxLockTtlSeconds() {
        return maxLockTtlSeconds;
    }

    public void setMaxLockTtlSeconds(long maxLockTtlSeconds) {
        this.maxLockTtlSeconds = Math.max(1L, maxLockTtlSeconds);
    }

    public int getMaxCollectionMutationObjects() {
        return maxCollectionMutationObjects;
    }

    public void setMaxCollectionMutationObjects(int maxCollectionMutationObjects) {
        this.maxCollectionMutationObjects = Math.max(1, maxCollectionMutationObjects);
    }
}
