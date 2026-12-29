package com.example.magrathea.sambagateway;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the dedicated Samba VFS gRPC gateway adapter (G11, D07, ADR 0124).
 */
@ConfigurationProperties(prefix = "samba.gateway")
public class SambaGatewayProperties {

    private boolean enabled = false;
    private String bindHost = "127.0.0.1";
    private int port = 0;
    private boolean binarySocketEnabled = true;
    private int binarySocketPort = 0;
    private int maxPrefixMutationObjects = 10_000;
    private int maxInboundMessageBytes = 16 * 1024 * 1024;
    private int maxReadLengthBytes = 4 * 1024 * 1024;
    private int maxListEntries = 1000;
    private long maxDelegationSkewSeconds = 60L;
    private long operationTimeoutMillis = 10_000L;
    /**
     * Explicit allow-list mapping gatewayPrincipalId -> expected gateway credential/mTLS digest.
     */
    private Map<String, String> trustedGateways = new LinkedHashMap<>();
    /**
     * Independent per-subject delegation proof verifier secrets (distinct from gateway credentials)
     * so a compromised or misconfigured gateway cannot arbitrarily impersonate other users.
     */
    private Map<String, String> subjectDelegationSecrets = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getBindHost() {
        return bindHost;
    }

    public void setBindHost(String bindHost) {
        this.bindHost = (bindHost == null || bindHost.isBlank()) ? "127.0.0.1" : bindHost;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = Math.max(0, port);
    }

    public boolean isBinarySocketEnabled() {
        return binarySocketEnabled;
    }

    public void setBinarySocketEnabled(boolean binarySocketEnabled) {
        this.binarySocketEnabled = binarySocketEnabled;
    }

    public int getBinarySocketPort() {
        return binarySocketPort;
    }

    public void setBinarySocketPort(int binarySocketPort) {
        this.binarySocketPort = Math.max(0, binarySocketPort);
    }

    public int getMaxPrefixMutationObjects() {
        return maxPrefixMutationObjects;
    }

    public void setMaxPrefixMutationObjects(int maxPrefixMutationObjects) {
        this.maxPrefixMutationObjects = Math.max(1, maxPrefixMutationObjects);
    }

    public int getMaxInboundMessageBytes() {
        return maxInboundMessageBytes;
    }

    public void setMaxInboundMessageBytes(int maxInboundMessageBytes) {
        this.maxInboundMessageBytes = Math.max(4096, maxInboundMessageBytes);
    }

    public int getMaxReadLengthBytes() {
        return maxReadLengthBytes;
    }

    public void setMaxReadLengthBytes(int maxReadLengthBytes) {
        this.maxReadLengthBytes = Math.max(1024, maxReadLengthBytes);
    }

    public int getMaxListEntries() {
        return maxListEntries;
    }

    public void setMaxListEntries(int maxListEntries) {
        this.maxListEntries = Math.max(1, maxListEntries);
    }

    public long getMaxDelegationSkewSeconds() {
        return maxDelegationSkewSeconds;
    }

    public void setMaxDelegationSkewSeconds(long maxDelegationSkewSeconds) {
        this.maxDelegationSkewSeconds = Math.max(1L, maxDelegationSkewSeconds);
    }

    public long getOperationTimeoutMillis() {
        return operationTimeoutMillis;
    }

    public void setOperationTimeoutMillis(long operationTimeoutMillis) {
        this.operationTimeoutMillis = Math.max(200L, operationTimeoutMillis);
    }

    public Map<String, String> getTrustedGateways() {
        return trustedGateways;
    }

    public void setTrustedGateways(Map<String, String> trustedGateways) {
        this.trustedGateways = trustedGateways == null ? new LinkedHashMap<>() : trustedGateways;
    }

    public Map<String, String> getSubjectDelegationSecrets() {
        return subjectDelegationSecrets;
    }

    public void setSubjectDelegationSecrets(Map<String, String> subjectDelegationSecrets) {
        this.subjectDelegationSecrets = subjectDelegationSecrets == null ? new LinkedHashMap<>() : subjectDelegationSecrets;
    }
}
