package com.example.magrathea.timemachine;

import java.util.ArrayList;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the pure-Java reactive Apple Time Machine SMB2/SMB3 + {@code AAPL}
 * inbound adapter ({@code timemachine-reactive-api-adapter}).
 *
 * <p>Disabled by default so production surfaces remain explicit opt-in.</p>
 */
@ConfigurationProperties(prefix = "timemachine.api")
public class TimeMachineProperties {

    private boolean enabled = false;
    private String bindHost = "127.0.0.1";
    private int port = 0;
    private long quotaBytes = 500L * 1024 * 1024 * 1024; // 500 GiB default Time Machine target cap
    private int multipartThresholdBytes = 5 * 1024 * 1024; // 5 MiB S3 minimum part size
    private int maxFrameBytes = 16 * 1024 * 1024;
    private long operationTimeoutMillis = 30_000L;
    private String serverName = "MagratheaTimeMachine";
    private String modelCode = "MacSamba";
    private boolean developerProfileEnabled = false;
    private String developerPrincipal = "timemachine-developer";
    private List<String> advertisedBuckets = new ArrayList<>();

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
        this.bindHost = bindHost;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public long getQuotaBytes() {
        return quotaBytes;
    }

    public void setQuotaBytes(long quotaBytes) {
        this.quotaBytes = quotaBytes;
    }

    public int getMultipartThresholdBytes() {
        return multipartThresholdBytes;
    }

    public void setMultipartThresholdBytes(int multipartThresholdBytes) {
        this.multipartThresholdBytes = multipartThresholdBytes;
    }

    public int getMaxFrameBytes() {
        return maxFrameBytes;
    }

    public void setMaxFrameBytes(int maxFrameBytes) {
        this.maxFrameBytes = maxFrameBytes;
    }

    public long getOperationTimeoutMillis() {
        return operationTimeoutMillis;
    }

    public void setOperationTimeoutMillis(long operationTimeoutMillis) {
        this.operationTimeoutMillis = operationTimeoutMillis;
    }

    public String getServerName() {
        return serverName;
    }

    public void setServerName(String serverName) {
        this.serverName = serverName;
    }

    public String getModelCode() {
        return modelCode;
    }

    public void setModelCode(String modelCode) {
        this.modelCode = modelCode;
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
        this.developerPrincipal = developerPrincipal;
    }

    public List<String> getAdvertisedBuckets() {
        return advertisedBuckets;
    }

    public void setAdvertisedBuckets(List<String> advertisedBuckets) {
        this.advertisedBuckets = advertisedBuckets == null ? new ArrayList<>() : new ArrayList<>(advertisedBuckets);
    }
}
