package com.example.magrathea.sync;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for the 5th protocol inbound adapter
 * ({@code sync-control-reactive-api-adapter} — <b>Magrathea Drive</b> real-time push delta stream,
 * Files On-Demand Range hydration, zero-copy rename/move, and 1-click Version Rewind).
 */
@ConfigurationProperties(prefix = "sync.api")
public class SyncProperties {

    private boolean enabled = true;
    private String basePath = "/sync/v1";
    private long watchIntervalMillis = 200L;
    private int maxHistoryEvents = 8192;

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
            this.basePath = "/sync/v1";
            return;
        }
        String clean = basePath.startsWith("/") ? basePath : "/" + basePath;
        while (clean.length() > 1 && clean.endsWith("/")) {
            clean = clean.substring(0, clean.length() - 1);
        }
        this.basePath = clean;
    }

    public long getWatchIntervalMillis() {
        return watchIntervalMillis;
    }

    public void setWatchIntervalMillis(long watchIntervalMillis) {
        this.watchIntervalMillis = Math.max(50L, watchIntervalMillis);
    }

    public int getMaxHistoryEvents() {
        return maxHistoryEvents;
    }

    public void setMaxHistoryEvents(int maxHistoryEvents) {
        this.maxHistoryEvents = Math.max(256, maxHistoryEvents);
    }
}
