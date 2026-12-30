package com.example.magrathea.s3tables;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "s3tables.api")
public class S3TablesProperties {

    private boolean enabled = true;
    private String icebergBasePath = "/iceberg/v1";
    private String tablesBasePath = "/tables";
    private String defaultRegion = "us-east-1";
    private String publicS3Endpoint = "";

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getIcebergBasePath() {
        return icebergBasePath;
    }

    public void setIcebergBasePath(String icebergBasePath) {
        this.icebergBasePath = icebergBasePath;
    }

    public String getTablesBasePath() {
        return tablesBasePath;
    }

    public void setTablesBasePath(String tablesBasePath) {
        this.tablesBasePath = tablesBasePath;
    }

    public String getDefaultRegion() {
        return defaultRegion;
    }

    public void setDefaultRegion(String defaultRegion) {
        this.defaultRegion = defaultRegion;
    }

    public String getPublicS3Endpoint() {
        return publicS3Endpoint;
    }

    public void setPublicS3Endpoint(String publicS3Endpoint) {
        this.publicS3Endpoint = publicS3Endpoint;
    }
}
