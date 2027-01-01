package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Response for POST /{bucket}/{key}?uploadId (CompleteMultipartUpload).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "CompleteMultipartUploadResult")
public record CompleteMultipartUploadQuery(
    @JacksonXmlProperty(localName = "Bucket")
    String bucket,
    @JacksonXmlProperty(localName = "Key")
    String key,
    @JacksonXmlProperty(localName = "ETag")
    String etag,
    @JacksonXmlProperty(localName = "ChecksumCRC32")
    String checksumCrc32,
    @JacksonXmlProperty(localName = "ChecksumCRC32C")
    String checksumCrc32c,
    @JacksonXmlProperty(localName = "ChecksumCRC64NVME")
    String checksumCrc64nvme,
    @JacksonXmlProperty(localName = "ChecksumSHA1")
    String checksumSha1,
    @JacksonXmlProperty(localName = "ChecksumSHA256")
    String checksumSha256,
    @JacksonXmlProperty(localName = "ChecksumType")
    String checksumType
) {
    public static CompleteMultipartUploadQuery from(String bucket, String key, String etag) {
        return new CompleteMultipartUploadQuery(bucket, key, etag, null, null, null, null, null, null);
    }
}
