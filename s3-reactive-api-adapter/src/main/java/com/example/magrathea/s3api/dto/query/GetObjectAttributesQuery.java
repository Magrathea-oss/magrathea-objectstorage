package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

/**
 * Response for GET /{bucket}/{key}?attributes.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "GetObjectAttributesOutput")
public record GetObjectAttributesQuery(
    @JacksonXmlProperty(localName = "Key")
    String key,
    @JacksonXmlProperty(localName = "ContentType")
    String contentType,
    @JacksonXmlProperty(localName = "ObjectSize")
    long size,
    @JacksonXmlProperty(localName = "StorageClass")
    String storageClass,
    @JacksonXmlProperty(localName = "ETag")
    String etag,
    @JacksonXmlProperty(localName = "Checksum")
    ChecksumXml checksum
) {
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ChecksumXml(
        @JacksonXmlProperty(localName = "ChecksumCRC32") String crc32,
        @JacksonXmlProperty(localName = "ChecksumCRC32C") String crc32c,
        @JacksonXmlProperty(localName = "ChecksumCRC64NVME") String crc64nvme,
        @JacksonXmlProperty(localName = "ChecksumSHA1") String sha1,
        @JacksonXmlProperty(localName = "ChecksumSHA256") String sha256
    ) {}

    public static GetObjectAttributesQuery from(S3Object obj) {
        ChecksumXml checksumXml = null;
        if (obj.checksum() != null && obj.checksum().checksums() != null && !obj.checksum().checksums().isEmpty()) {
            String c32 = null, c32c = null, c64 = null, s1 = null, s256 = null;
            for (ChecksumValue cv : obj.checksum().checksums()) {
                if (cv.algorithm() == ChecksumAlgorithm.CRC32) c32 = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.CRC32C) c32c = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.CRC64NVME) c64 = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.SHA1) s1 = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.SHA256) s256 = cv.base64Value();
            }
            if (c32 != null || c32c != null || c64 != null || s1 != null || s256 != null) {
                checksumXml = new ChecksumXml(c32, c32c, c64, s1, s256);
            }
        }
        return new GetObjectAttributesQuery(
            obj.key().key(),
            null,
            obj.size(),
            obj.storageClass() != null ? obj.storageClass() : "STANDARD",
            obj.etag(),
            checksumXml
        );
    }
}
