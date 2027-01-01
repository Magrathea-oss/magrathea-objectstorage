package com.example.magrathea.s3api.dto.query;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Response for GET /{bucket}/{key}?attributes.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "GetObjectAttributesOutput", namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record GetObjectAttributesQuery(
    @JacksonXmlProperty(localName = "ETag", namespace = S3_XML_NAMESPACE)
    String etag,
    @JacksonXmlProperty(localName = "Checksum", namespace = S3_XML_NAMESPACE)
    ChecksumXml checksum,
    @JacksonXmlProperty(localName = "ObjectParts", namespace = S3_XML_NAMESPACE)
    ObjectPartsXml objectParts,
    @JacksonXmlProperty(localName = "StorageClass", namespace = S3_XML_NAMESPACE)
    String storageClass,
    @JacksonXmlProperty(localName = "ObjectSize", namespace = S3_XML_NAMESPACE)
    Long size
) {
    private static final String S3_XML_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ChecksumXml(
        @JacksonXmlProperty(localName = "ChecksumCRC32", namespace = S3_XML_NAMESPACE) String crc32,
        @JacksonXmlProperty(localName = "ChecksumCRC32C", namespace = S3_XML_NAMESPACE) String crc32c,
        @JacksonXmlProperty(localName = "ChecksumCRC64NVME", namespace = S3_XML_NAMESPACE) String crc64nvme,
        @JacksonXmlProperty(localName = "ChecksumSHA1", namespace = S3_XML_NAMESPACE) String sha1,
        @JacksonXmlProperty(localName = "ChecksumSHA256", namespace = S3_XML_NAMESPACE) String sha256,
        @JacksonXmlProperty(localName = "ChecksumType", namespace = S3_XML_NAMESPACE) String checksumType
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record ObjectPartsXml(
        @JacksonXmlProperty(localName = "PartsCount", namespace = S3_XML_NAMESPACE)
        Integer partsCount,
        @JacksonXmlProperty(localName = "PartNumberMarker", namespace = S3_XML_NAMESPACE)
        Integer partNumberMarker,
        @JacksonXmlProperty(localName = "NextPartNumberMarker", namespace = S3_XML_NAMESPACE)
        Integer nextPartNumberMarker,
        @JacksonXmlProperty(localName = "MaxParts", namespace = S3_XML_NAMESPACE)
        Integer maxParts,
        @JacksonXmlProperty(localName = "IsTruncated", namespace = S3_XML_NAMESPACE)
        Boolean isTruncated,
        @JacksonXmlElementWrapper(localName = "Part", namespace = S3_XML_NAMESPACE, useWrapping = false)
        @JacksonXmlProperty(localName = "Part", namespace = S3_XML_NAMESPACE)
        List<PartXml> parts
    ) {}

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record PartXml(
        @JacksonXmlProperty(localName = "PartNumber", namespace = S3_XML_NAMESPACE)
        int partNumber,
        @JacksonXmlProperty(localName = "Size", namespace = S3_XML_NAMESPACE)
        long size,
        @JacksonXmlProperty(localName = "ChecksumCRC32", namespace = S3_XML_NAMESPACE) String crc32,
        @JacksonXmlProperty(localName = "ChecksumCRC32C", namespace = S3_XML_NAMESPACE) String crc32c,
        @JacksonXmlProperty(localName = "ChecksumCRC64NVME", namespace = S3_XML_NAMESPACE) String crc64nvme,
        @JacksonXmlProperty(localName = "ChecksumSHA1", namespace = S3_XML_NAMESPACE) String sha1,
        @JacksonXmlProperty(localName = "ChecksumSHA256", namespace = S3_XML_NAMESPACE) String sha256
    ) {}

    public static GetObjectAttributesQuery from(S3Object obj) {
        return from(obj, Set.of(), 1000, 0, false);
    }

    public static GetObjectAttributesQuery from(
            S3Object obj, Set<String> requestedAttributes, int maxParts, int partNumberMarker) {
        return from(obj, requestedAttributes, maxParts, partNumberMarker, false);
    }

    public static GetObjectAttributesQuery from(
            S3Object obj, Set<String> requestedAttributes, int maxParts, int partNumberMarker, boolean unquoteEtag) {
        boolean all = requestedAttributes == null || requestedAttributes.isEmpty();
        boolean wantEtag = all || requestedAttributes.contains("ETag");
        boolean wantChecksum = all || requestedAttributes.contains("Checksum");
        boolean wantParts = requestedAttributes != null && requestedAttributes.contains("ObjectParts");
        boolean wantStorageClass = all || requestedAttributes.contains("StorageClass");
        boolean wantSize = all || requestedAttributes.contains("ObjectSize");

        String unquotedEtag = (wantEtag && obj.etag() != null)
            ? (unquoteEtag ? obj.etag().replace("\"", "") : obj.etag())
            : null;

        ChecksumXml checksumXml = null;
        if (wantChecksum && obj.checksum() != null && obj.checksum().checksums() != null
                && !obj.checksum().checksums().isEmpty()) {
            String c32 = null, c32c = null, c64 = null, s1 = null, s256 = null;
            for (ChecksumValue cv : obj.checksum().checksums()) {
                if (cv.algorithm() == ChecksumAlgorithm.CRC32) c32 = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.CRC32C) c32c = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.CRC64NVME) c64 = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.SHA1) s1 = cv.base64Value();
                else if (cv.algorithm() == ChecksumAlgorithm.SHA256) s256 = cv.base64Value();
            }
            if (c32 != null || c32c != null || c64 != null || s1 != null || s256 != null) {
                String csType = obj.userMetadata() != null
                    ? obj.userMetadata().get("x-magrathea-internal-checksum-type")
                    : null;
                checksumXml = new ChecksumXml(c32, c32c, c64, s1, s256, csType);
            }
        }

        ObjectPartsXml objectPartsXml = null;
        if (wantParts && obj.userMetadata() != null) {
            String rawParts = obj.userMetadata().get("x-magrathea-internal-mp-parts");
            String rawPartCksums = obj.userMetadata().get("x-magrathea-internal-mp-part-cksums");
            String partCksumAlgo = null;
            String[] partCksumValues = null;
            if (rawPartCksums != null && rawPartCksums.contains(":")) {
                int colon = rawPartCksums.indexOf(':');
                partCksumAlgo = rawPartCksums.substring(0, colon).trim().toUpperCase(java.util.Locale.ROOT);
                partCksumValues = rawPartCksums.substring(colon + 1).split(",", -1);
            }
            if (rawParts != null && !rawParts.isBlank()) {
                String[] tokens = rawParts.split(",");
                int totalParts = tokens.length;
                List<PartXml> pageParts = new ArrayList<>();
                int effectiveMax = Math.max(1, Math.min(maxParts, 1000));
                int lastIncluded = partNumberMarker;
                boolean truncated = false;
                for (int i = 0; i < tokens.length; i++) {
                    int pn = i + 1;
                    if (pn <= partNumberMarker) {
                        continue;
                    }
                    if (pageParts.size() >= effectiveMax) {
                        truncated = true;
                        break;
                    }
                    long partSize = Long.parseLong(tokens[i].trim());
                    String pcVal = (partCksumValues != null && i < partCksumValues.length && !partCksumValues[i].isBlank())
                        ? partCksumValues[i].trim() : null;
                    pageParts.add(new PartXml(
                        pn, partSize,
                        "CRC32".equals(partCksumAlgo) ? pcVal : null,
                        "CRC32C".equals(partCksumAlgo) ? pcVal : null,
                        "CRC64NVME".equals(partCksumAlgo) ? pcVal : null,
                        "SHA1".equals(partCksumAlgo) ? pcVal : null,
                        "SHA256".equals(partCksumAlgo) ? pcVal : null));
                    lastIncluded = pn;
                }
                objectPartsXml = new ObjectPartsXml(
                    totalParts,
                    partNumberMarker,
                    lastIncluded,
                    effectiveMax,
                    truncated,
                    pageParts
                );
            }
        }

        return new GetObjectAttributesQuery(
            unquotedEtag,
            checksumXml,
            objectPartsXml,
            wantStorageClass ? (obj.storageClass() != null ? obj.storageClass() : "STANDARD") : null,
            wantSize ? obj.size() : null
        );
    }
}
