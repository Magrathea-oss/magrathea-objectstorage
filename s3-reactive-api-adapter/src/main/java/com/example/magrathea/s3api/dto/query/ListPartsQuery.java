package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Response for GET /{bucket}/{key}?uploadId (ListParts).
 * Uses Jackson XML annotations for serialization via Jackson XML codec.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ListPartsResult", namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record ListPartsQuery(
    @JacksonXmlProperty(localName = "Bucket", namespace = S3_XML_NS)
    String bucket,
    @JacksonXmlProperty(localName = "Key", namespace = S3_XML_NS)
    String key,
    @JacksonXmlProperty(localName = "UploadId", namespace = S3_XML_NS)
    String uploadId,
    @JacksonXmlProperty(localName = "Initiator", namespace = S3_XML_NS)
    IdentityEntry initiator,
    @JacksonXmlProperty(localName = "Owner", namespace = S3_XML_NS)
    IdentityEntry owner,
    @JacksonXmlProperty(localName = "StorageClass", namespace = S3_XML_NS)
    String storageClass,
    @JacksonXmlElementWrapper(localName = "Part", namespace = S3_XML_NS, useWrapping = false)
    @JacksonXmlProperty(localName = "Part", namespace = S3_XML_NS)
    List<PartEntry> parts
) {
    private static final String S3_XML_NS = "http://s3.amazonaws.com/doc/2006-03-01/";

    public ListPartsQuery(String bucket, String key, String uploadId, List<PartEntry> parts) {
        this(bucket, key, uploadId, null, null, "STANDARD", parts);
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record IdentityEntry(
        @JacksonXmlProperty(localName = "ID", namespace = S3_XML_NS)
        String id,
        @JacksonXmlProperty(localName = "DisplayName", namespace = S3_XML_NS)
        String displayName
    ) {}

    /**
     * Builds the ListPartsResult reactively by collecting PartEntry flux into a list.
     */
    public static Mono<ListPartsQuery> from(String bucket, String key, String uploadId, Flux<PartEntry> parts) {
        return parts.collectList()
            .map(list -> new ListPartsQuery(bucket, key, uploadId, null, null, "STANDARD", list));
    }

    public static Mono<ListPartsQuery> from(
            String bucket, String key, String uploadId,
            IdentityEntry initiator, IdentityEntry owner, String storageClass,
            Flux<PartEntry> parts) {
        return parts.collectList()
            .map(list -> new ListPartsQuery(bucket, key, uploadId, initiator, owner,
                storageClass != null && !storageClass.isBlank() ? storageClass : "STANDARD", list));
    }

    /**
     * Inner record for each part entry in the result.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record PartEntry(
        @JacksonXmlProperty(localName = "PartNumber", namespace = S3_XML_NS)
        int partNumber,
        @JacksonXmlProperty(localName = "LastModified", namespace = S3_XML_NS)
        String lastModified,
        @JacksonXmlProperty(localName = "ETag", namespace = S3_XML_NS)
        String etag,
        @JacksonXmlProperty(localName = "Size", namespace = S3_XML_NS)
        long size
    ) {
        public static PartEntry from(int partNumber, String etag) {
            return new PartEntry(partNumber, null, etag, 0L);
        }

        public static PartEntry from(int partNumber, String etag, long size,
                                     java.time.Instant lastModified) {
            return new PartEntry(partNumber, lastModified.toString(), etag, size);
        }
    }
}
