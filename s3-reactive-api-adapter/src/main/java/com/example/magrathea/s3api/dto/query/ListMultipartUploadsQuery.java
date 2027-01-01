package com.example.magrathea.s3api.dto.query;

import com.fasterxml.jackson.annotation.JsonInclude;
import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;
import java.util.List;

/**
 * Response for GET /{bucket}?uploads (ListMultipartUploads).
 * Uses Jackson XML annotations for serialization via Jackson XML codec.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JacksonXmlRootElement(localName = "ListMultipartUploadsResult", namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record ListMultipartUploadsQuery(
    @JacksonXmlProperty(localName = "Bucket", namespace = S3_XML_NS)
    String bucket,
    @JacksonXmlElementWrapper(localName = "Upload", namespace = S3_XML_NS, useWrapping = false)
    @JacksonXmlProperty(localName = "Upload", namespace = S3_XML_NS)
    List<UploadEntry> uploads
) {
    private static final String S3_XML_NS = "http://s3.amazonaws.com/doc/2006-03-01/";

    /**
     * Builds the ListMultipartUploadsResult reactively by collecting UploadEntry flux into a list.
     */
    public static Mono<ListMultipartUploadsQuery> from(String bucket, Flux<UploadEntry> uploads) {
        return uploads.collectList()
            .map(list -> new ListMultipartUploadsQuery(bucket, list));
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record IdentityEntry(
        @JacksonXmlProperty(localName = "ID", namespace = S3_XML_NS)
        String id,
        @JacksonXmlProperty(localName = "DisplayName", namespace = S3_XML_NS)
        String displayName
    ) {}

    /**
     * Inner record for each upload entry in the result.
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record UploadEntry(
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
        @JacksonXmlProperty(localName = "Initiated", namespace = S3_XML_NS)
        String initiated
    ) {
        public static UploadEntry from(String key, String uploadId, Instant initiated) {
            return new UploadEntry(key, uploadId, null, null, "STANDARD", initiated.toString());
        }

        public static UploadEntry from(
                String key, String uploadId, IdentityEntry initiator, IdentityEntry owner,
                String storageClass, Instant initiated) {
            return new UploadEntry(key, uploadId, initiator, owner,
                storageClass != null && !storageClass.isBlank() ? storageClass : "STANDARD",
                initiated.toString());
        }
    }
}
