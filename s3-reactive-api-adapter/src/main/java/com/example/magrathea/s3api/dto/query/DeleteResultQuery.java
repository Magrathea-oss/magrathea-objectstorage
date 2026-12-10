package com.example.magrathea.s3api.dto.query;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * Response for POST /{bucket}?delete (DeleteObjects).
 * Uses Jackson XML annotations for serialization via Jackson XML codec.
 */
@JacksonXmlRootElement(
    localName = "DeleteResult",
    namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record DeleteResultQuery(
    @JacksonXmlElementWrapper(
        localName = "Deleted",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/",
        useWrapping = false)
    @JacksonXmlProperty(
        localName = "Deleted",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
    List<DeletedEntry> deleted,
    @JacksonXmlElementWrapper(
        localName = "Error",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/",
        useWrapping = false)
    @JacksonXmlProperty(
        localName = "Error",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
    List<ErrorEntry> errors
) {
    public DeleteResultQuery(List<DeletedEntry> deleted) {
        this(deleted, List.of());
    }

    /**
     * Builds the DeleteResult reactively by collecting keys flux into a list.
     */
    public static Mono<DeleteResultQuery> from(Flux<String> keys) {
        return keys.map(DeletedEntry::new).collectList()
            .map(deleted -> new DeleteResultQuery(deleted, List.of()));
    }

    public record DeletedEntry(
        @JacksonXmlProperty(
            localName = "Key",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String key
    ) {}

    public record ErrorEntry(
        @JacksonXmlProperty(
            localName = "Key",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String key,
        @JacksonXmlProperty(
            localName = "VersionId",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String versionId,
        @JacksonXmlProperty(
            localName = "Code",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String code,
        @JacksonXmlProperty(
            localName = "Message",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String message
    ) {}
}
