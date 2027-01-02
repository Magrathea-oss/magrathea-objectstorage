package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Command DTO for DeleteObjects XML body (POST /{bucket}?delete).
 * {@code <Quiet>} is optional per S3 specification and defaults to {@code false}.
 */
@JacksonXmlRootElement(
    localName = "Delete",
    namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
public record DeleteObjectsCommand(
    @JacksonXmlElementWrapper(
        localName = "Object",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/",
        useWrapping = false)
    @JacksonXmlProperty(
        localName = "Object",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
    List<ObjectEntry> objects,
    @JacksonXmlProperty(
        localName = "Quiet",
        namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
    Boolean quiet
) {
    public List<ObjectEntry> objects() {
        return objects == null ? List.of() : objects;
    }

    public boolean isQuiet() {
        return Boolean.TRUE.equals(quiet);
    }

    public record ObjectEntry(
        @JacksonXmlProperty(
            localName = "Key",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String key,
        @JacksonXmlProperty(
            localName = "VersionId",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String versionId,
        @JacksonXmlProperty(
            localName = "ETag",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String etag,
        @JacksonXmlProperty(
            localName = "LastModifiedTime",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String lastModifiedTime,
        @JacksonXmlProperty(
            localName = "Size",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        Long size
    ) {
        public ObjectEntry(String key, String versionId) {
            this(key, versionId, null, null, null);
        }
    }
}
