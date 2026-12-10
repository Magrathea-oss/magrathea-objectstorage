package com.example.magrathea.s3api.dto.command;

import tools.jackson.dataformat.xml.annotation.JacksonXmlElementWrapper;
import tools.jackson.dataformat.xml.annotation.JacksonXmlProperty;
import tools.jackson.dataformat.xml.annotation.JacksonXmlRootElement;

import java.util.List;

/**
 * Command DTO for DeleteObjects XML body (POST /{bucket}?delete).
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
    boolean quiet
) {
    public record ObjectEntry(
        @JacksonXmlProperty(
            localName = "Key",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String key,
        @JacksonXmlProperty(
            localName = "VersionId",
            namespace = "http://s3.amazonaws.com/doc/2006-03-01/")
        String versionId
    ) {}
}
