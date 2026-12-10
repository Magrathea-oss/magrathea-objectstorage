package com.example.magrathea.s3api.dto.command;

import org.junit.jupiter.api.Test;
import tools.jackson.dataformat.xml.XmlMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DeleteObjectsCommandXmlTest {

    @Test
    void readsObjectVersionSelectionAndQuietFromTheS3ProtocolNamespace() throws Exception {
        var xml = """
            <Delete xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
              <Object><Key>customers/acme/records/a.txt</Key><VersionId>historical-v1</VersionId></Object>
              <Object><Key>customers/acme/records/b.txt</Key></Object>
              <Quiet>true</Quiet>
            </Delete>
            """;

        var command = XmlMapper.builder().build().readValue(xml, DeleteObjectsCommand.class);

        assertEquals(2, command.objects().size());
        assertEquals("customers/acme/records/a.txt", command.objects().get(0).key());
        assertEquals("historical-v1", command.objects().get(0).versionId());
        assertEquals("customers/acme/records/b.txt", command.objects().get(1).key());
        assertNull(command.objects().get(1).versionId());
        assertTrue(command.quiet());
    }
}
