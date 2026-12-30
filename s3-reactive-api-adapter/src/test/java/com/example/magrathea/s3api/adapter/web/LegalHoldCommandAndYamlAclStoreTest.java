package com.example.magrathea.s3api.adapter.web;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.example.magrathea.s3api.dto.command.LegalHoldCommand;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LegalHoldCommandAndYamlAclStoreTest {

    @Test
    void legalHoldCommandAcceptsOnlyStrictOnOrOff() {
        assertTrue(new LegalHoldCommand("ON").isValid());
        assertTrue(new LegalHoldCommand("ON").isActive());
        assertTrue(new LegalHoldCommand("OFF").isValid());
        assertFalse(new LegalHoldCommand("OFF").isActive());

        assertFalse(new LegalHoldCommand(null).isValid());
        assertFalse(new LegalHoldCommand("").isValid());
        assertFalse(new LegalHoldCommand("on").isValid());
        assertFalse(new LegalHoldCommand("INVALID").isValid());
    }

    @Test
    void aclStorePersistsYamlSidecarsWithoutPropertiesFiles(@TempDir Path tempDir) throws IOException {
        S3ObjectAclStore store = new S3ObjectAclStore(tempDir);
        store.save("audit-vault", "reports/2026:q4.pdf", "public-read", "AllUsers");

        var loaded = store.find("audit-vault", "reports/2026:q4.pdf");
        assertTrue(loaded.isPresent());
        assertEquals("public-read", loaded.get().permission());
        assertEquals("AllUsers", loaded.get().grantee());

        try (Stream<Path> walk = Files.walk(tempDir)) {
            List<Path> files = walk.filter(Files::isRegularFile).toList();
            assertEquals(1, files.size());
            assertTrue(files.getFirst().getFileName().toString().endsWith(".yaml"));
        }
    }
}
