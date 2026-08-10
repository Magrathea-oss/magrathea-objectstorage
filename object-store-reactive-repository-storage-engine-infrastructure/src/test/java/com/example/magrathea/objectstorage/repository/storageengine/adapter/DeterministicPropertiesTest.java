package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import org.junit.jupiter.api.Test;

import java.io.StringReader;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class DeterministicPropertiesTest {

    @Test
    void outputIsSortedDeterministicAndHasNoTimestampComment() {
        Properties first = new Properties();
        first.setProperty("zeta", "last");
        first.setProperty("alpha", "first");
        Properties second = new Properties();
        second.setProperty("alpha", "first");
        second.setProperty("zeta", "last");

        String left = DeterministicProperties.serialize(first);
        String right = DeterministicProperties.serialize(second);

        assertEquals("alpha=first\nzeta=last\n", left);
        assertEquals(left, right);
        assertFalse(left.lines().anyMatch(line -> line.startsWith("#")));
    }

    @Test
    void specialCharactersControlsAndUtf8RoundTripThroughPropertiesLoad() throws Exception {
        String key = " key:=#!\\\t\n\r\f" + (char) 1 + "-κλειδί";
        String value = " value:=#!\\\t\n\r\f" + (char) 2 + "-日本語-€";
        Properties source = new Properties();
        source.setProperty(key, value);

        String serialized = DeterministicProperties.serialize(source);
        Properties restored = new Properties();
        restored.load(new StringReader(serialized));

        assertEquals(value, restored.getProperty(key));
        assertEquals(source, restored);
    }
}
