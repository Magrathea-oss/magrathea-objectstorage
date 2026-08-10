package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import java.util.ArrayList;
import java.util.Properties;

/** Allocation-conscious deterministic text compatible with {@link Properties#load}. */
final class DeterministicProperties {

    private DeterministicProperties() {
    }

    static String serialize(Properties properties) {
        ArrayList<String> names = new ArrayList<>(properties.stringPropertyNames());
        names.sort(String::compareTo);
        StringBuilder output = new StringBuilder(Math.max(64, names.size() * 48));
        for (String name : names) {
            appendEscaped(output, name);
            output.append('=');
            appendEscaped(output, properties.getProperty(name));
            output.append('\n');
        }
        return output.toString();
    }

    private static void appendEscaped(StringBuilder output, String value) {
        for (int index = 0; index < value.length(); index++) {
            char character = value.charAt(index);
            switch (character) {
                case ' ' -> output.append("\\ ");
                case '\\' -> output.append("\\\\");
                case '\t' -> output.append("\\t");
                case '\n' -> output.append("\\n");
                case '\r' -> output.append("\\r");
                case '\f' -> output.append("\\f");
                case '=', ':', '#', '!' -> output.append('\\').append(character);
                default -> {
                    if (character < 0x20) {
                        output.append("\\u")
                            .append(Character.forDigit((character >>> 12) & 0xf, 16))
                            .append(Character.forDigit((character >>> 8) & 0xf, 16))
                            .append(Character.forDigit((character >>> 4) & 0xf, 16))
                            .append(Character.forDigit(character & 0xf, 16));
                    } else {
                        output.append(character);
                    }
                }
            }
        }
    }
}
