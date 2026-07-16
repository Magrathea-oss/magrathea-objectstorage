package com.example.magrathea.storageengine.fault.application;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/** Strict canonical UTF-8 schema-1 codec. It accepts no whitespace or alternate spelling. */
public final class LocalFaultPlanCodecV1 {
    private LocalFaultPlanCodecV1() { }

    public static LocalFaultPlanV1 decode(byte[] canonicalBytes, String suppliedHash) {
        if (canonicalBytes == null) {
            throw rejected(FaultInjectionException.Code.INVALID_PLAN, "plan bytes are required");
        }
        String text = new String(canonicalBytes, StandardCharsets.UTF_8);
        if (!java.util.Arrays.equals(canonicalBytes, text.getBytes(StandardCharsets.UTF_8))
                || text.isBlank() || text.contains("\r") || text.endsWith("\n")
                || text.chars().anyMatch(ch -> ch == '\t' || ch == 0)) {
            throw rejected(FaultInjectionException.Code.REJECTED_NON_CANONICAL_HASH,
                    "plan must use the single canonical UTF-8 representation");
        }
        String[] lines = text.split("\n", -1);
        String[] header = lines[0].split("\\|", -1);
        if (header.length != 5) {
            throw rejected(FaultInjectionException.Code.INVALID_PLAN, "invalid schema-1 header");
        }
        int schema = integer(header[0]);
        if (schema != LocalFaultPlanV1.SCHEMA_VERSION) {
            throw rejected(FaultInjectionException.Code.REJECTED_UNKNOWN_SCHEMA,
                    "unknown local fault schema");
        }
        List<LocalFaultRuleV1> rules = new ArrayList<>();
        for (int index = 1; index < lines.length; index++) {
            String[] fields = lines[index].split("\\|", -1);
            if (fields.length != 11) {
                throw rejected(FaultInjectionException.Code.INVALID_PLAN,
                        "invalid schema-1 rule field count");
            }
            LocalFaultPointV1 point = enumValue(LocalFaultPointV1.class, fields[2]);
            LocalFaultRepresentationV1 representation = enumValue(
                    LocalFaultRepresentationV1.class, fields[3]);
            LocalFaultActionV1 action = action(fields[4]);
            rules.add(new LocalFaultRuleV1(fields[0], fields[1], point, representation, action,
                    fields[5], positiveLong(fields[6]), nonNegativeLong(fields[7]),
                    integer(fields[8]), integer(fields[9]), integer(fields[10])));
        }
        LocalFaultPlanV1 decoded = new LocalFaultPlanV1(schema, header[1], suppliedHash,
                integer(header[2]), integer(header[3]), integer(header[4]), rules);
        if (!text.equals(new String(decoded.canonicalBytes(), StandardCharsets.UTF_8))) {
            throw rejected(FaultInjectionException.Code.REJECTED_NON_CANONICAL_HASH,
                    "decoded plan was not in canonical field or list order");
        }
        return decoded;
    }

    private static int integer(String value) {
        if (!value.matches("-?(0|[1-9][0-9]*)")) {
            throw rejected(FaultInjectionException.Code.REJECTED_NUMERIC_OVERFLOW,
                    "integer has noncanonical or overflowing representation");
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException overflow) {
            throw rejected(FaultInjectionException.Code.REJECTED_NUMERIC_OVERFLOW,
                    "integer exceeds supported exact range");
        }
    }

    private static long positiveLong(String value) {
        long parsed = nonNegativeLong(value);
        if (parsed == 0) {
            throw rejected(FaultInjectionException.Code.REJECTED_UNBOUNDED_SELECTOR,
                    "zero is not an exact one-based occurrence");
        }
        return parsed;
    }

    private static long nonNegativeLong(String value) {
        if ("*".equals(value)) {
            throw rejected(FaultInjectionException.Code.REJECTED_UNBOUNDED_SELECTOR,
                    "wildcard coordinates are forbidden");
        }
        if (!value.matches("0|[1-9][0-9]*")) {
            throw rejected(FaultInjectionException.Code.REJECTED_NUMERIC_OVERFLOW,
                    "coordinate has noncanonical or overflowing representation");
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException overflow) {
            throw rejected(FaultInjectionException.Code.REJECTED_NUMERIC_OVERFLOW,
                    "coordinate exceeds signed 64-bit range");
        }
    }

    private static LocalFaultActionV1 action(String value) {
        if (value.equals("MAKE_COMMITTED_EC_SHARD_UNAVAILABLE")
                || value.equals("CORRUPT_COMMITTED_EC_SHARD_BYTE")
                || value.equals("MUTATE_REPLICA_FRAME_BYTE")
                || value.equals("SCHEMA2_FLIP_SOURCE_BIT")) {
            throw rejected(FaultInjectionException.Code.REJECTED_POINT_ACTION_COMBINATION,
                    "cross-version action is not a schema-1 local combination");
        }
        return enumValue(LocalFaultActionV1.class, value);
    }

    private static <E extends Enum<E>> E enumValue(Class<E> type, String value) {
        try {
            return Enum.valueOf(type, value);
        } catch (IllegalArgumentException unsupported) {
            throw rejected(FaultInjectionException.Code.REJECTED_UNKNOWN_ENUM,
                    "unknown closed schema-1 enum value");
        }
    }

    private static FaultInjectionException rejected(
            FaultInjectionException.Code code, String message) {
        return new FaultInjectionException(code, message);
    }
}
