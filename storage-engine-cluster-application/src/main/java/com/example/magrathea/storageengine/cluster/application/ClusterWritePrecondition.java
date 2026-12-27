package com.example.magrathea.storageengine.cluster.application;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Consensus-evaluated S3 conditional-write precondition ({@code If-Match} and
 * {@code If-None-Match}) checked linearizably inside {@code ClusterControlStateMachine}
 * before committing a new object reference generation (ADR 0135).
 */
public record ClusterWritePrecondition(String ifMatch, String ifNoneMatch) {

    public static final ClusterWritePrecondition UNCONDITIONAL =
            new ClusterWritePrecondition(null, null);

    public ClusterWritePrecondition {
        ifMatch = normalize(ifMatch);
        ifNoneMatch = normalize(ifNoneMatch);
    }

    public boolean isUnconditional() {
        return ifMatch == null && ifNoneMatch == null;
    }

    /**
     * Evaluates whether the currently committed raw ETag (or {@link Optional#empty()} when no
     * live object reference exists) satisfies all configured conditions.
     */
    public boolean allows(Optional<String> currentRawEtag) {
        Objects.requireNonNull(currentRawEtag, "currentRawEtag");
        Optional<String> quotedCurrent = currentRawEtag
                .map(String::trim)
                .filter(v -> !v.isEmpty())
                .map(v -> v.startsWith("\"") ? v : '"' + v + '"');
        if (ifMatch != null && !matches(ifMatch, quotedCurrent, false)) {
            return false;
        }
        return ifNoneMatch == null || !matches(ifNoneMatch, quotedCurrent, true);
    }

    private static boolean matches(
            String condition, Optional<String> quotedCurrent, boolean weakComparison) {
        if (quotedCurrent.isEmpty()) {
            return false;
        }
        List<String> candidates = splitEntityTagList(condition);
        for (String candidate : candidates) {
            if ("*".equals(candidate)) {
                return true;
            }
            String candidateValue = entityTagValue(candidate, weakComparison);
            String currentValue = entityTagValue(quotedCurrent.orElseThrow(), true);
            if (candidateValue != null && candidateValue.equals(currentValue)) {
                return true;
            }
        }
        return false;
    }

    private static List<String> splitEntityTagList(String value) {
        List<String> tags = new ArrayList<>();
        StringBuilder tag = new StringBuilder();
        boolean insideQuotes = false;
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current == '"') {
                insideQuotes = !insideQuotes;
                tag.append(current);
            } else if (current == ',' && !insideQuotes) {
                addNonBlank(tags, tag);
            } else {
                tag.append(current);
            }
        }
        addNonBlank(tags, tag);
        return List.copyOf(tags);
    }

    private static void addNonBlank(List<String> tags, StringBuilder candidate) {
        String value = candidate.toString().trim();
        if (!value.isEmpty()) {
            tags.add(value);
        }
        candidate.setLength(0);
    }

    private static String entityTagValue(String value, boolean allowWeakTag) {
        String candidate = value.trim();
        if (candidate.startsWith("W/")) {
            if (!allowWeakTag) {
                return null;
            }
            candidate = candidate.substring(2).trim();
        }
        if (candidate.length() < 2
                || candidate.charAt(0) != '"'
                || candidate.charAt(candidate.length() - 1) != '"') {
            return null;
        }
        return candidate.substring(1, candidate.length() - 1);
    }

    private static String normalize(String value) {
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }
}
