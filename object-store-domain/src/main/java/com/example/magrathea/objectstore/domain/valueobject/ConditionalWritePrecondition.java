package com.example.magrathea.objectstore.domain.valueobject;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * S3 conditional-write constraints evaluated against the currently committed object ETag.
 * A missing ETag represents an absent current object.
 */
public record ConditionalWritePrecondition(String ifMatch, String ifNoneMatch) {
    public ConditionalWritePrecondition {
        ifMatch = normalizeHeader(ifMatch, "If-Match");
        ifNoneMatch = normalizeHeader(ifNoneMatch, "If-None-Match");
    }

    public static ConditionalWritePrecondition unconditional() {
        return new ConditionalWritePrecondition(null, null);
    }

    public boolean isUnconditional() {
        return ifMatch == null && ifNoneMatch == null;
    }

    /** Returns whether all supplied conditions permit a write to the current object state. */
    public boolean allows(Optional<String> currentEtag) {
        Objects.requireNonNull(currentEtag, "currentEtag must not be null");
        if (ifMatch != null && !matches(ifMatch, currentEtag, false)) {
            return false;
        }
        return ifNoneMatch == null || !matches(ifNoneMatch, currentEtag, true);
    }

    private static boolean matches(
            String condition, Optional<String> currentEtag, boolean weakComparison) {
        List<String> candidates = splitEntityTagList(condition);
        if (currentEtag.isEmpty()) {
            return false;
        }
        for (String candidate : candidates) {
            if (candidate.equals("*")) {
                return true;
            }
            String candidateValue = entityTagValue(candidate, weakComparison);
            String currentValue = entityTagValue(currentEtag.orElseThrow(), true);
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

    private static String normalizeHeader(String value, String headerName) {
        if (value == null) {
            return null;
        }
        String normalized = value.trim();
        if (normalized.isEmpty()) {
            throw new IllegalArgumentException(headerName + " must not be blank");
        }
        return normalized;
    }
}
