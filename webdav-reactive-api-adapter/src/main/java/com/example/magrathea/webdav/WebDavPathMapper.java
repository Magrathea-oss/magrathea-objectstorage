package com.example.magrathea.webdav;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Deterministic mapping between WebDAV HTTP paths and S3 buckets/object keys (ADR 0123).
 *
 * <p>Contract:</p>
 * <ul>
 *   <li>{@code /webdav} or {@code /webdav/} maps to {@link Kind#ROOT} (bucket collection)</li>
 *   <li>{@code /webdav/{bucket}} or {@code /webdav/{bucket}/} maps to {@link Kind#BUCKET}</li>
 *   <li>{@code /webdav/{bucket}/{key...}} maps to {@link Kind#OBJECT}</li>
 *   <li>Dot-segments ({@code .}, {@code ..}), backslashes, NUL bytes, and control characters are rejected.</li>
 * </ul>
 */
public final class WebDavPathMapper {

    private final String basePath;

    public WebDavPathMapper(String basePath) {
        String normalized = (basePath == null || basePath.isBlank()) ? "/webdav" : basePath.trim();
        if (!normalized.startsWith("/")) {
            normalized = "/" + normalized;
        }
        while (normalized.length() > 1 && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        this.basePath = normalized;
    }

    public String basePath() {
        return basePath;
    }

    public WebDavTarget resolveRequestPath(String rawPath) {
        Objects.requireNonNull(rawPath, "rawPath must not be null");
        String path = rawPath;
        int queryIdx = path.indexOf('?');
        if (queryIdx >= 0) {
            path = path.substring(0, queryIdx);
        }
        if (!path.equals(basePath) && !path.startsWith(basePath + "/")) {
            throw new IllegalArgumentException("Path is outside WebDAV base path: " + basePath);
        }
        String suffix = path.substring(basePath.length());
        boolean trailingSlash = suffix.endsWith("/");
        String trimmed = suffix;
        while (trimmed.startsWith("/")) {
            trimmed = trimmed.substring(1);
        }
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        if (trimmed.isEmpty()) {
            return new WebDavTarget(Kind.ROOT, "", "", true);
        }
        String[] rawSegments = trimmed.split("/", -1);
        List<String> decodedSegments = new ArrayList<>(rawSegments.length);
        for (String rawSegment : rawSegments) {
            if (rawSegment.isEmpty()) {
                throw new IllegalArgumentException("Empty path segment is not allowed");
            }
            String decoded = decodeSegment(rawSegment);
            validateSegment(decoded);
            decodedSegments.add(decoded);
        }
        String bucket = decodedSegments.get(0);
        if (decodedSegments.size() == 1) {
            return new WebDavTarget(Kind.BUCKET, bucket, "", trailingSlash);
        }
        String key = String.join("/", decodedSegments.subList(1, decodedSegments.size()));
        if (key.length() > 1024) {
            throw new IllegalArgumentException("Mapped S3 object key exceeds 1024 characters");
        }
        return new WebDavTarget(Kind.OBJECT, bucket, key, trailingSlash);
    }

    public WebDavTarget resolveDestinationHeader(String destinationHeader) {
        if (destinationHeader == null || destinationHeader.isBlank()) {
            throw new IllegalArgumentException("Missing Destination header");
        }
        URI uri = URI.create(destinationHeader.trim());
        String rawPath = uri.getRawPath();
        if (rawPath == null || rawPath.isBlank()) {
            throw new IllegalArgumentException("Invalid Destination URI");
        }
        return resolveRequestPath(rawPath);
    }

    public String hrefFor(String bucket, String key, boolean collection) {
        StringBuilder sb = new StringBuilder(basePath);
        if (bucket != null && !bucket.isEmpty()) {
            sb.append('/').append(encodeSegment(bucket));
            if (key != null && !key.isEmpty()) {
                String cleanKey = key.endsWith("/") ? key.substring(0, key.length() - 1) : key;
                if (!cleanKey.isEmpty()) {
                    for (String segment : cleanKey.split("/")) {
                        sb.append('/').append(encodeSegment(segment));
                    }
                }
            }
        }
        if (collection && sb.charAt(sb.length() - 1) != '/') {
            sb.append('/');
        }
        return sb.toString();
    }

    private static String decodeSegment(String rawSegment) {
        if (rawSegment.contains("%2f") || rawSegment.contains("%2F")
                || rawSegment.contains("%5c") || rawSegment.contains("%5C")
                || rawSegment.contains("%00")) {
            throw new IllegalArgumentException("Encoded path separator or NUL byte is not allowed");
        }
        return URLDecoder.decode(rawSegment.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    private static void validateSegment(String segment) {
        if (".".equals(segment) || "..".equals(segment)) {
            throw new IllegalArgumentException("Path traversal segment is not allowed");
        }
        for (int i = 0; i < segment.length(); i++) {
            char c = segment.charAt(i);
            if (c == '\\' || c == '\0' || c < 0x20 || c == 0x7f) {
                throw new IllegalArgumentException("Illegal control or separator character in path segment");
            }
        }
    }

    private static String encodeSegment(String segment) {
        StringBuilder encoded = new StringBuilder(segment.length());
        byte[] bytes = segment.getBytes(StandardCharsets.UTF_8);
        for (byte b : bytes) {
            int ch = b & 0xff;
            if ((ch >= 'A' && ch <= 'Z')
                    || (ch >= 'a' && ch <= 'z')
                    || (ch >= '0' && ch <= '9')
                    || ch == '-' || ch == '_' || ch == '.' || ch == '~') {
                encoded.append((char) ch);
            } else {
                encoded.append(String.format("%%%02X", ch));
            }
        }
        return encoded.toString();
    }

    public enum Kind {
        ROOT,
        BUCKET,
        OBJECT
    }

    public record WebDavTarget(
            Kind kind,
            String bucket,
            String key,
            boolean trailingSlash) {
    }
}
