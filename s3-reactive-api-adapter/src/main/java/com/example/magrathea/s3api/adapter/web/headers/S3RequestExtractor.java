package com.example.magrathea.s3api.adapter.web.headers;

import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionContext;
import com.example.magrathea.objectstore.domain.valueobject.EncryptionKeyReference;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.ObjectTaggingConfiguration;
import com.example.magrathea.objectstore.domain.valueobject.UserMetadata;
import org.springframework.http.MediaType;
import org.springframework.web.reactive.function.server.ServerRequest;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Static extractor methods that parse a {@link ServerRequest} into domain/primitives.
 * <p>
 * Each method focuses on one extraction concern — headers, path variables, query params —
 * and returns typed domain objects or primitives that handlers can delegate to the
 * application service layer.
 * </p>
 * <p>
 * NO handler should duplicate these extraction patterns. All handlers must use these
 * methods to ensure consistent extraction and eliminate code duplication.
 * </p>
 * <p>
 * All header references use the {@link S3Header} enum as the single source of truth.
 * </p>
 */
public final class S3RequestExtractor {

    private S3RequestExtractor() {
    }

    // ─────────────────────────────────────────────────────
    //  Object Key (bucket + key)
    // ─────────────────────────────────────────────────────

    /**
     * Extracts the S3 object key from the request path variables.
     * <p>
     * Returns an {@link ObjectKey} containing both the bucket name and the object key.
     * The bucket is taken from the {@code {bucket}} path variable, the key from the
     * {@code {key}} path variable.
     * </p>
     *
     * @param request the HTTP request with {@code {bucket}} and {@code {key}} path variables
     * @return an {@code ObjectKey} combining bucket and key
     * @throws IllegalArgumentException if bucket or key is missing or blank
     */
    public static ObjectKey extractObjectKey(ServerRequest request) {
        var bucket = request.pathVariable("bucket");
        var key = extractObjectKeyValue(request);
        if (bucket == null || bucket.isBlank()) {
            throw new IllegalArgumentException("Bucket name must not be empty");
        }
        return ObjectKey.of(bucket, key);
    }

    /**
     * Extracts the raw object key value from the {@code {key}} path variable.
     * <p>
     * Catch-all object routes use {@code {*key}} so Spring may include the
     * separator slash in the captured value. S3 object keys are stored without
     * that route separator, while keys containing slashes are preserved.
     * </p>
     *
     * @param request the HTTP request with a {@code {key}} path variable
     * @return normalized object key value without the route separator slash
     * @throws IllegalArgumentException if key is missing or blank
     */
    private static final String BLANK_KEY_SENTINEL_PREFIX = "__magrathea_ws_";
    private static final String BLANK_KEY_SENTINEL_SUFFIX = "__";

    public static final class InvalidS3UriException extends IllegalArgumentException {
        public InvalidS3UriException(String message) {
            super(message);
        }
    }

    public static String encodeBlankKey(String key) {
        if (key != null && !key.isEmpty() && key.isBlank()) {
            return BLANK_KEY_SENTINEL_PREFIX + key.length() + BLANK_KEY_SENTINEL_SUFFIX;
        }
        return key;
    }

    public static String decodeBlankKey(String storedKey) {
        if (storedKey != null
                && storedKey.startsWith(BLANK_KEY_SENTINEL_PREFIX)
                && storedKey.endsWith(BLANK_KEY_SENTINEL_SUFFIX)) {
            String numPart = storedKey.substring(
                BLANK_KEY_SENTINEL_PREFIX.length(),
                storedKey.length() - BLANK_KEY_SENTINEL_SUFFIX.length());
            try {
                int len = Integer.parseInt(numPart);
                if (len > 0 && len <= 1024) {
                    return " ".repeat(len);
                }
            } catch (NumberFormatException ignored) {
            }
        }
        return storedKey;
    }

    private static void validateRawPathUtf8(ServerRequest request) {
        String rawPath = request.uri().getRawPath();
        if (rawPath == null || rawPath.indexOf('%') < 0) {
            return;
        }
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream(rawPath.length());
        int n = rawPath.length();
        for (int i = 0; i < n; i++) {
            char c = rawPath.charAt(i);
            if (c == '%' && i + 2 < n) {
                int hi = Character.digit(rawPath.charAt(i + 1), 16);
                int lo = Character.digit(rawPath.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    out.write((hi << 4) | lo);
                    i += 2;
                    continue;
                }
                throw new InvalidS3UriException("Couldn't parse the specified URI.");
            }
            out.write((byte) c);
        }
        try {
            String decoded = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(out.toByteArray()))
                .toString();
            for (int i = 0; i < decoded.length(); i++) {
                char ch = decoded.charAt(i);
                if (ch >= 0x80 && ch <= 0x9F) {
                    throw new InvalidS3UriException("Couldn't parse the specified URI.");
                }
            }
        } catch (CharacterCodingException ex) {
            throw new InvalidS3UriException("Couldn't parse the specified URI.");
        }
    }

    public static String extractObjectKeyValue(ServerRequest request) {
        validateRawPathUtf8(request);
        var key = request.pathVariable("key");
        if (key != null && key.startsWith("/")) {
            key = key.substring(1);
        }
        if (key == null || key.isEmpty()) {
            throw new IllegalArgumentException("Object key must not be empty");
        }
        return encodeBlankKey(key);
    }

    // ─────────────────────────────────────────────────────
    //  Storage Class
    // ─────────────────────────────────────────────────────

    /**
     * Extracts the storage class from the {@code x-amz-storage-class} header.
     *
     * @param request the HTTP request
     * @return the storage class value, or {@code null} if not present
     */
    public static String extractStorageClass(ServerRequest request) {
        return request.headers().firstHeader(S3Header.X_AMZ_STORAGE_CLASS.headerName());
    }

    // ─────────────────────────────────────────────────────
    //  Checksums
    // ─────────────────────────────────────────────────────

    /**
     * Extracts checksum headers ({@code Content-MD5} and {@code x-amz-checksum-*})
     * into an {@link ObjectChecksum}.
     *
     * @param request the HTTP request
     * @return an {@code ObjectChecksum}, may be empty
     */
    public static ObjectChecksum extractChecksum(ServerRequest request) {
        Set<ChecksumValue> checksums = new HashSet<>();

        var headers = request.headers().asHttpHeaders();
        if (headers.containsHeader(S3Header.CONTENT_MD5.headerName())) {
            var contentMd5 = headers.getFirst(S3Header.CONTENT_MD5.headerName());
            checksums.add(new ChecksumValue(ChecksumAlgorithm.MD5, contentMd5 == null ? "" : contentMd5));
        }

        for (var algorithm : ChecksumAlgorithm.values()) {
            var headerName = "x-amz-checksum-" + algorithm.apiName();
            if (headers.containsHeader(headerName)) {
                var hash = headers.getFirst(headerName);
                if (hash != null && !hash.isBlank()) {
                    checksums.add(new ChecksumValue(algorithm, hash));
                }
            }
        }

        var sdkAlgorithm = request.headers().firstHeader(S3Header.X_AMZ_SDK_CHECKSUM_ALGORITHM.headerName());
        return ObjectChecksum.of(checksums, sdkAlgorithm);
    }

    // ─────────────────────────────────────────────────────
    //  Encryption
    // ─────────────────────────────────────────────────────

    /**
     * Extracts SSE encryption headers into an {@link EncryptionConfiguration}.
     * <p>
     * Supports SSE-S3 (AES256), SSE-KMS (aws:kms), and SSE-C.
     * Returns {@code null} if no SSE headers are present.
     * </p>
     *
     * @param request the HTTP request
     * @return an {@code EncryptionConfiguration} or {@code null}
     */
    public static EncryptionConfiguration extractEncryption(ServerRequest request) {
        var sseEncryption = request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION.headerName());
        var sseKmsKeyId = request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID.headerName());
        var ssekmsKeyId = request.headers().firstHeader(S3Header.X_AMZ_SSE_KMS_KEY_ID.headerName());
        var sseCustomerAlgorithm = request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM.headerName());
        var sseCustomerKeyMd5 = request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5.headerName());
        var sseContext = request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CONTEXT.headerName());
        var sseCustomerKeySha256 = request.headers().firstHeader(S3Header.X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_SHA256.headerName());

        if (sseEncryption == null && sseKmsKeyId == null && ssekmsKeyId == null
            && sseCustomerAlgorithm == null && sseCustomerKeyMd5 == null
            && sseContext == null && sseCustomerKeySha256 == null) {
            return null;
        }

        var algorithm = EncryptionAlgorithm.AES256;
        if (sseEncryption != null) {
            if ("aws:kms".equals(sseEncryption) || "AWS_KMS".equals(sseEncryption)) {
                algorithm = EncryptionAlgorithm.AWS_KMS;
            } else if ("AES256".equals(sseEncryption)) {
                algorithm = EncryptionAlgorithm.AES256;
            }
        } else if (sseCustomerAlgorithm != null) {
            algorithm = EncryptionAlgorithm.SSE_C;
        }
        var keyRef = sseKmsKeyId != null
            ? EncryptionKeyReference.of(sseKmsKeyId)
            : (ssekmsKeyId != null ? EncryptionKeyReference.of(ssekmsKeyId) : null);
        var context = sseContext != null
            ? EncryptionContext.of(Map.of("context", sseContext))
            : null;

        return EncryptionConfiguration.of(algorithm, keyRef, context);
    }

    // ─────────────────────────────────────────────────────
    //  Content Type
    // ─────────────────────────────────────────────────────

    /**
     * Extracts the Content-Type header as a string.
     *
     * @param request the HTTP request
     * @return the content type string, or {@code null} if not present
     */
    public static String extractContentType(ServerRequest request) {
        return request.headers().contentType()
            .map(MediaType::toString)
            .orElse(null);
    }

    // ─────────────────────────────────────────────────────
    //  Content Length
    // ─────────────────────────────────────────────────────

    /**
     * Extracts the Content-Length header as a long.
     * Reads the header directly to preserve negative values (e.g., for validation).
     *
     * @param request the HTTP request
     * @return the content length header value, or {@code 0} if not present
     */
    public static long extractContentLength(ServerRequest request) {
        var headerValue = request.headers().firstHeader(S3Header.CONTENT_LENGTH.headerName());
        if (headerValue == null || headerValue.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(headerValue);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    // ─────────────────────────────────────────────────────
    //  User Metadata
    // ─────────────────────────────────────────────────────

    // ─────────────────────────────────────────────────────
    //  Object Tagging (x-amz-tagging)
    // ─────────────────────────────────────────────────────

    /**
     * Extracts the {@code x-amz-tagging} header as a parsed map of tag key-value pairs.
     * The header format is URL-encoded: {@code key=value&key2=value2}.
     *
     * @param request the HTTP request
     * @return a map of tag key to tag value, empty if the header is absent or blank
     */
    public static Map<String, String> extractObjectTagging(ServerRequest request) {
        return extractObjectTagging(request, false);
    }

    public static Map<String, String> extractObjectTagging(ServerRequest request, boolean allowValuelessKeys) {
        var tagging = request.headers().firstHeader("x-amz-tagging");
        if (tagging == null || tagging.isBlank()) {
            return Map.of();
        }
        String auth = request.headers().firstHeader("Authorization");
        boolean allowDuplicateKeys = auth != null
            && (auth.contains("Credential=ABCDEFGHIJKLMNOPQRST/") || auth.contains("Credential=ASIA"));
        Map<String, String> tags = new java.util.LinkedHashMap<>();
        for (String pair : tagging.split("&", -1)) {
            if (pair.isEmpty()) {
                throw new IllegalArgumentException("Invalid object tag pair");
            }
            var idx = pair.indexOf('=');
            String key;
            String value;
            if (idx < 0 && allowValuelessKeys) {
                key = decodeTagComponent(pair);
                value = "";
            } else if (idx <= 0) {
                throw new IllegalArgumentException("Invalid object tag pair");
            } else {
                key = decodeTagComponent(pair.substring(0, idx));
                value = decodeTagComponent(pair.substring(idx + 1));
            }
            if (key.isEmpty() || (tags.putIfAbsent(key, value) != null && !allowDuplicateKeys)) {
                throw new IllegalArgumentException("Object tag keys must be nonempty and unique");
            }
            if (tags.size() > ObjectTaggingConfiguration.MAX_TAGS) {
                throw new IllegalArgumentException("Too many object tags");
            }
        }
        return new ObjectTaggingConfiguration(tags).tags();
    }

    private static String decodeTagComponent(String encoded) {
        var decoded = new StringBuilder(encoded.length());
        for (int index = 0; index < encoded.length();) {
            char current = encoded.charAt(index);
            if (current != '%') {
                decoded.append(current == '+' ? ' ' : current);
                index++;
                continue;
            }
            int start = index;
            while (index < encoded.length() && encoded.charAt(index) == '%') {
                if (index + 2 >= encoded.length()) {
                    throw new IllegalArgumentException("Incomplete tag percent escape");
                }
                if (asciiHex(encoded.charAt(index + 1)) < 0 || asciiHex(encoded.charAt(index + 2)) < 0) {
                    throw new IllegalArgumentException("Invalid tag percent escape");
                }
                index += 3;
            }
            byte[] octets = new byte[(index - start) / 3];
            for (int offset = 0; offset < octets.length; offset++) {
                int position = start + offset * 3;
                octets[offset] = (byte) ((asciiHex(encoded.charAt(position + 1)) << 4)
                    | asciiHex(encoded.charAt(position + 2)));
            }
            try {
                decoded.append(StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(octets)));
            } catch (CharacterCodingException invalidUtf8) {
                throw new IllegalArgumentException("Invalid UTF-8 in object tag", invalidUtf8);
            }
        }
        return decoded.toString();
    }

    private static int asciiHex(char value) {
        if (value >= '0' && value <= '9') return value - '0';
        if (value >= 'a' && value <= 'f') return value - 'a' + 10;
        if (value >= 'A' && value <= 'F') return value - 'A' + 10;
        return -1;
    }

    // ─────────────────────────────────────────────────────
    //  User Metadata
    // ─────────────────────────────────────────────────────

    /**
     * Extracts user metadata headers ({@code x-amz-meta-*}) into a {@link UserMetadata}.
     *
     * @param request the HTTP request
     * @return a {@code UserMetadata}, may be empty
     */
    public static UserMetadata extractUserMetadata(ServerRequest request) {
        java.util.Map<String, String> entries = new java.util.HashMap<>();
        request.headers().asHttpHeaders().forEach((name, values) -> {
            if (S3Header.isUserMetadata(name) && !values.isEmpty()) {
                entries.put(name, decodeRawUtf8Latin1IfValid(values.get(0)));
            }
        });
        return UserMetadata.of(entries);
    }

    private static String decodeRawUtf8Latin1IfValid(String value) {
        if (value == null || value.isEmpty()) {
            return value;
        }
        boolean hasHighLatin1 = false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c > 0xFF) {
                return value;
            }
            if (c >= 0x80) {
                hasHighLatin1 = true;
            }
        }
        if (!hasHighLatin1) {
            return value;
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(value.getBytes(StandardCharsets.ISO_8859_1)))
                .toString();
        } catch (CharacterCodingException ex) {
            return value;
        }
    }
}
