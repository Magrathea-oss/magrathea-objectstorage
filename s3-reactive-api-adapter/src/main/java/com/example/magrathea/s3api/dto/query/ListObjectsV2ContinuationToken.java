package com.example.magrathea.s3api.dto.query;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.Objects;

/**
 * Stateless, URL-safe, authenticated cursor codec for ListObjectsV2 continuation requests.
 * The token is an opaque transport cursor, not an authorization credential.
 */
public final class ListObjectsV2ContinuationToken {

    private static final int VERSION = 1;
    private static final int MAX_COMPONENT_BYTES = 4096;
    private static final int SIGNATURE_BYTES = 32;
    private static final int MAX_TOKEN_CHARS = 20_000;
    private static final String HMAC = "HmacSHA256";

    private final byte[] signingKey;

    /** The configured key must be a randomly generated secret of at least 256 bits. */
    public ListObjectsV2ContinuationToken(String signingKey) {
        Objects.requireNonNull(signingKey, "signing key must not be null");
        byte[] key = signingKey.getBytes(StandardCharsets.UTF_8);
        if (key.length < SIGNATURE_BYTES) {
            throw new IllegalArgumentException("continuation-token signing key must contain at least 32 UTF-8 bytes");
        }
        this.signingKey = key.clone();
    }

    /** Creates a process-local key when no shared deployment key has been configured. */
    public static ListObjectsV2ContinuationToken ephemeral() {
        byte[] key = new byte[SIGNATURE_BYTES];
        new SecureRandom().nextBytes(key);
        return new ListObjectsV2ContinuationToken(Base64.getEncoder().encodeToString(key));
    }

    public String encode(Cursor cursor) {
        Objects.requireNonNull(cursor, "cursor must not be null");
        try {
            var bytes = new ByteArrayOutputStream();
            try (var output = new DataOutputStream(bytes)) {
                output.writeByte(VERSION);
                writeString(output, cursor.bucket());
                writeString(output, cursor.prefix());
                writeString(output, cursor.lastKey());
            }
            byte[] payload = bytes.toByteArray();
            byte[] signature = sign(payload);
            var token = new ByteArrayOutputStream(payload.length + signature.length);
            token.write(payload);
            token.write(signature);
            return Base64.getUrlEncoder().withoutPadding().encodeToString(token.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("in-memory continuation token encoding failed", impossible);
        }
    }

    public Cursor decode(String token) {
        if (token == null || token.isBlank() || token.length() > MAX_TOKEN_CHARS) {
            throw new IllegalArgumentException("continuation token is empty or too large");
        }
        try {
            byte[] encoded = Base64.getUrlDecoder().decode(token);
            if (encoded.length <= SIGNATURE_BYTES) {
                throw new IllegalArgumentException("continuation token is too short");
            }
            int payloadLength = encoded.length - SIGNATURE_BYTES;
            byte[] payload = java.util.Arrays.copyOf(encoded, payloadLength);
            byte[] suppliedSignature = java.util.Arrays.copyOfRange(encoded, payloadLength, encoded.length);
            if (!MessageDigest.isEqual(sign(payload), suppliedSignature)) {
                throw new IllegalArgumentException("continuation token signature is invalid");
            }
            try (var input = new DataInputStream(new ByteArrayInputStream(payload))) {
                int version = input.readUnsignedByte();
                if (version != VERSION) {
                    throw new IllegalArgumentException("unsupported continuation token version");
                }
                var cursor = new Cursor(readString(input), readString(input), readString(input));
                if (input.available() != 0) {
                    throw new IllegalArgumentException("continuation token contains trailing data");
                }
                return cursor;
            }
        } catch (IOException | IllegalArgumentException failure) {
            throw new IllegalArgumentException("continuation token is malformed", failure);
        }
    }

    private byte[] sign(byte[] payload) {
        try {
            Mac mac = Mac.getInstance(HMAC);
            mac.init(new SecretKeySpec(signingKey, HMAC));
            return mac.doFinal(payload);
        } catch (GeneralSecurityException unavailable) {
            throw new IllegalStateException("HMAC-SHA256 is unavailable", unavailable);
        }
    }

    private static void writeString(DataOutputStream output, String value) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        if (encoded.length > MAX_COMPONENT_BYTES) {
            throw new IllegalArgumentException("continuation token component is too large");
        }
        output.writeInt(encoded.length);
        output.write(encoded);
    }

    private static String readString(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length < 0 || length > MAX_COMPONENT_BYTES) {
            throw new IllegalArgumentException("continuation token component length is invalid");
        }
        byte[] encoded = input.readNBytes(length);
        if (encoded.length != length) {
            throw new IllegalArgumentException("continuation token component is truncated");
        }
        try {
            return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(encoded))
                .toString();
        } catch (CharacterCodingException invalidUtf8) {
            throw new IllegalArgumentException("continuation token component is not UTF-8", invalidUtf8);
        }
    }

    public record Cursor(String bucket, String prefix, String lastKey) {
        public Cursor {
            Objects.requireNonNull(bucket, "bucket must not be null");
            Objects.requireNonNull(prefix, "prefix must not be null");
            Objects.requireNonNull(lastKey, "lastKey must not be null");
        }
    }
}
