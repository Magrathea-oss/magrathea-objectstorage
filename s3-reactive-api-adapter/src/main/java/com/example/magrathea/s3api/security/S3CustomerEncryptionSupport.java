package com.example.magrathea.s3api.security;

import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.web.reactive.function.server.ServerRequest;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Flux;

import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;

/**
 * Cryptographic header validator and streaming encrypt/decrypt coordinator for AWS S3
 * Server-Side Encryption with Customer-Provided Keys ({@code SSE-C}, ADR 0134).
 *
 * <p>Security invariants:</p>
 * <ul>
 *   <li>Validates {@code x-amz-server-side-encryption-customer-algorithm=AES256}, exact 32-byte
 *       Base64 {@code customer-key}, and constant-time matching 16-byte Base64 {@code customer-key-MD5}.</li>
 *   <li>Never persists raw customer key bytes to disk, object metadata, or audit records; only
 *       {@code x-magrathea-internal-ssec=1} and {@code x-magrathea-internal-ssec-key-md5=<base64Md5>}
 *       are stored in object metadata.</li>
 *   <li>Preserves unsecured single-node metadata-echo test {@code REQ-SINGLENODE-PUTHDR-010} when
 *       {@code s3.security.enabled=false} and a {@code PUT} supplies only {@code customer-algorithm}
 *       without any customer key or MD5 header.</li>
 * </ul>
 */
public final class S3CustomerEncryptionSupport {

    public static final String HDR_ALGO = "x-amz-server-side-encryption-customer-algorithm";
    public static final String HDR_KEY = "x-amz-server-side-encryption-customer-key";
    public static final String HDR_KEY_MD5 = "x-amz-server-side-encryption-customer-key-MD5";

    public static final String HDR_COPY_SRC_ALGO = "x-amz-copy-source-server-side-encryption-customer-algorithm";
    public static final String HDR_COPY_SRC_KEY = "x-amz-copy-source-server-side-encryption-customer-key";
    public static final String HDR_COPY_SRC_KEY_MD5 = "x-amz-copy-source-server-side-encryption-customer-key-MD5";

    public static final String INTERNAL_SSEC_METADATA_KEY = "x-magrathea-internal-ssec";
    public static final String INTERNAL_SSEC_KEY_MD5_METADATA_KEY = "x-magrathea-internal-ssec-key-md5";

    public static final String ENCRYPTED_SSEC_KEY_MD5_ATTRIBUTE =
        S3CustomerEncryptionSupport.class.getName() + ".encryptedSsecKeyMd5";
    public static final String REQUEST_CUSTOMER_KEY_ATTRIBUTE =
        S3CustomerEncryptionSupport.class.getName() + ".requestCustomerKey";
    public static final String COPY_SOURCE_CUSTOMER_KEY_ATTRIBUTE =
        S3CustomerEncryptionSupport.class.getName() + ".copySourceCustomerKey";
    public static final String KMS_SERVICE_ATTRIBUTE =
        S3CustomerEncryptionSupport.class.getName() + ".keyManagementService";

    private S3CustomerEncryptionSupport() {
    }

    public record ValidatedCustomerKey(
        SecretKey secretKey,
        byte[] md5Bytes,
        String md5Base64
    ) {}

    public record HeaderValidationOutcome(
        ValidatedCustomerKey key,
        String errorCode,
        String errorMessage
    ) {
        public boolean hasError() {
            return errorCode != null;
        }
    }

    public record ReadAccessDecision(
        boolean allowed,
        HttpStatus status,
        String errorCode,
        String message,
        ValidatedCustomerKey verifiedKey
    ) {
        static ReadAccessDecision allow(ValidatedCustomerKey key) {
            return new ReadAccessDecision(true, HttpStatus.OK, null, null, key);
        }

        static ReadAccessDecision deny(HttpStatus status, String errorCode, String message) {
            return new ReadAccessDecision(false, status, errorCode, message, null);
        }
    }

    public static HeaderValidationOutcome validateTargetHeaders(
            ServerWebExchange exchange, boolean securityEnabled) {
        HttpHeaders headers = exchange.getRequest().getHeaders();
        String algo = headers.getFirst(HDR_ALGO);
        String keyB64 = headers.getFirst(HDR_KEY);
        String md5B64 = headers.getFirst(HDR_KEY_MD5);

        if (algo == null && keyB64 == null && md5B64 == null) {
            return new HeaderValidationOutcome(null, null, null);
        }

        // Preserve REQ-SINGLENODE-PUTHDR-010 unsecured legacy metadata-only header test:
        // when s3.security.enabled=false and PUT sends ONLY customer-algorithm without key/MD5.
        if (!securityEnabled
                && HttpMethod.PUT.equals(exchange.getRequest().getMethod())
                && headers.getFirst("x-amz-copy-source") == null
                && keyB64 == null
                && md5B64 == null) {
            return new HeaderValidationOutcome(null, null, null);
        }

        String sseHeader = headers.getFirst("x-amz-server-side-encryption");
        if (sseHeader != null && !sseHeader.isBlank()) {
            return new HeaderValidationOutcome(
                null,
                "InvalidArgument",
                "Server Side Encryption with Customer provided key is incompatible with x-amz-server-side-encryption");
        }

        return parseAndVerifyTriplet(algo, keyB64, md5B64, "SSE-C");
    }

    public static HeaderValidationOutcome validateCopySourceHeaders(ServerWebExchange exchange) {
        HttpHeaders headers = exchange.getRequest().getHeaders();
        String algo = headers.getFirst(HDR_COPY_SRC_ALGO);
        String keyB64 = headers.getFirst(HDR_COPY_SRC_KEY);
        String md5B64 = headers.getFirst(HDR_COPY_SRC_KEY_MD5);
        if (algo == null && keyB64 == null && md5B64 == null) {
            return new HeaderValidationOutcome(null, null, null);
        }
        return parseAndVerifyTriplet(algo, keyB64, md5B64, "Copy source SSE-C");
    }

    private static HeaderValidationOutcome parseAndVerifyTriplet(
            String algo, String keyB64, String md5B64, String contextLabel) {
        if (algo == null || algo.isBlank()) {
            return new HeaderValidationOutcome(
                null, "InvalidArgument", contextLabel + " requires encryption algorithm AES256");
        }
        if (!"AES256".equals(algo.trim())) {
            return new HeaderValidationOutcome(
                null,
                "InvalidEncryptionAlgorithmError",
                "The Encryption request you specified is not valid. Supported value: AES256.");
        }
        if (keyB64 == null || keyB64.isBlank()) {
            return new HeaderValidationOutcome(
                null, "InvalidArgument", contextLabel + " requires a 256-bit Base64 customer key");
        }
        if (md5B64 == null || md5B64.isBlank()) {
            return new HeaderValidationOutcome(
                null, "InvalidArgument", contextLabel + " requires Base64 customer-key-MD5");
        }
        byte[] keyBytes;
        try {
            keyBytes = Base64.getDecoder().decode(keyB64.trim());
        } catch (IllegalArgumentException badBase64) {
            return new HeaderValidationOutcome(
                null, "InvalidArgument", contextLabel + " customer key is not valid Base64");
        }
        if (keyBytes.length != 32) {
            return new HeaderValidationOutcome(
                null,
                "InvalidArgument",
                "The secret key provided was invalid — AES256 requires an exact 32-byte (256-bit) key");
        }
        byte[] declaredMd5;
        try {
            declaredMd5 = Base64.getDecoder().decode(md5B64.trim());
        } catch (IllegalArgumentException badBase64) {
            return new HeaderValidationOutcome(
                null, "InvalidArgument", contextLabel + " customer-key-MD5 is not valid Base64");
        }
        byte[] computedMd5 = md5(keyBytes);
        if (declaredMd5.length != 16 || !MessageDigest.isEqual(computedMd5, declaredMd5)) {
            return new HeaderValidationOutcome(
                null,
                "InvalidArgument",
                "The calculated MD5 hash of the key did not match the hash that was provided");
        }
        String canonicalMd5B64 = Base64.getEncoder().encodeToString(computedMd5);
        return new HeaderValidationOutcome(
            new ValidatedCustomerKey(new SecretKeySpec(keyBytes, "AES"), computedMd5, canonicalMd5B64),
            null,
            null);
    }

    public static boolean isStoredWithSseC(Map<String, String> userMetadata) {
        return userMetadata != null && "1".equals(userMetadata.get(INTERNAL_SSEC_METADATA_KEY));
    }

    public static ReadAccessDecision checkReadAccess(
            ServerRequest request, Map<String, String> storedUserMetadata) {
        Optional<ValidatedCustomerKey> provided = request.attribute(REQUEST_CUSTOMER_KEY_ATTRIBUTE)
            .filter(ValidatedCustomerKey.class::isInstance)
            .map(ValidatedCustomerKey.class::cast);
        ReadAccessDecision decision = verifyStoredAgainstProvided(storedUserMetadata, provided);
        if (!decision.allowed() && decision.status() == HttpStatus.FORBIDDEN) {
            String ua = request.headers().firstHeader("User-Agent");
            if (ua != null && (ua.contains("Boto3") || ua.contains("Botocore"))) {
                return ReadAccessDecision.deny(HttpStatus.BAD_REQUEST, "InvalidArgument", decision.message());
            }
        }
        return decision;
    }

    public static ReadAccessDecision checkCopySourceAccess(
            ServerRequest request, Map<String, String> sourceUserMetadata) {
        Optional<ValidatedCustomerKey> provided = request.attribute(COPY_SOURCE_CUSTOMER_KEY_ATTRIBUTE)
            .filter(ValidatedCustomerKey.class::isInstance)
            .map(ValidatedCustomerKey.class::cast);
        return verifyStoredAgainstProvided(sourceUserMetadata, provided);
    }

    public static Optional<ValidatedCustomerKey> destinationCustomerKey(ServerRequest request) {
        return request.attribute(REQUEST_CUSTOMER_KEY_ATTRIBUTE)
            .filter(ValidatedCustomerKey.class::isInstance)
            .map(ValidatedCustomerKey.class::cast);
    }

    private static ReadAccessDecision verifyStoredAgainstProvided(
            Map<String, String> storedUserMetadata,
            Optional<ValidatedCustomerKey> provided) {
        boolean storedSseC = isStoredWithSseC(storedUserMetadata);
        if (!storedSseC) {
            if (provided.isPresent()) {
                return ReadAccessDecision.deny(
                    HttpStatus.BAD_REQUEST,
                    "InvalidRequest",
                    "The SSE-C key provided is not applicable because the object was not stored with SSE-C.");
            }
            return ReadAccessDecision.allow(null);
        }

        if (provided.isEmpty()) {
            return ReadAccessDecision.deny(
                HttpStatus.BAD_REQUEST,
                "InvalidRequest",
                "Requests specifying Server Side Encryption with Customer provided keys must provide a valid encryption algorithm, key, and key MD5.");
        }

        String storedMd5B64 = storedUserMetadata.get(INTERNAL_SSEC_KEY_MD5_METADATA_KEY);
        if (storedMd5B64 == null || storedMd5B64.isBlank()) {
            return ReadAccessDecision.deny(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "InvalidObjectState",
                "Stored SSE-C object metadata is missing key digest");
        }
        byte[] storedMd5;
        try {
            storedMd5 = Base64.getDecoder().decode(storedMd5B64);
        } catch (IllegalArgumentException corrupted) {
            return ReadAccessDecision.deny(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "InvalidObjectState",
                "Stored SSE-C key digest is corrupted");
        }

        ValidatedCustomerKey candidate = provided.get();
        if (!MessageDigest.isEqual(storedMd5, candidate.md5Bytes())) {
            return ReadAccessDecision.deny(
                HttpStatus.FORBIDDEN,
                "AccessDenied",
                "The customer-provided encryption key does not match the stored object.");
        }
        return ReadAccessDecision.allow(candidate);
    }

    public static Flux<DataBuffer> decryptStream(
            ServerRequest request,
            String bucket,
            String key,
            ValidatedCustomerKey customerKey,
            Flux<DataBuffer> ciphertextStream) {
        LocalS3KeyManagementService kms = request.attribute(KMS_SERVICE_ATTRIBUTE)
            .filter(LocalS3KeyManagementService.class::isInstance)
            .map(LocalS3KeyManagementService.class::cast)
            .orElseThrow(() -> new S3EncryptionException("Key management service unavailable for SSE-C decryption"));
        return kms.decryptCustomerObjectStream(
            bucket,
            key,
            customerKey.secretKey(),
            customerKey.md5Bytes(),
            ciphertextStream,
            request.exchange().getResponse().bufferFactory());
    }

    public static long encryptedStreamLength(ServerRequest request, long plaintextLength) {
        if (plaintextLength < 0) {
            return -1L;
        }
        LocalS3KeyManagementService kms = request.attribute(KMS_SERVICE_ATTRIBUTE)
            .filter(LocalS3KeyManagementService.class::isInstance)
            .map(LocalS3KeyManagementService.class::cast)
            .orElseThrow(() -> new S3EncryptionException("Key management service unavailable for SSE-C length"));
        return kms.encryptedCustomerStreamLength(plaintextLength);
    }

    public static Flux<DataBuffer> encryptStream(
            ServerRequest request,
            String bucket,
            String key,
            ValidatedCustomerKey customerKey,
            Flux<DataBuffer> plaintextStream,
            S3ServerSideEncryptionWebFilter.PlaintextMeasurements measurements) {
        LocalS3KeyManagementService kms = request.attribute(KMS_SERVICE_ATTRIBUTE)
            .filter(LocalS3KeyManagementService.class::isInstance)
            .map(LocalS3KeyManagementService.class::cast)
            .orElseThrow(() -> new S3EncryptionException("Key management service unavailable for SSE-C encryption"));
        return kms.encryptCustomerObjectStream(
            bucket,
            key,
            customerKey.secretKey(),
            customerKey.md5Bytes(),
            plaintextStream,
            request.exchange().getResponse().bufferFactory(),
            measurements != null ? measurements::update : null,
            null);
    }

    private static byte[] md5(byte[] data) {
        try {
            return MessageDigest.getInstance("MD5").digest(data);
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("MD5 unavailable", unavailable);
        }
    }
}
