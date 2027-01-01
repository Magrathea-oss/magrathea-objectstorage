package com.example.magrathea.s3api.adapter.web.headers;

import com.example.magrathea.objectstore.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.objectstore.domain.valueobject.ChecksumValue;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.reactive.repository.application.InvalidObjectChecksumException;
import com.example.magrathea.objectstore.reactive.repository.application.ObjectChecksumMismatchException;
import org.springframework.core.io.buffer.DataBuffer;
import reactor.core.publisher.Flux;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.zip.CRC32;
import java.util.zip.CRC32C;
import java.util.zip.Checksum;

/**
 * Zero-allocation-when-absent incremental streaming validator for all five AWS S3 flexible
 * checksums ({@code CRC32}, {@code CRC32C}, {@code SHA-1}, {@code SHA-256}, {@code CRC64NVME}) plus
 * legacy {@code Content-MD5}.
 *
 * <p>When no {@code x-amz-checksum-*} or {@code Content-MD5} header is declared on a request,
 * {@link #wrap(Flux, ObjectChecksum)} returns the upstream {@link Flux} untouched ({@code 0 ns}
 * hot-path overhead).</p>
 */
public final class S3DeclaredChecksumStreamValidator {

    /** Reflected polynomial for NVMe NVM Command Set CRC-64 (rocksoft 0xAD93D23594C93659 -> reflected 0x9A6C9329AC4BC9B5). */
    private static final long CRC64NVME_REFLECTED_POLY = 0x9a6c9329ac4bc9b5L;
    private static final long[] CRC64NVME_TABLE = new long[256];

    static {
        for (int i = 0; i < 256; i++) {
            long crc = i;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc >>> 1) ^ ((-(crc & 1L)) & CRC64NVME_REFLECTED_POLY);
            }
            CRC64NVME_TABLE[i] = crc;
        }
    }

    private S3DeclaredChecksumStreamValidator() {
    }

    /**
     * Validates Base64 formatting and digest byte-lengths immediately, then verifies every declared
     * checksum incrementally as {@code DataBuffer} frames stream through before terminal completion.
     */
    public static Flux<DataBuffer> wrap(Flux<DataBuffer> body, ObjectChecksum declared) {
        return wrap(body, declared, true);
    }

    public static Flux<DataBuffer> wrap(
            Flux<DataBuffer> body, ObjectChecksum declared, boolean enforceUnannouncedXAmzHeaders) {
        if (declared == null || declared.checksums() == null || declared.checksums().isEmpty()) {
            return body;
        }
        boolean hasSdkHeader = declared.sdkAlgorithm() != null && !declared.sdkAlgorithm().isBlank();
        List<VerifierSpec> specs = new ArrayList<>(declared.checksums().size());
        for (ChecksumValue cv : declared.checksums()) {
            int expectedLen = expectedByteLength(cv.algorithm());
            if (expectedLen <= 0) {
                continue;
            }
            String algoLabel = cv.algorithm().apiName().toUpperCase(Locale.ROOT);
            String trimmed = cv.base64Value() == null ? "" : cv.base64Value().trim();
            if (!enforceUnannouncedXAmzHeaders && cv.algorithm() != ChecksumAlgorithm.MD5) {
                if (!hasSdkHeader
                        || !cv.algorithm().apiName().equalsIgnoreCase(declared.sdkAlgorithm().trim())
                        || trimmed.isEmpty()) {
                    continue;
                }
                byte[] candidateDecoded;
                try {
                    candidateDecoded = Base64.getDecoder().decode(trimmed);
                } catch (IllegalArgumentException opaqueFixture) {
                    continue;
                }
                if (candidateDecoded.length != expectedLen
                        || !Base64.getEncoder().encodeToString(candidateDecoded).equals(trimmed)) {
                    continue;
                }
                specs.add(new VerifierSpec(cv.algorithm(), algoLabel, candidateDecoded));
                continue;
            }
            if (trimmed.isEmpty()) {
                return Flux.error(new InvalidObjectChecksumException(algoLabel,
                    new IllegalArgumentException("Checksum header must not be empty")));
            }
            byte[] decoded;
            try {
                decoded = Base64.getDecoder().decode(trimmed);
            } catch (IllegalArgumentException badB64) {
                return Flux.error(new InvalidObjectChecksumException(algoLabel, badB64));
            }
            if (decoded.length != expectedLen
                    || !Base64.getEncoder().encodeToString(decoded).equals(trimmed)) {
                return Flux.error(new InvalidObjectChecksumException(algoLabel,
                    new IllegalArgumentException("Invalid or non-canonical Base64 checksum")));
            }
            specs.add(new VerifierSpec(cv.algorithm(), algoLabel, decoded));
        }
        if (specs.isEmpty()) {
            return body;
        }

        return Flux.defer(() -> {
            List<ActiveAccumulator> accumulators = new ArrayList<>(specs.size());
            for (VerifierSpec spec : specs) {
                accumulators.add(createAccumulator(spec));
            }
            return body
                .doOnNext(buffer -> {
                    try (var iterator = buffer.readableByteBuffers()) {
                        while (iterator.hasNext()) {
                            ByteBuffer slice = iterator.next();
                            for (ActiveAccumulator acc : accumulators) {
                                acc.update(slice.duplicate());
                            }
                        }
                    }
                })
                .concatWith(Flux.defer(() -> {
                    for (ActiveAccumulator acc : accumulators) {
                        byte[] actual = acc.finish();
                        if (!MessageDigest.isEqual(acc.spec.expectedBytes, actual)) {
                            return Flux.error(new ObjectChecksumMismatchException(acc.spec.label));
                        }
                    }
                    return Flux.empty();
                }));
        });
    }

    /** Computes the canonical Base64-encoded S3 checksum for an in-memory byte array (used by tests & tools). */
    public static String computeBase64(ChecksumAlgorithm algorithm, byte[] payload) {
        VerifierSpec dummy = new VerifierSpec(algorithm, algorithm.apiName().toUpperCase(Locale.ROOT), new byte[0]);
        ActiveAccumulator acc = createAccumulator(dummy);
        acc.update(ByteBuffer.wrap(payload));
        return Base64.getEncoder().encodeToString(acc.finish());
    }

    private static int expectedByteLength(ChecksumAlgorithm algorithm) {
        return switch (algorithm) {
            case CRC32, CRC32C -> 4;
            case CRC64NVME -> 8;
            case MD5 -> 16;
            case SHA1 -> 20;
            case SHA256 -> 32;
            case SHA512 -> 64;
            default -> -1;
        };
    }

    private record VerifierSpec(ChecksumAlgorithm algorithm, String label, byte[] expectedBytes) {}

    private abstract static class ActiveAccumulator {
        final VerifierSpec spec;

        ActiveAccumulator(VerifierSpec spec) {
            this.spec = spec;
        }

        abstract void update(ByteBuffer buffer);

        abstract byte[] finish();
    }

    private static ActiveAccumulator createAccumulator(VerifierSpec spec) {
        return switch (spec.algorithm) {
            case CRC32 -> new Crc32Accumulator(spec, new CRC32());
            case CRC32C -> new Crc32Accumulator(spec, new CRC32C());
            case CRC64NVME -> new Crc64NvmeAccumulator(spec);
            case MD5 -> new JcaDigestAccumulator(spec, "MD5");
            case SHA1 -> new JcaDigestAccumulator(spec, "SHA-1");
            case SHA256 -> new JcaDigestAccumulator(spec, "SHA-256");
            case SHA512 -> new JcaDigestAccumulator(spec, "SHA-512");
            default -> throw new IllegalArgumentException("Unsupported checksum algorithm: " + spec.algorithm);
        };
    }

    private static final class Crc32Accumulator extends ActiveAccumulator {
        private final Checksum crc;

        Crc32Accumulator(VerifierSpec spec, Checksum crc) {
            super(spec);
            this.crc = crc;
        }

        @Override
        void update(ByteBuffer buffer) {
            crc.update(buffer);
        }

        @Override
        byte[] finish() {
            long v = crc.getValue();
            return new byte[]{
                (byte) ((v >>> 24) & 0xFF),
                (byte) ((v >>> 16) & 0xFF),
                (byte) ((v >>> 8) & 0xFF),
                (byte) (v & 0xFF)
            };
        }
    }

    private static final class Crc64NvmeAccumulator extends ActiveAccumulator {
        private long crc = 0xFFFFFFFF_FFFFFFFFL;

        Crc64NvmeAccumulator(VerifierSpec spec) {
            super(spec);
        }

        @Override
        void update(ByteBuffer buffer) {
            long c = crc;
            while (buffer.hasRemaining()) {
                int idx = ((int) c ^ (buffer.get() & 0xFF)) & 0xFF;
                c = (c >>> 8) ^ CRC64NVME_TABLE[idx];
            }
            crc = c;
        }

        @Override
        byte[] finish() {
            long v = ~crc;
            return new byte[]{
                (byte) ((v >>> 56) & 0xFF),
                (byte) ((v >>> 48) & 0xFF),
                (byte) ((v >>> 40) & 0xFF),
                (byte) ((v >>> 32) & 0xFF),
                (byte) ((v >>> 24) & 0xFF),
                (byte) ((v >>> 16) & 0xFF),
                (byte) ((v >>> 8) & 0xFF),
                (byte) (v & 0xFF)
            };
        }
    }

    private static final class JcaDigestAccumulator extends ActiveAccumulator {
        private final MessageDigest digest;

        JcaDigestAccumulator(VerifierSpec spec, String jcaName) {
            super(spec);
            try {
                this.digest = MessageDigest.getInstance(jcaName);
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException(jcaName + " unavailable", e);
            }
        }

        @Override
        void update(ByteBuffer buffer) {
            digest.update(buffer);
        }

        @Override
        byte[] finish() {
            return digest.digest();
        }
    }
}
