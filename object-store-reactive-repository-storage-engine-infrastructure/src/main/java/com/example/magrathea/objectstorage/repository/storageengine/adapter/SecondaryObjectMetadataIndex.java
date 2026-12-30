package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm.OrderedDiskReferenceIndex;
import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchResult;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;

/**
 * Pure-Java LSM-backed secondary index over object tags, content-type, storage-class, logical
 * byte size, and modification timestamp (Wave 2 {@code REQ-NEW-06} Fase 1).
 *
 * <p>Key namespaces inside the dedicated {@link OrderedDiskReferenceIndex}:
 * <ul>
 *   <li>{@code T\0<bucket>\0<tagKey>\0<tagValue>\0<objectKey>}</li>
 *   <li>{@code C\0<bucket>\0<lowerContentType>\0<objectKey>}</li>
 *   <li>{@code S\0<bucket>\0<upperStorageClass>\0<objectKey>}</li>
 *   <li>{@code Z\0<bucket>\0<16-hex-big-endian-size>\0<objectKey>}</li>
 *   <li>{@code M\0<bucket>\0<16-hex-big-endian-epochMillis>\0<objectKey>}</li>
 * </ul>
 * Because numeric keys are zero-padded 16-digit big-endian hexadecimal ASCII strings, unsigned
 * UTF-8 lexicographic order equals numeric order, enabling direct {@code O(log B)} range seeks
 * without scanning the bucket!</p>
 */
final class SecondaryObjectMetadataIndex implements AutoCloseable {

    private static final byte[] EMPTY_VALUE = new byte[0];
    private static final String INTERNAL_KEY_PREFIX = ".magrathea-internal/";

    private final OrderedDiskReferenceIndex index;

    SecondaryObjectMetadataIndex(Path rootDir, OrderedDiskReferenceIndex.Config config) {
        this.index = new OrderedDiskReferenceIndex(rootDir, config);
    }

    OrderedDiskReferenceIndex rawIndex() {
        return index;
    }

    void update(
            Optional<S3ObjectManifestReferenceStore.Reference> previous,
            Optional<S3ObjectManifestReferenceStore.Reference> current) {
        List<OrderedDiskReferenceIndex.BatchMutation> batch = new ArrayList<>(16);
        previous.ifPresent(ref -> appendMutations(batch, ref, true));
        current.ifPresent(ref -> appendMutations(batch, ref, false));
        if (!batch.isEmpty()) {
            index.writeBatch(batch);
        }
    }

    static void appendMutations(
            List<OrderedDiskReferenceIndex.BatchMutation> out,
            S3ObjectManifestReferenceStore.Reference ref,
            boolean delete) {
        if (ref.key().startsWith(INTERNAL_KEY_PREFIX)) {
            return;
        }
        String bucket = ref.bucket();
        String key = ref.key();
        for (Map.Entry<String, String> tag : ref.objectTags().entrySet()) {
            addMutation(out, tagIndexKey(bucket, tag.getKey(), tag.getValue(), key), delete);
        }
        String ct = extractContentType(ref.userMetadata());
        addMutation(out, contentTypeIndexKey(bucket, ct, key), delete);

        String sc = effectiveStorageClass(ref.storageClass());
        addMutation(out, storageClassIndexKey(bucket, sc, key), delete);

        addMutation(out, sizeIndexKey(bucket, Math.max(0L, ref.size()), key), delete);

        long mtime = Math.max(0L, ref.createdAt().toInstant().toEpochMilli());
        addMutation(out, mtimeIndexKey(bucket, mtime, key), delete);
    }

    private static void addMutation(
            List<OrderedDiskReferenceIndex.BatchMutation> out,
            byte[] indexKey,
            boolean delete) {
        if (delete) {
            out.add(new OrderedDiskReferenceIndex.BatchDelete(indexKey));
        } else {
            out.add(new OrderedDiskReferenceIndex.BatchPut(indexKey, EMPTY_VALUE));
        }
    }

    void clearAll() {
        index.clearAll();
    }

    int[] compactAll() {
        return index.compactAll();
    }

    S3ObjectMetadataSearchResult search(
            S3ObjectMetadataSearchQuery query,
            BiFunction<String, String, Optional<S3ObjectManifestReferenceStore.Reference>> primaryLookup,
            OrderedDiskReferenceIndex primaryIndex) {
        long startedNanos = System.nanoTime();
        String bucket = query.bucket();

        if (query.tagKey().isPresent()) {
            String tagKey = query.tagKey().get();
            if (query.tagValue().isPresent()) {
                String prefix = "T\u0000" + bucket + "\u0000" + tagKey + "\u0000" + query.tagValue().get() + "\u0000";
                return scanSecondaryPrefix(query, primaryLookup, prefix, prefix, "SECONDARY_TAG_EXACT", startedNanos);
            }
            String prefix = "T\u0000" + bucket + "\u0000" + tagKey + "\u0000";
            return scanSecondaryPrefix(query, primaryLookup, prefix, prefix, "SECONDARY_TAG_KEY", startedNanos);
        }

        if (query.contentTypePrefix().isPresent()) {
            String ctPrefix = "C\u0000" + bucket + "\u0000" + query.contentTypePrefix().get();
            String bucketGuard = "C\u0000" + bucket + "\u0000";
            return scanSecondaryPrefix(query, primaryLookup, ctPrefix, ctPrefix, "SECONDARY_CONTENT_TYPE", startedNanos,
                bucketGuard);
        }

        if (query.storageClass().isPresent()) {
            String sc = query.storageClass().get().toUpperCase(Locale.ROOT);
            String prefix = "S\u0000" + bucket + "\u0000" + sc + "\u0000";
            return scanSecondaryPrefix(query, primaryLookup, prefix, prefix, "SECONDARY_STORAGE_CLASS", startedNanos);
        }

        if (query.minSizeBytes().isPresent() || query.maxSizeBytes().isPresent()) {
            long min = Math.max(0L, query.minSizeBytes().orElse(0L));
            long max = query.maxSizeBytes().orElse(Long.MAX_VALUE);
            if (min > max) {
                return new S3ObjectMetadataSearchResult(
                    List.of(), 0, (System.nanoTime() - startedNanos) / 1_000L, false, "SECONDARY_SIZE_RANGE");
            }
            String lower = "Z\u0000" + bucket + "\u0000" + hex16(min) + "\u0000";
            String upperPrefix = "Z\u0000" + bucket + "\u0000" + hex16(max) + "\u0000\uFFFF";
            String bucketPrefix = "Z\u0000" + bucket + "\u0000";
            return scanSecondaryRange(
                query, primaryLookup, lower, upperPrefix, bucketPrefix, "SECONDARY_SIZE_RANGE", startedNanos);
        }

        if (query.modifiedAfterEpochMillis().isPresent() || query.modifiedBeforeEpochMillis().isPresent()) {
            long min = Math.max(0L, query.modifiedAfterEpochMillis().orElse(0L));
            long max = query.modifiedBeforeEpochMillis().orElse(Long.MAX_VALUE);
            if (min > max) {
                return new S3ObjectMetadataSearchResult(
                    List.of(), 0, (System.nanoTime() - startedNanos) / 1_000L, false, "SECONDARY_MTIME_RANGE");
            }
            String lower = "M\u0000" + bucket + "\u0000" + hex16(min) + "\u0000";
            String upperPrefix = "M\u0000" + bucket + "\u0000" + hex16(max) + "\u0000\uFFFF";
            String bucketPrefix = "M\u0000" + bucket + "\u0000";
            return scanSecondaryRange(
                query, primaryLookup, lower, upperPrefix, bucketPrefix, "SECONDARY_MTIME_RANGE", startedNanos);
        }

        // Primary key prefix seek
        String keyPref = query.keyPrefix().orElse("");
        String startCoord = bucket + "\u0000" + keyPref;
        String mustMatchPrefix = startCoord;
        byte[] startBytes = startCoord.getBytes(StandardCharsets.UTF_8);
        List<S3Object> matches = new ArrayList<>(Math.min(query.limit() + 1, 128));
        int examined = 0;
        try (OrderedDiskReferenceIndex.Cursor cursor = primaryIndex.seek(startBytes, true)) {
            while (cursor.hasNext() && matches.size() <= query.limit()) {
                OrderedDiskReferenceIndex.Entry e = cursor.next();
                String coord = new String(e.key(), StandardCharsets.UTF_8);
                if (!coord.startsWith(mustMatchPrefix)) {
                    break;
                }
                examined++;
                S3ObjectManifestReferenceStore.Reference ref = ReferenceBinaryCodec.decode(e.value());
                if (matchesAllPredicates(ref, query)) {
                    matches.add(ref.toS3Object().clearEvents());
                }
            }
        }
        boolean truncated = matches.size() > query.limit();
        List<S3Object> page = truncated ? matches.subList(0, query.limit()) : matches;
        return new S3ObjectMetadataSearchResult(
            page, examined, (System.nanoTime() - startedNanos) / 1_000L, truncated, "PRIMARY_KEY_PREFIX");
    }

    private S3ObjectMetadataSearchResult scanSecondaryPrefix(
            S3ObjectMetadataSearchQuery query,
            BiFunction<String, String, Optional<S3ObjectManifestReferenceStore.Reference>> primaryLookup,
            String seekLowerBound,
            String requiredPrefix,
            String drivingName,
            long startedNanos) {
        return scanSecondaryPrefix(
            query, primaryLookup, seekLowerBound, requiredPrefix, drivingName, startedNanos, requiredPrefix);
    }

    private S3ObjectMetadataSearchResult scanSecondaryPrefix(
            S3ObjectMetadataSearchQuery query,
            BiFunction<String, String, Optional<S3ObjectManifestReferenceStore.Reference>> primaryLookup,
            String seekLowerBound,
            String requiredPrefix,
            String drivingName,
            long startedNanos,
            String bucketGuard) {
        byte[] lowerBytes = seekLowerBound.getBytes(StandardCharsets.UTF_8);
        List<S3Object> matches = new ArrayList<>(Math.min(query.limit() + 1, 128));
        int examined = 0;
        try (OrderedDiskReferenceIndex.Cursor cursor = index.seek(lowerBytes, true)) {
            while (cursor.hasNext() && matches.size() <= query.limit()) {
                OrderedDiskReferenceIndex.Entry entry = cursor.next();
                String rawKey = new String(entry.key(), StandardCharsets.UTF_8);
                if (!rawKey.startsWith(bucketGuard) || !rawKey.startsWith(requiredPrefix)) {
                    break;
                }
                examined++;
                String objectKey = extractTrailingObjectKey(rawKey);
                if (objectKey == null || objectKey.startsWith(INTERNAL_KEY_PREFIX)) {
                    continue;
                }
                if (query.keyPrefix().isPresent() && !objectKey.startsWith(query.keyPrefix().get())) {
                    continue;
                }
                Optional<S3ObjectManifestReferenceStore.Reference> refOpt =
                    primaryLookup.apply(query.bucket(), objectKey);
                if (refOpt.isPresent() && matchesAllPredicates(refOpt.get(), query)) {
                    matches.add(refOpt.get().toS3Object().clearEvents());
                }
            }
        }
        boolean truncated = matches.size() > query.limit();
        List<S3Object> page = truncated ? matches.subList(0, query.limit()) : matches;
        return new S3ObjectMetadataSearchResult(
            page, examined, (System.nanoTime() - startedNanos) / 1_000L, truncated, drivingName);
    }

    private S3ObjectMetadataSearchResult scanSecondaryRange(
            S3ObjectMetadataSearchQuery query,
            BiFunction<String, String, Optional<S3ObjectManifestReferenceStore.Reference>> primaryLookup,
            String lowerBound,
            String upperBoundInclusive,
            String bucketPrefix,
            String drivingName,
            long startedNanos) {
        byte[] lowerBytes = lowerBound.getBytes(StandardCharsets.UTF_8);
        byte[] upperBytes = upperBoundInclusive.getBytes(StandardCharsets.UTF_8);
        List<S3Object> matches = new ArrayList<>(Math.min(query.limit() + 1, 128));
        int examined = 0;
        try (OrderedDiskReferenceIndex.Cursor cursor = index.seek(lowerBytes, true)) {
            while (cursor.hasNext() && matches.size() <= query.limit()) {
                OrderedDiskReferenceIndex.Entry entry = cursor.next();
                if (java.util.Arrays.compareUnsigned(entry.key(), upperBytes) > 0) {
                    break;
                }
                String rawKey = new String(entry.key(), StandardCharsets.UTF_8);
                if (!rawKey.startsWith(bucketPrefix)) {
                    break;
                }
                examined++;
                String objectKey = extractTrailingObjectKey(rawKey);
                if (objectKey == null || objectKey.startsWith(INTERNAL_KEY_PREFIX)) {
                    continue;
                }
                if (query.keyPrefix().isPresent() && !objectKey.startsWith(query.keyPrefix().get())) {
                    continue;
                }
                Optional<S3ObjectManifestReferenceStore.Reference> refOpt =
                    primaryLookup.apply(query.bucket(), objectKey);
                if (refOpt.isPresent() && matchesAllPredicates(refOpt.get(), query)) {
                    matches.add(refOpt.get().toS3Object().clearEvents());
                }
            }
        }
        boolean truncated = matches.size() > query.limit();
        List<S3Object> page = truncated ? matches.subList(0, query.limit()) : matches;
        return new S3ObjectMetadataSearchResult(
            page, examined, (System.nanoTime() - startedNanos) / 1_000L, truncated, drivingName);
    }

    private static boolean matchesAllPredicates(
            S3ObjectManifestReferenceStore.Reference ref,
            S3ObjectMetadataSearchQuery query) {
        if (ref.key().startsWith(INTERNAL_KEY_PREFIX)) {
            return false;
        }
        if (query.keyPrefix().isPresent() && !ref.key().startsWith(query.keyPrefix().get())) {
            return false;
        }
        if (query.storageClass().isPresent()
                && !query.storageClass().get().equalsIgnoreCase(effectiveStorageClass(ref.storageClass()))) {
            return false;
        }
        if (query.minSizeBytes().isPresent() && ref.size() < query.minSizeBytes().getAsLong()) {
            return false;
        }
        if (query.maxSizeBytes().isPresent() && ref.size() > query.maxSizeBytes().getAsLong()) {
            return false;
        }
        long mtime = ref.createdAt().toInstant().toEpochMilli();
        if (query.modifiedAfterEpochMillis().isPresent()
                && mtime < query.modifiedAfterEpochMillis().getAsLong()) {
            return false;
        }
        if (query.modifiedBeforeEpochMillis().isPresent()
                && mtime > query.modifiedBeforeEpochMillis().getAsLong()) {
            return false;
        }
        if (query.contentTypePrefix().isPresent()) {
            String ct = extractContentType(ref.userMetadata());
            if (!ct.startsWith(query.contentTypePrefix().get())) {
                return false;
            }
        }
        if (query.tagKey().isPresent()) {
            String actualVal = ref.objectTags().get(query.tagKey().get());
            if (actualVal == null) {
                return false;
            }
            if (query.tagValue().isPresent() && !query.tagValue().get().equals(actualVal)) {
                return false;
            }
        }
        return true;
    }

    private static String extractTrailingObjectKey(String rawKey) {
        // Format is either:
        // T\0bucket\0tagKey\0tagVal\0objectKey (4 NULs before objectKey)
        // or X\0bucket\0attr\0objectKey (3 NULs before objectKey)
        char kind = rawKey.charAt(0);
        int expectedSeparators = (kind == 'T') ? 4 : 3;
        int pos = 0;
        for (int i = 0; i < expectedSeparators; i++) {
            int next = rawKey.indexOf('\u0000', pos);
            if (next < 0) {
                return null;
            }
            pos = next + 1;
        }
        return pos <= rawKey.length() ? rawKey.substring(pos) : null;
    }

    private static String extractContentType(Map<String, String> userMetadata) {
        if (userMetadata == null || userMetadata.isEmpty()) {
            return "application/octet-stream";
        }
        String ct = userMetadata.get("x-magrathea-internal-content-type");
        if (ct == null) {
            ct = userMetadata.get("content-type");
        }
        if (ct == null) {
            ct = userMetadata.get("Content-Type");
        }
        if (ct == null || ct.isBlank()) {
            return "application/octet-stream";
        }
        int semi = ct.indexOf(';');
        String mediaType = semi > 0 ? ct.substring(0, semi) : ct;
        return mediaType.trim().toLowerCase(Locale.ROOT);
    }

    private static String effectiveStorageClass(String sc) {
        return (sc == null || sc.isBlank()) ? "STANDARD" : sc.trim().toUpperCase(Locale.ROOT);
    }

    private static byte[] tagIndexKey(String bucket, String tagKey, String tagVal, String objectKey) {
        return ("T\u0000" + bucket + "\u0000" + tagKey + "\u0000" + (tagVal == null ? "" : tagVal)
            + "\u0000" + objectKey).getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] contentTypeIndexKey(String bucket, String lowerCt, String objectKey) {
        return ("C\u0000" + bucket + "\u0000" + lowerCt + "\u0000" + objectKey)
            .getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] storageClassIndexKey(String bucket, String upperSc, String objectKey) {
        return ("S\u0000" + bucket + "\u0000" + upperSc + "\u0000" + objectKey)
            .getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] sizeIndexKey(String bucket, long size, String objectKey) {
        return ("Z\u0000" + bucket + "\u0000" + hex16(size) + "\u0000" + objectKey)
            .getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] mtimeIndexKey(String bucket, long epochMillis, String objectKey) {
        return ("M\u0000" + bucket + "\u0000" + hex16(epochMillis) + "\u0000" + objectKey)
            .getBytes(StandardCharsets.UTF_8);
    }

    private static String hex16(long unsignedNonNegative) {
        return String.format("%016x", unsignedNonNegative);
    }

    @Override
    public void close() {
        index.close();
    }
}
