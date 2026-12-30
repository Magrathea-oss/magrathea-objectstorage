package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm.OrderedDiskReferenceIndex;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * LSM-backed ordered reference map with a bounded {@code 4,096}-entry hot LRU read cache,
 * replacing the unbounded heap {@code ConcurrentSkipListMap<String, Reference>} in
 * {@link S3ObjectManifestReferenceStore} so {@code 1M+} object keys consume {@code O(1)} heap RAM.
 */
final class OrderedDiskReferenceMap implements AutoCloseable {

    private static final int HOT_CACHE_MAX_ENTRIES = 4096;
    private static final int PUT_ALL_BATCH_SIZE = 4096;

    private final OrderedDiskReferenceIndex lsm;
    private final BoundedLruCacheMap<String, S3ObjectManifestReferenceStore.Reference> hotCache =
        new BoundedLruCacheMap<>(HOT_CACHE_MAX_ENTRIES);

    OrderedDiskReferenceMap(Path lsmDir, OrderedDiskReferenceIndex.Config config) {
        this.lsm = new OrderedDiskReferenceIndex(lsmDir, config);
    }

    OrderedDiskReferenceIndex primaryIndex() {
        return lsm;
    }

    S3ObjectManifestReferenceStore.Reference get(String coordinate) {
        S3ObjectManifestReferenceStore.Reference cached = hotCache.get(coordinate);
        if (cached != null) {
            return cached;
        }
        byte[] raw = lsm.get(ReferenceBinaryCodec.encodeKeyString(coordinate));
        if (raw == null) {
            return null;
        }
        S3ObjectManifestReferenceStore.Reference decoded = ReferenceBinaryCodec.decode(raw);
        hotCache.put(coordinate, decoded);
        return decoded;
    }

    void put(String coordinate, S3ObjectManifestReferenceStore.Reference reference) {
        byte[] keyBytes = ReferenceBinaryCodec.encodeKeyString(coordinate);
        byte[] valBytes = ReferenceBinaryCodec.encode(reference);
        lsm.put(keyBytes, valBytes);
        hotCache.put(coordinate, reference);
    }

    void remove(String coordinate) {
        hotCache.remove(coordinate);
        lsm.delete(ReferenceBinaryCodec.encodeKeyString(coordinate));
    }

    void putAll(Map<String, S3ObjectManifestReferenceStore.Reference> map) {
        if (map == null || map.isEmpty()) {
            return;
        }
        List<OrderedDiskReferenceIndex.BatchMutation> batch =
            new ArrayList<>(Math.min(map.size(), PUT_ALL_BATCH_SIZE));
        int warmed = 0;
        for (Map.Entry<String, S3ObjectManifestReferenceStore.Reference> e : map.entrySet()) {
            S3ObjectManifestReferenceStore.Reference ref = e.getValue();
            batch.add(new OrderedDiskReferenceIndex.BatchPut(
                ReferenceBinaryCodec.encodeKeyString(e.getKey()),
                ReferenceBinaryCodec.encode(ref)));
            if (warmed < HOT_CACHE_MAX_ENTRIES) {
                hotCache.put(e.getKey(), ref);
                warmed++;
            }
            if (batch.size() >= PUT_ALL_BATCH_SIZE) {
                lsm.writeBatch(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            lsm.writeBatch(batch);
        }
    }

    void clear() {
        hotCache.clear();
        lsm.clearAll();
    }

    Long findCommittedSize(String coordinate) {
        S3ObjectManifestReferenceStore.Reference cached = hotCache.get(coordinate);
        if (cached != null) {
            return cached.size();
        }
        byte[] raw = lsm.get(ReferenceBinaryCodec.encodeKeyString(coordinate));
        if (raw == null) {
            return null;
        }
        return ReferenceBinaryCodec.readCommittedSize(raw);
    }

    OrderedDiskReferenceIndex.Cursor openCursor(String lowerBoundCoordinate, boolean inclusive) {
        byte[] lower = lowerBoundCoordinate == null
            ? new byte[0]
            : ReferenceBinaryCodec.encodeKeyString(lowerBoundCoordinate);
        return lsm.seek(lower, inclusive);
    }

    @Override
    public void close() {
        hotCache.clear();
        lsm.close();
    }

    /**
     * Bounded hot-size lookup backed by {@link OrderedDiskReferenceMap#findCommittedSize(String)}
     * on cache miss, eliminating unbounded per-key {@code Long} boxes in heap.
     */
    static final class BoundedCommittedSizeMap {
        private final OrderedDiskReferenceMap referenceMap;
        private final BoundedLruCacheMap<String, Long> hotSizes = new BoundedLruCacheMap<>(8192);

        BoundedCommittedSizeMap(OrderedDiskReferenceMap referenceMap) {
            this.referenceMap = referenceMap;
        }

        void put(String coordinate, Long size) {
            hotSizes.put(coordinate, size);
        }

        void remove(String coordinate) {
            hotSizes.remove(coordinate);
        }

        void putAll(Map<String, Long> sizes) {
            if (sizes == null || sizes.isEmpty()) {
                return;
            }
            int count = 0;
            for (Map.Entry<String, Long> e : sizes.entrySet()) {
                hotSizes.put(e.getKey(), e.getValue());
                if (++count >= 8192) {
                    break;
                }
            }
        }

        void clear() {
            hotSizes.clear();
        }

        long getOrDefault(String coordinate, long defaultValue) {
            Long hit = hotSizes.get(coordinate);
            if (hit != null) {
                return hit;
            }
            Long fromLsm = referenceMap.findCommittedSize(coordinate);
            if (fromLsm == null) {
                return defaultValue;
            }
            hotSizes.put(coordinate, fromLsm);
            return fromLsm;
        }
    }
}
