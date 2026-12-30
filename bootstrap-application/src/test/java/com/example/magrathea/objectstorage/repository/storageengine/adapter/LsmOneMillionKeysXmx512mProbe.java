package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.lsm.OrderedDiskReferenceIndex;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchQuery;
import com.example.magrathea.objectstore.reactive.repository.application.S3ObjectMetadataSearchResult;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;

import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Forked {@code -Xmx512m} JVM verification probe indexing {@code 1,000,000} keys into
 * {@link S3ObjectManifestReferenceStore} ({@link OrderedDiskReferenceIndex} +
 * {@link SecondaryObjectMetadataIndex}), restarting from disk, and benchmarking secondary
 * metadata search latency ({@code < 20 ms}).
 */
public final class LsmOneMillionKeysXmx512mProbe {

    private LsmOneMillionKeysXmx512mProbe() {
    }

    public static void main(String[] args) {
        if (args.length < 2) {
            throw new IllegalArgumentException("Usage: LsmOneMillionKeysXmx512mProbe <dir> <totalKeys>");
        }
        Path root = Path.of(args[0]);
        int totalKeys = Integer.parseInt(args[1]);
        long maxJvmHeapBytes = Runtime.getRuntime().maxMemory();
        if (maxJvmHeapBytes > 600L * 1024L * 1024L) {
            throw new IllegalStateException(
                "Probe must execute inside -Xmx512m ceiling, found maxMemory=" + maxJvmHeapBytes);
        }

        OrderedDiskReferenceIndex.Config cfg = new OrderedDiskReferenceIndex.Config(
            4 * 1024 * 1024, // 4 MiB MemTable
            16 * 1024,       // 16 KiB front-coded blocks
            16 * 1024 * 1024,// 16 MiB bounded block cache
            10,              // 10-bit/key Bloom filter
            6,               // auto-compact at 6 SSTables
            false);

        String bucket = "lakehouse-million";
        UUID sharedManifestUuid = UUID.fromString("00000000-0000-4000-8000-000000000001");
        ManifestId sharedManifest = ManifestId.of(sharedManifestUuid);
        VersionId sharedVer = VersionId.of("v1");
        long baseEpochMs = 1_780_000_000_000L;

        int batchSize = 5_000;
        List<S3ObjectManifestReferenceStore.Reference> batch = new ArrayList<>(batchSize);
        int sstCountBeforeClose;
        try (S3ObjectManifestReferenceStore store =
                 new S3ObjectManifestReferenceStore(root, cfg, true)) {
            for (int i = 0; i < totalKeys; i++) {
                String key = String.format("warehouse/part-%07d.bin", i);
                boolean specialTag = (i % 200_000 == 42); // 5 exact matches out of 1,000,000
                boolean isParquet = (i % 250_000 == 7);   // 4 exact Parquet files out of 1,000,000
                boolean hugeFile = (i % 333_333 == 111 && i > 0); // 3 files >= 900 GiB
                boolean recentMtime = (i == totalKeys - 3 || i == totalKeys - 1); // 2 files at future window

                Map<String, String> meta = isParquet
                    ? Map.of("content-type", "application/parquet")
                    : Map.of("content-type", "application/octet-stream");
                Map<String, String> tags = specialTag
                    ? Map.of("cohort", "quantum-gold")
                    : Map.of();
                long size = hugeFile ? (950_000_000_000L + i) : (4096L + (i % 65536));
                long tsMs = recentMtime ? (baseEpochMs + 90_000_000_000L + i) : (baseEpochMs + (i % 10_000_000));
                String storageClass = isParquet ? "PARANOID_MODE" : "STANDARD";

                batch.add(new S3ObjectManifestReferenceStore.Reference(
                    bucket,
                    key,
                    storageClass,
                    "\"etag\"",
                    meta,
                    tags,
                    size,
                    sharedManifest,
                    sharedVer,
                    ZonedDateTime.ofInstant(Instant.ofEpochMilli(tsMs), ZoneOffset.UTC),
                    true,
                    null));

                if (batch.size() == batchSize) {
                    store.putBatchLsmAuthoritative(batch, false);
                    batch.clear();
                }
            }
            if (!batch.isEmpty()) {
                store.putBatchLsmAuthoritative(batch, false);
                batch.clear();
            }
            store.compactIndexes();
            sstCountBeforeClose = store.primaryLsmStats().sstableCount();
        }

        System.gc();
        long usedHeapAfterWriteMiB =
            (Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory()) / (1024L * 1024L);

        // Full cold restart from disk
        try (S3ObjectManifestReferenceStore reopened =
                 new S3ObjectManifestReferenceStore(root, cfg, true)) {
            // Warm JIT on 3 point lookups
            for (int w = 0; w < 3; w++) {
                var hit = reopened.find(bucket, String.format("warehouse/part-%07d.bin", w * 100_000)).block();
                if (hit == null || hit.isEmpty()) {
                    throw new IllegalStateException("Missing key after restart at w=" + w);
                }
            }
            var page = reopened.findByBucketPage(
                bucket, "warehouse/part-0500", "", 10, List.of(".magrathea-internal/"));
            if (page.candidates().size() != 10 || page.indexEntriesExamined() > 12) {
                throw new IllegalStateException("Unexpected page result: " + page);
            }

            // 1. Exact Tag search
            S3ObjectMetadataSearchResult tagRes = reopened.searchSecondary(
                new S3ObjectMetadataSearchQuery(
                    bucket, Optional.empty(), Optional.of("cohort"), Optional.of("quantum-gold"),
                    Optional.empty(), Optional.empty(), OptionalLong.empty(), OptionalLong.empty(),
                    OptionalLong.empty(), OptionalLong.empty(), 50));

            // 2. Content-Type prefix search
            S3ObjectMetadataSearchResult ctRes = reopened.searchSecondary(
                new S3ObjectMetadataSearchQuery(
                    bucket, Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.of("application/parquet"), Optional.empty(),
                    OptionalLong.empty(), OptionalLong.empty(),
                    OptionalLong.empty(), OptionalLong.empty(), 50));

            // 3. Size range search
            S3ObjectMetadataSearchResult sizeRes = reopened.searchSecondary(
                new S3ObjectMetadataSearchQuery(
                    bucket, Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty(),
                    OptionalLong.of(900_000_000_000L), OptionalLong.of(999_999_999_999L),
                    OptionalLong.empty(), OptionalLong.empty(), 50));

            // 4. Modified-time range search
            S3ObjectMetadataSearchResult mtimeRes = reopened.searchSecondary(
                new S3ObjectMetadataSearchQuery(
                    bucket, Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty(),
                    OptionalLong.empty(), OptionalLong.empty(),
                    OptionalLong.of(baseEpochMs + 80_000_000_000L),
                    OptionalLong.of(baseEpochMs + 100_000_000_000L), 50));

            System.out.println("PROBE_RESULT:"
                + "usedHeapMiB=" + usedHeapAfterWriteMiB
                + ";sstCount=" + sstCountBeforeClose
                + ";sparseRamBytes=" + reopened.primaryLsmStats().sparseIndexRamBytes()
                + ";bloomRamBytes=" + reopened.primaryLsmStats().bloomFilterRamBytes()
                + ";tagCount=" + tagRes.objects().size() + ";tagMicros=" + tagRes.durationMicros()
                + ";ctCount=" + ctRes.objects().size() + ";ctMicros=" + ctRes.durationMicros()
                + ";sizeCount=" + sizeRes.objects().size() + ";sizeMicros=" + sizeRes.durationMicros()
                + ";mtimeCount=" + mtimeRes.objects().size() + ";mtimeMicros=" + mtimeRes.durationMicros());
        }
    }
}
