package com.example.magrathea.tablestore.infrastructure;

import com.example.magrathea.tablestore.domain.IcebergTable;
import com.example.magrathea.tablestore.domain.PartitionSpec;
import com.example.magrathea.tablestore.domain.TableBucket;
import com.example.magrathea.tablestore.domain.TableDomainExceptions.TableCommitConflictException;
import com.example.magrathea.tablestore.domain.TableNamespace;
import com.example.magrathea.tablestore.domain.TableSchema;
import com.example.magrathea.tablestore.infrastructure.catalog.LsmTableCatalogStoreAdapter;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ColumnChunkDescriptor;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ColumnSpec;
import com.example.magrathea.tablestore.infrastructure.codec.PureJavaParquetColumnarCodec.ParquetFooterMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParquetAndLsmTableCatalogTest {

    @Test
    void pureJavaParquetRoundTripsFooterStatisticsAndColumnProjectedRanges() {
        List<ColumnSpec> cols = List.of(
            ColumnSpec.int64(1, "order_id"),
            ColumnSpec.utf8(2, "region"),
            ColumnSpec.bool(3, "priority"),
            ColumnSpec.utf8(4, "large_unprojected_payload"));

        List<Map<String, Object>> rows = List.of(
            Map.of("order_id", 10L, "region", "eu-south-1", "priority", true, "large_unprojected_payload", "X".repeat(2048)),
            Map.of("order_id", 25L, "region", "us-east-1", "priority", false, "large_unprojected_payload", "Y".repeat(2048)),
            Map.of("order_id", 42L, "region", "ap-northeast-1", "priority", true, "large_unprojected_payload", "Z".repeat(2048)));

        byte[] parquet = PureJavaParquetColumnarCodec.writeParquetFile(cols, rows);
        assertEquals('P', parquet[0]);
        assertEquals('A', parquet[1]);
        assertEquals('R', parquet[2]);
        assertEquals('1', parquet[3]);

        // Read ONLY the last 512 bytes (simulated Range: bytes=-512)
        int suffixStart = Math.max(0, parquet.length - 512);
        byte[] suffix = Arrays.copyOfRange(parquet, suffixStart, parquet.length);
        ParquetFooterMetadata footer = PureJavaParquetColumnarCodec.readFooterFromSuffixBytes(suffix);

        assertEquals(3L, footer.numRows());
        ColumnChunkDescriptor idCol = footer.findColumn("order_id");
        assertNotNull(idCol);
        assertEquals(10L, idCol.minInt64());
        assertEquals(42L, idCol.maxInt64());

        // Project ONLY "region" without touching "large_unprojected_payload" (6 KiB skipped!)
        ColumnChunkDescriptor regionCol = footer.findColumn("region");
        assertNotNull(regionCol);
        assertTrue(regionCol.totalByteSize() < 128L);
        byte[] projectedSlice = Arrays.copyOfRange(
            parquet,
            (int) regionCol.dataPageOffset(),
            (int) (regionCol.dataPageOffset() + regionCol.totalByteSize()));
        List<Object> decodedRegions =
            PureJavaParquetColumnarCodec.decodeColumnChunkBytes(regionCol, projectedSlice);
        assertEquals(List.of("eu-south-1", "us-east-1", "ap-northeast-1"), decodedRegions);
    }

    @Test
    void lsmCatalogPersistsAcrossCloseAndEnforcesAtomicCas(@TempDir Path dir) {
        String initialToken;
        try (LsmTableCatalogStoreAdapter store = new LsmTableCatalogStoreAdapter(dir)) {
            store.createBucketIfAbsent(TableBucket.create("lake-prod", Instant.now())).block();
            store.createNamespaceIfAbsent(
                new TableNamespace("lake-prod", List.of("finance"), Map.of("owner", "cfo"), Instant.now())).block();

            TableSchema schema = new TableSchema(
                0,
                List.of(new TableSchema.TableField(1, "tx_id", true, "long", null)),
                List.of());
            IcebergTable t = IcebergTable.createInitial(
                "lake-prod", List.of("finance"), "ledger", "tbl-lake-prod",
                schema, PartitionSpec.unpartitioned(), Map.of(), 1_700_000_000_000L);
            initialToken = t.versionToken();
            store.createTableIfAbsent(t).block();
        }

        // Reopen from WAL/SSTables and verify durability + CAS rejection on stale versionToken
        try (LsmTableCatalogStoreAdapter reopened = new LsmTableCatalogStoreAdapter(dir)) {
            IcebergTable loaded = reopened.findTable("lake-prod", List.of("finance"), "ledger").block();
            assertNotNull(loaded);
            assertEquals(initialToken, loaded.versionToken());

            IcebergTable updated = loaded.applyS3TablesMetadataLocationUpdate(
                initialToken,
                "s3://tbl-lake-prod/finance/ledger/metadata/00002-new.metadata.json",
                "tok-2",
                1_700_000_005_000L);
            reopened.compareAndSwapTable(initialToken, updated).block();

            assertThrows(TableCommitConflictException.class, () ->
                reopened.compareAndSwapTable(initialToken, updated).block());
        }
    }
}
