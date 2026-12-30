# ADR 0142: S3 Tables Bounded Context, Apache Iceberg REST Catalog v1, and Parquet Metadata Bridge (`KA-3`)

- **Status:** Accepted
- **Date:** 2026-12-30
- **Requirements:** `REQ-TABLES-001`, `REQ-TABLES-002`, `REQ-TABLES-003`, `REQ-LAKE-001`, `REQ-LAKE-002`

## Context

Competing object-storage data lakes either lock native S3 Tables behind proprietary commercial licenses (MinIO AIStor Tables), omit native table catalogs altogether (GarageHQ), or require external PostgreSQL / Hive Metastore infrastructure (Ceph RGW, SeaweedFS), violating Magrathea's standalone homelab/air-gap invariant (`INV-5`).

Per `PLAN.md` (`KA-3`), S3 Tables must be isolated in its own pure hexagonal `table-store` Bounded Context and exposed through a dedicated peer inbound adapter (`s3tables-reactive-api-adapter`) without shortcuts into `s3-reactive-api-adapter`, while bridging general-purpose S3 `BucketMetadataTableConfiguration` (`journal` and `inventory`) into real queryable Apache Iceberg v2 tables.

## Decision

1. **Hexagonal `table-store` Bounded Context (`table-store-domain`, `table-store-application`, `table-store-infrastructure`):**
   - `table-store-domain` has zero production framework dependencies and models `TableBucket`, `TableNamespace`, `TableSchema`, `PartitionSpec`, `TableSnapshot`, `TableMaintenancePolicy`, and the **Apache Iceberg Table Format v2** aggregate `IcebergTable` with atomic CAS `TableRequirement` verification (`assert-create`, `assert-table-uuid`, `assert-ref-snapshot-id`, `assert-current-schema-id`, `assert-last-assigned-field-id`, `assert-default-spec-id`, `assert-last-assigned-partition-id`) and `TableUpdate` transitions.
   - `LsmTableCatalogStoreAdapter` persists single-node catalog pointers in pure-Java 21 NIO `OrderedDiskReferenceIndex` (`<storageRoot>/table-store-lsm`, zero PostgreSQL/JNI, `O(1)` heap, crash-durable WAL + SSTable).
   - `ClusterObjectBackedTableCatalogStoreAdapter` persists distributed cluster catalog pointers via linearizable Apache Ratis conditional writes (`If-None-Match: *` and `If-Match: <etag>`) on `magrathea-internal-table-catalog`, preserving full leader-failover safety and split-brain-proof CAS commits.

2. **Dual Standard REST Surface (`s3tables-reactive-api-adapter`):**
   - **Apache Iceberg REST Catalog v1 OpenAPI (`/iceberg/v1/...`):** `/oauth/tokens`, `/config`, `/{prefix}/namespaces`, `/{prefix}/namespaces/{ns}/tables`, `/{prefix}/namespaces/{ns}/tables/{table}`, `/{prefix}/transactions/commit`, and `/{prefix}/tables/rename`, including `X-Iceberg-Access-Delegation: vended-credentials` endpoint/credential vending.
   - **AWS S3 Tables REST API (`/tables...`):** `CreateTableBucket`, `ListTableBuckets`, `GetTableBucket`, `DeleteTableBucket`, `PutTableBucketMaintenanceConfiguration`, `CreateNamespace`, `ListNamespaces`, `CreateTable`, `GetTable`, `ListTables`, `DeleteTable`, `GetTableMetadataLocation`, `UpdateTableMetadataLocation` (atomic `versionToken` CAS), and `/preview` (column-projected Parquet `Range GET` time-travel inspector).

3. **Zero-Hadoop Pure-Java Apache Parquet (`PAR1`) Columnar Codec & S3 Metadata Tables Bridge:**
   - `PureJavaParquetColumnarCodec` writes and decodes genuine `PAR1` Apache Parquet files with Compact Thrift `PageHeader`/`FileMetaData`, 64-byte truncated min/max `Statistics` for row-group predicate pushdown, and exact byte offsets for column-projected `Range GET` reads.
   - `S3MetadataTableBridgeService` connects general-purpose S3 `BucketMetadataTableConfiguration` (`journal` and `inventory`) into queryable `s3_metadata.<name>_journal` and `s3_metadata.<name>_inventory` Iceberg v2 + Parquet tables, while `SystemHealthMaintenanceCoordinator` runs `table-store-snapshot-expiration` and `table-store-orphan-cleanup` with an active-commit grace fence.

4. **Web Console *"Tables & Lakehouse"* (`/workspace?section=tables`):**
   - `TablesLakehousePanel.vue` provides visual Table Bucket, Namespace, and Iceberg v2 Schema/Partition management, Snapshot Timeline with Time-Travel Parquet preview, and a Connect Engine Drawer with snippets for **DuckDB**, **PyIceberg**, **Polars**, **Apache Spark**, and **Trino**.

## Consequences

- Magrathea delivers an MIT-licensed, zero-Postgres Apache Iceberg v2 Data Lakehouse and AWS S3 Tables service in a single binary/JVM, verified across concurrent CAS conflicts, Parquet footer/column `Range GET` pushdown, snapshot time-travel, process restart, and 3-node Ratis cluster leader failover.
