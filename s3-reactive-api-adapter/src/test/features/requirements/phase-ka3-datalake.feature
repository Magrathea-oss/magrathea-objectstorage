@ka3-datalake-and-s3tables @adr-0142 @requirement
Feature: Wave 3 (KA-3) S3 Tables Bounded Context, Apache Iceberg REST Catalog v1, Parquet Pushdown, and Metadata Bridge

  @REQ-TABLES-001 @REQ-LAKE-001 @functional-requirement @implemented-and-validated
  Scenario: Apache Iceberg REST Catalog v1 and AWS s3tables enforce multi-writer CAS commits, Parquet Range GET predicate/projection pushdown, snapshot time-travel, and process restart durability
    Given a live Magrathea server booted with storage-engine and s3tables-reactive-api-adapter
    When an Iceberg REST client provisions warehouse "analytics-lake", namespace "sales", and partitioned v2 table "orders" with vended S3 credentials
    And two Parquet row-group files are committed across snapshots 1001 and 1002 via "/iceberg/v1/analytics-lake/transactions/commit" while competing stale writers attempt conflicting CAS commits
    Then both stale Iceberg REST "assert-ref-snapshot-id" and stale AWS s3tables "versionToken" commits fail closed with HTTP 409 Conflict
    And a Parquet query for "region,amount_cents" where "order_id >= 150" skips row-group 1 via footer statistics and reads under 4096 bytes via column-projected Range GET
    And snapshot time-travel on snapshot 1001 returns only initial rows and all Iceberg metadata and Parquet snapshots survive a full server restart

  @REQ-TABLES-002 @REQ-LAKE-002 @functional-requirement @implemented-and-validated
  Scenario: S3 BucketMetadataTableConfiguration materializes real Parquet Iceberg v2 journal and inventory tables and calendar maintenance expires old snapshots and cleans unfenced orphan files
    Given a live Magrathea server with general-purpose S3 bucket "raw-events" bridging journal and inventory metadata into Table Bucket "gov-lake"
    When S3 clients upload two objects and delete one object in "raw-events"
    Then the Iceberg REST catalog exposes queryable Parquet tables "ops_audit_journal" and "ops_audit_inventory" under namespace "s3_metadata" reflecting the exact mutations and live inventory
    And running the table-store snapshot expiration and orphan cleanup tasks reclaims aged snapshots and aged orphan files while preserving active-commit-fenced files

  @REQ-TABLES-003 @functional-requirement @implemented-and-validated
  Scenario: Distributed 3-voter Ratis cluster preserves linearizable Iceberg table commits and CAS conflict rejection across leader failover
    Given a live 3-voter Ratis and mTLS gRPC cluster running the distributed table-store catalog
    When table "ledger" in warehouse "cluster-lake" namespace "core" commits snapshot 5001 through voter "A" and voter "A" stops
    Then surviving voter "B" loads snapshot 5001, rejects a stale CAS commit, and commits snapshot 5002 across the surviving Ratis quorum without data loss
