@ka2-ecosystem-conformance @adr-0145 @requirement
Feature: Wave 6 (KA-2) External S3 Conformance Matrix (ceph/s3-tests Categories), 5-Algorithm Checksums, and Multi-Client Certification

  @REQ-COMPAT-001 @REQ-COMPAT-002 @functional-requirement @implemented-and-validated
  Scenario: Reproducible ceph/s3-tests functional category suite passes 100 percent of executed wire-level checks including fail-closed 5-algorithm checksum tamper rejection
    Given a live secured Magrathea server exposing all 5 active protocols and S3 Tables
    When "scripts/conformance/run-s3-conformance-suite.sh" executes the ceph/s3-tests functional category matrix against the live S3 endpoint
    Then every executed ceph/s3-tests functional category reports a 100.0 percent pass rate with zero failures
    And all 5 flexible checksum algorithms "CRC32", "CRC32C", "SHA1", "SHA256", and "CRC64NVME" reject single-bit payload tampering with HTTP 400 "BadDigest" and echo verified checksums on HEAD and GetObjectAttributes

  @REQ-COMPAT-003 @REQ-COMPAT-004 @REQ-COMPAT-005 @functional-requirement @implemented-and-validated
  Scenario: Real AWS SDK for Java v2, curl SigV4, unified magrathea CLI, Iceberg REST v1, WebDAV RFC 4918, and Magrathea Drive interoperate over one bucket namespace and publish docs/conformance-matrix.md
    Given a live secured Magrathea server exposing all 5 active protocols and S3 Tables
    When an AWS SDK for Java v2 S3Client executes PutObject, GetObject, Multipart Upload, and GetObjectAttributes across all 5 checksum algorithms on bucket "ka2-polyglot-space"
    And curl HTTP client, unified "magrathea" CLI, WebDAV RFC 4918 client, Magrathea Drive "/sync/v1" client, and Apache Iceberg REST Catalog v1 "/iceberg/v1" operate against the same server
    Then every client reads byte-identical objects across protocols and "docs/conformance-matrix.md" records exact category pass rates, verified clients, and transparent known limitations
