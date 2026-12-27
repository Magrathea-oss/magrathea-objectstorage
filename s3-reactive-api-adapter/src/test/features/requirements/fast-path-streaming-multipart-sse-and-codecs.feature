@requirement @fast-path @streaming @multipart @sse @compression
Business Need: Extend reactive fast-path streaming beyond single PLAIN uploads to SSE-S3, zero-copy Multipart, and ZSTD/LZ4 storage classes
  As an S3-compatible workload operator running large backups, AI checkpoints, and encrypted or compressed buckets,
  I want SSE-S3 encryption to stream in 64 KiB frames, Multipart completion to stitch manifests zero-copy on untransformed policies while preserving composite ETags, and ZSTD/LZ4 storage policies plus 5 GiB PUT / 5 TiB Multipart production profiles to work end to end,
  So that Magrathea preserves its reactive throughput lead without whole-object heap buffering or 256 MiB preview caps.

  Rule: SSE-S3 encryption and decryption stream multi-frame objects in bounded 64 KiB windows across key rotation and server restarts

    @implemented-and-validated @REQ-FASTPATH-001 @functional-requirement @non-functional-requirement @s3-api @security @encryption @streaming
    Scenario: Multi-frame SSE-S3 objects stream through 64 KiB MAGSSE1 and MAGSSE2 frames without plaintext on disk
      Given a live storage-engine Object Storage server for fast-path streaming validation
      When the client enables default SSE-S3 encryption on bucket "fastpath-bucket", uploads a 200000-byte multi-frame object "sse/multi-frame-v1.bin", rotates the local S3 master key, uploads a 200000-byte object "sse/multi-frame-v2.bin", and restarts the server
      Then both SSE-S3 objects are stored on disk with "MAGSSE1" and "MAGSSE2" streaming headers, zero plaintext markers on disk, and round-trip exact 200000-byte bodies, plaintext Content-Length, and plaintext MD5 ETags via HeadObject and GetObject

  Rule: CompleteMultipartUpload stitches untransformed PLAIN parts zero-copy and preserves composite multipart ETags across storage classes

    @implemented-and-validated @REQ-FASTPATH-002 @functional-requirement @non-functional-requirement @s3-api @multipart @streaming @zero-copy
    Scenario: Multipart completion links PLAIN parts into MULTIPART_PART manifests without payload copying and preserves composite ETags
      Given a live storage-engine Object Storage server for fast-path streaming validation
      When the client completes a 3-part multipart upload for "mp/zero-copy-plain.bin" with storage class "PLAIN" and a 2-part multipart upload for "mp/ec-standard.bin" with storage class "STANDARD" and restarts the server
      Then the committed manifest for "mp/zero-copy-plain.bin" records 3 "MULTIPART_PART" artifacts without creating a merged whole-object copy, and HeadObject, GetObject, and ranged GetObject return exact bytes and composite "-3" and "-2" ETags

  Rule: ZSTD and LZ4 storage classes compress in bounded 64 KiB RFC frames and production/developer profiles unlock 5 GiB PUT and 5 TiB Multipart scale

    @implemented-and-validated @REQ-FASTPATH-003 @functional-requirement @non-functional-requirement @s3-api @compression @zstd @lz4 @capacity
    Scenario: ZSTD and LZ4 storage classes persist authentic framed artifacts and production profile activates AWS S3 5 TiB capacity limits
      Given a live storage-engine Object Storage server for fast-path streaming validation
      When the client uploads 180000-byte compressible objects under storage classes "ZSTD_FAST" and "LZ4_HOT" and restarts the server under the "production" capacity profile
      Then persisted artifacts carry authentic RFC-8878 ZSTD and LZ4 Frame magic bytes with compressed stored sizes smaller than logical length, GetObject returns byte-identical 180000-byte payloads, and S3CapacityProperties reports 5368709120 single-PUT bytes, 5368709120 part bytes, and 5497558138880 assembled-multipart bytes
