@requirement @wave4 @multiprotocol @hexagonal @samba @webdav @timemachine
Feature: Four pure peer inbound adapters (S3, WebDAV, Samba VFS, and Apple Time Machine) over untouched object-store-reactive-application

  @REQ-WAVE4-001 @functional-requirement @non-functional-requirement @architectural-requirement @hexagonal @s3-application @implemented-and-validated
  Scenario: S3, WebDAV, Samba VFS, and Time Machine adapters operate as 4 strict peer siblings over untouched object-store-reactive-application
    Given a live Object Storage server with all 4 peer adapters (S3, WebDAV, Samba VFS, and Time Machine) enabled over untouched object-store-reactive-application
    When the architecture boundary and cross-protocol S3 lock counterpart are inspected on bucket "wave4-peer-bucket"
    Then all 4 sibling inbound adapters declare zero dependencies on each other and object-store-reactive-application remains untouched
    And a cooperative lock acquired through Samba VFS or WebDAV is persisted as an S3 metadata lease visible to S3 HeadObject without mutating regulatory WORM LegalHold, while an active S3 LegalHold blocks cross-protocol writes and survives UNLOCK

  @REQ-WAVE4-002 @functional-requirement @samba @timemachine @multipart @range-read @implemented-and-validated
  Scenario: Native C libmagrathea_vfs.so executes the first concrete multi-pass macOS Time Machine sparsebundle backup and full post-restart restore over Samba VFS mapped 1-to-1 to S3 counterparts
    Given a live Object Storage server with peer S3, WebDAV, and Samba VFS gRPC and binary TCP listeners enabled for Time Machine share "tm-backups"
    When the compiled native C client linked against "libmagrathea_vfs.so" runs a 3-pass Time Machine "MacBookPro.sparsebundle" backup with 8 MiB multipart bands, exclusive lock contention, Apple FinderInfo xattr, O(1) pread, sub-range UploadPartCopy delta patching on band 1, and snapshot band compaction
    And the Object Storage server restarts on the same durable storage-engine root
    And a fresh native C restore session linked against "libmagrathea_vfs.so" restores the entire "MacBookPro.sparsebundle" onto a clean local target directory
    Then the native C Time Machine backup and full restore succeed bit-for-bit and all active 8 MiB sparsebundle bands, plists, composite S3 Multipart ETags, and Apple xattrs are verified through SigV4 S3 and WebDAV

  @REQ-WAVE4-003 @functional-requirement @webdav @proppatch @collection-move @copy @implemented-and-validated
  Scenario: Peer WebDAV adapter executes PROPPATCH, COPY, zero-copy collection MOVE, and collection Depth-infinity LOCK purely via S3 counterparts
    Given a live Object Storage server with all 4 peer adapters (S3, WebDAV, Samba VFS, and Time Machine) enabled over untouched object-store-reactive-application
    When a real curl WebDAV client creates a nested folder hierarchy in "wave4-webdav-bucket", applies PROPPATCH custom properties, copies an object, renames the entire folder via collection MOVE, and locks the moved folder
    Then S3 HeadObject and ListObjectsV2 reflect the PROPPATCH metadata, zero-copy moved prefix keys, and Depth-infinity collection lock enforcement

  @REQ-WAVE4-004 @functional-requirement @samba @streaming @range-read @paranoid-mode @implemented-and-validated
  Scenario: Peer Samba VFS gRPC WriteObjectStream and ReadRange round-trip slices across PLAIN, STANDARD EC 4+2, and Schema-4 PARANOID_MODE v2
    Given a live Object Storage server with peer S3, WebDAV, and Samba VFS adapters and a 4-step PARANOID_MODE v2 catalog
    When a Samba VFS gRPC client streams multi-chunk objects via WriteObjectStream under "PLAIN", "STANDARD", and "PARANOID_MODE"
    Then ReadRange queries at interior and tail offsets return exact verified byte slices across all three storage classes

  @REQ-WAVE4-005 @functional-requirement @timemachine @smb3 @aapl @smbclient @implemented-and-validated
  Scenario: Dedicated pure-Java Time Machine SMB3 + AAPL adapter executes a live smbclient Time Machine sparsebundle backup and full post-restart restore with 4-way S3, WebDAV, Samba, and Time Machine parity
    Given a live Object Storage server with all 4 peer adapters (S3, WebDAV, Samba VFS, and Time Machine) enabled over untouched object-store-reactive-application
    When a Time Machine share bucket "tm-apple-native" is provisioned and inspected for Bonjour _adisk._tcp advertisement and Apple AAPL SMB3 Create Context negotiation
    And a real "/usr/sbin/smbclient" SMB3 client authenticated via NTLMv2 executes an "iMacStudio.sparsebundle" Time Machine backup with 6 MiB multipart bands, exclusive lock contention, FinderInfo stream metadata, atomic plist rename, and band pruning
    And the Object Storage server restarts on the same durable storage-engine root
    And a fresh "/usr/sbin/smbclient" SMB3 client restores the entire "iMacStudio.sparsebundle" including FinderInfo stream metadata onto a clean local target directory
    Then the Time Machine SMB3 full restore matches bit-for-bit and SigV4 S3, WebDAV, Samba VFS gRPC, and Time Machine SMB3 all observe identical 6 MiB multipart bands, composite "-2" S3 ETags, FinderInfo userMetadata, and pruned snapshot state

  @REQ-WAVE4-006 @functional-requirement @webdav @samba @multipart @s3-application @implemented-and-validated
  Scenario: WebDAV PUT and Samba VFS WriteObjectStream transparently switch to S3 Multipart Upload inside object-store-reactive-application when exceeding the configurable threshold
    Given a live Object Storage server configured with a 1 MiB application auto-multipart threshold and 512 KiB part size
    When a chunked WebDAV PUT and an unknown-length Samba VFS WriteObjectStream each upload 1450 KiB payloads alongside a 300 KiB WebDAV PUT into bucket "wave4-auto-mp"
    Then the 1450 KiB WebDAV and Samba objects commit via internal S3 Multipart Upload with 3-part "-3" composite ETags while the 300 KiB object retains a single-PUT MD5 ETag, and all three read back bit-for-bit across S3, WebDAV, and Samba VFS

  @REQ-WAVE4-007 @functional-requirement @storage-engine @inline-packing @performance @implemented-and-validated
  Scenario: Single-file inline packing persists small PLAIN objects in one atomic file without chunk or manifest artifacts and overflows larger streams cleanly
    Given a live Object Storage server with a PLAIN default storage policy and 64 KiB single-file inline packing enabled
    When 4 KiB binary objects are uploaded via S3 and WebDAV, zero-copy renamed, and accompanied by an 80 KiB overflow object in bucket "wave4-inline-bucket"
    And the Object Storage server restarts on the same durable storage-engine root
    Then the 4 KiB inline objects create zero files in whole-objects, chunks, or manifests, survive cold restart with SHA-256 verification bit-for-bit, and the 80 KiB object overflows cleanly to whole-objects and manifests

  @REQ-WAVE4-008 @functional-requirement @timemachine @mdns @bonjour @durable-handle @samba @implemented-and-validated
  Scenario: Native Time Machine UDP mDNS responder and SMB3 Durable Handle v2 seamlessly migrate, resume mid-band disconnects, and restore a Samba VFS Time Machine sparsebundle
    Given a live Object Storage server with all 4 peer adapters (S3, WebDAV, Samba VFS, and Time Machine) enabled over untouched object-store-reactive-application
    When an initial "MacStudioMigrate.sparsebundle" backup is written over Samba VFS gRPC into share bucket "tm-hybrid-migration" and discovered on the wire via live UDP mDNS "_adisk._tcp.local."
    And a Time Machine SMB3 client opens "MacStudioMigrate.sparsebundle/bands/1" with Durable Handle v2 "DH2Q", drops its TCP socket mid-band after 3 MiB, rejects a mismatched CreateGuid reconnect, reconnects via "DH2C" to write the remaining 3 MiB, and commits via F_FULLFSYNC
    And the Object Storage server restarts on the same durable storage-engine root
    Then a fresh "/usr/sbin/smbclient" SMB3 client connected to the mDNS-discovered port restores the complete "MacStudioMigrate.sparsebundle" bit-for-bit across both the Samba-written and DH2C-resumed 6 MiB multipart bands
