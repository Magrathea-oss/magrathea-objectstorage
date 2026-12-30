# ADR 0138: Native Pure-Java Apple Time Machine Adapter Closure — Wire-Level RFC 6762/6763 mDNS/Bonjour Discovery, SMB3 Durable Handle v2 (`DH2Q`/`DH2C`), and Cross-Adapter `.sparsebundle` Backup/Restore

Date: 2026-12-30

## Status

Accepted

## Context

Under [ADR 0121](0121-serve-one-object-store-through-protocol-adapters.md), [ADR 0123](0123-webdav-basic-spnego-adapter.md), and [ADR 0124](0124-samba-vfs-grpc-gateway-and-native-adapter.md), Magrathea ObjectStore serves one unified bucket/object namespace through strict peer inbound adapters (`s3-reactive-api-adapter`, `webdav-reactive-api-adapter`, and `samba-vfs-gateway-grpc-adapter` + native C `libmagrathea_vfs.so`) without modifying `object-store-domain` or `object-store-reactive-application`.

While `samba-vfs-gateway-grpc-adapter` supports macOS Time Machine backups when paired with an external Samba `smbd` process (`vfs_fruit` + `vfs_magrathea`, validated in `REQ-WAVE4-002` with a compiled C client linked against `libmagrathea_vfs.so`), homelab, studio, and single-container deployments benefit from a **4th native pure-Java inbound adapter** (`timemachine-reactive-api-adapter`, `TIMEMACHINE_API_ENABLED=true`) requiring zero external C daemons.

Prior to promoting `timemachine-reactive-api-adapter` from incoming preview to active peer status alongside S3, WebDAV, and Samba VFS, three concrete protocol and runtime requirements from Apple's *Time Machine over SMB Specification* remained to be closed while keeping `object-store-domain` and `object-store-reactive-application` 100% untouched:

1. **Live wire-level mDNS / Bonjour (`RFC 6762` / `RFC 6763`) UDP discovery:** macOS *System Settings → General → Time Machine* discovers network backup targets via DNS-SD (`_services._dns-sd._udp.local.`, `_adisk._tcp.local.` with `sys=waMa=0,adVF=0x100` and `dkN=adVN=<bucket>,adVF=0x82,adVU=<uuid>`, `_smb._tcp.local.`, `_device-info._tcp.local.` with `model=MacSamba`, and `<host>.local.` `A` records). Relying on an external Avahi/mDNSResponder daemon breaks zero-daemon single-container operation.
2. **SMB3 Durable Handle v2 (`DH2Q` / `DH2C`) and v1 (`DHnQ` / `DHnC`) mid-band disconnect recovery:** Wireless macOS laptops frequently drop and re-establish TCP connections while writing multi-megabyte `.sparsebundle/bands/<hex>` files before `F_FULLFSYNC` (`SMB2_FLUSH`). Without `SMB2_GLOBAL_CAP_PERSISTENT_HANDLES` / Durable Handle v2 (`DH2Q` grant on create, bounded detached-handle retention on TCP drop, and `DH2C` re-attachment bound to authenticated user, share bucket, `FileId`, and 16-byte `CreateGuid`), a transient Wi-Fi drop aborts the in-flight sparsebundle band write.
3. **Bounded pre-warmed staging I/O scheduler:** `TimeMachineS3Bridge` and `TimeMachineSmbProtocolDispatcher` previously scheduled staging-file operations on Reactor's shared `Schedulers.boundedElastic()`. Replacing those calls with a dedicated, bounded, pre-started pool preserves deterministic thread counts aligned with [ADR 0137](0137-sb27-operational-telemetry-prewarmed-pools-and-ha3-v2-soak-closure.md).

## Decision

1. **Pure-Java NIO UDP mDNS / DNS-SD Responder (`TimeMachineMdnsResponder`):**
   - `TimeMachineMdnsResponder` binds a non-blocking `DatagramChannel` (`timemachine.api.mdns-enabled=true`, configurable `mdns-bind-host`, `mdns-port` default `5353` with ephemeral port `0` test support, and `mdns-advertise-address`), joins IPv4 mDNS multicast `224.0.0.251` when bound to `5353` on a multicast-capable interface, emits unsolicited startup announcements (`TTL=120`) and shutdown goodbyes (`TTL=0`), and answers unicast/multicast DNS-SD queries in pure Java.
   - Dynamically enumerates S3 buckets via `TimeMachineS3Bridge.listBuckets()` (`ReactiveBucketService.listBuckets()`) and synthesizes deterministic `adVU` UUIDs (`UUID.nameUUIDFromBytes`), `PTR`, `SRV` (advertising the live `TimeMachineSmbServer` TCP port), `TXT` (`adVF=0x82`), and `A` records for `_adisk._tcp.local.`, `_smb._tcp.local.`, `_device-info._tcp.local.`, `_services._dns-sd._udp.local.`, and `<hostname>.local.`.

2. **SMB3 Durable Handle v2 (`DH2Q` / `DH2C`) and v1 (`DHnQ` / `DHnC`) with Fail-Closed Ownership Verification:**
   - `TimeMachineSmbProtocolDispatcher` parses `DH2Q` (`CreateGuid`, `Flags`, `Timeout`) and `DHnQ` create contexts on non-directory `SMB2_CREATE` requests, returning the matching `DH2Q` / `DHnQ` response context bounded by `timemachine.api.durable-handle-timeout-millis` (default `60,000 ms`).
   - On abrupt TCP disconnect (`TimeMachineSmbServer` connection teardown), `detachOrCleanupOnDisconnect` retains up to `timemachine.api.max-detached-durable-handles` (default `256`) durable open handles and their materialized staging files until expiry or `TimeMachineSmbServer.stop()`, while immediately cleaning up non-durable handles.
   - On reconnect with `DH2C` (or `DHnC`), `TimeMachineSmbProtocolDispatcher` verifies non-expired TTL, exact authenticated username, exact share/bucket name, `FileId` (`persistentId`), and constant-time `MessageDigest.isEqual` match on the 16-byte `CreateGuid`. Mismatched credentials, shares, or `CreateGuid` values fail closed with `STATUS_OBJECT_NAME_NOT_FOUND` (`0xC0000034`) **without** evicting or corrupting the legitimate owner's detached handle. Valid `DH2C` reconnects re-bind the open staging file to a fresh session handle so subsequent `SMB2_WRITE`, `SMB2_FLUSH` (`F_FULLFSYNC` → S3 `PutObject` or automatic server-side Multipart Upload when size >= `multipartThresholdBytes`), and `SMB2_CLOSE` complete seamlessly.

3. **Bounded Pre-Warmed Staging Scheduler & Untouched Hexagonal Boundary:**
   - `TimeMachineS3Bridge.STAGE_SCHEDULER` pre-starts a 4-thread fixed `timemachine-stage-io` daemon pool, replacing all `Schedulers.boundedElastic()` usage across `TimeMachineS3Bridge` and `TimeMachineSmbProtocolDispatcher`.
   - `object-store-domain` and `object-store-reactive-application` remain **completely untouched** (`0` lines modified), and `timemachine-reactive-api-adapter` retains zero Maven or package dependencies on `s3-reactive-api-adapter`, `webdav-reactive-api-adapter`, or `samba-vfs-gateway-*` (`REQ-WAVE4-001`, `check-module-layering.sh`).

## Verification Evidence

- **Wire-Level RFC 6762/6763 UDP mDNS Unit Verification (`TimeMachineMdnsResponderTest`):** Verifies live UDP query/response packets for `_services._dns-sd._udp.local.`, `_adisk._tcp.local.` (`sys=waMa=0,adVF=0x100` + per-bucket `adVF=0x82`, `adVN`, `adVU`, and `SRV` port), `_smb._tcp.local.`, `_device-info._tcp.local.` (`model=MacSamba`), and `<host>.local.` `A` resolution.
- **End-to-End Multi-Protocol & Time Machine Backup/Restore Suite (`Wave4TimeMachineAndPeerAdaptersAcceptanceTest`, `REQ-WAVE4-001..008` — `8/8` scenarios green):**
  - **`REQ-WAVE4-002` (Samba VFS C Client Backup & Post-Restart Restore):** Compiles a native C client against `libmagrathea_vfs.so`, executes a 3-pass `MacBookPro.sparsebundle` backup (`Info.plist`, `Info.bckup`, `token`, `com.apple.TimeMachine.MachineID.plist`, and 6 MiB multipart `bands/0` & `bands/1` + incremental `bands/2`), verifies S3 multipart metadata, restarts the server on the durable `storage-engine` root, and restores every sparsebundle file bit-for-bit over `libmagrathea_vfs.so`.
  - **`REQ-WAVE4-005` (Native Pure-Java SMB3 + `AAPL` Backup & Post-Restart Restore via `/usr/sbin/smbclient`):** Executes a full `iMacStudio.sparsebundle` backup (including 6 MiB `bands/0` triggering automatic server-side S3 Multipart Upload on `F_FULLFSYNC` / `SMB2_FLUSH`) over real `/usr/sbin/smbclient -m SMB3`, restarts the server on the same `storage-engine` root, and restores all sparsebundle bands and plists with exact SHA-256 parity.
  - **`REQ-WAVE4-008` (Cross-Adapter Samba→Native Migration, Live UDP mDNS Discovery & Mid-Band `DH2Q`/`DH2C` Wi-Fi Drop Recovery):** Seeds `MacStudioMigrate.sparsebundle` (`Info.plist`, `token`, 6 MiB `bands/0`) via Samba VFS gRPC `WriteObjectStream`, discovers `tm-hybrid-migration` (`adVF=0x82`) and the live SMB TCP port via UDP mDNS `_adisk._tcp.local.`, opens 6 MiB `bands/1` with `DH2Q`, drops the TCP socket mid-band after 3 MiB, proves wrong-`CreateGuid` `DH2C` fails closed (`0xC0000034`) while preserving the detached handle, reconnects with valid `DH2C` to write the remaining 3 MiB + `SMB2_FLUSH` + `SMB2_CLOSE`, restarts the server on the durable `storage-engine` root, re-discovers the new SMB port via UDP mDNS, and restores the entire `MacStudioMigrate.sparsebundle` (`bands/0` written by Samba VFS and `bands/1` resumed via `DH2C`) bit-for-bit through `/usr/sbin/smbclient`.

## Consequences & Explicit Scope Boundaries

- **All four peer inbound protocol adapters are now Active and validated (`SB-44` closed for S3, WebDAV, Samba VFS, and Native Apple Time Machine):** operators can run Time Machine backups either via the built-in zero-Samba pure-Java listener (`TIMEMACHINE_API_ENABLED=true`) with automatic LAN mDNS/Bonjour discovery or via the optional Docker Compose Samba VFS gateway (`:445`), with 100% interchangeable `.sparsebundle` layout in S3 buckets.
- **Preserved scope limits:**
  - In unprivileged containers or non-root Linux deployments, TCP port `445` and UDP multicast port `5353` require either Docker port mapping (`-p 445:10445 -p 5353:5353/udp`) or `CAP_NET_BIND_SERVICE` (`--net=host` for LAN multicast mDNS broadcast).
  - SMB3 Durable Handles (`DH2Q`/`DH2C`) protect transient network reconnects to a **running** `TimeMachineSmbServer` instance within `durable-handle-timeout-millis`; uncommitted staging bytes written before `SMB2_FLUSH` (`F_FULLFSYNC`) / `SMB2_CLOSE` are intentionally not published to S3 across a JVM crash/restart, matching atomic S3 object semantics and macOS `backupd` band-retry expectations.
  - The optional 5th desktop/CLI selective sync client (`Magrathea Drive` / `Sync Control Adapter`) remains an explicit future track (`...incoming`).
