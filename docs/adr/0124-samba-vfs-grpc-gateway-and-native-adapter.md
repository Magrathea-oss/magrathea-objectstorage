# ADR 0124: Dedicated Samba VFS gRPC Gateway Protocol, Dual-Identity Delegation, and Native C Adapter

- **Status:** Accepted (2026-12-26, G11)
- **Extends:** ADR 0121, ADR 0122, ADR 0123; enforces Codex Decision D07

## Context

Samba/SMB clients require access to the exact same S3 objects and policies as S3 HTTP and WebDAV. Per Suite Decision D07, the Samba gateway transport must remain completely separate from the internal Ratis/gRPC cluster protocol (`cluster-protocol`), and gateway credentials alone must never enable arbitrary user impersonation.

## Decision

1. **Dedicated Versioned Protocol Module (`samba-vfs-gateway-protocol`)**:
   - Defines `magrathea.storage.samba.v1.SambaVfsGatewayService` in `samba_vfs_gateway_v1.proto` (`Stat`, `ListDir`, `ReadRange`, `WriteObject`, `RenameObject`, `DeleteObject`, `AcquireLock`, `ReleaseLock`).
   - Enforced by `scripts/check-module-layering.sh` to have zero dependency on or from `cluster-protocol`, `cluster-control-ratis-infrastructure`, `cluster-data-grpc-infrastructure`, `storage-engine-*`, or `object-store-*`.
2. **Dedicated Java gRPC Adapter (`samba-vfs-gateway-grpc-adapter`)**:
   - Runs a lifecycle-managed Netty gRPC server (`SambaVfsGatewayGrpcServer`) on its own port (`samba.gateway.enabled=true`), calling directly into `ReactiveBucketService`, `ReactiveObjectService`, `ObjectStoreApplicationAuthorizer` (`ingressChannel="samba-vfs-gateway"`), and the shared `WebDavLockRegistry`.
   - Zero parallel filesystem or local cache becomes authoritative for object state; full server and gateway restarts recover directly from the durable Storage Engine root.
3. **Dual Independent Identity & Cryptographic Delegation Proof**:
   - Every RPC carries `GatewayDelegationEnvelope` containing separate gateway credentials and a time-bounded, nonce-bound HMAC-SHA256 delegation proof (`HMAC-SHA256(subjectSecret, "gateway|subject|issued|expires|nonce")`).
   - `HmacDelegatedContextVerifier` (implementing `DelegatedContextVerifierPort`) independently verifies (1) the gateway identity against `samba.gateway.trusted-gateways` (`UNAUTHENTICATED` on failure) and (2) the per-subject cryptographic proof (`PERMISSION_DENIED` on failure), constructing `AuthenticatedIdentity` with `IdentityProvenance.DELEGATED_GATEWAY` and `CallerType.SERVICE_GATEWAY` actor.
   - Gateway credentials alone cannot forge or impersonate arbitrary users.
4. **Native C11 Samba VFS Bridge (`native/samba-vfs-magrathea/`)**:
   - Implements path normalization/traversal rejection, bounded read/write limits, cancellation fail-closed checks, RFC 2104 HMAC-SHA256 delegation signing (byte-for-byte identical to Java `HmacDelegatedContextVerifier`), and VFS callback table (`vfs_magrathea.c`).
   - Compiled and verified with `clang -std=c11 -Wall -Wextra -Werror -fsanitize=address,undefined` with zero sanitizer errors or leaks.
   - Packaging and loading an in-process `.so` against Samba 4.25.1 internal source-tree headers (`source3/include/vfs.h` / `SMB_VFS_INTERFACE_VERSION`) plus real Windows/SMB client execution remain explicitly tracked as an external packaging gate until Samba source-tree headers and Windows/SMB test clients are provisioned.

## Consequences

- S3 SigV4, WebDAV, and the Samba VFS gRPC gateway converge on the exact same durable storage, lock table, and policy engine with 3-way byte/metadata/denial parity.
- Native C memory safety and cross-language delegation cryptography are verified continuously under Clang ASan/UBSan while keeping the `smbd` source-tree `.so` and Windows SMB client gate strictly honest.
