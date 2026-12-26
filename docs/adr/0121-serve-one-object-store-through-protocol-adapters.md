# ADR 0121 — Serve one Object Store through protocol adapters

## Status

Accepted product boundary from P00 decisions D05–D08. Delivery is planned.

## Decision

S3 HTTP, WebDAV and Samba reach a single Object Store application boundary
and share bucket/object authority and policy decisions. Storage Engine remains
an internal bounded context behind its existing ACL. Admin handles system
configuration and operation.

Samba uses a native C/C++ VFS module and a dedicated, versioned gRPC gateway.
Authenticate the gateway and validate the user's delegated identity separately.
The cluster gRPC adapter retains its existing peer-only purpose and trust.
Basic authentication is available on appropriate protected HTTP listeners.
Kerberos supports compatible Windows clients. Native protocol authentication
and application authorization retain their respective responsibilities.

## Consequences

G04 moves reusable authorization to the application boundary and preserves S3
SigV4, payload semantics and XML errors. G10 defines WebDAV mapping, constraints
and compatibility. G11 defines the separate Samba protocol, ABI and trust
boundary. Both gates exercise real clients and cross-ingress byte, metadata
and authorization equivalence. G09 retains consensus-authoritative membership
and cluster-data operation acceptance. G27 qualifies the integrated deployment.
