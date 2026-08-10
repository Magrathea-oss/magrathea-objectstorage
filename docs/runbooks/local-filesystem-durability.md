# Local filesystem durability operations

ADR 0070 applies to the single-node `storage-engine` profile. It does not describe Ratis or
cluster replica durability.

## Required storage contract

The filesystem behind `storage.engine.filesystem.root` must run on Linux and support:

- same-directory `StandardCopyOption.ATOMIC_MOVE`;
- file `FileChannel.force(true)`;
- opening and forcing directories through a read-only `FileChannel`;
- storage/controller cache settings that honor those operations.

Magrathea does not fall back to a non-atomic move or ignore a failed directory force on this
path. Validate these primitives on the exact filesystem, mount, container volume, virtual block
device, and host used for deployment. Ordinary process restart is not a power-loss test.

## Publication order

For an acknowledged local PutObject, the relevant order is:

1. stream and force the unpublished payload;
2. re-read its SHA-256 and compare it with the incoming-stream digest;
3. force checksum metadata;
4. atomically publish checksum then payload and force their parent;
5. force and atomically publish the manifest, then force its parent;
6. force and atomically replace the latest S3 reference, then force its parent;
7. commit logical capacity in process; durable latest references reconstruct exact usage after restart.

Supporting authoritative JSON metadata, capacity quota/rejection records, and multipart part
bodies use the same file/rename/directory ordering. ADRs 0071–0072 keep successful
reserve/resize/commit/release process-local; quota and rejection records remain strictly
published. Under ADR 0075, routine background reclamation uses the obsolete manifest as its
restart record: it directory-forces payload/checksum deletion before directory-forcing manifest
deletion. Only legacy retirements have a durable pending marker.

ADR 0076 preserves every parent-directory durability boundary while coalescing overlapping callers.
A caller registers only after its atomic rename or deletion; callers already registered share one
force generation, arrivals during that force wait for the next, and any generation failure remains
commit-uncertain for every member. The coordinator has no executor, retains at most 1,024 waiters
per directory, and removes idle directory gates. It is not permission to skip or defer a force.

ADR 0077 stops creating `metadata/objects/<object>/<version>.json`: immutable manifests already
carry object/version identity and S3 latest references own key visibility/restart. Historical files
in that directory are non-authoritative residue, but do not delete them manually until a separate
migration/maintenance procedure is validated. Dedup content-address entries remain authoritative
for their optimization scope.

## Background obsolete-generation retirement

ADR 0073 allows overwrite/delete acknowledgement after latest-reference and logical-capacity
commit; it does not wait for physical byte deletion. Four `storage-artifact-retirer-*` workers
share a finite queue, default 256 (`STORAGE_ENGINE_FILESYSTEM_RETIREMENT_THREADS` /
`STORAGE_ENGINE_FILESYSTEM_RETIREMENT_QUEUE_CAPACITY`). A prepared
or active read lease defers deletion. Queue rejection is recovered from durable manifests only
when no PutObject publication is active, and restart resumes legacy markers plus every unmarked
manifest absent from latest-reference liveness before serving requests. Routine retirements create
no new pending marker, avoiding one marker file force and two marker-directory forces per obsolete
generation without changing any foreground publication barrier.

Temporary physical amplification is therefore expected. Do not manually remove manifests,
whole-object payloads, checksum files, or pending markers. On graceful shutdown accepted work
drains for up to 30 seconds; anything remaining is restart-recoverable. A clean performance run
must report the post-phase time to exact reference/manifest/payload convergence and zero pending
markers separately from measured request phases.

## Commit-uncertain response

A failure before atomic replacement is an ordinary failed commit. A directory-force failure
after replacement may leave the new authoritative reference visible. Magrathea then:

- re-reads the exact latest reference under the per-key/lifecycle lock;
- reconciles live-manifest reachability;
- reconciles logical capacity when the replacement/delete is visible;
- preserves both payload generations and any pending reclamation marker; and
- returns S3 HTTP 500 `InternalError` without exposing a filesystem path.

Treat this response as retryable. Retry the identical idempotent operation through the S3 API;
do not manually delete payload, manifest, reference, or GC-marker files. Inspect logs and run the
normal restart/recovery validation before taking destructive action.

## Validation status

`REQ-FS-007` is `implemented-not-e2e-validated`. Static ordering, real-filesystem mechanism,
post-move failure reconciliation, process restart, WebTestClient, and AWS CLI regressions pass.
The first clean post-change no-EC packet also passes with zero request/integrity failures; its
uniformly lower PUT observations are characterization, not authority to weaken the protocol.
A controlled dm-flakey, VM power-cut, or equivalent storage-cache rehearsal is still required
before claiming end-to-end power-loss durability.
