# RX-00 design approval and lifecycle review — observed evidence

**Design decisions accepted; tooling/regression validation GREEN; RX-00 remains PARTIAL.**
RX-01 is neither authorized nor started. The [JSON receipt](rx00-design-approval-review.json) records
exact inputs, results, hashes, failures and exclusions. Earlier [request-budget evidence](rx00-request-budget-review.md)
remains evidence for its own historical archive, not this later approval or source review.

## Approval and delivered outcome

The user answered `ok` to the explicit request to approve ADR 0106's individually evidenced Linux/JDK
residual policy and ADR 0105 with PROP-EXPIRY as design contracts, while retaining technical review
obligations and not starting RX-01. [RXA-001](../roadmaps/reactive-execution-design-approval.json)
records that scope and guards the accepted ADRs, decision records and exact envelope against stale reuse.
It is an auditable repository record, **not cryptographic authentication** of a conversation or protection
against someone editing the record itself; changes still need human review.

- **RXD-001/003/004:** accepted design decisions. No individual native call site is approved.
- **RXD-002/005/006:** still open. Approval does not substitute for caller/profile/terminal review,
  selected-profile/library lifecycle evidence or justified per-provider budgets.
- Shared **REQ-RX-009/010** were written before approval-validator integration. They accept the recorded
  decision without promoting runtime and reject nine widening/staleness cases. REQ-RX-007 was also refreshed
  before adding signed-time numeric evidence and its text/byte/post-allocation assertion.

The [lifecycle review](../roadmaps/reactive-execution-lifecycle-review.md) adds **7 groups / 491 unique
scopes**, bringing coverage to **26 groups / 797 exact scopes**. Targeted scopes span **47 Java files**;
**72 total Java/POM files are guarded, including targets**. **111 of 145 ledger files lack targeted scope
reviews**, and **11707 syntax scopes** lack attached manual reviews. Supporting guards are not targeted
reviews; scope counts include fields/types, not a defect count. All 12504 runtime contexts remain pending.

The new source review covers Ratis eager encoding versus RPC/close, one-voter versus compatibility
lifecycle, persisted UUID, control TLS/reflection, signed-time crypto/allocation, and the complete calendar,
budget and task-composition sources. It distinguishes finite pure bookkeeping from monitor contention,
post-result accounting from pre-effect reservation, and cancellation from actual termination.
**39 numeric observations** are source-bound, not measured memory or universal execution limits.
The approved expiry values were not relaxed. No runtime source, production behavior or support status changed.

## Final tested identity

- Production: `53ccd84cb4e237ce424d985009323ebff3e7e489`.
- Historical initial-candidate baseline: `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`.
- Input: **1788-file hash-verified uncommitted overlay**, not a clean Git commit.
- Archive SHA-256: `5aa1701b5125b109342957e6063d5a9e7999d4916527f173afb43483f3ca0fc1`.
- Production manifest: `43ed12af06b9bc4a838ea691ef105553d408aad723ff3cb4a531f11883f59e08`.
- Fresh `.157` checkout: `/home/paperboy/workspace/.tmp/rx00-approval-final-fS3E58Gw`.
- OpenJDK 21.0.11 / Arch Linux, Maven 3.9.16, Python 3.14.7, Docker server 29.7.2.

The remote archive hash matched before extraction; post-validation archive comparison exited 0.
Local included-file hashes still matched at receipt creation. This Markdown and its JSON companion were
written afterward, outside the tested archive. No local backend validation ran; `.161` was not used.

## Final focused validation on `.157`

```bash
mvn -B --no-transfer-progress -Pep10-cluster-tests -pl bootstrap-application -am \
  -Dtest=ReactiveExecutionInventoryCucumberTest,S3ApiSemanticCoverageReportSpecsCucumberTest,MultipartExpiryCucumberTest,ClusterMultipartExpiryPageCucumberTest,SystemHealthCycleBudgetCucumberTest,SystemHealthLifecycleOwnershipCucumberTest,FileS3SecurityAuditSinkAsyncTest,S3CapacityWebFilterWebTest,S3ConnectionTrackerTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dexec.skip=true -Dmaven.antrun.skip=true test
```

**Exit 0; all 18 selected projects successful.** The exec/Ant skip flags exclude frontend/documentation
packaging hooks; this is not a full packaging or release validation.

| Runner | Scenarios | Passed steps |
|---|---:|---:|
| `ReactiveExecutionInventoryCucumberTest` | 29 | 150 |
| `S3ApiSemanticCoverageReportSpecsCucumberTest` | 1 | 6 |
| `MultipartExpiryCucumberTest` | 1 | 11 |
| `ClusterMultipartExpiryPageCucumberTest` | 1 | 22 |
| `SystemHealthCycleBudgetCucumberTest` | 1 | 13 |
| `SystemHealthLifecycleOwnershipCucumberTest` | 1 | 17 |
| **Total** | **34** | **219** |

Additionally, **7 existing JUnit guards passed**: file-audit async sink 5, capacity filter 1, connection
tracker 1. There were zero failed/error/skipped tests or steps in these selected final results.

Every final gate exited 0: Docker documentation source export; comparison of all three tracked reports;
explicit host inventory generation and full JSON byte comparison with Docker; inventory/Gherkin/API
freshness; source hygiene; module layering; actionlint as archive owner; source archive comparison.
Local `git diff --check` passed. Docker regenerated **800 source scenarios from 40 shared features**.
API report bytes/counts are unchanged: 111 operations, 108 mapped routes, 24 explicitly validated,
87 ineligible for completion claims. No large inventory JSON or bootstrap/static assets are committed.

## Scope of regression evidence

The health budget/lifecycle scenarios run the real coordinator with controlled timer-free providers,
real due instants, reported budget vectors and owned-thread inspection. They do not validate arbitrary
native/Ratis effects, every real provider, full partial-start rollback or universal shutdown termination.
The expiry scenarios use real Ratis networking **inside one JVM per suite**; the bootstrap page scenario
removes logical in-memory parts, not physical replicas through separately isolated S3/Admin applications.
None of these tests closes the newly documented worst-case allocation, monitor or native-effect gaps.

## Development failures and recovery

- Initial development RED: **10 scenarios, 10 failed / 19 passed / 14 skipped steps**, Maven exit 1.
  The old tool rejected the valid accepted-design state and lacked `--approvals`. The nine negative cases
  therefore failed on unsupported-option exit 2, not on their eventual precise mutation diagnostics.
  This is an uncommitted development control, not historical clean-commit acceptance.
- Intermediate GREEN: **29 scenarios / 149 passed steps**, before the added signed-time assertion.
- A pre-final archive (`467d8ee7b4d4cdc5be309f4e2a7f0ea0b909c24e2178e1f414beeb646d6b6264`)
  failed Maven with `JsonNodeException` in the new signed-time step. Glue used nested JSON pointers for
  flat numeric-provenance keys. Only that glue file changed: pointers now use, for example,
  `OBS-TIME-CHALLENGE.text_length`. No numerical contract or production behavior was changed to pass.
  Bootstrap was not reached in that failed reactor; its generation/freshness checks did pass.
- The final fresh archive above supersedes that failed attempt and passes all selected checks.
  Both failed and successful inputs/results are retained. An earlier evidence-copy command used the wrong
  Cucumber filename and failed before GREEN started; the correct original JSON was then preserved.

## Evidence artifacts and remaining work

| Artifact | SHA-256 |
|---|---|
| Full inventory JSON | `7beca427c2c9baa5baa5d5f4c269c636c305b0234b567a18e456d9decf49b522` |
| Compact inventory | `8a3784abf7943b4943bbfc3981081eedc47a62f1bdfb2bb372894f3926d077da` |
| Gherkin appendix | `fbc82d4ee7e985f1d5498ec320a6af8cf85a705c01f7592d35cb1fc6027b29d9` |
| Approval record file | `2097d3973e9b17775aa29f8e7f4e4698aa0fefb06a00b57143e9e55f90722696` |
| Final evidence archive | `c02756eec4b4e4ab5a970e460effb62b6260b4083bd57e8da410eec9508d89ac` |

Other runner/catalog/archive hashes are in the JSON receipt. Canonical catalog digests intentionally differ
from raw file hashes. Evidence is under the remote checkout's `target/rx00-approval-evidence/`, and locally
under `/home/paperboy/workspace/.tmp/objectstorage-rx00-approval-review-53ccd84c/`. That directory retains
per-file manifests and hash-verified final/failed/development/regeneration archives. Full inventory remains
in remote `target/rx00-doc-export/`; a byte-identical Docker copy also refreshes that ignored local directory.
Neither copy is in Git. Workspace artifacts are not a published durable service.

Still not performed: full root test/verify, full frontend/runtime image packaging, hosted CI, shared
live-listener WebTestClient/AWS CLI maximum-envelope or physical-expiry recovery acceptance, complete
remaining caller/library/lifecycle review, new native/crypto/monitor failure reproduction or profiling.
RXD-002/005/006 require more technical work; there is **no RX-00 closure claim** here. No RX-01 work,
deployment, publication, performance run, held-track change, `PLAN.md` update or commit occurred.
