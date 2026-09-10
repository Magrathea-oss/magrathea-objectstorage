# RX-00 request-budget review — observed evidence

Historical receipt for the archive below. Later [design approval and lifecycle review](rx00-design-approval-review.md)
change decision states and catalog coverage; the results here do not certify those later inputs.

**Tool validation GREEN; RX-00 remains PARTIAL. RX-01 is not started.** The [machine-readable receipt](rx00-request-budget-review.json)
records exact inputs, outputs, runner counts and exclusions. This is a continuation of the [cluster/library
review](rx00-boundary-review.md), not a replacement or relabeling of its historical archive results.

## Delivered outcome

The [request/audit review](../roadmaps/reactive-execution-request-budgets.md) traces admission, authentication
fallback/replay, SSE, payload crypto, mandatory audit, in-memory/legacy fallback and shared filesystem AIO.
It adds **8 groups / 206 exact scopes**: the checked registry now has **19 groups / 306 scopes**, guarded
by **55 Java/POM files**. Syntax coverage remains 659 files / 12504 scopes / 34406 outbound events.
The other 12198 scopes lack an attached manual review; all 12504 remain runtime-context-pending.

REQ-RX-007/008 were written before numeric-validator implementation. The tool now checks **26 numerical
observations** against unique cited source literals, restricted integer expressions and explicit units.
Two checked products yield a **4-GiB PUT input allowance** and **1-GiB part input allowance**, not measured
heap or retained-byte bounds. Worker counts cannot substitute for request slots. Source-expression/unit
mismatches, unknown factors, incorrect arithmetic and promoted runtime-bound claims fail closed.

The source review preserves important distinctions rather than granting more capacity:

- Request permits and body ceilings do not reserve aggregate memory or bound POST metadata/GET responses.
- Exact-hash UploadPart can enter full-body fallback; count-only streaming cannot undo buffering or split
  the full SSE object buffer. Query selection differs between the exact verifier and SSE and needs semantic validation.
- File audit admits one active plus 1024 queued events without an append byte ceiling. Its continued
  admitted work after subscriber cancellation is **intentional ADR 0092 behavior**, not permission to
  discard mandatory audit to match request concurrency.
- The integrity observer's 65536-byte record buffer is not writer admission. Blank/null audit-path
  composition can select unbounded CopyOnWriteArrayList history; comments do not make it test-only.
- Shared AIO 16/256 and reader 4/128 remain count budgets, not byte/fairness/actual-drain contracts.

No production Java, runtime behavior, API support status, native residual or held track changed. No new
pool or generic numerical envelope was approved. ADRs 0105/0106 remain **Proposed** and RXD-001..006 remain open.

## Final tested identity

- Production: `53ccd84cb4e237ce424d985009323ebff3e7e489`.
- Historical 125-candidate baseline: `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`.
- Input: **1784-file uncommitted overlay**, not a clean Git commit.
- Archive SHA-256: `b7b7fd19185e77f553557977029715314324428718f040b03746b7e465308991`.
- Production manifest: `43ed12af06b9bc4a838ea691ef105553d408aad723ff3cb4a531f11883f59e08`.
- Fresh `.157` checkout: `/home/paperboy/workspace/.tmp/rx00-sizing-final-XfDFNTWC`.
- OpenJDK 21.0.11 / Arch Linux, Maven 3.9.16, Python 3.14.7, Docker server 29.7.2.

The archive hash matched before extraction. Post-validation archive comparison exited 0, and local
included-file hashes showed no drift. This receipt and its JSON companion were written afterward and
are outside that archive. At receipt creation the tested tool/feature/catalog/document inputs still
matched it. No local backend test ran; `.161` was not used. `PLAN.md` and production `src/main` are unchanged.

## Focused validation on `.157`

```bash
mvn -B --no-transfer-progress -pl s3-reactive-api-adapter -am \
  -Dtest=ReactiveExecutionInventoryCucumberTest,S3ApiSemanticCoverageReportSpecsCucumberTest,FileS3SecurityAuditSinkAsyncTest,S3CapacityWebFilterWebTest,S3ConnectionTrackerTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

**Exit 0; all 16 selected projects successful.**

| Runner | Observed result |
|---|---|
| `ReactiveExecutionInventoryCucumberTest` | 19 scenarios / 106 passed steps |
| `S3ApiSemanticCoverageReportSpecsCucumberTest` | 1 scenario / 6 passed steps |
| Existing `FileS3SecurityAuditSinkAsyncTest` | 5 tests passed |
| Existing `S3CapacityWebFilterWebTest` | 1 test passed |
| Existing `S3ConnectionTrackerTest` | 1 test passed |

Totals: **20 Cucumber scenarios / 112 passed steps**, plus **7 existing JUnit regressions**; zero failures,
errors or skipped tests/steps in the selected results. Existing component checks supplement the source
review; they do not reproduce every newly documented failure or prove a maximum-envelope memory bound.

All final gates exited 0: Docker `documentation-source-export`; byte comparison of its three tracked
reports; explicit host inventory generation and full JSON byte comparison with Docker; inventory/Gherkin/API
freshness; source hygiene; module layering; actionlint as the archive owner; source archive comparison.
Local `git diff --check` passed. Docker regenerated **798 source scenarios from 40 shared feature files**.
API counts and report bytes are unchanged: 111 operations, 108 mapped routes, 24 explicitly validated
operations, 87 ineligible for completion claims. No large JSON or generated bootstrap/static assets are committed.

## Development controls and limitations

Before integration, the initial eight selected new examples produced 8 failed / 16 passed / 12 skipped
steps: numeric provenance was absent and seven invalid sizing catalogs incorrectly returned success.
This was a meaningful uncommitted development RED control, not untouched historical-commit acceptance.
An intermediate full runner passed 18 scenarios / 102 steps. The equal-worker substitution and discarded
Duration-conversion examples were added after the initial RED selection; final validation includes both.

A later Docker attempt exited 1 with `OBS-GRPC-LIMITS.declared_frame_queue: unsupported duration binding`:
an overbroad check mistook another constructor argument's Duration for the queue's numeric expression.
The corrected check binds the **specific expression** inside a Duration call. The final fresh archive,
19-scenario runner, host/Docker byte identity and freshness gates all pass; the failed build log is retained.

RefactorKit class references succeeded, but no compiler-resolved dispatch/profile/thread graph is claimed.
Numeric validation is source-text provenance with a restricted decimal/product grammar, not general Java
constant evaluation or production field enforcement. No sampled memory, latency, leakage, native termination
or deployment sizing result was produced.

Not run: full root test/verify, full frontend/runtime image packaging, hosted CI, shared live-listener
WebTestClient/AWS CLI acceptance, new request/audit/crypto fault or leak reproduction, isolated HA3/physical
expiry recovery, profiling, performance, deployment or publication. Existing expiry results belong to the
prior receipt, not this run. PARANOID, schema-4/inverse-history, DEDUP and transform-performance holds remain;
unrelated work is preserved and all changes remain uncommitted.

## Evidence artifacts

| Artifact | SHA-256 |
|---|---|
| Full inventory JSON | `ac44ff27b5559aab35947da1eead02450afc8b461adc5154f320c29d5afe6ed9` |
| Compact inventory | `74e9c47ebef131d9183b162928ba03e2f303de44261adbd9d52eb740d893948e` |
| Gherkin appendix | `23f0efc9380ee22be66ef249fc2b655dbaa4712121151f403554667b7f9bc0e1` |
| API report | `733a774184e783bfea75bbb057dc4f9f5373f0ce73c8decd1bf746619eac8a28` |
| Manual registry file | `beb9fd6ca688af81bde55d2ed14cb84a65b318517bdc9fd0a216bac6cc2c6e78` |
| Contract catalog file | `bb13d1f95a4d74d551509d03b19ce1c1f7e4acdeb8483a8130aa9c0ac338f5b3` |

Canonical catalog digests in the generated summary intentionally differ from raw file hashes above.
Runner and evidence-archive hashes are in the JSON receipt. Run-local evidence is under the remote
checkout's `target/rx00-sizing-evidence/` and locally under
`/home/paperboy/workspace/.tmp/objectstorage-rx00-request-review-53ccd84c/final-evidence/`.
That parent retains the final input/per-file manifest and hash-verified final/development/regeneration
archives. Full inventory stays in remote `target/rx00-doc-export/`. These are workspace artifacts, not a
published durable service; repository sources, deterministic tools and receipts provide the portable record.
