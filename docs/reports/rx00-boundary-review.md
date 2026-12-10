# RX-00 source-bound boundary review — observed evidence

**Historical receipt:** at this review snapshot, tool validation was GREEN, RX-00 remained PARTIAL, and RX-01 had not started. This follow-up adds manually traced source evidence and fail-closed review validation, not production behavior or residual approval. The [machine-readable receipt](rx00-boundary-review.json) retains identities, commands, results and limits.

**Superseding delivery status (2026-10-21):** the shared `REQ-CLUSTER-057` Business Need subsequently passed the full real-process WebTestClient and AWS CLI failure/recovery workflows, including leader/target restart and 15-replica convergence. See the [current test report](../test-report.md). RX-00 remains partial; this delivery does not certify the broader inventory or next-wave readiness.
The [first inventory receipt](rx00-inventory-baseline.md) remains historical evidence for its own archive.

**Source-review addendum (2026-10-24, dirty working tree):** `RXB-S3-CORS` now binds all 51 AST scopes in `S3CorsHandler` plus the three `S3WebSupport.xmlError` overload/delegation scopes used for CORS error responses, including route/filter wiring, single-node and cluster repository profiles, persistence, Vary merging, and terminal paths. The current syntax inventory has 12,945 scopes, 29 manual groups / 939 source-reviewed scopes; 12,006 scopes still lack attached manual review and all runtime contexts remain pending. The source trace finds no handler-owned scheduler, blocking call or detached subscription. `corsHeaders` builds local response headers; actual responses append those and then `addVaryFields` merges/deduplicates the existing Vary values (including `*`) before adding `Origin`. Preflight success and error responses are independently built with all three request cache-key fields. REQ-S3-009-G now validates those Vary fields through both client runners, but no CORS rule/header cardinality budget, runtime resource bound, or cluster CORS configuration behavior is established. This is source review plus narrowly scoped S3 semantic evidence, not RX runtime validation: RX-00 remains partial, RX-01 is not authorized, and no native residual is approved.

## Delivered scope and source findings

- REQ-RX-005/006 were written before catalog integration. The shared Ability now validates exact scope
  binding, Java/POM SHA-256 guards, caller/profile/provider and nine execution/terminal contexts, budget
  references and rejection of stale source, unknown scopes, missing cancellation and missing budget decisions.
- The [review registry](../roadmaps/reactive-execution-reviewed-boundaries.json) binds **100 exact scopes
  in 11 groups**, with **35 distinct supporting Java/POM files**. Inventory coverage remains 659 production
  files / 12504 scopes / 34406 outbound syntax events. Another 12404 scopes have no attached manual review;
  all 12504 remain runtime-context-pending. Zero scopes are automatically runtime-validated or residual-approved.
- The actual expiry deletion chain ends in a logical reference removal and `ObjectDeletionTombstone`,
  not whole-object physical replica deletion. The production `deleteRetired` caller found is EC cleanup.
- The expiry apply branch compares **supplied** activity with signed time; it does not recompute committed
  activity, apply the configured idle age, or reject completed state there. Aggregated upload/part queries,
  discarded outcomes, error-as-absence, missing continuation and cancellation-versus-effect completion remain open.
- Exact constructor/overload/profile review corrected misleading assumptions: foreground multipart uses
  `S3MultipartHandler`; the cluster protected superclass constructor does no filesystem reload; the legacy
  `filesystem-multipart` adapter has full JSON/scan/reset work but no retained upload map or reload method.
- [Library inspection](../roadmaps/reactive-execution-library-defaults.md) covers 57 dependency-family rows
  including test scope and 12 exact source entries. Data gRPC, Ratis's relocated gRPC and HTTP Netty are distinct.
  Ratis's max-32 cached-named factory uses an unbounded queue; the ordinary gRPC cached callback resource is
  different. OpenTelemetry SDK dependencies are test scope, not default production exporter workers.
- Shared REQ-CLUSTER-057 and the accurate health Ability were refreshed **without status promotion**. The
  useful workflow requires committed eligibility, pre-encoding/decoding bounds, per-node shared physical
  charging, fifteen exact expired-upload replica files, young/completed-data safety and actual failure/recovery.
  The mechanism wording and bootstrap step annotation now accurately call its three removals **logical in-memory** removals.
- [ADR 0105](../adr/0105-bounded-cluster-multipart-expiry-and-physical-convergence.md) proposes the complete
  expiry scope, including authoritative pages and physical retirement. [ADR 0106](../adr/0106-explicit-linux-jdk-native-execution-residuals.md)
  proposes an explicit native-residual policy. Both remain **Proposed**, not accepted or implemented.
  ARC42 risk 5 was narrowed and risk 42 records the cross-cutting execution/evidence boundary.

No numerical queue default, Boolean counter, source review or passing inventory scenario closes the
runtime requirement. RXD-001..006 remain open; the [contract/budget catalog](../roadmaps/reactive-execution-budgets.md)
records progress and the exact remaining approvals/reviews rather than fabricating complete bounds.

## Tested identity and environment

Production remains `53ccd84cb4e237ce424d985009323ebff3e7e489`; the 125 historical candidates remain anchored
to `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`. No production `src/main` file or `PLAN.md` changed.

The final **1781-file uncommitted overlay** archive was SHA-verified before extraction on `.157`:

- Archive: `ec966e97cf10cd2bc30b49f13503681287bae857ee17ae2f2978b44fa18636b6`.
- Production manifest: `43ed12af06b9bc4a838ea691ef105553d408aad723ff3cb4a531f11883f59e08`.
- Fresh checkout: `/home/paperboy/workspace/.tmp/rx00-review-final-1m418V98`.
- OpenJDK 21.0.11 / Arch Linux, Maven 3.9.16, Python 3.14.7, Docker server 29.7.2.
- Remote post-validation `tar -dzf` comparison exited 0; local included-file SHA comparison found no drift.

This receipt and its JSON companion were written **after** validation and are not in the tested archive.
At receipt creation, no tool, feature, ADR, catalog, CI, Docker or production input had changed afterward. These are not clean-commit
results, hosted CI output, a deployment or publication. `.161` was not used; no local backend test or
performance workload ran.

## Final focused validation

```bash
mvn -B --no-transfer-progress -Pep10-cluster-tests -pl bootstrap-application -am \
  -Dtest=ReactiveExecutionInventoryCucumberTest,S3ApiSemanticCoverageReportSpecsCucumberTest,MultipartExpiryCucumberTest,ClusterMultipartExpiryPageCucumberTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Dexec.skip=true -Dmaven.antrun.skip=true test
```

**Exit 0, 18 selected projects successful; 12 scenarios / 101 passed steps / zero failed or skipped steps.**

| Runner | Scenarios | Passed steps | What it establishes |
|---|---:|---:|---|
| `ReactiveExecutionInventoryCucumberTest` | 9 | 62 | Existing inventory/fixture/budget gates plus source-bound review validation and four invalid-catalog examples |
| `S3ApiSemanticCoverageReportSpecsCucumberTest` | 1 | 6 | Existing report-status classification contract, not new S3 operation compatibility |
| `MultipartExpiryCucumberTest` | 1 | 11 | Preserved narrow signed/supplied-activity consensus mechanism |
| `ClusterMultipartExpiryPageCucumberTest` | 1 | 22 | Preserved lazy logical page result and scan-guard component behavior; real object service over in-memory repositories |

The EP-10 profile is explicit. These expiry suites use real three-voter component networking **inside
one JVM per suite**, not three isolated application JVMs serving S3/Admin and physical filesystem recovery.
They do not execute the strengthened REQ-CLUSTER-057 Business Need or close its newly documented gaps.

Maven's exec and Ant frontend/documentation hooks were intentionally skipped to validate focused Java
contracts/components without host static-asset regeneration. This is **not** full frontend/backend packaging.
The separate Docker source-document export ran, with these checks all exiting 0:

- `docker build --target documentation-source-export --output type=local,dest=target/rx00-doc-export .`;
- byte comparison of all three exported/tracked documents;
- explicit host inventory generation to `target/rx00-host-generated`, with the full JSON byte-identical
  to Docker's export;
- inventory, Gherkin appendix and API report `--check` gates;
- source hygiene, module layering and actionlint as the archive owner with explicit workflow paths;
- source archive comparison; local `git diff --check` also passed.

Docker regenerated **796 source scenarios from 40 shared feature files**. API support counts did not change:
111 operations, 108 mapped routes, 24 explicitly validated operations and 87 ineligible for a completion
claim. Existing lexical evidence links, including audit-related DeleteObject matching, are not independent
new deletion compatibility evidence. No generated bootstrap/static or large inventory JSON is committed.

## RED, intermediate work and validation limits

Before implementing registry integration, the five selected new examples failed with 5 failed / 10 passed /
13 skipped steps: the positive review was missing and the generator did not yet accept `--reviews`. They
failed at contract actions/assertions, not Cucumber suite loading. This was an uncommitted development
negative control, **not** an untouched historical-commit acceptance run. The intermediate new runner then
passed 9 scenarios / 62 steps; the fresh final archive results above supersede that development state.

Dependency-only `dependency:tree` and `dependency:sources` both exited 0. Earlier combined build attempts
failed because npm was unavailable and then because exec-skipping left no frontend distribution for Ant;
those are not passing build evidence. A supplemental full-JSON `cmp` initially exited 2 because `--check`
does not emit that large file. Explicit host generation and the subsequent actual comparison both passed;
the missing-input diagnostic is retained, not relabeled as a byte difference or a successful first attempt.

The data `grpc-netty-shaded` source JAR lacked the requested transport entries. Its embedded transport,
DNS/native TLS, logging, optional SDK/exporter composition and full constructor/drain paths are not closed.
No stronger runtime memory, queue, resource termination or filesystem-latency claim follows from source.

Not run: full root test/verify, complete frontend/runtime image packaging, hosted CI, the refreshed shared
WebTestClient/AWS CLI isolated-node workflow, production physical reclaim, profiling/performance, deployment,
publication or destructive maintenance. Existing PARANOID, schema-4/inverse-history, DEDUP and transform
performance holds remain effective. Unrelated untracked work was preserved; changes remain uncommitted.

## Portable and run-local evidence

| Artifact | SHA-256 |
|---|---|
| Full inventory JSON | `08af53f13510746cc92dbe4803cbfaeac61e501f599ad012cf2378a421be91a6` |
| Compact inventory summary | `33a9a810ae0efd15bdf2e6d252d9af54bf2b894d07e300f995bb6e494d0c4d9d` |
| Gherkin ARC42 appendix | `07890bbe7b2b745a7f075a95a7bf928cc2e2f3da8db9b45328485f37b953ed4b` |
| API report | `733a774184e783bfea75bbb057dc4f9f5373f0ce73c8decd1bf746619eac8a28` |
| Manual registry file | `a6e4653ef638bb72c9afa030ad1de85ed8d7b3aa537bb890479e29bce6e2af6f` |
| Library source receipt | `1a92d8973b1fdca062685a45e7e8e8ea609ef0b715b59cc60b400c851cb1c35b` |

The inventory's `reviews_sha256` hashes canonical JSON; it intentionally differs from the raw registry
file hash above. Runner hashes and both evidence-archive hashes are in the machine-readable receipt.

Remote final evidence is under the checkout's `target/rx00-review-evidence/`; local evidence is
`/home/paperboy/workspace/.tmp/objectstorage-rx00-review-53ccd84c/final-evidence/`. That parent also retains
the final input archive, per-file manifest, hash-verified final/development evidence archives and the
library source entries. All twelve archived library entry digests were checked against their manifest.
Large JSON stays in the remote `target/rx00-doc-export/`; workspace archives are run-local, not a durable
published service. Repository source catalogs, deterministic tools and these receipts form the portable record.
