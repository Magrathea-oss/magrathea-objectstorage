# RX-00 inventory baseline — observed evidence

Historical receipt for the first tooling increment. Its hashes/results refer to the retained archive,
not the later working tree. See [the follow-up review](rx00-boundary-review.md) for REQ-RX-005/006 and
subsequent source-bound review/tooling changes; no historical result is relabeled as their validation.

**Result: inventory-tool validation GREEN; RX-00 delivery gate PARTIAL.** No production Java, execution
provider, API behavior, native-residual approval or RX-01 implementation changed. Shared requirements
remain `@partial`; no S3/EP-10 support status was promoted. See the [execution-contract catalog](../roadmaps/reactive-execution-budgets.md)
for the reviewed expiry caller chain and six blocking decision families.

## Source identity and validation boundary

- Production revision: `53ccd84cb4e237ce424d985009323ebff3e7e489`.
- Historical candidate baseline: `8f10d691f92e3a11afc97a2e4ba5e3ce6a244a4e`.
- Tested source: that production tree plus the **uncommitted RX-00 tooling/requirements/documentation overlay**;
  not a clean committed revision. Archive SHA-256:
  `233cc06f31edac2a3495f36f940886c198a5769ba2d992a5aa325076a751764f`.
- The archive hash matched before extraction on `192.168.5.157`. Final validation used the separately
  isolated checkout `/home/paperboy/workspace/.tmp/rx00-final-urw21NJi`, one Maven reactor at a time.
  `tar -dzf` comparison after validation exited **0**: validation did not change the archived inputs.
- OpenJDK 21.0.11 (Arch Linux), Maven 3.9.16, Python 3.14.7; Docker server 29.7.2.
  Docker regeneration uses the Java-21 Maven base already used by the project, with Python inside the
  named Dockerfile stage. Host and Docker regeneration agree byte-for-byte for the tracked reports.
- This report and the [machine-readable receipt](rx00-inventory-baseline.json) were written **after** the
  validated archive and are not included in its hash. At that receipt's creation, no tool, feature,
  CI, Docker or production input had changed after that archive. Later changes belong to the separate
  follow-up receipt, not this first result.

This is source/contract validation on `.157`, not a backend workload, performance run, deployment,
publication, maintenance operation or restart. No local backend test was run for this increment.

## Inventory outcome

The JDK AST pass covers **659 production Java files in 16 modules**, all **125 frozen initial candidates**,
all **145 file-ledger anchors**, **12,504 syntax scopes** and **34,406 outbound syntax events**.
The scopes include 4,099 methods, 736 constructors, 4,719 fields, 1,699 lambdas and 1,251 types.
Production has no explicit initializer block in this snapshot; the disposable fixture validates that
case separately. Anonymous callbacks retain their own type/method scope, including the enclosing
argument operator. Implicit generated bodies remain a review obligation, not fabricated source scopes.

The exported inventory retains all 52 `boundedElastic` invocation sites and both explicit `subscribe`
sites. Broader categories also find calls outside the original ledger: this is review expansion, not a
new defect count. For example, six syntax calls named `block` include domain methods, not six Reactor
waits. No category or absence of a category certifies execution placement, purity or boundedness.

Zero initial candidates lack **review ownership**. Zero scopes are automatically runtime-validated.
Each other production file has RX-00/RX-12 ownership; that assignment is not a reviewed remediation-wave
disposition. All exact caller/profile/terminal contexts, library resources and missing numerical vectors
must still be reconciled. The v1 generator intentionally fails on disappearance of an initial path;
verified removal requires an explicit requirement/ledger/schema reconciliation, not deleting its frozen
baseline entry or bypassing the check.

## Commands and observed outcomes

All commands below ran in the final isolated checkout unless noted otherwise.

```bash
mvn -B --no-transfer-progress -pl s3-reactive-api-adapter -am \
  -Dtest=ReactiveExecutionInventoryCucumberTest,S3ApiSemanticCoverageReportSpecsCucumberTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

**Exit 0**, all 16 selected reactor projects successful:

- `ReactiveExecutionInventoryCucumberTest`: **4 scenarios, 34 passed steps**, zero failed/skipped steps.
- `S3ApiSemanticCoverageReportSpecsCucumberTest`: **1 scenario, 6 passed steps**, zero failed/skipped steps.

The shared `REQ-RX-001..004` feature was written before the generator and glue. Development validation
first exposed missing Spring glue isolation; the runner now explicitly uses Cucumber's default object
factory because this tooling contract needs no Spring backend. A subsequent **negative control** with
only the generator withheld failed all four scenarios at their inventory action, rather than failing
suite loading. A production-scope assertion also incorrectly required an explicit initializer block
that does not exist in production; that assertion was moved to the fixture containing the block. Final
archive results above supersede those development failures. The negative control is not represented as
an untouched historical-revision acceptance run or a runtime regression.

| Check | Actual outcome |
|---|---|
| `docker build --target documentation-source-export --output type=local,dest=target/rx00-doc-export .` | Exit 0; deterministic source reports plus full inventory JSON exported. Not the full frontend/backend image build. |
| `cmp` exported summary/appendix/API report against tracked copies | Exit 0 for all three documents |
| `python3 scripts/generate-reactive-method-inventory.py --check` | Exit 0; explicitly prints `RX-00 PARTIAL; next-wave readiness=false` |
| `python3 scripts/generate-gherkin-requirements-appendix.py --check` | Exit 0; **794 scenario definitions from 40 shared feature files** |
| `python3 scripts/generate-s3-api-coverage.py --check` | Exit 0; API operation/support counts unchanged |
| `bash scripts/check-source-hygiene.sh` | Exit 0 |
| `bash scripts/check-module-layering.sh` | Exit 0 |
| `docker run --rm --user "$(id -u):$(id -g)" -v "$PWD:/repo:ro" -w /repo rhysd/actionlint:1.7.7 .github/workflows/*.yml` | Exit 0 |
| `git diff --check` in the local Git checkout | Exit 0 |

Actionlint's default project discovery initially exited 3 because an archive has no `.git` directory.
Explicit filenames then exposed the image user's inability to read the preserved `release.yml` mode.
Running as the archive owner with explicit filenames passed; source permissions and workflow semantics
were not changed to hide those invocation failures. Hosted CI itself was not run.

Docker regeneration repaired the previously stale Gherkin appendix and API report without host-built
bootstrap static assets. S3 matrix inference rules were not changed: the regenerated `DeleteObject` row
also cites the audit-prefix Ability through lexical operation matching. That reference is **not accepted
here as independent deletion compatibility evidence**. Freshness and the report regression do not rerun
S3 semantics or broaden the existing 24-operation validated inventory.

## Retained artifacts and non-claims

Exact SHA-256 values are in the [receipt](rx00-inventory-baseline.json). Raw logs, exit files and Cucumber
JSON are retained at `target/rx00-evidence/` in the isolated checkout and copied to
`/home/paperboy/workspace/.tmp/objectstorage-rx00-53ccd84c/final-evidence/`. The verified input archive is
`/home/paperboy/workspace/.tmp/objectstorage-rx00-53ccd84c/validation-final.tar.gz`.
The full 25-MB-class `execution-inventory.json` stays in `target/rx00-doc-export/`, not Git/static assets.
Those workspace locations are run-local, not claims of a published durable evidence service; the tracked
receipt and deterministic source inputs provide the portable record and reproduction instructions.

Not run: full root Maven test/verify, full frontend packaging, full runtime image/package validation,
WebTestClient/AWS CLI S3 runtime acceptance, isolated HA3 failure/recovery, profiling, performance or
publication. The earlier narrow multipart-expiry GREEN remains historical evidence, not a new RX-01 pass.

The next gate remains blocked by **RXD-001..006**: native residual policy, exact context review, expiry
accounting/time/terminal ownership, bounded authoritative multipart enumeration, library/lifecycle
budgets, and the remaining per-boundary numerical vectors. Tooling success cannot approve these decisions.
`PLAN.md` and unrelated untracked work were left untouched; existing user holds remain in force.
