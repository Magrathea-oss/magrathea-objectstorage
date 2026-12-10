# Cluster multipart expiry: three narrow Reactor corrections

## Implemented scope

- `ClusterMultipartPartReclaimStore`: emit `CleanupPage` lazily after traversal, instead of mapping an empty `Mono<Void>`.
- `ClusterMultipartExpiryTask`: release `scanActive` through eager `Mono.using` cleanup before downstream completion/error notification.
- `SystemHealthMaintenanceConfig`: sample provider status with `Mono.fromSupplier` after cycle completion instead of evaluating `thenReturn` eagerly.

The shared REQ-CLUSTER-057 Ability Rule was refreshed before production edits. Five existing undefined step expressions were corrected with quoted string arguments and numeric integer syntax. No assertion was weakened. Debug output was removed after a successful run, followed by another successful run.

## Observed validation

Validation host: `192.168.5.157`; no local backend test execution.

Final exact-source validation snapshot: `abf638e236ddc857eae29be999efdb37b9aec697` (Git commit-tree snapshot, not a branch delivery commit).

Final `git archive` gzip SHA-256, verified on both hosts:

```text
1966ca794f05a1499b8cc47d41173ced47599ef1f4175a8647e4796ab952546b
```

```sh
mvn -q -P ep10-cluster-tests -pl bootstrap-application -am test \
  -Dexec.skip=true -Dmaven.antrun.skip=true \
  -Dtest=ClusterMultipartExpiryPageCucumberTest \
  -Dsurefire.failIfNoSpecifiedTests=false
```

| Run | Observed result |
| --- | --- |
| First corrective snapshot | Maven exit 1: five undefined Gherkin steps, after the active-scan assertion passed |
| Step syntax corrected, debug retained | `REMOTE_MAVEN_EXIT=0` |
| Final snapshot, debug removed | `REMOTE_MAVEN_EXIT=0`; one selected scenario, all 22 steps passed |

The component uses real three-voter Ratis state and in-memory object repositories. It is not separate-process S3 acceptance. The host used a frontend placeholder with frontend execution skipped; no UI validation is claimed.

Retained archives, revision identities, logs and final Cucumber JSON:
`/home/paperboy/workspace/.tmp/objectstorage-expiry-three-fixes/`.
This report contains no private keys, certificates or signed proofs.

## Open scope and status at this report's snapshot

The existing runner exercises the provider and reclaim store, not the system-health wrapper. The wrapper timing change compiled; dedicated semantic validation remains pending. Typed cycle outcomes, shared deletion budgets, failure-versus-absence accounting, truthful continuation and bounded/resumable record examination remain open. No broad regression or real-process WebTestClient/AWS CLI pass is claimed.

At this report's snapshot, RX-01 and REQ-CLUSTER-057 remained partial; these component results alone did not promote EP-10 support status. Generated documentation assets are not included; canonical Docker-driven regeneration remains the packaging path.

**Superseding status (2026-10-21):** the full shared REQ-CLUSTER-057 Business Need subsequently passed the WebTestClient and AWS CLI real-process recovery workflows, including leader/target restart and exact 15-replica convergence. See the current [test report](../test-report.md); the historical result above remains component-only evidence.
