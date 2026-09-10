# Shared multipart-store bootstrap wiring correction

**Scope:** the user-authorized correction of duplicate Spring bean candidates, not RX-01 implementation.
RX-00 and the wider packaged HA requirements remain partial. The [pre-fix baseline](rx00-runtime-resource-baseline.md)
and its failing artifacts remain historical evidence, not overwritten GREEN results.

## Correction and requirement

`SystemHealthMaintenanceConfig` now creates `ClusterMultipartPartReclaimStore` through one
`@Bean(name = {"clusterMultipartPartReclaimStore", "clusterS3MultipartPartStore"})` declaration.
The redundant forwarding `@Bean` factory is removed. Both historical bean names remain usable;
one is an alias, not a second candidate. No `@Primary`, consumer qualifier, extra store, test bean,
profile exclusion, scheduler, native execution change or expiry-policy change is introduced.

The subclass was already assignable to `S3MultipartPartStore`. The S3 handler and calendar expiry
provider must receive that same instance, rather than independent stores with diverging lifecycle
or multipart state. This is a maintainer-facing composition contract with documentation value;
it belongs in the shared Cucumber Ability, not a new standalone JUnit assertion.

Before the production change, REQ-RX-011 in `specs/reactive-runtime-resources.feature` was refreshed
with the one-definition/alias/shared-instance requirement. Its observer checks existing singleton
identity, candidate names and alias metadata without initializing replacement beans. REQ-RX-013
additionally exercises ordinary `java -jar` launches with no diagnostic class or Maven test classpath.
It reuses the real S3/Admin workload and requests SIGTERM; process exit is not universal resource drain.
REQ-RX-012 retains the occupied-Admin-port failure case. The shared feature remains `@partial` for
its wider resource-review scope, not an HA or capacity certificate.

Only one production Java file changes. Its SHA-256 changes from
`f089c1dfbc13f262c38d860c44dd670253ce74dd6196838f2ce6952a81c30f2f` to
`1fe28b712fae1e43d6d7231b5063d0bd29979541001c80973ecf29f5cbba3eca`.
The source-review registry updates five guards and mechanically relocates the affected UTF-16 scope
identities; the removed forwarding method loses its two review memberships, not two distinct scopes.
Current totals are 12503 syntax scopes / 796 reviewed unique scopes / 26 groups / 47 targeted files.
No unrelated reviewed body, approved envelope or native-residual status is changed.

## Development RED/GREEN evidence

Validation runs on `192.168.5.157`, not the local development host. The requirements-first RED archive
has 1797 files and SHA-256 `15d9b92bba604c96b522a5143505b3100511e9dc3bbe84469efd208f66ffd5b8`.
It uses the recorded defective Docker JAR
`2cab006517aea5e0b13372292c0cccf5402f1f6787b8f6b5411a6b4fbbb28679`:

- Initial refreshed requirement: 2 scenarios pass, cluster startup fails; 18 passed / 1 failed /
  7 skipped steps, Maven exit 1.
- After adding the ordinary-launcher requirement, the same old artifact fails both cluster launch
  modes: 20 passed / 2 failed / 11 skipped steps, Maven exit 1. The failed processes report duplicate
  part-store candidates; the normal single-node and deliberate Admin-bind failure still pass.

The development implementation archive is SHA-256
`232247b7638a3492b1245000143520185ec1a4dc1175a2f2981d83fad74bed73`.
Docker documentation export and complete `builder` packaging pass. The first post-fix cluster run
already starts A/B/C, proves the shared store, and reads exact bytes, but exposes an observer gap:
concrete `OpenSslClientContext`/`OpenSslServerContext` names do not contain the contiguous string
`SslContext`. The observer now recognizes the actual SSL-context superclass and follows the existing
protocol-negotiator factory's typed SSL-context fields. No third-party code or TLS configuration changes.
An intermediate optional JSON-field access also failed and was corrected without relaxing assertions.
Both failed Cucumber outputs are retained.

The corrected development suite passes **4 scenarios / 33 steps**, including both cluster launch
modes, one single-node resource sample and the Admin-bind failure. It uses distinct roots and real
control/data mTLS. A deterministic 8192-byte `fixtures/resources-8k.bin` is written through S3 to
`rx00-resource-baseline`; every live node returns exact SHA-256/length/content type/ETag. Admin health
checks API/catalog liveness, not quorum readiness. The calendar remains enabled on the diagnostic
annual schedule; maintenance behavior is not exercised. Ordinary launchers request SIGTERM and must
exit without fallback termination or a remaining live validation process.

## Final validation

A fresh 1798-file archive, SHA-256
`faeaae7023978642703ee0a6f2e14bdb7895dcf4397361244cdbb46d436ae7ec`, was extracted into
`/home/paperboy/workspace/.tmp/multipart-bean-final-4KjAnSGl` on `.157`. Archive comparison passed
before and after validation. The Docker builder image is
`sha256:36d6dbc63bd6e7723137d670c92fa66641f090a6f8f256c7825b2fb162a6db7f`; the packaged JAR is
SHA-256 `8307e26ac734bddc6cbdd1a87dc1b8b328baea34eff0b14a24c320a9e9650294`.

| Final gate | Observed result |
|---|---|
| Complete Docker `builder` packaging and documentation export | Exit 0 |
| Source hygiene, module layering, Python syntax and actionlint | Exit 0 |
| All three report freshness checks and Docker/host inventory byte comparisons | Exit 0 |
| Existing focused regressions, 18-project reactor | 34 Cucumber scenarios / 219 passed steps; 7 JUnit tests passed; exit 0 |
| Packaged resource and ordinary-launcher suite, 16-project reactor | 4 Cucumber scenarios / 33 passed steps; exit 0 |
| Validation driver and post-run input comparison | Exit 0 |

Thus **38 selected Cucumber scenarios / 252 steps plus 7 JUnit tests pass**, with no selected scenario
failure or skipped step. Surefire reports 529 discovered tests, 484 unselected examples skipped by the
older filtered launchers, and 45 executed with zero failures/errors. This is not a full-root test run.

All three observed cluster JVMs report one canonical `clusterMultipartPartReclaimStore` candidate,
exactly the `clusterS3MultipartPartStore` alias, no second definition, no primary selection, and the
same instance in the S3 handler and expiry provider. The three additional ordinary JAR processes
return the exact S3 bytes and Admin liveness, then exit 143 following requested SIGTERM. Every one
of the eight application JVMs exits without fallback cleanup and is no longer alive at the final
harness check; the deliberate Admin-bind failure remains separately identified as failed startup.
No universal native/scheduler drain follows from those observations.

Sanitized evidence is retained beneath
`/home/paperboy/workspace/.tmp/objectstorage-multipart-bean-fix-53ccd84c/`:

| Archive | SHA-256 |
|---|---|
| `multipart-bean-red-evidence.tar.gz` | `d22e1e527604ed3bfdc06b07c61459cab893b91b00fa327c4b9c803f2bb3ea04` |
| `multipart-bean-green-evidence.tar.gz` | `9cd37358a5d74b007d19723f4cb719d4f4e8e593ef01e2bd2ff8e5ed83d2be95` |
| `multipart-bean-final-evidence.tar.gz` | `a0cb6445005cb73dca9d2e7e92feb57642d9abed0baa8c650dff821a05972c6d` |
| `multipart-bean-regeneration-evidence.tar.gz` | `17051a29486e3cf9b3d7a3a58727a8fe0c14b46f1ef5bf065a4f38d0d552e2af` |

The final archive's 98 manifest entries were hash-verified after transfer. Private configuration,
credentials, keys and dependency binaries are excluded; exported bytes were checked against the
temporary credential values and private-key markers. The [JSON receipt](cluster-multipart-bean-wiring-fix.json)
records source/artifact identities, suite results and shared-store observations. This final section
and the JSON receipt are written after validation and are outside the tested source archive.

A documentation-only follow-up reconciles three remaining prose references to the removed factory and
regenerates the ledger-bound inventory through Docker. Its 1799-file input is SHA-256
`60ece442df499008a7a490f641d99af01cd133aa8ae68f49b29e5ba6c5bc71ed`; evidence is
`multipart-bean-documentation-followup-evidence.tar.gz`, SHA-256
`b90f832c8940ac02391634f3284201608c02324c4189ce6a4248e88fdd420207`.
All three freshness checks and the repeated 30 inventory/API-report scenarios / 156 steps pass on `.157`.
No production, test, harness or requirement code changes after the complete final runtime run; the
packaged JAR identity above refers to its exact tested input, not the later prose/receipt updates.

The Docker-generated appendix now contains 803 source scenarios / 41 feature files; API reporting
remains 21 validated / 3 partial / 4 not implemented / 83 pending, with 108 mapped of 111 operations.

## Boundaries that remain unchanged

- REQ-CLUSTER-050/051/052/055 stay `@partial`: no complete load-balanced failover, multipart continuation,
  reconstruction, bounded HA soak or two-client HA revalidation is claimed by this startup correction.
- RXD-002/005/006 remain open. Numeric budgets, DNS/native-memory/drain qualification, complete caller
  coverage and the physical-expiry recovery workflow are not completed by four passing scenarios.
- The observer uses a host JDK and extracted production classpath; the ordinary-launcher scenario
  separately covers Boot's packaged launcher. Neither is final runtime-container qualification.
- Existing holds, durability/authority contracts, RXA-001 and approved PROP-EXPIRY remain unchanged.
  No commit, deployment, publication, `.161` performance work or RX-01 implementation is included.
