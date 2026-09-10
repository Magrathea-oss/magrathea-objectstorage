# RX-00 packaged execution-resource baseline

**Historical pre-fix receipt.** The separately authorized
[shared multipart-store wiring correction](cluster-multipart-bean-wiring-fix.md) resolves the duplicate
bootstrap registration. Results and artifact identities below remain unchanged evidence of the earlier failure.

**RX-00 remains partial. No production code changed; RX-01 is not started.**
This report supplies observed evidence to [ARC42 risk 42](../arc42/src/11_technical_risks.adoc)
and [RXD-002/005/006](../roadmaps/reactive-execution.md), not new architecture or capacity authority.
Shared `specs/reactive-runtime-resources.feature` (REQ-RX-011/012) is the executable source of truth.

## Observed result and current blocker

The development run on `192.168.5.157` built the complete Docker `builder` target, including the
frontend/documentation packaging gate and bootstrap JAR. Production Java remains `53ccd84c`.
The corrected resource runner passes the single-node workload and the occupied-Admin-port case;
the three-node workflow remains **failed**, not skipped or changed to expect broken startup.

The current production `storage-engine,cluster` composition has two bean definitions assignable to
`S3MultipartPartStore`:

- `SystemHealthMaintenanceConfig.clusterMultipartPartReclaimStore` creates the bootstrap subclass;
- `SystemHealthMaintenanceConfig.clusterS3MultipartPartStore` returns that same instance under a second
  bean definition. This is not one bean definition with two Spring aliases.

`S3ApiConfig.s3MultipartHandler` cannot choose its `multipartPartStore` argument. All three isolated JVMs fail
before serving the S3 workflow. A separate **plain `java -jar`** launch, without the observer or test
classpath, exits **1** with the same two candidates. The generic compiler-parameter hint in Spring's
failure report does not establish missing `-parameters`; the Docker compilation records parameter
metadata and neither candidate matches the parameter name.

Current packaged REQ-CLUSTER-050/051/052/055 are consequently `@partial`. Their historical receipts
remain unchanged evidence for their original artifacts. No fake primary bean, excluded configuration,
health-disable workaround or patched application JAR was used. A bootstrap correction must preserve
the intended shared S3/maintenance store owner and be followed by the unchanged packaged requirement.
This diagnosis does not implement that correction or the future expiry workflow.
Docker-regenerated API reporting now declares 21/111 operation-linked validated entries, 3 partial,
4 not implemented and 83 pending evidence, with 108 route mappings unchanged. `ListMultipartUploads`,
`ListObjectsV2` and `ListParts` no longer inherit completion from those HA receipts. The other entries
retain their own scoped evidence; the 21-count is not a new whole-API acceptance result.

## Scope and observed single-node resources

The diagnostic main calls `MagratheaApplication.createApplication(MagratheaApplication.class)`.
Its classpath is extracted production classes/libraries plus the observer, never Maven tests or
`Ep10AcceptanceApplication`. A daemon observes already-created singletons during startup; it does
not register Spring beans, create replacement pools or dispose shared schedulers. These are host-JDK
observations with an extracted classpath, not qualification of the final runtime container or Boot's
nested-JAR classloader. The plain-JAR control independently confirms only the startup defect.

Every process has distinct filesystem/identity/Ratis/object/temporary/runtime roots. Catalog YAML
bytes are checked against the corresponding entries in the packaged infrastructure JAR. Temporary
SigV4 credentials select file audit and a local key file. The health calendar stays enabled with an
annual January 1 UTC schedule and zero jitter; this isolates the foreground sample, not default
calendar execution. `ActiveProcessorCount=2` and reflective access to concurrency wrappers are
**diagnostic overrides**, not production sizing.

The successful single-node case creates `rx00-resource-baseline`, PUTs and GETs the deterministic
8192-byte `fixtures/resources-8k.bin`, compares its SHA-256/length/content type/ETag, and reads the
real Admin listener. `/admin/health` reports catalog/API liveness, not cluster quorum or backend readiness.

| Observed resource | Development and final observation, not a new contract |
|---|---|
| S3 and Admin HTTP | Both actual channel paths reference the same `MultiThreadIoEventLoopGroup`; four `SingleThreadIoEventLoop` children, with epoll server channels |
| Filesystem AIO | `BoundedFilesystemAsyncIoExecutor`, core/max 16, `ArrayBlockingQueue` remaining capacity 256 at the idle sample, AbortPolicy |
| File reader | Core/max 4, `ArrayBlockingQueue` remaining capacity 128 at the idle sample, AbortPolicy |
| Calendar worker | Core/max 1, one pending slot, AbortPolicy |
| Calendar timer | Core 1, one sampled scheduled item; its delayed queue's representational maximum is not useful admission |
| Logging/audit/tracing | Logback context and actual root appender classes plus the selected file-audit bean are recorded. This does not certify console/audit drain or custom tracer/exporter resources. |

Nine captured executor/group handles report terminated after context close plus the two-second
observation delay, and the single-node process exits without forced cleanup. These are separate
observations, not proof for every provider or operation. The occupied-port case records native bind
failure, captured startup handles, post-failure states and process exit; it does not report an explicit
observer `context.close()` return that never occurred. The observer catches startup failure to collect
state, so its process exit code is not the production launcher's error contract.

Embedded version entries distinguish HTTP Netty **4.2.7.Final**, application gRPC's shaded Netty
**4.1.133.Final**, and Ratis's relocated Netty **4.1.130.Final**. Actual packaged JAR and entry hashes
are retained. Cluster server resource selection is **not runtime-validated** because bootstrap fails.

## Evidence and repeatable invocation

Development input: 1795 files, SHA-256
`6b457ab526a2edb2682f95770266a57b09757c0cb48ff182f8493d94b852fa4b`.
Development packaged JAR SHA-256:
`7683b74f2af5329d54abdfe288ff68205de3e4bcd423b9be3b0563e137436255`.
The observer/fixture correction archive has SHA-256
`f471f351f2cd564a8b817f8b53e6c49b596bab07fabd2f44be242772f1230265`.
It corrects the Boot `serverManager` traversal, fully specifies the peer list replaced by Spring
property binding, and asserts missing close evidence without coercing a Jackson MissingNode.
The first RED and corrected failure remain separate receipts. These are harness defects, distinct
from the subsequently confirmed production bean ambiguity.

Build on the agreed validation host using the repository Dockerfile, export `/app.jar` from the
unstarted `builder` image, and record its SHA-256, image ID and source identity. Then run:

```bash
mvn -B --no-transfer-progress -pl s3-reactive-api-adapter -am \
  -Dtest=ReactiveRuntimeResourcesCucumberIT -Dsurefire.failIfNoSpecifiedTests=false \
  -Drx00.runtime.jar="$PWD/target/rx00-runtime-artifact/bootstrap.jar" \
  -Drx00.runtime.provenance="$PWD/target/rx00-runtime-artifact/provenance.json" test
```

The `IT` suffix makes this packaged-process suite opt-in; ordinary tests do not silently launch
backends. The complete explicit suite must remain RED while the cluster row fails. Cucumber output
is `s3-reactive-api-adapter/target/cucumber-json/reactive-runtime-resources.json`; individual process
samples and workload receipts live beneath `target/rx00-runtime-resources` and `target/rx00-runtime-*`.
Do not export private properties, AWS credentials, PKI/private keys or the extracted dependency JARs.

## Final validation receipt

Fresh final checkout on `.157`:
`/home/paperboy/workspace/.tmp/rx00-runtime-final-vfp4CzNf`.
The 1796-file input archive is SHA-256
`8b952b0b701da6cebd4917a01270dbefd119547df1e90e8347a56d557d8c91f2`.
Archive comparison passed both before and after validation; all 659 production Java file hashes
match the development artifact and local source. Docker builder image:
`sha256:201cf43516668a7eb44210bf21c2d43a72c7d55393a0f71476d6c78cbf21b15d`.
Final JAR SHA-256: `2cab006517aea5e0b13372292c0cccf5402f1f6787b8f6b5411a6b4fbbb28679`.
The new artifact includes the corrected documentation status, not a production implementation patch.

| Gate | Observed result |
|---|---|
| Docker documentation export and complete `builder` packaging | Exit 0 |
| Docker/checkout/host-generated inventory byte comparisons and all three freshness checks | Exit 0 |
| Python syntax, source hygiene, module layering, actionlint | Exit 0 |
| Existing focused regressions, 18-project reactor | 34 Cucumber scenarios / 219 passed steps, plus 7 passed JUnit tests; exit 0 |
| Packaged resource suite, 16-project reactor | **2 scenarios passed / 1 failed**; 17 passed / 1 failed / 6 skipped steps; exit 1 |
| Separate plain-JAR control | Assertion script exit 0: production process exit **1**, both exact candidates, no forced cleanup |
| Final validation driver | Exit **1**, preserving the resource-suite failure |

The six skipped resource steps follow the failed cluster-startup step; the cluster scenario itself
was executed, not filtered out. The older focused launchers separately report 484 unselected examples
as skipped in Surefire XML. Those are not additional executed tests. Across both invocations the XML
reports 528 discovered, 484 skipped, 44 executed, 1 failure and 0 errors; this is not a full-root run.

The final single-node sample again has nine terminated captured handles. The Admin bind failure also
has nine, with `ChannelBindException` / `Errors$NativeIoException`. Each failed cluster JVM captures
12 handles: shared shaded gRPC resources are not yet terminated immediately after the failure handler,
but all captured handles report terminated after the observation delay. Producer executors have
one worker and effectively unbounded `LinkedBlockingQueue` admission; the shared channel callback
executor is cached. Offload work is not exercised by this failed startup. Direct-address name resolvers are observed for these loopback peers, not a
DNS workload. No running data-server/Ratis sample or TLS-provider selection is established.

Daemon global scheduler threads remain after context close/failure, including `boundedElastic` and
`parallel` in the single-node sample; they are outside the nine captured handles. Natural process exit
therefore does not prove universal scheduler/native drain. Empty reported traversal-gap arrays likewise
mean no recorded traversal error, not complete object-graph coverage. No observer process needed forced
cleanup, and none remained alive at the harness's final check.

The first final driver was streamed on SSH stdin and ended after Maven without reaching its plain-JAR
control. Its shell exit 0 is not acceptance; the resource-suite exit 1 and raw output remain preserved.
The final repeat executes a script file with command stdin disconnected and reaches every declared gate.
No repository code or final input archive changed between these two runs.

Sanitized raw evidence is retained locally under
`/home/paperboy/workspace/.tmp/objectstorage-rx00-runtime-resources-53ccd84c/`:

| Archive | SHA-256 |
|---|---|
| `rx00-runtime-final-evidence.tar.gz` | `18a3ab08e9f980131e0cef6f3b4a7c5b9505be4820a8db8293ce17d73e319a91` |
| `rx00-runtime-development-evidence.tar.gz` | `7c553aa8d11cd994affc2342dbdb17043ef1bfdd694a769f39de92fd744dbd4a` |
| `rx00-runtime-incomplete-driver-evidence.tar.gz` | `eefa595318bb38832af26e899651c5e9707480cf34c479a3c023b0640e53ebaa` |
| `rx00-runtime-regeneration-evidence.tar.gz` | `f714aeadb4dcbeb6c513209bef13e33ad3df99d8acc7da303dfea9b64dcb09a5` |

The [machine-readable receipt](rx00-runtime-resource-baseline.json) records hashes and per-run results.
Private configuration/PKI/credentials and packaged dependency binaries are excluded; exported bytes
were checked against the temporary credential values and private-key markers. Receipt finalization
is after validation: this final section, the new JSON receipt and the corrected argument name
`multipartPartStore` are outside the tested source archive. RefactorKit's lexical lookup omitted this
factory; its enclosing-type lookup plus a bounded source read confirmed the declaration. A failed
lookup is not caller absence, and no additional tool rewrite was undertaken.
The generated appendix has 802 source scenarios / 41 features; runtime examples and syntax scopes
are different counts. The derivative reports remain Docker-generated.

## Remaining finite obligations

- **RXD-002:** complete remaining relevant caller/profile/terminal reviews; the multipart injection
  ambiguity is now a concrete finding, not an assumed successful composition. Counts of fields and
  types are not independent runtime tests or defects.
- **RXD-005:** correct and rerun the genuine cluster startup boundary before claiming data-server/Ratis
  resource samples; finish the remaining provider/default/override/partial-start ownership review.
- **RXD-006:** justify missing per-boundary active/pending/input/retained-byte/deadline/retry/drain and
  reserved-terminal vectors. Sampled queue capacities and the small object are not aggregate memory,
  fairness or native completion evidence; PROP-EXPIRY remains the only accepted expiry envelope.

The observer retains object identities and executor handles and can perturb reachability/timing;
these samples cannot certify GC/native-memory lifetime. Traversal gaps and forced cleanup remain
explicit. No full root verify, new HA soak, maximum-envelope acceptance, physical expiry/recovery,
performance work on `.161`, deployment or publication is claimed. All existing holds remain intact.
