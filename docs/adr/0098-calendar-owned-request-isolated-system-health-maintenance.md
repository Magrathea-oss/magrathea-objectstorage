# ADR 0098: Calendar-owned request-isolated system health maintenance

- Status: Accepted; core request isolation and one calendar implemented and validated, wider task catalog partial
- Date: 2026-08-29
- Requirements: `REQ-HEALTH-001..011`, `REQ-ADMIN-050..052`
- Supersedes for production dispatch: request-triggered local retirement in ADR 0073/0093, request-facing repair activation in ADR 0029, and the independent timer ownership in ADR 0031/0035/0038/0046
- Preserves: consensus repair/retirement/cleanup authority and fencing, foreground write durability, mandatory security audit, bounded request deadlines, and the accepted stateless-SigV4/shared-AIO result in ADR 0094
- Extended by: ADR 0103 signed fixed-voter maintenance-time authority for focused whole-replica discovery acquisition and expired-token recovery; ADR 0104 consensus cluster multipart expiry authority for signed-voter multipart expiry

## Context

A prior signed-PLAIN PutObject thread census found that Spring Security's unused WebSession support
activated Reactor's processor-sized `parallel` scheduler and additional execution resources after
traffic began. ADR 0094 removed that activation by making both S3 security chains stateless, disabling
request caching, explicitly injecting `NoOpServerSecurityContextRepository`, sharing one bounded
filesystem AIO executor, and omitting unused non-cluster EC reconstruction wiring.

That exact regression has **not** returned at current revision `3d46cd0a`:

- `S3SecurityConfig` still applies `NoOpServerSecurityContextRepository` to permit-all and secured
  chains and disables request caching;
- no production Java source calls `Schedulers.parallel()` or `parallel()`;
- current history contains ADR 0091–0094 and evidence commit `9e73a645`;
- the shared asynchronous filesystem executor and one request-deadline timer remain explicit.

The detailed current-source matrix is recorded in
[`2026-08-29-request-triggered-maintenance-verification.adoc`](../arc42/audits/2026-08-29-request-triggered-maintenance-verification.adoc).

The broader rule requested by the system owner was not completed. Current production still couples
requests and maintenance in these places:

1. `StorageEngineReactiveS3ObjectRepository` calls `retirementService.retire(...)` after an overwrite,
   delete, and failed publication. The service immediately submits work to four workers and can wake
   a separate retry scheduler. Production defaults retirement to enabled.
2. `ClusterReactiveS3ObjectRepository.getContent()` repairs a missing local whole-object replica
   before responding and ensures/signals repair work after a streamed integrity failure.
3. `ClusterNodeRuntime` starts four independent maintenance loops: repair dispatch, whole-replica
   anti-entropy, EC shard healing, and EC cleanup. Repair, anti-entropy, and cleanup schedule an
   immediate first scan.
4. integrity scrub owns a separate Spring `@Scheduled` trigger when enabled.
5. single-node repository construction resumes pending GC and reconciles every orphan using
   `Integer.MAX_VALUE`, making cleanup part of startup latency rather than a bounded calendar cycle.

There is no Spring `ApplicationEvent` maintenance listener in the request path. The defect is
architectural rather than annotation-specific: request continuations invoke maintenance APIs or
wake their executors. Metrics, tracing, operational logging, request deadlines, asynchronous-file
callbacks, and mandatory security audit are not maintenance merely because they observe or support
a request. They remain subject to their own boundedness and event-loop rules.

The accepted clean unrestricted same-host PUT observation at production source
`51a5560c2e64a92e30c1e916bb0938cf85415ce4` recorded 111,040 Magrathea and 39,118 pinned-MinIO
measured one-MiB PUTs. Magrathea led all twelve phases by 1.360–5.480x (median 3.311x, geometric mean
2.930x) and had lower p99 in eight phases. Resource consumption was materially different: Magrathea
used more CPU, RSS, and operating-system tasks. This is directional historical evidence, not a
resource-efficiency, statistical-superiority, saturation, or production-sizing claim. It does make
the foreground topology and non-regression gate mandatory for this migration.

## Implementation update (2026-08-29)

The core migration is implemented:

- single-node PUT, failed publication, overwrite, and DELETE contain no retirement submission;
- `FileSystemArtifactRetirementService`, its four workers, retry timer, queue, compatibility switch,
  and focused worker tests were removed;
- local obsolete manifests and legacy pending markers remain durable discovery input for one bounded
  `runArtifactMaintenance` page invoked only by the calendar;
- cluster GET no longer ensures, executes, or signals repair. Missing local bytes fail before response
  commitment as S3 `ServiceUnavailable`; streamed corruption remains a failed integrity response;
- `ClusterRepairScheduler`, `ClusterAntiEntropyScheduler`, `ClusterEcShardHealingScheduler`, and
  `ClusterEcCleanupScheduler` were replaced by timer-free dispatch/discovery/healing/cleanup tasks;
- one `SystemHealthMaintenanceCoordinator` owns the UTC cron timer, deterministic jitter, one-worker/
  one-slot bulkhead, serial task order, overlap/misfire suppression, timeout, lifecycle shutdown,
  foreground-request pressure deferral, and sanitized status;
- the optional Spring `@Scheduled` scrub configuration was removed. The scrub mechanism is timer-free
  but remains unavailable to automatic production cadence until it supports bounded pages;
- over-limit S3 request-body handling now releases the rejected pooled buffer and all later discarded
  buffers exactly once.

Observed authorized-host evidence at the implementation checkpoint:

- complete Java test compilation through `bootstrap-application`: PASS;
- repository module: 45/45 PASS, including 10/10 repository tests;
- exact clean revision `8b26d858`: EP-4 reclamation/scrub specs 13/13 PASS; `REQ-SCRUB-002` adds bounded-page, durable-cursor restart, strict byte/deadline/pressure stop, unchanged-byte, and sanitized-summary evidence;
- coordinator lifecycle/pressure/scrub-adapter tests: 4/4 PASS;
- secured real-listener `REQ-ADMIN-050`: 1 selected scenario PASS, 44 source scenarios tag-filtered; reading the sanitized scrub report changes no invocation, cursor, report identity, or artifact;
- exact clean revision `d8247822`: `REQ-HEALTH-008` deterministic freshness-policy scenario PASS, including the inclusive tolerance boundary, later-clock overdue transition, successful-due recovery, distinct disabled/stopped reasons, and status redaction;
- secured real-listener `REQ-ADMIN-051`: 1 selected scenario PASS, 45 source scenarios tag-filtered, repeated three times without failure; a failed due cycle produces public-readiness HTTP 503 and sanitized authorized backend evidence, a later independently scheduled successful cycle restores HTTP 200, and both Admin reads leave cycle counters, provider invocations, and `nextDue` unchanged;
- Admin readiness composition 12/12, coordinator/timeliness 8/8, existing Admin-boundary 8 selected, and scrub-report regression PASS;
- exact clean revision `bf8cdf90`: `REQ-HEALTH-009` registered-task catalog scenario PASS: a real coordinator publishes every registered task as `pending-first-run` before lifecycle start, later atomically publishes exact 64/2/3/4/5/0 page counters plus `RECORD_LIMIT`, and repeated status reads invoke no task or calendar;
- secured real-listener `REQ-ADMIN-052`: 1 selected scenario PASS with 46 source scenarios tag-filtered; before the first due instant, local GC and scrub are available/pending with honest cursor/backlog state, while the authorized backend read preserves zero cycle/task invocation, exact `nextDue`, and byte-identical durable scrub cursor;
- provider-snapshot failures are reduced to sanitized availability/category state, duplicate task IDs fail before lifecycle allocation, and provider status performs no filesystem access;
- exact clean revision `cbec6351`: focused real-listener `REQ-HEALTH-010` executes exactly 10,000 successful signed PLAIN operations (64 initial PUTs, 64 overwrite PUTs, 9,808 byte-exact GETs, and 64 DELETEs) while health scheduling/readiness enforcement are explicitly disabled. Coordinator cycles, task invocations, health threads, pending markers, temp files, and scrub cursor remain zero/absent while all 128 manifest/payload/checksum generations remain and current references reach zero. Its historical post-phase evidence used two 64-record/192-deletion pages plus an empty page and is retained only as pre-`REQ-HEALTH-011` isolation evidence. Three consecutive exact-revision runs pass (counted foreground phases 7.135, 7.212, and 7.344 seconds); checksummed final/predecessor logs and selected JSON are preserved at `/home/paperboy/workspace/.tmp/objectstorage-cbec6351-health-stack-evidence` with evidence-manifest / packet SHA-256 `42866552a13becc5ce9f7fd2652af1ccd1c25adfef8b2cf43dfeae22cfe374a3` / `a68ad33e145fc9a7d0bb758af7e982b250a21e98b1c88aa2f8f15f5fbb65d5c5`;
- exact clean revision `3532b9af`: `REQ-HEALTH-011` focused repository 19/19, complete repository 52/52 in three consecutive runs, dedicated Cucumber 1 selected / 10 filtered, EP-4 13/13, 184-result health selection, and three refreshed real-listener `REQ-HEALTH-010` repetitions PASS. Each isolation run converges all 384 retirement-owned files through six exact 64-deletion `DELETION_LIMIT` pages (22 candidates scanned per page) plus one empty page. Checksummed evidence is preserved at `/home/paperboy/workspace/.tmp/objectstorage-3532b9af-deletion-budget-evidence`; evidence-manifest / packet SHA-256 are `0743a5f2270f25a9c77d749b224f38c0badfd5909650f9413e31f61226a11386` / `639044376fb845e9401bd1e69b33675f1e2db3fd9c7a776858cd32e190a4ff60`;
- exact authorized-host revision `30116c9d`: the focused `REQ-HEALTH-004` component scenario passes 1/1 and proves one cycle-local budget shared across ordered timer-free providers. The first provider retains its own `PROVIDER_PAGE_LIMIT` incomplete result, the second receives only the exact numeric remainder, and the third is published as `deferred-cycle-budget` without invocation after all shared dimensions reach zero. One immutable status observation binds provider-local counters to aggregate maximum/consumed/remaining records, inspected bytes, repairs, and physical deletions plus every exhausted shared dimension. Full 19-project Java test compilation, coordinator/readiness/catalog regressions, Admin health regressions, repository 52/52, storage infrastructure 133/133, EP-4 13/13, `REQ-HEALTH-011` 1/1, and refreshed `REQ-HEALTH-010` 1/1 pass. Checksummed evidence is preserved at `/home/paperboy/workspace/.tmp/objectstorage-30116c9d-cycle-budget-evidence`; evidence-manifest / packet SHA-256 are `2e69188ecbfcc079f7c08d0b1d2173e8424aa208fd61c7a2fe8cab1c03f82716` / `0490b1de2c023f8c44050277e81eb52a33a172e1ca81b543592bdc81c9da5650`;
- exact authorized-host revision `3b8c629f`: the first focused `REQ-HEALTH-005` Business Need passes both real-process WebTestClient and AWS CLI examples. One stable Ratis leader probes three named whole-replica targets (two exact remote, one missing local) through a finite UUID-bound-mTLS internal RPC and commits one target-specific READY repair job. Both followers report `SKIPPED_NOT_LEADER`. The leader/target JVM exits before claim, the two survivors elect a different leader in a later term, and the job remains READY. Restarting the target from the same non-empty roots with a new process session leads its own calendar dispatch to verify and publish the exact 134 bytes before `SUCCEEDED`; after one source exits, exact S3 readback still passes. Existing `REQ-CLUSTER-019/020` pass in both client modes, cluster data and 51 selected repair/EC control scenarios pass, and health regressions pass. Checksummed evidence is preserved at `/home/paperboy/workspace/.tmp/objectstorage-3b8c629f-health-cluster-recovery-evidence`; evidence-manifest / packet SHA-256 are `a961b563c08456fda242b5ea5d8f52b08dbec51f82cd601ac28d5912a0bf2ec8` / `f63a85f6648a6699a289e319236917ad51efc95487ef00336c48acdd8e744326`;
- exact authorized-host revision `5c042950`: the second focused `REQ-HEALTH-005` Business Need and its supplementary Ability pass. Every whole-replica page acquires finite consensus authority bound to due identity, stable UUID, process session, actual committed Ratis term, and monotonic token. Ordinary live leadership transfer replaces the active old-term lease; after a deterministic post-probe checkpoint is released, the old leader's ensure is committed only as rejected `STALE_CYCLE_LEASE`, while the successor ensures one target job and target-local dispatch publishes/verifies the exact 134 bytes. Source loss leaves exact S3 readback in both client modes. Snapshot schema 9 restores completed lease/token/replacement outcome, exact command replays, and the READY job. The 19-project Java test-compilation reactor, focused lease Ability 1/1, complete focused `REQ-HEALTH-005` 4/4, `REQ-CLUSTER-019/020` 4/4, repair-control 23 selected, health 10 JUnit plus 5 selected, repair/EC 29 selected, and data-plane 9 selected pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-5c042950-health-cluster-lease-evidence`; evidence-manifest / packet SHA-256 are `84148dd92b754c85c8bea4c3507eda629395407b110d6de9138e21b2731840df` / `792180322e5d583e0f17861b2fac07a4ddcb349292dc7701593f4d8fe50a381c`; that packet alone establishes no wall-clock expiry recovery, EC/cleanup lease, distributed budget, packaging, performance, or production-readiness conclusion; frequency-independent test checkpoints are conditional acceptance controls, not product APIs;
- exact authorized-host revision `7d0204b7`: the third focused `REQ-HEALTH-005` Business Need and its supplementary Ability pass. A real two-second non-renewable page remains paused after one missing-target probe until the lifecycle timeout cancels it, increments failed/timeout evidence, and leaves its token ACTIVE but expired with no job. The next one-second due page's ordinary acquisition returns `EXPIRED_RECOVERY_REQUIRED`; only a distinct command citing the exact token, same owner/session, same actual committed term, and later due identity commits `RECLAIMED_EXPIRED` with a newer token. Deterministic evidence rejects delayed old-token ensure and completion, preserves exact command replay, and restores recovered lease/job state through schema 9. Real A/B/C WebTestClient and AWS CLI examples create one target job, reach target-local `SUCCEEDED`, lose one source, and read the exact 134 bytes without request activation. Full 19-project Java test compilation, two focused lease mechanisms, complete focused `REQ-HEALTH-005` 6/6, `REQ-CLUSTER-019/020` 4/4, repair-control 24 selected, health 10 JUnit plus 5 selected, repair/EC 29 selected, and data-plane 9 selected pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-7d0204b7-health-cluster-expiry-evidence`; evidence-manifest / packet SHA-256 are `01150ba3a985f9776ce2c220763714736d1de9b001e1f522e473421a23ba3433` / `0b7539ea819e8c3a97706179afb9f4d779d7100351e680d75cc8a70c9dc5db7e`; renewable pages and cross-owner same-term takeover are deliberately absent, and that packet alone establishes no signed-clock, EC/cleanup lease, distributed budget, packaging, performance, or production-readiness conclusion;
- exact authorized-host revision `0e24a4ec` plus ADR 0103: the fourth focused `REQ-HEALTH-005` Business Need and third lease Ability pass. Canonical Acquire/RecoverExpired challenges bind command/task/due/owner/session/actual-term/token/deadline facts; mounted fixed-voter X.509 identities attest their observations; deterministic Ratis validation selects a coherent 2-of-3 subset within one second and uses its earliest instant without a state-machine clock. One ten-minute-fast signer is excluded while B/C authorize ordinary pre-deadline refusal and later exact-token recovery. Invalid trust, interval, URI, challenge, instant, signature, identity, majority, or skew returns `UNTRUSTED_TIME`; snapshot/replay remains deterministic; Admin exposes sanitized authority facts only. The real three-JVM workflow and exact readback pass twice in both WebTestClient/AWS CLI modes. Eleven sequential exact-candidate gates pass; evidence is `/home/paperboy/workspace/.tmp/objectstorage-0e24a4ec-health-signed-time-evidence`, with evidence-manifest/archive SHA-256 `a9c38e2333f175fbaa53e8cd42282d51a62ae1b9af0320d5340c1d6b9e3d02e3` / `c81e5e666fefe00289ebf4d8ab61803258212037be7374a4b0b9295cf3f74616`. This closes only focused whole-replica acquisition/recovery time authority, not renewal, cross-owner takeover, EC/cleanup leases, dynamic trust, distributed budgets, performance, packaging, or production readiness;
- exact authorized-host revision `12f84c03`: the second focused process-local `REQ-HEALTH-004` Ability passes. Sixteen signed one-MiB PLAIN PUTs held after 64 KiB produce exactly `ACTIVE_S3_REQUEST_LIMIT` at the next due instant and skip before cycle/task/worker/cursor activation; all later return HTTP 200 with exact MD5 ETags. Three exact runs record release-to-terminal p99 40/45/41 ms without a throughput claim. A test-owned blocker in the production shared AIO provider independently yields `FILESYSTEM_AIO_ACTIVE_LIMIT` through atomic active/queued counters. Held signed publication yields a zero-scan/delete `FOREGROUND_PRESSURE` provider result; an old prepared read across signed overwrite makes atomic local retirement defer without waiting, while old/new bytes remain exact. One timer-free task is cancelled at the two-second lifecycle timeout and a later independent cycle removes exactly the obsolete PLAIN payload/checksum/manifest. The manifest fence uses per-generation CAS and no lock/wait/timer/subscription. Full 19-project Java test compilation, the focused 1-scenario/23-step runner three times, repository 52/52, storage infrastructure 133/133, application 16/16, Phase 3 static 25/25, EP-6 capacity 7/7, EP-4 13/13, `REQ-HEALTH-011` 1/1, eight health/Admin selections, focused `REQ-HEALTH-005` 6/6, and `REQ-CLUSTER-019/020` 4/4 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-12f84c03-health-contention-evidence`; evidence-manifest / packet SHA-256 are `855ca28a5347b9258c8d06697a76ac10d16c1dcade404f24eeeb748a8e115e47` / `3a4a472083f11ee9bea3cb5b2b50a0d1f9760b96e422a4a06d60c292e67baf40`; cluster-wide budgets/epochs/tokens, signed-clock authority, throughput/non-inferiority, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `95875074`: focused `REQ-HEALTH-002` passes one 17-step process-local Ability in three real-calendar repetitions. No startup task runs; due `d1` starts one controlled timer-free provider on one worker, `d2` increments overlap once without another invocation or catch-up queue, release completes exactly one cycle, and only independent `d3` starts invocation two. The finite timeout is scheduled on the same one-thread calendar executor, eliminating the RED revision's `parallel-1` deadline thread. Lifecycle stop cancels invocation two and CAS-records exactly `started=2`, `completed=1`, `failed=1`, `timedOut=0`, `cancelledOnShutdown=1`, category `ShutdownCancellation`; it clears `nextDue` and terminates timer/worker resources. Full 19-project Java test compilation, coordinator 7/7, application 16/16, storage infrastructure 133/133, repository 52/52, Phase 3 static 25 selected, EP-6 7 selected, EP-4 13/13, `REQ-HEALTH-011` 1/1, eight focused health/Admin scenarios, focused `REQ-HEALTH-005` 6/6, `REQ-CLUSTER-019/020` 4/4, repair-control 24, lease 2, and data-plane 5 selected pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-95875074-health-lifecycle-evidence`; evidence-manifest / packet SHA-256 are `3f8b5c0c142406357014fef448c9b23fad4be3dfa213c8654ae78062c6962c2e` / `f17dad5f8df3a737535275490cdcac5d54ec2925c08e8da1ede266dfc5d4b672`; the one-second validation calendar is a compressed real schedule, not a manual tick or product API, and no wider provider, cluster-authority, performance, packaging, or production-readiness conclusion follows;
- exact authorized-host revision `0090b2b4`: the focused device-health scenario under `REQ-HEALTH-003` passes one 13-step Ability three times. `local-storage-device-health` seeks the immutable YAML snapshot by stable ID and reads at most the offered two records plus one continuation entry. Page one inspects `device-a/device-b`, reports one configured-degraded finding, and atomically publishes an opaque `device-b` cursor. After deliberate cursor loss, reconstructed production components repeat exactly that bounded read-only page; a later reconstruction with the second cursor intact inspects only absent-path `device-c` and removes the cursor. Five cumulative scans leave YAML health/eligibility and readable/absent device paths unchanged. Status exposes only aggregate counters, cursor presence, and sanitized outcomes; the provider owns no timer, scheduler, subscription, listener, or retry. Full 19-project compilation, Admin 14/14, application 16/16, storage infrastructure 133/133, repository 52/52, 20 selected health/Admin/context tests, Phase 3 static 25, EP-6 7, EP-4 13, physical deletion 1, focused cluster health 10, repair/control/lease 26, and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-0090b2b4-health-device-evidence`; evidence-manifest / packet SHA-256 are `0a50d3a618c343f7496909318d19eff675185e175be65b2b4120b4c45582a2f9` / `5d07d5e5967dc175c6ce4c608b2b0d944f3efb0f877847f691ec2074091fb107`. This closes only the focused device provider, not broad `REQ-HEALTH-003`, Admin e2e device-findings presentation, performance, packaging, or production readiness;
- exact authorized-host revision `05af4d9f`: the second focused `REQ-HEALTH-003` provider passes one 18-step Ability in three real-calendar repetitions. `local-expired-multipart-cleanup` seeks a `ConcurrentSkipListMap` view by stable alphanumeric upload ID and retains only two offered states plus one lookahead. The strict seven-day cutoff uses the latest committed initiation/part timestamp; equality remains current. A foreground UploadPart lease makes cleanup return `FOREGROUND_PRESSURE` without state or file mutation, then its committed activity refresh prevents the next due from expiring either upload. After controlled clock advancement, maintenance acquires the non-waiting CAS cleanup lease, rechecks state, forces an aborted state document before removing files, and charges exact deletion pages `2/2/1` across reconstructed repository/part-store/fence/provider/task/coordinator components. Partial deletion does not advance past the upload; the next page persists an opaque cursor only after the first upload is artifact-free. Both aborted state documents remain durable, status exposes only aggregates, and the provider owns no execution resource. UploadPart, UploadPartCopy, CompleteMultipartUpload, and AbortMultipartUpload share the foreground try-lease and never wait for cleanup. Full 19-project compilation; Admin 14/14; application 16/16; storage infrastructure 133/133; repository 52/52; 25 selected health/Admin/context results; Phase 3 static 25, EP-6 7, EP-4 13, physical deletion 1; Phase 5 Web/restart 33 and AWS CLI 14; `REQ-HEALTH-010/011`; focused cluster health 10; repair/control/lease 26; and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-05af4d9f-health-multipart-evidence`; evidence-manifest / packet SHA-256 are `9cae7fe793a9c87385312470ad6a1fa438758b5e7651c0195e364da044b8aeae` / `69b13d8ece24c5568c9e909f000823e75f4ab26057e50041c0c8a709b8a36d1c`. This packet does not validate state-free directories; exact `cbdac0a2` below later closes only the provenance-marked stopped-process subset. Unmarked legacy directories, cluster multipart expiry, signed/distributed time, Admin e2e findings, performance, packaging, or production readiness remain open;
- exact authorized-host revision `bf55bd05`: the third focused `REQ-HEALTH-003` provider passes one 18-step Ability in three real-calendar repetitions. `local-referenced-capacity-audit` retains two canonical committed-reference records plus one continuation and one-bucket accumulator. A process epoch, completed logical-reference generation, active-mutation counter, and post-page identity recheck suppress stale comparisons. Reconstruction and a durable `80→90` logical-length change each remove the prior cursor as `REFERENCE_CHANGED`; later stable pages report one aggregate drift, authoritative 190 versus lock-free observed 170, and one exact 150 match. No page retains more than three entries or changes used/reserved/quota/rejection authority. Full 19-project compilation; storage infrastructure 134/134; repository 55/55; Admin 14/14; application 16/16; 15 JUnit plus 11 selected health/Admin Cucumber scenarios; Phase 3 static 25, EP-6 7, EP-4 13, capacity Web/AWS 3+3, EP-5 migration 7, physical deletion 1, cluster health 10, repair/control/lease 26, and data plane 5 pass. Exact predecessor `acad57bd` proves the EP-5 constructor-assertion defect pre-existed; exact `bf55bd05` also restores that shared fixture before the following Phase-3 context gate. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-bf55bd05-health-capacity-evidence`; evidence-manifest / packet SHA-256 are `0de6168b24072cfe65df607febdd4943953ea5d8c4c9c5c0daf08e3138f03f6a` / `28943de9432c6ef9b1ad207cb151574b8a36a1854443ca3d64ed9115e739ee1a`. At that exact revision, configured-empty-bucket audit remained open; ADR 0102 and exact `33304b11` later close only durable capacity-ledger entries. Automatic correction, namespace-only buckets without ledger entries, cluster accounting, signed/distributed time, Admin e2e findings, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `cbdac0a2`: the fourth focused `REQ-HEALTH-003` provider and refreshed local `REQ-GC-003` pass one 25-step Ability three times plus five mechanism tests. Foreground part creation publishes schema-1 part provenance before bytes under ordinary multipart metadata, not system-health state; it neither queues nor signals maintenance. `local-orphan-multipart-cleanup` at order 57 retains three provenance records plus one continuation, acquires the shared non-waiting cleanup fence, rechecks upload ID/activity/process session/mutation token, requires a stopped process and strict cutoff, and deletes only after exact repository evidence `ABSENT`. `PRESENT`, `UNREADABLE`, current-process, foreground-held, cutoff-equal, and unmarked legacy candidates retain bytes. Six due pages scan 11 records and charge eight regular artifact/provenance deletions; empty directories are uncharged, partial work stays before its candidate, and cursor loss repeats one finite page. CreateMultipartUpload now joins all four existing-upload mutations on the same foreground fence. Full 19-project compilation; Admin 14/14; application 16/16; storage infrastructure 134/134; repository 56/56; 27 selected health/Admin/context results; Phase 3 static 25, EP-6 7, EP-4 13, Phase 5 Web/restart 33 and AWS CLI 14, physical deletion 1, cluster health 10, repair/control/lease 26, and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-cbdac0a2-health-orphan-evidence`; evidence-manifest / packet SHA-256 are `4ea5c9d1f799f4fb4378dd8e48c24d5368fb4e686d4abe863bd8515bf129dfbd` / `bac95c4196a015d83130bbb30e059dd0025dc27c8edab240949c7225b5f3f090`. Unmarked legacy cleanup, cluster multipart authority, signed/distributed time, generalized orphan classes, Admin e2e findings, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `9a31b632`: the fifth focused `REQ-HEALTH-003` provider passes two Abilities / 31 steps in three real-calendar repetitions plus three mechanism tests. `local-cluster-certificate-health` at order 65 receives only the four configured public control/data leaf/trust paths and never a key path. Canonical maximum-plus-one pages read one file at a time under shared inspected-byte accounting and a one-mebibyte file ceiling; the opaque cursor binds to the role/path fingerprint. Seven validity/rotation pages scan 14 roles and exactly 8,400 bytes, proving half-open expiry, inclusive `P14D` warning, path-change invalidation, later same-path replacement, malformed-byte failure, restart resume, and aggregate redaction. Three failure-bound pages read `4/1/1` catalog entries: absent, directory, and 1,048,577-byte sources fail with zero certificate-byte reads, while a 627-byte valid certificate remains unopened under a one-byte budget and resumes under 8,192 bytes. Full 19-project compilation, storage infrastructure 137/137, repository 56/56, Admin 14/14, application 16/16, health/Admin/context, Phase 3 static 25, EP-6 7, EP-4 13, multipart Web/restart 33 and AWS CLI 14, physical deletion 1, cluster health 10, repair/control/lease 26, and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-9a31b632-health-certificate-evidence`; evidence-manifest / packet SHA-256 are `70179aac6f70cfdf0c2930acda03cd3a08264e22274e3444dbce51cff8f2ebd7` / `cd4551d8ab2418a4ea395583d436220657805edddaa84b21034a34f11a5e1af8`. Chain/path, hostname/SAN, revocation, key matching, listener reload, automated rotation, signed/distributed time, aggregate multi-node health, Admin e2e presentation, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `485c550d`: the sixth focused `REQ-HEALTH-003` provider passes two Abilities / 26 steps in three real-calendar repetitions plus five audit snapshot mechanisms. After exact asynchronous completion, `FileS3SecurityAuditSink` publishes an immutable source-session/content-generation/file/byte-boundary/tail-hash snapshot through `AtomicReference`; health never acquires its append monitor. `local-security-audit-integrity` at order 67 pins that prefix under the shared record/byte/deadline/pressure offer, retains one 65,536-byte record buffer plus one 256-byte window, and stores only path/source/offset/hash checkpoint fields. Four pages verify `2/1/2/2` records while a fourth foreground append remains outside the first three-record pass. Six fault pages prove exact missing `0/0`, directory `0/0`, same-length tamper `1/318`, oversized `1/65537`, incomplete `1/317`, and byte-starved `0/1` record/byte outcomes without cursor advance; six remediated sources complete, and sink reopen invalidates the prior source session before genesis rescan. Full 19-project compilation, audit/security mechanisms, secured WebTestClient/AWS CLI 15+15, Admin 14, application 16, storage infrastructure 137, repository 56, health/Admin/context, Phase 3 static 25, EP-6 7, EP-4 13, multipart, physical-deletion, cluster health 10, repair/control/lease 26, and data-plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-485c550d-health-audit-evidence`; evidence-manifest / packet SHA-256 are `667157c312eb7856815e4fd2cfd643693cdad800306bba6e7551902370e95ec6` / `fb9a39696ced5ea5ea5a29253b734c7c69311b200304ddc541374588833f3069`. Rotation/retention/compaction/archival, stable-media RPO, external anchoring, signed/distributed time, cross-node aggregation, immediate detection behind a partial checkpoint, automatic repair, Admin e2e presentation, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `220346c9`: the seventh focused `REQ-HEALTH-003` provider passes two Abilities / 25 steps in three real-calendar repetitions plus six observability mechanisms. `MicrometerStorageEventListener` now retains at most 256 original timer identities and 256 original counter identities; any unseen identity after a category fills reuses one fixed overflow timer or counter. Sequential evidence retains exactly 514 managed meters, blocks two offers at identity pair 257, then retains no new meter while 257 later pairs raise the cumulative blocked count to 516. Concurrent evidence records 512 distinct stage-success events through 16 callers, blocks exactly 512 identity offers without overshoot, and preserves an admitted meter. The listener publishes an immutable count-only `RegistryObservation`; `local-storage-metrics-registry-health` at order 68 reads one atomic source only on calendar due, with zero bytes and no cursor. A fresh process starts at zero without telemetry replay or fabricated backlog. Full 19-project compilation, application 16, storage infrastructure 139, repository 56, five selected current Phase-4 behaviors, 33 selected health/Admin/context results, Admin 14, Phase 3 static 25, EP-6 7, EP-4 13, security Web/AWS 15+15, multipart Web/restart 33 and AWS 14, physical deletion 1, cluster health 10, control/lease 26, and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-220346c9-health-metrics-evidence`; evidence-manifest / packet SHA-256 are `a54018b72945b88fa88c17b4d12e766bf4fb3512d71a832c02c0eef2fadda76a` / `355d083ec782ae9db58c8c02bd6731d460a5084f07cf9c8298f6c35e8b5d9bb9`. Listener-retained OpenTelemetry request parents are bounded separately by exact `536105e2` below; exporter queues/backends, durable/cross-node telemetry, automatic age expiry, Admin e2e findings, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `536105e2`: the eighth focused `REQ-HEALTH-003` provider passes two Abilities / 28 steps in three real-calendar repetitions plus eight observability mechanisms. `OpenTelemetryStorageEventListener` retains at most 256 cross-event request parents; a start at capacity records a saturating blocked admission but retains no correlation or parent, and later stages finish standalone. Sequential evidence admits 256 of 257, completes one admitted parent, leaves the blocked terminal parentless, and reuses the freed slot. Sixteen-caller evidence completes 512 starts and terminals with exact 256 admitted/256 blocked/256 completed and zero active, then admits 256 later starts. Failed span setup releases its reservation, and terminal release executes despite stage failure. Count-only `StorageTraceRetentionSource` feeds order-69 `local-storage-trace-retention-health` only on calendar due; the task receives no tracing SDK/exporter authority. A fresh process reports zero without cursor or replay, and real PutObject/GetObject finish with zero active/blocked retention. Full 19-project compilation, eight mechanisms, five current Phase-4 behaviors, application 16, storage infrastructure 141, repository 56, 35 selected health/Admin/context results, Admin 14, Phase 3 static 25, EP-6 7, EP-4 13, security Web/AWS 15+15, multipart Web/restart 33 and AWS 14, physical deletion 1, cluster health 10, control/lease 26, and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-536105e2-health-trace-evidence`; evidence-manifest / packet SHA-256 are `7d8f42e9c0f229026db8b107f83fb7e637bd7494a3b7e96ddc062c894258ee30` / `a57bef5d82d5e8c60ddbd618a93c865470924608e0c5a141bbd11251e90ab99c`. ADR 0101 and exact `c3bf9a22` below separately bound the optional in-memory completed-span recorder; finished-span exporter queues/backends, batch processors, other recorders, automatic age expiry, durable/cross-node telemetry, Admin e2e findings, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `c3bf9a22`: the ninth focused `REQ-HEALTH-003` provider passes two Abilities / 26 steps in three real-calendar repetitions plus eight observability mechanisms. Disabled-by-default property `storage.observability.in-memory-span-recorder.enabled=true` explicitly creates one optional `InMemoryStorageSpanRecorder` and its order-66 health task. One CAS-published immutable state retains the first 256 completed safe spans. Later offers increment saturating blocked/generation evidence and complete without eviction, overwrite, foreground failure, or maintenance signal. Sequential evidence offers 514 records, retains 256, blocks 258, publishes generation 514, preserves the first admitted record, and excludes checked blocked records. Sixteen-caller evidence offers 512, retains at most 256, blocks exactly 256, and overwrites no admitted record. A separate count-only `StorageSpanRecorderRetentionSource` feeds health; task/coordinator reconstruction changes no count or record, a fresh process reports zero without cursor/replay, and missing/false property yields neither recorder nor task. Full 19-project compilation, eight mechanisms, five current Phase-4 behaviors, application 16, storage infrastructure 141, repository 56, 37 selected health/Admin/context results, Admin 14, Phase 3 static 25, EP-6 7, EP-4 13, security Web/AWS 15+15, multipart Web/restart 33 and AWS 14, physical deletion 1, cluster health 10, control/lease 26, and data plane 5 pass. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-c3bf9a22-health-span-recorder-evidence`; evidence-manifest / packet SHA-256 are `c1135e21fe4e1c7c3c234a394179cd0101744be181724fb3c97ce30e7c2377f4` / `a37525458763875b7553f43e6e22c965bc23dab36d58915a0639cf7b063f7da9`. Production-default diagnostic recording, expiry/deletion/rotation/persistence, OpenTelemetry exporter queues/batch processors/backends, other recorders, durable/cross-node telemetry, Admin e2e findings, performance, packaging, sizing, and production readiness remain open;
- exact authorized-host revision `33304b11`: the tenth focused `REQ-HEALTH-003` provider passes one Ability / 20 steps in three real-calendar repetitions. `local-configured-empty-capacity-audit` at order 61 reads only canonical durable capacity-ledger pages of two entries plus one continuation and performs one `ConcurrentHashMap.containsKey` membership check per scanned bucket against a restart-rebuilt committed-reference count index. Its opaque cursor binds configured-capacity and latest-reference process epoch/generation identities. Reconstruction, quota mutation, final-reference deletion, unstable lookup, and terminal dual-identity change remove stale progress/findings as `SOURCE_CHANGED`. Eight pages scan 10 entries, perform 10 lookups, match five configured-empty observations, skip one referenced observation, and publish four exact zero-versus-25/30 blocked findings without creating or correcting accounting authority. One terminal-race mechanism preserves `scanned=1`/one lookup while suppressing finding/cursor. Requirement `822fcfc8`, missing-production RED `c1ea0f7c`, implementation `a48b0ac0`, terminal fence `5cd09e99`, corrected O(1) RED `7507218f`, and accepted `33304b11` preserve requirement-first ordering. All 26 sequential accepted `.157` gates pass: full 19-project test compilation, focused/referenced capacity, complete affected modules, default/Phase-4/Phase-3 contexts, health/Admin, EP-6/EP-4, security/multipart/deletion, real-process cluster health, Ratis control/lease, gRPC data plane, and runtime dependency audit. Checksummed evidence is `/home/paperboy/workspace/.tmp/objectstorage-33304b11-health-configured-empty-capacity-evidence`; source archive, evidence-manifest, and deterministic packet SHA-256 are `ae738565a20e3bf9532083f5fc3fd42dcf1d09231a0fc58f835d70d6565a4db8`, `8f5a02776134729a6349afbad988feeab3c1c46efbb93d03e6ebf4258649eca1`, and `2c9a57eec1e439d51340ccd7ad0e9b5065349ec971ffee3695d47c591d800a95`. Namespace-only buckets without durable ledger entries, correction, cluster accounting, distributed budgets/time, Admin e2e findings, performance, packaging, sizing, and production readiness remain open;
- EP-6 capacity components: 18/18 PASS, including pooled-buffer ownership;
- `REQ-CLUSTER-027`: 2/2 selected scenarios PASS;
- `REQ-CLUSTER-029`: 4/4 selected scenarios PASS;
- `REQ-CLUSTER-035`: 5/5 selected scenarios PASS;
- `REQ-CLUSTER-039`: 18/18 selected scenarios PASS;
- repair-control regression: 22/22 selected scenarios PASS;
- request-isolated `REQ-CLUSTER-019/020`: WebTestClient and AWS CLI examples PASS (4 executed,
  2 tag-filtered);
- exact revision `f0533834` clean MinIO-first matched profile: 2 executed / 16 filtered PASS,
  zero functional/resource failure, and exact post-phase bounded-GC convergence in 45.204 seconds.
  Under equal 4-CPU/768-MiB/512-PID limits, Magrathea led 5/8 GET phases and 1/8 PUT phases;
  this closes current `REQ-PERF-022` bounded capacity characterization only; imposed caps and mixed operations cannot substitute for the host-unrestricted PUT-only gate or establish Java's natural footprint;
- exact revision `e26af4f9` host-unrestricted product-order ABBA profile: selected `REQ-PERF-042` scenario PASS in 28:20 with Magrathea–MinIO–MinIO–Magrathea order, zero CPU/memory/swap/PID/heap/GC/processor caps, zero request/integrity/OOM/restart failure, and exact signed-cleanup plus bounded post-foreground physical convergence. Magrathea led 6/6 matched observations at c1, c4, c8, and c16; geometric throughput ratios were 2.683×, 2.834×, 2.035×, and 1.502×. Resource cost remained materially higher and p99 split 12/24, so the result establishes only the declared signed one-MiB PUT throughput scope.

`REQ-HEALTH-001` remains `@partial` because its broader failed-publication, degraded/corrupt GET,
and abandoned-multipart operation matrix is not yet run. The focused 10,000-operation single-node
isolation and post-foreground calendar-convergence evidence is closed separately by `REQ-HEALTH-010`. Single-node bounded scrub and its read-only Admin report are closed by `REQ-SCRUB-002`
and `REQ-ADMIN-050`; focused device discovery, committed-state local multipart expiry, referenced-bucket capacity audit, configured-empty capacity-ledger audit, provenance-safe state-free multipart cleanup, mounted cluster-process certificate observation, file-audit integrity verification, finite storage-metric identity observation, finite OpenTelemetry request-parent retention, and finite explicitly enabled in-memory span-recorder retention are now separately validated under `REQ-HEALTH-003`, but this does not upgrade its broader catalog or `REQ-HEALTH-004/006`.
`REQ-HEALTH-008` and `REQ-ADMIN-051` close only explicit process-local calendar-freshness readiness:
a required enabled/running calendar is fresh before its first due instant, remains fresh through the
configured tolerance, degrades after a due instant lacks a successful cycle, and recovers only when a
later independently scheduled due cycle succeeds. Focused `REQ-HEALTH-002` lifecycle ownership plus the focused `REQ-HEALTH-003` device-health, committed-state local multipart-expiry, referenced-bucket capacity-audit, configured-empty capacity-ledger audit, provenance-safe state-free multipart, mounted cluster-certificate, file-audit integrity, storage-metrics registry, OpenTelemetry request-parent-retention, and optional span-recorder-retention scenarios are now `@implemented-and-validated`; broad `REQ-HEALTH-003` plus `REQ-HEALTH-006/007` remain conservative. `REQ-HEALTH-004` now has two
`@implemented-and-validated` process-local scenarios: shared numeric quotas, plus signed active-request/shared-AIO pressure,
hard timeout, publication/reader deferral, and CAS immutable-generation fencing. Consensus epoch/destructive-token and
cluster-wide numeric authority remain separate under `REQ-HEALTH-005`. `REQ-HEALTH-005` now has four focused
`@implemented-and-validated` real-process outcomes: post-commit leader-loss/target restart,
in-flight higher-term lease fencing, explicit recovery after a real page timeout, and signed
fixed-voter time for acquisition/recovery. Together they implement finite whole-replica lease
acquisition/completion, committed-term checking, higher-term replacement, non-renewable deadline
cancellation, explicit same-owner/session expired-token recovery, coherent 2-of-3 conservative time,
stale-effect rejection, sanitized observation, and snapshot-schema-9 recovery. Renewable pages and
cross-owner same-term takeover are deliberately prohibited; EC/cleanup leadership, signed time for
other authority, dynamic trust, and cluster-wide numeric budget authority remain open. Certificate chain/path, hostname/SAN, revocation, key matching, listener reload and automated lifecycle, unmarked legacy multipart directories and cluster multipart expiry, namespace-only buckets without durable capacity-ledger entries, automatic capacity correction, audit rotation/retention/compaction/archival, OpenTelemetry finished-span exporter/batch-processor retention, other recorder implementations, automatic span expiry/deletion, production-default diagnostic recording, and durable/cross-node telemetry, per-provider availability/backlog/
integrity policy, aggregate multi-node certificate health, and candidate-versus-baseline ABBA non-inferiority remain open. `REQ-HEALTH-009` and `REQ-ADMIN-052`
separately close the status contract for tasks that are actually registered: pending state is visible
before the first cycle, latest-page counters and exhausted budget are explicit afterwards, and scrub
cursor presence comes from startup/maintenance-owned atomic state. They do not declare absent future
providers available or estimate backlog where no bounded estimator exists.

## Decision

### 1. Requests never dispatch maintenance

No S3, Admin, gRPC request, storage-event listener, repository continuation, or request error handler
may:

- create or mutate a maintenance job solely because the request observed a condition;
- call repair, retirement, healing, scrub, reconciliation, garbage collection, or rebalance work;
- submit to or wake a maintenance executor;
- advance a maintenance cursor;
- create a maintenance timer, worker, queue, or detached subscription.

A PUT performs only the work required to make that PUT authoritative at its promised durability
level. In cluster mode, the required W=2/N=3 foreground replication and consensus reference
publication remain part of the write contract and are not maintenance.

A DELETE removes the authoritative reference but does not reclaim physical bytes. An overwrite
publishes the replacement but does not enqueue its old generation. A failed publication cleans only
resources still exclusively owned by its reactive resource scope; anything already durably
published but unreachable is left discoverable by the calendar job.

A degraded GET may read a remote committed source transiently or fail with a typed unavailable or
integrity outcome. It must not persist a repaired copy, ensure a repair job, or signal repair. An EC
GET may collect committed survivors and reconstruct the response without healing any shard.
Mandatory audit and bounded telemetry may record the request outcome but cannot become a maintenance
trigger.

### 2. Persisted authority replaces request notifications

The system-health job discovers work from state that already survives a process failure:

- latest references and committed manifests identify unreachable local generations;
- upload authority and age-qualified temporary files identify abandoned multipart/staging bytes;
- committed object lengths identify capacity-accounting drift;
- committed manifests, transform descriptors, checksums, key identifiers, and payloads define scrub
  obligations;
- consensus current references define whole-replica and EC shard obligations;
- consensus repair and cleanup jobs define retryable target-local execution;
- retirement fences and deletion tokens remain the only destructive cluster authority;
- configured devices, filesystem facts, certificate validity, audit checkpoints, and bounded
  observability registries define their own non-object health checks.

No correctness obligation may exist only in a process queue populated by traffic. Discovery is
idempotent and uses stable persisted identity. A lost process-local cursor may repeat a bounded page
but cannot lose authoritative work or duplicate an authoritative effect.

### 3. One runtime component owns the calendar

`bootstrap-application` will compose one process-local `SystemHealthMaintenanceCoordinator`. It is
the only component allowed to own a maintenance timer. Health tasks are ordinary bounded use cases;
they own no `@Scheduled` method, `Flux.interval`, `ScheduledExecutorService`, timer, listener, or
self-subscription.

The coordinator uses:

- one UTC cron calendar (`0 */5 * * * *` as the initial proposed default);
- deterministic per-node jitter of at most 30 seconds;
- one timer thread;
- one dedicated maintenance execution worker and at most one pending-cycle slot;
- one active cycle per process;
- skip-on-overlap and skip-on-misfire semantics instead of catch-up queues;
- no immediate startup run: the first cycle waits for its admitted calendar instant;
- bounded lifecycle cancellation and terminal status during shutdown.

Exact `95875074` validates the focused lifecycle structure with consecutive real cron firings: one
calendar executor also schedules the finite cycle deadline, one worker executes the task, overlap is
counted rather than queued, and shutdown gives an active cycle one CAS-protected terminal
`ShutdownCancellation` outcome before clearing the next due identity and finite resources. The
one-second validation cadence is compressed acceptance time only; it creates no manual tick or
product control API. The production cadence, jitter, and duration defaults retain their configured
values. Broader provider and distributed authority remain separate.

### 4. One cycle coordinates a due task catalog

The calendar owner evaluates due task metadata and invokes tasks in dependency-safe order. The
initial catalog is:

| Order | Task family | Current implementation input | Migration outcome |
|---|---|---|---|
| 1 | device, capacity, certificate and catalog health | YAML/device catalogs, filesystem and capacity state | read-only health and bounded reconciliation |
| 2 | whole-replica anti-entropy and durable repair dispatch | `ClusterAntiEntropyScheduler`, `ClusterRepairScheduler` | timer-free page/dispatch tasks |
| 3 | EC shard monitoring and healing | `ClusterEcShardHealingScheduler` | timer-free geometry-fenced task |
| 4 | temporary and stale multipart cleanup | multipart authority and staging roots | age/fence-qualified bounded task |
| 5 | local orphan manifest/artifact collection | `FileSystemArtifactGarbageCollector` and latest references | request-independent paged collection |
| 6 | consensus-authorized EC cleanup | `ClusterEcCleanupScheduler` and worker | timer-free target-local cleanup task |
| 7 | integrity scrub | `FileSystemIntegrityScrubber` | timer-free incremental task |
| 8 | audit verification/rotation and observability retention | audit chain/checkpoints and bounded registries | local file-audit integrity, storage-metric identity bounds, OpenTelemetry request-parent bounds, and optional in-memory span-recorder bounds implemented; audit rotation/retention, finished-span exporter/batch-processor retention, other recorders, automatic expiry/deletion, and default diagnostic recording unavailable |
| 9 | placement/rebalance assessment | committed topology and capacity | report only unless a separate consensus-authorized requirement permits execution |

Exact `33304b11` implements the durable configured-empty capacity subset of order 1 under ADR 0102.
`ConfiguredBucketCapacityAuditSource` publishes canonical ledger pages plus configured epoch/generation
from the lock-free immutable capacity snapshot. `BucketCapacityAuditRepository` returns one O(1)
committed-reference membership result plus reference identity per bucket; its hash-count index rebuilds
from durable references at startup and preserves membership while a sibling key remains. Order-61
`local-configured-empty-capacity-audit` binds both identities into one opaque cursor, checks both at
start, checks reference identity per lookup, and revalidates both before terminal publication. It reports zero-usage drift only and receives no accounting
mutation API or execution resource. Namespace-only buckets without ledger entries, correction, cluster
accounting, distributed budgets/time, and Admin e2e presentation remain open.

Exact `9a31b632` implements only the cluster-process certificate subset of order 1. The provider maps
four existing public control/data leaf/trust paths, never receives key paths, seeks canonical roles
with one lookahead, caps a file at one mebibyte, and shares the cycle inspected-byte budget. Its
schema-1 cursor binds to a hash of role/path configuration; path change, loss, or malformed cursor
safely restarts a finite read-only page. The production warning horizon defaults to 30 days. Temporal
validity uses the process-local UTC clock and cannot establish signed/distributed time, chain/path,
hostname/SAN, revocation, key matching, active listener state, or lifecycle authority.

Exact `485c550d` implements only the local file-audit integrity subset of order 8. The foreground
`FileS3SecurityAuditSink` publishes one immutable committed-prefix snapshot only after exact append
completion. The health provider polls that `AtomicReference`, pins its finite byte boundary and tail,
and reads the file on the lifecycle worker without taking the append monitor. A later append expands
only a later pass and never submits, signals, or wakes maintenance.

The order-67 provider retains one fixed 65,536-byte record buffer plus one 256-byte window and charges
the shared inspected-byte offer. Its forced cursor contains path SHA-256, source session, content
generation, target byte/tail hash, next offset, and previous hash only. Reopen or content-generation
change invalidates progress before a genesis rescan. Source absence, non-regular input, chain mismatch,
oversized/incomplete records, and byte starvation fail closed without audit or cursor advance. A
completed pass removes progress so a later due restarts at genesis; therefore an in-place mutation
behind a partial cursor may be detected only by that later complete pass. This observation confers no
append, rotation, retention, compaction, archival, truncation, audit-record deletion, RPO, upload, repair, external
anchor, cross-node aggregation, or readiness authority.

Exact `220346c9` implements the process-local storage-metric registry subset of order 8 under ADR
0099. The foreground Micrometer listener admits at most 256 original timer keys and 256 original
counter keys. Once a category is full, an unseen key records through one fixed overflow instrument;
already-admitted keys remain usable. The listener publishes only immutable count/capacity/overflow
evidence. Order-68 `local-storage-metrics-registry-health` reads that atomic snapshot only on a due
instant, scans one source, consumes no byte/cursor budget, and maps cumulative blocked offers into a
sanitized finding. It receives no `MeterRegistry`, cannot enumerate or mutate instruments, and no
metric event or status read signals maintenance. Process restart intentionally begins with a fresh
registry and no replay. ADR 0100 separately bounds listener-retained OpenTelemetry request parents;
finished-span exporters, durable/cross-node telemetry, automatic retention deletion, readiness
policy, and Admin e2e presentation remain open.

Exact `536105e2` implements the process-local OpenTelemetry request-parent subset of order 8 under ADR
0100. The foreground listener CAS-admits at most 256 parents between start and terminal events. A
start offered at capacity retains no correlation/parent and its later stage spans finish standalone;
a terminal event ends one admitted parent and immediately frees its slot. Failed span setup releases
its reservation, and terminal completion remains in an outer `finally` around stage publication.
`StorageTraceRetentionSource` publishes only active/maximum/blocked/completed/generation counts.
Order-69 `local-storage-trace-retention-health` reads one atomic source only at a due instant and owns
no cursor or OpenTelemetry object. A fresh process starts at zero without replay. ADR 0101 and exact
`c3bf9a22` separately bound the optional in-memory completed-span recorder. Finished-span exporter
queues/backends, batch processors, other recorders, sampling/transport/backoff, automatic age expiry,
durable/cross-node telemetry, readiness policy, and Admin e2e presentation remain open.

Exact `c3bf9a22` implements only the disabled-by-default optional in-memory span-recorder subset of
order 8 under ADR 0101. Property `storage.observability.in-memory-span-recorder.enabled=true` creates
the recorder and order-66 `local-storage-span-recorder-health`; missing/false creates neither. One
CAS-published immutable state retains the first 256 completed safe spans and counts/drops later offers
without eviction or overwrite. `StorageSpanRecorderRetentionSource` is a separate payload-blind
projection with retained/maximum/blocked/generation counts only. One due reads that source, scans one,
uses zero bytes/cursor, and changes no recorder record or count. A fresh process starts at zero without
replay. The task receives no `StorageSpan` or `StorageSpanRecorder` API. Production-default diagnostic
recording, automatic expiry/deletion/rotation/persistence, OpenTelemetry exporters/batch processors,
other recorder types, durable/cross-node telemetry, readiness, and Admin e2e presentation remain open.

Automatic key rotation, policy mutation, placement change, or destructive repair cannot be inferred
from a health observation. Those actions retain explicit authority and separate requirements.

### 5. Maintenance cannot block the foreground path

Each cycle has an initial proposed maximum of:

- 64 records;
- 16 repairs;
- 64 destructive deletions;
- 256 MiB inspected bytes;
- 30 seconds wall-clock time.

The coordinator checkpoints and ends an incomplete cycle when any bound is reached. Tasks must page
without materializing complete namespaces or complete object sets. `REQ-HEALTH-011` now defines one
local-GC deletion unit as one successfully removed retirement-owned regular file: payload, chunk,
shard, checksum sidecar, content-address index entry, manifest, or legacy pending marker. The
coordinator passes `maximumDeletions` into the timer-free repository page, one budget instance is
shared across every candidate, and each deletion is forced before it is charged. Missing paths and
directory-force calls consume no unit. Reaching the bound retains the obsolete manifest as the
restart-safe retry record and reports `DELETION_LIMIT`, even when the last charged removal completed
a generation, so a later independent discovery page must prove an empty backlog.

The focused one-entry reconstruction scenario proves payload, checksum, and manifest removal in
three separate one-deletion pages followed by an empty page. Refreshed `REQ-HEALTH-010` charges the
384 persisted entries from 128 PLAIN generations in six exact 64-deletion pages followed by an
empty seventh cycle; no page deletes 192 entries under a configured limit of 64. Exact revision `30116c9d` implements the process-local numeric coordinator subset of
`REQ-HEALTH-004`. One cycle-local accountant offers each serial task only its remaining records,
inspected bytes, repairs, and deletions. Accepted task results charge those dimensions; scrub pages
now report their actual inspected-byte count. A provider-local incomplete result remains visible and
does not consume an unreported remainder. When any aggregate dimension reaches zero, later
registered providers receive a synthetic `deferred-cycle-budget` observation without invocation.
One immutable observation publishes task results together with maximum/consumed/remaining counters
and all exhausted shared dimensions. This accounting does not redefine the `REQ-HEALTH-011`
physical-deletion unit or substitute for provider-side fences.

Exact `12f84c03` closes the focused process-local signed-contention portion of `REQ-HEALTH-004`.
The coordinator polls the existing active-S3 counter and lock-free active/queued counters from the
shared finite filesystem-AIO provider only when a due instant or sanitized status read observes
pressure; requests signal no maintenance resource. At the configured threshold, a due instant skips
before cycle/task/worker activation. Mid-provider publication state is atomic, and the local
immutable-generation fence uses finite per-manifest CAS states so reader-held retirement returns
immediately. The sole lifecycle timeout cancels a timer-free overrun and leaves work repeatable for
a later independent cycle. No throughput result follows from the disclosed release-to-terminal p99.

No task may use `Integer.MAX_VALUE`, an unbounded executor queue, global `boundedElastic`, or the
foreground filesystem AIO executor for its own dispatch. Maintenance uses non-blocking/try-style
per-artifact fencing. An active read, publication, changed local generation, missing local fence, or
foreground pressure causes skip/defer/rejection; a request never waits for a maintenance-held
namespace-wide or process-wide lock. ADR 0103 now supplies focused signed time for whole-replica
lease acquisition/recovery only. Other consensus epoch/destructive-token changes and cluster-wide
numeric sharing remain separately governed by the partial cluster scope of `REQ-HEALTH-005`.

### 6. Cluster work avoids a thundering herd

Every process has one calendar owner. Whole-replica global discovery first requires local
leader-ready admission and then one finite consensus lease for the task. The lease binds due identity,
stable owner UUID, process session, hard non-renewable deadline, the actual Ratis log-entry term,
and a monotonic token. ADR 0103 requires Acquire and RecoverExpired to carry a canonical command-bound
proof signed by a coherent two-of-three fixed-voter subset; deterministic apply uses the earliest
selected instant and no local wall clock. The state machine rejects a declared term that differs from
the commit term; a higher committed term can replace an active old-term lease, and only its exact
active token can create a repair obligation or complete the page. The leader checks named remote
targets through a finite one-worker/16-queue UUID-bound-mTLS status-only probe. Followers publish
`SKIPPED_NOT_LEADER` without scanning. Repair execution remains independently filtered by the
committed target UUID; client traffic never resumes progress.

Exact `3b8c629f` validates stable discovery followed by leader loss after job commit. Exact
`5c042950` additionally validates a live old leader paused after a missing-target probe, ordinary
leadership transfer, higher-term token replacement, rejection of the old ensure, successor ensure,
target-local completion, source loss, and exact S3/Admin outcomes. Snapshot schema 9 persists current
lease and exact command replays without payload. Exact `7d0204b7` additionally validates a real
non-renewable page timeout, `EXPIRED_RECOVERY_REQUIRED`, explicit exact-token recovery by the same
owner/session in the same term, monotonic `RECLAIMED_EXPIRED` authority, and stale delayed-effect
rejection. Exact `0e24a4ec` and ADR 0103 replace caller-local expiry time with command-bound fixed-voter
X.509 attestations, deterministic coherent 2-of-3 selection, conservative earliest time, fail-closed
trust/skew validation, and sanitized persisted/Admin evidence. Renewable pages and cross-owner
same-term takeover are prohibited; EC/cleanup discovery leasing, other signed-time consumers,
dynamic trust, and cluster-wide numeric authority remain unimplemented/unvalidated.
Existing canonical repair identities, claim generations, process-session fencing, topology/policy
epochs, retirement records, deletion tokens, and exact completion rules remain authoritative.

### 7. Maintenance status is an operator contract

The Admin backend-status provider exposes a sanitized `maintenance` section containing:

- configured calendar/time zone, finite maximum cycle duration, and next due instant;
- last start, completion, successful completion, failed-cycle count, and timeout count;
- active, skipped-overlap, overdue, paused-for-pressure, and shutdown state;
- sanitized current discovery lease plus explicit expiry-required/recovered/failure counters;
- provider availability and checkpoint presence per task;
- bounded backlog estimate, scanned/fixed/deleted/skipped/blocked/failed counts;
- exhausted budget and last failure category.

`REQ-HEALTH-008` implements the first explicit policy: when
`storage.health.readiness-required=true`, a disabled or stopped calendar is immediately not-ready; an
enabled calendar becomes overdue only after `lastDue + overdueTolerance` lacks a matching successful
due identity. Completion timestamps alone cannot clear a later skipped due instant. A pure UTC policy
uses strict later-than boundary semantics, and a subsequent independently scheduled successful due
clears the condition. The default required policy uses five minutes; an intentionally disabled
calendar must explicitly set readiness enforcement false if the process is still intended to serve.
`AdminReadinessContributor` composes this atomic state into public `/admin/ready`; it performs no
filesystem access and cannot call, queue, signal, or advance a task. Backend status carries the same
sanitized fields.

Every registered task now contributes a constant or atomic-only `ProviderSnapshot`; status always
contains provider availability, cursor support/presence, honest numeric-or-`not-estimated` backlog,
`pending-first-run`/`observed`/`deferred-cycle-budget` execution state, latest-page counters including
inspected bytes, last failure category, incomplete state, and provider-local exhausted budget. A
separate immutable cycle-budget section reports aggregate maximum, consumed, and remaining numeric
quotas plus every exhausted shared dimension. Status catches provider-snapshot failure by category without preserving
its message, rejects duplicate registered task IDs before starting timer/worker resources, and never
calls a task. Scrub reports cursor presence from its constructor/maintenance-updated atomic flag rather
than reading the cursor file on an Admin path.

Absent future-provider catalog entries plus critical backlog, integrity, capacity, and
missing-provider readiness policies remain separate and unimplemented under broad `REQ-HEALTH-006`. Liveness is not failed merely because maintenance reports
a recoverable task error. Bucket/object names, payloads, credentials, signatures, key material, and
filesystem roots never enter maintenance status, readiness labels, or logs.

## Migration plan

### Outcome 1: single-node foreground isolation and scheduled convergence

Refresh `REQ-PERF-014`, `REQ-PERF-039`, `REQ-PERF-040`, and comparative convergence wording before
implementation. Then:

1. remove every `retirementService.retire(...)` call from PUT, DELETE, and error continuations;
2. remove `FileSystemArtifactRetirementService` and its request-fed worker/retry queues;
3. retain reference/manifest authority so obsolete and failed generations remain discoverable;
4. convert garbage collection to a bounded timer-free task with paging and try-style read/publication
   fences;
5. move unlimited startup orphan reconciliation into the scheduled task, retaining only minimum
   startup reconstruction needed before requests are safe;
6. prove overwrite/delete/failure leave correct S3 authority before the calendar and exact physical
   convergence after an explicit admitted cycle.

### Outcome 2: cluster recovery without request activation

Refresh `REQ-CLUSTER-019/020/027/029/035/039` before implementation. Then:

1. remove `repairMissingBeforeResponse` and `scheduleAfterIntegrityFailure` from GET;
2. provide transient degraded reads or typed failure without target publication;
3. split repair, anti-entropy, EC healing, and EC cleanup classes into timer-free bounded tasks;
4. remove `signalCommittedWork` and all immediate first scans;
5. compose those tasks through the one calendar owner while preserving consensus identity, fencing,
   retry, and target-local authority;
6. validate node loss, restart, leader change, overdue cycles, and recovery with real isolated JVMs,
   real mTLS, S3 listeners, Admin status, and filesystem inspection.

The focused whole-replica subset of item 6 is complete in four bounded outcomes. Exact `3b8c629f`
validates stable-term discovery, persisted READY authority, later-term election, target restart,
target-local completion, source loss, and exact S3 readback. Exact `5c042950` validates finite
consensus page authority, higher-term replacement while the old JVM remains alive mid-page,
old-token rejection, successor ensure, target-local completion, snapshot-schema-9 recovery, and exact
S3/Admin outcomes. Exact `7d0204b7` validates real deadline cancellation followed by explicit
same-owner/session expired-token recovery and stale delayed-effect rejection. Exact `0e24a4ec` and
ADR 0103 validate signed fixed-voter time, one skewed signer exclusion, deterministic replay, exact
recovery binding, and sanitized evidence. Both client modes pass all four outcomes. Renewable pages
and cross-owner same-term takeover are not supported; EC/cleanup leadership, signed time for other
consumers, dynamic trust, overdue cluster policy, and generalized recovery remain future work.

### Outcome 3: complete health catalog and operator evidence

The single-node integrity scrub is now timer-free, bounded, restart-resumable, calendar-owned, and
connected to a sanitized read-only Admin provider. Required calendar freshness now degrades and recovers Admin readiness through atomic coordinator
state without request activation. Registered local GC/scrub tasks now appear truthfully before their
first cycle and after each observed page; providers with no estimator say `not-estimated`. Add bounded
temporary/multipart, capacity, audit, certificate/device, and observability-retention providers one at
a time. An absent provider remains
explicitly unavailable. Connect each additional real report and the Admin UI only after its provider
has semantic evidence.

### Outcome 4: foreground non-regression

Before production changes, reproduce a clean current-HEAD signed PUT baseline on an authorized host.
After each outcome, run candidate-versus-baseline ABBA with maintenance outside measured phases and
with exact scheduler/thread/queue counters. Predeclare throughput and p99 non-inferiority margins at
concurrency 1/4/8/16. Run pinned MinIO under the same recorded protocol and disclose CPU, RSS,
process/task count, block I/O, retries, integrity, and cleanup. Preserve the historical 12/12
unrestricted directional result as evidence, not as a general competitive claim.

## Required validation

No Maven or backend process was used to create this ADR. Implementation acceptance requires:

1. static architecture checks proving no S3 handler/repository/request filter can reference a
   maintenance coordinator, task, worker dispatch, or wake-up API;
2. deterministic fake-clock calendar tests for jitter, due calculation, overlap, misfire, pressure,
   cancellation, and shutdown;
3. component tests for page, byte, time, repair, deletion, queue, and cursor bounds;
4. a real-listener run containing at least 10,000 PUT/GET/DELETE operations while scheduling is
   deliberately disabled, with zero maintenance submission/wake-up/thread growth;
5. explicit later calendar admission that discovers and converges the accumulated single-node work;
   cluster convergence remains a separate real multi-node gate;
6. concurrent foreground load proving requests never wait for a maintenance lock and recording p99;
7. restart and leader-change validation with persisted jobs/cursors and no request needed to resume;
8. the authorized-host product-order Magrathea/MinIO gate described by `REQ-PERF-042`, followed separately by the candidate-versus-baseline non-inferiority gate described by `REQ-HEALTH-007`.

## Consequences

- Request throughput and latency no longer depend on cleanup/healing executor activation or disk
  force contention caused by request-fed retirement.
- Physical garbage, corruption, or under-replication may remain until the next admitted cycle; status,
  backlog policy, storage reserve, and calendar SLOs therefore become mandatory.
- A failed calendar is visible and retryable from persisted authority rather than hidden behind
  traffic-dependent progress.
- Existing worker algorithms and consensus state can be reused, but their self-owned scheduling and
  request-facing activation APIs must be removed rather than wrapped.
- ADR 0093 remains historical evidence that the foreground path can operate without retirement
  workers. Its decision that production retirement stays request-fed and enabled by default is
  superseded by this target.
- The accepted 2026-08-11 MinIO result remains revision- and envelope-specific. Current `REQ-PERF-042`
  product-order ABBA evidence supersedes it for the declared workload, but neither result is generalized
  beyond signed unique-key one-MiB PUT throughput; candidate-versus-baseline `REQ-HEALTH-007` remains open.
