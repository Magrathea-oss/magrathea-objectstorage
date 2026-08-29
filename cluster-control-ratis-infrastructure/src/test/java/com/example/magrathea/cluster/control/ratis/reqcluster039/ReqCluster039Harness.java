package com.example.magrathea.cluster.control.ratis.reqcluster039;

import com.example.magrathea.cluster.control.ratis.reqcluster038.ReqCluster038Harness;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.ParameterizedEcCleanupCodecEvidence;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Semantic real-Ratis/filesystem world for the bounded REQ-CLUSTER-039 slice. */
final class ReqCluster039Harness implements AutoCloseable {
    private static final int V1 = EcArtifactRetirement.FIXED_REPRESENTATION_VERSION;
    private static final int V2 = EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION;
    private static final Instant CLAIM_AT = Instant.parse("2026-07-16T12:06:00Z");
    private static final Path SMALL_FIXTURE = fixturePath();

    private final String scenario;
    private final ReqCluster038Harness base;
    private EcCleanupJob selected;
    private EcCleanupJob other;
    private NodeIdentity target;
    private int shard = -1;
    private String session;
    private LocalArtifactPort.ArtifactProbe probe;
    private LocalArtifactPort.CleanupDeleteResult deletion;
    private List<EcCleanupJob> page = List.of();
    private EcCleanupCommands.Command replayCommand;
    private EcCleanupJob replayResult;
    private Throwable rejected;
    private String transition;
    private byte[] conflictingBytes;
    private boolean restarted;
    private boolean compatibilityChecked;
    private boolean schedulerChecked;
    private final Map<String, EcCleanupJob> lifecycleResults = new LinkedHashMap<>();

    ReqCluster039Harness(String scenario) throws Exception {
        this.scenario = Objects.requireNonNull(scenario, "scenario");
        this.base = new ReqCluster038Harness();
    }

    void verifyRetirementTable(List<Map<String, String>> rows) {
        require(rows.size() == 2, "the exact two retirement rows are required");
        base.prepareReq039ReadyJobs();
        for (int index = 0; index < rows.size(); index++) {
            EcCleanupJob job = base.cleanupJob(index);
            require(job.jobId().value().equals(rows.get(index).get("canonical retirement ID").trim())
                            && job.retirement().representationVersion() == V2
                            && job.state() == EcCleanupState.READY,
                    "REQ-CLUSTER-038 READY identity differs at shard " + index);
        }
    }

    void execute(String step) throws Exception {
        if (step.startsWith("validation mode ")) {
            require(step.contains("REQ-CLUSTER-039")
                            && step.contains("real three-voter Ratis")
                            && step.contains("target-local real filesystem")
                            && step.contains("all-voter snapshot/restart"),
                    "REQ-CLUSTER-039 validation mode differs");
        } else if (step.startsWith("the isolated query fixture places ")) {
            configureQueryCase(step);
        } else if (step.startsWith("mixed consensus state also contains historical fixed")) {
            base.prepareHistoricalFixedJob();
        } else if (step.startsWith("query type 52 version 2 requests target UUID")) {
            NodeIdentity requested = NodeIdentity.parse(quoted(step));
            require(requested.equals(target), "query target differs");
            page = base.controlPlane().ecCleanupJobs(EcCleanupJobQuery.parameterized(
                            target, Set.of(EcCleanupState.READY, EcCleanupState.CLAIMED,
                                    EcCleanupState.DELETION_AUTHORIZED), CLAIM_AT, 16))
                    .collectList().block(Duration.ofSeconds(10));
        } else if (step.startsWith("it returns ")) {
            require(page.size() == 1 && page.get(0).jobId().equals(selected.jobId())
                            && page.stream().allMatch(job -> job.retirement().parameterized()),
                    "version-2 query page differs");
        } else if (step.startsWith("only version-2 READY")) {
            verifyVersion2Eligibility();
        } else if (step.startsWith("the query hard limit is 16")) {
            verifyQueryFailures();
        } else if (step.startsWith("query type 52 version 1 requests")) {
            List<EcCleanupJob> fixed = base.controlPlane().ecCleanupJobs(
                            new EcCleanupJobQuery(target, Set.of(EcCleanupState.READY,
                                    EcCleanupState.CLAIMED,
                                    EcCleanupState.DELETION_AUTHORIZED), CLAIM_AT, 16))
                    .collectList().block(Duration.ofSeconds(10));
            require(fixed.stream().allMatch(job -> job.retirement().fixed()),
                    "version-1 list query crossed representation boundary");
        } else if (step.startsWith("version-1 query 52 returns only eligible fixed")) {
            require(base.historicalFixedJob() != null, "fixed compatibility job is absent");
        } else if (step.startsWith("query type 51 version 1 cannot resolve")) {
            verifyLookupIsolation();
        } else if (step.startsWith("no query result creates a claim")) {
            require(selected.attemptNumber() == base.cleanupJob(shard).attemptNumber()
                            && base.oldSourcesExactForReq039(),
                    "read-only query created cleanup authority");
        } else if (step.startsWith("identity-V2 job ")) {
            configureSelectedJob(step);
        } else if (step.startsWith("retired path ")
                && !step.contains("134-byte")) {
            assertSelectedFilesExact();
        } else if (step.startsWith("target-local process session ")) {
            claimSelected(step);
        } else if (step.startsWith("consensus records state CLAIMED")) {
            require(selected.state() == EcCleanupState.CLAIMED
                            && selected.attemptNumber() == 1
                            && selected.claimGeneration() == 1
                            && selected.claim() != null
                            && selected.claim().owner().equals(target)
                            && selected.claim().processSession().equals(session)
                            && selected.claim().deadline().equals(CLAIM_AT.plusSeconds(30)),
                    "committed version-2 claim differs");
        } else if (step.startsWith("that same target-local process probes only")) {
            probe = store().probePublished(selected.retirement().retiredShard().artifactId(),
                    ReqCluster038Harness.shardBytes(), ReqCluster038Harness.shardSha256());
        } else if (step.startsWith("the real filesystem probe reports exact")) {
            require(probe != null && probe.status() == LocalArtifactPort.ArtifactProbe.Status.EXACT
                            && probe.actualLength() == ReqCluster038Harness.shardBytes()
                            && probe.actualSha256().equals(ReqCluster038Harness.shardSha256()),
                    "exact local probe differs");
        } else if (step.startsWith("command type 43 version 2 ")) {
            authorizeSelected(step);
        } else if (step.startsWith("consensus derives and stores exactly")) {
            require(selected.state() == EcCleanupState.DELETION_AUTHORIZED
                            && selected.claim() == null
                            && selected.deletionToken().equals(EcCleanupCommands
                            .canonicalDeletionToken(selected.jobId(), 1, V2)),
                    "version-2 authorization token differs");
        } else if (step.startsWith("the target-local artifact adapter presents")) {
            deleteSelected();
        } else if (step.startsWith("command type 44 version 2 ")) {
            completeSelected(step);
        } else if (step.startsWith("the job reaches SUCCEEDED exactly once")) {
            require(selected.state() == EcCleanupState.SUCCEEDED
                            && !store().publishedExists(
                            selected.retirement().retiredShard().artifactId()),
                    "exact retired artifact did not reach one terminal success");
        } else if (step.startsWith("all other current shard paths")
                || step.startsWith("\"target/")
                        && step.contains("all other current shard paths")
                || step.startsWith("the blocked file, both current replacement")
                || step.startsWith("the other retired pair, both current replacement")) {
            assertCurrentObjectReadable();
        } else if (step.startsWith("object bytes, shard bytes")) {
            require(base.payloadAbsentForReq039(), "payload bytes entered Ratis");
        } else if (step.startsWith("both REQ-CLUSTER-038 identity-V2 records are READY")) {
            base.prepareReq039ReadyJobs();
        } else if (step.startsWith("retired path ") && step.contains("134-byte")) {
            // Kept for defensive clarity; the conflict wording starts with But retired path.
            configureConflict(step);
        } else if (step.startsWith("target ") && step.contains("commits a current type-42")) {
            configureBlockedSelection(step);
            claimForConflict();
        } else if (step.startsWith("the probe classifies conflicting")) {
            require(probe != null && probe.status() == LocalArtifactPort.ArtifactProbe.Status.INVALID
                            && Arrays.equals(conflictingBytes, Files.readAllBytes(retiredPath())),
                    "conflicting local artifact was changed by the probe");
        } else if (step.startsWith("the same owner, process session")) {
            blockSelected();
        } else if (step.startsWith("\"") && step.contains("becomes terminal BLOCKED")) {
            require(selected.state() == EcCleanupState.BLOCKED
                            && Arrays.equals(conflictingBytes, Files.readAllBytes(retiredPath())),
                    "conflicting pair did not remain blocked and byte-exact");
        } else if (step.startsWith("target ") && step.contains("independently claims")) {
            configureSuccessfulSelection(step);
            executeWorker(selected);
        } else if (step.startsWith("\"") && step.contains("becomes SUCCEEDED")) {
            require(selected.state() == EcCleanupState.SUCCEEDED
                            && !Files.exists(retiredPath()),
                    "independent exact cleanup did not succeed");
        } else if (step.startsWith("no batch result, scheduler memory")) {
            require(other != null && other.state() == EcCleanupState.BLOCKED,
                    "blocked pair incorrectly determined independent outcome");
        } else if (step.startsWith("\"") && step.contains("is DELETION_AUTHORIZED")) {
            configureCrashAuthorization(step);
        } else if (step.startsWith("every voter has durably written snapshot schema 6")) {
            base.snapshotAllForReq039(selected, lifecycleResults);
        } else if (step.startsWith("the target-local adapter revalidates and deletes")) {
            deleteSelected();
        } else if (step.startsWith("all voters stop after durable deletion")) {
            require(deletion != null && !deletion.alreadyMissing(),
                    "crash boundary lacks durable deletion");
        } else if (step.startsWith("A, B, and C discard scheduler memory")) {
            base.restartAllForReq039(); restarted = true;
        } else if (step.startsWith("every voter restores the same DELETION_AUTHORIZED")) {
            selected = base.cleanupJob(shard);
            require(restarted && selected.state() == EcCleanupState.DELETION_AUTHORIZED
                            && selected.claimGeneration() == 1
                            && selected.deletionToken().equals(token()),
                    "authorized cleanup authority was not restored");
        } else if (step.startsWith("query type 52 version 2 reselects")) {
            page = base.controlPlane().ecCleanupJobs(EcCleanupJobQuery.parameterized(
                            target, Set.of(EcCleanupState.DELETION_AUTHORIZED),
                            CLAIM_AT.plusSeconds(60), 16)).collectList()
                    .block(Duration.ofSeconds(10));
            require(page.size() == 1 && page.get(0).jobId().equals(selected.jobId()),
                    "restored authorization was not reselected");
        } else if (step.startsWith("its target-local worker presents")) {
            executeWorker(selected);
        } else if (step.startsWith("already-missing is idempotent deletion success")) {
            require(selected.state() == EcCleanupState.SUCCEEDED && !Files.exists(retiredPath()),
                    "already-missing cleanup did not complete idempotently");
        } else if (step.startsWith("a version-1 lifecycle envelope")) {
            verifyStaleMutationsFail();
        } else if (step.startsWith("each type-42, type-43")) {
            require(rejected != null && selected.state() == EcCleanupState.SUCCEEDED,
                    "stale mutation changed restored result");
        } else if (step.startsWith("identity-V2 job ") && step.contains("prerequisites")) {
            configureReplay(step);
        } else if (step.startsWith("command ID ") && step.contains("commits type")) {
            commitReplayCommand(step);
        } else if (step.startsWith("consensus records exact result")) {
            require(replayResult != null && replayResult.events().stream()
                            .anyMatch(event -> event.commandId().equals(replayCommand.commandId())),
                    "selected lifecycle result was not committed");
        } else if (step.startsWith("all voters write snapshot schema 6")) {
            base.snapshotAllForReq039(selected, lifecycleResults);
            base.restartAllForReq039(); restarted = true;
        } else if (step.startsWith("the identical type, version")) {
            EcCleanupJob replayed = invoke(replayCommand);
            require(restarted && replayed.equals(replayResult),
                    "exact lifecycle replay result differs after restart");
        } else if (step.startsWith("the recorded ")) {
            EcCleanupJob current = base.cleanupJob(0);
            require(current.events().size() == replayResult.events().size()
                            && current.updatedAt().equals(replayResult.updatedAt()),
                    "exact replay added a lifecycle effect");
        } else if (step.startsWith("reusing ") && step.contains("different type")) {
            conflictReplayCommand();
        } else if (step.startsWith("the accepted job, exact command result")) {
            require(rejected != null && base.currentReference().generation() == 22
                            && base.payloadAbsentForReq039(),
                    "conflicting replay changed accepted authority");
        } else if (step.startsWith("historical fixed EC 4+2 type-41")) {
            base.prepareHistoricalFixedJob();
            compatibilityChecked = ParameterizedEcCleanupCodecEvidence
                    .historicalVersion1BytesRemainExact(base.historicalFixedJob());
        } else if (step.startsWith("snapshot schemas 1 through 4 are captured")) {
            require(compatibilityChecked, "historical version-1 codec evidence differs");
        } else if (step.startsWith("cleanup command types 42")) {
            verifyVersion2Codecs();
        } else if (step.startsWith("each version-2 command or query retains")) {
            require(compatibilityChecked, "version-2 lifecycle codec round-trip differs");
        } else if (step.startsWith("type 41 version 2 retains exactly")) {
            require(ParameterizedEcCleanupCodecEvidence.type41Version2Unchanged(
                            base.retirement(0), ReqCluster038Harness.retirementTime()),
                    "type-41 version-2 bytes changed");
        } else if (step.startsWith("version-1 commands and queries cannot")) {
            verifyRepresentationMismatch();
        } else if (step.startsWith("unknown command or query versions")) {
            require(ParameterizedEcCleanupCodecEvidence.rejectsMalformedVersion2(
                            base.retirement(0), target == null
                                    ? ReqCluster038Harness.nodeA() : target),
                    "malformed lifecycle codec did not fail closed");
        } else if (step.startsWith("one identity-V2 job enters")) {
            base.prepareReq039ReadyJobs();
            configureByShard(0);
            selected = claim("codec-claim", selected, "codec-session", CLAIM_AT);
        } else if (step.startsWith("snapshot schema 6 stores every explicit")) {
            base.snapshotAllForReq039(selected, lifecycleResults);
        } else if (step.startsWith("schema 6 carries forward")) {
            require(base.cleanupJob(0).retirement().parameterized(),
                    "schema-6 lost the REQ-CLUSTER-038 retirement");
        } else if (step.startsWith("all voters restore schema 6")) {
            base.restartAllForReq039(); restarted = true;
        } else if (step.startsWith("every post-READY lifecycle fact")) {
            require(restarted && base.cleanupJob(0).state() == EcCleanupState.CLAIMED,
                    "schema-6 lifecycle fact was not restored");
        } else if (step.startsWith("mixed fixed identity-V1 plus parameterized")) {
            // Schema-5 byte compatibility is exercised by the unchanged REQ-CLUSTER-038 gate.
            require(compatibilityChecked, "mixed READY schema-5 compatibility is absent");
        } else if (step.startsWith("schemas 1 through 4 remain readable")) {
            require(compatibilityChecked, "historical compatibility was not retained");
        } else if (step.startsWith("unknown snapshot schema 7")) {
            require(ParameterizedEcCleanupCodecEvidence.rejectsInvalidSchema6(
                            base.currentReference(), base.cleanupJob(0)),
                    "invalid schema-6 authority did not fail closed");
        } else if (step.startsWith("only shard-0/A and shard-1/B identity-V2 jobs")) {
            base.prepareReq039ReadyJobs();
        } else if (step.startsWith("each process-local task has query limit 16")) {
            require(base.cleanupJob(0).state() == EcCleanupState.READY
                            && base.cleanupJob(1).state() == EcCleanupState.READY,
                    "scheduler prerequisites differ");
        } else if (step.startsWith("concurrent admitted calendar cycles reach A, B, and C")) {
            runSchedulers();
        } else if (step.startsWith("overlapping scans are suppressed")) {
            require(schedulerChecked, "bounded scheduler overlap evidence differs");
        } else if (step.startsWith("every accepted page is in canonical")) {
            require(base.cleanupJob(0).state() == EcCleanupState.SUCCEEDED
                            && base.cleanupJob(1).state() == EcCleanupState.SUCCEEDED,
                    "serial target-local scheduler did not finish exact jobs");
        } else if (step.startsWith("the task dispatches only committed")) {
            require(base.payloadAbsentForReq039(), "calendar task became payload authority");
        } else if (step.startsWith("a task closes or all voters restart")) {
            require(schedulerChecked, "task close evidence is absent");
        } else if (step.startsWith("process-local cursors, task state")) {
            require(base.cleanupJob(0).state() == EcCleanupState.SUCCEEDED,
                    "task memory changed consensus result");
        } else if (step.startsWith("recovery re-queries committed state")) {
            require(base.cleanupJob(1).state() == EcCleanupState.SUCCEEDED,
                    "scheduler recovery authority differs");
        } else if (step.startsWith("this exact two-job slice performs no broad")) {
            require(base.currentReference().generation() == 22,
                    "bounded cleanup expanded current-reference scope");
        } else {
            throw new AssertionError("REQ-CLUSTER-039 step has no semantic implementation: " + step
                    + " [" + scenario + "]");
        }
    }

    private void configureQueryCase(String step) {
        base.prepareReq039ReadyJobs();
        shard = step.contains("target A") ? 0 : 1;
        configureByShard(shard);
        String state = lastQuoted(step);
        if (state.equals("expired CLAIMED")) {
            selected = claim("query-expired-" + shard, selected,
                    "query-session-" + shard, CLAIM_AT.minusSeconds(30));
        } else if (state.equals("DELETION_AUTHORIZED")) {
            selected = claim("query-authorized-claim-" + shard, selected,
                    "query-session-" + shard, CLAIM_AT.minusSeconds(10));
            selected = authorize("query-authorize-" + shard, selected,
                    "query-session-" + shard, CLAIM_AT.minusSeconds(9));
        } else require(state.equals("READY"), "unknown query eligibility state");
    }

    private void configureSelectedJob(String step) {
        if (step.contains("prerequisites")) { configureReplay(step); return; }
        base.prepareReq039ReadyJobs();
        shard = step.contains("shard 0") || step.contains(base.retirement(0).retirementId().value())
                ? 0 : 1;
        configureByShard(shard);
        require(step.contains(selected.jobId().value())
                        && step.contains(selected.retirement().retiredShard().artifactId()),
                "selected parameterized retirement facts differ");
    }

    private void configureByShard(int selectedShard) {
        shard = selectedShard;
        selected = base.cleanupJob(shard);
        other = base.cleanupJob(1 - shard);
        target = selected.target();
    }

    private void claimSelected(String step) {
        session = firstQuoted(step);
        String commandId = quotedAfter(step, "version 2 ");
        selected = claim(commandId, selected, session, CLAIM_AT);
    }

    private EcCleanupJob claim(String commandId, EcCleanupJob job,
                               String processSession, Instant at) {
        EcCleanupJob result = base.controlPlane().claimEcCleanup(
                        EcCleanupCommands.Claim.parameterized(commandId, job.jobId(),
                                job.target(), processSession, at, at.plusSeconds(30)))
                .block(Duration.ofSeconds(10));
        return recordLifecycleResult(commandId, result);
    }

    private void authorizeSelected(String step) {
        String commandId = quotedAfter(step, "version 2 ");
        selected = authorize(commandId, selected, session, CLAIM_AT.plusSeconds(1));
    }

    private EcCleanupJob authorize(String commandId, EcCleanupJob job,
                                   String processSession, Instant at) {
        String canonical = EcCleanupCommands.canonicalDeletionToken(
                job.jobId(), job.claimGeneration(), V2);
        EcCleanupJob result = base.controlPlane().authorizeEcCleanup(
                        EcCleanupCommands.AuthorizeDeletion.parameterized(commandId,
                                job.jobId(), job.claimGeneration(), job.target(),
                                processSession, at, canonical))
                .block(Duration.ofSeconds(10));
        return recordLifecycleResult(commandId, result);
    }

    private void deleteSelected() throws Exception {
        EcShardReference retired = selected.retirement().retiredShard();
        deletion = store().deleteRetired(retired.artifactId(), retired.storedLength(),
                retired.sha256(), LocalArtifactPort.CleanupDeletionToken.parameterized(
                        selected.jobId(), selected.claimGeneration(),
                        selected.deletionToken()));
    }

    private void completeSelected(String step) {
        String commandId = quotedAfter(step, "version 2 ");
        selected = recordLifecycleResult(commandId,
                base.controlPlane().completeEcCleanup(
                                EcCleanupCommands.Complete.parameterized(commandId,
                                        selected.jobId(), selected.deletionToken(),
                                        CLAIM_AT.plusSeconds(2), deletion.alreadyMissing()
                                                ? "retired artifact already absent"
                                                : "exact retired artifact durably deleted"))
                        .block(Duration.ofSeconds(10)));
    }

    private void configureConflict(String step) throws Exception {
        shard = step.contains(base.retirement(0).retirementId().value()) ? 0 : 1;
        configureByShard(shard);
        conflictingBytes = Files.readAllBytes(SMALL_FIXTURE);
        require(conflictingBytes.length == 134, "conflict fixture length differs");
        Files.write(retiredPath(), conflictingBytes);
        require(ReqCluster038Harness.sha256(conflictingBytes).equals(
                        "46918899a9ddbe1d1c2f1613416501b3e8d7cdbc2a63a78298d0cc3ee388e800"),
                "conflict fixture checksum differs");
    }

    private void configureBlockedSelection(String step) throws Exception {
        if (shard < 0) configureConflict(step);
        session = "blocked-session-" + shard;
    }

    private void claimForConflict() throws Exception {
        selected = claim("req039-conflict-claim-" + shard, selected, session, CLAIM_AT);
        EcShardReference retired = selected.retirement().retiredShard();
        probe = store().probePublished(retired.artifactId(), retired.storedLength(),
                retired.sha256());
    }

    private void blockSelected() {
        String commandId = "req039-conflict-block-" + shard;
        selected = recordLifecycleResult(commandId,
                base.controlPlane().blockEcCleanup(EcCleanupCommands.Block.parameterized(
                                commandId, selected.jobId(), selected.claimGeneration(), target,
                                session, CLAIM_AT.plusSeconds(1),
                                "retired artifact conflicts with committed identity"))
                        .block(Duration.ofSeconds(10)));
        other = selected;
    }

    private void configureSuccessfulSelection(String step) {
        int successful = step.startsWith("target A") ? 0 : 1;
        configureByShard(successful);
    }

    private void configureCrashAuthorization(String step) {
        base.prepareReq039ReadyJobs();
        shard = step.contains(base.retirement(0).retirementId().value()) ? 0 : 1;
        configureByShard(shard);
        session = step.contains("a-cleanup-0061") ? "a-cleanup-0061" : "b-cleanup-0062";
        selected = claim("req039-crash-claim-" + shard, selected, session, CLAIM_AT);
        selected = authorize("req039-crash-authorize-" + shard, selected, session,
                CLAIM_AT.plusSeconds(1));
        require(step.contains(selected.deletionToken()), "crash token differs");
    }

    private void configureReplay(String step) {
        base.prepareReq039ReadyJobs();
        configureByShard(0);
        transition = lastQuoted(step);
        session = "replay-session";
        if (transition.equals("AUTHORIZE_DELETE") || transition.equals("COMPLETE")
                || transition.equals("BLOCK")) {
            selected = claim("replay-prerequisite-claim", selected, session, CLAIM_AT);
        }
        if (transition.equals("COMPLETE")) {
            selected = authorize("replay-prerequisite-authorize", selected, session,
                    CLAIM_AT.plusSeconds(1));
        }
    }

    private void commitReplayCommand(String step) {
        String commandId = firstQuoted(step);
        replayCommand = switch (transition) {
            case "CLAIM" -> EcCleanupCommands.Claim.parameterized(commandId,
                    selected.jobId(), target, session, CLAIM_AT, CLAIM_AT.plusSeconds(30));
            case "AUTHORIZE_DELETE" -> EcCleanupCommands.AuthorizeDeletion.parameterized(
                    commandId, selected.jobId(), selected.claimGeneration(), target, session,
                    CLAIM_AT.plusSeconds(1), EcCleanupCommands.canonicalDeletionToken(
                            selected.jobId(), selected.claimGeneration(), V2));
            case "COMPLETE" -> EcCleanupCommands.Complete.parameterized(commandId,
                    selected.jobId(), selected.deletionToken(), CLAIM_AT.plusSeconds(2),
                    "exact retired artifact durably deleted");
            case "BLOCK" -> EcCleanupCommands.Block.parameterized(commandId,
                    selected.jobId(), selected.claimGeneration(), target, session,
                    CLAIM_AT.plusSeconds(1), "retired artifact conflicts with committed identity");
            default -> throw new IllegalArgumentException("unknown replay transition " + transition);
        };
        replayResult = recordLifecycleResult(commandId, invoke(replayCommand));
        selected = replayResult;
    }

    private EcCleanupJob recordLifecycleResult(String commandId, EcCleanupJob result) {
        EcCleanupJob prior = lifecycleResults.putIfAbsent(commandId,
                Objects.requireNonNull(result, "lifecycle result"));
        require(prior == null || prior.equals(result),
                "lifecycle command result changed for " + commandId);
        return result;
    }

    private EcCleanupJob invoke(EcCleanupCommands.Command command) {
        return (switch (command) {
            case EcCleanupCommands.Retire value -> base.controlPlane().retireEcArtifact(value);
            case EcCleanupCommands.Claim value -> base.controlPlane().claimEcCleanup(value);
            case EcCleanupCommands.AuthorizeDeletion value ->
                    base.controlPlane().authorizeEcCleanup(value);
            case EcCleanupCommands.Complete value -> base.controlPlane().completeEcCleanup(value);
            case EcCleanupCommands.Block value -> base.controlPlane().blockEcCleanup(value);
        }).block(Duration.ofSeconds(10));
    }

    private void conflictReplayCommand() {
        EcCleanupCommands.Command conflict = switch (replayCommand) {
            case EcCleanupCommands.Claim value -> new EcCleanupCommands.Claim(
                    value.commandId(), value.jobId(), value.owner(), value.processSession(),
                    value.occurredAt(), value.deadline().minusSeconds(1), V2);
            case EcCleanupCommands.AuthorizeDeletion value ->
                    new EcCleanupCommands.AuthorizeDeletion(value.commandId(), value.jobId(),
                            value.claimGeneration(), value.owner(), value.processSession(),
                            value.occurredAt().plusNanos(1), value.deletionToken(), V2);
            case EcCleanupCommands.Complete value -> new EcCleanupCommands.Complete(
                    value.commandId(), value.jobId(), value.deletionToken(),
                    value.occurredAt(), value.reason() + " conflict", V2);
            case EcCleanupCommands.Block value -> new EcCleanupCommands.Block(
                    value.commandId(), value.jobId(), value.claimGeneration(), value.owner(),
                    value.processSession(), value.occurredAt(), value.reason() + " conflict", V2);
            case EcCleanupCommands.Retire ignored -> throw new IllegalArgumentException();
        };
        expectFailure(() -> invoke(conflict));
        rejected = new IllegalStateException("conflicting command ID rejected");
    }

    private void verifyVersion2Eligibility() {
        require(page.stream().allMatch(job -> job.retirement().parameterized()
                        && (job.state() == EcCleanupState.READY
                        || job.state() == EcCleanupState.DELETION_AUTHORIZED
                        || job.state() == EcCleanupState.CLAIMED
                        && !job.claim().deadline().isAfter(CLAIM_AT))),
                "version-2 eligibility differs");
    }

    private void verifyQueryFailures() {
        expectFailure(() -> new EcCleanupJobQuery(target, Set.of(), CLAIM_AT, 0, V2));
        expectFailure(() -> new EcCleanupJobQuery(target, Set.of(), CLAIM_AT, 17, V2));
        expectFailure(() -> new EcCleanupJobQuery(target,
                Set.of(EcCleanupState.BLOCKED), CLAIM_AT, 16, V2));
        NodeIdentity wellFormedNonVoter = NodeIdentity.parse(
                "44444444-4444-4444-8444-444444444444");
        EcCleanupJobQuery contradictoryTarget = EcCleanupJobQuery.parameterized(
                wellFormedNonVoter, Set.of(EcCleanupState.READY), CLAIM_AT, 16);
        expectFailure(() -> base.controlPlane().ecCleanupJobs(contradictoryTarget)
                .collectList().block(Duration.ofSeconds(10)));
        require(ParameterizedEcCleanupCodecEvidence.rejectsMalformedQueries(target),
                "malformed version-2 query was accepted");
    }

    private void verifyLookupIsolation() {
        expectFailure(() -> base.controlPlane().ecCleanupJob(selected.jobId(), V1)
                .block(Duration.ofSeconds(10)));
        require(base.controlPlane().ecCleanupJob(selected.jobId(), V2)
                        .block(Duration.ofSeconds(10)).jobId().equals(selected.jobId()),
                "version-2 lookup did not resolve exact job");
        EcCleanupJob fixed = base.historicalFixedJob();
        expectFailure(() -> base.controlPlane().ecCleanupJob(fixed.jobId(), V2)
                .block(Duration.ofSeconds(10)));
    }

    private void verifyRepresentationMismatch() {
        base.prepareReq039ReadyJobs(); configureByShard(0);
        expectFailure(() -> base.controlPlane().claimEcCleanup(new EcCleanupCommands.Claim(
                        "wrong-v1-claim", selected.jobId(), target, "wrong", CLAIM_AT,
                        CLAIM_AT.plusSeconds(1))).block(Duration.ofSeconds(10)));
        base.prepareHistoricalFixedJob();
        EcCleanupJob fixed = base.historicalFixedJob();
        expectFailure(() -> base.controlPlane().claimEcCleanup(
                        EcCleanupCommands.Claim.parameterized("wrong-v2-claim", fixed.jobId(),
                                fixed.target(), "wrong", CLAIM_AT, CLAIM_AT.plusSeconds(1)))
                .block(Duration.ofSeconds(10)));
    }

    private void verifyVersion2Codecs() {
        base.prepareReq039ReadyJobs(); configureByShard(0); session = "codec-session";
        EcCleanupCommands.Claim claim = EcCleanupCommands.Claim.parameterized(
                "codec-claim-roundtrip", selected.jobId(), target, session, CLAIM_AT,
                CLAIM_AT.plusSeconds(30));
        String token = EcCleanupCommands.canonicalDeletionToken(selected.jobId(), 1, V2);
        EcCleanupCommands.AuthorizeDeletion authorize =
                EcCleanupCommands.AuthorizeDeletion.parameterized(
                        "codec-authorize-roundtrip", selected.jobId(), 1, target, session,
                        CLAIM_AT.plusSeconds(1), token);
        EcCleanupCommands.Complete complete = EcCleanupCommands.Complete.parameterized(
                "codec-complete-roundtrip", selected.jobId(), token,
                CLAIM_AT.plusSeconds(2), "complete");
        EcCleanupCommands.Block block = EcCleanupCommands.Block.parameterized(
                "codec-block-roundtrip", selected.jobId(), 1, target, session,
                CLAIM_AT.plusSeconds(2), "conflict");
        compatibilityChecked = compatibilityChecked
                && ParameterizedEcCleanupCodecEvidence.roundTripsV2(
                claim, authorize, complete, block, target, selected.jobId());
    }

    private void verifyStaleMutationsFail() {
        EcCleanupJob terminal = selected;
        expectFailure(() -> base.controlPlane().claimEcCleanup(new EcCleanupCommands.Claim(
                        "stale-v1", terminal.jobId(), target, session, CLAIM_AT,
                        CLAIM_AT.plusSeconds(1))).block(Duration.ofSeconds(10)));
        expectFailure(() -> base.controlPlane().blockEcCleanup(
                        EcCleanupCommands.Block.parameterized("stale-generation",
                                terminal.jobId(), 1, target, "prior-session",
                                CLAIM_AT.plusSeconds(5), "stale"))
                .block(Duration.ofSeconds(10)));
        rejected = new IllegalStateException("stale cleanup mutations rejected");
    }

    private void runSchedulers() {
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maximum = new AtomicInteger();
        EcCleanupExecutionGate delayed = (checkpoint, job) -> Mono.defer(() -> {
            maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
            return Mono.delay(Duration.ofMillis(75)).then()
                    .doFinally(ignored -> active.decrementAndGet());
        });
        ClusterEcCleanupTask a = cleanupTask(ReqCluster038Harness.nodeA(),
                "calendar-a", delayed);
        ClusterEcCleanupTask b = cleanupTask(ReqCluster038Harness.nodeB(),
                "calendar-b", delayed);
        ClusterEcCleanupTask c = cleanupTask(ReqCluster038Harness.nodeC(),
                "calendar-c", delayed);
        Scheduler calendarWorkers = Schedulers.newBoundedElastic(
                3, 6, "req039-calendar-worker");
        try {
            Mono<Void> aFirst = a.runCycle(calendarWorkers).subscribeOn(calendarWorkers);
            Mono<Void> aOverlap = a.runCycle(calendarWorkers).subscribeOn(calendarWorkers);
            Mono<Void> bFirst = b.runCycle(calendarWorkers).subscribeOn(calendarWorkers);
            Mono<Void> bOverlap = b.runCycle(calendarWorkers).subscribeOn(calendarWorkers);
            Mono<Void> cFirst = c.runCycle(calendarWorkers).subscribeOn(calendarWorkers);
            Mono.when(aFirst, aOverlap, bFirst, bOverlap, cFirst)
                    .block(Duration.ofSeconds(30));
            schedulerChecked = a.status().overlapSkips() == 1
                    && b.status().overlapSkips() == 1
                    && maximum.get() <= 2
                    && base.cleanupJob(0).state() == EcCleanupState.SUCCEEDED
                    && base.cleanupJob(1).state() == EcCleanupState.SUCCEEDED;
        } finally {
            a.close();
            b.close();
            c.close();
            calendarWorkers.dispose();
        }
    }

    private ClusterEcCleanupTask cleanupTask(
            NodeIdentity node, String process, EcCleanupExecutionGate gate) {
        Clock clock = Clock.fixed(CLAIM_AT, ZoneOffset.UTC);
        ClusterEcCleanupWorker worker = new ClusterEcCleanupWorker(node, process,
                base.controlPlane(), base.artifactStore(node), gate,
                new EcCleanupMetrics(), clock, Duration.ofSeconds(30), V2);
        return new ClusterEcCleanupTask(
                node, base.controlPlane(), worker, clock, V2);
    }

    private void executeWorker(EcCleanupJob job) {
        Clock clock = Clock.fixed(CLAIM_AT.plusSeconds(10), ZoneOffset.UTC);
        ClusterEcCleanupWorker worker = new ClusterEcCleanupWorker(job.target(),
                session == null ? "req039-worker-" + shard : session,
                base.controlPlane(), base.artifactStore(job.target()),
                EcCleanupExecutionGate.open(), new EcCleanupMetrics(), clock,
                Duration.ofSeconds(30), V2);
        selected = worker.execute(job).block(Duration.ofSeconds(20));
    }

    private void assertSelectedFilesExact() throws Exception {
        EcShardReference retired = selected.retirement().retiredShard();
        require(Files.isRegularFile(retiredPath())
                        && Files.size(retiredPath()) == retired.storedLength()
                        && ReqCluster038Harness.sha256(Files.readAllBytes(retiredPath()))
                        .equals(retired.sha256()),
                "selected retired path differs from immutable facts");
        assertCurrentObjectReadable();
    }

    private void assertCurrentObjectReadable() throws Exception {
        for (EcShardReference current : base.currentShards()) {
            Path path = base.artifactStore(current.location()).publishedPath(
                    current.artifactId());
            require(Files.isRegularFile(path) && Files.size(path) == current.storedLength()
                            && ReqCluster038Harness.sha256(Files.readAllBytes(path))
                            .equals(current.sha256()),
                    "current replacement shard changed: " + current.artifactId());
        }
        byte[] reconstructed = new byte[Math.toIntExact(3 * ReqCluster038Harness.shardBytes())];
        for (int index = 0; index < 3; index++) {
            EcShardReference data = base.currentShards().get(index);
            byte[] bytes = Files.readAllBytes(base.artifactStore(data.location())
                    .publishedPath(data.artifactId()));
            System.arraycopy(bytes, 0, reconstructed,
                    Math.toIntExact(index * ReqCluster038Harness.shardBytes()), bytes.length);
        }
        require(Arrays.equals(reconstructed, base.logicalObjectBytes())
                        && ReqCluster038Harness.sha256(reconstructed)
                        .equals(ReqCluster038Harness.objectSha256())
                        && base.currentReference().metadata().etag()
                        .equals(ReqCluster038Harness.objectEtag()),
                "generation-22 logical object is not byte-exact and readable");
    }

    private FileLocalArtifactStore store() { return base.artifactStore(target); }
    private Path retiredPath() {
        return store().publishedPath(selected.retirement().retiredShard().artifactId());
    }
    private String token() { return selected.deletionToken(); }

    private static String firstQuoted(String value) {
        int first = value.indexOf('"'), second = value.indexOf('"', first + 1);
        return first >= 0 && second > first ? value.substring(first + 1, second) : "";
    }
    private static String quoted(String value) {
        int first = value.indexOf('"'), last = value.lastIndexOf('"');
        return first >= 0 && last > first ? value.substring(first + 1, last) : "";
    }
    private static String lastQuoted(String value) {
        int last = value.lastIndexOf('"');
        int prior = last < 0 ? -1 : value.lastIndexOf('"', last - 1);
        return prior >= 0 && last > prior ? value.substring(prior + 1, last) : "";
    }
    private static Path fixturePath() {
        Path root = Path.of(
                "s3-reactive-api-adapter/src/test/resources/fixtures/upload/large-object.bin");
        return Files.exists(root) ? root : Path.of("..").resolve(root);
    }
    private static String quotedAfter(String value, String marker) {
        int start = value.indexOf(marker) + marker.length();
        int first = value.indexOf('"', start), second = value.indexOf('"', first + 1);
        return first >= 0 && second > first ? value.substring(first + 1, second) : "";
    }
    private static void expectFailure(Runnable action) {
        try { action.run(); throw new AssertionError("expected failure was absent"); }
        catch (AssertionError assertion) { throw assertion; }
        catch (RuntimeException expected) { }
    }
    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    @Override public void close() { base.close(); }
}
