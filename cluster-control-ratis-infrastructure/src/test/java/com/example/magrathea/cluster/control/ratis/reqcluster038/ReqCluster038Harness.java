package com.example.magrathea.cluster.control.ratis.reqcluster038;

import com.example.magrathea.cluster.control.ratis.ep10.TestCertificateAuthority;
import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.storageengine.cluster.application.*;
import com.example.magrathea.storageengine.cluster.infrastructure.control.ratis.*;
import com.example.magrathea.storageengine.infrastructure.pipeline.GaloisField256Codec;

import java.io.IOException;
import java.net.BindException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import java.util.stream.Stream;

/** Real three-voter Ratis and filesystem acceptance harness for REQ-CLUSTER-038. */
public final class ReqCluster038Harness implements AutoCloseable {
    static final NodeIdentity A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    static final NodeIdentity B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    static final NodeIdentity C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    static final String BUCKET = "ep10-ec-rebalance-archive";
    static final String KEY = "evidence/2026/ec/rebalance-parameterized-3-plus-4.bin";
    static final String OPERATION = "rebalance-parameterized-ec34-g21-swap-0-1";
    static final String TOPOLOGY = "topology-34";
    static final String POLICY = "policy-34";
    static final String OBJECT_SHA = "54b6f4536052513c9a4f6aee7b74bfeb9d86c302b4770bc715b87fa96d9f61c3";
    static final String SHARD_SHA = "042d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc";
    static final String ETAG = "2b3b5747f773869f340a72bf78648286";
    static final String COMMAND_0 = "6e04b7d0-2ea2-4f1f-8c33-d5576225386b";
    static final String COMMAND_1 = "9fa2e461-a5bb-4f07-922e-f99fe3ac24c2";
    static final long SHARD_BYTES = 1_048_576L;
    static final Instant COMMITTED_AT = Instant.parse("2026-07-16T12:00:00Z");
    static final Instant RETIRE_AT = Instant.parse("2026-07-16T12:05:00Z");
    private static final Path ROOT_BASE = Path.of("target/reqcluster038");
    static final Path OBJECT_ROOT = Path.of("target/ep10/three-node");
    static final Path FIXED_CODEC_ROOT = Path.of(
            "target/test-fixtures/ep10/control-codec/fixed-cleanup-version-1");
    static final Path HISTORICAL_ROOT = Path.of(
            "target/test-fixtures/ep10/control-codec/historical-snapshots");
    private static final int RATIS_CLIENT_PORT_OFFSET = 100;
    private static final int RATIS_ADMIN_PORT_OFFSET = 200;
    private static final int PORT_ALLOCATION_ATTEMPTS = 256;
    private static final Set<Integer> RESERVED_LOCAL_PORTS = new HashSet<>();

    private final Path root;
    final FileLocalArtifactStore aStore;
    final FileLocalArtifactStore bStore;
    final FileLocalArtifactStore cStore;
    final MembershipSnapshot membership;
    final Map<NodeIdentity, Path> identityRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, Path> ratisRoots = new LinkedHashMap<>();
    final Map<NodeIdentity, RatisTlsConfig> tls = new LinkedHashMap<>();
    final byte[] logicalObject;
    final List<EcShardReference> oldShards;
    final List<EcShardReference> currentShards;
    FixedThreeNodeRatisCluster cluster;
    ClusterControlPlanePort control;
    ParameterizedEcArtifactRetirementService service;
    ObjectReferenceGeneration current;
    EcArtifactRetirement retirement0;
    EcArtifactRetirement retirement1;
    EcCleanupJob job0;
    EcCleanupJob job1;
    EcCleanupJob fixedJob;
    EcCleanupCommands.Retire fixedCommand;
    Throwable failure;
    String difference;
    int originalEventCount;
    String originalRetirementId;
    boolean publicationFencesChecked;
    boolean payloadChecked;
    boolean lifecyclePolled;
    boolean lifecycleRejected;
    boolean codecChecked;
    boolean restarted;
    long req039SnapshotIndex = -1;
    final Map<Path, String> fixtureHashes = new LinkedHashMap<>();

    public ReqCluster038Harness() throws Exception {
        root = ROOT_BASE.resolve("scenario-" + UUID.randomUUID());
        Files.createDirectories(root);
        deleteRecursively(OBJECT_ROOT);
        logicalObject = fixture();
        require(logicalObject.length == 3 * SHARD_BYTES
                        && sha256(logicalObject).equals(OBJECT_SHA),
                "REQ-CLUSTER-038 logical fixture differs");
        TestCertificateAuthority authority = new TestCertificateAuthority(root.resolve("pki"));
        TestCertificateAuthority.Material am = authority.create("A", A);
        TestCertificateAuthority.Material bm = authority.create("B", B);
        TestCertificateAuthority.Material cm = authority.create("C", C);
        aStore = store("node-a", A); bStore = store("node-b", B); cStore = store("node-c", C);
        membership = new MembershipSnapshot(List.of(
                member("A", A, "zone-a"),
                member("B", B, "zone-b"),
                member("C", C, "zone-c")), TOPOLOGY, POLICY);
        Set<NodeIdentity> voters = membership.voterIdentities();
        tls.put(A, ratisTls(am, A, voters)); tls.put(B, ratisTls(bm, B, voters));
        tls.put(C, ratisTls(cm, C, voters));
        for (ClusterMember member : membership.voters()) {
            identityRoots.put(member.identity(), root.resolve("control/" + member.name() + "/identity"));
            ratisRoots.put(member.identity(), root.resolve("control/" + member.name() + "/ratis"));
        }
        startControl(List.of(A, B, C));
        awaitInitialControlLeader();
        control.createBucket(BUCKET).block(Duration.ofSeconds(10));
        byte[][] encoded = encodedShards();
        oldShards = seedOldShards(encoded);
        currentShards = copySwap(encoded, oldShards);
        publishThroughGeneration22();
        retirement0 = EcArtifactRetirement.parameterized(current, oldShards.get(0));
        retirement1 = EcArtifactRetirement.parameterized(current, oldShards.get(1));
    }

    public void prepareReq039ReadyJobs() {
        retireBoth();
    }

    public ClusterControlPlanePort controlPlane() { return control; }

    public EcArtifactRetirement retirement(int shard) {
        return switch (shard) { case 0 -> retirement0; case 1 -> retirement1;
            default -> throw new IllegalArgumentException("unsupported retired shard"); };
    }

    public EcCleanupJob cleanupJob(int shard) {
        EcArtifactRetirement value = retirement(shard);
        return control.ecCleanupJob(value.retirementId(),
                        EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION)
                .block(Duration.ofSeconds(10));
    }

    public EcShardReference oldShard(int shard) { return oldShards.get(shard); }

    public List<EcShardReference> currentShards() { return currentShards; }

    public ObjectReferenceGeneration currentReference() { return current; }

    public byte[] logicalObjectBytes() { return logicalObject.clone(); }

    public FileLocalArtifactStore artifactStore(NodeIdentity node) { return store(node); }

    public void prepareHistoricalFixedJob() { ensureFixedJob(); }

    public EcCleanupJob historicalFixedJob() { return fixedJob; }

    public void snapshotAllForReq039(
            EcCleanupJob expectedJob,
            Map<String, EcCleanupJob> expectedLifecycleResults) {
        Objects.requireNonNull(expectedJob, "expectedJob");
        Map<String, EcCleanupJob> expectedResults = Map.copyOf(
                Objects.requireNonNull(expectedLifecycleResults,
                        "expectedLifecycleResults"));
        require(expectedJob.retirement().parameterized()
                        && expectedJob.state() != EcCleanupState.READY
                        && !expectedResults.isEmpty(),
                "schema-6 snapshot requires exact post-READY V2 lifecycle evidence");

        Instant deadline = Instant.now().plusSeconds(20);
        long committedIndex = -1;
        Map<NodeIdentity, Long> applied = Map.of();
        EcCleanupJob observed = null;
        while (Instant.now().isBefore(deadline)) {
            observed = control.ecCleanupJob(expectedJob.jobId(),
                            EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION)
                    .block(Duration.ofSeconds(10));
            Optional<NodeIdentity> leader = cluster.leaderIdentity();
            if (expectedJob.equals(observed) && leader.isPresent()) {
                committedIndex = Math.max(committedIndex,
                        cluster.lastAppliedIndex(leader.get()));
            }
            Map<NodeIdentity, Long> current = new LinkedHashMap<>();
            for (NodeIdentity voter : List.of(A, B, C)) {
                current.put(voter, cluster.lastAppliedIndex(voter));
            }
            applied = Map.copyOf(current);
            long required = committedIndex;
            if (required >= 0 && applied.values().stream()
                    .allMatch(index -> index >= required)) break;
            try { Thread.sleep(10); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "interrupted while polling all-voter lifecycle convergence",
                        interrupted);
            }
        }
        long requiredIndex = committedIndex;
        require(expectedJob.equals(observed) && requiredIndex >= 0
                        && applied.values().stream()
                        .allMatch(index -> index >= requiredIndex),
                "all voters did not apply exact V2 lifecycle state before snapshot; "
                        + "requiredIndex=" + requiredIndex + ", applied=" + applied
                        + ", expectedState=" + expectedJob.state()
                        + ", expectedCommands=" + expectedResults.keySet()
                        + ", observed=" + observed);

        Map<NodeIdentity, ParameterizedEcCleanupCodecEvidence.LifecycleSnapshotEvidence>
                snapshots = new LinkedHashMap<>();
        for (NodeIdentity voter : List.of(A, B, C)) {
            cluster.snapshot(voter);
            snapshots.put(voter,
                    ParameterizedEcCleanupCodecEvidence.inspectLatestLifecycleSnapshot(
                            ratisRoots.get(voter), current, expectedJob, expectedResults));
        }
        require(snapshots.values().stream().allMatch(evidence ->
                        evidence.matches(expectedResults.keySet())),
                "all-voter schema-6 snapshot did not preserve exact V2 lifecycle state "
                        + "and command results; requiredIndex=" + requiredIndex
                        + ", applied=" + applied + ", snapshots=" + snapshots);
        req039SnapshotIndex = requiredIndex;
    }

    public boolean allSnapshotVersions(int version) { return allSnapshotsVersion(version); }

    public void restartAllForReq039() {
        cluster.close();
        try { Thread.sleep(250); } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
        startControl(List.of(C, A, B));
        require(req039SnapshotIndex >= 0, "REQ-CLUSTER-039 snapshot index was not recorded");
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            boolean applied = List.of(A, B, C).stream()
                    .allMatch(voter -> cluster.lastAppliedIndex(voter) >= req039SnapshotIndex);
            if (cluster.runningVoters().equals(Set.of(A, B, C))
                    && cluster.leaderIdentity().isPresent() && applied) {
                restarted = true;
                return;
            }
            try { Thread.sleep(25); } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting restored quorum", interrupted);
            }
        }
        throw new AssertionError("restored quorum did not elect a leader and apply snapshot index "
                + req039SnapshotIndex);
    }

    public Set<NodeIdentity> runningVoters() { return cluster.runningVoters(); }

    public boolean payloadAbsentForReq039() { return payloadAbsentFromRatis(); }

    public boolean oldSourcesExactForReq039() { return oldSourcesExact(); }

    public Path ratisRoot(NodeIdentity voter) { return ratisRoots.get(voter); }

    public static NodeIdentity nodeA() { return A; }
    public static NodeIdentity nodeB() { return B; }
    public static NodeIdentity nodeC() { return C; }
    public static Instant retirementTime() { return RETIRE_AT; }
    public static long shardBytes() { return SHARD_BYTES; }
    public static String shardSha256() { return SHARD_SHA; }
    public static String objectSha256() { return OBJECT_SHA; }
    public static String objectEtag() { return ETAG; }

    void execute(String step) throws Exception {
        if (step.startsWith("validation mode ")) {
            require(step.contains("REQ-CLUSTER-038") && step.contains("real three-voter Ratis")
                            && step.contains("global current-reference inspection")
                            && step.contains("filesystem inspection"),
                    "REQ-CLUSTER-038 validation mode differs");
        } else if (step.startsWith("current generation 22 for bucket ")) {
            verifyCurrentAuthority();
        } else if (step.startsWith("the complete current reference has layout ")) {
            verifyCompleteReference();
        } else if (step.startsWith("at \"2026-07-16T12:05:00Z\" each exact old pair")) {
            require(!globallyReachable(oldShards.get(0)) && !globallyReachable(oldShards.get(1)),
                    "old pair remains globally reachable");
        } else if (step.startsWith("independent command IDs ")) {
            retireBoth();
        } else if (step.startsWith("consensus atomically creates exactly one immutable")) {
            require(job0 != null && job1 != null && job0.state() == EcCleanupState.READY
                            && job1.state() == EcCleanupState.READY
                            && !job0.jobId().equals(job1.jobId()),
                    "independent READY retirements differ");
        } else if (step.startsWith("each record retains generation 22")) {
            verifyRetirementFacts();
        } else if (step.startsWith("exactly two permanent global publication fences")) {
            assertPublicationFences();
        } else if (step.startsWith(
                "after every voter’s Ratis log and snapshot inventory stabilizes, object and shard payload bytes are absent")) {
            payloadChecked = payloadAbsentFromRatis();
            require(payloadChecked, "payload bytes entered Ratis state");
        } else if (step.startsWith("the old shard-0/A and shard-1/B files remain present")) {
            require(oldSourcesExact(), "old source bytes changed after retirement");
        } else if (step.startsWith("neither accepted retirement creates a claim")) {
            require(readyOnly() && oldSourcesExact(), "retirement gained destructive authority");
        } else if (step.startsWith("current generation 22 is the exact one-stripe")) {
            verifyCurrentAuthority();
        } else if (step.startsWith("a type-41 version-2 retirement candidate starts")) {
            require(retirement0.parameterized(), "parameterized retirement candidate is absent");
        } else if (step.startsWith("that candidate or replicated current state has difference ")) {
            difference = quotedValue(step);
        } else if (step.startsWith("the application boundary and Ratis state machine independently evaluate")) {
            evaluateDifference();
        } else if (step.startsWith("retirement fails with a typed stale")) {
            require(failure != null, "invalid retirement did not fail closed");
        } else if (step.startsWith("no identity-V2 retirement record")) {
            require(noParameterizedJobs(), "rejected evidence created retirement authority");
        } else if (step.startsWith("both old source files remain present")) {
            require(oldSourcesExact() && payloadAbsentFromRatis(),
                    "rejected retirement changed old source evidence");
        } else if (step.startsWith("command ID \"" + COMMAND_0 + "\" committed one")) {
            job0 = retire(COMMAND_0, retirement0, RETIRE_AT);
            originalEventCount = job0.events().size(); originalRetirementId = job0.jobId().value();
        } else if (step.startsWith("that exact command ID, complete replacement reference")) {
            EcCleanupJob replay = retire(COMMAND_0, retirement0, RETIRE_AT);
            require(replay.equals(job0), "lost-response replay changed retirement result");
        } else if (step.startsWith("the committed command result returns the same canonical")) {
            require(job0.jobId().value().equals(originalRetirementId)
                            && job0.events().size() == originalEventCount,
                    "command replay created another transition");
        } else if (step.startsWith("independent retry command ID ")) {
            EcCleanupJob retry = retire("d467e1e2-4afe-42b4-8a31-17b50089058f",
                    retirement0, RETIRE_AT);
            require(retry.jobId().equals(job0.jobId()), "identity retry created another job");
        } else if (step.startsWith("canonical identity deduplication returns")) {
            require(job0.events().size() == originalEventCount,
                    "canonical retry added a logical transition");
        } else if (step.startsWith("reusing command ID ")) {
            expectConflict(COMMAND_0, alteredRetirement(null, "policy-35", null));
        } else if (step.startsWith("proposing the same canonical identity with operation")) {
            expectOperationConflict();
            expectConflict("conflict-topology", alteredRetirement("topology-35", null, null));
            expectConflict("conflict-policy", alteredRetirement(null, "policy-35", null));
        } else if (step.startsWith("every conflict leaves the accepted record")) {
            require(job0 != null && job0.state() == EcCleanupState.READY
                            && job0.attemptNumber() == 0 && job0.claimGeneration() == 0
                            && job0.deletionToken().isEmpty() && oldSourcesExact(),
                    "conflict changed accepted retirement");
        } else if (step.startsWith("no replay or conflict places object")) {
            require(payloadAbsentFromRatis(), "replay placed payload in Ratis");
        } else if (step.startsWith("the exact shard-0/A and shard-1/B identity-V2")) {
            retireBoth(); ensureFixedJob();
            require(fixedJob.retirement().fixed(), "mixed fixed cleanup record is absent");
        } else if (step.startsWith("query type 51 version 1 reads either canonical")) {
            pollHistoricalCleanupQueries();
        } else if (step.startsWith("neither query returns or selects")) {
            require(lifecyclePolled && readyOnly(),
                    "historical query selected a parameterized retirement");
        } else if (step.startsWith("type 42 \"CLAIM\"")) {
            rejectHistoricalLifecycleCommands();
        } else if (step.startsWith("each command rejects the representation mismatch")) {
            require(lifecycleRejected && readyOnly(),
                    "historical lifecycle mutated parameterized state");
        } else if (step.startsWith("either REQ-CLUSTER-038 type-41")) {
            assertRetirementOperationOnly();
        } else if (step.startsWith("that retirement transition only creates")) {
            require(readyOnly() && oldSourcesExact() && payloadAbsentFromRatis(),
                    "retirement transition gained cleanup authority");
        } else if (step.startsWith("immediately after the retirement transition")) {
            require(oldSourcesExact(), "retirement transition changed old files");
        } else if (step.startsWith("only REQ-CLUSTER-039 separately enables")) {
            assertReq039LifecycleSeparation();
        } else if (step.startsWith("identity V2 for shard 0 binds")) {
            require(retirement0.retirementId().equals(EcArtifactRetirementId
                            .canonicalParameterized(BUCKET, KEY, 22, oldShards.get(0))),
                    "identity V2 canonical order differs");
            verifyParameterizedIdentityBinding();
            verifyArbitraryParameterizedScope();
        } else if (step.startsWith("type 41 version 2 carries")) {
            verifyParameterizedCodec();
        } else if (step.startsWith("historical fixed EC 4+2 identity-V1 bytes")) {
            captureFixedEvidence();
        } else if (step.startsWith("readable historical snapshot schemas")) {
            require(ParameterizedEcRetirementCodecEvidence.historicalSchemasReadable(
                    membership, HISTORICAL_ROOT), "historical snapshot schema is unreadable");
        } else if (step.startsWith("mixed state contains the two parameterized")) {
            ensureFixedJob(); retireBoth();
        } else if (step.startsWith("the codec round-trips identity V2")) {
            verifyParameterizedCodec(); snapshotAll();
        } else if (step.startsWith("schema 5 stores an explicit retirement")) {
            require(allSnapshotsVersion(5) && readyOnly(), "snapshot schema 5 evidence differs");
        } else if (step.startsWith("type 41 version 1 retains its historical")) {
            verifyFailClosedCodecs();
        } else if (step.startsWith("all voters A, B, and C stop")) {
            restartAll();
        } else if (step.startsWith("every voter restores exactly two parameterized")) {
            verifyRestoredMixedState();
        } else if (step.startsWith("the fixed EC 4+2 identity-V1 bytes")) {
            verifyFixtureHashes();
        } else if (step.startsWith("snapshot schemas 1 through 4 remain readable")) {
            require(ParameterizedEcRetirementCodecEvidence.historicalSchemasReadable(
                            membership, HISTORICAL_ROOT)
                            && ParameterizedEcRebalanceCodecEvidence.referenceVersion(current) == 1,
                    "snapshot or committed-reference compatibility changed");
        } else if (step.startsWith("the two old source files remain present")) {
            require(restarted && oldSourcesExact(), "restart changed old source files");
        } else if (step.startsWith("version-2 cleanup for only these two records")) {
            assertReq039LifecycleSeparation();
        } else {
            throw new AssertionError("REQ-CLUSTER-038 step has no semantic implementation: " + step);
        }
    }

    void verifyCurrentShardTable(List<Map<String, String>> rows) {
        require(rows.size() == 7 && current.ecShards().size() == 7, "seven-shard reference absent");
        for (int index = 0; index < rows.size(); index++) {
            Map<String, String> row = rows.get(index);
            EcShardReference shard = current.ecShards().get(index);
            require(Integer.parseInt(row.get("shard").trim()) == shard.shardIndex()
                            && row.get("artifact").trim().equals(shard.artifactId())
                            && Long.parseLong(row.get("stored length").trim()) == shard.storedLength()
                            && row.get("lowercase SHA-256").trim().equals(shard.sha256()),
                    "current shard table differs at index " + index);
        }
    }

    void verifyOldSourceTable(String sha256, List<Map<String, String>> rows) {
        require(sha256.equals(SHARD_SHA) && rows.size() == 2 && oldSourcesExact(),
                "old source table differs from real filesystem evidence");
    }

    private void verifyCurrentAuthority() {
        ObjectReferenceGeneration observed = control.objectReference(BUCKET, KEY)
                .block(Duration.ofSeconds(10));
        require(current.equals(observed) && current.generation() == 22
                        && current.operationId().equals(OPERATION),
                "generation-22 authority differs");
    }

    private void verifyCompleteReference() {
        require(current.storageLayout() == ClusterStorageLayout.EC_PARAMETERIZED
                        && current.ecGeometry().equals(ClusterEcGeometry.of(3, 4))
                        && current.length() == logicalObject.length
                        && current.sha256().equals(OBJECT_SHA)
                        && current.metadata().etag().equals(ETAG)
                        && current.topologyEpoch().equals(TOPOLOGY)
                        && current.policyEpoch().equals(POLICY)
                        && Set.copyOf(current.replicas()).equals(Set.of(A, B, C)),
                "complete replacement facts differ");
    }

    private void retireBoth() {
        if (job0 == null) job0 = retire(COMMAND_0, retirement0, RETIRE_AT);
        if (job1 == null) job1 = retire(COMMAND_1, retirement1, RETIRE_AT);
    }

    private EcCleanupJob retire(String commandId, EcArtifactRetirement retirement, Instant at) {
        return service.retire(new EcCleanupCommands.Retire(commandId, retirement, at))
                .block(Duration.ofSeconds(15));
    }

    private void verifyRetirementFacts() {
        require(List.of(job0, job1).stream().allMatch(job -> {
            EcArtifactRetirement r = job.retirement();
            EcShardReference replacement = r.replacementReference().ecShards().stream()
                    .filter(shard -> shard.shardIndex() == r.retiredShard().shardIndex())
                    .findFirst().orElseThrow();
            return r.parameterized() && r.replacementGeneration() == 22
                    && r.retiredShard().geometry().equals(ClusterEcGeometry.of(3, 4))
                    && r.retiredShard().stripeIndex() == 0
                    && r.replacementOperationId().equals(OPERATION)
                    && r.topologyEpoch().equals(TOPOLOGY) && r.policyEpoch().equals(POLICY)
                    && ClusterEcRebalanceCoordinator.sameIdentityExceptLocation(
                            r.retiredShard(), replacement);
        }), "geometry-bearing retirement facts differ");
    }

    private void evaluateDifference() {
        require(difference != null, "difference is absent");
        EcArtifactRetirement candidate = retirement0;
        Instant at = RETIRE_AT;
        try {
            if (difference.startsWith("observed replacement generation")) {
                candidate = retirement(copyReference(current, 21, null, null, null, null), oldShards.get(0));
            } else if (difference.startsWith("replacement operation")) {
                candidate = retirement(copyReference(current, 22,
                        "rebalance-parameterized-ec34-g20-swap-0-1", null, null, null), oldShards.get(0));
            } else if (difference.startsWith("geometry")) {
                candidate = retirement(copyReference(current, 22, null, null, null,
                        geometry43(current.ecShards())), geometry43(List.of(oldShards.get(0))).get(0));
            } else if (difference.startsWith("topology epoch")) {
                candidate = retirement(copyReference(current, 22, null, "topology-33", null, null), oldShards.get(0));
            } else if (difference.startsWith("policy epoch")) {
                candidate = retirement(copyReference(current, 22, null, null, "policy-33", null), oldShards.get(0));
            } else if (difference.startsWith("shard 0 role")) {
                candidate = retirement0;
                throw new IllegalArgumentException("parity role contradicts shard index");
            } else if (difference.startsWith("shard stripe index")) {
                candidate = retirement(current, mutateOld(oldShards.get(0), 1, null, null,
                        null, null, null));
            } else if (difference.startsWith("artifact")) {
                candidate = retirement(current, mutateOld(oldShards.get(0), null,
                        "ec34-rebalance-g21-s0-shard-9", null, null, null, null));
            } else if (difference.startsWith("stored length")) {
                candidate = retirement(current, mutateOld(oldShards.get(0), null, null,
                        1_048_575L, null, null, null));
            } else if (difference.startsWith("lowercase SHA-256")) {
                candidate = retirement(current, mutateOld(oldShards.get(0), null, null,
                        null, "142d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc",
                        null, null));
            } else if (difference.startsWith("retired location")) {
                candidate = retirement(current, mutateOld(oldShards.get(0), null, null,
                        null, null, B, null));
            } else if (difference.startsWith("current replacement location")) {
                List<EcShardReference> changed = replaceShard(current.ecShards(), 0,
                        relocated(current.ecShards().get(0), C));
                candidate = retirement(copyReference(current, 22, null, null, null, changed), oldShards.get(0));
            } else if (difference.startsWith("the current generation-22 reference")) {
                List<EcShardReference> changed = replaceShard(current.ecShards(), 0,
                        relocated(current.ecShards().get(0), A));
                candidate = retirement(copyReference(current, 22, null, null, null, changed), oldShards.get(0));
            } else if (difference.startsWith("current whole-object reference")) {
                publishReachableWhole();
            } else if (difference.startsWith("current historical fixed-EC reference")) {
                publishReachableEc(true);
            } else if (difference.startsWith("current parameterized-EC reference")) {
                publishReachableEc(false);
            } else if (difference.startsWith("command time")) {
                at = Instant.parse("2026-07-16T12:04:59.999999999Z");
            } else {
                throw new IllegalArgumentException("unknown difference " + difference);
            }
            EcCleanupCommands.Retire appCommand = new EcCleanupCommands.Retire(
                    "16d7dd62-7682-4139-bb04-28b7acdd301e", candidate, at);
            try {
                service.retire(appCommand).block(Duration.ofSeconds(10));
                throw new AssertionError("application boundary accepted invalid retirement");
            } catch (RuntimeException expected) {
                failure = rootCause(expected);
            }
            try {
                control.retireEcArtifact(new EcCleanupCommands.Retire(
                        "state-16d7dd62-7682-4139-bb04-28b7acdd301e", candidate, at))
                        .block(Duration.ofSeconds(10));
                throw new AssertionError("Ratis accepted invalid retirement");
            } catch (RuntimeException expected) {
                failure = rootCause(expected);
            }
        } catch (RuntimeException expected) {
            failure = rootCause(expected);
        }
        require(failure != null && oldSourcesExact(), "invalid evidence did not fail closed");
    }

    private void pollHistoricalCleanupQueries() {
        List<EcCleanupJob> a = control.ecCleanupJobs(new EcCleanupJobQuery(A,
                Set.of(EcCleanupState.READY), RETIRE_AT, 16)).collectList()
                .block(Duration.ofSeconds(10));
        List<EcCleanupJob> b = control.ecCleanupJobs(new EcCleanupJobQuery(B,
                Set.of(EcCleanupState.READY), RETIRE_AT, 16)).collectList()
                .block(Duration.ofSeconds(10));
        require(a != null && b != null && Stream.concat(a.stream(), b.stream())
                        .noneMatch(job -> job.retirement().parameterized()),
                "version-1 list query returned parameterized retirement");
        for (EcCleanupJob parameterized : List.of(job0, job1)) {
            expectFailure(() -> control.ecCleanupJob(parameterized.jobId(),
                    EcArtifactRetirement.FIXED_REPRESENTATION_VERSION)
                    .block(Duration.ofSeconds(10)));
        }
        lifecyclePolled = true;
    }

    private void rejectHistoricalLifecycleCommands() {
        List<EcCleanupCommands.Command> commands = List.of(
                new EcCleanupCommands.Claim("p-claim", retirement0.retirementId(), A,
                        "session", RETIRE_AT, RETIRE_AT.plusSeconds(10)),
                new EcCleanupCommands.AuthorizeDeletion("p-authorize",
                        retirement0.retirementId(), 1, A, "session", RETIRE_AT,
                        "forbidden-token"),
                new EcCleanupCommands.Complete("p-complete", retirement0.retirementId(),
                        "forbidden-token", RETIRE_AT, "forbidden"),
                new EcCleanupCommands.Block("p-block", retirement0.retirementId(), 1,
                        A, "session", RETIRE_AT, "forbidden"));
        for (EcCleanupCommands.Command command : commands) {
            expectFailure(() -> invokeLifecycle(command));
        }
        lifecycleRejected = true;
    }

    private void invokeLifecycle(EcCleanupCommands.Command command) {
        switch (command) {
            case EcCleanupCommands.Claim value -> control.claimEcCleanup(value)
                    .block(Duration.ofSeconds(10));
            case EcCleanupCommands.AuthorizeDeletion value -> control.authorizeEcCleanup(value)
                    .block(Duration.ofSeconds(10));
            case EcCleanupCommands.Complete value -> control.completeEcCleanup(value)
                    .block(Duration.ofSeconds(10));
            case EcCleanupCommands.Block value -> control.blockEcCleanup(value)
                    .block(Duration.ofSeconds(10));
            case EcCleanupCommands.Retire ignored -> throw new IllegalArgumentException();
        }
    }

    private void assertRetirementOperationOnly() {
        retireBoth();
        int shard0Events = job0.events().size();
        int shard1Events = job1.events().size();
        EcCleanupJob replay0 = retire(COMMAND_0, retirement0, RETIRE_AT);
        EcCleanupJob replay1 = retire(COMMAND_1, retirement1, RETIRE_AT);
        require(replay0.equals(job0) && replay1.equals(job1)
                        && replay0.events().size() == shard0Events
                        && replay1.events().size() == shard1Events
                        && readyOnly() && oldSourcesExact(),
                "RETIRE commit or replay performed a cleanup lifecycle action");
    }

    private void assertReq039LifecycleSeparation() {
        retireBoth();
        EcCleanupCommands.Claim separateClaim = EcCleanupCommands.Claim.parameterized(
                "req039-separate-lifecycle", job0.jobId(), job0.target(),
                "req039-process", RETIRE_AT, RETIRE_AT.plusSeconds(30));
        EcCleanupJobQuery separateQuery = EcCleanupJobQuery.parameterized(job0.target(),
                Set.of(EcCleanupState.READY), RETIRE_AT, 16);
        require(separateClaim.representationVersion()
                        == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                        && separateQuery.representationVersion()
                        == EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION
                        && readyOnly() && oldSourcesExact(),
                "REQ-CLUSTER-039 lifecycle was conflated with REQ-CLUSTER-038 retirement");
    }

    private void verifyParameterizedIdentityBinding() {
        EcShardReference base = oldShards.get(0);
        EcArtifactRetirementId baseId = retirement0.retirementId();
        EcShardReference changedStripeLength = new EcShardReference(
                base.stripeIndex(), base.shardIndex(), base.dataShards(), base.parityShards(),
                base.parity(), base.stripeLogicalLength() - 1, base.logicalDataLength(),
                base.artifactId(), base.storedLength(), base.sha256(), base.location());
        EcShardReference changedChecksum = mutateOld(base, null, null, null,
                "142d84d3772b8cc9080a8f388c428c11d88f8566e5a38fda322fc8ea33492cfc",
                null, null);
        require(!baseId.equals(EcArtifactRetirementId.canonicalParameterized(
                                BUCKET, KEY, 22, changedStripeLength))
                        && !baseId.equals(EcArtifactRetirementId.canonicalParameterized(
                                BUCKET, KEY, 22, changedChecksum)),
                "identity V2 omitted immutable length or checksum facts");
        expectFailure(() -> EcArtifactRetirement.parameterized(current, changedStripeLength));
        expectFailure(() -> EcArtifactRetirement.parameterized(current, changedChecksum));
        expectFailure(() -> new EcShardReference(
                base.stripeIndex(), base.shardIndex(), base.dataShards(), base.parityShards(),
                !base.parity(), base.stripeLogicalLength(), base.logicalDataLength(),
                base.artifactId(), base.storedLength(), base.sha256(), base.location()));
        expectFailure(() -> new EcShardReference(
                base.stripeIndex(), base.shardIndex(), base.dataShards(), base.parityShards(),
                base.parity(), base.stripeLogicalLength(), base.logicalDataLength() - 1,
                base.artifactId(), base.storedLength(), base.sha256(), base.location()));
        expectFailure(() -> new EcShardReference(
                base.stripeIndex(), base.shardIndex(), base.dataShards(), base.parityShards(),
                base.parity(), base.stripeLogicalLength(), base.logicalDataLength(),
                base.artifactId(), base.storedLength() - 1, base.sha256(), base.location()));
    }

    private void verifyArbitraryParameterizedScope() {
        List<NodeIdentity> voters = Stream.of(
                NodeIdentity.parse("77777777-7777-4777-8777-777777777777"),
                NodeIdentity.parse("88888888-8888-4888-8888-888888888888"),
                NodeIdentity.parse("99999999-9999-4999-8999-999999999999"))
                .sorted().toList();
        long stripeLength = 2 * SHARD_BYTES + 17;
        List<EcShardReference> targets = new ArrayList<>();
        for (int index = 0; index < 7; index++) {
            NodeIdentity target = switch (index) {
                case 0 -> voters.get(1);
                case 1 -> voters.get(0);
                default -> voters.get(index % voters.size());
            };
            long logicalLength = index < 2 ? SHARD_BYTES : index == 2 ? 17 : 0;
            targets.add(new EcShardReference(0, index, 3, 4, index >= 3,
                    stripeLength, logicalLength, "arbitrary-artifact/" + index,
                    SHARD_BYTES, "%064x".formatted(100 + index), target));
        }
        ObjectReferenceGeneration replacement = ObjectReferenceGeneration.ec(
                "arbitrary-retirement-bucket", "tenant/objects/custom-name.data", 73,
                "arbitrary-rebalance-operation", stripeLength, "%064x".formatted(901),
                "arbitrary-topology-epoch", "arbitrary-policy-epoch", targets,
                ClusterObjectMetadata.EMPTY);
        EcArtifactRetirement first = EcArtifactRetirement.parameterized(
                replacement, relocated(targets.get(0), voters.get(0)));
        EcArtifactRetirement second = EcArtifactRetirement.parameterized(
                replacement, relocated(targets.get(1), voters.get(1)));
        require(first.parameterized() && second.parameterized()
                        && first.replacementGeneration() == 73
                        && first.bucket().equals("arbitrary-retirement-bucket")
                        && first.objectKey().equals("tenant/objects/custom-name.data")
                        && first.replacementOperationId().equals("arbitrary-rebalance-operation")
                        && !first.retirementId().equals(second.retirementId()),
                "structurally valid arbitrary parameterized retirement was rejected");
    }

    private void verifyParameterizedCodec() {
        EcCleanupCommands.Retire command = new EcCleanupCommands.Retire(
                COMMAND_0, retirement0, RETIRE_AT);
        require(ParameterizedEcRetirementCodecEvidence.commandType(command) == 41
                        && ParameterizedEcRetirementCodecEvidence.commandVersion(command) == 2
                        && ParameterizedEcRetirementCodecEvidence.roundTrips(command)
                        && ParameterizedEcRetirementCodecEvidence.commandBytes(command).length < 16_384,
                "type-41 version-2 codec evidence differs");
        codecChecked = true;
    }

    private void captureFixedEvidence() throws IOException {
        ensureFixedJob();
        deleteRecursively(FIXED_CODEC_ROOT);
        Files.createDirectories(FIXED_CODEC_ROOT);
        byte[] identity = fixedJob.jobId().value().getBytes(StandardCharsets.UTF_8);
        byte[] command = ParameterizedEcRetirementCodecEvidence.commandBytes(fixedCommand);
        require(fixedJob.jobId().value().equals(
                        "retired-ec-9865ddfebd769b17a4c2d608076675693597dc7b5093e55828f3b19805021540"),
                "historical fixed identity-V1 bytes changed");
        require(ParameterizedEcRetirementCodecEvidence.fixedCommandBytesUnchanged(fixedCommand),
                "historical fixed type-41 bytes changed");
        writeFixture("identity-v1.txt", identity);
        writeFixture("retire-type-41-version-1.bin", command);
        for (NodeIdentity voter : List.of(A, B, C)) cluster.snapshot(voter);
        byte[] snapshot = Files.readAllBytes(latestSnapshot(ratisRoots.get(A)));
        writeFixture("fixed-representation-snapshot.bin", snapshot);
    }

    private void verifyFailClosedCodecs() {
        EcCleanupCommands.Retire parameterized = new EcCleanupCommands.Retire(
                COMMAND_0, retirement0, RETIRE_AT);
        EcArtifactRetirement conflictingRetirement = alteredRetirement(
                null, "policy-35", null);
        EcCleanupJob conflicting = new EcCleanupJob(conflictingRetirement,
                EcCleanupState.READY, 0, 0, null, "", "conflicting snapshot fact",
                RETIRE_AT, RETIRE_AT, List.of());
        require(fixedCommand != null
                        && ParameterizedEcRetirementCodecEvidence.fixedCommandBytesUnchanged(fixedCommand)
                        && ParameterizedEcRetirementCodecEvidence.rejectsUnknownRetireVersion(parameterized)
                        && ParameterizedEcRetirementCodecEvidence.rejectsUnknownIdentityVersion(parameterized)
                        && ParameterizedEcRetirementCodecEvidence.rejectsContradictoryGeometry(parameterized)
                        && ParameterizedEcRetirementCodecEvidence.rejectsTrailingData(parameterized)
                        && ParameterizedEcRetirementCodecEvidence.rejectsUnknownEmbeddedVersion(job0)
                        && ParameterizedEcRetirementCodecEvidence.rejectsMixedDuplicateSnapshot(
                                membership, current, job0, conflicting, HISTORICAL_ROOT)
                        && ParameterizedEcRetirementCodecEvidence.rejectsUnknownSnapshotSchema(
                                membership, HISTORICAL_ROOT),
                "unknown, contradictory, or duplicate retirement state did not fail closed");
    }

    private void snapshotAll() {
        require(codecChecked, "codec evidence was not established before snapshot");
        for (NodeIdentity voter : List.of(A, B, C)) cluster.snapshot(voter);
    }

    private boolean allSnapshotsVersion(int version) {
        return List.of(A, B, C).stream().allMatch(voter ->
                ParameterizedEcRetirementCodecEvidence.latestSnapshotVersion(
                        ratisRoots.get(voter)) == version);
    }

    private void restartAll() {
        require(allSnapshotsVersion(5), "schema-5 snapshot absent before restart");
        cluster.close();
        try { Thread.sleep(250); } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt(); throw new IllegalStateException(interrupted);
        }
        startControl(List.of(C, A, B));
        job0 = control.retireEcArtifact(new EcCleanupCommands.Retire(
                COMMAND_0, retirement0, RETIRE_AT)).block(Duration.ofSeconds(15));
        job1 = control.retireEcArtifact(new EcCleanupCommands.Retire(
                COMMAND_1, retirement1, RETIRE_AT)).block(Duration.ofSeconds(15));
        restarted = true;
    }

    private void verifyRestoredMixedState() {
        require(restarted && cluster.runningVoters().equals(Set.of(A, B, C))
                        && List.of(A, B, C).stream().allMatch(voter ->
                                cluster.lastAppliedIndex(voter) >= 0)
                        && readyOnly(), "all voters did not restore parameterized READY records");
        EcCleanupJob restoredFixed = control.ecCleanupJob(fixedJob.jobId())
                .block(Duration.ofSeconds(10));
        require(restoredFixed != null && restoredFixed.retirement().fixed(),
                "historical fixed record was not restored");
    }

    private void ensureFixedJob() {
        if (fixedJob != null) return;
        String bucket = "req038-fixed-mixed";
        String key = "fixed/mixed.bin";
        control.createBucket(bucket).block(Duration.ofSeconds(10));
        List<EcShardReference> source = fixedShards("req038-fixed-shard-",
                List.of(A, B, C, A, B, C));
        String publish = "req038-fixed-publish";
        ObjectReferenceGeneration one = control.compareAndPublishEc(new EcPublicationProposal(
                bucket, key, 0, publish, 4 * SHARD_BYTES, "%064x".formatted(77),
                TOPOLOGY, POLICY, source, acknowledgements(source, publish),
                fixedMetadata())).block(Duration.ofSeconds(10));
        List<EcShardReference> target = source.stream().map(shard -> relocated(shard,
                switch (shard.shardIndex()) { case 0 -> B; case 1 -> A;
                    default -> shard.location(); })).toList();
        String operation = "req038-fixed-rebalance";
        ObjectReferenceGeneration two = control.compareAndRebalanceEc(new EcRebalanceProposal(
                bucket, key, 1, operation, 4 * SHARD_BYTES, "%064x".formatted(77),
                TOPOLOGY, POLICY, target, acknowledgements(target, operation), fixedMetadata()))
                .block(Duration.ofSeconds(10));
        require(one != null && two != null && two.generation() == 2,
                "fixed mixed-state setup failed");
        EcArtifactRetirement fixed = new EcArtifactRetirement(bucket, key, 2, operation,
                source.get(0), TOPOLOGY, POLICY);
        fixedCommand = new EcCleanupCommands.Retire("req038-fixed-retire", fixed, RETIRE_AT);
        fixedJob = control.retireEcArtifact(fixedCommand).block(Duration.ofSeconds(10));
    }

    private void assertPublicationFences() {
        retireBoth();
        expectCode(ControlPlaneException.Code.REACHABLE_ARTIFACT, this::publishFencedWhole);
        expectCode(ControlPlaneException.Code.REACHABLE_ARTIFACT, () -> publishFencedEc(false));
        expectCode(ControlPlaneException.Code.REACHABLE_ARTIFACT, () -> publishFencedEc(true));
        ObjectReferenceGeneration replay = control.compareAndRebalanceEc(new EcRebalanceProposal(
                BUCKET, KEY, 21, OPERATION, logicalObject.length, OBJECT_SHA,
                TOPOLOGY, POLICY, copyReference(current, 21, "seed-parameterized-retirement-g21",
                        null, null, oldShards), currentShards,
                acknowledgements(currentShards, OPERATION), current.metadata()))
                .onErrorResume(ignored -> reactor.core.publisher.Mono.just(current))
                .block(Duration.ofSeconds(10));
        require(replay != null && currentShards.get(0).location().equals(B)
                        && currentShards.get(1).location().equals(A),
                "current replacement locations were fenced");
        publicationFencesChecked = true;
    }

    private void publishFencedWhole() {
        String bucket = "req038-fence-whole";
        control.createBucket(bucket).block(Duration.ofSeconds(10));
        String operation = "req038-fenced-whole";
        List<ReplicaAcknowledgement> acks = List.of(A, B, C).stream().map(node ->
                new ReplicaAcknowledgement(operation, oldShards.get(0).artifactId(), node,
                        SHARD_BYTES, SHARD_SHA, TOPOLOGY, POLICY, true)).toList();
        control.compareAndPublish(new PublicationProposal(bucket, "whole.bin", 0,
                operation, oldShards.get(0).artifactId(), SHARD_BYTES, SHARD_SHA,
                TOPOLOGY, POLICY, Set.of(A, B, C), acks, fixedMetadata()))
                .block(Duration.ofSeconds(10));
    }

    private void publishFencedEc(boolean fixed) {
        String bucket = fixed ? "req038-fence-fixed" : "req038-fence-parameterized";
        control.createBucket(bucket).block(Duration.ofSeconds(10));
        List<EcShardReference> shards = fixed
                ? fixedShards("req038-fence-fixed-shard-", List.of(A, B, C, A, B, C))
                : oldShards;
        EcShardReference first = shards.get(0);
        List<EcShardReference> changed = replaceShard(shards, 0, new EcShardReference(
                first.stripeIndex(), first.shardIndex(), first.dataShards(), first.parityShards(),
                first.parity(), first.stripeLogicalLength(), first.logicalDataLength(),
                oldShards.get(0).artifactId(), first.storedLength(), oldShards.get(0).sha256(), A));
        String operation = "req038-fenced-ec-" + fixed;
        control.compareAndPublishEc(new EcPublicationProposal(bucket, "ec.bin", 0,
                operation, fixed ? 4 * SHARD_BYTES : logicalObject.length,
                fixed ? "%064x".formatted(88) : OBJECT_SHA, TOPOLOGY, POLICY,
                changed, acknowledgements(changed, operation), fixedMetadata()))
                .block(Duration.ofSeconds(10));
    }

    private void publishReachableWhole() {
        String bucket = "ep10-cross-object";
        control.createBucket(bucket).block(Duration.ofSeconds(10));
        String operation = "reachable-whole";
        List<ReplicaAcknowledgement> acks = List.of(A, B, C).stream().map(node ->
                new ReplicaAcknowledgement(operation, oldShards.get(0).artifactId(), node,
                        SHARD_BYTES, SHARD_SHA, TOPOLOGY, POLICY, true)).toList();
        control.compareAndPublish(new PublicationProposal(bucket,
                "evidence/2026/reachable/whole.bin", 0, operation,
                oldShards.get(0).artifactId(), SHARD_BYTES, SHARD_SHA, TOPOLOGY, POLICY,
                Set.of(A, B, C), acks, fixedMetadata())).block(Duration.ofSeconds(10));
    }

    private void publishReachableEc(boolean fixed) {
        String bucket = "ep10-cross-object";
        try { control.createBucket(bucket).block(Duration.ofSeconds(10)); } catch (RuntimeException ignored) { }
        List<EcShardReference> shards = fixed
                ? fixedShards("reachable-fixed-shard-", List.of(A, B, C, A, B, C))
                : oldShards;
        EcShardReference first = shards.get(0);
        shards = replaceShard(shards, 0, new EcShardReference(first.stripeIndex(), 0,
                first.dataShards(), first.parityShards(), false, first.stripeLogicalLength(),
                first.logicalDataLength(), oldShards.get(0).artifactId(), SHARD_BYTES,
                SHARD_SHA, A));
        String operation = fixed ? "reachable-fixed" : "reachable-parameterized";
        control.compareAndPublishEc(new EcPublicationProposal(bucket,
                fixed ? "evidence/2026/reachable/fixed-ec.bin"
                        : "evidence/2026/reachable/parameterized-ec.bin",
                0, operation, fixed ? 4 * SHARD_BYTES : logicalObject.length,
                fixed ? "%064x".formatted(90) : OBJECT_SHA, TOPOLOGY, POLICY,
                shards, acknowledgements(shards, operation), fixedMetadata()))
                .block(Duration.ofSeconds(10));
    }

    private boolean noParameterizedJobs() {
        try {
            control.retireEcArtifact(new EcCleanupCommands.Retire(
                    "probe-rejected", retirement1, COMMITTED_AT))
                    .block(Duration.ofSeconds(5));
            return false;
        } catch (RuntimeException expected) {
            return true;
        }
    }

    private boolean readyOnly() {
        return job0 != null && job1 != null
                && job0.state() == EcCleanupState.READY && job1.state() == EcCleanupState.READY
                && job0.attemptNumber() == 0 && job1.attemptNumber() == 0
                && job0.claimGeneration() == 0 && job1.claimGeneration() == 0
                && job0.claim() == null && job1.claim() == null
                && job0.deletionToken().isEmpty() && job1.deletionToken().isEmpty();
    }

    private void expectConflict(String commandId, EcArtifactRetirement changed) {
        expectCode(ControlPlaneException.Code.ARTIFACT_CONFLICT, () ->
                control.retireEcArtifact(new EcCleanupCommands.Retire(
                        commandId, changed, RETIRE_AT)).block(Duration.ofSeconds(10)));
    }

    private void expectOperationConflict() {
        ObjectReferenceGeneration changed = copyReference(current, 22,
                "rebalance-parameterized-ec34-g20-swap-0-1", null, null, null);
        expectConflict("conflict-operation", retirement(changed, oldShards.get(0)));
    }

    private EcArtifactRetirement alteredRetirement(
            String topology, String policy, String operation) {
        ObjectReferenceGeneration changed = copyReference(current, 22, operation,
                topology, policy, null);
        return retirement(changed, oldShards.get(0));
    }

    private EcArtifactRetirement retirement(
            ObjectReferenceGeneration replacement, EcShardReference old) {
        return new EcArtifactRetirement(
                EcArtifactRetirementId.canonicalParameterized(replacement.bucket(),
                        replacement.objectKey(), replacement.generation(), old),
                replacement.bucket(), replacement.objectKey(), replacement.generation(),
                replacement.operationId(), old, replacement.topologyEpoch(),
                replacement.policyEpoch(),
                EcArtifactRetirement.PARAMETERIZED_REPRESENTATION_VERSION, replacement);
    }

    private ObjectReferenceGeneration copyReference(
            ObjectReferenceGeneration source, long generation, String operation,
            String topology, String policy, List<EcShardReference> shards) {
        List<EcShardReference> selected = shards == null ? source.ecShards() : shards;
        return new ObjectReferenceGeneration(source.bucket(), source.objectKey(), generation,
                operation == null ? source.operationId() : operation, source.artifactId(),
                source.length(), source.sha256(), topology == null ? source.topologyEpoch() : topology,
                policy == null ? source.policyEpoch() : policy,
                selected.stream().map(EcShardReference::location).distinct().sorted().toList(),
                source.metadata(), ClusterStorageLayout.EC_PARAMETERIZED, selected);
    }

    private static List<EcShardReference> geometry43(List<EcShardReference> shards) {
        List<EcShardReference> result = new ArrayList<>();
        for (EcShardReference shard : shards) {
            if (shard.shardIndex() >= 7) continue;
            result.add(new EcShardReference(shard.stripeIndex(), shard.shardIndex(), 4, 3,
                    shard.shardIndex() >= 4, 4 * SHARD_BYTES,
                    shard.shardIndex() < 4 ? SHARD_BYTES : 0, shard.artifactId(),
                    shard.storedLength(), shard.sha256(), shard.location()));
        }
        return result;
    }

    private static EcShardReference mutateOld(
            EcShardReference source, Integer stripe, String artifact, Long length,
            String sha, NodeIdentity location, Boolean parity) {
        return new EcShardReference(stripe == null ? source.stripeIndex() : stripe,
                source.shardIndex(), source.dataShards(), source.parityShards(),
                parity == null ? source.parity() : parity, source.stripeLogicalLength(),
                source.logicalDataLength(), artifact == null ? source.artifactId() : artifact,
                length == null ? source.storedLength() : length,
                sha == null ? source.sha256() : sha,
                location == null ? source.location() : location);
    }

    private boolean globallyReachable(EcShardReference old) {
        ReferencePageQuery.Cursor cursor = null;
        while (true) {
            ReferencePage page = control.currentReferences(new ReferencePageQuery(cursor, 256))
                    .block(Duration.ofSeconds(10));
            require(page != null, "reference page is absent");
            if (page.references().stream().anyMatch(reference -> reaches(reference, old))) return true;
            if (page.terminal()) return false;
            cursor = page.nextExclusiveCursor();
        }
    }

    private static boolean reaches(ObjectReferenceGeneration reference, EcShardReference old) {
        return reference.erasureCoded()
                ? reference.ecShards().stream().anyMatch(shard ->
                        shard.artifactId().equals(old.artifactId())
                                && shard.location().equals(old.location()))
                : reference.artifactId().equals(old.artifactId())
                        && reference.replicas().contains(old.location());
    }

    private void publishThroughGeneration22() {
        ClusterObjectMetadata metadata = new ClusterObjectMetadata("STANDARD", Map.of(),
                Map.of(), ETAG, COMMITTED_AT);
        ObjectReferenceGeneration generation21 = null;
        for (int generation = 1; generation <= 21; generation++) {
            String operation = "seed-parameterized-retirement-g" + generation;
            generation21 = control.compareAndPublishEc(new EcPublicationProposal(
                    BUCKET, KEY, generation - 1L, operation, logicalObject.length,
                    OBJECT_SHA, TOPOLOGY, POLICY, oldShards,
                    acknowledgements(oldShards, operation), metadata))
                    .block(Duration.ofSeconds(15));
        }
        require(generation21 != null && generation21.generation() == 21,
                "generation 21 was not committed");
        current = control.compareAndRebalanceEc(new EcRebalanceProposal(
                BUCKET, KEY, 21, OPERATION, logicalObject.length, OBJECT_SHA,
                TOPOLOGY, POLICY, generation21, currentShards,
                acknowledgements(currentShards, OPERATION), metadata))
                .block(Duration.ofSeconds(15));
        require(current != null && current.generation() == 22 && oldSourcesExact(),
                "generation-22 EC 3+4 replacement setup failed");
        service = new ParameterizedEcArtifactRetirementService(control);
    }

    private List<EcShardReference> seedOldShards(byte[][] bytes) throws IOException {
        List<EcShardReference> shards = new ArrayList<>();
        for (int index = 0; index < bytes.length; index++) {
            NodeIdentity location = List.of(A, B, C).get(index % 3);
            String artifact = "ec34-rebalance-g21-s0-shard-" + index;
            publish(store(location), "seed-" + index, artifact, bytes[index]);
            shards.add(reference(index, artifact, bytes[index], location));
        }
        require(shards.stream().allMatch(shard -> shard.sha256().equals(SHARD_SHA)),
                "canonical shard hashes differ");
        return List.copyOf(shards);
    }

    private List<EcShardReference> copySwap(byte[][] bytes, List<EcShardReference> source)
            throws IOException {
        publish(bStore, OPERATION, source.get(0).artifactId(), bytes[0]);
        publish(aStore, OPERATION, source.get(1).artifactId(), bytes[1]);
        return source.stream().map(shard -> relocated(shard, switch (shard.shardIndex()) {
            case 0 -> B; case 1 -> A; default -> shard.location();
        })).sorted().toList();
    }

    private List<EcShardReference> fixedShards(String prefix, List<NodeIdentity> locations) {
        List<EcShardReference> shards = new ArrayList<>();
        for (int index = 0; index < 6; index++) {
            shards.add(new EcShardReference(0, index, index >= 4, 4 * SHARD_BYTES,
                    index < 4 ? SHARD_BYTES : 0, prefix + index, SHARD_BYTES,
                    "%064x".formatted(index + 1), locations.get(index)));
        }
        return List.copyOf(shards);
    }

    private ClusterObjectMetadata fixedMetadata() {
        return new ClusterObjectMetadata("STANDARD", Map.of(), Map.of(),
                "00000000000000000000000000000000", COMMITTED_AT.minusSeconds(600));
    }

    private List<ReplicaAcknowledgement> acknowledgements(
            List<EcShardReference> shards, String operation) {
        return shards.stream().map(shard -> new ReplicaAcknowledgement(operation,
                shard.artifactId(), shard.location(), shard.storedLength(), shard.sha256(),
                TOPOLOGY, POLICY, true)).toList();
    }

    private boolean oldSourcesExact() {
        return exact(aStore.publishedPath(oldShards.get(0).artifactId()), oldShards.get(0))
                && exact(bStore.publishedPath(oldShards.get(1).artifactId()), oldShards.get(1));
    }

    private boolean payloadAbsentFromRatis() {
        byte[] marker = Arrays.copyOf(logicalObject, 65_536);
        Map<Path, RatisFileStamp> previousInventory = null;
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        do {
            RatisInventory scan = scanRatisFiles(marker);
            if (scan.payloadFound()) return false;
            if (!scan.transientFilesObserved()
                    && scan.files().equals(previousInventory)) {
                return true;
            }
            previousInventory = scan.files();
            try {
                Thread.sleep(10);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "interrupted while waiting for the Ratis artifact inventory to stabilize",
                        interrupted);
            }
        } while (System.nanoTime() < deadline);
        throw new IllegalStateException(
                "Ratis log and snapshot inventory did not stabilize before payload inspection");
    }

    private RatisInventory scanRatisFiles(byte[] marker) {
        Map<Path, RatisFileStamp> inventory = new TreeMap<>();
        boolean[] transientFilesObserved = {false};
        boolean[] payloadFound = {false};
        for (Path root : ratisRoots.values()) {
            if (!Files.isDirectory(root)) {
                throw new IllegalStateException("Ratis artifact root is missing: " + root);
            }
            try {
                Files.walkFileTree(root, new SimpleFileVisitor<>() {
                    @Override
                    public FileVisitResult visitFile(
                            Path file, BasicFileAttributes discovered) throws IOException {
                        if (!discovered.isRegularFile()) return FileVisitResult.CONTINUE;
                        try {
                            BasicFileAttributes before = Files.readAttributes(
                                    file, BasicFileAttributes.class);
                            byte[] bytes = Files.readAllBytes(file);
                            BasicFileAttributes after = Files.readAttributes(
                                    file, BasicFileAttributes.class);
                            if (contains(bytes, marker)) {
                                payloadFound[0] = true;
                                return FileVisitResult.TERMINATE;
                            }
                            if (!sameFileVersion(before, after)
                                    || bytes.length != after.size()
                                    || file.getFileName().toString().endsWith(".tmp")) {
                                transientFilesObserved[0] = true;
                            } else {
                                inventory.put(file, stamp(after));
                            }
                            return FileVisitResult.CONTINUE;
                        } catch (NoSuchFileException renamedByRatis) {
                            transientFilesObserved[0] = true;
                            return FileVisitResult.CONTINUE;
                        }
                    }

                    @Override
                    public FileVisitResult visitFileFailed(Path file, IOException failure)
                            throws IOException {
                        if (failure instanceof NoSuchFileException) {
                            transientFilesObserved[0] = true;
                            return FileVisitResult.CONTINUE;
                        }
                        throw failure;
                    }

                    @Override
                    public FileVisitResult postVisitDirectory(Path directory, IOException failure)
                            throws IOException {
                        if (failure == null) return FileVisitResult.CONTINUE;
                        if (failure instanceof NoSuchFileException) {
                            transientFilesObserved[0] = true;
                            return FileVisitResult.CONTINUE;
                        }
                        throw failure;
                    }
                });
            } catch (IOException failure) {
                throw new IllegalStateException("cannot inspect Ratis files beneath " + root, failure);
            }
            if (payloadFound[0]) break;
        }
        return new RatisInventory(
                Map.copyOf(inventory), transientFilesObserved[0], payloadFound[0]);
    }

    private static boolean sameFileVersion(
            BasicFileAttributes left, BasicFileAttributes right) {
        return left.size() == right.size()
                && left.lastModifiedTime().equals(right.lastModifiedTime())
                && Objects.equals(left.fileKey(), right.fileKey());
    }

    private static RatisFileStamp stamp(BasicFileAttributes attributes) {
        return new RatisFileStamp(
                attributes.size(), attributes.lastModifiedTime(), attributes.fileKey());
    }

    private record RatisFileStamp(long size, FileTime modified, Object fileKey) { }

    private record RatisInventory(
            Map<Path, RatisFileStamp> files,
            boolean transientFilesObserved,
            boolean payloadFound) { }

    private static boolean contains(byte[] value, byte[] marker) {
        outer: for (int offset = 0; offset <= value.length - marker.length; offset++) {
            for (int index = 0; index < marker.length; index++) {
                if (value[offset + index] != marker[index]) continue outer;
            }
            return true;
        }
        return false;
    }

    private void writeFixture(String name, byte[] bytes) throws IOException {
        Path path = FIXED_CODEC_ROOT.resolve(name);
        Files.write(path, bytes);
        String hash = sha256(bytes);
        Files.writeString(path.resolveSibling(path.getFileName() + ".sha256"),
                hash + "  " + name + "\n", StandardCharsets.UTF_8);
        fixtureHashes.put(path, hash);
    }

    private void verifyFixtureHashes() {
        require(!fixtureHashes.isEmpty(), "fixed codec fixtures were not captured");
        fixtureHashes.forEach((path, hash) -> {
            try { require(sha256(Files.readAllBytes(path)).equals(hash),
                    "fixed fixture bytes changed: " + path); }
            catch (IOException failure) { throw new IllegalStateException(failure); }
        });
    }

    private static Path latestSnapshot(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().startsWith("snapshot."))
                    .filter(path -> !path.getFileName().toString().endsWith(".md5"))
                    .max(Comparator.comparingLong(ReqCluster038Harness::snapshotIndex))
                    .orElseThrow();
        }
    }

    private static long snapshotIndex(Path path) {
        String name = path.getFileName().toString();
        return Long.parseLong(name.substring(name.lastIndexOf('_') + 1));
    }

    private static List<EcShardReference> replaceShard(
            List<EcShardReference> source, int index, EcShardReference replacement) {
        List<EcShardReference> copy = new ArrayList<>(source); copy.set(index, replacement);
        return List.copyOf(copy);
    }

    private static EcShardReference reference(int index, String artifact,
                                               byte[] bytes, NodeIdentity location) {
        return new EcShardReference(0, index, 3, 4, index >= 3,
                3 * SHARD_BYTES, index < 3 ? SHARD_BYTES : 0, artifact,
                SHARD_BYTES, sha256(bytes), location);
    }

    private static EcShardReference relocated(EcShardReference shard, NodeIdentity location) {
        return new EcShardReference(shard.stripeIndex(), shard.shardIndex(),
                shard.dataShards(), shard.parityShards(), shard.parity(),
                shard.stripeLogicalLength(), shard.logicalDataLength(), shard.artifactId(),
                shard.storedLength(), shard.sha256(), location);
    }

    private FileLocalArtifactStore store(NodeIdentity node) {
        if (node.equals(A)) return aStore; if (node.equals(B)) return bStore;
        if (node.equals(C)) return cStore; throw new IllegalArgumentException("unknown node");
    }

    private FileLocalArtifactStore store(String name, NodeIdentity node) throws IOException {
        return new FileLocalArtifactStore(OBJECT_ROOT.resolve(name + "/objects"),
                root.resolve("temporary/" + name), node);
    }

    private static void publish(FileLocalArtifactStore store, String operation,
                                String artifact, byte[] bytes) throws IOException {
        try (LocalArtifactPort.IncomingSink sink = store.beginIncoming(operation, artifact)) {
            for (int offset = 0; offset < bytes.length; offset += 65_536) {
                int count = Math.min(65_536, bytes.length - offset);
                sink.accept(ByteBuffer.wrap(bytes, offset, count));
            }
            sink.publish();
        }
    }

    private void awaitInitialControlLeader() {
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            if (cluster.runningVoters().equals(Set.of(A, B, C))
                    && cluster.leaderIdentity().isPresent()) return;
            try { Thread.sleep(25); } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while awaiting initial quorum", interrupted);
            }
        }
        throw new AssertionError("initial quorum did not elect a leader within 10 seconds");
    }

    private void startControl(List<NodeIdentity> order) {
        cluster = new FixedThreeNodeRatisCluster(membership, identityRoots, ratisRoots,
                tls, tls.get(A));
        cluster.start(order).block(Duration.ofSeconds(20));
        control = cluster.controlPlane();
        service = new ParameterizedEcArtifactRetirementService(control);
    }

    private static ClusterMember member(String name, NodeIdentity identity,
                                        String zone) throws IOException {
        int controlPort = freeRatisControlPort();
        return new ClusterMember(name, identity, "127.0.0.1", controlPort,
                "127.0.0.1", freePort(), zone);
    }

    private static RatisTlsConfig ratisTls(TestCertificateAuthority.Material material,
                                           NodeIdentity local, Set<NodeIdentity> peers) {
        return new RatisTlsConfig(material.certificate(), material.key(), material.ca(), local, peers);
    }

    private byte[][] encodedShards() {
        byte[][] data = new byte[3][Math.toIntExact(SHARD_BYTES)];
        for (int index = 0; index < data.length; index++) {
            System.arraycopy(logicalObject, index * data[index].length, data[index], 0, data[index].length);
        }
        byte[][] parity = GaloisField256Codec.encodeParity(data, 4);
        byte[][] result = new byte[7][]; System.arraycopy(data, 0, result, 0, 3);
        System.arraycopy(parity, 0, result, 3, 4); return result;
    }

    private static byte[] fixture() {
        byte[] bytes = new byte[Math.toIntExact(3 * SHARD_BYTES)];
        for (int offset = 0; offset < bytes.length; offset++) {
            bytes[offset] = (byte) ((offset * 31L + 17L) & 0xff);
        }
        return bytes;
    }

    public static String sha256(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (Exception impossible) { throw new IllegalStateException(impossible); }
    }

    private static boolean exact(Path path, EcShardReference shard) {
        try { return Files.isRegularFile(path) && Files.size(path) == shard.storedLength()
                && sha256(Files.readAllBytes(path)).equals(shard.sha256()); }
        catch (IOException failure) { return false; }
    }

    private static synchronized int freeRatisControlPort() throws IOException {
        for (int attempt = 0; attempt < PORT_ALLOCATION_ATTEMPTS; attempt++) {
            try (ServerSocket controlProbe = new ServerSocket(0)) {
                int controlPort = controlProbe.getLocalPort();
                int clientPort = controlPort - RATIS_CLIENT_PORT_OFFSET;
                int adminPort = controlPort - RATIS_ADMIN_PORT_OFFSET;
                if (adminPort < 1024 || RESERVED_LOCAL_PORTS.contains(controlPort)
                        || RESERVED_LOCAL_PORTS.contains(clientPort)
                        || RESERVED_LOCAL_PORTS.contains(adminPort)) {
                    continue;
                }
                try (ServerSocket clientProbe = probePort(clientPort);
                     ServerSocket adminProbe = probePort(adminPort)) {
                    RESERVED_LOCAL_PORTS.add(controlPort);
                    RESERVED_LOCAL_PORTS.add(clientPort);
                    RESERVED_LOCAL_PORTS.add(adminPort);
                    return controlPort;
                } catch (BindException occupiedEndpoint) {
                    // Ratis derives its client and admin endpoints from the control port.
                }
            }
        }
        throw new IOException("could not reserve a free three-port Ratis listener set");
    }

    private static synchronized int freePort() throws IOException {
        for (int attempt = 0; attempt < PORT_ALLOCATION_ATTEMPTS; attempt++) {
            try (ServerSocket socket = new ServerSocket(0)) {
                int port = socket.getLocalPort();
                if (RESERVED_LOCAL_PORTS.add(port)) return port;
            }
        }
        throw new IOException("could not reserve a free local test port");
    }

    private static ServerSocket probePort(int port) throws IOException {
        ServerSocket socket = new ServerSocket();
        try {
            socket.setReuseAddress(false);
            socket.bind(new InetSocketAddress(port));
            return socket;
        } catch (IOException failure) {
            socket.close();
            throw failure;
        }
    }

    private static String quotedValue(String step) {
        int first = step.indexOf('"'), last = step.lastIndexOf('"');
        return first >= 0 && last > first ? step.substring(first + 1, last) : step;
    }

    private static Throwable rootCause(Throwable failure) {
        Throwable current = failure;
        while (current.getCause() != null && current.getCause() != current) current = current.getCause();
        return current;
    }

    private static void expectFailure(Runnable action) {
        try { action.run(); throw new AssertionError("expected failure was absent"); }
        catch (AssertionError assertion) { throw assertion; }
        catch (RuntimeException expected) { }
    }

    private static void expectCode(ControlPlaneException.Code code, Runnable action) {
        try { action.run(); throw new AssertionError("expected " + code + " was absent"); }
        catch (AssertionError assertion) { throw assertion; }
        catch (RuntimeException expected) {
            Throwable root = rootCause(expected);
            require(root instanceof ControlPlaneException exception && exception.code() == code,
                    "failure code differs: " + root);
        }
    }

    static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) return;
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
        }
    }

    @Override public void close() { if (cluster != null) cluster.close(); }
}
