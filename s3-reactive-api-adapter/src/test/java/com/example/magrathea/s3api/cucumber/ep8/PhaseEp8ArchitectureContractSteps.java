package com.example.magrathea.s3api.cucumber.ep8;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Executable document/source boundary checks. These steps never simulate cluster execution. */
public class PhaseEp8ArchitectureContractSteps {
    private static final String ADR_PATH = "docs/adr/0027-authoritative-cluster-control-plane-and-direct-quorum-data-path.md";
    private static final String IMPLEMENTATION_ADR_PATH = "docs/adr/0028-first-three-node-cluster-implementation-baseline.md";
    private static final String ANTI_ENTROPY_ADR_PATH =
            "docs/adr/0031-bounded-periodic-current-reference-anti-entropy.md";
    private static final List<String> CLUSTER_MODULES = List.of(
            "cluster-protocol",
            "storage-engine-cluster-application",
            "storage-engine-fault-injection-application",
            "cluster-control-ratis-infrastructure",
            "cluster-data-grpc-infrastructure");
    private static final List<String> PUBLICATION_STAGES = List.of(
            "reject or redirect a stale or fenced coordinator",
            "deterministically place the generation on the exact PA-6-selected targets",
            "stream immutable bytes directly to those targets without routing payload through the consensus log",
            "validate length and SHA-256 before each target durably publishes its local immutable artifact",
            "collect at least 2 idempotent durable acknowledgements bound to node UUID, artifact ID, checksum, and epochs",
            "revalidate fencing and consensus-commit one object-reference or manifest generation naming only verified artifacts",
            "return the successful S3 response only after that consensus publication commits");
    private static final Set<String> FAILURES = Set.of(
            "committed topology cannot select 3 independent targets",
            "only 1 checksum-valid durable acknowledgement is received",
            "a stream is cancelled or exceeds its deadline",
            "a target reports a checksum or length mismatch",
            "the coordinator uses a stale topology or policy epoch",
            "control-plane quorum is unavailable before reference publication",
            "consensus reference publication fails after 2 durable acknowledgements");

    private String adr;
    private String implementationAdr;
    private String antiEntropyAdr;
    private String arc42;
    private String c4;
    private String testReport;
    private String failure;

    @Before
    public void reset() {
        adr = null;
        implementationAdr = null;
        antiEntropyAdr = null;
        arc42 = null;
        c4 = null;
        testReport = null;
        failure = null;
    }

    @Given("the canonical decision is {string}")
    public void canonicalDecision(String path) throws IOException {
        assertThat(path).isEqualTo(ADR_PATH);
        adr = Ep8EvidenceSupport.read(path);
    }

    @When("the architecture-contract runner evaluates ADR 0027")
    public void evaluateAdr() throws IOException {
        loadArchitectureDocuments();
        assertThat(adr).contains("# ADR 0027", "## Decision", "## Alternatives Considered", "## Consequences");
    }

    @Then("its status is {string}")
    public void statusIs(String status) {
        assertThat(status).isEqualTo("Accepted — architectural decision only");
        assertThat(adr).contains(
                "## Status",
                "Accepted — architectural authority for the cluster control/data-plane split, approved by the product owner for EP-8 EARLY and implementation-informed by the bounded EP-10 slices.",
                "fixed A/B/C Ratis and direct whole-object baseline from ADR 0028, the bounded current-generation repair refinement in ADR 0029, and bounded periodic current-reference discovery under ADR 0031",
                "anti-entropy beyond fixed A/B/C current-reference obligations",
                "This does not complete ADR 0027's wider target",
                "No production-readiness or general distributed-support claim follows");
        assertThat(antiEntropyAdr).contains(
                "Accepted — implementation-informed for the bounded fixed A/B/C current-reference discovery scope in `REQ-CLUSTER-027`.",
                "Both `REQ-CLUSTER-027` scenarios are `@implemented-and-validated`",
                "2 scenarios / 36 steps",
                "Broad `REQ-CLUSTER-017` remains `@partial`",
                "production readiness remain absent or unvalidated");
    }

    @Then("it selects internal protobuf gRPC over HTTP\\/{int} with mutual TLS and bounded Reactor bridges")
    public void transportDecision(int protocolVersion) {
        assertThat(protocolVersion).isEqualTo(2);
        assertThat(adr).contains("internal-only protobuf gRPC over HTTP/2", "requires mutual TLS", "bounded queues");
        assertThat(arc42).contains("internal-only protobuf gRPC over HTTP/2", "mandatory mTLS");
    }

    @Then("it selects consensus-committed membership and metadata with direct checksum-validated data transfer outside the consensus log")
    public void consensusAndDataSplit() {
        assertThat(adr).contains("Membership is authoritative only when committed through consensus",
                "Large object bytes, replicas, chunks, EC stripes, and EC data/parity shards are not stored in the control log",
                "validates length and checksum");
    }

    @Then("it records embedded Apache Ratis as a planned implementation subject to a time-boxed integration and fault-behavior spike")
    public void ratisIsSpikeGated() {
        assertThat(adr).contains("Use an embedded Apache Ratis integration as the planned Raft implementation",
                "time-boxed spike", "partition/fault behavior", "No current repository evidence proves Ratis");
    }

    @Then("it decides static seeds, stable node identity, membership authority, topology hierarchy, ordered write and read publication, fencing, and failure semantics")
    public void completeDecisionTopics() {
        assertThat(adr).contains("Static seed addresses are bootstrap hints only", "stable persisted UUID",
                "### Ordered write semantics", "### Ordered read semantics", "### Failure, partition, and cancellation semantics",
                "zone → rack → host → disk-set → device", "fencing");
    }

    @Then("it defines CycloneDX, SPDX-normalized license, OWASP, and hardened-runtime evidence gates")
    public void supplyChainDecision() {
        assertThat(adr).contains("CycloneDX SBOMs in both JSON and XML", "SPDX-normalized dependency license inventory",
                "OWASP Dependency-Check", "runtime container-hardening validation");
    }

    @Then("it compares RSocket, plain HTTP\\/{int}, gossip authority, static membership authority, quorum-only metadata, external consensus, data in Raft, and degraded writes")
    public void alternativesAreCompared(int protocolVersion) {
        assertThat(protocolVersion).isEqualTo(2);
        assertThat(adr).contains("### RSocket", "### Plain HTTP/2", "### Gossip as authoritative",
                "### Static membership", "### PA-6 quorum decisions", "### External consensus service",
                "### Store object data in Raft", "### Allow degraded writes");
    }

    @Then("it identifies EP-10 as the owner of networked execution and multi-node fault validation")
    public void ep10OwnsExecution() {
        assertThat(adr).contains(
                "EP-10 must execute", "multi-node validation", "fault-injection gates",
                "fixed A/B/C Ratis and direct whole-object baseline from ADR 0028, the bounded current-generation repair refinement in ADR 0029, and bounded periodic current-reference discovery under ADR 0031",
                "The bounded ADR 0028/0029/0031 implementation evidence upgrades only their exact fixed-cluster requirements",
                "EP-10 remains partial");
        assertThat(implementationAdr).contains(
                "Accepted — implementation-informed baseline for the bounded first fixed three-node EP-10 slice",
                "Acceptance is limited to the evidenced A/B/C topology",
                "The refreshed `ReqCluster014ArchitectureContractCucumberTest` passed **1 scenario/18 steps** in the requirement's sole agreed validation mode.",
                "This upgrades only the bounded status of `REQ-CLUSTER-014`: it is `@implemented-and-validated` for its internal repository-rooted architecture validation mode.",
                "The gate validates source and build boundaries, not S3 behavior",
                "It provides no runtime-side-effect, runtime cluster-behavior, broad-healing, or production-readiness evidence.",
                "ADR 0031 validates `REQ-CLUSTER-027`",
                "anti-entropy beyond current named A/B/C obligations",
                "EP-10 remains partial. Broad `REQ-CLUSTER-017` remains `@partial`; `REQ-CLUSTER-006`, `REQ-CLUSTER-007`, `REQ-CLUSTER-016`, and `REQ-CLUSTER-018` remain `@not-implemented`.",
                "ADR 0032 validates local output-only EC reconstruction",
                "ADR 0035 completed bounded one-stripe EC shard healing under `REQ-CLUSTER-029`",
                "ADR 0036 completed bounded one-stripe S3 EC reads under `REQ-CLUSTER-030`",
                "generalized chaos remains final",
                "No evidence above supports a production-readiness or general distributed-storage claim");
        assertThat(antiEntropyAdr).contains(
                "# ADR 0031 — Bounded periodic current-reference anti-entropy",
                "Accepted — implementation-informed for the bounded fixed A/B/C current-reference discovery scope in `REQ-CLUSTER-027`.",
                "Both `REQ-CLUSTER-027` scenarios are `@implemented-and-validated`; the focused `ReqCluster027CucumberTest` passes **2 scenarios / 36 steps**.",
                "The cursor is query input only. It is never appended to the Ratis log",
                "PA-6 `AntiEntropyPlanner` execution or planner-derived completion evidence",
                "ADR 0030 deterministic storage-pipeline fault injection or general chaos",
                "distributed production readiness");
        assertThat(arc42).contains(
                "EP-10 bounded status boundary (accepted ADRs 0028/0029/0031–0054)",
                "`REQ-CLUSTER-008..015` and `019..048` are implemented and validated within explicit modes",
                "peer-routing target-ingress loss `045` currently passes 6 / 149",
                "established-stream peer response-path loss `048` passes 6 / 147 in two actual runs",
                "91 direct non-test dependencies plus 2 profile declarations, 556 tracked production Java sources",
                "Broad `REQ-CLUSTER-017` and EP-10 remain partial; `006/007/016/018` remain not implemented.",
                "The exact configured 28-runner current-tree selector through `048` passed locally under a user-confirmed systemd sleep inhibitor with `BUILD SUCCESS` in 17:25",
                "all 28 unique expected Surefire runner reports are present",
                "target/ci-ep10/req-cluster-008-015-021-048-focused-mechanisms-local-retry.log",
                "The first 28-runner attempt ended after 6:48 at a transient Surefire fork-startup failure for `ReqCluster038ParameterizedEcRetirementCucumberTest`, with no semantic failure",
                "the immediate focused rerun passed 21 scenarios / 184 steps in 1:40",
                "target/ci-ep10/req-cluster-038-after-048-fork-startup-rerun.log",
                "No remote result exists, and remote CI is not claimed green.",
                "On 2026-07-16, after the `REQ-CLUSTER-040` sources were staged, the refreshed `ReqCluster014ArchitectureContractCucumberTest` passed 1 scenario / 18 steps in `REQ-CLUSTER-014`'s sole internal validation mode.",
                "This validates source and build boundaries only; it is not S3 behavior and proves no runtime side effect.",
                "Status: *implementation-informed / bounded*. `REQ-CLUSTER-019..026`, including `024`, are `@implemented-and-validated`; `REQ-CLUSTER-014` is separately `@implemented-and-validated` only for its internal repository architecture mode. Broad `REQ-CLUSTER-017` remains `@partial`; fixed internal EC 4+2 `015` is separately validated under ADR 0033, while `006/007/016/018` remain `@not-implemented`. No production-readiness, S3 behavior, runtime-side-effect, or broad healing claim follows from `014`.",
                "Status: *implementation-informed / bounded*. Both `REQ-CLUSTER-027` scenarios are `@implemented-and-validated`; the focused gate passes 2 scenarios / 36 steps. Broad `REQ-CLUSTER-017` and EP-10 remain partial.",
                "The cursor is never consensus state",
                "This strategy makes no PA-6 `AntiEntropyPlanner` execution claim",
                "Status: *implementation-informed / implemented-and-validated for the reviewed deterministic target in declared modes*. ADR 0034 / `REQ-CLUSTER-028` remains exact at 10 / 60. Schema-1 local `REQ-PIPELINE-019` passes 11 source scenarios expanding to 26 / 303; replica-frame `REQ-CLUSTER-040` passes 9 source scenarios expanding to 27 / 234. Production remains inert.",
                "The deterministic target was implemented requirement-first in two bounded slices.",
                "`REQ-PIPELINE-019` owns only schema-1 `FLIP_SOURCE_BIT` and `CORRUPT_UNPUBLISHED_TEMP_BYTE` in production `FileSystemStorePort` on a real filesystem.",
                "Its 26 / 303 evidence proves checksum rejection before publication, typed out-of-range ordinary writes, one subscription, exact pooled-buffer release, finite saturation, replay/parallel isolation, mandatory redacted evidence, dual guards, an inert default, and fail-closed plans.",
                "Schema-2 `REQ-CLUSTER-028` remains exact at 10 / 60.",
                "Status: *implementation-informed / implemented-and-validated for internal `REQ-CLUSTER-034`*. The latest focused regression passes 5 scenarios / 26 steps.",
                "Status: *implementation-informed / implemented-and-validated for internal `REQ-CLUSTER-035`*. The latest focused regression passes 5 scenarios / 29 steps.",
                "Status: *implementation-informed / implemented-and-validated*. Shared Business Need `REQ-CLUSTER-036` has 4 Scenario Outlines expanding to 8 scenarios / 118 steps, passed through real three-JVM WebTestClient and actual AWS CLI modes. Scope is one representative current EC 3+4 stripe on fixed A/B/C, not all 34 safe geometries.",
                "Status: *implementation-informed / implemented-and-validated for internal `REQ-CLUSTER-037`*. Five source scenarios expand to 10 scenarios / 90 steps in the focused real Ratis/filesystem/grpc-java UUID-bound-mTLS/codec/all-voter-restart mode.",
                "The implemented transition preserves one complete current `EC_PARAMETERIZED` EC 3+4 stripe and swaps only shard 0 A→B with shard 1 B→A.",
                "Ratis repeats complete fencing through command type 6/version 1 and atomically publishes generation 22; unknown version 2 fails closed.",
                "This rebalance flow grants no retirement or cleanup authority; ADR 0045 separately validates bounded retirement.",
                "Status: *implementation-informed / implemented-and-validated for internal `REQ-CLUSTER-038`*. Five source scenarios expand to 21 scenarios / 184 steps against real three-voter Ratis with codec-byte, global-current-reference, all-voter-restart, and real-filesystem evidence.",
                "The application submits one independent type-41/version-2 `RETIRE` transition for each exact pair; there is no batch or discovery authority.",
                "The application and Ratis compare the complete observed replacement reference and operation with current generation 22, require one-stripe EC 3+4 with all seven canonical obligations, and fence current topology/policy epochs and every immutable shard fact.",
                "Acceptance creates one fixture-neutral geometry- and full-fact-bound V2 `READY` record and permanent global publication fence.",
                "Snapshot schema 5 restores mixed fixed V1 and parameterized V2 records, command results, and fences across all voters.",
                "Status: *implementation-informed / implemented-and-validated*. Seven internal `REQ-CLUSTER-039` source scenarios expand to 18 scenarios / 211 steps against real three-voter Ratis, real target-local filesystems, V1/V2 codec fixtures, all-voter schema-6 snapshot/restart, bounded-scheduler evidence, and filesystem inspection.",
                "The implemented transition advances only the two ADR 0045 version-2 `READY` jobs for old shard 0 on A and old shard 1 on B.",
                "Query types 51–52 and command types 42–45 have explicit version-2 meanings without changing type-41 V2 retirement or any historical version-1 byte or behavior.",
                "Schema 6 semantically validates post-`READY` lifecycle and command/result/event prefixes; malformed pairs, unknown embedded versions, duplicate/conflicting facts, and trailing bytes fail closed.",
                "Schema 5 mixed READY V1/V2 and schemas 1–4 remain byte-compatible.",
                "Only the target-local worker probes or deletes payload; Ratis stores neither payload nor byte probes.",
                "Broad discovery/GC, other geometry or stripe/object cleanup, dynamic membership, scale/readiness, and EP-10 completion remain excluded.",
                "Status: *implementation-informed / implemented-and-validated for internal `REQ-CLUSTER-040`*. Nine source scenarios expand to 27 scenarios / 234 steps in real grpc-java UUID-bound-mTLS, filesystem, fixed A/B/C coordination, and Ratis-observation modes.",
                "The ordinary sink verifies the mutated stream against the original expected facts, deletes its unpublished temporary artifact, and emits no durable acknowledgement.",
                "With one corrupted remote, the byte-exact local artifact and other exact remote satisfy unchanged `W=2`; the coordinator proposes once and real Ratis observation records one reference. With both remotes corrupted, only local remains and no proposal, reference, generation, fallback, degraded write, or success occurs.",
                "Mandatory payload-free evidence uses one lifecycle-owned worker and queue capacity four; a fifth queued task and sticky evidence failure fail visibly and cannot become an acknowledgement or proposal.",
                "Together with local `REQ-PIPELINE-019` at 26 / 303, this completes ADR 0030's reviewed deterministic semantic target in declared internal modes.",
                "Broad partitions, dynamic membership, wider topology/scale/readiness, broad garbage collection, `REQ-CLUSTER-017`, EP-10, and production chaos remain partial or absent.",
                "=== Bounded Independent Control/Data Lifecycle Resilience (accepted ADR 0047)",
                "`REQ-CLUSTER-041` passes 6 source scenarios / 107 expanded steps.",
                "The strategy keeps the real fixed A/B/C topology and existing production coordination path while exercising each co-located Ratis voter and grpc-java replica-data server independently in validation.",
                "Existing independent production lifecycles suffice; the role handles and publication barrier are harness orchestration, not authority.",
                "Status: *implementation-informed / implemented-and-validated for the bounded internal scope*. `REQ-CLUSTER-041` passes 6 source scenarios / 107 expanded steps. Broad `REQ-CLUSTER-018` remains `@not-implemented`; EP-10 and `REQ-CLUSTER-017` remain partial.",
                "=== Bounded Deterministic Replica Receiver Delivery Anomalies (accepted ADR 0048)",
                "Status: *implementation-informed / implemented-and-validated for the bounded internal scope*. `REQ-CLUSTER-042` passes 8 selected executions / 163 expanded steps. Broad `REQ-CLUSTER-018` remains `@not-implemented`; EP-10 and `REQ-CLUSTER-017` remain `@partial`.",
                "A selected 100 ms callback delay under a five-second RPC deadline completes normally, requests no next message before ordinary sink acceptance, and acknowledges only after durable final publication.",
                "Presenting the selected payload at the next-frame offset, or presenting it twice at the same offset, makes the ordinary sink reject exact sequencing, abort and clean unpublished state, and emit no acknowledgement.",
                "A selected 500 ms delay under a 100 ms RPC deadline is cancelled and cleaned up; terminal checks after callback return fence sink access, local publication, acknowledgement, demand advancement, and proposal/submission/reference creation.",
                "With one anomalous remote, exact local plus the other exact remote satisfy unchanged `W=2`, and the committed reference names only those acknowledgers. With both remotes anomalous, preparation refuses below `W=2` before proposal, submission, reference, generation, fallback, or success.",
                "Offset substitution and duplicate sink invocation are receiver delivery anomalies after grpc-java receipt, not real packet, TCP, HTTP/2, grpc-message, or network reorder/duplication.",
                "91 direct non-test dependencies plus 2 profile declarations, 556 tracked production Java sources",
                "Packet/message-level and generalized partitions, proof over unsampled instants, broad split-brain tolerance, delay/reorder/duplication, duplicate identity, arbitrary repeated coordinator changes, two-node availability, dynamic membership, multi-stripe/wider topology, scale, readiness, broad garbage collection, and production chaos remain absent.",
                "Broad `REQ-CLUSTER-017` and EP-10 remain partial; `006/007/016/018` remain not implemented.",
                "=== Bounded TLS-transparent Directional Replica-data Loss (accepted ADR 0049)",
                "Internal `REQ-CLUSTER-043` passes 7 source scenarios / 7 selected executions / 146 expanded steps.",
                "The fixed A coordinator opens ordinary replica-data connections to B and C through test-only TCP proxies.",
                "real grpc-java UUID-bound mTLS bytes remain unchanged and opaque",
                "The proxy/harness changes no production code and has no production authority, API, TLS endpoint, payload interpretation, durability/acknowledgement authority, membership role, or Ratis authority.",
                "It forwards arbitrary opaque TCP stream chunks, not IP packets.",
                "Ratis/control faults, packet semantics, delay/reordering/duplication, stale leader/split brain, duplicate identity, dynamic membership, scale/readiness, broad `REQ-CLUSTER-018`, and EP-10 completion remain excluded.",
                "The exact configured 28-runner current-tree selector through `048` passed locally under a user-confirmed systemd sleep inhibitor with `BUILD SUCCESS` in 17:25",
                "all 28 unique expected Surefire runner reports are present",
                "target/ci-ep10/req-cluster-008-015-021-048-focused-mechanisms-local-retry.log",
                "No remote result exists, and remote CI is not claimed green.",
                "The latest `REQ-CLUSTER-029` regression passes 4 scenarios / 29 steps, including six interruption boundaries and explicit `BLOCKED`; fixed and representative parameterized reads are separate ADR 0036/0043 evidence, while multi-stripe healing/reads, wider-geometry healing, scale, and readiness are excluded",
                "`REQ-CLUSTER-030` passes 4 scenarios / 44 steps through WebTestClient and AWS CLI against three independent JVMs.",
                "All five `REQ-PIPELINE-017` scenarios are `@implemented-and-validated`; the focused gate passes 5 scenarios / 46 steps and all 15 four-of-six EC 4+2 survivor combinations.",
                "No broad distributed-production claim follows from bounded mechanism slices.",
                "Current capability status comes from the shared Gherkin appendix",
                "ADR 0057 defines the separately validated fixed-HA3 production-candidate boundary.");
        assertThat(testReport).contains(
                "Opt-in EP-10 real-process acceptance, focused EP-8 supply-chain, and Docker-required `REQ-OPS-023/025` modes were not activated; their separately reported evidence is not replaced by these totals.",
                "These hashes remain historical evidence only: the production reactor now composes `cluster-protocol`, `storage-engine-fault-injection-application`, `storage-engine-cluster-application`, `cluster-control-ratis-infrastructure`, and `cluster-data-grpc-infrastructure`, and no new clean-revision application SBOM/license/image packet was generated after that expansion.",
                "Therefore current complete-reactor `REQ-SUPPLY-001` is `@implemented-not-e2e-validated`; the other EP-8 requirement statuses and their explicit limitations remain unchanged.",
                "Historical EP-10 bounded fixed-cluster and current-generation repair evidence (2026-07-13)",
                "That evidence point did not yet execute the complete `024` real-filesystem/gRPC matrix; this sentence records the historical limitation rather than current status.",
                "Focused `REQ-CLUSTER-024` completion evidence (2026-07-14)",
                "At this earlier `024` evidence checkpoint, broad `017` remained `@partial`, `006/007/015/016/018` remained `@not-implemented`, and `014` still awaited its separate architecture-only reconciliation recorded below.",
                "This evidence is bounded: it is not general chaos, broad partition tolerance, rolling upgrade, dynamic membership, anti-entropy, rebalance, orphan cleanup, or production readiness.",
                "Focused `REQ-CLUSTER-014` architecture completion evidence (2026-07-14)",
                "`ReqCluster014ArchitectureContractCucumberTest` passed **1 scenario / 17 steps** in the requirement's sole agreed internal validation mode.",
                "`REQ-CLUSTER-014` is now `@implemented-and-validated` only for this repository-rooted source/build architecture contract; it is not S3 behavior and proves no runtime side effect, broad healing, or production readiness.",
                "Focused `REQ-CLUSTER-027` periodic current-reference anti-entropy evidence (2026-07-14)",
                "`ReqCluster027CucumberTest` passed exactly **2 scenarios / 36 steps**.",
                "Both `REQ-CLUSTER-027` scenarios are `@implemented-and-validated`; broad `017` remains partial because rebalance, automated orphan cleanup, and wider healing/topology coverage remain absent.",
                "The non-publishing EP-10 CI job subsequently ran for `6532f9b6` in workflow `29398547323`, but the combined job failed; no passing remote `REQ-CLUSTER-027` result is claimed.",
                "The cursor is process-local, pages are not one frozen scan, payload remains outside Ratis, PA-6 plans remain planner output, and no production scale/readiness or ADR 0030 general chaos is claimed.",
                "Focused `REQ-PIPELINE-017` bounded local EC reconstruction evidence (2026-07-14 reconciliation)",
                "`ReqPipeline017EcReconstructionCucumberTest` passed exactly **5 scenarios / 46 steps**.",
                "all 15 four-of-six survivor combinations",
                "This is local output-only evidence",
                "Focused `REQ-CLUSTER-015` fixed distributed EC 4+2 evidence (2026-07-14)",
                "`ReqCluster015DistributedEcCucumberTest` passed exactly **5 scenarios / 40 steps**.",
                "Focused `REQ-CLUSTER-029` fixed EC shard-healing evidence (2026-07-15)",
                "the latest compatibility regression passes exactly **4 executed scenarios / 29 steps** against real three-node Ratis, filesystem shard stores, and grpc-java/mTLS reads.",
                "Focused `REQ-CLUSTER-030` clustered S3 fixed-EC read evidence (2026-07-15)",
                "`PhaseEp10CreateBucketRealProcessCucumberTest` passes the `030` subset at exactly **4 executed scenarios / 44 steps**",
                "Focused `REQ-CLUSTER-036` authoritative parameterized clustered S3 read evidence (2026-07-16)",
                "shared Business Need `REQ-CLUSTER-036` is `@implemented-and-validated`; its 4 Scenario Outlines expand to **8 scenarios / 118 steps**, all passing through real three-JVM WebTestClient and actual AWS CLI modes.",
                "This is representative one-stripe EC 3+4 read evidence, not all 34 safe geometries; later `REQ-CLUSTER-038/039` separately validate only bounded retirement and exact two-job cleanup. Other parameterized cleanup, multi-stripe, wider geometry/membership, scale/readiness, broad `REQ-CLUSTER-017`, and EP-10 remain incomplete or partial. ADR 0030's bounded deterministic target is separately complete under `REQ-PIPELINE-019` and `REQ-CLUSTER-040`; broad realistic chaos remains absent.",
                "Focused `REQ-CLUSTER-037` bounded parameterized EC rebalance evidence (2026-07-16)",
                "`REQ-CLUSTER-037` is `@implemented-and-validated`; five source scenarios execute as **10 scenarios / 90 steps** in focused real three-voter Ratis, filesystem, grpc-java UUID-bound mTLS, codec, all-voter snapshot/restart, and filesystem-inspection mode.",
                "The exact one-stripe `EC_PARAMETERIZED` EC 3+4 operation swaps shard 0 A→B and shard 1 B→A, changing generation 21 A=`0,3,6`, B=`1,4`, C=`2,5` atomically to generation 22 A=`1,3,6`, B=`0,4`, C=`2,5` only after exactly seven durable acknowledgements.",
                "Command type 6/version 1 rejects unknown version 2; exact lost-response replay performs zero shard I/O and creates no generation; all-voter schema-4 restart restores the exact result; historical fixed type-4 command and reference bytes remain unchanged.",
                "Payload stays outside Ratis, both old sources remain byte-exact and non-authoritative, and no retirement, tombstone, deletion authorization, deletion, or cleanup occurs.",
                "The later `REQ-CLUSTER-038` evidence below supersedes only the retirement status and current production count.",
                "Focused `REQ-CLUSTER-038` bounded parameterized EC retirement evidence (2026-07-16)",
                "`ReqCluster038ParameterizedEcRetirementCucumberTest` passes all **5 source scenarios expanded to 21 scenarios / 184 steps** against real three-voter Ratis.",
                "Exactly two old generation-21 EC 3+4 source pairs retire independently after complete current-reference/replacement/geometry/epoch/global-unreachability/five-minute-retention fencing.",
                "fixture-neutral geometry/full-fact-bound V2 IDs, codec bytes, type-41/version-2-only parameterized `RETIRE`",
                "durable idempotent `READY` records and global publication fences",
                "all-voter schema-5 mixed-V1/V2 snapshot/restart",
                "Both old files remain present and byte-exact at this retirement boundary; Ratis contains no payload or byte inspection.",
                "Regressions pass `REQ-CLUSTER-032` **4 / 22**, `037` **10 / 90**, `034` **5 / 26**, `035` **5 / 29**, fixed publication `015` **5 / 40**, and fixed healing `029` **4 / 29**.",
                "Focused `REQ-CLUSTER-039` bounded parameterized EC cleanup evidence (2026-07-16)",
                "Seven source scenarios expand to **18 scenarios / 211 steps**, all passing against real three-voter Ratis and real target-local filesystems with V1/V2 codec fixtures, schema-6 snapshot/restart on every voter, bounded scheduler evidence, and filesystem inspection.",
                "Exactly the two V2 jobs from `REQ-CLUSTER-038` are in scope.",
                "Schema 6 rejects malformed command/result pairs, unknown embedded versions, duplicate/conflicting facts, and trailing bytes.",
                "Schema 5 mixed READY V1/V2, schemas 1–4, and all fixed V1 command/query/job/token/snapshot bytes remain compatible; type-41 V2 retirement is unchanged.",
                "Regressions pass `032` **4 / 22**, `037` **10 / 90**, and `038` **21 / 184**; latest accepted `034` **5 / 26** and `035` **5 / 29** remain current; prior `036` **8 / 118** was not rerun.",
                "local `REQ-PIPELINE-019` remains green at **11 source scenarios → 26 scenarios / 303 steps** through production `FileSystemStorePort` and a real filesystem.",
                "Its exact source/temp corruption, pre-publication checksum rejection, ordinary out-of-range write, one subscription, pooled-buffer ownership, cancellation/discard, replay/parallel isolation, one-worker/queue-four/fifth saturation, bounded redacted evidence, dual guards, inert default, and fail-closed plans remain validated.",
                "Schema-2 `REQ-CLUSTER-028` remains exact at **10 / 60**.",
                "The architecture contract covers **91 direct dependencies + 2 profile declarations** and **556 production Java sources**",
                "all **9 source scenarios expand to 27 scenarios / 234 steps** and pass with real grpc-java UUID-bound mTLS, real filesystem persistence, fixed A/B/C `ClusterWriteCoordinator`, real Ratis publication observation, deterministic schema-1 evidence, and resource inspection.",
                "One corrupt remote emits no ack while local plus the other exact remote satisfy unchanged `W=2`; two corrupt remotes leave only local and produce no proposal/reference/degraded write.",
                "`REQ-PIPELINE-019` plus `040` complete ADR 0030's reviewed deterministic target only in declared modes.",
                "Broad partitions, dynamic membership, wider topology/scale/readiness, broad GC, broad `REQ-CLUSTER-017`, EP-10, S3, and production chaos/readiness remain partial or absent.",
                "Legacy random `FaultInjectingStorageCluster`/`ChaosStrategy` remains exploratory and need not be productionized.",
                "Focused `REQ-CLUSTER-043` TLS-transparent directional replica-data stream-loss evidence (2026-07-17)",
                "all **7 source scenarios / 7 selected executions / 146 expanded steps** pass using real fixed A/B/C Apache Ratis, real `FileLocalArtifactStore` filesystem sinks, grpc-java UUID-bound mTLS through deterministic test-only proxies, and production `ClusterWriteCoordinator`.",
                "Production is unchanged.",
                "The proxy forwards arbitrary opaque TCP stream chunks, **not IP packets**.",
                "Prior exact configured local EP-10 focused selector through `REQ-CLUSTER-043`",
                "23 configured runners / Maven `12:39 min`",
                "Superseded as current combined evidence by the all-24 result below.",
                "Focused `REQ-CLUSTER-048` bounded established-stream Ratis peer response-path loss evidence (2026-07-19)",
                "all **6 source scenarios / 147 expanded steps** pass twice",
                "Production and C4 remain unchanged.",
                "The exact configured **28-runner** current-tree selector through `048` passed locally under a user-confirmed systemd sleep inhibitor with `BUILD SUCCESS` in **17:25**",
                "target/ci-ep10/req-cluster-008-015-021-048-focused-mechanisms-local-retry.log",
                "The first combined attempt failed at Surefire fork startup for `ReqCluster038ParameterizedEcRetirementCucumberTest` after 6:48, with no semantic failure",
                "the immediate focused rerun passed `ReqCluster038ParameterizedEcRetirementCucumberTest` 21/184 in 1:40",
                "target/ci-ep10/req-cluster-038-after-048-fork-startup-rerun.log",
                "The retry combined 28-runner passed with all expected Surefire runner reports present and zero failures/errors.",
                "No remote result exists, and remote CI is not claimed green.",
                "Broad `REQ-CLUSTER-018` remains not implemented; EP-10 and `REQ-CLUSTER-017` remain partial.",
                "Focused `REQ-CLUSTER-042` bounded receiver-delivery evidence (2026-07-17)",
                "all **8 selected executions / 163 expanded steps** pass using real fixed A/B/C Apache Ratis, real `FileLocalArtifactStore` sinks, grpc-java UUID-bound mTLS, and production `ClusterWriteCoordinator`.",
                "A selected 100 ms receiver callback delay succeeds under the five-second deadline with maximum-one inbound demand and one durable acknowledgement.",
                "Presenting frame 2 at next offset 131,072, or presenting it twice at offset 65,536, triggers the ordinary sink's contiguous-offset rejection, cleans unpublished state, requests no later frame, and emits no acknowledgement.",
                "A 500 ms callback under a 100 ms RPC deadline is cancelled; when it later returns, terminal checks fence sink access, local publication, demand, acknowledgement, proposal, submission, and commit.",
                "With B anomalous, exact A+C acknowledgements publish one real Ratis reference at unchanged `W=2`; with B and C anomalous, coordination refuses before proposal/submission.",
                "This is receiver-side behavior after grpc-java receipt, **not packet, TCP, HTTP/2, grpc-message, or network reordering/duplication**.",
                "Inventory remains **556 production Java sources** and **91 direct non-test dependencies + 2 profile declarations**.",
                "Late local reconciliation ran the exact configured **22-runner** selector through `REQ-CLUSTER-042` as one Maven command; it passed with `BUILD SUCCESS` and Maven total time **`01:28 h`**, with complete output at `target/ci-ep10/req-cluster-008-015-021-042-focused-mechanisms-local.log`.",
                "The reported **4685 s** `ReqCluster038ParameterizedEcRetirementCucumberTest` time is host-suspension-contaminated, not a performance regression",
                "KDE PowerDevil suspended the host from **03:08:09 to 04:24:42** (**1 h 16 min 33 s**)",
                "Subtracting suspension gives an approximate active combined elapsed time of **11 min 27 s**.",
                "The exact scenario rerun recorded `Before` **2.322 s**, runner **6.217 s**, and Maven reactor **10.626 s** in `target/req038-slow-scenario-rerun.log` (`BUILD SUCCESS`).",
                "The **20-minute active budget is not contradicted**.",
                "No remote GitHub Actions result exists, and remote CI is not claimed green.",
                "Broad `REQ-CLUSTER-018` remains not implemented; EP-10 and `REQ-CLUSTER-017` remain partial.",
                "Focused `REQ-CLUSTER-041` split-role lifecycle evidence (2026-07-16; combined selector reconciled 2026-07-17)",
                "all **6 source scenarios / 107 expanded steps** pass using real fixed A/B/C Apache Ratis, three `FileLocalArtifactStore` instances, grpc-java UUID-bound mTLS, `ClusterWriteCoordinator`, and a deterministic pre-submission publication barrier.",
                "No production code changed because existing independent lifecycles suffice; harness role handles and the barrier are not authority.",
                "At that checkpoint, local reconciliation ran the exact configured **21-runner** EP-10 focused selector through `REQ-CLUSTER-041`; all runners passed as one Maven command in **11:11**, with complete output at `target/ci-ep10/req-cluster-008-015-021-041-focused-mechanisms-local.log`. No remote GitHub Actions result exists for this selector, and remote CI is not claimed green.",
                "The generated appendix is fresh at **667 scenarios / 34 feature files**.",
                "Broad `REQ-CLUSTER-018` remains not implemented for asymmetric packet-level directions, delay/reorder, stale leaders/split brain, duplicate identity, repeated coordinator changes, two-node availability, dynamic membership, scale, and readiness.",
                "EP-10 and `REQ-CLUSTER-017` remain partial.",
                "Gherkin requirements/specs ARC42 appendix:",
                "Focused `REQ-CLUSTER-048` bounded established-stream Ratis peer response-path loss evidence (2026-07-19)",
                "The generated appendix is fresh at **667 scenarios / 34 feature files**",
                "Broad `REQ-CLUSTER-018` remains not implemented; EP-10 and `REQ-CLUSTER-017` remain partial.");
    }

    @Given("ADR 0027 defines the planned gRPC surface for membership, control coordination, artifact transfer, verification, health evidence, and durable recovery-job execution")
    public void grpcSurface() throws IOException {
        loadArchitectureDocuments();
        assertThat(adr).contains("membership/control coordination", "replica or EC-shard transfer", "verification",
                "health evidence", "execution of durable recovery jobs");
    }

    @When("the architecture boundary is compared with the S3 Data Plane and Admin Control Plane")
    public void compareBoundaries() {
        assertThat(arc42).contains("S3 Data Plane", "Admin Control Plane", "MUST NOT expose object/bucket CRUD");
        assertThat(c4).contains(
                "S3 Data Plane", "Admin Control Plane", "Cluster Node Runtime",
                "It exposes no separate object API",
                "Versioned internal protobuf contracts",
                "It contains no S3 facade");
    }

    @Then("external create, list, read, write, delete, tagging, versioning, ACL, metadata, multipart, bucket, and object operations remain available only through S3-compatible endpoints")
    public void s3OnlyObjectApi() throws IOException {
        String s3Routes = Ep8EvidenceSupport.read("s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3PathRouter.java");
        assertThat(s3Routes).contains("createBucket", "listObjects", "putObject", "getObject", "deleteObject",
                "tagging", "versioning", "Acl", "multipart");
        assertThat(adr).contains("S3-compatible endpoints remain the only external object and bucket API");
    }

    @Then("no cluster protobuf service or Admin route exposes those object or bucket operations")
    public void noAlternateObjectApi() throws IOException {
        String admin = Ep8EvidenceSupport.read("admin-api-adapter/src/main/java/com/example/magrathea/admin/web/AdminRouter.java");
        assertThat(admin).doesNotContain("/admin/objects", "/admin/buckets/{bucket}/objects", "/admin/multipart");
        assertInternalClusterCompositionBoundary();
    }

    @Then("an inter-node request cannot bypass S3 authentication, authorization, or the object-store to storage-engine application boundary")
    public void noBoundaryBypass() {
        assertThat(adr).contains("cannot expose public object/bucket semantics", "bypass S3 authorization");
        assertThat(c4).contains("storageEngineRepositoryAdapter", "storageEngineReactiveApplication");
    }

    @Then("Admin access remains limited to topology, configuration, backend status, and operational evidence that has no S3 API equivalent")
    public void adminBoundary() throws IOException {
        String admin = Ep8EvidenceSupport.read("admin-api-adapter/src/main/java/com/example/magrathea/admin/web/AdminRouter.java");
        assertThat(admin).contains("/admin/backend-status", "/admin/storage-policies", "/admin/storage-devices",
                "/admin/disk-sets", "/admin/reports/");
        assertThat(arc42).contains("Admin Control Plane MUST NOT expose object/bucket CRUD");
    }

    @Then("the inter-node listener is classified as internal-only and mutual-TLS authenticated rather than advertised as a supported client endpoint")
    public void listenerIsInternal() {
        assertThat(adr).contains("internal-only protobuf gRPC", "mutual TLS", "not a third public facade");
        assertThat(c4).contains(
                "It exposes no separate object API",
                "Versioned internal protobuf contracts and generated messages/stubs",
                "It contains no S3 facade",
                "Ratis gRPC/HTTP2 with mTLS",
                "Application gRPC/HTTP2 streaming with mTLS",
                "peers require stable-UUID-bound mTLS");
        assertInternalClusterCompositionBoundary();
    }

    @Given("the initial replicated policy is {string} with degraded writes disabled")
    public void replicatedPolicy(String policy) throws IOException {
        loadArchitectureDocuments();
        assertThat(policy).isEqualTo("N=3, W=2");
        assertThat(adr).contains("initial replicated-data policy is `N=3, W=2`", "Degraded writes are disabled");
    }

    @Given("a coordinator has resolved a consensus-committed membership snapshot, topology epoch {string}, policy epoch {string}, and current object generation {string}")
    public void committedSnapshot(String topologyEpoch, String policyEpoch, String generation) {
        assertThat(List.of(topologyEpoch, policyEpoch, generation)).containsExactly("topology-42", "policy-17", "generation-8");
    }

    @When("the architecture-contract runner evaluates publication of operation {string} for bucket {string} and key {string}")
    public void evaluatePublication(String operation, String bucket, String key) {
        assertThat(List.of(operation, bucket, key)).containsExactly("put-photos-2026-001", "archive-2026", "photos/launch-day/original.tiff");
    }

    @Then("the required stages have exactly this order:")
    public void exactPublicationOrder(DataTable table) throws IOException {
        List<List<String>> rows = table.cells();
        assertThat(rows.get(0)).containsExactly("order", "required stage");
        assertThat(rows.subList(1, rows.size())).hasSize(PUBLICATION_STAGES.size());
        for (int i = 0; i < PUBLICATION_STAGES.size(); i++) {
            assertThat(rows.get(i + 1)).containsExactly(Integer.toString(i + 1), PUBLICATION_STAGES.get(i));
        }
        int previous = -1;
        for (String marker : List.of("1. Resolve", "2. Invoke", "3. Stream", "4. Each target", "5. Require", "6. Revalidate", "7. Acknowledge")) {
            int current = adr.indexOf(marker);
            assertThat(current).as("ordered ADR marker %s", marker).isGreaterThan(previous);
            previous = current;
        }
        assertThat(adr).contains(
                "PA-6 `DistributedPlacementPlanner`",
                "remain deterministic, side-effect-free policy components",
                "2. Invoke the pure placement policy");
        String writeCoordinator = Ep8EvidenceSupport.read(
                "storage-engine-cluster-application/src/main/java/com/example/magrathea/storageengine/cluster/application/ClusterWriteCoordinator.java");
        assertThat(writeCoordinator).contains(
                "private final DistributedPlacementPlanner placementPlanner;",
                "PlacementDecision placement = placementPlanner.plan(",
                "PA-6 could not select three independent fixed replica targets",
                "return prepare(bucket, objectKey, artifact).flatMap(this::publish);",
                "return publicationService.publish(prepared.proposal());");
        assertInOrder(c4, List.of(
                "Runtime: Bounded Fixed-Cluster Whole-Object Write",
                "7. Use pure storage placement to select A/B/C at N=3/W=2",
                "8. Stage and directly transfer the immutable whole-object artifact",
                "9. Return identity-bound checksum-valid durable acknowledgements from selected nodes",
                "10. Only after W=2, submit the verified object-reference generation",
                "11. Commit the reference through A/B/C quorum before S3 success"));
        assertThat(c4).contains(
                "Pure storage placement selects fixed nodes A/B/C for N=3",
                "direct replica transfer must obtain W=2 checksum-valid durable acknowledgements",
                "There is no degraded write: fewer than two data acknowledgements or loss of control quorum fails publication",
                "C3 Component: Excluded Cluster Capabilities",
                "The fixed A/B/C cluster scope excludes clustered multipart and conditional/versioned writes",
                "Excluded clustered object semantics",
                "Excluded erasure-coded transfer",
                "Excluded dynamic membership lifecycle",
                "Excluded repair-adjacent operations",
                "Excluded broader partition handling");
    }

    @Then("stable operation and artifact identifiers make a retried stage idempotent")
    public void idempotentRetries() {
        assertThat(adr).contains("Retries use stable operation and artifact identifiers", "idempotent acknowledgement");
    }

    @Given("replicated write operation {string} requires policy {string}")
    public void failedWritePolicy(String operation, String policy) throws IOException {
        loadArchitectureDocuments();
        assertThat(operation).isEqualTo("put-photos-2026-002");
        assertThat(policy).isEqualTo("N=3, W=2");
    }

    @Given("the planned failure is {string}")
    public void plannedFailure(String value) {
        assertThat(FAILURES).contains(value);
        failure = value;
    }

    @When("the architecture-contract runner evaluates its publication outcome")
    public void evaluateFailureOutcome() {
        assertThat(failure).isNotBlank();
    }

    @Then("the outcome is {string}")
    public void failureOutcome(String outcome) {
        assertThat(outcome).isEqualTo("write-failed-not-published");
    }

    @Then("no successful S3 response is permitted")
    public void noSuccessfulResponse() { assertThat(adr).contains("fails and no object-reference generation is published"); }

    @Then("no object-reference or manifest generation is visible for the failed operation")
    public void noVisibleGeneration() { assertThat(adr).contains("must not expose them as an object generation"); }

    @Then("any durable staged artifacts remain unreachable orphans eligible only for durable fenced cleanup")
    public void orphanCleanup() { assertThat(adr).contains("safe orphans for a durable, fenced cleanup job"); }

    @Then("the architecture never lowers target diversity, write quorum, checksum validation, or consensus publication requirements as an implicit fallback")
    public void noDegradedFallback() { assertThat(adr).contains("Allow degraded writes below", "Rejected by default"); }

    @Then("this expected failure is a planned EP-10 contract rather than evidence of implemented fault handling")
    public void failureOwnedByEp10() { assertThat(arc42).contains("fault-injection evidence", "EP-10"); }

    @Given("storage node {string} has persisted UUID {string}")
    public void stableUuid(String node, String uuid) throws IOException {
        loadArchitectureDocuments();
        assertThat(node).isEqualTo("node-7f4c");
        assertThat(uuid).matches("[0-9a-f-]{36}");
    }

    @Given("static seed addresses {string} are bootstrap hints")
    public void staticSeeds(String seeds) { assertThat(seeds.split(",")).hasSize(3); assertThat(adr).contains("bootstrap hints only"); }

    @When("the planned node changes address and rotates its mutual-TLS certificate")
    public void addressAndCertificateChange() { assertThat(adr).contains("Certificate rotation and address changes retain the UUID"); }

    @Then("its persisted UUID remains its storage identity")
    public void uuidRemainsIdentity() { assertThat(adr).contains("stable persisted UUID created once for its storage identity"); }

    @Then("hostname, address, process ID, certificate serial, and seed-list position are not identity")
    public void transientValuesNotIdentity() { assertThat(adr).contains("Hostname, address, process ID, certificate serial number, and seed-list position are not node identity"); }

    @Then("adding or removing a seed does not add, remove, promote, demote, or replace a member")
    public void seedsDoNotChangeMembership() { assertThat(adr).contains("neither the membership database nor an availability oracle"); }

    @Then("admission, promotion, demotion, replacement, removal, incarnation, and fencing become authoritative only through a committed consensus transition")
    public void consensusMembershipAuthority() { assertThat(adr).contains("Admission, promotion, demotion, replacement, and removal are explicit consensus-controlled transitions", "incarnation/fencing state"); }

    @Then("a second live node presenting UUID {string} is rejected or fenced")
    public void duplicateUuidFenced(String uuid) { assertThat(uuid).hasSize(36); assertThat(adr).contains("cloning one UUID into two live nodes is rejected or fenced"); }

    @Then("these transitions remain planned until EP-10 supplies networked consensus evidence")
    public void transitionsRemainPlanned() { assertThat(adr).contains("EP-10", "No current repository evidence proves Ratis or Raft production behavior"); }

    @Given("node {string} is a consensus-committed member")
    public void committedMember(String node) throws IOException { loadArchitectureDocuments(); assertThat(node).isEqualTo("node-7f4c"); }

    @Given("its heartbeats are missed until liveness state {string} is reached")
    public void suspicionState(String state) { assertThat(state).isEqualTo("SUSPECT"); }

    @When("the planned placement service evaluates a new generation")
    public void placementEvaluatesGeneration() { assertThat(adr).contains("temporarily ineligible for new placement"); }

    @Then("it may exclude {string} from proposed new targets and record the suspicion evidence")
    public void suspicionAffectsPlacement(String node) { assertThat(node).isEqualTo("node-7f4c"); assertThat(adr).contains("Health suspicion can exclude a target"); }

    @Then("missed heartbeats, RPC timeout, partition, or seed removal do not change authoritative membership")
    public void suspicionCannotEvict() { assertThat(adr).contains("missed heartbeats, RPC timeout, or seed removal never auto-evicts"); }

    @Then("eviction or replacement requires an explicit safe consensus configuration transition")
    public void safeMembershipTransition() { assertThat(adr).contains("explicit consensus-controlled transitions using safe configuration changes"); }

    @Then("loss of control-plane quorum prevents that transition and all new object-reference publication")
    public void quorumLossBlocksPublication() { assertThat(adr).contains("Loss of control-plane quorum prevents membership changes and new reference publication"); }

    @Then("the cluster contract fails writes instead of allowing split-brain or degraded publication")
    public void failInsteadOfSplitBrain() { assertThat(adr).contains("fails writes rather than accepting split-brain or degraded writes"); }

    @Given("the planned YAML topology catalog {string} declares the hierarchy {string}")
    public void topologyHierarchy(String path, String hierarchy) throws IOException {
        loadArchitectureDocuments();
        assertThat(path).isEqualTo("config/storage/cluster-topology.yml");
        assertThat(hierarchy).isEqualTo("zone → rack → host → disk-set → device");
        assertThat(adr).contains(hierarchy);
    }

    @Given("host {string} binds node UUID {string}")
    public void hostBindsUuid(String host, String uuid) { assertThat(host).isEqualTo("host-a-01"); assertThat(uuid).hasSize(36); }

    @Given("disk set {string} owns device {string} at storage root {string}")
    public void diskSetOwnsDevice(String diskSet, String device, String root) { assertThat(List.of(diskSet, device, root)).containsExactly("disk-set-hot-a-01", "nvme-a-01", "/var/lib/magrathea/data/nvme-a-01"); }

    @When("an authoritative topology and policy snapshot is constructed for PA-6")
    public void authoritativeSnapshot() { assertThat(adr).contains("construct authoritative snapshots"); }

    @Then("every identity has one valid parent and every device has one owner")
    public void uniqueParentAndOwner() { assertThat(adr).contains("parent-linked identities", "conflicting device ownership"); }

    @Then("duplicate identities, broken parent links, conflicting device ownership, and impossible policy constraints are rejected")
    public void topologyValidation() { assertThat(adr).contains("rejects duplicate identities, broken parent links, impossible policy constraints, and conflicting device ownership"); }

    @Then("topology and policy snapshots carry consensus-controlled epochs used to fence stale publication")
    public void epochFencing() { assertThat(adr).contains("consensus-controlled epochs", "fenced from publishing"); }

    @Then("{string}, {string}, {string}, {string}, and {string} remain deterministic side-effect-free components in {string}")
    public void purePa6Components(String placement, String quorum, String antiEntropy, String rebalance, String readiness, String module) throws IOException {
        assertThat(List.of(placement, quorum, antiEntropy, rebalance, readiness)).containsExactly(
                "DistributedPlacementPlanner", "QuorumPolicy", "AntiEntropyPlanner", "RebalancePlanner", "DistributedReadinessReporter");
        assertThat(module).isEqualTo("storage-engine-domain");
        for (String type : List.of(placement, quorum, antiEntropy, rebalance, readiness)) {
            assertThat(Ep8EvidenceSupport.path("storage-engine-domain/src/main/java/com/example/magrathea/storageengine/domain/distributed/" + type + ".java")).isRegularFile();
        }
        assertThat(adr).contains("remain deterministic, side-effect-free policy components");
    }

    @Then("no gRPC, protobuf, Ratis, clock, persistence, retry-loop, or network-client type enters that pure policy core")
    public void noInfrastructureInPolicyCore() throws IOException {
        try (Stream<java.nio.file.Path> files = Files.walk(Ep8EvidenceSupport.path("storage-engine-domain/src/main/java/com/example/magrathea/storageengine/domain/distributed"))) {
            String source = files.filter(path -> path.toString().endsWith(".java"))
                    .map(path -> { try { return Files.readString(path); } catch (IOException e) { throw new RuntimeException(e); } })
                    .reduce("", (left, right) -> left + "\n" + right);
            assertThat(source).doesNotContain("io.grpc", "org.apache.ratis", "com.google.protobuf", "java.time.Clock", "Repository", "Retry", "NetworkClient");
        }
    }

    @Then("cluster application services adapt authoritative snapshots into PA-6 inputs and execute its decisions without replacing PA-6 semantics")
    public void applicationAdaptsPolicy() { assertThat(adr).contains("construct authoritative snapshots for them and execute their decisions"); }

    private void loadArchitectureDocuments() throws IOException {
        if (adr == null) adr = Ep8EvidenceSupport.read(ADR_PATH);
        if (implementationAdr == null) implementationAdr = Ep8EvidenceSupport.read(IMPLEMENTATION_ADR_PATH);
        if (antiEntropyAdr == null) antiEntropyAdr = Ep8EvidenceSupport.read(ANTI_ENTROPY_ADR_PATH);
        if (arc42 == null) arc42 = Ep8EvidenceSupport.read("docs/arc42/src/02_architecture_constraints.adoc")
                + Ep8EvidenceSupport.read("docs/arc42/src/04_solution_strategy.adoc")
                + Ep8EvidenceSupport.read("docs/arc42/src/05_building_block_view.adoc")
                + Ep8EvidenceSupport.read("docs/arc42/src/06_runtime_view.adoc")
                + Ep8EvidenceSupport.read("docs/arc42/src/07_deployment_view.adoc")
                + Ep8EvidenceSupport.read("docs/arc42/src/08_concepts.adoc")
                + Ep8EvidenceSupport.read("docs/arc42/src/10_quality_requirements.adoc");
        if (c4 == null) c4 = Ep8EvidenceSupport.read("docs/c4/workspace.dsl");
        if (testReport == null) testReport = Ep8EvidenceSupport.read("docs/test-report.md");
    }

    private void assertInternalClusterCompositionBoundary() {
        try {
            String bootstrapPom = Ep8EvidenceSupport.read("bootstrap-application/pom.xml");
            assertThat(dependencyBlock(bootstrapPom, "cluster-control-ratis-infrastructure"))
                    .contains("<scope>compile</scope>");
            assertThat(dependencyBlock(bootstrapPom, "cluster-data-grpc-infrastructure"))
                    .contains("<scope>compile</scope>");

            String bootstrapComposition = Ep8EvidenceSupport.read(
                    "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/ClusterProfileConfiguration.java");
            assertThat(bootstrapComposition).contains(
                    "@Profile(\"storage-engine & cluster\")",
                    "ClusterNodeRuntime clusterNodeRuntime(",
                    "ClusterWriteCoordinator clusterWriteCoordinator(");
            assertThat(Ep8EvidenceSupport.read(
                    "bootstrap-application/src/main/java/com/example/magrathea/bootstrap/ClusterNodeRuntime.java"))
                    .contains(
                            "com.example.magrathea.storageengine.cluster.infrastructure.control.ratis",
                            "com.example.magrathea.cluster.data.grpc",
                            "com.example.magrathea.storageengine.cluster.application");

            String s3Pom = Ep8EvidenceSupport.read("s3-reactive-api-adapter/pom.xml");
            for (String module : CLUSTER_MODULES) {
                assertThat(dependencyBlock(s3Pom, module))
                        .as("%s must remain test-only in the public S3 adapter", module)
                        .contains("<scope>test</scope>")
                        .doesNotContain("<scope>compile</scope>", "<scope>runtime</scope>");
            }
            assertThat(Ep8EvidenceSupport.read(
                    "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3PathRouter.java"))
                    .doesNotContain("/cluster", "/grpc", "/raft", "/ratis");
            assertThat(s3Pom).doesNotContain(
                    "<artifactId>grpc-netty</artifactId>",
                    "<artifactId>grpc-netty-shaded</artifactId>",
                    "<artifactId>ratis-grpc</artifactId>",
                    "<artifactId>protobuf-java</artifactId>");
            String adminPom = Ep8EvidenceSupport.read("admin-api-adapter/pom.xml");
            assertThat(adminPom).doesNotContain(
                    "<artifactId>cluster-protocol</artifactId>",
                    "<artifactId>storage-engine-cluster-application</artifactId>",
                    "<artifactId>cluster-control-ratis-infrastructure</artifactId>",
                    "<artifactId>cluster-data-grpc-infrastructure</artifactId>");
            assertThat(Ep8EvidenceSupport.read(
                    "admin-api-adapter/src/main/java/com/example/magrathea/admin/web/AdminRouter.java"))
                    .doesNotContain("/admin/cluster/objects", "/admin/cluster/buckets", "/admin/objects", "/admin/grpc", "/admin/ratis");
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static String dependencyBlock(String pom, String artifactId) {
        String marker = "<artifactId>" + artifactId + "</artifactId>";
        int markerIndex = pom.indexOf(marker);
        assertThat(markerIndex).as("dependency %s is declared", artifactId).isNotNegative();
        int start = pom.lastIndexOf("<dependency>", markerIndex);
        int end = pom.indexOf("</dependency>", markerIndex);
        assertThat(start).as("dependency start for %s", artifactId).isNotNegative();
        assertThat(end).as("dependency end for %s", artifactId).isGreaterThan(markerIndex);
        return pom.substring(start, end + "</dependency>".length());
    }

    private static void assertInOrder(String document, List<String> markers) {
        int previous = -1;
        for (String marker : markers) {
            int current = document.indexOf(marker);
            assertThat(current).as("ordered document marker %s", marker).isGreaterThan(previous);
            previous = current;
        }
    }
}
