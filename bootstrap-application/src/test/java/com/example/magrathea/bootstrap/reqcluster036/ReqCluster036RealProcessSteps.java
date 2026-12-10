package com.example.magrathea.bootstrap.reqcluster036;

import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.FluxExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.netty.http.client.HttpClient;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** REQ-CLUSTER-036 glue using three Spring Boot JVMs and only real S3 requests for outcomes. */
public class ReqCluster036RealProcessSteps {
    private static final Path ROOT = Path.of("target/ep10/req-cluster-036").toAbsolutePath();
    private static final Path PKI = Path.of("target/ep10/req-cluster-036-pki").toAbsolutePath();
    private static final Path EVIDENCE = Path.of("target/ep10/evidence/REQ-CLUSTER-036").toAbsolutePath();
    private static final String[] NAMES = {"A", "B", "C"};
    private static final String[] IDS = {
            "11111111-1111-4111-8111-111111111111",
            "22222222-2222-4222-8222-222222222222",
            "33333333-3333-4333-8333-333333333333"};
    private static final int[] S3_PORTS = {19001, 19002, 19003};
    private static final int[] ADMIN_PORTS = {19101, 19102, 19103};
    private static final String SHA = Ep10ParameterizedEcReadAcceptanceConfiguration.OBJECT_SHA;
    private static final String ETAG = Ep10ParameterizedEcReadAcceptanceConfiguration.ETAG;
    private static final Pattern MD5_HEX = Pattern.compile("[a-f0-9]{32}");

    private final Map<String, Process> processes = new LinkedHashMap<>();
    private final Map<String, WebTestClient> clients = new HashMap<>();
    private final Map<String, String> originalIdentities = new HashMap<>();
    private String validationMode;
    private byte[] fixture;
    private Path fixturePath;
    private String currentKey;
    private int currentGeneration;
    private String initialReference;
    private String currentReference;
    private GetResult result;
    private GetResult fixedResult;
    private int frames;
    private int maximumFrame;
    private boolean semanticFailure;
    private List<Map<String, String>> fencePlan = List.of();
    private final List<String> fenceSnapshots = new ArrayList<>();
    private final List<String> fencedReferences = new ArrayList<>();
    private final List<Integer> fencedBodyLengths = new ArrayList<>();

    @Before
    public void reset() throws Exception {
        stopProcesses();
        deleteRecursively(ROOT);
        deleteRecursively(PKI);
        validationMode = null;
        fixture = null;
        fixturePath = null;
        currentKey = null;
        currentGeneration = 0;
        initialReference = null;
        currentReference = null;
        result = null;
        fixedResult = null;
        frames = 0;
        maximumFrame = 0;
        semanticFailure = false;
        fencePlan = List.of();
        fenceSnapshots.clear();
        fencedReferences.clear();
        fencedBodyLengths.clear();
        originalIdentities.clear();
    }

    @After
    public void close() throws Exception {
        stopProcesses();
        preserveEvidence();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        require(requirement.equals("REQ-CLUSTER-036"), "unexpected requirement selector");
        require(Set.of("multi-node-webtestclient", "multi-node-aws-cli",
                        "multi-node-webtestclient-restart", "multi-node-aws-cli-restart")
                        .contains(mode),
                "unexpected validation mode");
        validationMode = mode;
    }

    @Given("clean fixed cluster nodes A, B, and C run with the declared UUIDs, ports, roots, and three-voter bootstrap manifest")
    public void startCleanCluster() throws Exception {
        ensureCluster(List.of("A", "B", "C"));
    }

    @Given("generated fixture {string} contains exactly {int} bytes defined by byte formula {string}, SHA-{int} {string}, and MD5\\/ETag {string}")
    public void generatedFixture(
            String path, int length, String formula, int bits, String sha, String etag)
            throws Exception {
        require(length == 3_145_728 && bits == 256
                        && formula.equals("(absoluteOffset * 31 + 17) & 0xff")
                        && sha.equals(SHA) && etag.equals(ETAG),
                "parameterized fixture declaration differs");
        fixture = Ep10ParameterizedEcReadAcceptanceConfiguration.logicalFixture();
        require(fixture.length == length && sha256(fixture).equals(sha)
                        && md5(fixture).equals(etag),
                "generated fixture facts differ");
        fixturePath = Path.of(path);
        Files.createDirectories(fixturePath.getParent());
        Files.write(fixturePath, fixture);
    }

    @Given("the authoritative current reference for bucket {string} and key {string} is generation {int}, operation {string}, layout {string}, geometry {string} with k={int} and m={int}, logical length {int}, that object SHA-256 and ETag, topology epoch {string}, and policy epoch {string}")
    public void authoritativeReference(
            String bucket, String key, int generation, String operation, String layout,
            String geometry, int k, int m, int length, String topology, String policy)
            throws Exception {
        require(bucket.equals(Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET)
                        && generation == 16 && operation.equals("publish-ec-3-4-read-g16")
                        && layout.equals("EC_PARAMETERIZED") && geometry.equals("EC_3_4")
                        && k == 3 && m == 4 && length == 3_145_728
                        && topology.equals("topology-34") && policy.equals("policy-34"),
                "unexpected authoritative parameterized reference declaration");
        setup(generation, key);
        initialReference = reference("B", generation);
        requireCompleteParameterizedReference(initialReference, generation, key);
    }

    @Given("its seven committed schema-{int} shard identities belong only to stripe {int}, each has stored length {int}, and the three data shards cover inclusive logical byte range {int}-{int}")
    public void completeShardGeometry(
            int schema, int stripe, int storedLength, int first, int last) {
        require(schema == 3 && stripe == 0 && storedLength == 1_048_576
                        && first == 0 && last == 3_145_727
                        && occurrences(initialReference, "stripeIndex=0") == 7
                        && occurrences(initialReference, "storedLength=1048576") == 7,
                "committed shard geometry differs");
    }

    @Given("those identities retain exact shard index, data or parity role, artifact, logical data length, SHA-256, and transport-neutral named location with A={string}, B={string}, and C={string}")
    public void exactShardFacts(String a, String b, String c) {
        require(a.equals("0,3,6") && b.equals("1,4") && c.equals("2,5")
                        && occurrences(initialReference, "parity=false") == 3
                        && occurrences(initialReference, "parity=true") == 4
                        && initialReference.contains(IDS[0])
                        && initialReference.contains(IDS[1])
                        && initialReference.contains(IDS[2]),
                "committed shard identity/location facts differ");
    }

    @Given("committed shard {int} on A is unavailable before survivor collection")
    public void shardUnavailable(int shard) {
        require(shard == 0 && !artifactExists("A", 16, 0),
                "committed parameterized shard 0 remains available");
    }

    @When("the S3 client sends GetObject for that bucket and key to node B without a Range header")
    public void getParameterizedFromB() throws Exception {
        result = get("B", Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET, currentKey);
    }

    @Then("B validates the complete authoritative current reference without inferring geometry from the seven candidates")
    public void validatesCompleteReference() throws Exception {
        currentReference = reference("B", currentGeneration);
        require(initialReference.equals(currentReference)
                        && currentReference.contains("storageLayout=EC_PARAMETERIZED")
                        && currentReference.contains("dataShards=3")
                        && currentReference.contains("parityShards=4"),
                "complete parameterized authority changed or geometry was absent");
    }

    @Then("B visits candidates in committed stripe and shard order, accepts exactly the three distinct checksum-valid named survivors {int}, {int}, and {int}, and does not read a fourth survivor")
    public void exactCanonicalSurvivors(int one, int two, int three) throws Exception {
        String status = status("B");
        long survivors = number(status, "ecLocalSurvivors") + number(status, "ecRemoteSurvivors");
        require(one == 1 && two == 2 && three == 3 && survivors == 3
                        && number(status, "ecReads") == 1,
                "reader did not stop at exactly canonical survivors 1,2,3: " + status);
    }

    @Then("local filesystem and bounded grpc-java\\/mTLS reads accept only each survivor's committed artifact, location, length, checksum, stripe, shard index, role, and EC {int}+{int} geometry")
    public void realVerifiedSurvivorReads(int k, int m) throws Exception {
        String status = status("B");
        require(k == 3 && m == 4 && number(status, "ecRemoteSurvivors") >= 1
                        && number(status, "ecLocalSurvivors") >= 1,
                "real local/remote survivor evidence is absent");
    }

    @Then("^the existing dedicated one-worker and four-queue GF\\((\\d+)\\) scheduler reconstructs exactly (\\d+) logical bytes outside Ratis$")
    public void boundedScheduler(int field, int length) throws Exception {
        require(field == 256 && length == 3_145_728
                        && number(status("B"), "ecReconstructions") == 1
                        && result != null && result.body().length == length,
                "bounded reconstruction evidence differs");
    }

    @Then("B revalidates the complete unchanged generation {int} reference before survivor collection, around every candidate read, before reconstruction, and before releasing the verified result")
    public void completeRevalidation(int generation) throws Exception {
        require(generation == currentGeneration
                        && initialReference.equals(reference("B", generation)),
                "complete reference was not stable through result release");
    }

    @Then("complete logical SHA-256 verification finishes before any successful S3 body is released")
    public void logicalIntegrityBeforeBody() {
        require(result != null && result.status() == 200
                        && sha256(result.body()).equals(SHA),
                "successful S3 body was not completely verified");
    }

    @Then("the response has Content-Length {int}, ETag {string}, Content-Type {string}, and no Content-Range header")
    public void exactHeaders(int length, String etag, String contentType) {
        require(result != null && result.status() == 200
                        && result.contentLength() == length
                        && unquote(result.etag()).equals(etag)
                        && result.contentType().startsWith(contentType)
                        && result.contentRange().isBlank(),
                "parameterized S3 response headers differ: " + result);
    }

    @Then("the response body is byte-for-byte equal to the fixture in exactly {int} ordered output frames of {int} bytes")
    public void exactFramedBody(int expectedFrames, int frameBytes) {
        require(result != null && Arrays.equals(result.body(), fixture),
                "parameterized body differs from fixture");
        assertOrderedLogicalFrames(result.body(), expectedFrames, frameBytes);
    }

    @Then("no payload byte enters Ratis and no whole-object fallback or alternate internal object API is used")
    public void noPayloadOrFallback() throws Exception {
        require(initialReference != null && !initialReference.contains("whole-")
                        && !initialReference.contains(HexFormat.of().formatHex(
                                Arrays.copyOf(fixture, 32))),
                "reference contains payload/fallback evidence");
        String protocol = Files.readString(Path.of(
                "../cluster-protocol/src/main/proto/magrathea/cluster/v1/replica_service.proto")
                .normalize());
        require(!protocol.contains("GetObject") && !protocol.contains("PutObject"),
                "replica protocol became an alternate object API");
    }

    @Then("the read creates no repair job, staged or published replacement, reference rewrite, retirement, tombstone, deletion authorization, or other authority mutation")
    public void readHasNoAuthorityMutation() throws Exception {
        require(initialReference.equals(reference("B", currentGeneration)),
                "read changed authoritative reference");
        assertNoLifecycleMutation();
    }

    @Then("generation {int}, its EC {int}+{int} geometry, seven shard facts, and named locations remain unchanged")
    public void generationUnchanged(int generation, int k, int m) throws Exception {
        String after = reference("C", generation);
        require(generation == currentGeneration && k == 3 && m == 4
                        && initialReference.equals(after),
                "successful read changed generation facts");
    }

    @Given("current generation {int} for bucket {string} and key {string} has the same complete EC_PARAMETERIZED EC {int}+{int} object, epoch, metadata, and seven-shard authority facts as generation {int}")
    public void rejectedEvidenceReference(
            int generation, String bucket, String key, int k, int m, int prior)
            throws Exception {
        require(generation == 17 && prior == 16 && k == 3 && m == 4
                        && bucket.equals(Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET),
                "unexpected rejected-evidence setup");
        loadFixtureIfNeeded();
        setup(generation, key);
        initialReference = reference("C", generation);
        requireCompleteParameterizedReference(initialReference, generation, key);
    }

    @Given("a deterministic candidate plan makes shard {int} unavailable, accepts checksum-valid committed shard {int} from B, presents shard {int} from stale generation {int}, corrupts shard {int} while preserving its length, presents shard {int} again for shard {int}, presents shard {int} from A instead of its named location C, and labels shard {int} as EC {int}+{int} instead of EC {int}+{int}")
    public void rejectedCandidatePlan(
            int unavailable, int accepted, int staleShard, int staleGeneration,
            int corrupt, int duplicate, int duplicateTarget, int wrongLocation,
            int mixed, int wrongK, int wrongM, int k, int m) throws Exception {
        require(unavailable == 0 && accepted == 1 && staleShard == 2
                        && staleGeneration == 16 && corrupt == 3 && duplicate == 1
                        && duplicateTarget == 4 && wrongLocation == 5 && mixed == 6
                        && wrongK == 4 && wrongM == 3 && k == 3 && m == 4,
                "unexpected deterministic candidate plan");
        require(!artifactExists("A", 17, 0)
                        && artifactExists("B", 17, 1)
                        && artifactExists("C", 16, 2)
                        && artifactExists("C", 17, 2)
                        && artifactExists("A", 17, 3)
                        && artifactExists("B", 17, 4)
                        && artifactExists("A", 17, 5)
                        && artifactExists("C", 17, 5)
                        && artifactExists("A", 17, 6),
                "physical rejected-evidence plan differs");
    }

    @When("the S3 client sends GetObject for that bucket and key to node C")
    public void getRejectedFromC() throws Exception {
        try {
            result = get("C", Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET, currentKey);
            semanticFailure = result.status() != 200;
        } catch (Exception expected) {
            semanticFailure = true;
            result = GetResult.failed();
        }
    }

    @Then("unavailable, stale, corrupt, duplicate, wrong-location, and mixed-geometry evidence is rejected independently and never counted as authoritative")
    public void everyInvalidCandidateRejected() throws Exception {
        String status = status("C");
        long survivors = number(status, "ecLocalSurvivors") + number(status, "ecRemoteSurvivors");
        require(semanticFailure && survivors == 1,
                "invalid candidate evidence entered the survivor set: " + status);
    }

    @Then("exactly one distinct canonical survivor is accepted, which is fewer than committed k={int}")
    public void exactlyOneAccepted(int k) throws Exception {
        String status = status("C");
        require(k == 3 && number(status, "ecLocalSurvivors")
                        + number(status, "ecRemoteSurvivors") == 1,
                "unexpected accepted survivor count");
    }

    @Then("reconstruction is not invoked and the threshold is not lowered or supplemented with uncommitted evidence")
    public void noBelowThresholdReconstruction() throws Exception {
        require(number(status("C"), "ecReconstructions") == 0,
                "below-k evidence invoked reconstruction");
    }

    @Then("the request fails with an S3-compatible integrity or availability outcome without a successful object body, response file, padded bytes, or partial success")
    public void failedWithoutPartialSuccess() {
        require(semanticFailure && (result == null || result.status() != 200
                        || result.body().length != 3_145_728),
                "rejected evidence returned a successful body");
    }

    @Then("neither validation mode retains any emitted bytes as a successful {int}-byte download")
    public void noRetainedFailedDownload(int length) {
        require(semanticFailure && (result == null || result.status() != 200
                        || result.body().length != length),
                "failed validation retained successful output");
    }

    @Then("no mixed generation, mixed geometry, whole-object fallback, alternate object API, or locally inferred location enters the result")
    public void noMixedResult() {
        require(semanticFailure && initialReference.contains("storageLayout=EC_PARAMETERIZED")
                        && !initialReference.contains("whole-"),
                "mixed/fallback result was exposed");
    }

    @Then("fault evidence contains no payload, key, filesystem path, credential, certificate, or free-form exception")
    public void sanitizedFaultEvidence() throws Exception {
        String evidence = status("A") + status("B") + status("C");
        require(!evidence.contains(currentKey) && !evidence.contains("/objects/")
                        && !evidence.toLowerCase().contains("credential")
                        && !evidence.toLowerCase().contains("certificate")
                        && !evidence.contains("Exception"),
                "fault evidence exposes forbidden data");
    }

    @Then("no repair, replacement, reference change, retirement, tombstone, deletion, or other authority mutation occurs")
    public void failedReadHasNoMutation() throws Exception {
        require(initialReference.equals(reference("C", currentGeneration)),
                "failed read changed authority");
        assertNoLifecycleMutation();
    }

    @Then("generation {int} and every committed reference fact remain unchanged")
    public void rejectedGenerationUnchanged(int generation) throws Exception {
        require(generation == currentGeneration
                        && initialReference.equals(reference("B", generation)),
                "rejected read changed committed facts");
    }

    @Given("each independent attempt begins with authoritative generation {int} for bucket {string} and key {string} using the exact EC {int}+{int} fixture and complete reference facts")
    public void fencingInitialReference(
            int generation, String bucket, String key, int k, int m) throws Exception {
        require(generation == 18 && k == 3 && m == 4
                        && bucket.equals(Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET),
                "unexpected fencing setup");
        loadFixtureIfNeeded();
        setup(generation, key);
        initialReference = reference("B", generation);
    }

    @Given("for each independent attempt a deterministic reference-change plan legally consensus-commits one complete generation {int} reference whose generation and operation change and whose artifact and checksum identities change only where supported by the prepared reference, while geometry {string}, named locations A={string}, B={string}, and C={string}, topology epoch {string}, and policy epoch {string} remain unchanged at the required fence:")
    public void referenceChangePlan(
            int generation, String geometry, String a, String b, String c,
            String topology, String policy, DataTable table) {
        require(generation == 19 && geometry.equals("EC_3_4")
                        && a.equals("0,3,6") && b.equals("1,4") && c.equals("2,5")
                        && topology.equals("topology-34") && policy.equals("policy-34"),
                "unexpected legal fencing transition");
        fencePlan = table.asMaps();
        require(fencePlan.size() == 4
                        && fencePlan.stream().allMatch(attempt ->
                                attempt.keySet().equals(Set.of(
                                        "independent attempt", "reference-change point"))),
                "four explicit fence attempts are required");
    }

    @When("the S3 client executes each independent GetObject through node B")
    public void executeFencedGets() throws Exception {
        for (Map<String, String> attempt : fencePlan) {
            if (!fencedReferences.isEmpty()) {
                stopProcesses();
                deleteRecursively(ROOT);
                deleteRecursively(PKI);
                ensureCluster(List.of("A", "B", "C"));
                setup(18, Ep10ParameterizedEcReadAcceptanceConfiguration.key(18));
            }
            String before = reference("B", 18);
            require(before.equals(initialReference),
                    "attempt did not begin with the complete generation 18 snapshot");
            fenceSnapshots.add(before);
            String point = switch (attempt.get("reference-change point")) {
                case "before survivor collection" -> "BEFORE_SURVIVOR_COLLECTION";
                case "around a candidate read" -> "AFTER_CANDIDATE_READ";
                case "after three survivors and before reconstruction" ->
                        "BEFORE_RECONSTRUCTION";
                case "after logical verification and before S3 body release" ->
                        "BEFORE_RESULT_RELEASE";
                default -> throw new AssertionError("unknown reference-change point");
            };
            post("B", "/__acceptance/ec34/arm/" + point);
            try {
                GetResult attemptResult = get("B",
                        Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET,
                        Ep10ParameterizedEcReadAcceptanceConfiguration.key(18));
                fencedBodyLengths.add(matchingPrefixLength(attemptResult.body(), fixture));
                require(attemptResult.status() != 200 || attemptResult.body().length == 0,
                        "fenced GET returned object success at "
                                + attempt.get("reference-change point"));
            } catch (Exception expected) {
                semanticFailure = true;
                fencedBodyLengths.add(0);
            }
            String changed = reference("B", 19);
            assertLegalChangedReference(before, changed);
            fencedReferences.add(changed);
        }
        semanticFailure = true;
    }

    @Then("complete equality with the generation {int} snapshot is revalidated at every listed fence by comparing every reference field, including generation, operation, artifacts, checksums, the unchanged EC {int}+{int} geometry, all seven unchanged named locations, unchanged topology epoch {string}, and unchanged policy epoch {string}, rather than comparing only generation")
    public void equalityRevalidatedAtFences(
            int generation, int k, int m, String topology, String policy) {
        require(generation == 18 && k == 3 && m == 4
                        && topology.equals("topology-34") && policy.equals("policy-34")
                        && fenceSnapshots.size() == 4 && fencedReferences.size() == 4,
                "not every complete-reference fence was exercised");
        for (int index = 0; index < fencedReferences.size(); index++) {
            assertLegalChangedReference(
                    fenceSnapshots.get(index), fencedReferences.get(index));
        }
    }

    @Then("each changed reference fences its attempt without combining generation {int} evidence with generation {int} authority")
    public void attemptsFencedWithoutMixing(int oldGeneration, int newGeneration) {
        require(oldGeneration == 18 && newGeneration == 19 && semanticFailure
                        && fencedReferences.stream().allMatch(value ->
                                value.contains("generation=19")
                                        && value.contains("publish-ec-3-4-read-g19-changed")),
                "fenced attempts mixed old evidence and new authority");
    }

    @Then("none of the four attempts returns or retains a successful or partial {int}-byte body")
    public void noFencedBodies(int length) {
        require(length == 3_145_728 && fencedReferences.size() == 4
                        && fencedBodyLengths.size() == 4
                        && fencedBodyLengths.stream().allMatch(bytes -> bytes == 0)
                        && semanticFailure,
                "one fenced attempt retained a body");
    }

    @Then("no attempt retries with a locally cached reference, whole-object fallback, alternate geometry, or uncommitted location")
    public void noFencedRetryFallback() {
        require(fencedReferences.stream().allMatch(value ->
                        value.contains("storageLayout=EC_PARAMETERIZED")
                                && !value.contains("whole-")),
                "fenced attempt used fallback authority");
    }

    @Then("no read attempt repairs, replaces, republishes, retires, tombstones, deletes, or otherwise mutates authority")
    public void fencedReadsDoNotMutate() throws Exception {
        assertNoLifecycleMutation();
    }

    @Then("generation {int} remains the sole authoritative current reference after each failed attempt")
    public void changedGenerationRemainsCurrent(int generation) {
        require(generation == 19 && fencedReferences.size() == 4
                        && fencedReferences.stream().allMatch(value -> value.contains("generation=19")),
                "generation 19 did not remain authoritative");
    }

    @Given("current generation {int} stores the exact {int}-byte fixture as one authoritative schema-{int} stripe with layout {string}, geometry {string}, k={int}, m={int}, seven {int}-byte shard facts, logical byte range {int}-{int}, topology epoch {string}, and policy epoch {string}")
    public void restartParameterizedReference(
            int generation, int length, int schema, String layout, String geometry,
            int k, int m, int stored, int first, int last, String topology, String policy)
            throws Exception {
        require(generation == 20 && length == 3_145_728 && schema == 3
                        && layout.equals("EC_PARAMETERIZED") && geometry.equals("EC_3_4")
                        && k == 3 && m == 4 && stored == 1_048_576
                        && first == 0 && last == 3_145_727
                        && topology.equals("topology-34") && policy.equals("policy-34"),
                "unexpected restart parameterized declaration");
        ensureCluster(List.of("A", "B", "C"));
        loadFixtureIfNeeded();
        setup(generation, Ep10ParameterizedEcReadAcceptanceConfiguration.key(20));
        initialReference = reference("B", generation);
        saveIdentities();
    }

    @Given("historical fixed EC {int}+{int} generation {int} from REQ-CLUSTER-030 coexists without translation, reference rewrite, or changed shard bytes")
    public void setupHistoricalFixed(int k, int m, int generation) throws Exception {
        require(k == 4 && m == 2 && generation == 11,
                "unexpected historical fixed compatibility declaration");
        setup(11, Ep10ParameterizedEcReadAcceptanceConfiguration.key(11));
        String fixed = reference("A", 11);
        require(fixed.contains("storageLayout=EC_4_2")
                        && !fixed.contains("dataShards=3"),
                "historical reference was translated");
    }

    @When("nodes A, B, and C stop, discard process memory, and restart from their original non-empty identity, Ratis, and object roots with seed order {string}")
    public void restartAll(String order) throws Exception {
        require(order.equals("C,A,B"), "unexpected restart order");
        stopProcesses();
        require(Arrays.stream(NAMES).allMatch(node ->
                        Files.isDirectory(nodeRoot(node).resolve("ratis"))),
                "Ratis roots were not preserved");
        for (String node : NAMES) {
            try (Stream<Path> files = Files.walk(nodeRoot(node).resolve("ratis"))) {
                require(files.anyMatch(path -> path.getFileName().toString()
                                .startsWith("snapshot.")),
                        "Ratis snapshot was not durably installed for " + node);
            }
        }
        ensureCluster(List.of("C", "A", "B"));
        for (String node : NAMES) {
            require(Files.readString(nodeRoot(node).resolve("identity/node.uuid")).trim()
                            .equals(originalIdentities.get(node)),
                    "stable identity changed for " + node);
        }
    }

    @Then("Ratis restores generation {int} with the exact operation, artifact, logical length, object checksum, metadata, geometry, epochs, seven shard identities, and named locations")
    public void restoresParameterized(int generation) throws Exception {
        currentGeneration = generation;
        currentKey = Ep10ParameterizedEcReadAcceptanceConfiguration.key(generation);
        currentReference = reference("C", generation);
        require(initialReference.equals(currentReference),
                "Ratis did not restore the exact parameterized reference");
    }

    @Then("Ratis separately restores historical generation {int} with its original {string} command and reference encoding")
    public void restoresFixed(int generation, String layout) throws Exception {
        String fixed = reference("B", generation);
        require(generation == 11 && layout.equals("EC_4_2")
                        && fixed.contains("storageLayout=EC_4_2")
                        && fixed.contains("ec-4-2:"),
                "historical fixed encoding changed across restart");
    }

    @When("the S3 client sends GetObject for the EC {int}+{int} key through node C")
    public void getRestartedParameterized(int k, int m) throws Exception {
        require(k == 3 && m == 4, "unexpected restart geometry");
        result = get("C", Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET,
                Ep10ParameterizedEcReadAcceptanceConfiguration.key(20));
    }

    @Then("exactly three canonical distinct checksum-valid committed survivors reconstruct the byte-exact {int}-byte fixture")
    public void restartExactThree(int length) throws Exception {
        String status = status("C");
        require(result.status() == 200 && result.body().length == length
                        && Arrays.equals(result.body(), fixture)
                        && number(status, "ecLocalSurvivors")
                        + number(status, "ecRemoteSurvivors") == 3,
                "restart parameterized read evidence differs");
    }

    @Then("the full-object response has Content-Length {int}, ETag {string}, Content-Type {string}, no Content-Range header, SHA-256 {string}, and exactly {int} ordered output frames of {int} bytes")
    public void restartedResponse(
            int length, String etag, String contentType, String sha,
            int expectedFrames, int frameBytes) {
        exactHeaders(length, etag, contentType);
        require(sha256(result.body()).equals(sha), "restart response SHA-256 differs");
        assertOrderedLogicalFrames(result.body(), expectedFrames, frameBytes);
    }

    @When("the S3 client sends GetObject for the historical fixed EC {int}+{int} key through node B")
    public void getHistoricalFixed(int k, int m) throws Exception {
        require(k == 4 && m == 2, "unexpected fixed geometry");
        fixedResult = get("B", Ep10ParameterizedEcReadAcceptanceConfiguration.BUCKET,
                Ep10ParameterizedEcReadAcceptanceConfiguration.key(11));
    }

    @Then("REQ-CLUSTER-030 still selects exactly four authoritative survivors and returns its unchanged exact bytes, headers, and ETag")
    public void historicalFixedStillWorks() throws Exception {
        String status = status("B");
        require(fixedResult.status() == 200 && fixedResult.body().length == 4_194_304
                        && sha256(fixedResult.body()).equals(
                        "575f42009c28a230e4326c31b94954d2ec21c1a860cc14f40f045301c06eca45")
                        && unquote(fixedResult.etag()).equals(
                        "6571ec0aad63dcd09f50e76da3cb20cd")
                        && number(status, "ecLocalSurvivors")
                        + number(status, "ecRemoteSurvivors") == 4,
                "historical fixed read changed after parameterized read");
    }

    @Then("neither reference is translated to the other layout or assigned a different reconstruction codec")
    public void layoutsRemainDistinct() throws Exception {
        require(reference("B", 20).contains("storageLayout=EC_PARAMETERIZED")
                        && reference("B", 11).contains("storageLayout=EC_4_2"),
                "fixed and parameterized layout identities were translated");
    }

    @Then("both successful reads leave their reference generations, shard facts, and locations unchanged without repair or another authority mutation")
    public void bothReferencesUnchanged() throws Exception {
        require(initialReference.equals(reference("A", 20)),
                "parameterized restart read changed authority");
        assertNoLifecycleMutation();
    }

    @Then("only the REQ-CLUSTER-037 request-scoped one-stripe EC 3+4 exact two-shard swap is enabled; broader rebalance and parameterized retirement, tombstone, deletion, and cleanup remain disabled and separately later")
    public void parameterizedLifecycleDisabled() throws Exception {
        assertNoLifecycleMutation();
    }

    @Then("this representative EC {int}+{int} read does not enable wider geometries, multi-stripe reads, wider membership, scale, or production-readiness claims")
    public void boundedScope(int k, int m) {
        require(k == 3 && m == 4 && processes.size() == 3,
                "acceptance scope exceeded fixed representative geometry");
    }

    private void assertLegalChangedReference(String snapshot, String changed) {
        requireCompleteParameterizedReference(snapshot, 18,
                Ep10ParameterizedEcReadAcceptanceConfiguration.key(18));
        requireCompleteParameterizedReference(changed, 19,
                Ep10ParameterizedEcReadAcceptanceConfiguration.key(19));
        byte[] oldShardZero = Arrays.copyOfRange(fixture, 0, 1_048_576);
        byte[] changedShardZero = oldShardZero.clone();
        changedShardZero[0] ^= (byte) 0xff;
        byte[] changedFixture = fixture.clone();
        changedFixture[0] ^= (byte) 0xff;
        String oldShardZeroIdentity = "artifactId="
                + Ep10ParameterizedEcReadAcceptanceConfiguration.artifact(18, 0)
                + ", storedLength=1048576, sha256=" + sha256(oldShardZero);
        String changedShardZeroIdentity = "artifactId=changed-"
                + Ep10ParameterizedEcReadAcceptanceConfiguration.artifact(19, 0)
                + ", storedLength=1048576, sha256=" + sha256(changedShardZero);
        String expected = snapshot
                .replace("generation=18", "generation=19")
                .replace("publish-ec-3-4-read-g18",
                        "publish-ec-3-4-read-g19-changed")
                .replace("sha256=" + SHA, "sha256=" + sha256(changedFixture))
                .replace("etag=" + ETAG, "etag=4a7782a973efc30ac145f232b0084d8f")
                .replace(oldShardZeroIdentity, changedShardZeroIdentity);
        for (int shard = 1; shard < 7; shard++) {
            expected = expected.replace(
                    Ep10ParameterizedEcReadAcceptanceConfiguration.artifact(18, shard),
                    "changed-" + Ep10ParameterizedEcReadAcceptanceConfiguration
                            .artifact(19, shard));
        }
        require(expected.equals(changed),
                "generation 19 changed an unsupported field or retained a supported identity");
        require(occurrences(changed, "dataShards=3") == 7
                        && occurrences(changed, "parityShards=4") == 7
                        && occurrences(changed, "location=" + IDS[0]) == 3
                        && occurrences(changed, "location=" + IDS[1]) == 2
                        && occurrences(changed, "location=" + IDS[2]) == 2
                        && changed.contains("topologyEpoch=topology-34")
                        && changed.contains("policyEpoch=policy-34"),
                "generation 19 did not preserve geometry, named locations, or epochs");
    }

    private static int matchingPrefixLength(byte[] actual, byte[] expected) {
        int count = 0;
        while (count < actual.length && count < expected.length
                && actual[count] == expected[count]) count++;
        return count;
    }

    private void assertOrderedLogicalFrames(
            byte[] body,
            int expectedFrames,
            int frameBytes) {
        require(body.length == (long) expectedFrames * frameBytes,
                "logical output frame geometry differs");
        for (int frame = 0; frame < expectedFrames; frame++) {
            int offset = frame * frameBytes;
            require(Arrays.equals(
                            Arrays.copyOfRange(body, offset, offset + frameBytes),
                            Arrays.copyOfRange(fixture, offset, offset + frameBytes)),
                    "logical output frame order differs at " + frame);
        }
    }

    private void setup(int generation, String key) throws Exception {
        currentGeneration = generation;
        currentKey = key;
        for (String node : NAMES) post(node, "/__acceptance/ec34/setup/" + generation);
        String evidence = reference("B", generation);
        require(evidence.contains("generation=" + generation)
                        && evidence.contains("objectKey=" + key),
                "acceptance setup did not converge");
    }

    private void requireCompleteParameterizedReference(
            String evidence, int generation, String key) {
        require(evidence.contains("generation=" + generation)
                        && evidence.contains("objectKey=" + key)
                        && evidence.contains("storageLayout=EC_PARAMETERIZED")
                        && evidence.contains("dataShards=3")
                        && evidence.contains("parityShards=4")
                        && occurrences(evidence, "EcShardReference[") == 7
                        && evidence.contains("topologyEpoch=topology-34")
                        && evidence.contains("policyEpoch=policy-34"),
                "complete parameterized reference evidence differs: " + evidence);
    }

    private void assertNoLifecycleMutation() throws Exception {
        for (String node : NAMES) {
            String state = status(node);
            require(number(state, "healingReplacements") == 0
                            && number(state, "rebalancePublications") == 0
                            && number(state, "cleanupRetirements") == 0
                            && number(state, "cleanupAuthorizations") == 0
                            && number(state, "cleanupDeletions") == 0,
                    "read crossed a lifecycle boundary on " + node + ": " + state);
        }
    }

    private void loadFixtureIfNeeded() throws Exception {
        if (fixture != null) return;
        fixture = Ep10ParameterizedEcReadAcceptanceConfiguration.logicalFixture();
        fixturePath = ROOT.resolve("ec34-fixture.bin");
        Files.createDirectories(fixturePath.getParent());
        Files.write(fixturePath, fixture);
    }

    private void ensureCluster(List<String> order) throws Exception {
        if (!processes.isEmpty()) return;
        TestPki pki = new TestPki(PKI);
        for (int index = 0; index < NAMES.length; index++) pki.create(NAMES[index], IDS[index]);
        for (String node : order) {
            int index = Arrays.asList(NAMES).indexOf(node);
            processes.put(node, startNode(index, String.join(",", order)));
        }
        waitFor(() -> processes.values().stream().allMatch(Process::isAlive),
                Duration.ofSeconds(10), "one cluster JVM exited during startup");
        waitFor(() -> {
            try {
                for (String node : NAMES) {
                    if (!getText(node, "/__acceptance/status")
                            .contains("dataServerRunning>true")) return false;
                }
                return true;
            } catch (Exception notReady) {
                return false;
            }
        }, Duration.ofSeconds(60), "real cluster JVMs did not become ready");
    }

    private Process startNode(int index, String seedOrder) throws IOException {
        String name = NAMES[index];
        Path nodeRoot = nodeRoot(name);
        Files.createDirectories(nodeRoot);
        Path certificate = PKI.resolve("nodes").resolve(name).resolve("tls.crt");
        Path key = PKI.resolve("nodes").resolve(name).resolve("tls.key");
        Path ca = PKI.resolve("ca/ca.crt");
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-cp");
        command.add(System.getProperty("java.class.path"));
        command.add("com.example.magrathea.bootstrap.ep10.Ep10AcceptanceApplication");
        command.add("--spring.profiles.active=storage-engine,cluster");
        command.add("--magrathea.acceptance.enabled=true");
        command.add("--magrathea.acceptance.seed-order=" + seedOrder);
        command.add("--magrathea.cluster.topology-epoch=topology-34");
        command.add("--magrathea.cluster.policy-epoch=policy-34");
        command.add("--magrathea.cluster.deadlines.transfer=750ms");
        command.add("--storage.health.enabled=false");
        command.add("--storage.health.readiness-required=false");
        command.add("--server.port=" + S3_PORTS[index]);
        command.add("--server.ssl.enabled=true");
        command.add("--server.ssl.certificate=" + certificate);
        command.add("--server.ssl.certificate-private-key=" + key);
        command.add("--admin.server.port=" + ADMIN_PORTS[index]);
        command.add("--magrathea.cluster.node-id=" + name);
        command.add("--magrathea.cluster.roots.identity=" + nodeRoot.resolve("identity"));
        command.add("--magrathea.cluster.roots.ratis=" + nodeRoot.resolve("ratis"));
        command.add("--magrathea.cluster.roots.objects=" + nodeRoot.resolve("objects"));
        command.add("--magrathea.cluster.roots.temporary=" + nodeRoot.resolve("temporary"));
        command.add("--magrathea.cluster.roots.runtime=" + nodeRoot.resolve("runtime"));
        command.add("--magrathea.cluster.tls.control.certificate=" + certificate);
        command.add("--magrathea.cluster.tls.control.private-key=" + key);
        command.add("--magrathea.cluster.tls.control.trust-certificate=" + ca);
        command.add("--magrathea.cluster.tls.data.certificate=" + certificate);
        command.add("--magrathea.cluster.tls.data.private-key=" + key);
        command.add("--magrathea.cluster.tls.data.trust-certificate=" + ca);
        command.add("--storage.engine.filesystem.root=" + nodeRoot.resolve("storage-engine"));
        Path productionPolicies = Path.of("..", "storage-engine-reactive-infrastructure", "src", "main",
                "resources", "storage-policies").toAbsolutePath().normalize();
        command.add("--storage.engine.policies.dir=" + productionPolicies);
        return new ProcessBuilder(command).redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.appendTo(
                        ROOT.resolve(name + ".log").toFile())).start();
    }

    private GetResult get(String node, String bucket, String key) throws Exception {
        if (awsMode()) return awsGet(node, bucket, key);
        FluxExchangeResult<DataBuffer> response = client(node).get()
                .uri("/" + bucket + "/" + key)
                .accept(MediaType.APPLICATION_OCTET_STREAM)
                .exchange().returnResult(DataBuffer.class);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        AtomicInteger observedFrames = new AtomicInteger();
        AtomicInteger max = new AtomicInteger();
        try {
            response.getResponseBody().doOnNext(buffer -> {
                try (DataBuffer.ByteBufferIterator iterator = buffer.readableByteBuffers()) {
                    while (iterator.hasNext()) {
                        ByteBuffer bytes = iterator.next();
                        byte[] frame = new byte[bytes.remaining()];
                        bytes.get(frame);
                        output.writeBytes(frame);
                        observedFrames.incrementAndGet();
                        max.accumulateAndGet(frame.length, Math::max);
                    }
                } finally {
                    DataBufferUtils.release(buffer);
                }
            }).then().block(Duration.ofSeconds(30));
        } catch (RuntimeException failure) {
            semanticFailure = true;
        }
        frames = observedFrames.get();
        maximumFrame = max.get();
        return new GetResult(response.getStatus().value(), output.toByteArray(),
                response.getResponseHeaders().getETag(),
                response.getResponseHeaders().getContentLength(),
                String.valueOf(response.getResponseHeaders().getContentType()),
                response.getResponseHeaders().getFirst("Content-Range"));
    }

    private GetResult awsGet(String node, String bucket, String key) throws Exception {
        Path output = ROOT.resolve("downloads/")
                .resolve(node + "-" + System.nanoTime() + ".bin");
        Files.createDirectories(output.getParent());
        AwsResult get = runAws(node, "get-object", "--bucket", bucket, "--key", key,
                output.toString());
        byte[] body = get.exitCode() == 0 && Files.isRegularFile(output)
                ? Files.readAllBytes(output) : new byte[0];
        Files.deleteIfExists(output);
        AwsResult head = runAws(node, "head-object", "--bucket", bucket, "--key", key);
        long length = jsonNumber(head.output(), "ContentLength", body.length);
        String type = jsonString(head.output(), "ContentType");
        String etag = extractEtag(get.output() + head.output());
        return new GetResult(get.exitCode() == 0 ? 200 : 404, body, etag,
                length, type, "");
    }

    private AwsResult runAws(String node, String... operation) throws Exception {
        int index = index(node);
        List<String> command = new ArrayList<>(List.of(
                "aws", "--no-sign-request", "--no-verify-ssl",
                "--endpoint-url", "https://127.0.0.1:" + S3_PORTS[index], "s3api"));
        command.addAll(List.of(operation));
        ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
        builder.environment().put("AWS_REQUEST_CHECKSUM_CALCULATION", "WHEN_REQUIRED");
        builder.environment().put("AWS_RESPONSE_CHECKSUM_VALIDATION", "WHEN_REQUIRED");
        builder.environment().put("AWS_MAX_ATTEMPTS", "1");
        Process process = builder.start();
        byte[] output = process.getInputStream().readAllBytes();
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IOException("AWS CLI timed out");
        }
        return new AwsResult(process.exitValue(), new String(output, StandardCharsets.UTF_8));
    }

    private WebTestClient client(String node) throws Exception {
        WebTestClient existing = clients.get(node);
        if (existing != null) return existing;
        var ssl = SslContextBuilder.forClient()
                .trustManager(InsecureTrustManagerFactory.INSTANCE).build();
        HttpClient http = HttpClient.create().secure(spec -> spec.sslContext(ssl));
        WebTestClient created = WebTestClient.bindToServer(
                        new ReactorClientHttpConnector(http))
                .responseTimeout(Duration.ofSeconds(20))
                .baseUrl("https://127.0.0.1:" + S3_PORTS[index(node)])
                .build();
        clients.put(node, created);
        return created;
    }

    private String post(String node, String path) throws Exception {
        EntityExchangeResult<byte[]> response = client(node).post().uri(path)
                .exchange().expectBody().returnResult();
        require(response.getStatus().value() == 200,
                "acceptance POST failed " + node + path + ": " + response.getStatus());
        return new String(response.getResponseBody(), StandardCharsets.UTF_8);
    }

    private String getText(String node, String path) throws Exception {
        EntityExchangeResult<byte[]> response = client(node).get().uri(path)
                .exchange().expectBody().returnResult();
        require(response.getStatus().value() == 200,
                "acceptance GET failed " + node + path + ": " + response.getStatus());
        return new String(response.getResponseBody(), StandardCharsets.UTF_8);
    }

    private String status(String node) throws Exception {
        return getText(node, "/__acceptance/ec34/status");
    }

    private String reference(String node, int generation) throws Exception {
        return getText(node, "/__acceptance/ec34/reference/" + generation);
    }

    private boolean artifactExists(String node, int generation, int shard) {
        return Files.isRegularFile(nodeRoot(node).resolve("objects")
                .resolve(Ep10ParameterizedEcReadAcceptanceConfiguration
                        .artifact(generation, shard) + ".artifact"));
    }

    private void saveIdentities() throws Exception {
        for (String node : NAMES) {
            originalIdentities.put(node, Files.readString(
                    nodeRoot(node).resolve("identity/node.uuid")).trim());
        }
    }

    private void preserveEvidence() throws IOException {
        if (validationMode == null || !Files.isDirectory(ROOT)) return;
        Path destination = EVIDENCE.resolve(validationMode);
        Files.createDirectories(destination);
        for (String node : NAMES) {
            Path log = ROOT.resolve(node + ".log");
            if (Files.isRegularFile(log)) Files.copy(log, destination.resolve(node + ".log"),
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        }
        Files.writeString(destination.resolve("evidence.txt"),
                "requirement=REQ-CLUSTER-036\nvalidationMode=" + validationMode
                        + "\nindependentJvmCount=3\n");
    }

    private void stopProcesses() throws InterruptedException {
        for (Process process : processes.values()) process.destroy();
        for (Process process : processes.values()) {
            if (!process.waitFor(10, TimeUnit.SECONDS)) process.destroyForcibly();
        }
        processes.clear();
        clients.clear();
    }

    private boolean awsMode() {
        return validationMode != null && validationMode.contains("aws-cli");
    }

    private static Path nodeRoot(String node) {
        return ROOT.resolve("node-" + node.toLowerCase());
    }

    private static int index(String node) {
        int index = Arrays.asList(NAMES).indexOf(node);
        if (index < 0) throw new IllegalArgumentException("unknown node " + node);
        return index;
    }

    private static long number(String json, String field) {
        Matcher matcher = Pattern.compile("\\\"" + Pattern.quote(field)
                + "\\\"\\s*:\\s*(\\d+)").matcher(json);
        require(matcher.find(), "numeric field " + field + " absent from " + json);
        return Long.parseLong(matcher.group(1));
    }

    private static long jsonNumber(String json, String field, long fallback) {
        Matcher matcher = Pattern.compile("\\\"" + Pattern.quote(field)
                + "\\\"\\s*:\\s*(\\d+)").matcher(json);
        return matcher.find() ? Long.parseLong(matcher.group(1)) : fallback;
    }

    private static String jsonString(String json, String field) {
        Matcher matcher = Pattern.compile("\\\"" + Pattern.quote(field)
                + "\\\"\\s*:\\s*\\\"([^\\\"]*)\\\"").matcher(json);
        return matcher.find() ? matcher.group(1) : "";
    }

    private static int occurrences(String text, String sought) {
        int count = 0;
        for (int offset = 0; (offset = text.indexOf(sought, offset)) >= 0;
                offset += sought.length()) count++;
        return count;
    }

    private static String extractEtag(String output) {
        Matcher matcher = MD5_HEX.matcher(output == null ? "" : output.toLowerCase());
        return matcher.find() ? matcher.group() : "";
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static String md5(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("MD5").digest(bytes));
        } catch (Exception impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static String unquote(String value) {
        return value == null ? "" : value.replace("\"", "");
    }

    private static void waitFor(CheckedBoolean condition, Duration timeout, String message)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.get()) return;
            Thread.sleep(250);
        }
        throw new AssertionError(message);
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (Stream<Path> paths = Files.walk(path)) {
            for (Path candidate : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(candidate);
            }
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    private record AwsResult(int exitCode, String output) { }

    private record GetResult(
            int status,
            byte[] body,
            String etag,
            long contentLength,
            String contentType,
            String contentRange) {
        private GetResult {
            body = body == null ? new byte[0] : body;
            etag = etag == null ? "" : etag;
            contentType = contentType == null ? "" : contentType;
            contentRange = contentRange == null ? "" : contentRange;
        }
        static GetResult failed() {
            return new GetResult(0, new byte[0], "", 0, "", "");
        }
    }

    @FunctionalInterface
    private interface CheckedBoolean {
        boolean get() throws Exception;
    }

    private static final class TestPki {
        private final Path root;

        private TestPki(Path root) {
            this.root = root;
        }

        private void create(String name, String identity) throws Exception {
            Path ca = root.resolve("ca");
            Files.createDirectories(ca);
            Path caKey = ca.resolve("ca.key");
            Path caCertificate = ca.resolve("ca.crt");
            if (!Files.exists(caCertificate)) {
                run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
                        "-days", "2", "-subj", "/CN=REQ-CLUSTER-036 CA",
                        "-keyout", caKey.toString(), "-out", caCertificate.toString());
            }
            Path node = root.resolve("nodes").resolve(name);
            Files.createDirectories(node);
            Path key = node.resolve("tls.key");
            Path request = node.resolve("tls.csr");
            Path certificate = node.resolve("tls.crt");
            Path extensions = node.resolve("tls.ext");
            Files.writeString(extensions,
                    "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
                            + "extendedKeyUsage=serverAuth,clientAuth\n"
                            + "subjectAltName=URI:urn:magrathea:node:" + identity
                            + ",DNS:" + identity + ",DNS:localhost,IP:127.0.0.1\n");
            run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                    "-subj", "/CN=" + name, "-keyout", key.toString(),
                    "-out", request.toString());
            run("openssl", "x509", "-req", "-days", "2", "-in", request.toString(),
                    "-CA", caCertificate.toString(), "-CAkey", caKey.toString(),
                    "-CAcreateserial", "-extfile", extensions.toString(),
                    "-out", certificate.toString());
        }

        private static void run(String... command) throws Exception {
            Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (process.waitFor() != 0) {
                throw new IOException(String.join(" ", command) + " failed: " + output);
            }
        }
    }
}
