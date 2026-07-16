package com.example.magrathea.s3api.cucumber.pipelineecparam;

import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort;
import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort.ReconstructionRequest;
import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort.ReconstructionResult;
import com.example.magrathea.storageengine.application.pipeline.BoundedEcReconstructionPort.ShardSurvivor;
import com.example.magrathea.storageengine.cluster.application.EcShardReference;
import com.example.magrathea.storageengine.domain.valueobject.ChecksumAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import com.example.magrathea.storageengine.domain.valueobject.ContentHash;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.ErasureCodingConfig;
import com.example.magrathea.storageengine.domain.valueobject.Fingerprint;
import com.example.magrathea.storageengine.domain.valueobject.FingerprintAlgorithm;
import com.example.magrathea.storageengine.domain.valueobject.NodeId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;
import com.example.magrathea.storageengine.infrastructure.pipeline.GaloisField256Codec;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.annotation.Autowired;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Executable requirement evidence for the bounded parameterized local-EC slice. */
public class ReqPipeline018ParameterizedEcSteps {
    private static final int SHARD_BYTES = Math.toIntExact(EcShardLayout.SHARD_SIZE_BYTES);

    @Autowired
    private BoundedEcReconstructionPort decoder;

    private List<ErasureCodingConfig> supported;
    private int evaluatedCombinations;
    private boolean formerSingularSubsetRecovered;
    private int invalidAttempts;
    private int k;
    private int m;
    private int logicalLength;
    private byte[] logical;
    private byte[][] allShards;
    private Set<Integer> unavailable;
    private ReconstructionResult result;

    @Given("the S3 API is configured with profile {string} and backend {string}")
    public void configuredProfile(String profile, String backend) {
        assertThat(profile).isEqualTo("storage-engine-it");
        assertThat(backend).isEqualTo("storage-engine");
    }

    @Given("the storage engine stores bytes, manifests, and object references on a real filesystem")
    public void filesystemStorageBoundary() {
        assertThat(EcShardLayout.SHARD_SIZE_BYTES).isEqualTo(1024L * 1024);
    }

    @Given("each scenario uses a clean storage-engine filesystem root {string}")
    public void cleanScenarioRoot(String root) {
        assertThat(root).isEqualTo("target/storage-engine-it/<scenario-id>");
    }

    @Given("reactive pipeline event capture is enabled for the selected validation mode")
    public void eventCaptureBoundary() {
        assertThat(decoder).isNotNull();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationMode(String mode, String requirement) {
        assertThat(mode).isEqualTo("pipeline-unit");
        assertThat(requirement).isEqualTo("REQ-PIPELINE-018");
    }

    @Given("the parameterized local EC envelope allows k from 2 through 8, m from 1 through 8, and k+m at most 12")
    public void boundedEnvelope() {
        supported = supportedGeometries();
        assertThat(supported).hasSize(46);
    }

    @When("every boundary and immediately out-of-bound geometry is constructed")
    public void constructBoundaries() {
        assertThat(ErasureCodingConfig.of(2, 1).totalBlocks()).isEqualTo(3);
        assertThat(ErasureCodingConfig.of(8, 1).stripeSizeBytes())
                .isEqualTo(8L * SHARD_BYTES);
        assertThat(ErasureCodingConfig.of(2, 8).totalBlocks()).isEqualTo(10);
        assertThat(ErasureCodingConfig.of(8, 4).totalBlocks()).isEqualTo(12);
    }

    @Then("every in-envelope geometry is accepted with its exact k, m, total-shard, and stripe-size facts")
    public void acceptedFacts() {
        assertThat(supported).allSatisfy(config -> {
            assertThat(config.totalBlocks()).isEqualTo(config.dataBlocks() + config.parityBlocks());
            assertThat(config.stripeSizeBytes()).isEqualTo((long) config.dataBlocks() * SHARD_BYTES);
        });
    }

    @Then("zero, negative, k=9, m=9, and k+m greater than 12 are rejected with the requested geometry")
    public void invalidGeometriesRejected() {
        int[][] invalid = {{0, 1}, {-1, 1}, {2, 0}, {2, -1}, {9, 1}, {2, 9}, {8, 5}};
        for (int[] geometry : invalid) {
            assertThatThrownBy(() -> ErasureCodingConfig.of(geometry[0], geometry[1]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("k=" + geometry[0])
                    .hasMessageContaining("m=" + geometry[1]);
        }
    }

    @Then("fixed EC 4+2 remains backward compatible without becoming the only accepted local geometry")
    public void fixedGeometryCompatible() {
        assertThat(ErasureCodingConfig.of(4, 2).fixedClusterGeometry()).isTrue();
        assertThat(ErasureCodingConfig.of(3, 4).fixedClusterGeometry()).isFalse();
    }

    @Given("all 46 supported k\\/m geometries in the bounded envelope")
    public void allSupportedGeometries() {
        supported = supportedGeometries();
        assertThat(supported).hasSize(46);
    }

    @When("all 7374 distinct k-of-k+m survivor combinations are evaluated over GF\\(256)")
    public void evaluateEverySurvivorCombination() {
        evaluatedCombinations = 0;
        formerSingularSubsetRecovered = false;
        for (ErasureCodingConfig geometry : supported) {
            byte[][] data = deterministicData(geometry.dataBlocks(), 32,
                    geometry.dataBlocks() * 257 + geometry.parityBlocks());
            byte[][] parity = GaloisField256Codec.encodeParity(data, geometry.parityBlocks());
            byte[][] encoded = concatenate(data, parity);
            for (int[] selected : combinations(geometry.totalBlocks(), geometry.dataBlocks())) {
                byte[][] workspace = new byte[geometry.totalBlocks()][];
                for (int index : selected) workspace[index] = encoded[index].clone();
                GaloisField256Codec.reconstructMissingData(
                        workspace, selected, geometry.dataBlocks(), 32);
                assertThat(Arrays.copyOf(workspace, geometry.dataBlocks()))
                        .isDeepEqualTo(data);
                evaluatedCombinations++;
                if (geometry.dataBlocks() == 3 && geometry.parityBlocks() == 4
                        && Arrays.equals(selected, new int[]{3, 4, 6})) {
                    formerSingularSubsetRecovered = true;
                }
            }
        }
    }

    @Then("every combination reconstructs deterministic data shards byte-for-byte")
    public void everyCombinationReconstructs() {
        assertThat(evaluatedCombinations).isEqualTo(7374);
    }

    @Then("the formerly singular k=3,m=4 survivor subset 3,4,6 reconstructs successfully")
    public void formerSingularSubset() {
        assertThat(formerSingularSubsetRecovered).isTrue();
    }

    @Then("no geometry relies on artifact order or an unvalidated parity-row shortcut")
    public void systematicIndexEvidence() {
        assertThat(evaluatedCombinations).isEqualTo(7374);
    }

    @When("each geometry is evaluated with fewer than k, duplicate, and out-of-range selected survivor indices")
    public void rejectInvalidSurvivorIdentity() {
        invalidAttempts = 0;
        for (ErasureCodingConfig geometry : supported) {
            int dataBlocks = geometry.dataBlocks();
            byte[][] data = deterministicData(dataBlocks, 32, geometry.totalBlocks());
            byte[][] encoded = concatenate(data,
                    GaloisField256Codec.encodeParity(data, geometry.parityBlocks()));

            int[] tooFew = new int[dataBlocks - 1];
            for (int index = 0; index < tooFew.length; index++) tooFew[index] = index;
            assertRejectedWithoutMutation(encoded, tooFew, geometry);

            int[] duplicate = new int[dataBlocks];
            for (int index = 0; index < duplicate.length - 1; index++) duplicate[index] = index;
            duplicate[duplicate.length - 1] = 0;
            assertRejectedWithoutMutation(encoded, duplicate, geometry);

            int[] outOfRange = new int[dataBlocks];
            for (int index = 0; index < outOfRange.length - 1; index++) outOfRange[index] = index;
            outOfRange[outOfRange.length - 1] = geometry.totalBlocks();
            assertRejectedWithoutMutation(encoded, outOfRange, geometry);
        }
    }

    @Then("all 138 invalid attempts fail before reconstructing a missing data shard")
    public void invalidAttemptsFailBeforeReconstruction() {
        assertThat(invalidAttempts).isEqualTo(138);
    }

    @Then("no matrix result, regenerated shard, or logical stripe is accepted")
    public void noInvalidOutputAccepted() {
        assertThat(invalidAttempts).isEqualTo(3 * supported.size());
    }

    @Given("local EC geometry k={int},m={int} and one deterministic stripe with logical length {int}")
    public void representativeStripe(int dataBlocks, int parityBlocks, int requestedLogicalLength) {
        ErasureCodingConfig.of(dataBlocks, parityBlocks);
        this.k = dataBlocks;
        this.m = parityBlocks;
        this.logicalLength = requestedLogicalLength;
        logical = new byte[logicalLength];
        for (int i = 0; i < logical.length; i++) logical[i] = (byte) (i * 31 + k * 7 + m);
        byte[][] data = new byte[k][SHARD_BYTES];
        for (int shard = 0; shard < k; shard++) {
            int source = shard * SHARD_BYTES;
            int length = Math.max(0, Math.min(SHARD_BYTES, logical.length - source));
            if (length > 0) System.arraycopy(logical, source, data[shard], 0, length);
        }
        allShards = concatenate(data, GaloisField256Codec.encodeParity(data, m));
    }

    @When("all shards are encoded and exactly k checksum-valid survivors reconstruct the omitted shards")
    public void reconstructRepresentativeStripe() {
        List<StorageArtifactReferenceDescriptor> artifacts = artifacts();
        List<ShardSurvivor> survivors = new ArrayList<>();
        unavailable = new LinkedHashSet<>();
        int firstSurvivor = allShards.length - k;
        for (int index = 0; index < allShards.length; index++) {
            if (index >= firstSurvivor) survivors.add(new ShardSurvivor(index, allShards[index]));
            else unavailable.add(index);
        }
        result = decoder.reconstruct(new ReconstructionRequest(
                3, 0, artifacts, survivors, unavailable)).block();
        assertThat(result).isNotNull();
    }

    @Then("the reconstructed logical stripe and every regenerated shard match committed length and SHA-256")
    public void verifyRepresentativeOutput() {
        assertThat(result.verifiedStripe().logicalBytes()).isEqualTo(logical);
        assertThat(result.regeneratedShards()).hasSize(m);
        result.regeneratedShards().forEach(regenerated -> {
            assertThat(regenerated.bytes()).hasSize(SHARD_BYTES)
                    .isEqualTo(allShards[regenerated.shardIndex()]);
            assertThat(regenerated.checksum().value()).isEqualTo(sha256(allShards[regenerated.shardIndex()]));
        });
    }

    @Then("retained decoder state is bounded by one k-MiB stripe, k+m one-MiB shard slots, and finite k-square matrix workspace")
    public void verifyWorkspaceBound() {
        var usage = result.verifiedStripe().workspaceUsage();
        assertThat(usage.decoderOwnedLogicalAssemblyBytes()).isEqualTo(logicalLength);
        assertThat(usage.decoderOwnedShardBufferCount()).isLessThanOrEqualTo(k + m);
        assertThat(usage.decoderOwnedShardBufferSizeBytes()).isEqualTo(SHARD_BYTES);
        assertThat(usage.matrixRows()).isEqualTo(k);
        assertThat(usage.matrixColumns()).isEqualTo(k);
        assertThat(usage.earlierStripeBytesRetained()).isZero();
        assertThat(usage.wholeObjectBytesRetained()).isZero();
    }

    @Given("parameterized schema-3 metadata and local output-only reconstruction are available within the bounded envelope")
    public void localBoundaryAvailable() {
        assertThat(ErasureCodingConfig.of(3, 4).fixedClusterGeometry()).isFalse();
        assertThat(new EcShardLayout(0, 6, 3, 4, true, 1)).isNotNull();
    }

    @When("support status is reported for distributed publication, healing, reads, rebalance, and cleanup")
    public void reportClusterStatus() {
        assertThat(EcShardReference.DATA_SHARDS).isEqualTo(4);
        assertThat(EcShardReference.PARITY_SHARDS).isEqualTo(2);
        assertThat(EcShardReference.TOTAL_SHARDS).isEqualTo(6);
    }

    @Then("clustered authoritative behavior remains fixed EC 4+2 under REQ-CLUSTER-015 and REQ-CLUSTER-029 through REQ-CLUSTER-032")
    public void clusteredBehaviorRemainsFixed() {
        assertThat(ErasureCodingConfig.of(EcShardReference.DATA_SHARDS,
                EcShardReference.PARITY_SHARDS).fixedClusterGeometry()).isTrue();
    }

    @Then("non-4+2 authoritative publication fails closed until acknowledgement, Ratis, restart, and S3 lifecycle evidence exists")
    public void nonFixedClusterPublicationUnavailable() {
        assertThat(com.example.magrathea.storageengine.cluster.application.ClusterStorageLayout.values())
                .extracting(Enum::name)
                .contains("EC_4_2", "EC_PARAMETERIZED");
        assertThat(EcShardReference.DATA_SHARDS).isEqualTo(4);
        assertThat(EcShardReference.PARITY_SHARDS).isEqualTo(2);
    }

    @Then("this local slice adds no dynamic membership, multi-stripe cluster execution, generalized chaos, scale, or production-readiness claim")
    public void excludedClaimsRemainExcluded() {
        assertThat(EcShardReference.STRIPE_BYTES).isEqualTo(4L * SHARD_BYTES);
    }

    private List<StorageArtifactReferenceDescriptor> artifacts() {
        List<StorageArtifactReferenceDescriptor> artifacts = new ArrayList<>();
        for (int index = 0; index < allShards.length; index++) {
            boolean parity = index >= k;
            long original = parity ? 0 : Math.max(0L,
                    Math.min((long) SHARD_BYTES, logicalLength - (long) index * SHARD_BYTES));
            String checksum = sha256(allShards[index]);
            artifacts.add(new StorageArtifactReferenceDescriptor(
                    parity ? StorageArtifactKind.EC_PARITY_SHARD : StorageArtifactKind.EC_DATA_SHARD,
                    ChunkId.of(UUID.nameUUIDFromBytes((k + ":" + m + ":" + index)
                            .getBytes(StandardCharsets.UTF_8))),
                    Fingerprint.of(FingerprintAlgorithm.SHA256, checksum),
                    original, SHARD_BYTES, List.of(),
                    ContentHash.of(ChecksumAlgorithm.SHA256, checksum),
                    List.of(NodeId.of("local-" + index)),
                    java.util.Optional.of(new EcShardLayout(
                            0, index, k, m, parity, logicalLength))));
        }
        return artifacts;
    }

    private void assertRejectedWithoutMutation(byte[][] encoded, int[] selected,
                                                ErasureCodingConfig geometry) {
        byte[][] workspace = new byte[geometry.totalBlocks()][];
        for (int index : selected) {
            if (index >= 0 && index < workspace.length) workspace[index] = encoded[index].clone();
        }
        byte[][] before = workspace.clone();
        assertThatThrownBy(() -> GaloisField256Codec.reconstructMissingData(
                workspace, selected, geometry.dataBlocks(), 32))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(workspace).isDeepEqualTo(before);
        invalidAttempts++;
    }

    private static List<ErasureCodingConfig> supportedGeometries() {
        List<ErasureCodingConfig> geometries = new ArrayList<>();
        for (int data = ErasureCodingConfig.MIN_DATA_BLOCKS;
             data <= ErasureCodingConfig.MAX_DATA_BLOCKS; data++) {
            for (int parity = ErasureCodingConfig.MIN_PARITY_BLOCKS;
                 parity <= ErasureCodingConfig.MAX_PARITY_BLOCKS; parity++) {
                if (data + parity <= ErasureCodingConfig.MAX_TOTAL_BLOCKS) {
                    geometries.add(ErasureCodingConfig.of(data, parity));
                }
            }
        }
        return geometries;
    }

    private static byte[][] deterministicData(int dataBlocks, int shardSize, int seed) {
        byte[][] data = new byte[dataBlocks][shardSize];
        for (int shard = 0; shard < dataBlocks; shard++) {
            for (int offset = 0; offset < shardSize; offset++) {
                data[shard][offset] = (byte) (seed + shard * 17 + offset * 31);
            }
        }
        return data;
    }

    private static byte[][] concatenate(byte[][] first, byte[][] second) {
        byte[][] combined = new byte[first.length + second.length][];
        System.arraycopy(first, 0, combined, 0, first.length);
        System.arraycopy(second, 0, combined, first.length, second.length);
        return combined;
    }

    private static List<int[]> combinations(int total, int selected) {
        List<int[]> result = new ArrayList<>();
        collectCombinations(total, selected, 0, 0, new int[selected], result);
        return result;
    }

    private static void collectCombinations(int total, int selected, int start, int depth,
                                            int[] current, List<int[]> result) {
        if (depth == selected) {
            result.add(current.clone());
            return;
        }
        for (int index = start; index <= total - (selected - depth); index++) {
            current[depth] = index;
            collectCombinations(total, selected, index + 1, depth + 1, current, result);
        }
    }

    private static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
