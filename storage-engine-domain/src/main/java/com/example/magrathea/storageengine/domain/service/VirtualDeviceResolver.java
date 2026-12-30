package com.example.magrathea.storageengine.domain.service;

import com.example.magrathea.storageengine.domain.valueobject.BucketRef;
import com.example.magrathea.storageengine.domain.valueobject.DedupConfig;
import com.example.magrathea.storageengine.domain.valueobject.DedupNamespace;
import com.example.magrathea.storageengine.domain.valueobject.DedupScope;
import com.example.magrathea.storageengine.domain.valueobject.DeviceHealth;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.StorageDevice;
import com.example.magrathea.storageengine.domain.valueobject.StoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.VirtualDevice;
import com.example.magrathea.storageengine.domain.valueobject.WorkflowCompatibilityKey;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Pure domain service — resolves an EffectiveStoragePolicy into a VirtualDevice.
 * Returns BucketDevice if dedup is disabled/bypassed, DedupDevice otherwise.
 * No framework dependencies, no I/O, no reactive types.
 */
public class VirtualDeviceResolver {

    /**
     * Selects the best {@link StorageDevice} from the supplied list for the given
     * {@link StoragePolicy}.
     *
     * <p>Selection rules (applied in order):
     * <ol>
     *   <li>Only {@link DeviceHealth#HEALTHY} devices are eligible for new writes.</li>
     *   <li>Among healthy devices, prefer the one with the highest available capacity.</li>
     * </ol>
     *
     * @param policy    the storage policy that drives eligibility requirements
     * @param available the set of candidate storage devices
     * @return the selected {@link StorageDevice}
     * @throws IllegalArgumentException if no eligible device is found
     * @throws NullPointerException     if {@code policy} or {@code available} is null
     */
    public StorageDevice selectDevice(StoragePolicy policy, List<StorageDevice> available) {
        Objects.requireNonNull(policy, "policy must not be null");
        Objects.requireNonNull(available, "available must not be null");

        return available.stream()
                .filter(StorageDevice::isWriteEligible)
                .max(Comparator.comparingLong(StorageDevice::availableCapacityBytes))
                .orElseThrow(() -> new IllegalArgumentException(
                        "No healthy StorageDevice available for policy '" + policy.id().value() + "'. "
                        + "Checked " + available.size() + " device(s); none were write-eligible."));
    }

    /**
     * Selects a write-eligible {@link StorageDevice} using deterministic Weighted Rendezvous
     * Hashing (HRW) weighted by {@code capacityWeight * max(1, availableCapacityBytes / 1 MiB)}
     * so heterogeneous disks (e.g. {@code 1 TB} + {@code 4 TB}) receive writes proportional to
     * their effective capacity weight without starving or overfilling smaller disks.
     */
    public StorageDevice selectWeightedDevice(
            StoragePolicy policy, List<StorageDevice> available, String placementKey) {
        Objects.requireNonNull(policy, "policy must not be null");
        Objects.requireNonNull(available, "available must not be null");
        Objects.requireNonNull(placementKey, "placementKey must not be null");

        StorageDevice winner = null;
        double bestScore = Double.POSITIVE_INFINITY;
        for (StorageDevice device : available) {
            if (!device.isWriteEligible() || device.availableCapacityBytes() <= 0L) {
                continue;
            }
            double availUnits = Math.max(1.0d, device.availableCapacityBytes() / (1024.0d * 1024.0d));
            double weight = Math.max(1.0d, device.capacityWeight() * (device.totalCapacityBytes() > 0
                ? (double) device.availableCapacityBytes() / Math.max(1.0d, (double) device.totalCapacityBytes()) * availUnits
                : (double) device.capacityWeight()));
            double score = hrwExponentialScore(placementKey, device.id().value(), weight);
            if (winner == null || score < bestScore) {
                winner = device;
                bestScore = score;
            }
        }
        if (winner == null) {
            return selectDevice(policy, available);
        }
        return winner;
    }

    private static double hrwExponentialScore(String key, String nodeId, double weight) {
        long h = 0x9E3779B97F4A7C15L;
        for (int i = 0; i < key.length(); i++) {
            h = (h ^ key.charAt(i)) * 0xBF58476D1CE4E5B9L;
        }
        h ^= 0xFF51AFD7ED558CCDL;
        for (int i = 0; i < nodeId.length(); i++) {
            h = (h ^ nodeId.charAt(i)) * 0x94D049BB133111EBL;
        }
        h ^= (h >>> 33);
        h *= 0xFF51AFD7ED558CCDL;
        h ^= (h >>> 33);
        // Map unsigned 53 bits into (0, 1) strictly avoiding 0
        double u = ((h >>> 11) + 1.0d) / ((1L << 53) + 2.0d);
        return -Math.log(u) / weight;
    }

    /**
     * Resolves a VirtualDevice from an EffectiveStoragePolicy and BucketRef.
     *
     * @param effectivePolicy the resolved effective storage policy
     * @param bucketRef       the bucket reference
     * @return the appropriate VirtualDevice
     */
    public VirtualDevice resolve(EffectiveStoragePolicy effectivePolicy, BucketRef bucketRef) {
        Objects.requireNonNull(effectivePolicy, "effectivePolicy must not be null");
        Objects.requireNonNull(bucketRef, "bucketRef must not be null");

        // If dedup is disabled or bypassed, return a BucketDevice
        if (effectivePolicy.dedup().isEmpty()) {
            return new VirtualDevice.BucketDevice(bucketRef, effectivePolicy);
        }

        // Dedup is enabled — build a DedupDevice with proper namespace and workflow key
        DedupConfig dedupConfig = effectivePolicy.dedup().get();
        final BucketRef ref = bucketRef;
        DedupNamespace namespace = switch (dedupConfig.scope()) {
            case GLOBAL_LEVEL -> DedupNamespace.GlobalDedupNamespace.INSTANCE;
            case BUCKET_LEVEL -> new DedupNamespace.BucketDedupNamespace(ref);
        };

        WorkflowCompatibilityKey workflowKey = WorkflowCompatibilityKey.from(effectivePolicy);
        return new VirtualDevice.DedupDevice(namespace, workflowKey);
    }
}
