package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.DurabilityProfile;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Optional;

/**
 * Application port — reactive repository for ObjectManifests.
 *
 * <p>A committed COMPRESS boundary descriptor is persisted atomically with the manifest in the
 * same committed file so reads can invert the COMPRESS boundary from the committed record
 * (restart-safe), never from the current policy catalog.</p>
 */
public interface ObjectManifestRepository {
    Mono<Void> save(ObjectManifest manifest);

    /**
     * Saves the manifest together with its optional committed COMPRESS boundary descriptor in a
     * single atomic committed file.
     */
    Mono<Void> save(ObjectManifest manifest, Optional<FramedCompressionDescriptor> compressionDescriptor);

    /**
     * Saves the manifest together with its optional committed COMPRESS boundary descriptor and
     * the declared storage-policy identity (policyId + version) in a single atomic committed file
     * (REQ-TRANSFORM-001: the committed manifest records policy identity and version).
     */
    Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<PolicyIdentity> policyIdentity);

    /**
     * Saves the manifest together with its optional committed COMPRESS and CRYPT boundary
     * descriptors and the declared storage-policy identity in a single atomic committed file
     * (REQ-TRANSFORM-001: the committed manifest records policy identity/version and the
     * non-secret CRYPT inverse metadata).
     */
    Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            Optional<PolicyIdentity> policyIdentity);

    /**
     * Saves the manifest under the policy's declared {@link DurabilityProfile}.
     * Defaults to the baseline {@link #save(ObjectManifest, Optional, Optional, Optional)} behavior
     * for non-filesystem adapters or test doubles.
     */
    default Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            Optional<PolicyIdentity> policyIdentity,
            DurabilityProfile durabilityProfile) {
        return save(manifest, compressionDescriptor, encryptionDescriptor, policyIdentity);
    }

    /**
     * Saves a Schema-4 manifest carrying per-window transform descriptors when {@code DEDUP} is
     * composed with {@code COMPRESS}, {@code CRYPT}, and/or {@code ERASURE_CODING}.
     */
    default Mono<Void> save(
            ObjectManifest manifest,
            Optional<FramedCompressionDescriptor> compressionDescriptor,
            Optional<EncryptionDescriptor> encryptionDescriptor,
            List<DedupTransformWindowDescriptor> dedupWindows,
            Optional<PolicyIdentity> policyIdentity,
            DurabilityProfile durabilityProfile) {
        return save(manifest, compressionDescriptor, encryptionDescriptor,
            policyIdentity, durabilityProfile);
    }

    Mono<ObjectManifest> findBy(ManifestId manifestId);

    /**
     * Reads one committed manifest snapshot for response planning.
     *
     * <p>Filesystem adapters should override this method so the manifest and optional inverse
     * descriptors are verified and parsed from one persisted byte sequence. The default preserves
     * compatibility for non-filesystem adapters while they migrate to an aggregate read.</p>
     */
    default Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId) {
        return Mono.zip(
                findBy(manifestId),
                findCompressionDescriptor(manifestId),
                findEncryptionDescriptor(manifestId))
            .map(values -> new CommittedManifestSnapshot(
                values.getT1(), values.getT2(), values.getT3()));
    }

    /** Returns the committed COMPRESS boundary descriptor recorded with the manifest, if any. */
    Mono<Optional<FramedCompressionDescriptor>> findCompressionDescriptor(ManifestId manifestId);

    /** Returns the committed CRYPT boundary descriptor recorded with the manifest, if any. */
    Mono<Optional<EncryptionDescriptor>> findEncryptionDescriptor(ManifestId manifestId);
}
