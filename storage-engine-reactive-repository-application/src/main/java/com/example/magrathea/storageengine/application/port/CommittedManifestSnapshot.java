package com.example.magrathea.storageengine.application.port;

import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;

import java.util.Objects;
import java.util.Optional;

/**
 * One checksum-verified committed manifest record prepared for a read.
 *
 * <p>The object manifest and optional COMPRESS/CRYPT inverse descriptors come from the same
 * immutable persisted byte sequence. Keeping them together prevents a read plan from combining
 * metadata observed through separate filesystem reads.</p>
 */
public record CommittedManifestSnapshot(
        ObjectManifest manifest,
        Optional<FramedCompressionDescriptor> compressionDescriptor,
        Optional<EncryptionDescriptor> encryptionDescriptor) {

    public CommittedManifestSnapshot {
        Objects.requireNonNull(manifest, "manifest must not be null");
        Objects.requireNonNull(
            compressionDescriptor, "compressionDescriptor must not be null");
        Objects.requireNonNull(
            encryptionDescriptor, "encryptionDescriptor must not be null");
    }
}
