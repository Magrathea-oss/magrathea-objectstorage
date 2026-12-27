package com.example.magrathea.storageengine.application.service;

import com.example.magrathea.storageengine.application.port.CommittedManifestSnapshot;
import com.example.magrathea.storageengine.application.port.DedupTransformWindowDescriptor;
import com.example.magrathea.storageengine.application.port.EncryptionDescriptor;
import com.example.magrathea.storageengine.application.port.FramedCompressionDescriptor;
import com.example.magrathea.storageengine.domain.valueobject.EcShardLayout;
import com.example.magrathea.storageengine.domain.valueobject.EffectiveStoragePolicy;
import com.example.magrathea.storageengine.domain.valueobject.ObjectManifest;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecision;
import com.example.magrathea.storageengine.domain.valueobject.PolicyDecisionStatus;
import com.example.magrathea.storageengine.domain.valueobject.StepId;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactKind;
import com.example.magrathea.storageengine.domain.valueobject.StorageArtifactReferenceDescriptor;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Manifest-authoritative forward/inverse transform plan compiler and fail-closed contradiction
 * validator ({@code REQ-TRANSFORM-004}, {@code REQ-TRANSFORM-005}, {@code REQ-TRANSFORM-008}, ADR 0135).
 */
public final class ManifestTransformPlanValidator {

    private ManifestTransformPlanValidator() {
    }

    public record TransformChainPlan(List<String> forwardSteps, List<String> inverseSteps) {
        public TransformChainPlan {
            forwardSteps = List.copyOf(forwardSteps);
            inverseSteps = List.copyOf(inverseSteps);
        }

        public String forwardChainCsv() {
            return forwardSteps.isEmpty() ? "NONE" : String.join(",", forwardSteps);
        }

        public String inverseChainCsv() {
            return inverseSteps.isEmpty() ? "NONE" : String.join(",", inverseSteps);
        }
    }

    public static final class TransformPlanContradictionException extends IllegalStateException {
        private final String reasonCode;

        public TransformPlanContradictionException(String reasonCode, String message) {
            super(reasonCode + ": " + message);
            this.reasonCode = Objects.requireNonNull(reasonCode, "reasonCode");
        }

        public String reasonCode() {
            return reasonCode;
        }
    }

    /**
     * Derives the exact ordered forward and inverse step lists from one {@link EffectiveStoragePolicy}
     * without dedicated per-subset branches ({@code REQ-TRANSFORM-004}, {@code REQ-TRANSFORM-008}).
     */
    public static TransformChainPlan planFor(EffectiveStoragePolicy policy) {
        Objects.requireNonNull(policy, "policy must not be null");
        List<String> forward = new ArrayList<>(4);
        if (policy.dedup().isPresent()) {
            forward.add("DEDUP");
        }
        if (policy.compression().isPresent()) {
            forward.add("COMPRESS");
        }
        if (policy.encryption().isPresent()
                && policy.encryption().get().defaultKeyReference().isPresent()) {
            forward.add("CRYPT");
        }
        if (policy.erasureCoding().isPresent()) {
            forward.add("ERASURE_CODING");
        }
        return new TransformChainPlan(forward, invertForwardSteps(forward));
    }

    public static List<String> invertForwardSteps(List<String> forwardSteps) {
        List<String> inverse = new ArrayList<>(forwardSteps.size());
        for (int i = forwardSteps.size() - 1; i >= 0; i--) {
            String inv = switch (forwardSteps.get(i)) {
                case "DEDUP" -> "DEDUP_REASSEMBLY";
                case "COMPRESS" -> "DECOMPRESS";
                case "CRYPT" -> "DECRYPT";
                case "ERASURE_CODING" -> "EC_REASSEMBLY";
                default -> throw new TransformPlanContradictionException(
                    "TRANSFORM_ORDER_INVALID", "Unknown forward step: " + forwardSteps.get(i));
            };
            inverse.add(inv);
        }
        return inverse;
    }

    /**
     * Fail-closed pre-read validation of a committed manifest snapshot before any codec, decryptor,
     * decompressor, or payload stream is opened ({@code REQ-TRANSFORM-005}).
     */
    public static void validateSnapshot(
            CommittedManifestSnapshot snapshot, List<String> declaredInverseOverride) {
        Objects.requireNonNull(snapshot, "snapshot must not be null");
        ObjectManifest manifest = snapshot.manifest();
        List<String> forward = extractEnabledForwardTransformSteps(manifest);

        if (declaredInverseOverride != null) {
            List<String> expectedInverse = invertForwardSteps(forward);
            if (!expectedInverse.equals(declaredInverseOverride)) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_ORDER_INVALID",
                    "Declared inverse order " + declaredInverseOverride
                        + " is not the reverse of forward order " + forward);
            }
        }

        boolean dedupEnabled = forward.contains("DEDUP");
        boolean compressEnabled = forward.contains("COMPRESS");
        boolean cryptEnabled = forward.contains("CRYPT");
        boolean ecEnabled = forward.contains("ERASURE_CODING");

        if (!snapshot.dedupWindows().isEmpty()) {
            validateWindowedSnapshot(snapshot, compressEnabled, cryptEnabled, ecEnabled);
            return;
        }

        long committedObjectLogicalLength = manifest.uploadTrace().totalObjectSize();
        if (committedObjectLogicalLength == 0L
                && manifest.artifacts().isEmpty()
                && snapshot.compressionDescriptor().isEmpty()
                && snapshot.encryptionDescriptor().isEmpty()) {
            return;
        }
        validateBoundaryPair(
            compressEnabled,
            cryptEnabled,
            snapshot.compressionDescriptor(),
            snapshot.encryptionDescriptor(),
            committedObjectLogicalLength);

        if (ecEnabled) {
            validateEcStripeConsistency(manifest.artifacts(), 0, manifest.artifacts().size());
        }
    }

    private static void validateWindowedSnapshot(
            CommittedManifestSnapshot snapshot,
            boolean compressEnabled,
            boolean cryptEnabled,
            boolean ecEnabled) {
        ObjectManifest manifest = snapshot.manifest();
        long sumLogical = 0L;
        int expectedOrdinal = 0;
        for (DedupTransformWindowDescriptor window : snapshot.dedupWindows()) {
            if (window.windowOrdinal() != expectedOrdinal++) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_ORDER_INVALID",
                    "Window ordinal out of sequence at " + window.windowOrdinal());
            }
            sumLogical = Math.addExact(sumLogical, window.logicalLength());
            validateBoundaryPair(
                compressEnabled,
                cryptEnabled,
                window.compressionDescriptor(),
                window.encryptionDescriptor(),
                window.logicalLength());
            int end = window.artifactStartOrdinal() + window.artifactCount();
            if (end > manifest.artifacts().size()) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_LENGTH_INVALID",
                    "Window artifact slice exceeds committed manifest artifact count");
            }
            if (ecEnabled) {
                validateEcStripeConsistency(
                    manifest.artifacts(), window.artifactStartOrdinal(), end);
            }
        }
        long committedObjectLength = manifest.uploadTrace().totalObjectSize();
        if (committedObjectLength > 0 && sumLogical != committedObjectLength) {
            throw new TransformPlanContradictionException(
                "TRANSFORM_LENGTH_INVALID",
                "Windowed logical length sum " + sumLogical
                    + " differs from committed object length " + committedObjectLength);
        }
    }

    private static void validateBoundaryPair(
            boolean compressEnabled,
            boolean cryptEnabled,
            Optional<FramedCompressionDescriptor> compOpt,
            Optional<EncryptionDescriptor> encOpt,
            long expectedDecodedObjectLength) {
        if (compressEnabled) {
            if (compOpt.isEmpty() || compOpt.get().algorithm() == null
                    || compOpt.get().frameDecodedLimit() <= 0) {
                throw new TransformPlanContradictionException(
                    "COMPRESSION_DESCRIPTOR_INCOMPLETE",
                    "Enabled COMPRESS step is missing algorithm or frame format descriptor");
            }
            FramedCompressionDescriptor comp = compOpt.get();
            if (expectedDecodedObjectLength > 0
                    && comp.decodedLength() > expectedDecodedObjectLength) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_LENGTH_INVALID",
                    "Decoded compression length exceeds committed logical length");
            }
        }
        if (cryptEnabled) {
            if (encOpt.isEmpty()
                    || encOpt.get().keyId() == null || encOpt.get().keyId().isBlank()
                    || encOpt.get().generation() <= 0) {
                throw new TransformPlanContradictionException(
                    "ENCRYPTION_DESCRIPTOR_INCOMPLETE",
                    "Enabled CRYPT step is missing keyId or positive key generation");
            }
            EncryptionDescriptor enc = encOpt.get();
            if (enc.frameDecodedLimit() <= 0
                    || (enc.decodedLength() > 0 && enc.encodedLength() <= enc.decodedLength())) {
                throw new TransformPlanContradictionException(
                    "ENCRYPTION_FRAME_LAYOUT_INVALID",
                    "Authenticated frame layout contradicts representation length");
            }
            if (!compressEnabled && expectedDecodedObjectLength > 0
                    && enc.decodedLength() > expectedDecodedObjectLength) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_LENGTH_INVALID",
                    "Decoded encryption length exceeds committed logical length");
            }
        }
        if (compressEnabled && cryptEnabled) {
            FramedCompressionDescriptor comp = compOpt.orElseThrow();
            EncryptionDescriptor enc = encOpt.orElseThrow();
            if (comp.encodedLength() != enc.decodedLength()
                    || !comp.encodedChecksum().equals(enc.decodedChecksum())) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_CHECKSUM_CHAIN_BROKEN",
                    "COMPRESS output checksum/length differs from CRYPT input checksum/length");
            }
        }
    }

    private static void validateEcStripeConsistency(
            List<StorageArtifactReferenceDescriptor> artifacts, int startInclusive, int endExclusive) {
        Map<Long, List<EcShardLayout>> byStripe = new LinkedHashMap<>();
        for (int i = startInclusive; i < endExclusive; i++) {
            final int artifactIndex = i;
            StorageArtifactReferenceDescriptor art = artifacts.get(i);
            if (art.artifactKind() != StorageArtifactKind.EC_DATA_SHARD
                    && art.artifactKind() != StorageArtifactKind.EC_PARITY_SHARD) {
                throw new TransformPlanContradictionException(
                    "EC_LAYOUT_CONTRADICTORY",
                    "Non-EC artifact present in EC representation: " + art.artifactKind());
            }
            EcShardLayout layout = art.ecShardLayout().orElseThrow(() ->
                new TransformPlanContradictionException(
                    "EC_LAYOUT_CONTRADICTORY", "Missing EC shard layout at index " + artifactIndex));
            byStripe.computeIfAbsent(layout.stripeIndex(), ignored -> new ArrayList<>()).add(layout);
        }
        for (List<EcShardLayout> stripe : byStripe.values()) {
            EcShardLayout first = stripe.get(0);
            for (EcShardLayout other : stripe) {
                if (other.dataBlocks() != first.dataBlocks()
                        || other.parityBlocks() != first.parityBlocks()
                        || other.stripeLogicalLength() != first.stripeLogicalLength()) {
                    throw new TransformPlanContradictionException(
                        "EC_LAYOUT_CONTRADICTORY",
                        "EC shard geometry differs within stripe " + first.stripeIndex());
                }
            }
        }
    }

    private static List<String> extractEnabledForwardTransformSteps(ObjectManifest manifest) {
        List<String> expectedOrder = List.of("DEDUP", "COMPRESS", "CRYPT", "ERASURE_CODING");
        List<String> enabled = new ArrayList<>(4);
        int lastOrderIdx = -1;
        for (PolicyDecision decision : manifest.policyDecisions()) {
            StepId feature = decision.feature();
            if (feature == StepId.REPLICATION || feature == StepId.STORE) {
                continue;
            }
            int idx = expectedOrder.indexOf(feature.name());
            if (idx < lastOrderIdx) {
                throw new TransformPlanContradictionException(
                    "TRANSFORM_ORDER_INVALID",
                    "Manifest policy decisions violate canonical forward order");
            }
            lastOrderIdx = idx;
            if (decision.status() == PolicyDecisionStatus.ENABLED) {
                if (feature == StepId.CRYPT
                        && "S3_SSE_DELEGATED".equals(decision.reason().code())) {
                    continue;
                }
                enabled.add(feature.name());
            }
        }
        return Collections.unmodifiableList(enabled);
    }
}
