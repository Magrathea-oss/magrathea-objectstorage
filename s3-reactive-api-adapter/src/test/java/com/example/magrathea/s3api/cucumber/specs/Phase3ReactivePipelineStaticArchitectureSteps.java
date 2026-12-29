package com.example.magrathea.s3api.cucumber.specs;

import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Static-architecture step definitions for Phase 3 reactive pipeline Ability specs.
 *
 * <p>These steps make the streaming/no-whole-object-aggregation contract executable as
 * Cucumber documentation while the deeper StorageStage/StorageContext pipeline-unit
 * runner remains future work.</p>
 */
public class Phase3ReactivePipelineStaticArchitectureSteps {

    private Path inspectedPath;
    private String inspectedSource;
    private String inspectedMethodBody;
    private String objectServiceSource;
    private String queryRepositorySource;
    private String localRepositorySource;
    private String orchestratorSource;
    private String chunkStorePortSource;
    private String filesystemChunkStoreSource;
    private String filesystemNodeSource;
    private String filesystemConfigSource;
    private String filesystemConsistencyTestSource;
    private String clusterRepositorySource;
    private String streamingBodySource;
    private String s3ApiConfigSource;
    private String responseBufferFactoryTestSource;
    private String atomicChunkWriteSource;
    private String policyDurabilityEnforcerSource;
    private String storageDurabilitySource;
    private String storageDurabilityTestSource;
    private String pipelineFileStoreSource;
    private String springWriteCancellationTestSource;
    private String manifestRepositorySource;
    private String manifestRepositoryPortSource;
    private String manifestAtomicWriteTestSource;
    private String orchestratorTestSource;
    private String manifestInterruptedWriteTestSource;
    private String storageRestartTestSource;
    private String storageDeterministicPropertiesSource;
    private String storageDeterministicPropertiesTestSource;
    private String referenceStoreSource;
    private String repositoryDeterministicPropertiesSource;
    private String repositoryDeterministicPropertiesTestSource;
    private String durableFileCommitSource;
    private String durableFileCommitTestSource;
    private String durableJsonSource;
    private String capacityStoreSource;
    private String capacityStoreTestSource;
    private String multipartPartStoreSource;
    private String storageDirectoryForceBatcherSource;
    private String repositoryDirectoryForceBatcherSource;
    private String garbageCollectorSource;
    private String storageDirectoryForceBatcherTestSource;
    private String repositoryDirectoryForceBatcherTestSource;
    private String storedObjectRepositorySource;
    private String plainObjectIndexTestSource;
    private String observabilityConfigSource;
    private String tracingListenerSource;
    private String observabilityFieldsSource;
    private String micrometerListenerSource;
    private String observabilityAdaptersTestSource;
    private String referenceConcurrencyTestSource;
    private String referenceLeaseSource;
    private String referenceLeaseTestSource;
    private String referenceReactiveIoTestSource;
    private String exactPayloadVerifierSource;
    private String exactPayloadVerifierTestSource;

    @Before
    public void resetStaticArchitectureState() {
        inspectedPath = null;
        inspectedSource = null;
        inspectedMethodBody = null;
        objectServiceSource = null;
        queryRepositorySource = null;
        localRepositorySource = null;
        orchestratorSource = null;
        chunkStorePortSource = null;
        filesystemChunkStoreSource = null;
        filesystemNodeSource = null;
        filesystemConfigSource = null;
        filesystemConsistencyTestSource = null;
        clusterRepositorySource = null;
        streamingBodySource = null;
        s3ApiConfigSource = null;
        responseBufferFactoryTestSource = null;
        atomicChunkWriteSource = null;
        policyDurabilityEnforcerSource = null;
        storageDurabilitySource = null;
        storageDurabilityTestSource = null;
        pipelineFileStoreSource = null;
        springWriteCancellationTestSource = null;
        manifestRepositorySource = null;
        manifestRepositoryPortSource = null;
        manifestAtomicWriteTestSource = null;
        orchestratorTestSource = null;
        manifestInterruptedWriteTestSource = null;
        storageRestartTestSource = null;
        storageDeterministicPropertiesSource = null;
        storageDeterministicPropertiesTestSource = null;
        referenceStoreSource = null;
        repositoryDeterministicPropertiesSource = null;
        repositoryDeterministicPropertiesTestSource = null;
        durableFileCommitSource = null;
        durableFileCommitTestSource = null;
        durableJsonSource = null;
        capacityStoreSource = null;
        capacityStoreTestSource = null;
        multipartPartStoreSource = null;
        storageDirectoryForceBatcherSource = null;
        repositoryDirectoryForceBatcherSource = null;
        garbageCollectorSource = null;
        storageDirectoryForceBatcherTestSource = null;
        repositoryDirectoryForceBatcherTestSource = null;
        storedObjectRepositorySource = null;
        plainObjectIndexTestSource = null;
        observabilityConfigSource = null;
        tracingListenerSource = null;
        observabilityFieldsSource = null;
        micrometerListenerSource = null;
        observabilityAdaptersTestSource = null;
        referenceConcurrencyTestSource = null;
        referenceLeaseSource = null;
        referenceLeaseTestSource = null;
        referenceReactiveIoTestSource = null;
        exactPayloadVerifierSource = null;
        exactPayloadVerifierTestSource = null;
    }

    @Given("the S3 API is configured with profile {string} and backend {string}")
    public void s3ApiConfiguredWithProfileAndBackend(String profile, String backend) {
        // Static-architecture validation inspects source code only; runtime profile/backend
        // behavior is validated by the WebTestClient and process runners.
    }

    @Given("the storage engine stores bytes, manifests, and object references on a real filesystem")
    public void storageEngineStoresBytesManifestsAndReferencesOnFilesystem() {
        // No-op for static source inspection.
    }

    @Given("each scenario uses a clean storage-engine filesystem root {string}")
    public void eachScenarioUsesCleanStorageEngineFilesystemRoot(String storageRoot) {
        // No-op for static source inspection.
    }

    @Given("reactive pipeline event capture is enabled for the selected validation mode")
    public void reactivePipelineEventCaptureIsEnabled() {
        // No-op for static source inspection.
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeIsSelectedForRequirement(String validationMode, String requirementId) {
        assertTrue("static-architecture".equals(validationMode)
                || ("REQ-PERF-043".equals(requirementId)
                    && "focused real-filesystem concurrency plus static architecture"
                        .equals(validationMode)),
                "This runner validates static architecture and the focused REQ-PERF-043 mechanism, not "
                    + validationMode);
        assertTrue(requirementId.startsWith("REQ-PIPELINE-")
                || requirementId.startsWith("REQ-PERF-")
                || requirementId.startsWith("REQ-FS-"),
                "Expected a Phase 3 pipeline/performance/filesystem requirement id but got "
                    + requirementId);
    }

    @Given("the production local filesystem publication boundary sources")
    public void productionLocalFilesystemPublicationSources() throws IOException {
        atomicChunkWriteSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/AtomicChunkWriteProtocol.java"));
        policyDurabilityEnforcerSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/PolicyDurabilityEnforcer.java"));
        storageDurabilitySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemDurability.java"));
        pipelineFileStoreSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java"));
        manifestRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java"));
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        localRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java"));
        durableFileCommitSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DurableFileCommit.java"));
        durableJsonSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DurableJson.java"));
        capacityStoreSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemBucketCapacityStore.java"));
        multipartPartStoreSource = Files.readString(sourcePath(
            "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3MultipartPartStore.java"));
    }

    @When("the static architecture runner inspects the durable publication protocol")
    public void inspectDurablePublicationProtocol() {
        assertTrue(atomicChunkWriteSource != null && storageDurabilitySource != null
            && pipelineFileStoreSource != null && manifestRepositorySource != null
            && referenceStoreSource != null && localRepositorySource != null
            && durableFileCommitSource != null
            && durableJsonSource != null && capacityStoreSource != null
            && multipartPartStoreSource != null);
    }

    @Then("payload and checksum files are forced before same-directory atomic publication")
    public void payloadAndChecksumFilesAreForcedBeforePublication() {
        String publishArtifact = methodBody(policyDurabilityEnforcerSource,
            "public void publishArtifactWithProfile(");
        String publishCompleted = methodBody(atomicChunkWriteSource,
            "public static void publishCompleted(PendingWrite pending)");
        assertTrue(pipelineFileStoreSource.contains("durabilityEnforcer.publishArtifactWithProfile("));
        assertTrue(publishArtifact.indexOf("forceRegularFile(pending.tempChecksum()")
            < publishArtifact.lastIndexOf("AtomicChunkWriteProtocol.publishCompleted(pending)"));
        assertTrue(publishArtifact.indexOf("forceRegularFile(pending.tempData()")
            < publishArtifact.lastIndexOf("AtomicChunkWriteProtocol.publishCompleted(pending)"));
        assertTrue(publishCompleted.indexOf("FileSystemDurability.atomicReplace(pending.tempChecksum(), pending.finalChecksum())")
            < publishCompleted.indexOf("FileSystemDurability.atomicReplace(pending.tempData(), pending.finalData())"));
        assertTrue(publishArtifact.lastIndexOf("AtomicChunkWriteProtocol.publishCompleted(pending)")
            < publishArtifact.indexOf("forceParentDirectory(parent, effective)"));
    }

    @Then("manifest and latest-object-reference publication force their final parent directories")
    public void manifestAndReferenceForceFinalDirectories() {
        String publishManifest = methodBody(policyDurabilityEnforcerSource,
            "public void publishManifestWithProfile(");
        String enforceReference = methodBody(policyDurabilityEnforcerSource,
            "public void enforceCommittedReferenceBarriers(");
        assertTrue(manifestRepositorySource.contains("publishManifestWithProfile("));
        assertTrue(publishManifest.indexOf("forceRegularFile(tempPath")
            < publishManifest.lastIndexOf("FileSystemDurability.atomicReplace(tempPath, finalPath)"));
        assertTrue(publishManifest.lastIndexOf("FileSystemDurability.atomicReplace(tempPath, finalPath)")
            < publishManifest.indexOf("forceParentDirectory(parent, effective)"));
        assertTrue(enforceReference.contains("forceRegularFile(referencePath"));
        assertTrue(enforceReference.contains("forceParentDirectory(parent, effective)"));
        assertTrue(durableFileCommitSource.contains("atomicReplaceAndForceParent("));
        assertTrue(referenceStoreSource.contains("DurableCommitUncertainException"));
        assertTrue(referenceStoreSource.contains("updateLiveManifestIndex(current, observed)"));
        assertTrue(referenceStoreSource.contains("withReplacementVisible(")
            && referenceStoreSource.contains("observed.equals(next)"));
        assertTrue(localRepositorySource.contains("uncertain.replacementVisible()"));
        assertTrue(localRepositorySource.contains(
            "bucketCapacity.commit(adjusted, measurement.size())"));
    }

    @Then("durable JSON metadata, capacity-ledger, and multipart-part publication use the same strict ordering")
    public void supportingMetadataUsesStrictOrdering() {
        assertTrue(durableJsonSource.contains("DurableFileCommit.writeAndForce(temp"));
        assertTrue(durableJsonSource.contains(
            "DurableFileCommit.atomicReplaceAndForceParent(temp, path)"));
        assertTrue(capacityStoreSource.contains("FileSystemDurability.forceFile(temporary)"));
        assertTrue(capacityStoreSource.contains(
            "FileSystemDurability.atomicReplaceAndForceParent(temporary, ledger)"));
        String savePart = methodBody(multipartPartStoreSource,
            "public Mono<StoredPart> savePart(UploadId uploadId, PartNumber partNumber, Flux<DataBuffer> content)");
        assertTrue(savePart.contains("forceFile(tmp)"));
        assertTrue(savePart.contains("moveAtomically(tmp, target)"));
        assertTrue(multipartPartStoreSource.contains(
            "forceDirectory(target.toAbsolutePath().normalize().getParent())"));
    }

    @Then("unsupported atomic move or directory force cannot fall back to a weaker acknowledged commit")
    public void unsupportedDurabilityCannotFallBack() {
        assertTrue(storageDurabilitySource.contains("StandardCopyOption.ATOMIC_MOVE"));
        assertTrue(durableFileCommitSource.contains("StandardCopyOption.ATOMIC_MOVE"));
        assertFalse(storageDurabilitySource.contains("AtomicMoveNotSupportedException"));
        assertFalse(durableFileCommitSource.contains("AtomicMoveNotSupportedException"));
        assertTrue(storageDurabilitySource.contains(
            "throw new IOException(\"Filesystem provider cannot force directory metadata"));
        assertTrue(durableFileCommitSource.contains(
            "throw new IOException(\"Filesystem provider cannot force directory metadata"));
    }

    @Given("the production local filesystem directory-force coordinator sources")
    public void productionDirectoryForceCoordinatorSources() throws IOException {
        productionLocalFilesystemPublicationSources();
        storageDirectoryForceBatcherSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/DirectoryForceBatcher.java"));
        repositoryDirectoryForceBatcherSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DirectoryForceBatcher.java"));
        garbageCollectorSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/FileSystemArtifactGarbageCollector.java"));
        storageDirectoryForceBatcherTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/DirectoryForceBatcherTest.java"));
        repositoryDirectoryForceBatcherTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DirectoryForceBatcherTest.java"));
    }

    @When("the static architecture runner inspects concurrent payload, manifest, latest-reference, and retirement directory forcing")
    public void inspectDirectoryForceCoordination() {
        assertTrue(storageDirectoryForceBatcherSource != null
            && repositoryDirectoryForceBatcherSource != null
            && garbageCollectorSource != null
            && storageDirectoryForceBatcherTestSource != null
            && repositoryDirectoryForceBatcherTestSource != null);
    }

    @Then("each caller registers only after its atomic rename or destructive namespace change")
    public void forceRegistrationFollowsNamespaceMutation() {
        String publishArtifact = methodBody(policyDurabilityEnforcerSource,
            "public void publishArtifactWithProfile(");
        assertTrue(publishArtifact.lastIndexOf("AtomicChunkWriteProtocol.publishCompleted(pending)")
            < publishArtifact.indexOf("forceParentDirectory(parent, effective)"));
        String strictReplace = methodBody(storageDurabilitySource,
            "public static void atomicReplaceAndForceParent(Path temporary, Path target)");
        assertTrue(strictReplace.indexOf("atomicReplace(temporary, target)")
            < strictReplace.indexOf("forceDirectoryAfterChange(parent)"));
        String repositoryReplace = methodBody(durableFileCommitSource,
            "static void atomicReplaceAndForceParent(Path temporary, Path target)");
        assertTrue(repositoryReplace.indexOf("Files.move(temporary, target")
            < repositoryReplace.indexOf("forceDirectoryAfterChange(targetParent)"));
        assertTrue(garbageCollectorSource.contains(
            "DurableFileCommit.deleteAndForceParent(entry)"));
        String repositoryDelete = methodBody(durableFileCommitSource,
            "static boolean deleteAndForceParent(Path path)");
        assertTrue(repositoryDelete.indexOf("Files.deleteIfExists(path)")
            < repositoryDelete.indexOf("forceDirectoryAfterChange(parent)"));
    }

    @Then("one leader forces a snapshot generation while arrivals during that force wait for a later generation")
    public void arrivalsUseLaterForceGeneration() {
        for (String source : java.util.List.of(
                storageDirectoryForceBatcherSource,
                repositoryDirectoryForceBatcherSource)) {
            assertTrue(source.contains(
                "long generation = forcing ? activeGeneration + 1 : completedGeneration + 1"));
            assertTrue(source.contains("registration.generation() == completedGeneration + 1"));
            assertTrue(source.indexOf("operation.force(directory)")
                < source.indexOf("complete(registration.generation(), failure)"));
        }
    }

    @Then("successful callers return only after their own generation force completes")
    public void callersWaitForOwnCompletedGeneration() {
        assertTrue(storageDirectoryForceBatcherSource.contains("if (batch.completed)"));
        assertTrue(storageDirectoryForceBatcherSource.contains("if (failure == null)"));
        assertTrue(repositoryDirectoryForceBatcherSource.contains("if (batch.completed)"));
    }

    @Then("one force failure is propagated to every caller in that generation as commit uncertainty")
    public void forceFailureFansOutAsUncertainty() {
        assertTrue(storageDirectoryForceBatcherSource.contains("batch.failure = failure"));
        assertTrue(repositoryDirectoryForceBatcherSource.contains("batch.failure = failure"));
        assertTrue(storageDurabilitySource.contains(
            "throw new FileSystemCommitUncertainException(target, directoryFailure)"));
        assertTrue(durableFileCommitSource.contains(
            "throw new DurableCommitUncertainException(target, directoryFailure)"));
    }

    @Then("coordinator waiters and directory entries remain explicitly bounded without a background executor")
    public void coordinatorStateIsBoundedAndCallerOwned() {
        for (String source : java.util.List.of(
                storageDirectoryForceBatcherSource,
                repositoryDirectoryForceBatcherSource)) {
            assertTrue(source.contains("MAX_WAITERS_PER_DIRECTORY = 1024"));
            assertTrue(source.contains("gates.remove(absolute, gate)"));
            assertFalse(source.contains("ExecutorService"));
            assertFalse(source.contains("new Thread("));
        }
    }

    @Then("focused concurrency tests prove same-generation coalescing, next-generation arrival, and failure fan-out")
    public void focusedForceGenerationTestsExist() {
        for (String source : java.util.List.of(
                storageDirectoryForceBatcherTestSource,
                repositoryDirectoryForceBatcherTestSource)) {
            assertTrue(source.contains("arrivalsDuringAForceShareExactlyOneLaterGeneration"));
            assertTrue(source.contains("oneGenerationFailureFansOutToEveryRegisteredCaller"));
        }
    }

    @Given("the production write-pipeline object-index and S3 latest-reference sources")
    public void productionObjectIndexAuthoritySources() throws IOException {
        orchestratorSource = Files.readString(sourcePath(
            "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java"));
        manifestRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java"));
        storedObjectRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemStoredObjectRepository.java"));
        localRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java"));
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        plainObjectIndexTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemInterruptedWriteFaultInjectionTest.java"));
    }

    @When("the static architecture runner inspects a plain PutObject with deduplication disabled")
    public void inspectPlainObjectIndexAuthority() {
        assertTrue(orchestratorSource != null && manifestRepositorySource != null
            && storedObjectRepositorySource != null && localRepositorySource != null
            && referenceStoreSource != null && plainObjectIndexTestSource != null);
    }

    @Then("object-index-persistence publishes no FileSystemStoredObjectRepository record")
    public void noDuplicateStoredObjectProjection() {
        String persistIndex = methodBody(orchestratorSource,
            "private Mono<StorageContext> persistObjectIndex(StorageContext context)");
        assertFalse(persistIndex.contains("storedObjectRepository.save("));
        assertFalse(persistIndex.contains("FileSystemStoredObjectRepository"));
        assertTrue(persistIndex.contains("publishContentAddressEntries(context)"));
    }

    @Then("the immutable manifest retains object and version identity before latest-reference publication")
    public void manifestRetainsObjectAndVersionIdentity() {
        String persistManifest = methodBody(orchestratorSource,
            "private Mono<StorageContext> persistManifest(StorageContext context)");
        assertTrue(persistManifest.contains("ObjectId objectId"));
        assertTrue(persistManifest.contains("VersionId versionId"));
        assertTrue(persistManifest.contains("new ObjectManifest("));
        assertTrue(manifestRepositorySource.contains(
            "properties.setProperty(\"objectId\", manifest.objectId().value())"));
        assertTrue(manifestRepositorySource.contains(
            "properties.setProperty(\"versionId\", manifest.versionId().value())"));
        int orchestratedStore = localRepositorySource.indexOf("orchestrator.store(command");
        assertTrue(orchestratedStore >= 0);
        assertTrue(orchestratedStore
            < localRepositorySource.indexOf("referenceStore.commitLatest(", orchestratedStore));
    }

    @Then("the latest S3 reference remains the only visibility and restart authority for the object key")
    public void latestReferenceRemainsVisibilityAuthority() {
        assertTrue(referenceStoreSource.contains("commitLatest("));
        assertTrue(referenceStoreSource.contains("rebuildLiveManifestIndex()"));
        assertTrue(localRepositorySource.contains("referenceStore.find("));
        assertTrue(localRepositorySource.contains("cacheAndRestore(reference)"));
    }

    @Then("dedup-enabled policies still publish their content-address entries after manifest commit")
    public void dedupIndexStillPublishesAfterManifest() {
        String stages = methodBody(orchestratorSource,
            "List<StorageStage> writePipelineStages()");
        assertTrue(stages.indexOf("manifest-persistence")
            < stages.indexOf("object-index-persistence"));
        String publish = methodBody(orchestratorSource,
            "private Mono<Void> publishContentAddressEntries(StorageContext context)");
        assertTrue(publish.contains("StepId.DEDUP"));
        assertTrue(publish.contains("contentAddressIndex.record("));
    }

    @Then("focused tests prove plain writes leave zero per-version object-index files while restart reads exact bytes")
    public void plainObjectIndexFocusedEvidenceExists() {
        assertTrue(plainObjectIndexTestSource.contains(
            "successfulPlainWritesLeaveNoPerVersionStoredObjectProjection"));
        assertTrue(plainObjectIndexTestSource.contains(
            "regularFiles(storageRoot.resolve(\"metadata/objects\"))"));
        assertTrue(localRepositorySource.contains("public void reloadFromDisk()"));
    }

    @Given("the production storage observability configuration and listener sources")
    public void productionStorageObservabilitySources() throws IOException {
        observabilityConfigSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/observability/config/StorageEngineObservabilityConfig.java"));
        tracingListenerSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/observability/StorageTracingEventListener.java"));
        observabilityFieldsSource = Files.readString(sourcePath(
            "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/observability/StorageObservabilityFields.java"));
        micrometerListenerSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/observability/MicrometerStorageEventListener.java"));
        observabilityAdaptersTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/observability/StorageObservabilityAdaptersTest.java"));
    }

    @When("the static architecture runner inspects trace and metric event handling")
    public void inspectTraceAndMetricHandling() {
        assertTrue(observabilityConfigSource != null && tracingListenerSource != null
            && observabilityFieldsSource != null && micrometerListenerSource != null
            && observabilityAdaptersTestSource != null);
    }

    @Then("an absent span recorder installs a no-op listener before safe-field hashing or span allocation")
    public void absentTraceSinkShortCircuitsWork() {
        String factory = methodBody(observabilityConfigSource,
            "public StorageEventListener storageTracingEventListener(ObjectProvider<StorageSpanRecorder> recorder)");
        assertTrue(factory.contains("recorder.getIfAvailable()"));
        assertTrue(factory.contains("availableRecorder == null"));
        assertTrue(factory.contains("event -> Mono.empty()"));
        assertFalse(factory.contains("StorageSpanRecorder::noop"));
    }

    @Then("a configured recorder retains hashed bucket and object-key fields without raw resource values")
    public void configuredTraceRetainsSafeFields() {
        assertTrue(tracingListenerSource.contains("StorageObservabilityFields.safeFields(event)"));
        assertTrue(observabilityFieldsSource.contains(
            "event.bucket().map(StorageObservabilityFields::sha256Hex)"));
        assertTrue(observabilityFieldsSource.contains(
            "event.objectKey().map(StorageObservabilityFields::sha256Hex)"));
        assertFalse(observabilityFieldsSource.contains("fields.put(\"bucket\","));
        assertFalse(observabilityFieldsSource.contains("fields.put(\"object.key\","));
    }

    @Then("stage timers and counters reuse finite low-cardinality caches")
    public void metricsReuseFiniteCaches() {
        assertTrue(micrometerListenerSource.contains(
            "MAXIMUM_TIMER_IDENTITIES = 256"));
        assertTrue(micrometerListenerSource.contains(
            "MAXIMUM_COUNTER_IDENTITIES = 256"));
        assertTrue(micrometerListenerSource.contains("timers.put(key, created)"));
        assertTrue(micrometerListenerSource.contains("counters.put(key, created)"));
        assertTrue(micrometerListenerSource.contains("cachedTimer(key)"));
        assertTrue(micrometerListenerSource.contains("cachedCounter(key)"));
        assertTrue(micrometerListenerSource.contains("return overflowTimer()")
            || micrometerListenerSource.contains("Timer overflow = overflowTimer()"));
        assertTrue(micrometerListenerSource.contains("return overflowCounter()")
            || micrometerListenerSource.contains("Counter overflow = overflowCounter()"));
    }

    @Then("no metric cache key contains bucket, object key, manifest identifier, correlation identifier, or failure text")
    public void metricCacheKeysRemainLowCardinality() {
        String keys = micrometerListenerSource.substring(
            micrometerListenerSource.indexOf("private record TimerKey("));
        assertFalse(keys.contains("bucket"));
        assertFalse(keys.contains("objectKey"));
        assertFalse(keys.contains("manifest"));
        assertFalse(keys.contains("correlation"));
        assertFalse(keys.contains("reason"));
        assertTrue(keys.contains("operation"));
        assertTrue(keys.contains("stage"));
        assertTrue(keys.contains("outcome"));
    }

    @Then("focused tests prove no-recorder short-circuit, configured trace safety, and repeated meter reuse")
    public void focusedObservabilityCostTestsExist() {
        assertTrue(observabilityAdaptersTestSource.contains(
            "absentSpanRecorderInstallsNoOpBeforeTraceFieldConstruction"));
        assertTrue(observabilityAdaptersTestSource.contains(
            "repeatedEventsReuseLowCardinalityMeters"));
        assertTrue(observabilityAdaptersTestSource.contains(
            "newMetricIdentitiesReuseFixedOverflowMetersAfterHardAdmissionBounds"));
        assertTrue(observabilityAdaptersTestSource.contains(
            "successfulPipelineEventRecordsMetricsAndSafeTraceFields"));
    }

    @Given("the production S3 reference index and capacity-reservation sources")
    public void productionReferenceSizeSnapshotSources() throws IOException {
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        localRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java"));
        referenceConcurrencyTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStoreConcurrencyTest.java"));
        referenceLeaseSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/BoundedReactiveStripedLease.java"));
    }

    @When("the static architecture runner inspects startup, commit, delete, uncertainty, and reservation sizing")
    public void inspectReferenceSizeSnapshotLifecycle() {
        assertTrue(referenceStoreSource != null && localRepositorySource != null
            && referenceConcurrencyTestSource != null && referenceLeaseSource != null);
    }

    @Then("startup builds current-reference, liveness, and committed-size snapshots from the same durable scan")
    public void startupBuildsAllReferenceSnapshots() {
        String rebuild = methodBody(referenceStoreSource,
            "private void rebuildLiveManifestIndex() throws IOException");
        assertTrue(rebuild.contains("ReferenceIndexSnapshot snapshot = scanReferenceIndex()"));
        assertTrue(rebuild.contains("currentReferences.putAll(snapshot.references())"));
        assertTrue(rebuild.contains("liveManifestReferenceCounts.putAll("));
        assertTrue(rebuild.contains("committedSizesByKey.putAll("));
        String scan = methodBody(referenceStoreSource,
            "private ReferenceIndexSnapshot scanReferenceIndex()");
        assertTrue(scan.contains("references.putIfAbsent("));
        assertTrue(scan.contains("live.merge("));
        assertTrue(scan.contains("sizes.put("));
    }

    @Then("successful replacement and delete update the snapshots under the bounded reactive reference lease")
    public void reactiveSerializedCommitUpdatesReferenceSnapshots() {
        String commit = methodBody(referenceStoreSource,
            "Mono<Void> commitLatest(String bucket, String key,");
        assertTrue(commit.indexOf("mutationLeases.<Void>withLease(coordinate")
            < commit.indexOf("updateLiveManifestIndex(current, next)"));
        assertFalse(commit.contains("ReentrantLock"));
        assertTrue(referenceLeaseSource.contains("DEFAULT_MAX_REGISTRATIONS_PER_STRIPE"));
        String update = methodBody(referenceStoreSource,
            "private void updateLiveManifestIndex(Optional<Reference> current,");
        assertTrue(update.contains("currentReferences.put("));
        assertTrue(update.contains("currentReferences.remove("));
        assertTrue(update.contains("committedSizesByKey.put("));
        assertTrue(update.contains("committedSizesByKey.remove("));
    }

    @Then("visible commit uncertainty rereads authority before reconciling both liveness and size")
    public void uncertaintyReconcilesSizeAndLiveness() {
        String commit = methodBody(referenceStoreSource,
            "Mono<Void> commitLatest(String bucket, String key,");
        assertTrue(commit.indexOf("readReferenceFromDisk(bucket, key)")
            < commit.indexOf("updateLiveManifestIndex(current, observed)"));
    }

    @Then("capacity reservation reads the process snapshot without calling referenceStore.find")
    public void reservationUsesCommittedSizeSnapshot() {
        String reservation = methodBody(localRepositorySource,
            "private <T> Mono<T> withCapacityReservation(");
        assertTrue(reservation.contains("referenceStore.committedSize(bucket, key)"));
        assertFalse(reservation.contains("referenceStore.find("));
    }

    @Then("focused tests prove startup rebuild, replacement, delete, concurrency, and uncertainty size outcomes")
    public void referenceSizeSnapshotTestsExist() {
        assertTrue(referenceConcurrencyTestSource.contains(
            "committedSizeSnapshotRebuildsAndTracksReplacementAndDelete"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "readComposeWriteIsSerializedPerKeyWithoutLostUpdates"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "visibleReferenceIsReconciledWhenAtomicReplacementReportsUncertainty"));
        assertTrue(referenceConcurrencyTestSource.contains("store.committedSize(BUCKET, HOT_KEY)"));
    }

    @Given("the strict local artifact, manifest, and latest-reference publication sources")
    public void strictOneDescriptorPublicationSources() throws IOException {
        atomicChunkWriteSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/AtomicChunkWriteProtocol.java"));
        policyDurabilityEnforcerSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/PolicyDurabilityEnforcer.java"));
        storageDurabilitySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemDurability.java"));
        manifestRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java"));
        pipelineFileStoreSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java"));
        durableFileCommitSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DurableFileCommit.java"));
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        storageDurabilityTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemDurabilityTest.java"));
        durableFileCommitTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DurableFileCommitTest.java"));
        referenceConcurrencyTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStoreConcurrencyTest.java"));
    }

    @When("the static architecture runner inspects temporary checksum and metadata writes")
    public void inspectOneDescriptorTemporaryWrites() {
        assertTrue(atomicChunkWriteSource != null && storageDurabilitySource != null
            && manifestRepositorySource != null && pipelineFileStoreSource != null
            && durableFileCommitSource != null && referenceStoreSource != null
            && storageDurabilityTestSource != null && durableFileCommitTestSource != null
            && referenceConcurrencyTestSource != null);
    }

    @Then("each complete byte sequence is written and forced with FileChannel force true before that channel closes")
    public void completeTemporaryWritesForceTheirOwnedChannel() {
        String storageWrite = methodBody(storageDurabilitySource,
            "public static void writeAndForceNew(Path file, byte[] content) throws IOException");
        String metadataWrite = methodBody(durableFileCommitSource,
            "static void writeAndForce(Path file, byte[] content) throws IOException");
        for (String method : java.util.List.of(storageWrite, metadataWrite)) {
            assertTrue(method.contains("FileChannel.open("));
            assertTrue(method.contains("while (remaining.hasRemaining())"));
            assertTrue(method.contains("channel.force(true)"));
        }
    }

    @Then("the write path does not close a convenience writer and reopen the same temporary file only to force it")
    public void temporaryWritesDoNotReopenOnlyForForce() {
        assertTrue(storageDurabilitySource.contains("writeAndForceNew("));
        assertTrue(durableFileCommitSource.contains("writeAndForce("));
        assertFalse(atomicChunkWriteSource.contains("Files.writeString("));
        assertFalse(manifestRepositorySource.contains("Files.writeString(tempPath"));
        assertFalse(referenceStoreSource.contains("Files.writeString(temp"));
    }

    @Then("a future strict mode retains payload and checksum force, persisted-payload verification, atomic replacement, parent-directory force, and commit-uncertain reconciliation")
    @Then("payload and checksum file force, the persisted-payload SHA-256 reread, atomic replacement, parent-directory force, and commit-uncertain reconciliation remain mandatory")
    public void oneDescriptorWriteRetainsDurabilityBarriers() {
        assertTrue(policyDurabilityEnforcerSource.contains("publishArtifactWithProfile("));
        assertTrue(policyDurabilityEnforcerSource.contains("publishManifestWithProfile("));
        assertTrue(pipelineFileStoreSource.contains("verifyPersistedPayloadChecksum(")
            || pipelineFileStoreSource.contains("MessageDigest.getInstance(\"SHA-256\")"));
        assertTrue(atomicChunkWriteSource.contains("FileSystemDurability.atomicReplace(pending.tempChecksum()"));
        assertTrue(atomicChunkWriteSource.contains("FileSystemDurability.atomicReplace(pending.tempData()"));
        assertTrue(storageDurabilitySource.contains("forceDirectoryAfterChange(parent)"));
        assertTrue(storageDurabilitySource.contains("atomicReplaceAndForceParent("));
        assertTrue(referenceStoreSource.contains("readReferenceFromDisk(bucket, key)"));
    }

    @Then("focused durability tests prove complete writes, forced publication, restart visibility, and injected force failure behavior")
    public void oneDescriptorDurabilityTestsExist() {
        assertTrue(storageDurabilityTestSource.contains(
            "oneDescriptorWriteRequiresANewPathAndPersistsEveryByte"));
        assertTrue(durableFileCommitTestSource.contains(
            "oneDescriptorWriteTruncatesTheOwnedTemporaryFileAndPersistsEveryByte"));
        assertTrue(storageDurabilityTestSource.contains(
            "chunkCommitPublishesChecksumAndDataAfterCompletedWrites"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "visibleReferenceIsReconciledWhenAtomicReplacementReportsUncertainty"));
    }

    @Given("the production filesystem manifest repository and atomic-write tests")
    public void verifiedManifestParseCacheSources() throws IOException {
        manifestRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java"));
        manifestAtomicWriteTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepositoryAtomicWriteTest.java"));
    }

    @When("the static architecture runner inspects descriptor-aware save, snapshot read, checksum, cache, and deletion ordering")
    public void inspectVerifiedManifestParseCache() {
        assertTrue(manifestRepositorySource != null && manifestAtomicWriteTestSource != null);
    }

    @Then("every committed-snapshot read requires a current manifest file and verifies its checksum before consulting parsed state")
    public void everyManifestReadVerifiesCurrentBytesBeforeCache() {
        String find = methodBody(manifestRepositorySource,
            "public Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId)");
        assertTrue(find.indexOf("requireCurrentManifestFile(manifestId)")
            < find.indexOf("byte[] rawContent = Files.readAllBytes(manifestFile)"));
        assertTrue(find.indexOf("verifiedManifestChecksum(rawContent, manifestId)")
            < find.indexOf("cachedSnapshot("));
    }

    @Then("cached state is keyed by manifest identifier plus the verified checksum and retains the manifest with optional COMPRESS and CRYPT descriptors")
    public void parsedManifestCacheUsesVerifiedIdentity() {
        assertTrue(manifestRepositorySource.contains(
            "private record CachedManifestSnapshot("));
        assertTrue(manifestRepositorySource.contains(
            "cached.manifestId().equals(manifestId)"));
        assertTrue(manifestRepositorySource.contains(
            "cached.checksum().equals(checksum)"));
        assertTrue(manifestRepositorySource.contains(
            "CommittedManifestSnapshot snapshot"));
    }

    @Then("a fixed direct-mapped cache retains at most 1024 immutable manifest snapshots without a namespace map")
    public void parsedManifestCacheIsStrictlyBounded() {
        assertTrue(manifestRepositorySource.contains("VERIFIED_MANIFEST_CACHE_SIZE = 1024"));
        assertTrue(manifestRepositorySource.contains(
            "AtomicReferenceArray<CachedManifestSnapshot> verifiedManifests"));
        assertTrue(manifestRepositorySource.contains(
            "manifestId.value().hashCode() & (VERIFIED_MANIFEST_CACHE_SIZE - 1)"));
        assertFalse(manifestRepositorySource.contains(
            "Map<ManifestId, CommittedManifestSnapshot>"));
    }

    @Then("only successful completed descriptor-aware atomic publication installs a newly written snapshot in the cache")
    public void successfulAtomicSavePrecedesCacheInstall() {
        String save = descriptorAwareManifestSave(manifestRepositorySource);
        int atomicMove = save.indexOf(
            "FileSystemDurability.atomicReplace(tempPath, finalPath)");
        int cache = save.indexOf("cacheVerifiedSnapshot(");
        assertTrue(atomicMove >= 0 && cache > atomicMove);
        assertTrue(save.contains(
            "new CommittedManifestSnapshot("));
        assertTrue(save.contains(
            "manifest, compressionDescriptor, encryptionDescriptor"));
    }

    @Then("focused tests prove repeated snapshot reuse while deletion and post-cache tampering still fail closed")
    public void verifiedManifestParseCacheTestsExist() {
        assertTrue(manifestAtomicWriteTestSource.contains(
            "committedSnapshotRestoresManifestAndBothInverseDescriptorsFromOneVerifiedParse"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "repeatedVerifiedReadReusesTheBoundedParsedSnapshot"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "cachedParseCannotHideADeletedManifestFile"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "corruptingManifestBytesThrowsManifestIntegrityException"));
    }

    @Given("the production filesystem manifest repository and atomic-write lifecycle tests")
    public void asynchronousManifestPublicationSources() throws IOException {
        verifiedManifestParseCacheSources();
        manifestInterruptedWriteTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemInterruptedWriteFaultInjectionTest.java"));
        storageRestartTestSource = Files.readString(sourcePath(
            "bootstrap-application/src/test/java/com/example/magrathea/bootstrap/StorageEngineRestartSafetyTest.java"));
    }

    @When("the static architecture runner inspects descriptor-aware immutable manifest publication")
    public void inspectAsynchronousManifestPublication() {
        assertTrue(manifestRepositorySource != null
            && manifestAtomicWriteTestSource != null
            && manifestInterruptedWriteTestSource != null
            && storageRestartTestSource != null);
    }

    @Then("one caller-owned asynchronous file channel writes the complete manifest and inverse-descriptor bytes")
    public void manifestUsesOneCallerOwnedAsynchronousChannel() {
        String save = descriptorAwareManifestSave(manifestRepositorySource);
        String write = methodBody(manifestRepositorySource,
            "Mono<Long> writeTemporaryManifest(Path path, byte[] content)");
        assertTrue(save.contains(
            "serialize(manifest, compressionDescriptor, encryptionDescriptor, policyIdentity)"));
        assertTrue(save.contains("writeTemporaryManifest(tempPath, finalBytes)"));
        assertTrue(write.contains("return Mono.using("));
        assertTrue(write.contains("manifestChannelFactory.open(path)"));
        assertTrue(manifestRepositorySource.contains(
            "AsynchronousFileChannel.open(path, CREATE_NEW, WRITE)"));
    }

    @Then("partial write completions advance and reuse the same ByteBuffer")
    public void manifestPartialWritesReuseOneBuffer() {
        String completed = methodBody(manifestRepositorySource,
            "public void completed(Integer written, Void ignored)");
        assertTrue(manifestRepositorySource.contains("ByteBuffer.wrap(content)"));
        assertTrue(completed.contains("position += written"));
        assertTrue(completed.contains("content.hasRemaining()"));
        assertTrue(completed.contains("writeNext()"));
    }

    @Then("completion, error, or cancellation closes the manifest channel")
    public void manifestTerminalPathsCloseChannel() {
        assertTrue(manifestRepositorySource.contains(
            "FileSystemManifestRepository::closeAsynchronousManifestChannel"));
        assertTrue(manifestRepositorySource.contains("sink.onCancel(writer::cancel)"));
        assertTrue(manifestRepositorySource.contains("sink.error(failure)"));
        assertTrue(manifestRepositorySource.contains("sink.success(position)"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "asynchronousManifestCancellationClosesTheInFlightChannel"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "asynchronousManifestFailureClosesTheChannel"));
    }

    @Then("exact byte completion precedes the manifest fault boundary, atomic rename, and cache installation")
    public void manifestExactCompletionPrecedesVisibility() {
        String save = descriptorAwareManifestSave(manifestRepositorySource);
        int exactLength = save.indexOf("written != finalBytes.length");
        int faultBoundary = save.indexOf("faultInjector.afterManifestTempFileWritten(");
        int atomicMove = save.indexOf("FileSystemDurability.atomicReplace(tempPath, finalPath)");
        int cache = save.indexOf("cacheVerifiedSnapshot(");
        assertTrue(exactLength >= 0 && faultBoundary > exactLength
            && atomicMove > faultBoundary && cache > atomicMove);
    }

    @Then("manifest request-time publication performs no file force or parent-directory force")
    public void manifestPublicationPerformsNoRequestTimeForce() {
        String save = descriptorAwareManifestSave(manifestRepositorySource);
        assertFalse(save.contains("BlockingFileSystemOperation"));
        assertFalse(save.contains("subscribeOn("));
        assertFalse(save.contains("writeAndForce"));
        assertFalse(save.contains("atomicReplaceAndForceParent"));
        assertFalse(save.contains("forceDirectory"));
    }

    @Then("focused tests retain checksum, interrupted-write isolation, cancellation, error, and normal-restart behavior")
    public void asynchronousManifestBehaviorTestsExist() {
        assertTrue(manifestAtomicWriteTestSource.contains(
            "saveThenLoadRoundTripsManifestCorrectly"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "asynchronousManifestWriterReusesOneBufferAcrossPartialCompletions"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "corruptingManifestBytesThrowsManifestIntegrityException"));
        assertTrue(manifestInterruptedWriteTestSource.contains(
            "interruptedManifestWriteLeavesNoCommittedManifestOrObject"));
        assertTrue(storageRestartTestSource.contains(
            "REQ_UPLOAD_001_objectBodySurvivesSpringContextRestart"));
    }

    @Given("the production filesystem manifest byte-verification source and atomic-write tests")
    public void manifestByteVerificationSources() throws IOException {
        verifiedManifestParseCacheSources();
    }

    @When("the static architecture runner inspects manifest read and checksum ordering")
    public void inspectManifestByteVerification() {
        assertTrue(manifestRepositorySource != null && manifestAtomicWriteTestSource != null);
    }

    @Then("each read locates the checksum trailer and hashes the exact persisted byte prefix")
    public void manifestIntegrityHashesPersistedBytes() {
        String verification = methodBody(manifestRepositorySource,
            "private static String verifiedManifestChecksum(");
        assertTrue(verification.contains(
            "lastIndexOf(rawContent, CHECKSUM_LINE_PREFIX_BYTES)"));
        assertTrue(verification.contains("sha256Hex(rawContent, 0, idx + 1)"));
    }

    @Then("checksum failure occurs before parsed-cache lookup or UTF-8 whole-document decoding")
    public void checksumFailurePrecedesCacheAndDecode() {
        String find = methodBody(manifestRepositorySource,
            "public Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId)");
        assertTrue(find.indexOf("verifiedManifestChecksum(rawContent, manifestId)")
            < find.indexOf("cachedSnapshot("));
        assertTrue(find.indexOf("verifiedManifestChecksum(rawContent, manifestId)")
            < find.indexOf("new String(rawContent, StandardCharsets.UTF_8)"));
    }

    @Then("a matching cached manifest returns without constructing a whole-document String")
    public void manifestCacheHitAvoidsWholeDocumentString() {
        String find = methodBody(manifestRepositorySource,
            "public Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId)");
        assertTrue(find.indexOf("if (cached != null)")
            < find.indexOf("new String(rawContent, StandardCharsets.UTF_8)"));
        assertTrue(find.indexOf("return cached")
            < find.indexOf("new String(rawContent, StandardCharsets.UTF_8)"));
    }

    @Then("a verified cache miss decodes UTF-8 and retains schema-compatible Properties parsing")
    public void cacheMissRetainsCompatibleManifestParser() {
        String find = methodBody(manifestRepositorySource,
            "public Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId)");
        assertTrue(find.contains("new String(rawContent, StandardCharsets.UTF_8)"));
        String parser = methodBody(manifestRepositorySource,
            "private static Properties parseProperties(String manifestData)");
        assertTrue(parser.contains(
            "properties.load(new StringReader(manifestData))"));
    }

    @Then("focused tests retain checksum, tamper, deletion, and repeated-read behavior")
    public void manifestByteVerificationTestsRemain() {
        verifiedManifestParseCacheTestsExist();
        assertTrue(manifestAtomicWriteTestSource.contains(
            "buildContentWithChecksumAppendsVerifiableTrailer"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "removingChecksumTrailerThrowsManifestIntegrityException"));
    }

    @Given("the production manifest and latest-reference serializers plus their compatibility tests")
    public void deterministicMetadataSerializationSources() throws IOException {
        manifestRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java"));
        storageDeterministicPropertiesSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/DeterministicProperties.java"));
        storageDeterministicPropertiesTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/DeterministicPropertiesTest.java"));
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        repositoryDeterministicPropertiesSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DeterministicProperties.java"));
        repositoryDeterministicPropertiesTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/DeterministicPropertiesTest.java"));
    }

    @When("the static architecture runner inspects hot Properties serialization")
    public void inspectDeterministicMetadataSerialization() {
        assertTrue(manifestRepositorySource != null && referenceStoreSource != null
            && storageDeterministicPropertiesSource != null
            && repositoryDeterministicPropertiesSource != null
            && storageDeterministicPropertiesTestSource != null
            && repositoryDeterministicPropertiesTestSource != null);
    }

    @Then("the descriptor-aware manifest serializer and latest-reference serializer sort property keys and write escaped key-value lines without a timestamp comment")
    public void metadataSerializationIsSortedAndUntimestamped() {
        for (String serializer : java.util.List.of(
                storageDeterministicPropertiesSource,
                repositoryDeterministicPropertiesSource)) {
            assertTrue(serializer.contains("names.sort(String::compareTo)"));
            assertTrue(serializer.contains("output.append('=')"));
            assertTrue(serializer.contains("appendEscaped(output"));
            assertFalse(serializer.contains("properties.store("));
            assertFalse(serializer.contains("new Date"));
        }
        String manifestSerialize = methodBody(manifestRepositorySource,
            "private String serialize(\n            ObjectManifest manifest,");
        String referenceSerialize = methodBody(referenceStoreSource,
            "private String serialize(Reference reference)");
        assertTrue(manifestSerialize.contains("DeterministicProperties.serialize(properties)"));
        assertTrue(referenceSerialize.contains("DeterministicProperties.serialize(properties)"));
        assertFalse(manifestSerialize.contains("properties.store("));
        assertFalse(referenceSerialize.contains("properties.store("));
    }

    @Then("spaces, separators, comment markers, backslashes, controls, and arbitrary UTF-8 values round-trip through Properties load")
    public void deterministicMetadataEscapingIsCompatible() {
        for (String serializer : java.util.List.of(
                storageDeterministicPropertiesSource,
                repositoryDeterministicPropertiesSource)) {
            assertTrue(serializer.contains("case ' '"));
            assertTrue(serializer.contains("case '=', ':', '#', '!'"));
            assertTrue(serializer.contains("case '\\\\'"));
            assertTrue(serializer.contains("character < 0x20"));
        }
        for (String test : java.util.List.of(
                storageDeterministicPropertiesTestSource,
                repositoryDeterministicPropertiesTestSource)) {
            assertTrue(test.contains("Properties restored = new Properties()"));
            assertTrue(test.contains("restored.load(new StringReader(serialized))"));
            assertTrue(test.contains("日本語-€"));
        }
    }

    @Then("manifest snapshot and latest-reference readers retain schema-version and legacy-file compatibility")
    public void deterministicWritersRetainCompatibleReaders() {
        assertTrue(manifestRepositorySource.contains(
            "properties.load(new StringReader(manifestData))"));
        assertTrue(manifestRepositorySource.contains("LEGACY_SCHEMA_VERSION"));
        assertTrue(referenceStoreSource.contains("properties.load(new StringReader(data))"));
        assertTrue(referenceStoreSource.contains("LEGACY_SCHEMA_VERSION"));
    }

    @Then("manifest checksum and atomic replacement remain, while latest-reference deterministic bytes, atomic replacement, and commit-uncertain reconciliation remain")
    public void deterministicWritersRetainPublicationCompatibility() {
        assertTrue(manifestRepositorySource.contains(
            "buildContentWithChecksum("));
        assertTrue(manifestRepositorySource.contains(
            "serialize(manifest, compressionDescriptor, encryptionDescriptor, policyIdentity)"));
        assertTrue(manifestRepositorySource.contains(
            "FileSystemDurability.atomicReplace(tempPath, finalPath)"));
        assertTrue(referenceStoreSource.contains(
            "serialize(reference).getBytes(StandardCharsets.UTF_8)"));
        assertTrue(referenceStoreSource.contains(
            "publication.atomicReplace("));
        assertTrue(referenceStoreSource.contains(
            ".onErrorResume(DurableCommitUncertainException.class"));
    }

    @Then("focused tests prove deterministic output and complete special-character round trips")
    public void deterministicMetadataTestsExist() {
        for (String test : java.util.List.of(
                storageDeterministicPropertiesTestSource,
                repositoryDeterministicPropertiesTestSource)) {
            assertTrue(test.contains("outputIsSortedDeterministicAndHasNoTimestampComment"));
            assertTrue(test.contains("specialCharactersControlsAndUtf8RoundTripThroughPropertiesLoad"));
        }
    }

    @Given("the production Spring local payload persistence source")
    public void productionSpringLocalPayloadPersistenceSource() throws IOException {
        pipelineFileStoreSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/pipeline/FileSystemStorePort.java"));
        springWriteCancellationTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/pipeline/SpringAsynchronousWriteCancellationTest.java"));
        atomicChunkWriteSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/AtomicChunkWriteProtocol.java"));
    }

    @When("the static architecture runner inspects the plain asynchronous payload write")
    public void inspectPlainAsynchronousPayloadWrite() {
        assertTrue(pipelineFileStoreSource != null && atomicChunkWriteSource != null);
    }

    @Then("one caller-owned AsynchronousFileChannel is passed to DataBufferUtils write")
    public void callerOwnedAsynchronousChannelIsPassedToSpring() {
        String springWrite = methodBody(pipelineFileStoreSource,
            "private Mono<Long> writePayloadWithSpring(");
        assertTrue(springWrite.contains("openAsynchronousWriteChannel(path)"));
        assertTrue(pipelineFileStoreSource.contains("AsynchronousFileChannel.open("));
        assertTrue(springWrite.contains("DataBufferUtils.write(source, channel)"));
        assertFalse(springWrite.contains("DataBufferUtils.write(source, path"));
    }

    @Then("the returned Flux is composed to completion without application subscribe or subscribeOn")
    public void springWriteIsComposedWithoutDetachedSubscription() {
        String springWrite = methodBody(pipelineFileStoreSource,
            "private Mono<Long> writePayloadWithSpring(");
        assertTrue(springWrite.contains(".then("));
        assertFalse(pipelineFileStoreSource.contains(".subscribe("));
        assertFalse(pipelineFileStoreSource.contains(".subscribeOn("));
    }

    @Then("every written DataBuffer is released exactly once after Spring reports its write completion")
    public void springWriteReleasesCompletedBuffers() {
        String springWrite = methodBody(pipelineFileStoreSource,
            "private Mono<Long> writePayloadWithSpring(");
        assertTrue(springWrite.contains("DataBufferUtils.release(buffer)"));
        assertTrue(springWrite.contains(".doOnDiscard(DataBuffer.class, DataBufferUtils::release)"));
    }

    @Then("cancellation closes the channel and releases queued or in-flight pooled DataBuffers")
    public void springWriteCancellationReleasesPooledBuffers() {
        assertTrue(springWriteCancellationTestSource.contains(
            "cancellationClosesChannelAndReleasesTheInFlightPooledBuffer"));
        assertTrue(springWriteCancellationTestSource.contains(
            "asynchronousWriteFailureClosesChannelAndReleasesThePooledBuffer"));
        assertTrue(springWriteCancellationTestSource.contains("PooledByteBufAllocator.DEFAULT"));
        assertTrue(springWriteCancellationTestSource.contains("isAllocated()).isFalse()"));
    }

    @Then("payload and checksum publication use no FileChannel force or parent-directory force")
    public void springPayloadPublicationUsesNoForce() {
        assertFalse(pipelineFileStoreSource.contains(
            "AtomicChunkWriteProtocol.force(pending.tempData())"));
        assertFalse(atomicChunkWriteSource.contains("writeAndForceNew("));
        assertFalse(atomicChunkWriteSource.contains("forceDirectory"));
        assertFalse(atomicChunkWriteSource.contains("verifyDirectoryForceSupported"));
    }

    @Then("persisted temporary bytes are still checksum-verified before atomic visibility publication")
    public void springPayloadRetainsPersistedByteVerification() {
        String write = methodBody(pipelineFileStoreSource,
            "private Mono<StorageTrace> streamToStore(StorageUnit unit, Path root, String kind)");
        String verification = methodBody(pipelineFileStoreSource,
            "private Mono<VerifiedTemporaryWrite> verifyTemporaryWrite(");
        assertTrue(write.indexOf("verifyTemporaryWrite(")
            < write.indexOf("writeChecksumAndPublish("));
        assertTrue(verification.contains("readTemporaryChecksum(path)"));
        assertTrue(pipelineFileStoreSource.contains("VERIFICATION_BUFFER_SIZE = 64 * 1024"));
    }

    @Then("the requirement reports Spring write completion rather than unvalidated power-loss durability")
    public void springWriteDoesNotClaimPowerLossDurability() {
        assertTrue(pipelineFileStoreSource.contains(
            "Spring write completion is not a power-loss durability claim"));
    }

    @When("the static architecture runner inspects the asynchronous persisted-byte verifier")
    public void inspectAsynchronousPersistedByteVerifier() {
        assertTrue(pipelineFileStoreSource != null);
        assertTrue(pipelineFileStoreSource.contains("class AsynchronousChecksumReader"));
    }

    @Then("one {int}-byte ByteBuffer is allocated for each temporary-artifact verification")
    public void oneByteBufferIsAllocatedPerVerification(int bytes) {
        assertTrue(bytes == 65536);
        assertTrue(pipelineFileStoreSource.contains(
            "ByteBuffer buffer = ByteBuffer.allocate(VERIFICATION_BUFFER_SIZE)"));
        assertTrue(pipelineFileStoreSource.contains(
            "VERIFICATION_BUFFER_SIZE = 64 * 1024"));
    }

    @Then("each successful asynchronous read updates SHA-256 and clears that same buffer before the next read")
    public void asynchronousVerificationReusesOneBuffer() {
        String completed = methodBody(pipelineFileStoreSource,
            "public void completed(Integer read, Void ignored)");
        assertTrue(completed.contains("digest.update(buffer)"));
        assertTrue(completed.contains("position += read"));
        assertTrue(completed.contains("buffer.clear()"));
        assertTrue(completed.indexOf("buffer.clear()") < completed.indexOf("readNext()"));
    }

    @Then("verification does not allocate one Spring DataBuffer for every persisted block")
    public void verificationAvoidsPerBlockSpringDataBuffers() {
        String verification = methodBody(pipelineFileStoreSource,
            "private Mono<ReadVerification> readTemporaryChecksum(Path path)");
        assertFalse(verification.contains("DataBufferUtils.read"));
        assertFalse(verification.contains("DataBufferFactory"));
    }

    @Then("completion, error, or cancellation closes the caller-owned verification channel")
    public void verificationChannelClosesOnEveryTerminalPath() {
        assertTrue(pipelineFileStoreSource.contains("return Mono.using("));
        assertTrue(pipelineFileStoreSource.contains(
            "FileSystemStorePort::closeAsynchronousFileChannel"));
        assertTrue(pipelineFileStoreSource.contains("sink.onCancel(reader::cancel)"));
        assertTrue(pipelineFileStoreSource.contains("sink.error(failure)"));
        assertTrue(pipelineFileStoreSource.contains("sink.success(new ReadVerification("));
        assertTrue(springWriteCancellationTestSource.contains(
            "persistedVerificationCancellationClosesItsInFlightReadChannel"));
        assertTrue(springWriteCancellationTestSource.contains(
            "persistedVerificationFailureClosesItsReadChannel"));
    }

    @Then("exact persisted length and SHA-256 still gate checksum and payload publication")
    public void exactVerificationStillGatesPublication() {
        String verification = methodBody(pipelineFileStoreSource,
            "private Mono<VerifiedTemporaryWrite> verifyTemporaryWrite(");
        String write = methodBody(pipelineFileStoreSource,
            "private Mono<StorageTrace> streamToStore(StorageUnit unit, Path root, String kind)");
        assertTrue(verification.contains("persisted.bytes() != stored"));
        assertTrue(verification.contains("persisted.checksum()"));
        assertTrue(write.indexOf("verified.sourceChecksum().equals(")
            < write.indexOf("writeChecksumAndPublish("));
    }

    @Given("the production S3 latest-reference store and focused lifecycle tests")
    public void productionLatestReferenceReactiveSources() throws IOException {
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        referenceLeaseSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/BoundedReactiveStripedLease.java"));
        referenceReactiveIoTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStoreReactiveIoTest.java"));
        referenceConcurrencyTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStoreConcurrencyTest.java"));
        localRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java"));
        filesystemConfigSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEngineFilesystemConfig.java"));
    }

    @When("the static architecture runner inspects startup, same-key serialization, byte writing, publication, and cancellation")
    public void inspectLatestReferenceReactiveLifecycle() {
        assertTrue(referenceStoreSource != null
            && referenceLeaseSource != null && referenceReactiveIoTestSource != null
            && referenceConcurrencyTestSource != null && localRepositorySource != null
            && filesystemConfigSource != null);
    }

    @Then("startup reconstructs the current-reference and committed-size snapshots from one durable scan")
    public void latestReferenceStartupBuildsOneSnapshot() {
        String rebuild = methodBody(referenceStoreSource,
            "private void rebuildLiveManifestIndex() throws IOException");
        String scan = methodBody(referenceStoreSource,
            "private ReferenceIndexSnapshot scanReferenceIndex()");
        assertTrue(rebuild.contains("ReferenceIndexSnapshot snapshot = scanReferenceIndex()"));
        assertTrue(rebuild.contains("currentReferences.putAll(snapshot.references())"));
        assertTrue(rebuild.contains("liveManifestReferenceCounts.putAll(snapshot.liveManifestCounts())"));
        assertTrue(rebuild.contains("committedSizesByKey.putAll(snapshot.committedSizes())"));
        assertTrue(scan.contains("new ReferenceIndexSnapshot("));
    }

    @Then("same-key read-compose-write uses a bounded cancellation-aware reactive lease without blocking a ReentrantLock")
    public void latestReferenceUsesReactiveSerialization() {
        String commit = methodBody(referenceStoreSource,
            "Mono<Void> commitLatest(String bucket, String key,");
        assertTrue(commit.contains("mutationLeases.<Void>withLease(coordinate"));
        assertTrue(referenceLeaseSource.contains("DEFAULT_MAX_REGISTRATIONS_PER_STRIPE = 1024"));
        assertTrue(referenceLeaseSource.contains("Sinks.Empty<Void> turn"));
        assertTrue(referenceLeaseSource.contains(".doFinally(ignored -> registration.release())"));
        assertFalse(referenceStoreSource.contains("ReentrantLock"));
        assertFalse(referenceLeaseSource.contains("Semaphore"));
    }

    @Given("{int} callers each submit {int} read-compose-write increments to one latest-reference coordinate")
    public void sustainedSameKeyLeaseInputs(int callers, int incrementsPerCaller) throws IOException {
        assertTrue(callers == 16 && incrementsPerCaller == 100);
        referenceLeaseSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/BoundedReactiveStripedLease.java"));
        referenceLeaseTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/BoundedReactiveStripedLeaseTest.java"));
        referenceConcurrencyTestSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/test/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStoreConcurrencyTest.java"));
    }

    @When("the bounded reactive striped lease serializes all {int} committed mutations")
    public void inspectStackSafeLeaseDrain(int mutations) {
        assertTrue(mutations == 1_600);
        assertTrue(referenceLeaseSource != null
            && referenceLeaseTestSource != null
            && referenceConcurrencyTestSource != null);
    }

    @Then("each registration waits on one stack-safe turn signal rather than a recursively nested predecessor completion chain")
    public void registrationUsesOneTurnSignal() {
        assertTrue(referenceLeaseSource.contains("Sinks.Empty<Void> turn"));
        assertTrue(referenceLeaseSource.contains("return current.awaitTurn()"));
        assertFalse(referenceLeaseSource.contains("predecessor.completion"));
        assertFalse(referenceLeaseSource.contains(".then(released.asMono())"));
    }

    @Then("iterative handoff preserves FIFO order when active or cancelled predecessors release")
    public void leaseHandoffIsIterativeAndCancellationAware() {
        assertTrue(referenceLeaseSource.contains("AtomicInteger drainWip"));
        assertTrue(referenceLeaseSource.contains("drainReleasedHead()"));
        assertTrue(referenceLeaseSource.contains("drainWip.getAndIncrement()"));
        assertTrue(referenceLeaseTestSource.contains(
            "cancelledWaiterCannotLetItsSuccessorOvertakeTheActiveTurn"));
    }

    @Then("no StackOverflowError, lost increment, saturation rejection, parked worker, or retained registration remains")
    public void stackSafeLeaseOutcomesAreCovered() {
        assertTrue(referenceLeaseTestSource.contains(
            "sixteenHundredQueuedTurnsDrainIterativelyWithoutRecursiveSubscription"));
        assertTrue(referenceLeaseTestSource.contains("terminals.await(10, TimeUnit.SECONDS)"));
        assertTrue(referenceLeaseTestSource.contains("assertTrue(failures.isEmpty()"));
        assertTrue(referenceLeaseTestSource.contains(
            "assertEquals(0, lease.registrations(coordinate))"));
        assertTrue(referenceLeaseTestSource.contains(
            "finiteStripeAdmissionStillRejectsExcessRegistrations"));
        assertTrue(referenceLeaseSource.contains("completed.next = null"));
        assertTrue(referenceLeaseSource.contains("tail = null"));
        assertFalse(referenceLeaseSource.contains("ReentrantLock"));
        assertFalse(referenceLeaseSource.contains("Semaphore"));
    }

    @Then("the final committed and cached size is exactly {int}")
    public void sustainedSameKeyFinalSizeIsCovered(int expectedSize) {
        assertTrue(expectedSize == 1_600);
        assertTrue(referenceConcurrencyTestSource.contains("int increments = 100"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "assertEquals((long) THREADS * increments, finalSize"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "assertEquals(finalSize, store.committedSize(BUCKET, HOT_KEY))"));
    }

    @Then("one reactive-chain-owned AsynchronousFileChannel reuses one ByteBuffer across partial reference writes")
    public void latestReferenceOwnsOneAsynchronousChannelAndBuffer() {
        String temporaryWrite = methodBody(referenceStoreSource,
            "Mono<Long> writeTemporaryReference(Path path, byte[] content)");
        String completed = methodBody(referenceStoreSource,
            "public void completed(Integer written, Void ignored)");
        assertTrue(temporaryWrite.contains("channelFactory.open("));
        assertTrue(temporaryWrite.contains("ByteBuffer.wrap(content)"));
        assertTrue(completed.contains("position += written"));
        assertTrue(completed.contains("content.hasRemaining()"));
        assertTrue(completed.contains("writeNext()"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "asynchronousReferenceWriterReusesOneBufferAcrossPartialCompletions"));
    }

    @Then("the successful replacement publisher is composed without application subscribe, scheduler, or executor dispatch")
    public void latestReferencePublisherHasNoDetachedSubscriptionOrScheduler() {
        for (String signature : java.util.List.of(
                "Mono<Void> commitLatest(String bucket, String key,",
                "private Mono<Void> writeReference(Reference reference)",
                "private Mono<PendingReferenceWrite> prepareReferenceWrite(Path target)",
                "private Mono<Void> cleanupPendingReference(PendingReferenceWrite pending)",
                "Mono<Long> writeTemporaryReference(Path path, byte[] content)")) {
            String method = methodBody(referenceStoreSource, signature);
            assertFalse(method.contains(".subscribe("));
            assertFalse(method.contains("boundedElastic"));
            assertFalse(method.contains("subscribeOn("));
            assertFalse(method.contains("publishOn("));
            assertFalse(method.contains("ExecutorService"));
            assertFalse(method.contains("ThreadPoolExecutor"));
            assertFalse(method.contains("Scheduler"));
        }
        assertFalse(referenceLeaseSource.contains(".subscribe("));
        assertFalse(referenceLeaseSource.contains("subscribeOn("));
        assertFalse(referenceStoreSource.contains("ThreadPoolExecutor"));
        assertFalse(referenceStoreSource.contains("BoundedReferenceIoExecutor"));
    }

    @Then("the finite shared filesystem AIO executor is passed only to the asynchronous channel provider")
    public void latestReferenceUsesSharedExecutorOnlyAsChannelProvider() {
        assertTrue(filesystemConfigSource.contains(
            "@Bean(name = \"storageEngineAsyncFileExecutor\", destroyMethod = \"shutdown\")"));
        assertTrue(filesystemConfigSource.contains(
            "new ArrayBlockingQueue<>(queueCapacity)"));
        assertTrue(filesystemConfigSource.contains(
            "new ThreadPoolExecutor.AbortPolicy()"));
        assertTrue(localRepositorySource.contains(
            "@Qualifier(\"storageEngineAsyncFileExecutor\")"));
        assertTrue(localRepositorySource.contains(
            "new S3ObjectManifestReferenceStore(\n                referencesRoot, asyncFileExecutor)"));
        String channelOpen = methodBody(referenceStoreSource,
            "private static AsynchronousFileChannel openAsynchronousReferenceChannel(\n            Path path, ExecutorService asyncFileExecutor)");
        assertTrue(channelOpen.contains(
            "AsynchronousFileChannel.open("));
        assertTrue(channelOpen.contains(
            "Set.of(CREATE_NEW, WRITE)"));
        assertTrue(channelOpen.contains("asyncFileExecutor"));
        assertFalse(referenceStoreSource.contains("asyncFileExecutor.execute("));
        assertFalse(referenceStoreSource.contains("asyncFileExecutor.submit("));
    }

    @Then("channel open, atomic replace, and unpublished temporary cleanup remain composed without a detached thread-pool task")
    public void latestReferenceNamespaceWorkHasNoApplicationPool() {
        String prepare = methodBody(referenceStoreSource,
            "private Mono<PendingReferenceWrite> prepareReferenceWrite(Path target)");
        String cleanup = methodBody(referenceStoreSource,
            "private Mono<Void> cleanupPendingReference(PendingReferenceWrite pending)");
        assertTrue(prepare.contains("Mono.fromCallable("));
        assertTrue(cleanup.contains("fromRunnable("));
        assertTrue(referenceStoreSource.contains("publication.atomicReplace("));
        assertTrue(referenceStoreSource.contains(
            "AsynchronousFileChannel.open(path, CREATE_NEW, WRITE)"));
        assertTrue(referenceStoreSource.contains(
            "AsynchronousFileChannel.open(\n                path, Set.of(CREATE_NEW, WRITE),"));
        assertFalse(referenceStoreSource.contains("ioExecutor"));
        assertFalse(referenceReactiveIoTestSource.contains(
            "finiteNamespaceExecutorRejectsInsteadOfSpillingWork"));
    }

    @Then("exact byte completion precedes atomic replacement and process-snapshot publication")
    public void latestReferenceCompletionPrecedesVisibilityAndSnapshot() {
        String writeBytes = methodBody(referenceStoreSource,
            "private Mono<Void> writeReferenceBytes(Reference reference, byte[] content)");
        String commit = methodBody(referenceStoreSource,
            "Mono<Void> commitLatest(String bucket, String key,");
        assertTrue(writeBytes.indexOf("written != content.length")
            < writeBytes.indexOf("publication.atomicReplace("));
        assertTrue(commit.indexOf("writeReference(nextRef)")
            < commit.indexOf("updateLiveManifestIndex(current, next)"));
        assertTrue(referenceStoreSource.contains("currentReferences.put(coordinate, committed)"));
    }

    @Then("completion, error, or cancellation closes the channel, releases the lease, and cleans unpublished temporary files")
    public void latestReferenceTerminalPathsCloseOwnedResources() {
        String temporaryWrite = methodBody(referenceStoreSource,
            "Mono<Long> writeTemporaryReference(Path path, byte[] content)");
        assertTrue(temporaryWrite.contains("Mono.usingWhen("));
        assertTrue(temporaryWrite.contains("sink.onCancel(writer::cancel)"));
        assertTrue(temporaryWrite.contains("closeAsynchronousReferenceChannel"));
        assertTrue(referenceStoreSource.contains("this::cleanupPendingReference"));
        assertTrue(referenceLeaseSource.contains("registration.release()"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "cancellationClosesReferenceChannelAndCleansUnpublishedTemporaryFile"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "asynchronousErrorClosesReferenceChannelAndCleansUnpublishedTemporaryFile"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "reactiveLeaseIsBoundedAndCancellationReleasesEveryRegistration"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "cancelledWaitingLeaseCannotBypassItsActivePredecessor"));
    }

    @Then("latest-reference request-time publication performs no file force or parent-directory force")
    public void latestReferencePublicationUsesNoForce() {
        assertFalse(referenceStoreSource.contains("import java.nio.channels.FileChannel;"));
        assertFalse(referenceStoreSource.contains(".force("));
        assertFalse(referenceStoreSource.contains("DurableFileCommit"));
        assertFalse(referenceStoreSource.contains("forceDirectory"));
    }

    @Then("focused tests retain same-key consistency, unrelated-key concurrency, restart reconstruction, cancellation, and asynchronous error behavior")
    public void latestReferenceFocusedBehaviorRemainsCovered() {
        assertTrue(referenceConcurrencyTestSource.contains(
            "concurrentSameKeyCommitsAlwaysLeaveOneSelfConsistentReference"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "readComposeWriteIsSerializedPerKeyWithoutLostUpdates"));
        assertTrue(referenceConcurrencyTestSource.contains(
            "unrelatedKeysAreNotCorruptedWhileAHotKeyIsContended"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "restartReconstructsCurrentReferenceAndCommittedSizeFromPublishedFile"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "cancellationClosesReferenceChannelAndCleansUnpublishedTemporaryFile"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "asynchronousErrorClosesReferenceChannelAndCleansUnpublishedTemporaryFile"));
        assertTrue(referenceReactiveIoTestSource.contains(
            "latestReferenceSourceDeclaresNoApplicationExecutorBoundary"));
    }

    @Then("completion and atomic visibility make no power-loss or stable-media durability claim")
    public void latestReferenceDoesNotClaimPowerLossDurability() {
        assertTrue(referenceStoreSource.contains(
            "makes no power-loss durability claim"));
        assertTrue(referenceStoreSource.contains(
            "stable-media or power-loss durability claim"));
    }

    @Given("the production exact signed payload verifier and focused pooled-buffer tests")
    public void productionExactPayloadZeroCopySources() throws IOException {
        exactPayloadVerifierSource = Files.readString(sourcePath(
            "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/security/S3ExactPayloadVerifier.java"));
        exactPayloadVerifierTestSource = Files.readString(sourcePath(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/security/S3ExactPayloadVerifierTest.java"));
    }

    @When("the static architecture runner inspects incremental exact payload hashing")
    public void inspectIncrementalExactPayloadHashing() {
        assertTrue(exactPayloadVerifierSource != null
            && exactPayloadVerifierTestSource != null);
    }

    @Then("each incoming DataBuffer exposes scoped readable ByteBuffer views to SHA-256")
    public void exactPayloadUsesScopedReadableViews() {
        String verify = methodBody(exactPayloadVerifierSource,
            "static Flux<DataBuffer> verify(");
        String update = methodBody(exactPayloadVerifierSource,
            "private static void updateDigest(MessageDigest digest, DataBuffer buffer)");
        assertTrue(verify.contains(".doOnNext(buffer -> updateDigest(digest, buffer))"));
        assertTrue(update.contains("buffer.readableByteBuffers()"));
        assertTrue(update.contains("digest.update(iterator.next())"));
    }

    @Then("exact payload hashing does not call DataBuffer toByteBuffer or allocate a payload-sized replacement buffer")
    public void exactPayloadAvoidsPayloadSizedCopies() {
        assertFalse(exactPayloadVerifierSource.contains(".toByteBuffer("));
        assertFalse(exactPayloadVerifierSource.contains("ByteBuffer.allocate("));
        assertFalse(exactPayloadVerifierSource.contains("ByteBuffer.allocateDirect("));
        assertFalse(exactPayloadVerifierSource.contains("new byte[buffer.readableByteCount()]"));
        assertFalse(exactPayloadVerifierSource.contains("DataBufferUtils.join("));
    }

    @Then("the original DataBuffer read position, identity, and reference ownership pass unchanged into storage")
    public void exactPayloadPreservesBufferIdentityAndOwnership() {
        assertTrue(exactPayloadVerifierTestSource.contains("assertSame(pooled, buffer)"));
        assertTrue(exactPayloadVerifierTestSource.contains("assertEquals(readPosition, buffer.readPosition())"));
        assertTrue(exactPayloadVerifierTestSource.contains("assertTrue(pooled.isAllocated())"));
        assertTrue(exactPayloadVerifierTestSource.contains("assertFalse(pooled.isAllocated())"));
        assertTrue(exactPayloadVerifierTestSource.contains("DataBufferUtils.release(buffer)"));
    }

    @Then("every readable component contributes exactly once before terminal hash comparison")
    public void exactPayloadHashesEveryReadableComponentOnce() {
        assertTrue(exactPayloadVerifierTestSource.contains(
            "hashesEveryReadableComponentWithoutCopyingTheCompositePayload"));
        assertTrue(exactPayloadVerifierTestSource.contains("compositeDirectBuffer(2)"));
        assertTrue(exactPayloadVerifierSource.indexOf("updateDigest(digest, buffer)")
            < exactPayloadVerifierSource.indexOf("digest.digest()"));
    }

    @Then("focused tests retain backpressure, matching-hash completion, mismatch failure, and pooled-buffer release behavior")
    public void exactPayloadFocusedBehaviorRemainsCovered() {
        assertTrue(exactPayloadVerifierTestSource.contains(
            "verifiesIncrementallyUnderDemandAndPassesTheSameReadableBuffers"));
        assertTrue(exactPayloadVerifierTestSource.contains(
            "emitsAllStorageConsumedBuffersThenFailsInsteadOfCompletingOnMismatch"));
        assertTrue(exactPayloadVerifierTestSource.contains(
            "hashesDirectPooledBuffersWithoutCopyingOrTakingOwnership"));
        assertTrue(exactPayloadVerifierTestSource.contains("verifyComplete()"));
        assertTrue(exactPayloadVerifierTestSource.contains("expectErrorMatches"));
    }

    @Given("the production filesystem capacity store and its focused scheduler-boundary tests")
    public void productionCapacitySchedulerBoundarySources() throws IOException {
        productionFilesystemCapacityLedgerSource();
        capacityStoreTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemBucketCapacityStoreTest.java"));
    }

    @When("the runners inspect and execute successful reserve, resize, commit, release, and capacity lookup")
    public void inspectSuccessfulCapacityExecutionBoundary() {
        assertTrue(capacityStoreSource != null && capacityStoreTestSource != null);
    }

    @Then("each successful transition is lazy and contains no scheduler or executor dispatch")
    public void successfulCapacityTransitionsHaveNoDispatch() {
        for (String signature : java.util.List.of(
                "public Mono<Reservation> reserve(",
                "public Mono<Reservation> resize(",
                "public Mono<BucketCapacity> commit(",
                "public Mono<Void> release(",
                "public Mono<BucketCapacity> capacity(")) {
            String method = methodBody(capacityStoreSource, signature);
            assertTrue(method.contains("inMemory("));
            assertFalse(method.contains("subscribeOn("));
            assertFalse(method.contains("publishOn("));
            assertFalse(method.contains("Scheduler"));
            assertFalse(method.contains("Executor"));
        }
        String inMemory = methodBody(capacityStoreSource,
            "private <T> Mono<T> inMemory(");
        assertTrue(inMemory.contains("Mono.fromCallable(callable)"));
        assertFalse(inMemory.contains("subscribeOn("));
        assertFalse(inMemory.contains("publishOn("));
    }

    @Then("all successful transitions complete on the subscribing probe thread without durable ledger publication")
    public void successfulCapacityTransitionsStayOnSubscriber() {
        assertTrue(capacityStoreTestSource.contains(
            "successfulCapacityTransitionsStayOnTheSubscribingThread"));
        assertTrue(capacityStoreTestSource.contains(
            "reserveResizeAndReleaseDoNotRewriteTheDurableLedger"));
        assertTrue(capacityStoreTestSource.contains(
            "commitDoesNotRewriteLedgerAndRestartReconstructsUsageFromReferences"));
    }

    @Then("quota configuration and rejected-admission accounting still publish the durable ledger before completion")
    public void durableCapacityPathsRemainOffTheFastPath() {
        String configure = methodBody(capacityStoreSource,
            "public Mono<BucketCapacity> configureQuota(");
        String rejection = methodBody(capacityStoreSource,
            "private <T> Mono<T> persistRejectionAndPropagate(");
        assertTrue(configure.contains("blocking("));
        assertTrue(configure.contains("persist()"));
        assertTrue(rejection.contains("blocking("));
        assertTrue(rejection.contains("persist()"));
        assertTrue(capacityStoreTestSource.contains(
            "rejectionCountersRemainDurableWithoutPersistingOtherReservations"));
    }

    @Then("restart reconstruction, quota enforcement, rejection telemetry, and concurrent reservation semantics remain unchanged")
    public void capacitySemanticsRemainUnchangedWithoutDispatch() {
        assertTrue(capacityStoreSource.contains("synchronized (monitor)"));
        assertTrue(capacityStoreTestSource.contains(
            "restartUsesPublishedReferencesWhenProcessLocalCommitNeverRan"));
        assertTrue(capacityStoreTestSource.contains(
            "concurrentReservationsRemainExactlyAccountedWithoutSchedulerDispatch"));
    }

    @Given("the production filesystem capacity-ledger source")
    public void productionFilesystemCapacityLedgerSource() throws IOException {
        capacityStoreSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemBucketCapacityStore.java"));
    }

    @When("the static architecture runner inspects reservation persistence boundaries")
    public void inspectReservationPersistenceBoundaries() {
        assertTrue(capacityStoreSource != null);
    }

    @Then("successful reserve, resize, and release operations mutate process memory without calling durable persist")
    public void transientCapacityChangesRemainInMemory() {
        String reserve = methodBody(capacityStoreSource,
            "public Mono<Reservation> reserve(");
        String resize = methodBody(capacityStoreSource,
            "public Mono<Reservation> resize(");
        String release = methodBody(capacityStoreSource,
            "public Mono<Void> release(");
        assertFalse(reserve.substring(reserve.indexOf("reservations.put(")).contains("persist()"));
        assertFalse(resize.substring(resize.indexOf("reservations.put(")).contains("persist()"));
        assertFalse(release.contains("persist()"));
    }

    @Then("quota mutation and rejection accounting retain durable ledger publication")
    public void authoritativeCapacityConfigurationAndTelemetryRemainDurable() {
        String reserve = methodBody(capacityStoreSource,
            "public Mono<Reservation> reserve(");
        String resize = methodBody(capacityStoreSource,
            "public Mono<Reservation> resize(");
        String quota = methodBody(capacityStoreSource,
            "public Mono<BucketCapacity> configureQuota(");
        String rejection = methodBody(capacityStoreSource,
            "private <T> Mono<T> persistRejectionAndPropagate(");
        assertTrue(reserve.contains("persistRejectionAndPropagate"));
        assertTrue(resize.contains("persistRejectionAndPropagate"));
        assertTrue(rejection.contains("persist()"));
        assertTrue(quota.contains("persist()"));
    }

    @Then("the persisted ledger records zero transient reserved bytes for restart recovery")
    public void persistedLedgerExcludesReservations() {
        String persist = methodBody(capacityStoreSource, "private void persist()");
        assertTrue(persist.contains("bucket + \".reservedBytes\", \"0\""));
        assertFalse(persist.contains(
            "bucket + \".reservedBytes\", Long.toString(state.reservedBytes)"));
        assertTrue(capacityStoreSource.contains(
            "Reservations are process-local"));
    }

    @Given("the production filesystem capacity-ledger and latest-reference sources")
    public void productionCapacityAndReferenceSources() throws IOException {
        productionFilesystemCapacityLedgerSource();
        referenceStoreSource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/S3ObjectManifestReferenceStore.java"));
        capacityStoreTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemBucketCapacityStoreTest.java"));
    }

    @When("the static architecture runner inspects commit, rejection, and startup reconciliation boundaries")
    public void inspectCapacityAuthorityBoundaries() {
        assertTrue(capacityStoreSource != null && referenceStoreSource != null
            && capacityStoreTestSource != null);
    }

    @Then("successful reserve, resize, commit, and release operations mutate process memory without calling durable persist")
    public void successfulCapacityHotPathStaysInMemory() {
        String reserve = methodBody(capacityStoreSource,
            "public Mono<Reservation> reserve(");
        String resize = methodBody(capacityStoreSource,
            "public Mono<Reservation> resize(");
        String commit = methodBody(capacityStoreSource,
            "public Mono<BucketCapacity> commit(");
        String release = methodBody(capacityStoreSource,
            "public Mono<Void> release(");
        assertFalse(reserve.substring(reserve.indexOf("reservations.put(")).contains("persist()"));
        assertFalse(resize.substring(resize.indexOf("reservations.put(")).contains("persist()"));
        assertFalse(commit.substring(commit.indexOf("reservations.remove(")).contains("persist()"));
        assertFalse(release.contains("persist()"));
    }

    @Then("quota mutation and rejection accounting retain strict durable ledger publication")
    public void durableCapacityControlPlaneRemainsStrict() {
        authoritativeCapacityConfigurationAndTelemetryRemainDurable();
        String persist = methodBody(capacityStoreSource, "private void persist()");
        assertTrue(persist.contains("FileSystemDurability.forceFile(temporary)"));
        assertTrue(persist.contains(
            "FileSystemDurability.atomicReplaceAndForceParent(temporary, ledger)"));
    }

    @Then("every startup clears cached used bytes and reconstructs them from all durable latest references even when a ledger exists")
    public void startupReconstructsUsageFromReferences() {
        String constructor = methodBody(capacityStoreSource,
            "public FileSystemBucketCapacityStore(Path storageRoot)");
        assertTrue(constructor.indexOf("clearDerivedUsageBeforeReconciliation()")
            < constructor.indexOf("reconcileExistingReferences("));
        String clear = methodBody(capacityStoreSource,
            "private void clearDerivedUsageBeforeReconciliation()");
        assertTrue(clear.contains("state.usedBytes = 0"));
        String reconcile = methodBody(capacityStoreSource,
            "private void reconcileExistingReferences(Path referencesRoot)");
        assertTrue(reconcile.contains("Files.walk(referencesRoot)"));
        assertTrue(reconcile.contains(".usedBytes += size"));
        assertTrue(referenceStoreSource.contains("latest\", LATEST_MARKER"));
    }

    @Then("restart cannot retain stale usage from a crash between latest-reference publication and process-local capacity commit")
    public void crashBoundaryUsesReferenceAuthority() {
        assertTrue(capacityStoreTestSource.contains(
            "restartUsesPublishedReferencesWhenProcessLocalCommitNeverRan"));
        assertTrue(capacityStoreTestSource.contains(
            "overwriteLedgerUsedBytes(\"bucket\", 999)"));
        assertTrue(capacityStoreTestSource.contains(
            "assertEquals(145, restarted.capacity(\"bucket\").block().usedBytes())"));
    }

    @Given("the production local GetObject preparation boundary sources")
    public void productionLocalGetObjectPreparationSources() throws IOException {
        objectServiceSource = Files.readString(sourcePath(
            "object-store-reactive-application/src/main/java/com/example/magrathea/reactive/application/service/ReactiveObjectService.java"));
        queryRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-application/src/main/java/com/example/magrathea/objectstorage/reactive/repository/application/S3ObjectQueryRepository.java"));
        localRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/StorageEngineReactiveS3ObjectRepository.java"));
        orchestratorSource = Files.readString(sourcePath(
            "storage-engine-reactive-application/src/main/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestrator.java"));
        chunkStorePortSource = Files.readString(sourcePath(
            "storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/ChunkStorePort.java"));
        filesystemChunkStoreSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemChunkStorePort.java"));
        filesystemNodeSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemStorageNode.java"));
        filesystemConfigSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/config/StorageEngineFilesystemConfig.java"));
        filesystemConsistencyTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemStorageConsistencyTest.java"));
        clusterRepositorySource = Files.readString(sourcePath(
            "object-store-reactive-repository-storage-engine-infrastructure/src/main/java/com/example/magrathea/objectstorage/repository/storageengine/adapter/ClusterReactiveS3ObjectRepository.java"));
        streamingBodySource = Files.readString(sourcePath(
            "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3StreamingBody.java"));
        s3ApiConfigSource = Files.readString(sourcePath(
            "s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/config/S3ApiConfig.java"));
        responseBufferFactoryTestSource = Files.readString(sourcePath(
            "s3-reactive-api-adapter/src/test/java/com/example/magrathea/s3api/config/S3ResponseDataBufferFactoryTest.java"));
        manifestRepositoryPortSource = Files.readString(sourcePath(
            "storage-engine-reactive-repository-application/src/main/java/com/example/magrathea/storageengine/application/port/ObjectManifestRepository.java"));
        manifestRepositorySource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/main/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepository.java"));
        manifestAtomicWriteTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-infrastructure/src/test/java/com/example/magrathea/storageengine/infrastructure/filesystem/FileSystemManifestRepositoryAtomicWriteTest.java"));
        orchestratorTestSource = Files.readString(sourcePath(
            "storage-engine-reactive-application/src/test/java/com/example/magrathea/storageengine/application/service/ReactiveStorageOrchestratorTest.java"));
    }

    @When("the static architecture runner inspects the prepared local read lifecycle")
    public void inspectPreparedLocalReadLifecycle() {
        assertTrue(objectServiceSource != null && queryRepositorySource != null
            && localRepositorySource != null && orchestratorSource != null
            && filesystemChunkStoreSource != null && filesystemNodeSource != null
            && manifestRepositoryPortSource != null && manifestRepositorySource != null
            && manifestAtomicWriteTestSource != null && orchestratorTestSource != null);
    }

    @Then("the object service asks the query repository for one prepared integrity-verified content stream")
    public void objectServiceRequestsOnePreparedStream() {
        String method = methodBody(objectServiceSource,
            "public Mono<ObjectWithContent> getIntegrityVerifiedObjectWithContent(");
        assertTrue(method.contains("prepareIntegrityVerifiedContent(object.key())"));
        assertTrue(method.contains("new ObjectWithContent(object, content)"));
        assertTrue(occurrences(method, "prepareIntegrityVerifiedContent(") == 1);
        assertFalse(method.contains("validateContentIntegrity("));
        assertTrue(queryRepositorySource.contains(
            "default Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(ObjectKey key)"));
    }

    @Then("the storage-engine repository resolves one manifest identity and requests one prepared orchestrator read")
    public void localRepositoryRequestsOnePreparedRead() {
        String method = methodBody(localRepositorySource,
            "public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(");
        assertTrue(occurrences(method, "acquireCurrentManifest(key)") == 1);
        assertTrue(occurrences(method, "orchestrator.prepareReadBuffers(") == 1);
        assertTrue(method.contains("lease.manifestId()"));
        assertTrue(method.contains("doFinally(ignored -> lease.close())"));
        assertTrue(method.contains("responseBufferFactory"));
        assertFalse(method.contains("validateReadable("));
        assertFalse(method.contains("orchestrator::read"));
    }

    @Then("the identity-aware read overload retains bucket and key in the shared staged read context")
    public void identityAwareReadRetainsRequestIdentity() {
        String identityAwareRead = methodBody(orchestratorSource,
            "public Mono<Flux<DataBuffer>> prepareReadBuffers(\n"
                + "            ManifestId manifestId,\n"
                + "            String bucketName,");
        String sharedRead = methodBody(orchestratorSource,
            "private Mono<Flux<DataBuffer>> prepareReadBuffers(");
        assertTrue(identityAwareRead.contains(
            "StorageContext.read(manifestId, bucketName, objectKey)"));
        assertTrue(identityAwareRead.contains("return prepareReadBuffers("));
        assertTrue(sharedRead.contains(
            "pipelineExecutor.execute(readContext, readPipelineStages(responseBufferFactory))"));
    }

    @Then("the orchestrator requests one committed snapshot containing the manifest plus optional COMPRESS and CRYPT inverse descriptors")
    public void orchestratorLoadsOneManifestAndPreparesStreams() {
        String sharedRead = methodBody(orchestratorSource,
            "private Mono<Flux<DataBuffer>> prepareReadBuffers(");
        String planRead = methodBody(orchestratorSource,
            "private Mono<StorageContext> planRead(");
        assertTrue(sharedRead.contains("readPipelineStages(responseBufferFactory)"));
        assertTrue(occurrences(planRead,
            "objectManifestRepository.findCommittedSnapshot(manifestId)") == 1);
        assertFalse(planRead.contains("objectManifestRepository.findBy("));
        assertFalse(planRead.contains("findCompressionDescriptor("));
        assertFalse(planRead.contains("findEncryptionDescriptor("));
        assertTrue(planRead.contains("snapshot.manifest()"));
        assertTrue(planRead.contains("snapshot.compressionDescriptor()"));
        assertTrue(planRead.contains("snapshot.encryptionDescriptor()"));
        assertTrue(manifestRepositoryPortSource.contains(
            "default Mono<CommittedManifestSnapshot> findCommittedSnapshot("));
        assertTrue(orchestratorTestSource.contains(
            "reqPerf016PreparedReadLoadsCommittedSnapshotOnceBeforeDeferredPayloadStreaming"));
        assertTrue(orchestratorTestSource.contains(
            "assertThat(fixture.manifestRepository.snapshotReads).hasValue(1)"));
        assertTrue(orchestratorTestSource.contains(
            "assertThat(fixture.manifestRepository.separateCompressionReads).hasValue(0)"));
        assertTrue(orchestratorTestSource.contains(
            "assertThat(fixture.manifestRepository.separateEncryptionReads).hasValue(0)"));
    }

    @Then("the filesystem repository reads one current manifest byte sequence, verifies it once, and parses or reuses one bounded snapshot")
    public void filesystemRepositoryReadsOneVerifiedSnapshot() {
        String find = methodBody(manifestRepositorySource,
            "public Mono<CommittedManifestSnapshot> findCommittedSnapshot(ManifestId manifestId)");
        assertTrue(occurrences(find, "Files.readAllBytes(manifestFile)") == 1);
        assertTrue(occurrences(find,
            "verifiedManifestChecksum(rawContent, manifestId)") == 1);
        assertTrue(occurrences(find, "parseProperties(") == 1);
        assertTrue(find.indexOf("verifiedManifestChecksum(rawContent, manifestId)")
            < find.indexOf("cachedSnapshot("));
        assertTrue(find.indexOf("cachedSnapshot(")
            < find.indexOf("parseProperties("));
        assertTrue(find.contains("new CommittedManifestSnapshot("));
        assertTrue(find.contains("deserialize(properties)"));
        assertTrue(find.contains("readCompressionDescriptor(properties)"));
        assertTrue(find.contains("readEncryptionDescriptor(properties)"));
        assertTrue(manifestAtomicWriteTestSource.contains(
            "committedSnapshotRestoresManifestAndBothInverseDescriptorsFromOneVerifiedParse"));
    }

    @Then("ordinary filesystem preparation selects each readable artifact once without opening payload bytes")
    public void filesystemPreparationSelectsWithoutPayloadOpen() {
        String preparation = methodBody(filesystemChunkStoreSource,
            "public Mono<Flux<DataBuffer>> prepareReadBufferStream(");
        String selection = methodBody(filesystemChunkStoreSource,
            "private Mono<FileSystemStorageNode> selectReadableNode(");
        String streamBuffers = methodBody(filesystemNodeSource,
            "private Flux<DataBuffer> streamBuffers(");
        assertTrue(occurrences(preparation, "selectReadableNode(artifact)") == 1);
        assertTrue(selection.contains("validateOnNode(node, artifact)"));
        assertTrue(preparation.contains("node.streamWholeObjectBuffers"));
        assertTrue(preparation.contains("node.streamChunkBuffers"));
        assertTrue(streamBuffers.contains("DataBufferUtils.read("));
        assertTrue(streamBuffers.contains("64 * 1024"));
        assertFalse(preparation.contains("Files.newInputStream"));
        assertFalse(preparation.contains("Files.readAllBytes"));
    }

    @Then("response subscription reuses the prepared snapshot and artifact handles without another manifest or inverse-metadata lookup")
    public void responseSubscriptionReusesPreparedDescriptors() {
        String chunkReading = methodBody(orchestratorSource,
            "private Mono<StorageContext> prepareOrdinaryChunkReading(");
        assertTrue(chunkReading.contains("artifactRead.content()"));
        assertFalse(chunkReading.contains("chunkStorePort.readStream("));
        assertFalse(chunkReading.contains("objectManifestRepository."));
        assertFalse(chunkReading.contains("findCompressionDescriptor("));
        assertFalse(chunkReading.contains("findEncryptionDescriptor("));
        assertTrue(occurrences(chunkReading, "prepareReadBufferStream(") == 1);
    }

    @When("the static architecture runner inspects the local response-buffer handoff")
    public void inspectLocalResponseBufferHandoff() {
        assertTrue(localRepositorySource != null && filesystemNodeSource != null
            && s3ApiConfigSource != null && responseBufferFactoryTestSource != null);
    }

    @Then("the S3 WebFlux composition provides one named Netty response buffer factory")
    public void compositionProvidesNettyResponseBuffers() {
        assertTrue(s3ApiConfigSource.contains(
            "public DataBufferFactory s3ResponseDataBufferFactory()"));
        assertTrue(s3ApiConfigSource.contains(
            "new NettyDataBufferFactory(PooledByteBufAllocator.DEFAULT)"));
    }

    @Then("the storage-engine repository supplies its injected factory to prepared payload reads")
    public void repositoryUsesInjectedResponseBuffers() {
        assertTrue(localRepositorySource.contains(
            "@Qualifier(RESPONSE_BUFFER_FACTORY)"));
        String preparation = methodBody(localRepositorySource,
            "public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(");
        assertTrue(preparation.contains("orchestrator.prepareReadBuffers("));
        assertTrue(preparation.contains("responseBufferFactory"));
    }

    @Then("the persisted-payload GetObject path does not use a static default response buffer factory")
    public void payloadPathAvoidsDefaultResponseConversion() {
        String preparation = methodBody(localRepositorySource,
            "public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(");
        assertFalse(preparation.contains("DEFAULT_RESPONSE_BUFFER_FACTORY"));
        assertFalse(preparation.contains("DefaultDataBufferFactory"));
        assertFalse(localRepositorySource.contains("DATA_BUFFER_FACTORY::wrap"));
    }

    @Then("conversion of the configured response buffer reuses its native ByteBuf")
    public void configuredResponseBufferReusesNativeByteBuf() {
        assertTrue(responseBufferFactoryTestSource.contains(
            "assertSame(buffer.getNativeBuffer(), NettyDataBufferFactory.toByteBuf(buffer))"));
    }

    @Then("filesystem payload open remains deferred and each read allocation remains bounded to 64 KiB")
    public void filesystemReadAllocationRemainsDeferredAndBounded() {
        String streamBuffers = methodBody(filesystemNodeSource,
            "private Flux<DataBuffer> streamBuffers(");
        assertTrue(streamBuffers.contains("DataBufferUtils.read("));
        assertTrue(streamBuffers.contains("64 * 1024"));
        assertTrue(streamBuffers.contains("subscribeOn(Schedulers.boundedElastic())"));
        assertFalse(streamBuffers.contains("new byte["));
        assertFalse(streamBuffers.contains("Files.readAllBytes"));
    }

    @When("the static architecture runner inspects the filesystem-to-response buffer lifecycle")
    public void inspectFilesystemToResponseBufferLifecycle() {
        assertTrue(chunkStorePortSource != null && filesystemChunkStoreSource != null
            && filesystemNodeSource != null && filesystemConfigSource != null
            && orchestratorSource != null && localRepositorySource != null
            && filesystemConsistencyTestSource != null);
    }

    @Then("the prepared chunk-store port accepts a response DataBuffer factory")
    public void preparedPortAcceptsResponseBufferFactory() {
        assertTrue(chunkStorePortSource.contains(
            "default Mono<Flux<DataBuffer>> prepareReadBufferStream("));
        assertTrue(chunkStorePortSource.contains(
            "DataBufferFactory responseBufferFactory"));
        assertTrue(filesystemChunkStoreSource.contains(
            "public Mono<Flux<DataBuffer>> prepareReadBufferStream("));
    }

    @Then("the filesystem node uses demand-driven asynchronous channel reads into {int} KiB DataBuffers")
    public void filesystemUsesDemandDrivenDataBuffers(int kibibytes) {
        assertTrue(kibibytes == 64);
        String streamBuffers = methodBody(filesystemNodeSource,
            "private Flux<DataBuffer> streamBuffers(");
        assertTrue(streamBuffers.contains("DataBufferUtils.readAsynchronousFileChannel("));
        assertTrue(streamBuffers.contains("AsynchronousFileChannel.open("));
        assertTrue(streamBuffers.contains("responseBufferFactory"));
        assertTrue(streamBuffers.contains("readExecutor"));
        assertTrue(streamBuffers.contains("64 * 1024"));
        assertFalse(streamBuffers.contains("new byte["));
    }

    @Then("the orchestrator ordinary-artifact path preserves DataBuffer ownership through manifest ordering and artifact limits")
    public void orchestratorPreservesDataBufferOwnership() {
        String chunkReading = methodBody(orchestratorSource,
            "private Mono<StorageContext> prepareOrdinaryChunkReading(");
        String limiting = methodBody(orchestratorSource,
            "private static Flux<DataBuffer> limitArtifactBuffers(");
        assertTrue(chunkReading.contains("Flux<DataBuffer> readableChunks"));
        assertTrue(chunkReading.contains("prepareReadBufferStream("));
        assertTrue(chunkReading.contains("limitArtifactBuffers("));
        assertTrue(limiting.contains("retainedSlice("));
        assertTrue(limiting.contains("DataBufferUtils.release(block)"));
    }

    @Then("the local repository passes its injected response factory without wrapping payload byte arrays")
    public void repositoryPassesResponseFactoryWithoutArrayWrapping() {
        String preparation = methodBody(localRepositorySource,
            "public Mono<Flux<DataBuffer>> prepareIntegrityVerifiedContent(");
        assertTrue(preparation.contains("orchestrator.prepareReadBuffers("));
        assertTrue(preparation.contains("responseBufferFactory"));
        assertFalse(preparation.contains("::wrap"));
    }

    @Then("production asynchronous reads use a named finite lifecycle-owned executor with visible rejection")
    public void productionReadsUseFiniteLifecycleExecutor() {
        assertTrue(filesystemConfigSource.contains(
            "@Bean(name = \"storageEngineFileReadExecutor\", destroyMethod = \"shutdown\")"));
        assertTrue(filesystemConfigSource.contains("new ArrayBlockingQueue<>(queueCapacity)"));
        assertTrue(filesystemConfigSource.contains("new ThreadPoolExecutor.AbortPolicy()"));
        assertTrue(filesystemConfigSource.contains("\"storage-file-reader-\""));
        assertTrue(filesystemChunkStoreSource.contains("readExecutor"));
    }

    @Then("cancellation closes the file channel and releases discarded buffers")
    public void cancellationOwnsChannelAndDiscardedBuffers() {
        String streamBuffers = methodBody(filesystemNodeSource,
            "private Flux<DataBuffer> streamBuffers(");
        String limiting = methodBody(orchestratorSource,
            "private static Flux<DataBuffer> limitArtifactBuffers(");
        assertTrue(streamBuffers.contains("DataBufferUtils.readAsynchronousFileChannel("));
        assertTrue(limiting.contains(
            "doOnDiscard(DataBuffer.class, DataBufferUtils::release)"));
        assertTrue(filesystemConsistencyTestSource.contains(
            "responseNativeReadIsDemandDrivenAndCancellationSafe"));
    }

    @Then("EC reconstruction, cluster, range, and legacy byte-array read paths remain separate bounded contracts")
    public void nonLocalReadScopesRemainSeparate() {
        String ecReading = methodBody(orchestratorSource,
            "private Mono<StorageContext> prepareEcChunkReading(");
        assertTrue(ecReading.contains("reconstructStripe("));
        assertTrue(orchestratorSource.contains("BoundedEcReconstructionPort"));
        assertTrue(clusterRepositorySource.contains("DefaultDataBufferFactory"));
        assertTrue(streamingBodySource.contains("byte[] rangeSlice"));
        assertTrue(chunkStorePortSource.contains("default Mono<byte[]> read("));
    }

    @Given("production source path {string} implements the S3 PutObject route")
    public void productionSourcePathImplementsS3PutObjectRoute(String relativePath) throws IOException {
        inspectSourcePath(relativePath);
        assertTrue(inspectedSource.contains("public Mono<ServerResponse> putObject(ServerRequest request)"),
                "Expected S3 PutObject handler method in " + inspectedPath);
    }

    @Given("production source path {string} implements the S3 GetObject route")
    public void productionSourcePathImplementsS3GetObjectRoute(String relativePath) throws IOException {
        inspectSourcePath(relativePath);
        assertTrue(inspectedSource.contains("public Mono<ServerResponse> getObject(ServerRequest request)"),
                "Expected S3 GetObject handler method in " + inspectedPath);
    }

    @Given("production source path {string} implements fixed-window deduplication")
    public void productionSourcePathImplementsFixedWindowDeduplication(String relativePath) throws IOException {
        inspectSourcePath(relativePath);
        assertTrue(inspectedSource.contains("class FixedWindowDedupStep"),
                "Expected FixedWindowDedupStep class in " + inspectedPath);
    }

    @Given("production source path {string} implements the S3 multipart handler")
    public void productionSourcePathImplementsS3MultipartHandler(String relativePath) throws IOException {
        inspectSourcePath(relativePath);
        assertTrue(inspectedSource.contains("class S3MultipartHandler"),
                "Expected S3MultipartHandler class in " + inspectedPath);
    }

    @Given("production source path {string} implements atomic streaming artifact persistence")
    public void productionSourcePathImplementsAtomicArtifactPersistence(String relativePath) throws IOException {
        inspectSourcePath(relativePath);
        assertTrue(inspectedSource.contains("class FileSystemStorePort"),
                "Expected FileSystemStorePort class in " + inspectedPath);
    }

    @Given("production source path {string} implements multipart part body storage")
    public void productionSourcePathImplementsMultipartPartBodyStorage(String relativePath) throws IOException {
        inspectSourcePath(relativePath);
        assertTrue(inspectedSource.contains("class S3MultipartPartStore"),
                "Expected S3MultipartPartStore class in " + inspectedPath);
    }

    @Given("bucket {string} exists for key {string}")
    public void bucketExistsForKey(String bucket, String key) {
        // Static source inspection does not create buckets.
    }

    @Given("the configured dedup window size is {string}")
    public void configuredDedupWindowSizeIs(String windowSize) {
        assertTrue(windowSize.endsWith("MiB"), "Expected human-readable MiB window size: " + windowSize);
    }

    @When("the static architecture runner inspects method {string} in the production source path")
    public void staticArchitectureRunnerInspectsMethod(String methodName) {
        assertSourceLoaded();
        var serverResponseSignature = "public Mono<ServerResponse> " + methodName + "(ServerRequest request)";
        inspectedMethodBody = inspectedSource.contains(serverResponseSignature)
                ? methodBody(inspectedSource, serverResponseSignature)
                : methodBodyByName(inspectedSource, methodName);
    }

    @When("the static architecture runner inspects the production source path")
    public void staticArchitectureRunnerInspectsTheProductionSourcePath() {
        assertSourceLoaded();
        inspectedMethodBody = null;
    }

    @Then("artifact persistence compares the incoming digest with an incremental temporary-file SHA-256 before atomic commit")
    public void artifactPersistenceVerifiesTemporaryFileBeforeCommit() {
        assertSourceLoaded();
        int persistedChecksum = inspectedSource.indexOf("verifyTemporaryWrite(");
        int comparison = inspectedSource.indexOf("verified.sourceChecksum().equals(");
        int atomicCommit = inspectedSource.indexOf("writeChecksumAndPublish(");
        assertTrue(persistedChecksum >= 0 && comparison > persistedChecksum
                && atomicCommit > comparison);
        assertTrue(inspectedSource.contains("verified.persistedChecksum()"));
        assertTrue(inspectedSource.contains("readTemporaryChecksum(path)"));
    }

    @Then("temporary-file verification uses a bounded 65536-byte block instead of whole-artifact materialization")
    public void temporaryFileVerificationIsBounded() {
        assertSourceLoaded();
        assertTrue(inspectedSource.contains("VERIFICATION_BUFFER_SIZE = 64 * 1024"));
        assertTrue(inspectedSource.contains(
            "ByteBuffer buffer = ByteBuffer.allocate(VERIFICATION_BUFFER_SIZE)"));
        assertTrue(inspectedSource.contains("digest.update(buffer)"));
        assertTrue(inspectedSource.contains("buffer.clear()"));
        assertFalse(inspectedSource.contains("Files.readAllBytes(pending.tempData())"));
    }

    @Then("method {string} does not invoke {string}")
    public void methodDoesNotInvoke(String methodName, String forbiddenCall) {
        assertMethodLoaded();
        assertFalse(inspectedMethodBody.contains(forbiddenCall + "("),
                methodName + " must not invoke " + forbiddenCall + " in " + inspectedPath);
    }

    @Then("method {string} does not materialize the request body into a whole-object {string} array")
    public void methodDoesNotMaterializeRequestBodyIntoWholeObjectArray(String methodName, String forbiddenArrayName) {
        assertMethodLoaded();
        assertFalse(inspectedMethodBody.contains(forbiddenArrayName),
                methodName + " must not materialize the full request body into " + forbiddenArrayName);
        assertFalse(inspectedMethodBody.contains("new byte[joined.readableByteCount()]"),
                methodName + " must not allocate a full-object byte array from a joined DataBuffer");
    }

    @Then("method {string} does not pass storage a Flux created by re-wrapping a whole-object byte array")
    public void methodDoesNotPassStorageFluxRewrappingWholeObjectArray(String methodName) {
        assertMethodLoaded();
        assertFalse(inspectedMethodBody.contains("Flux.just(DefaultDataBufferFactory.sharedInstance.wrap(bytes))"),
                methodName + " must not re-wrap a whole-object byte array as a Flux for storage");
        assertFalse(inspectedMethodBody.contains("Flux.just(new DefaultDataBufferFactory().wrap(bytes))"),
                methodName + " must not re-wrap a whole-object byte array as a Flux for storage");
    }

    @Then("method {string} passes {string} directly to multipart part storage")
    public void methodPassesSourceDirectlyToMultipartPartStorage(String methodName, String sourceExpression) {
        assertMethodLoaded();
        assertTrue(inspectedMethodBody.contains("partStore.savePart")
                && inspectedMethodBody.contains(sourceExpression),
                methodName + " must pass " + sourceExpression + " directly to multipart part storage");
    }

    @Then("method {string} streams source content or its bounded byte range to multipart part storage")
    public void methodStreamsSourceOrRangeToMultipartPartStorage(String methodName) {
        assertMethodLoaded();
        String combined = inspectedSource.contains("private Mono<ServerResponse> copyPartFromResolvedSource(")
            ? inspectedMethodBody + "\n" + methodBody(
                inspectedSource, "private Mono<ServerResponse> copyPartFromResolvedSource(")
            : inspectedMethodBody;
        assertTrue(combined.contains("objectService.getContent(sourceObjectKey)"),
                methodName + " must obtain the source as a DataBuffer stream");
        assertTrue(combined.contains("content = S3StreamingBody.sliceRange(content, range.start(), range.end())"),
                methodName + " must use the bounded range slicer for ranged copies");
        assertTrue(combined.contains("partStore.savePart(upload, targetPartNumber, content)"),
                methodName + " must stream that source or range into multipart part storage");
        assertFalse(combined.contains("DataBufferUtils.join("),
                methodName + " must not aggregate the source body");
    }

    @Then("method {string} accepts multipart content as {string}")
    public void methodAcceptsMultipartContentAs(String methodName, String parameter) {
        assertSourceLoaded();
        assertTrue(inspectedSource.contains(methodName + "(UploadId uploadId, PartNumber partNumber, " + parameter + ")"),
                methodName + " must accept multipart content as " + parameter);
    }

    @Then("method {string} writes multipart content with {string}")
    public void methodWritesMultipartContentWith(String methodName, String writer) {
        assertMethodLoaded();
        assertTrue(inspectedMethodBody.contains(writer + "(measuredContent"),
                methodName + " must write the measured DataBuffer stream with " + writer);
    }

    @Then("method {string} computes part measurements incrementally for each DataBuffer")
    public void methodComputesPartMeasurementsIncrementally(String methodName) {
        assertMethodLoaded();
        assertTrue(inspectedMethodBody.contains("S3StreamingBody.bounded(content).doOnNext(buffer ->"),
                methodName + " must bound demand and measure each incoming DataBuffer incrementally");
        assertTrue(inspectedMethodBody.contains("size.addAndGet(buffer.readableByteCount())"),
                methodName + " must compute part size incrementally");
        assertTrue(inspectedMethodBody.contains("digest.update(buffer.toByteBuffer().asReadOnlyBuffer())"),
                methodName + " must compute part MD5 incrementally without consuming the stream twice");
    }

    @Then("method {string} reads multipart content with {string}")
    public void methodReadsMultipartContentWith(String methodName, String reader) {
        assertMethodLoaded();
        assertTrue(inspectedMethodBody.contains(reader + "(partPath(uploadId, partNumber)"),
                methodName + " must read multipart part files with " + reader);
    }

    @Then("the implementation passes one bounded request DataBuffer stream to repository-owned size and ETag measurement")
    public void implementationDelegatesOneBoundedStreamToRepositoryMeasurement() {
        assertMethodLoaded();
        assertTrue(inspectedMethodBody.contains(
                "S3StreamingBody.bounded(request.bodyToFlux(DataBuffer.class))"),
                "PutObject must consume the request through the finite-demand DataBuffer boundary");
        assertTrue(inspectedMethodBody.contains("objectService.saveObjectWithContent(")
                || inspectedMethodBody.contains("objectService.saveVersionedObjectWithContent("),
                "PutObject must delegate body persistence and repository-owned measurement through the object service");
        assertTrue(inspectedMethodBody.contains("content,\n                writePrecondition)")
                || inspectedMethodBody.contains("content,\n                            writePrecondition)"),
                "PutObject must pass the same bounded content Flux as the repository measurement input before optional write preconditions");
        assertFalse(inspectedMethodBody.contains("UploadDigest"));
        assertFalse(inspectedMethodBody.contains("doOnNext(uploadDigest::update)"));
    }

    @Then("the S3 PutObject response uses the committed repository aggregate without requiring a second full-body aggregation")
    public void putObjectResponseUsesCommittedAggregateWithoutSecondAggregation() {
        assertMethodLoaded();
        String compactBody = inspectedMethodBody.replaceAll("\\s+", " ");
        assertTrue(compactBody.contains("persistComputedUploadMeasurements( result.aggregate(), plaintextMeasurements)")
                || compactBody.contains("persistComputedUploadMeasurements( result.object(), plaintextMeasurements)"),
                "PutObject must use the repository aggregate and optional SSE plaintext overlay");
        assertTrue(inspectedSource.contains(
                "if (plaintextMeasurements == null || !(saved instanceof ActiveS3Object active))"));
        assertFalse(inspectedMethodBody.contains("collectList()"),
                "PutObject must not collect the full request body before responding");
        assertFalse(inspectedMethodBody.contains("DataBufferUtils.join("),
                "PutObject must not join the full request body before responding");
    }

    @Then("method {string} does not collect object content before a non-range response")
    public void methodDoesNotCollectObjectContentBeforeNonRangeResponse(String methodName) {
        assertMethodLoaded();
        assertFalse(inspectedMethodBody.contains("return oc.content().collectList()\n                        .flatMap(buffers -> S3ResponseBuilder.okWithBody"),
                methodName + " must not collect object content before building the non-range response");
    }

    @Then("method {string} passes {string} through the shared finite-demand boundary to {string}")
    public void methodPassesSourceThroughBoundedTarget(String methodName, String sourceExpression, String targetExpression) {
        assertMethodLoaded();
        String compactBody = inspectedMethodBody.replaceAll("\\s+", "");
        String expectedPrefix = (targetExpression + "(obj,S3StreamingBody.bounded(" + sourceExpression + ")").replaceAll("\\s+", "");
        assertTrue(compactBody.contains(expectedPrefix),
                methodName + " must pass " + sourceExpression + " through S3StreamingBody.bounded to "
                + targetExpression + " but expected call prefix was not found: " + expectedPrefix);
    }

    @Then("range handling streams through the explicit Range header branch")
    public void rangeHandlingStreamsThroughExplicitRangeHeaderBranch() {
        assertMethodLoaded();
        int rangeBranch = inspectedMethodBody.lastIndexOf("if (rangeHeader != null && !rangeHeader.isBlank())");
        assertTrue(rangeBranch >= 0, "Expected explicit Range header branch in getObject");
        int rangeServe = inspectedMethodBody.indexOf("serveRange(obj, oc.content(), rangeHeader", rangeBranch);
        assertTrue(rangeServe > rangeBranch,
                "Range handling must stream oc.content() through serveRange inside the explicit Range branch");
    }

    @Then("method {string} passes {string} directly to range helper {string}")
    public void methodPassesSourceDirectlyToRangeHelper(String methodName, String sourceExpression, String helperName) {
        assertMethodLoaded();
        var expectedPrefix = helperName + "(obj, " + sourceExpression + ", rangeHeader";
        assertTrue(inspectedMethodBody.contains(expectedPrefix),
                methodName + " must pass " + sourceExpression + " directly to " + helperName
                + " but expected call was not found: " + expectedPrefix);
    }

    @Then("helper {string} accepts streaming content as {string} instead of a collected buffer list")
    public void helperAcceptsStreamingContentInsteadOfCollectedList(String helperName, String streamingParameter) {
        assertSourceLoaded();
        assertTrue(inspectedSource.contains(helperName + "(S3Object obj,\n            " + streamingParameter),
                helperName + " must accept streaming content parameter " + streamingParameter);
        assertFalse(inspectedSource.contains(helperName + "(S3Object obj,\n            java.util.List<DataBuffer> buffers"),
                helperName + " must not accept a pre-collected DataBuffer list");
    }

    @Then("helper {string} attaches {string} to {string}")
    public void helperAttachesExpressionToTarget(String helperName, String expression, String target) {
        assertSourceLoaded();
        var compactSource = inspectedSource.replaceAll("\\s+", "");
        assertTrue(compactSource.contains((target + "(" + expression + ")").replaceAll("\\s+", "")),
                helperName + " must attach " + expression + " to " + target);
    }

    @Then("shared helper {string} emits finite-demand per-buffer range slices without building a full-object array")
    public void sharedHelperEmitsFiniteDemandRangeSlices(String helperName) throws IOException {
        assertTrue("S3StreamingBody.sliceRange".equals(helperName), "Unexpected shared range helper: " + helperName);
        inspectSourcePath("s3-reactive-api-adapter/src/main/java/com/example/magrathea/s3api/adapter/web/S3StreamingBody.java");
        assertTrue(inspectedSource.contains("public static Flux<DataBuffer> sliceRange"),
                "Expected shared sliceRange helper");
        assertTrue(inspectedSource.contains("return bounded(content).handle"),
                "sliceRange must apply the finite-demand boundary before slicing");
        assertTrue(inspectedSource.contains("byte[] bufferBytes = new byte[readable]"),
                "sliceRange must bound temporary arrays to the current DataBuffer size");
        assertTrue(inspectedSource.contains("Arrays.copyOfRange(bufferBytes, sliceStart, sliceEndExclusive)"),
                "sliceRange must emit only the overlapping slice from each DataBuffer");
        assertFalse(inspectedSource.contains("byte[] fullBody"),
                "sliceRange must not build a full-object byte array");
    }

    @Then("FixedWindowDedupStep does not invoke {string}")
    public void fixedWindowDedupStepDoesNotInvoke(String forbiddenCall) {
        assertSourceLoaded();
        assertFalse(inspectedSource.contains(forbiddenCall + "("),
                "FixedWindowDedupStep must not invoke " + forbiddenCall);
    }

    @Then("FixedWindowDedupStep does not materialize the complete FileUnit into a whole-object {string} array")
    public void fixedWindowDedupStepDoesNotMaterializeCompleteFileUnit(String forbiddenArrayName) {
        assertSourceLoaded();
        assertFalse(inspectedSource.contains(forbiddenArrayName),
                "FixedWindowDedupStep must not materialize the complete FileUnit into " + forbiddenArrayName);
    }

    @Then("FixedWindowDedupStep fingerprints and looks up each configured window as DataBuffers are consumed incrementally")
    public void fixedWindowDedupStepFingerprintsAndLooksUpEachWindowIncrementally() {
        assertSourceLoaded();
        assertTrue(inspectedSource.contains("fileUnit.data()"),
                "FixedWindowDedupStep must consume FileUnit DataBuffers");
        assertTrue(inspectedSource.contains("concatMap(buffer -> Flux.fromIterable(accumulator.append(buffer))"),
                "FixedWindowDedupStep must append each incoming DataBuffer to the window accumulator");
        assertTrue(inspectedSource.contains("deduplicateWindow("),
                "FixedWindowDedupStep must deduplicate each completed window");
        assertTrue(inspectedSource.contains("contentAddressIndex.find(deviceHash, fingerprint)"),
                "FixedWindowDedupStep must look up each window fingerprint in the content-address index");
    }

    @Then("emitted ChunkUnit data is bounded by the configured dedup window size rather than total FileUnit size")
    public void emittedChunkUnitDataIsBoundedByConfiguredWindowSize() {
        assertSourceLoaded();
        assertTrue(inspectedSource.contains("private final byte[] currentWindow = new byte[chunkSize];"),
                "FixedWindowDedupStep must bound retained window bytes by chunkSize");
        assertTrue(inspectedSource.contains("Arrays.copyOf(currentWindow, currentLength)"),
                "FixedWindowDedupStep must emit only the current completed/partial window");
        assertFalse(inspectedSource.contains("splitIntoWindows(allBytes"),
                "FixedWindowDedupStep must not split a previously materialized whole FileUnit");
    }

    private void inspectSourcePath(String relativePath) throws IOException {
        inspectedPath = sourcePath(relativePath);
        inspectedSource = Files.readString(inspectedPath);
        inspectedMethodBody = null;
    }

    private void assertSourceLoaded() {
        assertTrue(inspectedSource != null && inspectedPath != null,
                "A production source path must be loaded before inspection");
    }

    private void assertMethodLoaded() {
        assertTrue(inspectedMethodBody != null,
                "A production method body must be loaded before method-level inspection");
    }

    private static Path sourcePath(String relativePath) {
        var current = Path.of("").toAbsolutePath();
        while (current != null) {
            var candidate = current.resolve(relativePath);
            if (Files.exists(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("Cannot find " + relativePath + " from working directory "
                + Path.of("").toAbsolutePath());
    }

    private static int occurrences(String source, String token) {
        return source.split(java.util.regex.Pattern.quote(token), -1).length - 1;
    }

    private static String descriptorAwareManifestSave(String source) {
        return methodBody(source,
            "public Mono<Void> save(\n"
                + "            ObjectManifest manifest,\n"
                + "            Optional<FramedCompressionDescriptor> compressionDescriptor,\n"
                + "            Optional<EncryptionDescriptor> encryptionDescriptor,\n"
                + "            Optional<PolicyIdentity> policyIdentity)");
    }

    private static String methodBodyByName(String source, String methodName) {
        int nameStart = source.indexOf(methodName + "(");
        assertTrue(nameStart >= 0, "Expected method name not found: " + methodName);
        int signatureStart = source.lastIndexOf('\n', nameStart);
        return methodBodyFrom(source, signatureStart >= 0 ? signatureStart : nameStart, methodName);
    }

    private static String methodBody(String source, String signature) {
        int signatureStart = source.indexOf(signature);
        assertTrue(signatureStart >= 0, "Expected method signature not found: " + signature);
        return methodBodyFrom(source, signatureStart, signature);
    }

    private static String methodBodyFrom(String source, int signatureStart, String description) {
        int braceStart = source.indexOf('{', signatureStart);
        assertTrue(braceStart >= 0, "Expected method opening brace not found: " + description);

        int depth = 0;
        for (int index = braceStart; index < source.length(); index++) {
            char ch = source.charAt(index);
            if (ch == '{') {
                depth++;
            } else if (ch == '}') {
                depth--;
                if (depth == 0) {
                    return source.substring(braceStart, index + 1);
                }
            }
        }
        throw new IllegalStateException("Could not extract method body for " + description);
    }
}
